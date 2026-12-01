// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Parallel per-network statistics aggregation and PostgreSQL binary COPY serialization.

use super::dict::{
    NetDict, NpiDict, OfficeDict, SpecIdMap, SpecSetInterner, StateDict, EMPTY_SPEC_SET, NO_ADDR,
    NO_FIVE_DIGIT, NO_NPI, NO_STATE, SHARD_COUNT,
};
use super::encode::{
    encode_summary_row, finish_copy_stream, write_specialty_row, write_state_row,
    write_state_specialty_row, StateRowMetrics, StatsCopyOutputs, SummaryMetrics,
};
use rayon::prelude::*;
use std::cmp::Reverse;

const PO_SPEC_TAG_BIT: u32 = 1u32 << 31;

pub(crate) struct AggregationContext<'a> {
    pub(crate) spec_ids: &'a SpecIdMap,
    pub(crate) spec_sets: &'a SpecSetInterner,
    pub(crate) npis: &'a NpiDict,
    pub(crate) states: &'a StateDict,
    pub(crate) offices: &'a OfficeDict,
    pub(crate) nets: &'a NetDict,
}

struct PerNetEncoded {
    network_id: i32,
    summary_bytes: Vec<u8>,
    state_bytes: Vec<u8>,
    specialty_bytes: Vec<u8>,
    state_specialty_bytes: Vec<u8>,
}

struct StateSummary {
    state_idx: u16,
    is_core: bool,
    office_npi_count: i32,
    individual_npi_count: i32,
    organization_npi_count: i32,
    unique_address_count: i32,
    unique_location_count: i32,
    county_count: i32,
    zip5_count: i32,
}

struct StampTracker {
    stamps: Vec<u32>,
    current: u32,
}

impl StampTracker {
    fn new(len: usize) -> Self {
        Self {
            stamps: vec![0u32; len],
            current: 0,
        }
    }

    #[inline]
    fn next_stamp(&mut self) -> u32 {
        if self.current == u32::MAX {
            self.stamps.fill(0);
            self.current = 1;
        } else {
            self.current += 1;
        }
        self.current
    }

    #[inline]
    fn mark_if_unseen(&mut self, index: usize, stamp: u32) -> bool {
        if self.stamps[index] == stamp {
            return false;
        }
        self.stamps[index] = stamp;
        true
    }
}

struct SpecCounters {
    loc_counts: Vec<i32>,
    addr_counts: Vec<i32>,
    office_npi_counts: Vec<i32>,
    primary_npi_counts: Vec<i32>,
    total_npi_counts: Vec<i32>,
    state_counts: Vec<u32>,
    touched_flags: Vec<u8>,
    touched_list: Vec<u16>,
}

impl SpecCounters {
    fn new(spec_len: usize) -> Self {
        Self {
            loc_counts: vec![0; spec_len],
            addr_counts: vec![0; spec_len],
            office_npi_counts: vec![0; spec_len],
            primary_npi_counts: vec![0; spec_len],
            total_npi_counts: vec![0; spec_len],
            state_counts: vec![0; spec_len],
            touched_flags: vec![0; spec_len],
            touched_list: Vec::new(),
        }
    }

    #[inline]
    fn touch(&mut self, dense_spec: u16) {
        let slot = dense_spec as usize;
        if self.touched_flags[slot] == 0 {
            self.touched_flags[slot] = 1;
            self.touched_list.push(dense_spec);
        }
    }

    fn reset_touched(&mut self) {
        for &dense_spec in &self.touched_list {
            let slot = dense_spec as usize;
            self.loc_counts[slot] = 0;
            self.addr_counts[slot] = 0;
            self.office_npi_counts[slot] = 0;
            self.primary_npi_counts[slot] = 0;
            self.total_npi_counts[slot] = 0;
            self.state_counts[slot] = 0;
            self.touched_flags[slot] = 0;
        }
        self.touched_list.clear();
    }
}

struct NetworkScratch {
    net_npis: Vec<u32>,
    net_addrs: Vec<u32>,
    net_counties: Vec<u32>,
    net_zips: Vec<u32>,
    by_state: Vec<(u16, u32)>,
    state_summaries: Vec<StateSummary>,
    state_npis: Vec<u32>,
    state_addrs: Vec<u32>,
    state_counties: Vec<u32>,
    state_zips: Vec<u32>,
    addr_spec_pairs: Vec<u64>,
    npi_spec_pairs: Vec<u64>,
    state_addr_spec_pairs: Vec<u64>,
    state_npi_spec_pairs: Vec<u64>,
    net_specs: SpecCounters,
    state_specs: SpecCounters,
    office_stamp: StampTracker,
    total_stamp: StampTracker,
}

impl NetworkScratch {
    fn new(spec_len: usize) -> Self {
        Self {
            net_npis: Vec::new(),
            net_addrs: Vec::new(),
            net_counties: Vec::new(),
            net_zips: Vec::new(),
            by_state: Vec::new(),
            state_summaries: Vec::new(),
            state_npis: Vec::new(),
            state_addrs: Vec::new(),
            state_counties: Vec::new(),
            state_zips: Vec::new(),
            addr_spec_pairs: Vec::new(),
            npi_spec_pairs: Vec::new(),
            state_addr_spec_pairs: Vec::new(),
            state_npi_spec_pairs: Vec::new(),
            net_specs: SpecCounters::new(spec_len),
            state_specs: SpecCounters::new(spec_len),
            office_stamp: StampTracker::new(spec_len),
            total_stamp: StampTracker::new(spec_len),
        }
    }
}

#[inline]
fn is_core_state(state_office_npis: i32, net_office_npis: i32) -> bool {
    if state_office_npis <= 0 {
        return false;
    }
    let net_u64 = net_office_npis.max(0) as u64;
    let one_pct = net_u64.div_ceil(100).clamp(10, 100) as i32;
    let twenty_pct = net_u64.div_ceil(5) as i32;
    state_office_npis >= one_pct || state_office_npis >= twenty_pct
}

#[inline]
fn contains_spec(sorted_specs: &[u16], target: u16) -> bool {
    if sorted_specs.len() <= 8 {
        sorted_specs.contains(&target)
    } else {
        sorted_specs.binary_search(&target).is_ok()
    }
}

fn count_distinct_u32(buf: &mut Vec<u32>) -> i32 {
    buf.sort_unstable();
    buf.dedup();
    buf.len() as i32
}

fn accumulate_distinct_addr_specs(
    pairs: &mut Vec<u64>,
    spec_sets: &SpecSetInterner,
    stamp_tracker: &mut StampTracker,
    counters: &mut SpecCounters,
) {
    pairs.sort_unstable();
    pairs.dedup();
    let mut cursor = 0usize;
    while cursor < pairs.len() {
        let addr_key = pairs[cursor] >> 32;
        let stamp = stamp_tracker.next_stamp();
        while cursor < pairs.len() && (pairs[cursor] >> 32) == addr_key {
            let set_id = (pairs[cursor] & 0xFFFF_FFFF) as u32;
            for &dense_spec in spec_sets.slice(set_id) {
                if stamp_tracker.mark_if_unseen(dense_spec as usize, stamp) {
                    counters.addr_counts[dense_spec as usize] += 1;
                }
            }
            cursor += 1;
        }
    }
}

fn accumulate_state_npi_specs(
    pairs: &mut Vec<u64>,
    ctx: &AggregationContext<'_>,
    stamp_tracker: &mut StampTracker,
    counters: &mut SpecCounters,
) {
    pairs.sort_unstable();
    pairs.dedup();
    let mut cursor = 0usize;
    while cursor < pairs.len() {
        let npi_idx = (pairs[cursor] >> 32) as u32;
        let primary_slice = ctx.spec_sets.slice(ctx.npis.primary_spec_set(npi_idx));
        let stamp = stamp_tracker.next_stamp();
        while cursor < pairs.len() && ((pairs[cursor] >> 32) as u32) == npi_idx {
            let set_id = (pairs[cursor] & 0xFFFF_FFFF) as u32;
            for &dense_spec in ctx.spec_sets.slice(set_id) {
                if stamp_tracker.mark_if_unseen(dense_spec as usize, stamp) {
                    let slot = dense_spec as usize;
                    counters.office_npi_counts[slot] += 1;
                    if contains_spec(primary_slice, dense_spec) {
                        counters.primary_npi_counts[slot] += 1;
                    }
                }
            }
            cursor += 1;
        }
    }
}

fn accumulate_net_npi_specs(
    pairs: &mut Vec<u64>,
    ctx: &AggregationContext<'_>,
    office_stamp: &mut StampTracker,
    total_stamp: &mut StampTracker,
    counters: &mut SpecCounters,
) {
    pairs.sort_unstable();
    pairs.dedup();
    let mut cursor = 0usize;
    while cursor < pairs.len() {
        let npi_idx = (pairs[cursor] >> 32) as u32;
        let primary_slice = ctx.spec_sets.slice(ctx.npis.primary_spec_set(npi_idx));
        let off_mark = office_stamp.next_stamp();
        let tot_mark = total_stamp.next_stamp();
        while cursor < pairs.len() && ((pairs[cursor] >> 32) as u32) == npi_idx {
            let tagged_set = (pairs[cursor] & 0xFFFF_FFFF) as u32;
            let is_po = (tagged_set & PO_SPEC_TAG_BIT) != 0;
            let set_id = tagged_set & !PO_SPEC_TAG_BIT;
            for &dense_spec in ctx.spec_sets.slice(set_id) {
                let slot = dense_spec as usize;
                if !is_po && office_stamp.mark_if_unseen(slot, off_mark) {
                    counters.office_npi_counts[slot] += 1;
                    if contains_spec(primary_slice, dense_spec) {
                        counters.primary_npi_counts[slot] += 1;
                    }
                    if total_stamp.mark_if_unseen(slot, tot_mark) {
                        counters.total_npi_counts[slot] += 1;
                        counters.touch(dense_spec);
                    }
                } else if is_po && total_stamp.mark_if_unseen(slot, tot_mark) {
                    counters.total_npi_counts[slot] += 1;
                    counters.touch(dense_spec);
                }
            }
            cursor += 1;
        }
    }
}

fn count_entity_types(sorted_npis: &[u32], npis: &NpiDict) -> (i32, i32) {
    let mut individual = 0i32;
    let mut organization = 0i32;
    for &npi_idx in sorted_npis {
        match npis.entity_type(npi_idx) {
            1 => individual += 1,
            2 => organization += 1,
            _ => {}
        }
    }
    (individual, organization)
}

fn merge_office_and_po_npis(
    office_npis: &[u32],
    po_entries: &[u64],
    npis: &NpiDict,
) -> (i32, i32, i32, i32, i32) {
    let office_count = office_npis.len() as i32;
    let mut po_only_count = 0i32;
    let mut individual = 0i32;
    let mut organization = 0i32;
    let mut office_pos = 0usize;
    let mut po_pos = 0usize;
    while office_pos < office_npis.len() && po_pos < po_entries.len() {
        let off_npi = office_npis[office_pos];
        let po_npi = (po_entries[po_pos] & 0xFFFF_FFFF) as u32;
        let chosen = match off_npi.cmp(&po_npi) {
            std::cmp::Ordering::Less => {
                office_pos += 1;
                off_npi
            }
            std::cmp::Ordering::Equal => {
                office_pos += 1;
                po_pos += 1;
                off_npi
            }
            std::cmp::Ordering::Greater => {
                po_only_count += 1;
                po_pos += 1;
                po_npi
            }
        };
        match npis.entity_type(chosen) {
            1 => individual += 1,
            2 => organization += 1,
            _ => {}
        }
    }
    while office_pos < office_npis.len() {
        match npis.entity_type(office_npis[office_pos]) {
            1 => individual += 1,
            2 => organization += 1,
            _ => {}
        }
        office_pos += 1;
    }
    while po_pos < po_entries.len() {
        po_only_count += 1;
        let po_npi = (po_entries[po_pos] & 0xFFFF_FFFF) as u32;
        match npis.entity_type(po_npi) {
            1 => individual += 1,
            2 => organization += 1,
            _ => {}
        }
        po_pos += 1;
    }
    (
        office_count + po_only_count,
        office_count,
        po_only_count,
        individual,
        organization,
    )
}

fn process_network_states(
    network_id: i32,
    net_office_npi_count: i32,
    ctx: &AggregationContext<'_>,
    scratch: &mut NetworkScratch,
    state_spec_bytes: &mut Vec<u8>,
) {
    scratch.by_state.sort_unstable_by(|left, right| {
        ctx.states
            .code(left.0)
            .cmp(ctx.states.code(right.0))
            .then_with(|| left.1.cmp(&right.1))
    });
    scratch.state_summaries.clear();
    let mut cursor = 0usize;
    while cursor < scratch.by_state.len() {
        let state_idx = scratch.by_state[cursor].0;
        let state_code = ctx.states.code(state_idx);
        let group_start = cursor;
        while cursor < scratch.by_state.len() && scratch.by_state[cursor].0 == state_idx {
            cursor += 1;
        }
        let group_len = cursor - group_start;
        scratch.state_npis.clear();
        scratch.state_addrs.clear();
        scratch.state_counties.clear();
        scratch.state_zips.clear();
        scratch.state_addr_spec_pairs.clear();
        scratch.state_npi_spec_pairs.clear();
        scratch.state_specs.reset_touched();

        for &(_, office_idx) in &scratch.by_state[group_start..cursor] {
            let attrs = ctx.offices.attrs(office_idx);
            if attrs.npi_idx != NO_NPI {
                scratch.state_npis.push(attrs.npi_idx);
            }
            if attrs.addr_idx != NO_ADDR {
                scratch.state_addrs.push(attrs.addr_idx);
            }
            if attrs.county_fips != NO_FIVE_DIGIT {
                scratch.state_counties.push(attrs.county_fips);
            }
            if attrs.zip5 != NO_FIVE_DIGIT {
                scratch.state_zips.push(attrs.zip5);
            }
            if attrs.any_spec_set != EMPTY_SPEC_SET {
                for &dense_spec in ctx.spec_sets.slice(attrs.any_spec_set) {
                    let slot = dense_spec as usize;
                    if scratch.state_specs.touched_flags[slot] == 0 {
                        scratch.state_specs.touch(dense_spec);
                        scratch.net_specs.state_counts[slot] += 1;
                    }
                    scratch.state_specs.loc_counts[slot] += 1;
                }
                if attrs.addr_idx != NO_ADDR {
                    scratch
                        .state_addr_spec_pairs
                        .push(((attrs.addr_idx as u64) << 32) | u64::from(attrs.any_spec_set));
                }
                if attrs.npi_idx != NO_NPI {
                    scratch
                        .state_npi_spec_pairs
                        .push(((attrs.npi_idx as u64) << 32) | u64::from(attrs.any_spec_set));
                }
            }
        }

        let st_office_npis = count_distinct_u32(&mut scratch.state_npis);
        let (st_ind, st_org) = count_entity_types(&scratch.state_npis, ctx.npis);
        let st_addrs = count_distinct_u32(&mut scratch.state_addrs);
        let st_counties = count_distinct_u32(&mut scratch.state_counties);
        let st_zips = count_distinct_u32(&mut scratch.state_zips);
        scratch.state_summaries.push(StateSummary {
            state_idx,
            is_core: is_core_state(st_office_npis, net_office_npi_count),
            office_npi_count: st_office_npis,
            individual_npi_count: st_ind,
            organization_npi_count: st_org,
            unique_address_count: st_addrs,
            unique_location_count: group_len as i32,
            county_count: st_counties,
            zip5_count: st_zips,
        });

        if !scratch.state_specs.touched_list.is_empty() {
            accumulate_distinct_addr_specs(
                &mut scratch.state_addr_spec_pairs,
                ctx.spec_sets,
                &mut scratch.office_stamp,
                &mut scratch.state_specs,
            );
            accumulate_state_npi_specs(
                &mut scratch.state_npi_spec_pairs,
                ctx,
                &mut scratch.office_stamp,
                &mut scratch.state_specs,
            );
            scratch
                .state_specs
                .touched_list
                .sort_unstable_by_key(|&dense| ctx.spec_ids.spec_id(dense));
            for &dense_spec in &scratch.state_specs.touched_list {
                let slot = dense_spec as usize;
                write_state_specialty_row(
                    state_spec_bytes,
                    network_id,
                    state_code,
                    ctx.spec_ids.spec_id(dense_spec),
                    [
                        scratch.state_specs.office_npi_counts[slot],
                        scratch.state_specs.primary_npi_counts[slot],
                        scratch.state_specs.addr_counts[slot],
                        scratch.state_specs.loc_counts[slot],
                    ],
                );
            }
        }
    }
}

fn aggregate_one_network(
    network_id: i32,
    net_edges: &[u64],
    net_pos: &[u64],
    ctx: &AggregationContext<'_>,
    scratch: &mut NetworkScratch,
) -> Result<PerNetEncoded, &'static str> {
    scratch.net_npis.clear();
    scratch.net_addrs.clear();
    scratch.net_counties.clear();
    scratch.net_zips.clear();
    scratch.by_state.clear();
    scratch.addr_spec_pairs.clear();
    scratch.npi_spec_pairs.clear();
    scratch.net_specs.reset_touched();

    for &packed_edge in net_edges {
        let office_idx = (packed_edge & 0xFFFF_FFFF) as u32;
        let attrs = ctx.offices.attrs(office_idx);
        if attrs.npi_idx != NO_NPI {
            scratch.net_npis.push(attrs.npi_idx);
        }
        if attrs.addr_idx != NO_ADDR {
            scratch.net_addrs.push(attrs.addr_idx);
        }
        if attrs.county_fips != NO_FIVE_DIGIT {
            scratch.net_counties.push(attrs.county_fips);
        }
        if attrs.zip5 != NO_FIVE_DIGIT {
            scratch.net_zips.push(attrs.zip5);
        }
        if attrs.state_idx != NO_STATE {
            scratch.by_state.push((attrs.state_idx, office_idx));
        }
        if attrs.any_spec_set != EMPTY_SPEC_SET {
            for &dense_spec in ctx.spec_sets.slice(attrs.any_spec_set) {
                scratch.net_specs.touch(dense_spec);
                scratch.net_specs.loc_counts[dense_spec as usize] += 1;
            }
            if attrs.addr_idx != NO_ADDR {
                scratch
                    .addr_spec_pairs
                    .push(((attrs.addr_idx as u64) << 32) | u64::from(attrs.any_spec_set));
            }
            if attrs.npi_idx != NO_NPI {
                scratch
                    .npi_spec_pairs
                    .push(((attrs.npi_idx as u64) << 32) | u64::from(attrs.any_spec_set));
            }
        }
    }

    for &packed_po in net_pos {
        let npi_idx = (packed_po & 0xFFFF_FFFF) as u32;
        let po_spec_set = ctx.npis.npi_spec_set(npi_idx);
        if po_spec_set != EMPTY_SPEC_SET {
            scratch
                .npi_spec_pairs
                .push(((npi_idx as u64) << 32) | u64::from(po_spec_set | PO_SPEC_TAG_BIT));
        }
    }

    let net_office_npis = count_distinct_u32(&mut scratch.net_npis);
    let (total_npis, office_npis, po_only_npis, individual_npis, organization_npis) =
        merge_office_and_po_npis(&scratch.net_npis, net_pos, ctx.npis);
    let net_unique_addrs = count_distinct_u32(&mut scratch.net_addrs);
    let net_counties = count_distinct_u32(&mut scratch.net_counties);
    let net_zips = count_distinct_u32(&mut scratch.net_zips);
    let net_unique_locs = net_edges.len() as i32;

    let mut state_spec_bytes = Vec::new();
    process_network_states(
        network_id,
        net_office_npis,
        ctx,
        scratch,
        &mut state_spec_bytes,
    );

    let mut state_bytes = Vec::with_capacity(scratch.state_summaries.len() * 56);
    for st in &scratch.state_summaries {
        write_state_row(
            &mut state_bytes,
            &StateRowMetrics {
                network_id,
                state_code: ctx.states.code(st.state_idx),
                is_core: st.is_core,
                office_npi_count: st.office_npi_count,
                individual_npi_count: st.individual_npi_count,
                organization_npi_count: st.organization_npi_count,
                unique_address_count: st.unique_address_count,
                unique_location_count: st.unique_location_count,
                county_count: st.county_count,
                zip5_count: st.zip5_count,
            },
        );
    }

    scratch.state_summaries.sort_unstable_by(|left, right| {
        Reverse(left.office_npi_count)
            .cmp(&Reverse(right.office_npi_count))
            .then_with(|| {
                ctx.states
                    .code(left.state_idx)
                    .cmp(ctx.states.code(right.state_idx))
            })
    });
    let states_ordered: Vec<&[u8]> = scratch
        .state_summaries
        .iter()
        .map(|st| ctx.states.code(st.state_idx))
        .collect();
    let core_states_ordered: Vec<&[u8]> = scratch
        .state_summaries
        .iter()
        .filter(|st| st.is_core)
        .map(|st| ctx.states.code(st.state_idx))
        .collect();

    let summary_bytes = encode_summary_row(&SummaryMetrics {
        network_id,
        total_npis,
        office_npis,
        po_only_npis,
        individual_npis,
        organization_npis,
        unique_addrs: net_unique_addrs,
        unique_locs: net_unique_locs,
        states_ordered: &states_ordered,
        core_states_ordered: &core_states_ordered,
        county_count: net_counties,
        zip5_count: net_zips,
    })?;

    accumulate_distinct_addr_specs(
        &mut scratch.addr_spec_pairs,
        ctx.spec_sets,
        &mut scratch.office_stamp,
        &mut scratch.net_specs,
    );
    accumulate_net_npi_specs(
        &mut scratch.npi_spec_pairs,
        ctx,
        &mut scratch.office_stamp,
        &mut scratch.total_stamp,
        &mut scratch.net_specs,
    );
    scratch
        .net_specs
        .touched_list
        .sort_unstable_by_key(|&dense| ctx.spec_ids.spec_id(dense));

    let mut specialty_bytes = Vec::with_capacity(scratch.net_specs.touched_list.len() * 64);
    for &dense_spec in &scratch.net_specs.touched_list {
        let slot = dense_spec as usize;
        let total_spec_npis = scratch.net_specs.total_npi_counts[slot];
        let loc_spec_count = scratch.net_specs.loc_counts[slot];
        if total_spec_npis <= 0 && loc_spec_count <= 0 {
            continue;
        }
        let state_count = i16::try_from(scratch.net_specs.state_counts[slot])
            .map_err(|_| "specialty state_count exceeds i16::MAX")?;
        write_specialty_row(
            &mut specialty_bytes,
            network_id,
            ctx.spec_ids.spec_id(dense_spec),
            [
                total_spec_npis,
                scratch.net_specs.office_npi_counts[slot],
                scratch.net_specs.primary_npi_counts[slot],
                scratch.net_specs.addr_counts[slot],
                loc_spec_count,
            ],
            state_count,
        );
    }

    Ok(PerNetEncoded {
        network_id,
        summary_bytes,
        state_bytes,
        specialty_bytes,
        state_specialty_bytes: state_spec_bytes,
    })
}

pub(crate) fn aggregate_all_shards(
    ctx: &AggregationContext<'_>,
    mut edge_shards: Vec<Vec<u64>>,
    mut po_shards: Vec<Vec<u64>>,
) -> Result<StatsCopyOutputs, &'static str> {
    let mut shard_nets: Vec<Vec<u32>> = (0..SHARD_COUNT).map(|_| Vec::new()).collect();
    for net_idx in 0..ctx.nets.len() as u32 {
        shard_nets[(net_idx as usize) % SHARD_COUNT].push(net_idx);
    }

    let shard_results: Result<Vec<Vec<PerNetEncoded>>, &'static str> = edge_shards
        .par_iter_mut()
        .zip(po_shards.par_iter_mut())
        .zip(shard_nets.par_iter())
        .map(|((edges, pos), net_indices)| {
            edges.sort_unstable();
            pos.sort_unstable();
            pos.dedup();
            let mut scratch = NetworkScratch::new(ctx.spec_ids.len());
            let mut edge_cursor = 0usize;
            let mut po_cursor = 0usize;
            let mut encoded = Vec::with_capacity(net_indices.len());
            for &net_idx in net_indices {
                while edge_cursor < edges.len() && ((edges[edge_cursor] >> 32) as u32) < net_idx {
                    edge_cursor += 1;
                }
                let edge_start = edge_cursor;
                while edge_cursor < edges.len() && ((edges[edge_cursor] >> 32) as u32) == net_idx {
                    edge_cursor += 1;
                }
                while po_cursor < pos.len() && ((pos[po_cursor] >> 32) as u32) < net_idx {
                    po_cursor += 1;
                }
                let po_start = po_cursor;
                while po_cursor < pos.len() && ((pos[po_cursor] >> 32) as u32) == net_idx {
                    po_cursor += 1;
                }
                encoded.push(aggregate_one_network(
                    ctx.nets.network_id(net_idx),
                    &edges[edge_start..edge_cursor],
                    &pos[po_start..po_cursor],
                    ctx,
                    &mut scratch,
                )?);
            }
            Ok(encoded)
        })
        .collect();
    let mut per_net_blocks: Vec<PerNetEncoded> = shard_results?.into_iter().flatten().collect();

    per_net_blocks.sort_unstable_by_key(|block| block.network_id);

    let summary_len = per_net_blocks.iter().map(|b| b.summary_bytes.len()).sum();
    let state_len = per_net_blocks.iter().map(|b| b.state_bytes.len()).sum();
    let spec_len = per_net_blocks.iter().map(|b| b.specialty_bytes.len()).sum();
    let state_spec_len = per_net_blocks
        .iter()
        .map(|b| b.state_specialty_bytes.len())
        .sum();

    Ok(StatsCopyOutputs {
        summary_copy: finish_copy_stream(
            summary_len,
            per_net_blocks.iter().map(|b| &b.summary_bytes),
        ),
        state_copy: finish_copy_stream(state_len, per_net_blocks.iter().map(|b| &b.state_bytes)),
        specialty_copy: finish_copy_stream(
            spec_len,
            per_net_blocks.iter().map(|b| &b.specialty_bytes),
        ),
        state_specialty_copy: finish_copy_stream(
            state_spec_len,
            per_net_blocks.iter().map(|b| &b.state_specialty_bytes),
        ),
    })
}
