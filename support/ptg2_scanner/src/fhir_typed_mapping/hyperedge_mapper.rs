// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Parallel Rust Stage 6A mapper for `descriptor_version = 6` factored role hyperedges.
//!
//! Pre-evaluates approved network sets once per graph, computes unapproved and unmatched
//! pair/reference counters in `O(1)` integer arithmetic per role, and hashes/encodes only
//! emitted memberships in bounded `<= 64 MiB` PostgreSQL binary COPY batches.

use super::array_codec::{decode_pg_i32_array, decode_pg_i64_array, require_bool_field};
use super::pair_mapper::{OfficeKeySet, PairMappingTotals};
use super::pair_producer::feed_copy_rows;
use super::{
    pair_evidence_id, require_i32_field, require_non_null_field, require_uuid_field, write_field,
    CopyStreamState,
};
use crate::network_membership_codec::COPY_HEADER;
use rayon::prelude::*;
use std::collections::HashMap;

const MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;
const MAX_NORMAL_ROLE_MEMBERSHIPS: usize = 65_536;
const ROLE_SLICE_SIZE: usize = 1024;
const MAX_EMPTY_ROLES_PER_SLICE: usize = 32_768;

#[derive(Clone, Copy)]
struct RoleSpan {
    off: usize,
    len: u32,
}

impl RoleSpan {
    #[inline]
    fn slice(self, arena: &[u8]) -> &[u8] {
        &arena[self.off..self.off + self.len as usize]
    }
}

#[inline]
fn push_role_span(arena: &mut Vec<u8>, bytes: &[u8]) -> Result<RoleSpan, &'static str> {
    let off = arena.len();
    let len = u32::try_from(bytes.len()).map_err(|_| "hyperedge role field length overflow")?;
    arena.extend_from_slice(bytes);
    Ok(RoleSpan { off, len })
}

pub(super) struct LocationDictEntry {
    pub(super) resource_id: Vec<u8>,
    pub(super) location_id: [u8; 16],
}

pub(super) struct ApprovedNetEntry {
    pub(super) net_seq: usize,
    pub(super) net_mult: i64,
    pub(super) ids_start: usize,
    pub(super) ids_len: usize,
}

pub(super) struct EvaluatedNetSet {
    pub(super) unapproved_count: i64,
    pub(super) unapproved_ref_sum: i64,
    pub(super) approved_expanded_count: i64,
    pub(super) approved_expanded_ref_sum: i64,
    pub(super) approved_entries: Vec<ApprovedNetEntry>,
}

pub(super) struct EvaluatedLocSet {
    pub(super) total_count: i64,
    pub(super) total_ref_sum: i64,
    pub(super) items: Vec<(usize, i64)>,
}

struct BufferedRoleRow {
    provider_id: RoleSpan,
    is_affiliation: bool,
    resource_id: RoleSpan,
    net_set_id: usize,
    loc_set_id: usize,
}

struct ActiveHyperedgeRole {
    role_index: usize,
    matched_locs: Vec<usize>,
    app_net_cursor: usize,
    net_id_cursor: usize,
    loc_cursor: usize,
}

type RawHyperedgeSet = (Vec<i32>, Vec<i64>);

pub(super) fn parse_set_row(
    buf: &[u8],
    pos: &mut usize,
    expected_id: usize,
) -> Result<Option<RawHyperedgeSet>, &'static str> {
    let Some(set_id) = require_i32_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(seqs_raw) = require_non_null_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(mults_raw) = require_non_null_field(buf, pos)? else {
        return Ok(None);
    };
    if set_id < 0 || set_id as usize != expected_id {
        return Err("out-of-order set_id in hyperedge set COPY stream");
    }
    let mut seqs = Vec::new();
    let mut mults = Vec::new();
    decode_pg_i32_array(seqs_raw, &mut seqs)?;
    decode_pg_i64_array(mults_raw, &mut mults)?;
    if seqs.is_empty() || seqs.len() != mults.len() {
        return Err("invalid hyperedge set array lengths");
    }
    Ok(Some((seqs, mults)))
}

#[inline]
fn role_strings(is_affiliation: bool) -> (&'static [u8], &'static [u8]) {
    if is_affiliation {
        (
            b"OrganizationAffiliation",
            b"affiliation_network_participant_location",
        )
    } else {
        (b"PractitionerRole", b"role_network_direct_location")
    }
}

#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct TypedHyperedgeMapper {
    generation: Vec<u8>,
    approved_stream: CopyStreamState,
    approved_by_key: HashMap<Box<[u8]>, Vec<i32>>,
    pub(super) approved_row_count: usize,
    pub(super) has_duplicate_approved: bool,

    office_stream: CopyStreamState,
    pub(super) offices: OfficeKeySet,

    networks_stream: CopyStreamState,
    locations_stream: CopyStreamState,
    net_sets_stream: CopyStreamState,
    loc_sets_stream: CopyStreamState,

    pub(super) networks: Vec<Vec<u8>>,
    pub(super) locations: Vec<LocationDictEntry>,
    raw_net_sets: Vec<(Vec<i32>, Vec<i64>)>,
    pub(super) eval_net_sets: Vec<EvaluatedNetSet>,
    pub(super) approved_ids_pool: Vec<i32>,
    pub(super) eval_loc_sets: Vec<EvaluatedLocSet>,
    pub(super) dictionaries_ready: bool,

    pub(super) roles_stream: CopyStreamState,
    role_arena: Vec<u8>,
    roles: Vec<BufferedRoleRow>,
    role_cursor: usize,
    active_role: Option<ActiveHyperedgeRole>,
    chunk_finished: bool,

    pub(super) factored: Option<super::factored_mapper::FactoredHyperedgeState>,
    pub(crate) totals: PairMappingTotals,
}

impl TypedHyperedgeMapper {
    pub fn new_inner(generation: String) -> Self {
        Self {
            generation: generation.into_bytes(),
            approved_stream: CopyStreamState::default(),
            approved_by_key: HashMap::new(),
            approved_row_count: 0,
            has_duplicate_approved: false,
            office_stream: CopyStreamState::default(),
            offices: OfficeKeySet::new(),
            networks_stream: CopyStreamState::default(),
            locations_stream: CopyStreamState::default(),
            net_sets_stream: CopyStreamState::default(),
            loc_sets_stream: CopyStreamState::default(),
            networks: Vec::new(),
            locations: Vec::new(),
            raw_net_sets: Vec::new(),
            eval_net_sets: Vec::new(),
            approved_ids_pool: Vec::new(),
            eval_loc_sets: Vec::new(),
            dictionaries_ready: false,
            roles_stream: CopyStreamState::default(),
            role_arena: Vec::new(),
            roles: Vec::new(),
            role_cursor: 0,
            active_role: None,
            chunk_finished: false,
            factored: None,
            totals: PairMappingTotals::default(),
        }
    }

    pub fn feed_approved_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.dictionaries_ready || self.factored.is_some() {
            return Err("hyperedge inputs cannot be modified after dictionaries are finalized");
        }
        let map = &mut self.approved_by_key;
        let row_count = &mut self.approved_row_count;
        let has_dup = &mut self.has_duplicate_approved;
        feed_copy_rows(
            &mut self.approved_stream,
            chunk,
            2,
            "expected 2 columns in approved bindings COPY stream",
            |buf, pos| {
                let Some(source_key) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(network_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                if let Some(ids) = map.get_mut(source_key) {
                    ids.push(network_id);
                    *has_dup = true;
                } else {
                    map.insert(source_key.to_vec().into_boxed_slice(), vec![network_id]);
                }
                *row_count += 1;
                Ok(true)
            },
        )
    }

    pub fn finish_approved_inner(&self) -> Result<(), &'static str> {
        self.approved_stream.require_complete()
    }

    pub fn feed_offices_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.dictionaries_ready || self.factored.is_some() {
            return Err("hyperedge inputs cannot be modified after dictionaries are finalized");
        }
        let offices = &mut self.offices;
        feed_copy_rows(
            &mut self.office_stream,
            chunk,
            2,
            "expected 2 columns in office bindings COPY stream",
            |buf, pos| {
                let Some(provider_id) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(location_id) = require_uuid_field(buf, pos)? else {
                    return Ok(false);
                };
                offices.insert(provider_id, location_id)?;
                Ok(true)
            },
        )
    }

    pub fn finish_offices_inner(&self) -> Result<(), &'static str> {
        self.office_stream.require_complete()
    }

    pub(super) fn has_flat_roles_state(&self) -> bool {
        !self.roles.is_empty() || self.active_role.is_some()
    }

    pub(super) fn release_factored_inputs(&mut self) {
        self.reset_chunk_inner();
        self.approved_by_key = HashMap::new();
        self.networks = Vec::new();
        self.locations = Vec::new();
        self.raw_net_sets = Vec::new();
        self.eval_net_sets = Vec::new();
        self.approved_ids_pool = Vec::new();
        self.eval_loc_sets = Vec::new();
        self.offices.drop_lookup_index();
    }

    pub fn feed_dictionary_inner(&mut self, kind: &str, chunk: &[u8]) -> Result<(), &'static str> {
        if self.dictionaries_ready {
            return Err("hyperedge dictionaries already finalized");
        }
        match kind {
            "networks" => {
                let networks = &mut self.networks;
                feed_copy_rows(
                    &mut self.networks_stream,
                    chunk,
                    2,
                    "expected 2 columns in source_networks",
                    |buf, pos| {
                        let Some(seq) = require_i32_field(buf, pos)? else {
                            return Ok(false);
                        };
                        let Some(key) = require_non_null_field(buf, pos)? else {
                            return Ok(false);
                        };
                        if seq < 0 || seq as usize != networks.len() {
                            return Err("out-of-order network_seq in source_networks");
                        }
                        networks.push(key.to_vec());
                        Ok(true)
                    },
                )
            }
            "locations" => {
                let locations = &mut self.locations;
                feed_copy_rows(
                    &mut self.locations_stream,
                    chunk,
                    3,
                    "expected 3 columns in source_locations",
                    |buf, pos| {
                        let Some(seq) = require_i32_field(buf, pos)? else {
                            return Ok(false);
                        };
                        let Some(rid) = require_non_null_field(buf, pos)? else {
                            return Ok(false);
                        };
                        let Some(loc_id) = require_uuid_field(buf, pos)? else {
                            return Ok(false);
                        };
                        if seq < 0 || seq as usize != locations.len() {
                            return Err("out-of-order location_seq in source_locations");
                        }
                        locations.push(LocationDictEntry {
                            resource_id: rid.to_vec(),
                            location_id: loc_id,
                        });
                        Ok(true)
                    },
                )
            }
            "network_sets" => {
                let raw_sets = &mut self.raw_net_sets;
                feed_copy_rows(
                    &mut self.net_sets_stream,
                    chunk,
                    3,
                    "expected 3 columns in source_network_sets",
                    |buf, pos| {
                        let Some(pair) = parse_set_row(buf, pos, raw_sets.len())? else {
                            return Ok(false);
                        };
                        raw_sets.push(pair);
                        Ok(true)
                    },
                )
            }
            "location_sets" => {
                let eval_sets = &mut self.eval_loc_sets;
                let loc_count = self.locations.len();
                feed_copy_rows(
                    &mut self.loc_sets_stream,
                    chunk,
                    3,
                    "expected 3 columns in source_location_sets",
                    |buf, pos| {
                        let Some((seqs, mults)) = parse_set_row(buf, pos, eval_sets.len())? else {
                            return Ok(false);
                        };
                        let mut items = Vec::with_capacity(seqs.len());
                        let mut total_ref_sum = 0i64;
                        for (&seq, &mult) in seqs.iter().zip(mults.iter()) {
                            if seq < 0 || (seq as usize) >= loc_count || mult <= 0 {
                                return Err("location_seq or multiplicity out of bounds");
                            }
                            total_ref_sum = total_ref_sum
                                .checked_add(mult)
                                .ok_or("location_set multiplicity overflow")?;
                            items.push((seq as usize, mult));
                        }
                        eval_sets.push(EvaluatedLocSet {
                            total_count: items.len() as i64,
                            total_ref_sum,
                            items,
                        });
                        Ok(true)
                    },
                )
            }
            _ => Err("unknown hyperedge dictionary kind"),
        }
    }

    pub fn finish_dictionaries_inner(&mut self) -> Result<(), &'static str> {
        if self.dictionaries_ready {
            return Ok(());
        }
        if self.networks_stream.is_started() {
            self.networks_stream.require_complete()?;
        }
        if self.locations_stream.is_started() {
            self.locations_stream.require_complete()?;
        }
        if self.net_sets_stream.is_started() {
            self.net_sets_stream.require_complete()?;
        }
        if self.loc_sets_stream.is_started() {
            self.loc_sets_stream.require_complete()?;
        }
        let net_count = self.networks.len();
        self.eval_net_sets.clear();
        self.eval_net_sets.reserve(self.raw_net_sets.len());
        self.approved_ids_pool.clear();

        let raw_sets = std::mem::take(&mut self.raw_net_sets);
        for (seqs, mults) in raw_sets {
            let mut unapproved_count = 0i64;
            let mut unapproved_ref_sum = 0i64;
            let mut approved_expanded_count = 0i64;
            let mut approved_expanded_ref_sum = 0i64;
            let mut approved_entries = Vec::new();

            for (&seq, &mult) in seqs.iter().zip(mults.iter()) {
                if seq < 0 || (seq as usize) >= net_count || mult <= 0 {
                    return Err("network_seq or multiplicity out of bounds");
                }
                let net_seq = seq as usize;
                let net_key = self.networks[net_seq].as_slice();
                if let Some(ids) = self.approved_by_key.get(net_key) {
                    let k = ids.len() as i64;
                    approved_expanded_count = approved_expanded_count
                        .checked_add(k)
                        .ok_or("approved_expanded_count overflow")?;
                    approved_expanded_ref_sum = approved_expanded_ref_sum
                        .checked_add(
                            k.checked_mul(mult)
                                .ok_or("approved_expanded_ref_sum overflow")?,
                        )
                        .ok_or("approved_expanded_ref_sum overflow")?;
                    let ids_start = self.approved_ids_pool.len();
                    self.approved_ids_pool.extend_from_slice(ids);
                    approved_entries.push(ApprovedNetEntry {
                        net_seq,
                        net_mult: mult,
                        ids_start,
                        ids_len: ids.len(),
                    });
                } else {
                    unapproved_count += 1;
                    unapproved_ref_sum = unapproved_ref_sum
                        .checked_add(mult)
                        .ok_or("unapproved_ref_sum overflow")?;
                }
            }
            self.eval_net_sets.push(EvaluatedNetSet {
                unapproved_count,
                unapproved_ref_sum,
                approved_expanded_count,
                approved_expanded_ref_sum,
                approved_entries,
            });
        }
        self.dictionaries_ready = true;
        Ok(())
    }

    pub fn reset_chunk_inner(&mut self) {
        self.roles_stream.reset();
        self.role_arena.clear();
        self.roles.clear();
        self.role_cursor = 0;
        self.active_role = None;
        self.chunk_finished = false;
    }

    pub fn feed_roles_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.factored.is_some() {
            return Err("cannot stream flat roles on a factored hyperedge mapper");
        }
        if !self.dictionaries_ready {
            return Err("hyperedge dictionaries must be finished before feeding roles");
        }
        if self.chunk_finished {
            return Err("role chunk already finalized; call reset_chunk first");
        }
        let arena = &mut self.role_arena;
        let roles = &mut self.roles;
        let ns_len = self.eval_net_sets.len();
        let ls_len = self.eval_loc_sets.len();
        feed_copy_rows(
            &mut self.roles_stream,
            chunk,
            5,
            "expected 5 columns in source_roles COPY stream",
            |buf, pos| {
                let Some(provider_id) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(is_affiliation) = require_bool_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(resource_id) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(net_set_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(loc_set_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                if net_set_id < 0
                    || (net_set_id as usize) >= ns_len
                    || loc_set_id < 0
                    || (loc_set_id as usize) >= ls_len
                {
                    return Err("role set_id out of bounds");
                }
                roles.push(BufferedRoleRow {
                    provider_id: push_role_span(arena, provider_id)?,
                    is_affiliation,
                    resource_id: push_role_span(arena, resource_id)?,
                    net_set_id: net_set_id as usize,
                    loc_set_id: loc_set_id as usize,
                });
                Ok(true)
            },
        )
    }

    pub fn finish_roles_chunk_inner(&mut self) -> Result<(), &'static str> {
        if self.chunk_finished {
            return Ok(());
        }
        self.roles_stream.require_complete()?;
        self.chunk_finished = true;
        Ok(())
    }

    fn record_role_totals_and_matched_locs(
        &self,
        role: &BufferedRoleRow,
        matched_locs: &mut Vec<usize>,
        totals: &mut PairMappingTotals,
    ) {
        matched_locs.clear();
        let net_set = &self.eval_net_sets[role.net_set_id];
        let loc_set = &self.eval_loc_sets[role.loc_set_id];
        totals.unapproved_pair_rows += net_set.unapproved_count * loc_set.total_count;
        totals.unapproved_reference_rows += net_set.unapproved_ref_sum * loc_set.total_ref_sum;
        if net_set.approved_expanded_count == 0 {
            return;
        }
        let prov_id = role.provider_id.slice(&self.role_arena);
        let mut matched_ref_sum = 0i64;
        for &(loc_seq, loc_mult) in &loc_set.items {
            let loc = &self.locations[loc_seq];
            if self.offices.contains(prov_id, &loc.location_id) {
                matched_locs.push(loc_seq);
                matched_ref_sum += loc_mult;
            }
        }
        let matched_count = matched_locs.len() as i64;
        let unmatched_count = loc_set.total_count - matched_count;
        let unmatched_ref_sum = loc_set.total_ref_sum - matched_ref_sum;
        totals.unmatched_office_pair_rows += net_set.approved_expanded_count * unmatched_count;
        totals.unmatched_office_reference_rows +=
            net_set.approved_expanded_ref_sum * unmatched_ref_sum;
        totals.mapped_pair_rows += net_set.approved_expanded_count * matched_count;
        totals.mapped_reference_rows += net_set.approved_expanded_ref_sum * matched_ref_sum;
    }

    fn open_active_role(&mut self, role_index: usize) -> Option<ActiveHyperedgeRole> {
        let mut matched_locs = Vec::new();
        let mut role_totals = PairMappingTotals::default();
        self.record_role_totals_and_matched_locs(
            &self.roles[role_index],
            &mut matched_locs,
            &mut role_totals,
        );
        self.totals.add_assign(&role_totals);
        if matched_locs.is_empty()
            || self.eval_net_sets[self.roles[role_index].net_set_id]
                .approved_entries
                .is_empty()
        {
            return None;
        }
        Some(ActiveHyperedgeRole {
            role_index,
            matched_locs,
            app_net_cursor: 0,
            net_id_cursor: 0,
            loc_cursor: 0,
        })
    }

    fn emit_active_role_batch(
        &mut self,
        max_rows: usize,
    ) -> Result<(Vec<u8>, usize), &'static str> {
        let Some(mut state) = self.active_role.take() else {
            return Ok((Vec::new(), 0));
        };
        let role = &self.roles[state.role_index];
        let prov_id = role.provider_id.slice(&self.role_arena);
        let rid = role.resource_id.slice(&self.role_arena);
        let (rtype, basis) = role_strings(role.is_affiliation);
        let net_set = &self.eval_net_sets[role.net_set_id];
        let row_bytes = 2usize
            .saturating_add(8)
            .saturating_add(7)
            .saturating_add(4)
            .saturating_add(prov_id.len())
            .saturating_add(20)
            .saturating_add(68);

        let reserve = COPY_HEADER.len() + max_rows.saturating_mul(128).min(MAX_BATCH_BYTES) + 2;
        let mut out = Vec::with_capacity(reserve);
        out.extend_from_slice(COPY_HEADER);
        let mut json_scratch = Vec::with_capacity(256);
        let mut emitted = 0usize;

        'outer: while state.app_net_cursor < net_set.approved_entries.len() {
            let entry = &net_set.approved_entries[state.app_net_cursor];
            let net_key = self.networks[entry.net_seq].as_slice();
            let network_ids =
                &self.approved_ids_pool[entry.ids_start..entry.ids_start + entry.ids_len];
            while state.loc_cursor < state.matched_locs.len() {
                let loc_seq = state.matched_locs[state.loc_cursor];
                let loc = &self.locations[loc_seq];
                let evidence = pair_evidence_id(
                    &self.generation,
                    rtype,
                    rid,
                    net_key,
                    &loc.resource_id,
                    basis,
                    &mut json_scratch,
                );
                while state.net_id_cursor < network_ids.len() {
                    if emitted >= max_rows
                        || out.len().saturating_add(row_bytes).saturating_add(2) > MAX_BATCH_BYTES
                    {
                        if emitted == 0 {
                            self.active_role = Some(state);
                            return Err("membership row exceeds COPY batch byte limit");
                        }
                        break 'outer;
                    }
                    let network_id = network_ids[state.net_id_cursor];
                    let _ = entry.net_mult;
                    out.extend_from_slice(&5i16.to_be_bytes());
                    write_field(&mut out, &network_id.to_be_bytes());
                    write_field(&mut out, b"npi");
                    write_field(&mut out, prov_id);
                    write_field(&mut out, &loc.location_id);
                    write_field(&mut out, &evidence);
                    emitted += 1;
                    state.net_id_cursor += 1;
                }
                state.net_id_cursor = 0;
                state.loc_cursor += 1;
            }
            state.loc_cursor = 0;
            state.app_net_cursor += 1;
        }
        if state.app_net_cursor < net_set.approved_entries.len() {
            self.active_role = Some(state);
        }
        if emitted == 0 {
            return Ok((Vec::new(), 0));
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        Ok((out, emitted))
    }

    fn expand_role_slice(&self, slice: &[BufferedRoleRow]) -> (Vec<u8>, PairMappingTotals, usize) {
        let mut local_buf = Vec::new();
        let mut local_totals = PairMappingTotals::default();
        let mut local_mapped = 0usize;
        let mut matched_locs = Vec::new();
        let mut json_scratch = Vec::with_capacity(256);

        for role in slice {
            self.record_role_totals_and_matched_locs(role, &mut matched_locs, &mut local_totals);
            if matched_locs.is_empty() {
                continue;
            }
            let net_set = &self.eval_net_sets[role.net_set_id];
            if net_set.approved_entries.is_empty() {
                continue;
            }
            let prov_id = role.provider_id.slice(&self.role_arena);
            let rid = role.resource_id.slice(&self.role_arena);
            let (rtype, basis) = role_strings(role.is_affiliation);
            if local_buf.is_empty() {
                local_buf.reserve(matched_locs.len() * 128);
            }
            for entry in &net_set.approved_entries {
                let net_key = self.networks[entry.net_seq].as_slice();
                let network_ids =
                    &self.approved_ids_pool[entry.ids_start..entry.ids_start + entry.ids_len];
                for &loc_seq in &matched_locs {
                    let loc = &self.locations[loc_seq];
                    let evidence = pair_evidence_id(
                        &self.generation,
                        rtype,
                        rid,
                        net_key,
                        &loc.resource_id,
                        basis,
                        &mut json_scratch,
                    );
                    for &network_id in network_ids {
                        local_buf.extend_from_slice(&5i16.to_be_bytes());
                        write_field(&mut local_buf, &network_id.to_be_bytes());
                        write_field(&mut local_buf, b"npi");
                        write_field(&mut local_buf, prov_id);
                        write_field(&mut local_buf, &loc.location_id);
                        write_field(&mut local_buf, &evidence);
                        local_mapped += 1;
                    }
                }
            }
        }
        (local_buf, local_totals, local_mapped)
    }

    pub fn next_membership_batch_bytes(
        &mut self,
        max_rows: usize,
    ) -> Result<(Vec<u8>, usize), &'static str> {
        if self.factored.is_some() {
            return Err("cannot stream flat roles on a factored hyperedge mapper");
        }
        self.roles_stream.require_complete()?;
        let limit = max_rows.max(1);
        let single_cap = limit.min(MAX_NORMAL_ROLE_MEMBERSHIPS);

        loop {
            if self.active_role.is_some() {
                let (bytes, count) = self.emit_active_role_batch(limit)?;
                if count > 0 {
                    return Ok((bytes, count));
                }
                continue;
            }
            if self.role_cursor >= self.roles.len() {
                return Ok((Vec::new(), 0));
            }
            let start = self.role_cursor;
            let mut est_rows = 0usize;
            let mut opened_active = false;
            while self.role_cursor < self.roles.len()
                && (self.role_cursor - start) < MAX_EMPTY_ROLES_PER_SLICE
            {
                let role = &self.roles[self.role_cursor];
                let role_upper = (self.eval_net_sets[role.net_set_id].approved_expanded_count
                    as usize)
                    .saturating_mul(self.eval_loc_sets[role.loc_set_id].total_count as usize);
                if role_upper > single_cap {
                    if self.role_cursor == start {
                        let idx = self.role_cursor;
                        self.role_cursor += 1;
                        self.active_role = self.open_active_role(idx);
                        opened_active = true;
                    }
                    break;
                }
                let next_est = est_rows.saturating_add(role_upper);
                if self.role_cursor > start
                    && (next_est > limit || next_est.saturating_mul(128) > MAX_BATCH_BYTES)
                {
                    break;
                }
                est_rows = next_est;
                self.role_cursor += 1;
            }
            if opened_active {
                continue;
            }
            let batch_roles = &self.roles[start..self.role_cursor];
            let part_outputs: Vec<(Vec<u8>, PairMappingTotals, usize)> =
                if batch_roles.len() >= ROLE_SLICE_SIZE {
                    batch_roles
                        .par_chunks(ROLE_SLICE_SIZE)
                        .map(|slice| self.expand_role_slice(slice))
                        .collect()
                } else {
                    vec![self.expand_role_slice(batch_roles)]
                };
            let mut body_bytes = 0usize;
            let mut mapped_rows = 0usize;
            for (buf, part_totals, mapped) in &part_outputs {
                body_bytes += buf.len();
                mapped_rows += *mapped;
                self.totals.add_assign(part_totals);
            }
            if mapped_rows == 0 {
                continue;
            }
            let mut out = Vec::with_capacity(COPY_HEADER.len() + body_bytes + 2);
            out.extend_from_slice(COPY_HEADER);
            for (buf, _, _) in part_outputs {
                out.extend_from_slice(&buf);
            }
            out.extend_from_slice(&(-1i16).to_be_bytes());
            return Ok((out, mapped_rows));
        }
    }

    pub fn approved_keys_inner(&self) -> Result<Vec<String>, &'static str> {
        let mut keys = Vec::with_capacity(self.approved_by_key.len());
        for key in self.approved_by_key.keys() {
            let text = std::str::from_utf8(key)
                .map_err(|_| "invalid UTF-8 source_key in approved bindings")?;
            keys.push(text.to_owned());
        }
        Ok(keys)
    }
}
