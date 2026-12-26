// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Factored Stage 6A hyperedge accumulation into deduplicated network sets per office.
//!
//! Avoids materializing `roles x networks` flat membership rows by preserving the
//! Stage 4 network-set factorization per matched `(provider_id, location_id)` office
//! while computing exact raw/mapped pair and reference counters in `O(1)` per role.

use super::array_codec::{decode_pg_i32_array, require_bool_field, write_i32_array_field};
use super::hyperedge_mapper::TypedHyperedgeMapper;
use super::pair_mapper::{OfficeKeySet, TypedPairMapper};
use super::pair_producer::feed_copy_rows;
use super::{
    require_i32_field, require_i64_field, require_non_null_field, require_uuid_field, write_field,
    CopyStreamState, FastHashMap,
};
use crate::network_membership_codec::COPY_HEADER;

pub(crate) fn encode_pg_i32_array(out: &mut Vec<u8>, ids: &[i32]) {
    let count = i32::try_from(ids.len()).expect("int4[] length overflow");
    let payload_bytes = ids.len().checked_mul(8).expect("int4[] byte size overflow");
    let array_len = 20usize
        .checked_add(payload_bytes)
        .and_then(|n| i32::try_from(n).ok())
        .expect("int4[] field size overflow");
    let total_bytes = 24usize
        .checked_add(payload_bytes)
        .expect("int4[] total size overflow");
    let base = out.len();
    out.resize(base + total_bytes, 0);
    let dst = &mut out[base..];
    dst[0..4].copy_from_slice(&array_len.to_be_bytes());
    dst[4..8].copy_from_slice(&1i32.to_be_bytes());
    dst[8..12].copy_from_slice(&0i32.to_be_bytes());
    dst[12..16].copy_from_slice(&23i32.to_be_bytes());
    dst[16..20].copy_from_slice(&count.to_be_bytes());
    dst[20..24].copy_from_slice(&1i32.to_be_bytes());
    let (slots, remainder) = dst[24..].as_chunks_mut::<8>();
    debug_assert!(remainder.is_empty());
    for (slot, &id) in slots.iter_mut().zip(ids.iter()) {
        let packed = (4u64 << 32) | (id as u32 as u64);
        *slot = packed.to_be_bytes();
    }
}

#[derive(Clone, Default)]
pub(super) enum OfficeNetSets {
    #[default]
    Empty,
    One(u32, u32),
    Small(Vec<(u32, u32)>),
    Large(FastHashMap<u32, u32>),
}

impl OfficeNetSets {
    #[inline]
    pub(super) fn insert(&mut self, net_set_id: u32) -> Result<(), &'static str> {
        match self {
            Self::Empty => *self = Self::One(net_set_id, 1),
            Self::One(existing, count) => {
                if *existing == net_set_id {
                    *count = count
                        .checked_add(1)
                        .ok_or("factored office network_set count overflow")?;
                } else {
                    let first = (*existing, *count);
                    *self = Self::Small(vec![first, (net_set_id, 1)]);
                }
            }
            Self::Small(list) => {
                if let Some((_, count)) = list.iter_mut().find(|(id, _)| *id == net_set_id) {
                    *count = count
                        .checked_add(1)
                        .ok_or("factored office network_set count overflow")?;
                } else if list.len() >= 16 {
                    let mut map: FastHashMap<u32, u32> = list.iter().copied().collect();
                    map.insert(net_set_id, 1);
                    *self = Self::Large(map);
                } else {
                    list.push((net_set_id, 1));
                }
            }
            Self::Large(map) => {
                let entry = map.entry(net_set_id).or_insert(0);
                *entry = entry
                    .checked_add(1)
                    .ok_or("factored office network_set count overflow")?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum LocalNetSetCache {
    Uncomputed,
    Uniform { local_set_idx: u32, len: i64 },
    Weighted,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FactoredPhase {
    Accumulating,
    PreparedLocal,
    Finalized,
    Failed,
}

#[derive(Default)]
pub(super) struct LocalNetworkSetInterner {
    pub(super) sets: Vec<Box<[i32]>>,
    by_set: FastHashMap<Box<[i32]>, u32>,
}

impl LocalNetworkSetInterner {
    pub(super) fn intern_sorted_unique(&mut self, ids: &[i32]) -> Result<u32, &'static str> {
        if ids.is_empty() {
            return Err("network_ids set must not be empty");
        }
        let mut prev = 0i32;
        for &id in ids {
            if id <= prev {
                return Err("network_ids must be strictly increasing positive integers");
            }
            prev = id;
        }
        if let Some(&existing) = self.by_set.get(ids) {
            return Ok(existing);
        }
        let next_idx =
            u32::try_from(self.sets.len()).map_err(|_| "local network_set_id capacity exceeded")?;
        let owned: Box<[i32]> = ids.to_vec().into_boxed_slice();
        self.sets.push(owned.clone());
        self.by_set.insert(owned, next_idx);
        Ok(next_idx)
    }
}

pub(super) fn emit_weighted_office_sets<S: Copy, F>(
    office_idx: u32,
    expected_rows: i64,
    counts: &mut [(i32, i64)],
    group_ids: &mut Vec<i32>,
    intern: &mut F,
    output_rows: &mut Vec<(u32, S, i64)>,
) -> Result<(), &'static str>
where
    F: FnMut(&[i32]) -> Result<S, &'static str>,
{
    if counts.is_empty() {
        return Err("factored office has positive rows but no network sets");
    }
    counts.sort_unstable_by_key(|&(id, count)| (count, id));
    let mut emitted_rows = 0i64;
    let mut cursor = 0usize;
    while cursor < counts.len() {
        let repeat = counts[cursor].1;
        if repeat <= 0 {
            return Err("factored office network multiplicity must be positive");
        }
        group_ids.clear();
        while cursor < counts.len() && counts[cursor].1 == repeat {
            group_ids.push(counts[cursor].0);
            cursor += 1;
        }
        let set_id = intern(group_ids)?;
        let rows = repeat
            .checked_mul(group_ids.len() as i64)
            .ok_or("factored office membership_rows overflow")?;
        emitted_rows = emitted_rows
            .checked_add(rows)
            .ok_or("factored office membership_rows overflow")?;
        output_rows.push((office_idx, set_id, rows));
    }
    if emitted_rows != expected_rows {
        return Err("factored office membership_rows accounting mismatch");
    }
    Ok(())
}

pub(super) struct FactoredHyperedgeState {
    office_rows: Vec<i64>,
    office_net_sets: Vec<OfficeNetSets>,
    local_sets: Vec<Box<[i32]>>,
    local_output_rows: Vec<(u32, u32, i64)>,
    local_to_global: Vec<i32>,
    output_cursor: usize,
    chunk_in_progress: bool,
    chunk_failed: bool,
    phase: FactoredPhase,
}

impl FactoredHyperedgeState {
    fn new(office_count: usize) -> Self {
        Self {
            office_rows: vec![0i64; office_count],
            office_net_sets: vec![OfficeNetSets::Empty; office_count],
            local_sets: Vec::new(),
            local_output_rows: Vec::new(),
            local_to_global: Vec::new(),
            output_cursor: 0,
            chunk_in_progress: false,
            chunk_failed: false,
            phase: FactoredPhase::Accumulating,
        }
    }
}

#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct FactoredNetworkSetInterner {
    sets: Vec<(i32, Box<[i32]>)>,
    by_set: FastHashMap<Box<[i32]>, i32>,
    next_id: i32,
    seeding_started: bool,
    seeding_closed: bool,
    seed_stream: CopyStreamState,
    seed_scratch: Vec<i32>,
    seeded_total_rows: i64,
    seeded_count: usize,
    seed_failed: bool,
    copy_cursor: usize,
}

impl Default for FactoredNetworkSetInterner {
    fn default() -> Self {
        Self {
            sets: Vec::new(),
            by_set: FastHashMap::default(),
            next_id: 1,
            seeding_started: false,
            seeding_closed: false,
            seed_stream: CopyStreamState::default(),
            seed_scratch: Vec::new(),
            seeded_total_rows: 0,
            seeded_count: 0,
            seed_failed: false,
            copy_cursor: 0,
        }
    }
}

impl FactoredNetworkSetInterner {
    pub fn new_inner() -> Self {
        Self::default()
    }

    pub fn set_count_inner(&self) -> usize {
        self.sets.len()
    }

    pub fn feed_seeded_sets_copy_bytes_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.seeding_closed || self.copy_cursor > 0 {
            return Err("network set interner seeding is closed");
        }
        if self.seed_failed {
            return Err("network set interner seeding previously failed");
        }
        self.seeding_started = true;
        let sets = &mut self.sets;
        let by_set = &mut self.by_set;
        let next_id = &mut self.next_id;
        let scratch = &mut self.seed_scratch;
        let seeded_total_rows = &mut self.seeded_total_rows;
        let seeded_count = &mut self.seeded_count;
        let result = feed_copy_rows(
            &mut self.seed_stream,
            chunk,
            4,
            "expected 4 columns in seeded network_set_dict COPY stream",
            |buf, pos| {
                let Some(set_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(set_rows) = require_i64_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(has_nonpositive) = require_bool_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(arr_bytes) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                if set_id < *next_id {
                    return Err(
                        "seeded network_set_id must be strictly increasing positive integers",
                    );
                }
                if has_nonpositive || set_rows <= 0 {
                    return Err("seeded network_set_dict has non-positive membership rows");
                }
                scratch.clear();
                decode_pg_i32_array(arr_bytes, scratch)?;
                if scratch.is_empty() {
                    return Err("seeded network_ids set must not be empty");
                }
                let mut prev = 0i32;
                for &id in scratch.iter() {
                    if id <= prev {
                        return Err(
                            "seeded network_ids must be strictly increasing positive integers",
                        );
                    }
                    prev = id;
                }
                if set_rows % (scratch.len() as i64) != 0 {
                    return Err(
                        "seeded network_set membership_rows not divisible by set cardinality",
                    );
                }
                if by_set.contains_key(scratch.as_slice()) {
                    return Err("duplicate network_ids in seeded network_set_dict");
                }
                let owned: Box<[i32]> = scratch.as_slice().into();
                *seeded_total_rows = seeded_total_rows
                    .checked_add(set_rows)
                    .ok_or("seeded network_set membership_rows overflow")?;
                *next_id = set_id
                    .checked_add(1)
                    .ok_or("seeded network_set_id capacity exceeded")?;
                sets.push((set_id, owned.clone()));
                by_set.insert(owned, set_id);
                *seeded_count += 1;
                Ok(true)
            },
        );
        if result.is_err() {
            self.seed_failed = true;
        }
        result
    }

    pub fn finish_seeded_sets_inner(
        &mut self,
        max_set_id: i32,
    ) -> Result<(i64, usize, i32), &'static str> {
        if self.seeding_closed || self.copy_cursor > 0 {
            return Err("network set interner seeding is closed");
        }
        if self.seed_failed {
            return Err("network set interner seeding previously failed");
        }
        if max_set_id <= 0 {
            self.seed_failed = true;
            return Err("max_set_id must be positive");
        }
        if let Err(err) = self.seed_stream.require_complete() {
            self.seed_failed = true;
            return Err(err);
        }
        self.seed_stream.reset();
        self.seed_scratch.clear();
        self.seed_scratch.shrink_to_fit();
        let max_seeded = if self.seeded_count > 0 {
            self.next_id - 1
        } else {
            0
        };
        if max_seeded > max_set_id {
            self.seed_failed = true;
            return Err("seeded network_set_id exceeds density cap");
        }
        self.seeding_closed = true;
        Ok((self.seeded_total_rows, self.seeded_count, max_seeded))
    }

    pub fn intern_sorted_unique(&mut self, ids: &[i32]) -> Result<i32, &'static str> {
        if self.seed_failed {
            return Err("network set interner seeding previously failed");
        }
        if self.seeding_started && !self.seeding_closed {
            self.seed_failed = true;
            return Err("seeded network_set_dict stream not finalized");
        }
        self.seeding_closed = true;
        if ids.is_empty() {
            return Err("network_ids set must not be empty");
        }
        let mut prev = 0i32;
        for &id in ids {
            if id <= prev {
                return Err("network_ids must be strictly increasing positive integers");
            }
            prev = id;
        }
        if let Some(&existing) = self.by_set.get(ids) {
            return Ok(existing);
        }
        let next_id = self.next_id;
        self.next_id = next_id
            .checked_add(1)
            .ok_or("network_set_id capacity exceeded")?;
        let owned: Box<[i32]> = ids.to_vec().into_boxed_slice();
        self.sets.push((next_id, owned.clone()));
        self.by_set.insert(owned, next_id);
        Ok(next_id)
    }

    pub fn intern_unsorted(&mut self, mut ids: Vec<i32>) -> Result<i32, &'static str> {
        ids.sort_unstable();
        ids.dedup();
        self.intern_sorted_unique(&ids)
    }

    pub fn take_set_dict_copy_chunk_inner(
        &mut self,
        max_bytes: usize,
    ) -> Result<Option<Vec<u8>>, &'static str> {
        if self.seed_failed {
            return Err("network set interner seeding previously failed");
        }
        if self.seeding_started && !self.seeding_closed {
            self.seed_failed = true;
            return Err("seeded network_set_dict stream not finalized");
        }
        self.seeding_closed = true;
        if self.copy_cursor >= self.sets.len() {
            return Ok(None);
        }
        let budget = max_bytes.max(256);
        let mut out = Vec::with_capacity(budget.min(4 * 1024 * 1024));
        out.extend_from_slice(COPY_HEADER);
        let mut emitted = 0usize;
        while self.copy_cursor < self.sets.len() {
            let (set_id, ref ids) = self.sets[self.copy_cursor];
            let row_bytes = 2 + 8 + 4 + 20 + 8 * ids.len();
            if emitted > 0 && out.len() + row_bytes + 2 > budget {
                break;
            }
            out.extend_from_slice(&2i16.to_be_bytes());
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&set_id.to_be_bytes());
            write_i32_array_field(&mut out, ids)?;
            self.copy_cursor += 1;
            emitted += 1;
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        Ok(Some(out))
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl FactoredNetworkSetInterner {
    #[new]
    fn py_new() -> Self {
        Self::new_inner()
    }

    fn set_count(&self) -> usize {
        self.set_count_inner()
    }

    fn intern(&mut self, ids: Vec<i32>) -> pyo3::PyResult<i32> {
        self.intern_unsorted(ids)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_seeded_sets_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| {
            self.feed_seeded_sets_copy_bytes_inner(bytes)
        })
    }

    fn finish_seeded_sets(&mut self, max_set_id: i32) -> pyo3::PyResult<(i64, usize, i32)> {
        self.finish_seeded_sets_inner(max_set_id)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn take_set_dict_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        max_bytes: usize,
    ) -> pyo3::PyResult<Option<pyo3::Bound<'py, pyo3::types::PyBytes>>> {
        let chunk = py
            .detach(|| self.take_set_dict_copy_chunk_inner(max_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(chunk.map(|bytes| pyo3::types::PyBytes::new(py, &bytes)))
    }
}

fn emit_factored_office_copy_chunk<S: Copy, F>(
    offices: &OfficeKeySet,
    output_rows: &mut Vec<(u32, S, i64)>,
    output_cursor: &mut usize,
    max_bytes: usize,
    resolve_set_id: F,
) -> Result<Option<Vec<u8>>, &'static str>
where
    F: Fn(S) -> Result<i32, &'static str>,
{
    if *output_cursor >= output_rows.len() {
        return Ok(None);
    }
    let budget = max_bytes.max(256);
    let mut out = Vec::with_capacity(budget.min(4 * 1024 * 1024));
    out.extend_from_slice(COPY_HEADER);
    let mut emitted = 0usize;
    while *output_cursor < output_rows.len() {
        let (office_idx, raw_set_id, rows) = output_rows[*output_cursor];
        let set_id = resolve_set_id(raw_set_id)?;
        let (prov_id, loc_id) = offices.entry_at(office_idx as usize);
        let row_bytes = 2 + 7 + 4 + prov_id.len() + 20 + 8 + 12;
        if emitted > 0 && out.len() + row_bytes + 2 > budget {
            break;
        }
        out.extend_from_slice(&5i16.to_be_bytes());
        write_field(&mut out, b"npi");
        write_field(&mut out, prov_id);
        write_field(&mut out, loc_id);
        write_field(&mut out, &set_id.to_be_bytes());
        write_field(&mut out, &rows.to_be_bytes());
        *output_cursor += 1;
        emitted += 1;
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    if *output_cursor >= output_rows.len() {
        *output_rows = Vec::new();
    }
    Ok(Some(out))
}

fn compact_weighted_u32_nets(nets: &mut Vec<(i32, u32)>) -> Result<(), &'static str> {
    if nets.is_empty() {
        return Ok(());
    }
    nets.sort_unstable_by_key(|&(id, _)| id);
    let mut write = 0usize;
    for read in 1..nets.len() {
        let (id, count) = nets[read];
        if nets[write].0 == id {
            nets[write].1 = nets[write]
                .1
                .checked_add(count)
                .ok_or("factored pair network multiplicity overflow")?;
        } else {
            write += 1;
            nets[write] = (id, count);
        }
    }
    nets.truncate(write + 1);
    Ok(())
}

fn insert_weighted_network_ids(
    nets: &mut Vec<(i32, u32)>,
    ids: &[i32],
) -> Result<bool, &'static str> {
    if nets.len() <= 32 && nets.len() + ids.len() <= 32 {
        for &id in ids {
            if let Some((_, count)) = nets.iter_mut().find(|(existing, _)| *existing == id) {
                *count = count
                    .checked_add(1)
                    .ok_or("factored pair network multiplicity overflow")?;
            } else {
                nets.push((id, 1));
            }
        }
        return Ok(false);
    }
    if nets.len() + ids.len() > nets.capacity() {
        compact_weighted_u32_nets(nets)?;
    }
    for &id in ids {
        nets.push((id, 1));
    }
    Ok(true)
}

pub(super) struct FactoredPairState {
    office_rows: Vec<i64>,
    office_nets: Vec<Vec<(i32, u32)>>,
    dirty_large_offices: Vec<u32>,
    dirty_bits: Vec<u64>,
    output_rows: Vec<(u32, i32, i64)>,
    output_cursor: usize,
    chunk_in_progress: bool,
    chunk_failed: bool,
    finished: bool,
}

impl FactoredPairState {
    fn new(office_count: usize) -> Self {
        Self {
            office_rows: vec![0; office_count],
            office_nets: vec![Vec::new(); office_count],
            dirty_large_offices: Vec::new(),
            dirty_bits: vec![0; office_count.div_ceil(64)],
            output_rows: Vec::new(),
            output_cursor: 0,
            chunk_in_progress: false,
            chunk_failed: false,
            finished: false,
        }
    }

    fn mark_dirty(&mut self, office_idx: usize) {
        let word = office_idx / 64;
        let mask = 1u64 << (office_idx & 63);
        if (self.dirty_bits[word] & mask) == 0 {
            self.dirty_bits[word] |= mask;
            self.dirty_large_offices.push(office_idx as u32);
        }
    }

    fn compact_dirty(&mut self) -> Result<(), &'static str> {
        if self.dirty_large_offices.is_empty() {
            return Ok(());
        }
        for idx in self.dirty_large_offices.drain(..) {
            let office_idx = idx as usize;
            self.dirty_bits[office_idx / 64] &= !(1u64 << (office_idx & 63));
            let nets = &mut self.office_nets[office_idx];
            compact_weighted_u32_nets(nets)?;
            if nets.capacity() > 64 && nets.capacity() > nets.len().saturating_mul(2) {
                nets.shrink_to_fit();
            }
        }
        Ok(())
    }
}

impl TypedPairMapper {
    pub fn feed_pairs_factored_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        let office_count = self.offices.len();
        let state = self
            .factored
            .get_or_insert_with(|| FactoredPairState::new(office_count));
        if state.finished {
            return Err("factored pair mapper already finished");
        }
        if state.chunk_failed {
            return Err("factored pair mapper chunk previously failed");
        }
        state.chunk_in_progress = true;
        let approved_by_key = &self.approved_by_key;
        let offices = &self.offices;
        let totals = &mut self.totals;
        let result = feed_copy_rows(
            &mut self.chunk_stream,
            chunk,
            5,
            "expected 5 columns in factored source_pairs COPY stream",
            |buf, pos| {
                let Some(network_source_key) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(provider_system) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(provider_id) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(location_id) = require_uuid_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(reference_rows) = require_i64_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(network_ids) = approved_by_key.get(network_source_key) else {
                    totals.unapproved_pair_rows += 1;
                    totals.unapproved_reference_rows += reference_rows;
                    return Ok(true);
                };
                let mult = network_ids.len() as i64;
                if provider_system != b"npi" {
                    return Err("factored pair mapper requires npi provider_system");
                }
                let Some(office_idx) = offices.index_of(provider_id, &location_id) else {
                    totals.unmatched_office_pair_rows += mult;
                    totals.unmatched_office_reference_rows += mult * reference_rows;
                    return Ok(true);
                };
                totals.mapped_pair_rows += mult;
                totals.mapped_reference_rows += mult * reference_rows;
                state.office_rows[office_idx] = state.office_rows[office_idx]
                    .checked_add(mult)
                    .ok_or("factored office membership_rows overflow")?;
                if insert_weighted_network_ids(&mut state.office_nets[office_idx], network_ids)? {
                    state.mark_dirty(office_idx);
                }
                Ok(true)
            },
        );
        if result.is_err() {
            state.chunk_failed = true;
        }
        result
    }

    pub fn finish_pairs_factored_chunk_inner(&mut self) -> Result<(), &'static str> {
        if self.factored.as_ref().is_some_and(|s| s.chunk_failed) {
            return Err("factored pair mapper chunk previously failed");
        }
        if let Err(err) = self.chunk_stream.require_complete() {
            if let Some(state) = self.factored.as_mut() {
                state.chunk_failed = true;
            }
            return Err(err);
        }
        self.chunk_stream.reset();
        if let Some(state) = self.factored.as_mut() {
            state.chunk_in_progress = false;
            if let Err(err) = state.compact_dirty() {
                state.chunk_failed = true;
                return Err(err);
            }
        }
        Ok(())
    }

    pub fn finish_factored_inner(
        &mut self,
        interner: &mut FactoredNetworkSetInterner,
    ) -> Result<usize, &'static str> {
        let office_count = self.offices.len();
        let state = self
            .factored
            .get_or_insert_with(|| FactoredPairState::new(office_count));
        if state.finished {
            return Err("factored pair mapper already finished");
        }
        if state.chunk_failed || state.chunk_in_progress {
            return Err("factored pair mapper has an unfinished or failed COPY chunk");
        }
        state.finished = true;
        let office_rows = std::mem::take(&mut state.office_rows);
        let office_nets = std::mem::take(&mut state.office_nets);
        let mut counts_scratch: Vec<(i32, i64)> = Vec::new();
        let mut group_ids: Vec<i32> = Vec::new();
        let mut output_rows = Vec::new();
        for (office_idx, (&rows, mut nets)) in office_rows.iter().zip(office_nets).enumerate() {
            if rows == 0 {
                continue;
            }
            compact_weighted_u32_nets(&mut nets)?;
            counts_scratch.clear();
            counts_scratch.extend(nets.into_iter().map(|(id, count)| (id, count as i64)));
            let mut intern = |ids: &[i32]| interner.intern_sorted_unique(ids);
            emit_weighted_office_sets(
                office_idx as u32,
                rows,
                &mut counts_scratch,
                &mut group_ids,
                &mut intern,
                &mut output_rows,
            )?;
        }
        let total = output_rows.len();
        state.output_rows = output_rows;
        state.output_cursor = 0;
        Ok(total)
    }

    pub fn take_factored_office_copy_chunk_inner(
        &mut self,
        max_bytes: usize,
    ) -> Result<Option<Vec<u8>>, &'static str> {
        let Some(state) = self.factored.as_mut() else {
            return Err("factored pair mapper has not been finalized");
        };
        if !state.finished {
            return Err("factored pair mapper has not been finalized");
        }
        emit_factored_office_copy_chunk(
            &self.offices,
            &mut state.output_rows,
            &mut state.output_cursor,
            max_bytes,
            Ok,
        )
    }
}

impl TypedHyperedgeMapper {
    pub fn feed_roles_factored_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.feed_roles_factored_with_layout(chunk, false)
    }

    pub fn feed_roles_factored_compact_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.feed_roles_factored_with_layout(chunk, true)
    }

    fn feed_roles_factored_with_layout(
        &mut self,
        chunk: &[u8],
        compact_columns: bool,
    ) -> Result<(), &'static str> {
        if !self.dictionaries_ready {
            return Err("hyperedge dictionaries must be finished before feeding roles");
        }
        if self.has_flat_roles_state() {
            return Err("cannot stream factored roles on a flat hyperedge mapper");
        }
        let office_count = self.offices.len();
        let state = self
            .factored
            .get_or_insert_with(|| FactoredHyperedgeState::new(office_count));
        if state.phase != FactoredPhase::Accumulating {
            return Err("factored hyperedge mapper already finished");
        }
        if state.chunk_failed {
            return Err("factored hyperedge mapper chunk previously failed");
        }
        state.chunk_in_progress = true;
        let eval_net_sets = &self.eval_net_sets;
        let eval_loc_sets = &self.eval_loc_sets;
        let locations = &self.locations;
        let offices = &self.offices;
        let totals = &mut self.totals;
        let ns_len = eval_net_sets.len();
        let ls_len = eval_loc_sets.len();
        let expected_cols = if compact_columns { 3 } else { 5 };
        let col_error = if compact_columns {
            "expected 3 columns in compact factored source_roles COPY stream"
        } else {
            "expected 5 columns in source_roles COPY stream"
        };

        let result = feed_copy_rows(
            &mut self.roles_stream,
            chunk,
            expected_cols,
            col_error,
            |buf, pos| {
                let Some(provider_id) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                if !compact_columns {
                    let Some(_is_affiliation) = require_bool_field(buf, pos)? else {
                        return Ok(false);
                    };
                    let Some(_resource_id) = require_non_null_field(buf, pos)? else {
                        return Ok(false);
                    };
                }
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
                let net_set = &eval_net_sets[net_set_id as usize];
                let loc_set = &eval_loc_sets[loc_set_id as usize];
                totals.unapproved_pair_rows += net_set.unapproved_count * loc_set.total_count;
                totals.unapproved_reference_rows +=
                    net_set.unapproved_ref_sum * loc_set.total_ref_sum;
                if net_set.approved_expanded_count == 0 {
                    return Ok(true);
                }
                let mut matched_count = 0i64;
                let mut matched_ref_sum = 0i64;
                for &(loc_seq, loc_mult) in &loc_set.items {
                    let loc = &locations[loc_seq];
                    if let Some(office_idx) = offices.index_of(provider_id, &loc.location_id) {
                        matched_count += 1;
                        matched_ref_sum += loc_mult;
                        state.office_rows[office_idx] = state.office_rows[office_idx]
                            .checked_add(net_set.approved_expanded_count)
                            .ok_or("factored office membership_rows overflow")?;
                        state.office_net_sets[office_idx].insert(net_set_id as u32)?;
                    }
                }
                let unmatched_count = loc_set.total_count - matched_count;
                let unmatched_ref_sum = loc_set.total_ref_sum - matched_ref_sum;
                totals.unmatched_office_pair_rows +=
                    net_set.approved_expanded_count * unmatched_count;
                totals.unmatched_office_reference_rows +=
                    net_set.approved_expanded_ref_sum * unmatched_ref_sum;
                totals.mapped_pair_rows += net_set.approved_expanded_count * matched_count;
                totals.mapped_reference_rows += net_set.approved_expanded_ref_sum * matched_ref_sum;
                Ok(true)
            },
        );
        if result.is_err() {
            state.chunk_failed = true;
        }
        result
    }

    pub fn finish_roles_factored_chunk_inner(&mut self) -> Result<(), &'static str> {
        if self
            .factored
            .as_ref()
            .is_some_and(|s| s.phase != FactoredPhase::Accumulating)
        {
            return Err("factored hyperedge mapper already finished");
        }
        if self.factored.as_ref().is_some_and(|s| s.chunk_failed) {
            return Err("factored hyperedge mapper chunk previously failed");
        }
        if let Err(err) = self.roles_stream.require_complete() {
            if let Some(state) = self.factored.as_mut() {
                state.chunk_failed = true;
            }
            return Err(err);
        }
        self.roles_stream.reset();
        if let Some(state) = self.factored.as_mut() {
            state.chunk_in_progress = false;
        }
        Ok(())
    }

    pub fn is_factored_locally_prepared_inner(&self) -> bool {
        self.factored
            .as_ref()
            .is_some_and(|s| s.phase == FactoredPhase::PreparedLocal)
    }

    pub fn prepare_factored_local_inner(&mut self) -> Result<usize, &'static str> {
        if !self.dictionaries_ready {
            return Err(
                "hyperedge dictionaries must be finished before finalizing factored output",
            );
        }
        if self.has_flat_roles_state() {
            return Err("cannot prepare factored output on a flat hyperedge mapper");
        }
        let office_count = self.offices.len();
        let state = self
            .factored
            .get_or_insert_with(|| FactoredHyperedgeState::new(office_count));
        match state.phase {
            FactoredPhase::Accumulating => {}
            FactoredPhase::PreparedLocal => {
                return Err("factored hyperedge mapper already prepared locally");
            }
            FactoredPhase::Finalized => {
                return Err("factored hyperedge mapper already finished");
            }
            FactoredPhase::Failed => {
                return Err("factored hyperedge mapper previously failed");
            }
        }
        if state.chunk_failed || state.chunk_in_progress {
            return Err("factored hyperedge mapper has an unfinished or failed COPY chunk");
        }
        state.phase = FactoredPhase::Failed;
        let office_rows = std::mem::take(&mut state.office_rows);
        let office_net_sets = std::mem::take(&mut state.office_net_sets);

        let mut local_interner = LocalNetworkSetInterner::default();
        let mut local_cache = vec![LocalNetSetCache::Uncomputed; self.eval_net_sets.len()];
        let mut counts_map: FastHashMap<i32, i64> = FastHashMap::default();
        let mut counts_scratch: Vec<(i32, i64)> = Vec::new();
        let mut group_ids: Vec<i32> = Vec::new();
        let mut local_output_rows = Vec::new();
        let approved_ids_pool = &self.approved_ids_pool;
        let eval_net_sets = &self.eval_net_sets;

        let accumulate_weighted_set_ids = |ns_idx: usize,
                                           role_count: i64,
                                           dst: &mut FastHashMap<i32, i64>|
         -> Result<(), &'static str> {
            for entry in &eval_net_sets[ns_idx].approved_entries {
                for &id in &approved_ids_pool[entry.ids_start..entry.ids_start + entry.ids_len] {
                    let acc = dst.entry(id).or_insert(0);
                    *acc = acc
                        .checked_add(role_count)
                        .ok_or("factored office network multiplicity overflow")?;
                }
            }
            Ok(())
        };

        for (office_idx, (&rows, net_sets)) in
            office_rows.iter().zip(office_net_sets.iter()).enumerate()
        {
            if rows == 0 {
                continue;
            }
            match net_sets {
                OfficeNetSets::Empty => {
                    return Err("factored office has positive rows but no network sets");
                }
                OfficeNetSets::One(ns_id, role_count) => {
                    let ns_idx = *ns_id as usize;
                    let cached = match local_cache[ns_idx] {
                        LocalNetSetCache::Uncomputed => {
                            group_ids.clear();
                            for entry in &eval_net_sets[ns_idx].approved_entries {
                                group_ids.extend_from_slice(
                                    &approved_ids_pool
                                        [entry.ids_start..entry.ids_start + entry.ids_len],
                                );
                            }
                            group_ids.sort_unstable();
                            let entry = if group_ids.windows(2).all(|pair| pair[0] != pair[1]) {
                                let local_set_idx =
                                    local_interner.intern_sorted_unique(&group_ids)?;
                                LocalNetSetCache::Uniform {
                                    local_set_idx,
                                    len: group_ids.len() as i64,
                                }
                            } else {
                                LocalNetSetCache::Weighted
                            };
                            local_cache[ns_idx] = entry;
                            entry
                        }
                        existing => existing,
                    };
                    if let LocalNetSetCache::Uniform { local_set_idx, len } = cached {
                        let expected = (*role_count as i64)
                            .checked_mul(len)
                            .ok_or("factored office membership_rows overflow")?;
                        if expected != rows {
                            return Err("factored office membership_rows accounting mismatch");
                        }
                        local_output_rows.push((office_idx as u32, local_set_idx, rows));
                    } else {
                        counts_map.clear();
                        accumulate_weighted_set_ids(ns_idx, *role_count as i64, &mut counts_map)?;
                        counts_scratch.clear();
                        counts_scratch.extend(counts_map.drain());
                        let mut intern_local =
                            |ids: &[i32]| local_interner.intern_sorted_unique(ids);
                        emit_weighted_office_sets(
                            office_idx as u32,
                            rows,
                            &mut counts_scratch,
                            &mut group_ids,
                            &mut intern_local,
                            &mut local_output_rows,
                        )?;
                    }
                }
                OfficeNetSets::Small(entries) => {
                    counts_map.clear();
                    for &(ns_id, role_count) in entries {
                        accumulate_weighted_set_ids(
                            ns_id as usize,
                            role_count as i64,
                            &mut counts_map,
                        )?;
                    }
                    counts_scratch.clear();
                    counts_scratch.extend(counts_map.drain());
                    let mut intern_local = |ids: &[i32]| local_interner.intern_sorted_unique(ids);
                    emit_weighted_office_sets(
                        office_idx as u32,
                        rows,
                        &mut counts_scratch,
                        &mut group_ids,
                        &mut intern_local,
                        &mut local_output_rows,
                    )?;
                }
                OfficeNetSets::Large(map) => {
                    counts_map.clear();
                    for (&ns_id, &role_count) in map {
                        accumulate_weighted_set_ids(
                            ns_id as usize,
                            role_count as i64,
                            &mut counts_map,
                        )?;
                    }
                    counts_scratch.clear();
                    counts_scratch.extend(counts_map.drain());
                    let mut intern_local = |ids: &[i32]| local_interner.intern_sorted_unique(ids);
                    emit_weighted_office_sets(
                        office_idx as u32,
                        rows,
                        &mut counts_scratch,
                        &mut group_ids,
                        &mut intern_local,
                        &mut local_output_rows,
                    )?;
                }
            }
        }

        let total_rows = local_output_rows.len();
        state.local_sets = local_interner.sets;
        state.local_output_rows = local_output_rows;
        state.output_cursor = 0;
        state.phase = FactoredPhase::PreparedLocal;
        self.release_factored_inputs();
        Ok(total_rows)
    }

    pub fn intern_prepared_factored_inner(
        &mut self,
        interner: &mut FactoredNetworkSetInterner,
    ) -> Result<usize, &'static str> {
        let Some(state) = self.factored.as_mut() else {
            return Err("factored hyperedge mapper has not been prepared locally");
        };
        match state.phase {
            FactoredPhase::PreparedLocal => {}
            FactoredPhase::Accumulating => {
                return Err("factored hyperedge mapper has not been prepared locally");
            }
            FactoredPhase::Finalized => {
                return Err("factored hyperedge mapper already finished");
            }
            FactoredPhase::Failed => {
                return Err("factored hyperedge mapper previously failed");
            }
        }
        state.phase = FactoredPhase::Failed;
        let local_sets = std::mem::take(&mut state.local_sets);
        let mut local_to_global = Vec::with_capacity(local_sets.len());
        for ids in &local_sets {
            local_to_global.push(interner.intern_sorted_unique(ids)?);
        }
        state.local_to_global = local_to_global;
        state.output_cursor = 0;
        state.phase = FactoredPhase::Finalized;
        Ok(state.local_output_rows.len())
    }

    pub fn finish_factored_inner(
        &mut self,
        interner: &mut FactoredNetworkSetInterner,
    ) -> Result<usize, &'static str> {
        if !self.is_factored_locally_prepared_inner() {
            self.prepare_factored_local_inner()?;
        }
        self.intern_prepared_factored_inner(interner)
    }

    pub fn take_factored_office_copy_chunk_inner(
        &mut self,
        max_bytes: usize,
    ) -> Result<Option<Vec<u8>>, &'static str> {
        let Some(state) = self.factored.as_mut() else {
            return Err("factored hyperedge mapper has not been finalized");
        };
        if state.phase != FactoredPhase::Finalized {
            return Err("factored hyperedge mapper has not been finalized");
        }
        let local_to_global = &state.local_to_global;
        let chunk = emit_factored_office_copy_chunk(
            &self.offices,
            &mut state.local_output_rows,
            &mut state.output_cursor,
            max_bytes,
            |local_idx| {
                local_to_global
                    .get(local_idx as usize)
                    .copied()
                    .ok_or("factored local_set_idx out of bounds")
            },
        )?;
        if state.output_cursor >= state.local_output_rows.len() {
            state.local_to_global = Vec::new();
        }
        Ok(chunk)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type PairCopyInput<'a> = (&'a [u8], &'a [u8], &'a [u8], [u8; 16], i64);

    fn encode_pair_copy(rows: &[PairCopyInput<'_>]) -> Vec<u8> {
        let mut out = COPY_HEADER.to_vec();
        for (net_key, prov_sys, prov_id, loc_id, ref_rows) in rows {
            out.extend_from_slice(&5i16.to_be_bytes());
            write_field(&mut out, net_key);
            write_field(&mut out, prov_sys);
            write_field(&mut out, prov_id);
            write_field(&mut out, loc_id);
            write_field(&mut out, &ref_rows.to_be_bytes());
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    fn encode_two_col_approved(rows: &[(&[u8], i32)]) -> Vec<u8> {
        let mut out = COPY_HEADER.to_vec();
        for (key, net_id) in rows {
            out.extend_from_slice(&2i16.to_be_bytes());
            write_field(&mut out, key);
            write_field(&mut out, &net_id.to_be_bytes());
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    fn encode_two_col_offices(rows: &[(&[u8], [u8; 16])]) -> Vec<u8> {
        let mut out = COPY_HEADER.to_vec();
        for (prov_id, loc_id) in rows {
            out.extend_from_slice(&2i16.to_be_bytes());
            write_field(&mut out, prov_id);
            write_field(&mut out, loc_id);
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    #[test]
    fn factored_pair_mapper_deduplicates_incrementally_and_preserves_counts() {
        let mut mapper = TypedPairMapper::new_inner("gen-1".to_owned());
        let approved_keys: Vec<(String, i32)> =
            (1..=50).map(|i| (format!("net-{i}"), i * 10)).collect();
        let approved_refs: Vec<(&[u8], i32)> = approved_keys
            .iter()
            .map(|(k, id)| (k.as_bytes(), *id))
            .collect();
        mapper
            .feed_approved_inner(&encode_two_col_approved(&approved_refs))
            .unwrap();
        mapper.finish_approved_inner().unwrap();

        let loc_small = [1u8; 16];
        let loc_large = [2u8; 16];
        mapper
            .feed_offices_inner(&encode_two_col_offices(&[
                (b"1234567893", loc_small),
                (b"1999999984", loc_large),
            ]))
            .unwrap();
        mapper.finish_offices_inner().unwrap();

        let mut pair_rows = Vec::new();
        for _ in 0..200 {
            pair_rows.push((
                b"net-1".as_slice(),
                b"npi".as_slice(),
                b"1234567893".as_slice(),
                loc_small,
                2,
            ));
            for (k, _) in &approved_keys {
                pair_rows.push((
                    k.as_bytes(),
                    b"npi".as_slice(),
                    b"1999999984".as_slice(),
                    loc_large,
                    3,
                ));
            }
        }
        let chunk = encode_pair_copy(&pair_rows);
        for _ in 0..3 {
            mapper.feed_pairs_factored_inner(&chunk).unwrap();
            mapper.finish_pairs_factored_chunk_inner().unwrap();
        }

        let state = mapper.factored.as_ref().unwrap();
        let small_idx = mapper.offices.index_of(b"1234567893", &loc_small).unwrap();
        let large_idx = mapper.offices.index_of(b"1999999984", &loc_large).unwrap();
        assert_eq!(state.office_nets[small_idx], vec![(10, 600)]);
        assert_eq!(state.office_nets[large_idx].len(), 50);
        assert!(state.office_nets[large_idx].capacity() <= 100);
        assert!(state.dirty_large_offices.is_empty());
        assert_eq!(state.office_rows[small_idx], 600);
        assert_eq!(state.office_rows[large_idx], 30_000);
        assert_eq!(mapper.totals.mapped_pair_rows, 30_600);
        assert_eq!(mapper.totals.mapped_reference_rows, 600 * 2 + 30_000 * 3);

        // Add asymmetric counts on small_idx (net-2 observed once, net-3 observed 600x -> net-1/net-3 group vs net-2)
        let extra = encode_pair_copy(&[(
            b"net-2".as_slice(),
            b"npi".as_slice(),
            b"1234567893".as_slice(),
            loc_small,
            1,
        )]);
        mapper.feed_pairs_factored_inner(&extra).unwrap();
        mapper.finish_pairs_factored_chunk_inner().unwrap();

        let mut interner = FactoredNetworkSetInterner::new_inner();
        assert_eq!(mapper.finish_factored_inner(&mut interner).unwrap(), 3);
        assert_eq!(interner.set_count_inner(), 3);

        let set_chunk = interner
            .take_set_dict_copy_chunk_inner(64 * 1024)
            .unwrap()
            .unwrap();
        let mut sets_by_id: FastHashMap<i32, Vec<i32>> = FastHashMap::default();
        let mut spos = 19usize;
        while i16::from_be_bytes([set_chunk[spos], set_chunk[spos + 1]]) == 2 {
            spos += 2;
            let sid = i32::from_be_bytes(set_chunk[spos + 4..spos + 8].try_into().unwrap());
            spos += 8;
            let alen = i32::from_be_bytes(set_chunk[spos..spos + 4].try_into().unwrap()) as usize;
            spos += 4;
            let mut ids = Vec::new();
            crate::network_stats::decode_pg_int4_array(&set_chunk[spos..spos + alen], &mut ids)
                .unwrap();
            spos += alen;
            sets_by_id.insert(sid, ids);
        }

        let office_chunk = mapper
            .take_factored_office_copy_chunk_inner(64 * 1024)
            .unwrap()
            .unwrap();
        let mut emitted: Vec<(Vec<u8>, Vec<i32>, i64)> = Vec::new();
        let mut opos = 19usize;
        while i16::from_be_bytes([office_chunk[opos], office_chunk[opos + 1]]) == 5 {
            opos += 2;
            let sys_len =
                i32::from_be_bytes(office_chunk[opos..opos + 4].try_into().unwrap()) as usize;
            opos += 4 + sys_len;
            let pid_len =
                i32::from_be_bytes(office_chunk[opos..opos + 4].try_into().unwrap()) as usize;
            let pid = office_chunk[opos + 4..opos + 4 + pid_len].to_vec();
            opos += 4 + pid_len;
            opos += 4 + 16; // location_id uuid
            let sid = i32::from_be_bytes(office_chunk[opos + 4..opos + 8].try_into().unwrap());
            opos += 8;
            let rows = i64::from_be_bytes(office_chunk[opos + 4..opos + 12].try_into().unwrap());
            opos += 12;
            emitted.push((pid, sets_by_id[&sid].clone(), rows));
        }
        let all_50: Vec<i32> = (1..=50).map(|i| i * 10).collect();
        assert_eq!(
            emitted,
            vec![
                (b"1234567893".to_vec(), vec![20], 1),
                (b"1234567893".to_vec(), vec![10], 600),
                (b"1999999984".to_vec(), all_50, 30_000),
            ]
        );
    }

    fn encode_seeded_sets(rows: &[(i32, i64, bool, Option<&[i32]>)]) -> Vec<u8> {
        let mut out = COPY_HEADER.to_vec();
        for &(set_id, set_rows, has_nonpositive, ids) in rows {
            out.extend_from_slice(&4i16.to_be_bytes());
            write_field(&mut out, &set_id.to_be_bytes());
            write_field(&mut out, &set_rows.to_be_bytes());
            write_field(&mut out, &[u8::from(has_nonpositive)]);
            match ids {
                Some(vals) => encode_pg_i32_array(&mut out, vals),
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    fn encode_seeded_with_null_elem() -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(COPY_HEADER);
        out.extend_from_slice(&4i16.to_be_bytes());
        write_field(&mut out, &1i32.to_be_bytes());
        write_field(&mut out, &2i64.to_be_bytes());
        write_field(&mut out, &[0u8]);
        // int4[] = ARRAY[10, NULL]: ndim=1, has_null=1, oid=23, dim=2, lbound=1, [4, 10], [-1]
        let mut arr = Vec::new();
        arr.extend_from_slice(&1i32.to_be_bytes());
        arr.extend_from_slice(&1i32.to_be_bytes());
        arr.extend_from_slice(&23i32.to_be_bytes());
        arr.extend_from_slice(&2i32.to_be_bytes());
        arr.extend_from_slice(&1i32.to_be_bytes());
        arr.extend_from_slice(&4i32.to_be_bytes());
        arr.extend_from_slice(&10i32.to_be_bytes());
        arr.extend_from_slice(&(-1i32).to_be_bytes());
        write_field(&mut out, &arr);
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    #[test]
    fn interner_seeding_preserves_sparse_ids_reuses_sets_and_enforces_invariants() {
        let mut interner = FactoredNetworkSetInterner::new_inner();
        let stream = encode_seeded_sets(&[
            (3, 6, false, Some(&[10, 20])),
            (10, 15, false, Some(&[30, 40, 50])),
        ]);
        interner.feed_seeded_sets_copy_bytes_inner(&stream).unwrap();
        assert_eq!(interner.finish_seeded_sets_inner(100).unwrap(), (21, 2, 10));
        assert_eq!(interner.intern_sorted_unique(&[10, 20]).unwrap(), 3);
        assert_eq!(interner.intern_sorted_unique(&[99]).unwrap(), 11);
        assert_eq!(interner.set_count_inner(), 3);

        let chunk = interner
            .take_set_dict_copy_chunk_inner(64 * 1024)
            .unwrap()
            .unwrap();
        let mut decoded = Vec::new();
        let mut pos = 19usize;
        while i16::from_be_bytes([chunk[pos], chunk[pos + 1]]) == 2 {
            pos += 2;
            let sid = i32::from_be_bytes(chunk[pos + 4..pos + 8].try_into().unwrap());
            pos += 8;
            let alen = i32::from_be_bytes(chunk[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            let mut ids = Vec::new();
            decode_pg_i32_array(&chunk[pos..pos + alen], &mut ids).unwrap();
            pos += alen;
            decoded.push((sid, ids));
        }
        assert_eq!(
            decoded,
            vec![(3, vec![10, 20]), (10, vec![30, 40, 50]), (11, vec![99])]
        );
        assert!(interner
            .take_set_dict_copy_chunk_inner(64 * 1024)
            .unwrap()
            .is_none());

        // Reject null dictionary row, NULL array element, bad divisibility, non-increasing IDs, duplicate sets, and cap breach.
        for bad in [
            encode_seeded_sets(&[(1, 2, false, None)]),
            encode_seeded_with_null_elem(),
            encode_seeded_sets(&[(1, 3, false, Some(&[10, 20]))]),
            encode_seeded_sets(&[(1, 2, true, Some(&[10]))]),
            encode_seeded_sets(&[(5, 2, false, Some(&[10])), (5, 2, false, Some(&[20]))]),
            encode_seeded_sets(&[(1, 2, false, Some(&[10])), (2, 2, false, Some(&[10]))]),
        ] {
            let mut bad_interner = FactoredNetworkSetInterner::new_inner();
            assert!(bad_interner
                .feed_seeded_sets_copy_bytes_inner(&bad)
                .is_err());
            assert!(bad_interner.intern_sorted_unique(&[1]).is_err());
        }

        // Reject unfinalized seeding (missing finish_seeded_sets_inner) on intern and take_set_dict_copy_chunk.
        let mut unfinalized = FactoredNetworkSetInterner::new_inner();
        unfinalized
            .feed_seeded_sets_copy_bytes_inner(&encode_seeded_sets(&[(1, 2, false, Some(&[10]))]))
            .unwrap();
        assert!(unfinalized.intern_sorted_unique(&[20]).is_err());
        assert!(unfinalized
            .take_set_dict_copy_chunk_inner(64 * 1024)
            .is_err());

        let mut unfinalized_copy = FactoredNetworkSetInterner::new_inner();
        unfinalized_copy
            .feed_seeded_sets_copy_bytes_inner(&encode_seeded_sets(&[(1, 2, false, Some(&[10]))]))
            .unwrap();
        assert!(unfinalized_copy
            .take_set_dict_copy_chunk_inner(64 * 1024)
            .is_err());

        let mut capped = FactoredNetworkSetInterner::new_inner();
        capped
            .feed_seeded_sets_copy_bytes_inner(&encode_seeded_sets(&[(50, 2, false, Some(&[10]))]))
            .unwrap();
        assert!(capped.finish_seeded_sets_inner(49).is_err());
        assert!(capped.intern_sorted_unique(&[1]).is_err());
    }
}
