// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Parallel binding/office resolution and PostgreSQL-exact SHA-256 evidence hashing for pairs.

use super::{
    hash_provider_uuid, pair_evidence_id, read_be_i16, require_i32_field, require_i64_field,
    require_non_null_field, require_uuid_field, write_field, CopyStreamState, EMPTY_SLOT,
    PAIR_PARALLEL_SLICE_ROWS,
};
use crate::network_membership_codec::COPY_HEADER;
#[cfg(feature = "python")]
use pyo3::types::PyDictMethods;
use rayon::prelude::*;
use std::collections::HashMap;

#[derive(Clone, Copy)]
struct OfficeKeyEntry {
    provider_off: u32,
    provider_len: u32,
    location_id: [u8; 16],
}

pub(super) struct OfficeKeySet {
    arena: Vec<u8>,
    entries: Vec<OfficeKeyEntry>,
    heads: Vec<u32>,
    next: Vec<u32>,
}

impl OfficeKeySet {
    pub(super) fn new() -> Self {
        Self {
            arena: Vec::new(),
            entries: Vec::new(),
            heads: vec![EMPTY_SLOT; 1024],
            next: Vec::new(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    fn ensure_capacity(&mut self) {
        if (self.entries.len() + 1) * 10 <= self.heads.len() * 7 {
            return;
        }
        let new_cap = (self.heads.len() * 2).max(1024);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_SLOT; new_cap];
        self.next.resize(self.entries.len(), EMPTY_SLOT);
        for (idx, entry) in self.entries.iter().enumerate() {
            let p_bytes = &self.arena[entry.provider_off as usize
                ..entry.provider_off as usize + entry.provider_len as usize];
            let bucket = (hash_provider_uuid(p_bytes, &entry.location_id) as usize) & mask;
            self.next[idx] = heads[bucket];
            heads[bucket] = idx as u32;
        }
        self.heads = heads;
    }

    #[inline]
    pub(super) fn index_of(&self, provider_id: &[u8], location_id: &[u8; 16]) -> Option<usize> {
        if self.entries.is_empty() || self.heads.is_empty() {
            return None;
        }
        let hash = hash_provider_uuid(provider_id, location_id);
        let mask = self.heads.len() - 1;
        let mut cursor = self.heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            let entry = &self.entries[idx];
            if entry.location_id == *location_id && entry.provider_len as usize == provider_id.len()
            {
                let start = entry.provider_off as usize;
                if &self.arena[start..start + provider_id.len()] == provider_id {
                    return Some(idx);
                }
            }
            cursor = self.next[idx];
        }
        None
    }

    #[inline]
    pub(super) fn entry_at(&self, idx: usize) -> (&[u8], &[u8; 16]) {
        let entry = &self.entries[idx];
        let start = entry.provider_off as usize;
        (
            &self.arena[start..start + entry.provider_len as usize],
            &entry.location_id,
        )
    }

    pub(super) fn drop_lookup_index(&mut self) {
        self.heads = Vec::new();
        self.next = Vec::new();
    }

    #[inline]
    pub(super) fn contains(&self, provider_id: &[u8], location_id: &[u8; 16]) -> bool {
        self.index_of(provider_id, location_id).is_some()
    }

    pub(super) fn insert(
        &mut self,
        provider_id: &[u8],
        location_id: [u8; 16],
    ) -> Result<(), &'static str> {
        if self.contains(provider_id, &location_id) {
            return Ok(());
        }
        let provider_off =
            u32::try_from(self.arena.len()).map_err(|_| "office set arena capacity exceeded")?;
        let provider_len =
            u32::try_from(provider_id.len()).map_err(|_| "provider_id length overflow")?;
        self.arena.extend_from_slice(provider_id);
        self.ensure_capacity();
        let entry_idx = self.entries.len();
        let hash = hash_provider_uuid(provider_id, &location_id);
        let mask = self.heads.len() - 1;
        let bucket = (hash as usize) & mask;
        self.entries.push(OfficeKeyEntry {
            provider_off,
            provider_len,
            location_id,
        });
        self.next.push(self.heads[bucket]);
        self.heads[bucket] = entry_idx as u32;
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct PairSpan {
    off: u32,
    len: u32,
}

impl PairSpan {
    #[inline]
    fn slice(self, arena: &[u8]) -> &[u8] {
        let start = self.off as usize;
        &arena[start..start + self.len as usize]
    }
}

#[derive(Clone, Copy)]
struct BufferedPairRow {
    network_source_key: PairSpan,
    provider_system: PairSpan,
    provider_id: PairSpan,
    location_id: [u8; 16],
    resource_type: PairSpan,
    resource_id: PairSpan,
    location_resource_id: PairSpan,
    evidence_basis: PairSpan,
    reference_rows: i64,
}

#[derive(Default, Clone, Copy)]
pub struct PairMappingTotals {
    pub mapped_pair_rows: i64,
    pub mapped_reference_rows: i64,
    pub unapproved_pair_rows: i64,
    pub unapproved_reference_rows: i64,
    pub unmatched_office_pair_rows: i64,
    pub unmatched_office_reference_rows: i64,
}

impl PairMappingTotals {
    pub(super) fn add_assign(&mut self, other: &Self) {
        self.mapped_pair_rows += other.mapped_pair_rows;
        self.mapped_reference_rows += other.mapped_reference_rows;
        self.unapproved_pair_rows += other.unapproved_pair_rows;
        self.unapproved_reference_rows += other.unapproved_reference_rows;
        self.unmatched_office_pair_rows += other.unmatched_office_pair_rows;
        self.unmatched_office_reference_rows += other.unmatched_office_reference_rows;
    }
}

fn push_pair_span(arena: &mut Vec<u8>, bytes: &[u8]) -> Result<PairSpan, &'static str> {
    let off = u32::try_from(arena.len()).map_err(|_| "pair chunk arena capacity exceeded")?;
    let len = u32::try_from(bytes.len()).map_err(|_| "pair field length overflow")?;
    arena.extend_from_slice(bytes);
    Ok(PairSpan { off, len })
}

/// Parallel Rust mapper for `source_pairs` binary COPY chunks -> `memberships` binary COPY chunks.
#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct TypedPairMapper {
    generation: Vec<u8>,
    approved_stream: CopyStreamState,
    pub(super) approved_by_key: HashMap<Box<[u8]>, Vec<i32>>,
    approved_row_count: usize,
    pub(super) has_duplicate_approved: bool,

    office_stream: CopyStreamState,
    pub(super) offices: OfficeKeySet,

    pub(super) chunk_stream: CopyStreamState,
    chunk_arena: Vec<u8>,
    chunk_rows: Vec<BufferedPairRow>,
    pub(super) factored: Option<super::factored_mapper::FactoredPairState>,

    pub(super) totals: PairMappingTotals,
}

impl TypedPairMapper {
    pub fn new_inner(generation: String) -> Self {
        Self {
            generation: generation.into_bytes(),
            approved_stream: CopyStreamState::default(),
            approved_by_key: HashMap::new(),
            approved_row_count: 0,
            has_duplicate_approved: false,
            office_stream: CopyStreamState::default(),
            offices: OfficeKeySet::new(),
            chunk_stream: CopyStreamState::default(),
            chunk_arena: Vec::new(),
            chunk_rows: Vec::new(),
            factored: None,
            totals: PairMappingTotals::default(),
        }
    }

    pub fn feed_approved_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        let map = &mut self.approved_by_key;
        let row_count = &mut self.approved_row_count;
        let has_dup = &mut self.has_duplicate_approved;
        self.approved_stream.feed(chunk, |buf, pos, eof| {
            while !*eof {
                if buf.len() - *pos < 2 {
                    break;
                }
                let start = *pos;
                let field_count = read_be_i16(buf, *pos);
                if field_count == -1 {
                    *pos += 2;
                    *eof = true;
                    break;
                }
                if field_count != 2 {
                    return Err("expected 2 columns in approved bindings COPY stream");
                }
                *pos += 2;
                let Some(source_key) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(network_id) = require_i32_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                if let Some(ids) = map.get_mut(source_key) {
                    ids.push(network_id);
                    *has_dup = true;
                } else {
                    map.insert(source_key.to_vec().into_boxed_slice(), vec![network_id]);
                }
                *row_count += 1;
            }
            Ok(())
        })
    }

    pub fn finish_approved_inner(&self) -> Result<(), &'static str> {
        self.approved_stream.require_complete()
    }

    pub fn feed_offices_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        let offices = &mut self.offices;
        self.office_stream.feed(chunk, |buf, pos, eof| {
            while !*eof {
                if buf.len() - *pos < 2 {
                    break;
                }
                let start = *pos;
                let field_count = read_be_i16(buf, *pos);
                if field_count == -1 {
                    *pos += 2;
                    *eof = true;
                    break;
                }
                if field_count != 2 {
                    return Err("expected 2 columns in office bindings COPY stream");
                }
                *pos += 2;
                let Some(provider_id) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(location_id) = require_uuid_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                offices.insert(provider_id, location_id)?;
            }
            Ok(())
        })
    }

    pub fn finish_offices_inner(&self) -> Result<(), &'static str> {
        self.office_stream.require_complete()
    }

    pub fn reset_chunk_inner(&mut self) {
        self.chunk_stream.reset();
        self.chunk_arena.clear();
        self.chunk_rows.clear();
    }

    pub fn feed_pairs_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        let arena = &mut self.chunk_arena;
        let rows = &mut self.chunk_rows;
        self.chunk_stream.feed(chunk, |buf, pos, eof| {
            while !*eof {
                if buf.len() - *pos < 2 {
                    break;
                }
                let start = *pos;
                let field_count = read_be_i16(buf, *pos);
                if field_count == -1 {
                    *pos += 2;
                    *eof = true;
                    break;
                }
                if field_count != 9 {
                    return Err("expected 9 columns in source_pairs COPY stream");
                }
                *pos += 2;
                let Some(network_source_key) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(provider_system) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(provider_id) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(location_id) = require_uuid_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(resource_type) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(resource_id) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(location_resource_id) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(evidence_basis) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(reference_rows) = require_i64_field(buf, pos)? else {
                    *pos = start;
                    break;
                };

                rows.push(BufferedPairRow {
                    network_source_key: push_pair_span(arena, network_source_key)?,
                    provider_system: push_pair_span(arena, provider_system)?,
                    provider_id: push_pair_span(arena, provider_id)?,
                    location_id,
                    resource_type: push_pair_span(arena, resource_type)?,
                    resource_id: push_pair_span(arena, resource_id)?,
                    location_resource_id: push_pair_span(arena, location_resource_id)?,
                    evidence_basis: push_pair_span(arena, evidence_basis)?,
                    reference_rows,
                });
            }
            Ok(())
        })
    }

    pub fn finish_chunk_copy_bytes_inner(&mut self) -> Result<(Vec<u8>, usize), &'static str> {
        self.chunk_stream.require_complete()?;
        if self.chunk_rows.is_empty() {
            self.reset_chunk_inner();
            return Ok((Vec::new(), 0));
        }

        let arena = &self.chunk_arena;
        let generation = &self.generation;
        let approved_by_key = &self.approved_by_key;
        let offices = &self.offices;

        let part_outputs: Vec<(Vec<u8>, PairMappingTotals, usize)> = self
            .chunk_rows
            .par_chunks(PAIR_PARALLEL_SLICE_ROWS)
            .map(|slice| {
                let mut local_buf = Vec::new();
                let mut local_totals = PairMappingTotals::default();
                let mut local_mapped = 0usize;
                let mut json_scratch = Vec::with_capacity(256);

                for row in slice {
                    let net_key = row.network_source_key.slice(arena);
                    let Some(network_ids) = approved_by_key.get(net_key) else {
                        local_totals.unapproved_pair_rows += 1;
                        local_totals.unapproved_reference_rows += row.reference_rows;
                        continue;
                    };
                    let prov_id = row.provider_id.slice(arena);
                    if !offices.contains(prov_id, &row.location_id) {
                        let mult = network_ids.len() as i64;
                        local_totals.unmatched_office_pair_rows += mult;
                        local_totals.unmatched_office_reference_rows += mult * row.reference_rows;
                        continue;
                    }
                    let evidence = pair_evidence_id(
                        generation,
                        row.resource_type.slice(arena),
                        row.resource_id.slice(arena),
                        net_key,
                        row.location_resource_id.slice(arena),
                        row.evidence_basis.slice(arena),
                        &mut json_scratch,
                    );
                    let prov_sys = row.provider_system.slice(arena);
                    if local_buf.is_empty() {
                        local_buf.reserve(slice.len() * 128);
                    }
                    for &network_id in network_ids {
                        local_buf.extend_from_slice(&5i16.to_be_bytes());
                        write_field(&mut local_buf, &network_id.to_be_bytes());
                        write_field(&mut local_buf, prov_sys);
                        write_field(&mut local_buf, prov_id);
                        write_field(&mut local_buf, &row.location_id);
                        write_field(&mut local_buf, &evidence);
                        local_totals.mapped_pair_rows += 1;
                        local_totals.mapped_reference_rows += row.reference_rows;
                        local_mapped += 1;
                    }
                }
                (local_buf, local_totals, local_mapped)
            })
            .collect();

        let mut total_body_bytes = 0usize;
        let mut chunk_mapped_rows = 0usize;
        for (buf, part_totals, mapped) in &part_outputs {
            total_body_bytes += buf.len();
            chunk_mapped_rows += *mapped;
            self.totals.add_assign(part_totals);
        }

        self.reset_chunk_inner();

        if chunk_mapped_rows == 0 {
            return Ok((Vec::new(), 0));
        }

        let mut out = Vec::with_capacity(COPY_HEADER.len() + total_body_bytes + 2);
        out.extend_from_slice(COPY_HEADER);
        for (buf, _, _) in part_outputs {
            out.extend_from_slice(&buf);
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        Ok((out, chunk_mapped_rows))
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

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl TypedPairMapper {
    #[new]
    fn py_new(generation: String) -> Self {
        Self::new_inner(generation)
    }

    fn feed_approved_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_approved_inner(bytes))
    }

    fn finish_approved(&self) -> pyo3::PyResult<()> {
        self.finish_approved_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn approved_count(&self) -> usize {
        self.approved_row_count
    }

    fn has_duplicate_approved(&self) -> bool {
        self.has_duplicate_approved
    }

    fn approved_keys(&self) -> pyo3::PyResult<Vec<String>> {
        self.approved_keys_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_office_bindings_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_offices_inner(bytes))
    }

    fn finish_office_bindings(&self) -> pyo3::PyResult<()> {
        self.finish_offices_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn office_binding_count(&self) -> usize {
        self.offices.len()
    }

    fn reset_chunk(&mut self) {
        self.reset_chunk_inner();
    }

    fn feed_pairs_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_pairs_inner(bytes))
    }

    fn finish_chunk_copy_bytes<'py>(
        &mut self,
        py: pyo3::Python<'py>,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize)> {
        let (bytes, mapped) = py
            .detach(|| self.finish_chunk_copy_bytes_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes).unbind(), mapped))
    }

    fn feed_pairs_factored_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_pairs_factored_inner(bytes))
    }

    fn finish_pairs_factored_chunk(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
        py.detach(|| self.finish_pairs_factored_chunk_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn finish_factored(
        &mut self,
        py: pyo3::Python<'_>,
        interner: &mut super::factored_mapper::FactoredNetworkSetInterner,
    ) -> pyo3::PyResult<usize> {
        py.detach(|| self.finish_factored_inner(interner))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn take_factored_office_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        max_bytes: usize,
    ) -> pyo3::PyResult<Option<pyo3::Bound<'py, pyo3::types::PyBytes>>> {
        let chunk = py
            .detach(|| self.take_factored_office_copy_chunk_inner(max_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(chunk.map(|bytes| pyo3::types::PyBytes::new(py, &bytes)))
    }

    fn totals<'py>(&self, py: pyo3::Python<'py>) -> pyo3::PyResult<pyo3::Py<pyo3::types::PyDict>> {
        let dict = pyo3::types::PyDict::new(py);
        dict.set_item("mapped_pair_rows", self.totals.mapped_pair_rows)?;
        dict.set_item("mapped_reference_rows", self.totals.mapped_reference_rows)?;
        dict.set_item("unapproved_pair_rows", self.totals.unapproved_pair_rows)?;
        dict.set_item(
            "unapproved_reference_rows",
            self.totals.unapproved_reference_rows,
        )?;
        dict.set_item(
            "unmatched_office_pair_rows",
            self.totals.unmatched_office_pair_rows,
        )?;
        dict.set_item(
            "unmatched_office_reference_rows",
            self.totals.unmatched_office_reference_rows,
        )?;
        Ok(dict.unbind())
    }
}
