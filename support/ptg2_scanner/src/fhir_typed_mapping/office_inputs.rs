// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Single-pass office input deduplicator, collision checker, and PK-ordered binary COPY encoder.

use super::{
    hash_provider_uuid, read_be_i16, require_non_null_field, require_uuid_field, write_field,
    CopyStreamState, EMPTY_SLOT,
};
use crate::network_membership_codec::COPY_HEADER;
use rayon::prelude::*;

#[derive(Clone, Copy)]
struct OfficeEntry {
    provider_off: u32,
    provider_len: u32,
    location_id: [u8; 16],
    address_key: [u8; 16],
    identity_off: u32,
    identity_len: u32,
    is_new: bool,
}

#[derive(Default)]
struct OfficeHashIndex {
    heads: Vec<u32>,
    next: Vec<u32>,
}

impl OfficeHashIndex {
    fn new() -> Self {
        Self {
            heads: vec![EMPTY_SLOT; 1024],
            next: Vec::new(),
        }
    }

    fn ensure_capacity(&mut self, entries: &[OfficeEntry], arena: &[u8]) {
        if (entries.len() + 1) * 10 <= self.heads.len() * 7 {
            return;
        }
        let new_cap = (self.heads.len() * 2).max(1024);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_SLOT; new_cap];
        self.next.resize(entries.len(), EMPTY_SLOT);
        for (idx, entry) in entries.iter().enumerate() {
            let p_start = entry.provider_off as usize;
            let p_bytes = &arena[p_start..p_start + entry.provider_len as usize];
            let bucket = (hash_provider_uuid(p_bytes, &entry.location_id) as usize) & mask;
            self.next[idx] = heads[bucket];
            heads[bucket] = idx as u32;
        }
        self.heads = heads;
    }

    #[inline]
    fn find(
        &self,
        entries: &[OfficeEntry],
        arena: &[u8],
        provider_id: &[u8],
        location_id: &[u8; 16],
        hash: u64,
    ) -> Option<usize> {
        let mask = self.heads.len() - 1;
        let mut cursor = self.heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            let entry = &entries[idx];
            if entry.location_id == *location_id && entry.provider_len as usize == provider_id.len()
            {
                let start = entry.provider_off as usize;
                if &arena[start..start + provider_id.len()] == provider_id {
                    return Some(idx);
                }
            }
            cursor = self.next[idx];
        }
        None
    }

    fn insert(&mut self, entry_idx: usize, hash: u64) {
        let mask = self.heads.len() - 1;
        let bucket = (hash as usize) & mask;
        debug_assert_eq!(self.next.len(), entry_idx);
        self.next.push(self.heads[bucket]);
        self.heads[bucket] = entry_idx as u32;
    }
}

struct OfficeCollectorState {
    arena: Vec<u8>,
    entries: Vec<OfficeEntry>,
    index: OfficeHashIndex,
    new_count: usize,
    has_collision: bool,
}

impl OfficeCollectorState {
    fn new() -> Self {
        Self {
            arena: Vec::new(),
            entries: Vec::new(),
            index: OfficeHashIndex::new(),
            new_count: 0,
            has_collision: false,
        }
    }

    fn feed_stream(
        &mut self,
        stream: &mut CopyStreamState,
        chunk: &[u8],
        is_new: bool,
    ) -> Result<(), &'static str> {
        stream.feed(chunk, |buf, pos, eof| {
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
                if field_count != 4 {
                    return Err("expected 4 columns in office COPY stream");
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
                let Some(address_key) = require_uuid_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(canonical_identity) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                if self.has_collision {
                    continue;
                }
                let hash = hash_provider_uuid(provider_id, &location_id);
                if let Some(existing_idx) =
                    self.index
                        .find(&self.entries, &self.arena, provider_id, &location_id, hash)
                {
                    let entry = &self.entries[existing_idx];
                    let id_start = entry.identity_off as usize;
                    let id_bytes = &self.arena[id_start..id_start + entry.identity_len as usize];
                    if entry.address_key != address_key || id_bytes != canonical_identity {
                        self.has_collision = true;
                    }
                    continue;
                }
                let provider_off = u32::try_from(self.arena.len())
                    .map_err(|_| "office arena capacity exceeded")?;
                let provider_len = u32::try_from(provider_id.len())
                    .map_err(|_| "office provider_id length overflow")?;
                self.arena.extend_from_slice(provider_id);
                let identity_off = u32::try_from(self.arena.len())
                    .map_err(|_| "office arena capacity exceeded")?;
                let identity_len = u32::try_from(canonical_identity.len())
                    .map_err(|_| "office canonical_identity length overflow")?;
                self.arena.extend_from_slice(canonical_identity);

                self.index.ensure_capacity(&self.entries, &self.arena);
                let entry_idx = self.entries.len();
                self.entries.push(OfficeEntry {
                    provider_off,
                    provider_len,
                    location_id,
                    address_key,
                    identity_off,
                    identity_len,
                    is_new,
                });
                self.index.insert(entry_idx, hash);
                if is_new {
                    self.new_count += 1;
                }
            }
            Ok(())
        })
    }
}

/// Single-pass office input deduplicator, collision checker, and PK-ordered binary COPY encoder.
#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct TypedOfficeInputCollector {
    existing_stream: CopyStreamState,
    candidate_stream: CopyStreamState,
    state: OfficeCollectorState,
    existing_closed: bool,
    finished: bool,
}

impl Default for TypedOfficeInputCollector {
    fn default() -> Self {
        Self::new_inner()
    }
}

impl TypedOfficeInputCollector {
    pub fn new_inner() -> Self {
        Self {
            existing_stream: CopyStreamState::default(),
            candidate_stream: CopyStreamState::default(),
            state: OfficeCollectorState::new(),
            existing_closed: false,
            finished: false,
        }
    }

    pub fn feed_existing_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.finished {
            return Err("office collector already finished");
        }
        if self.existing_closed {
            return Err("existing offices already finalized");
        }
        self.state
            .feed_stream(&mut self.existing_stream, chunk, false)
    }

    pub fn finish_existing_inner(&mut self) -> Result<(), &'static str> {
        if self.finished {
            return Err("office collector already finished");
        }
        if self.existing_closed {
            return Err("existing offices already finalized");
        }
        self.existing_stream.require_complete()?;
        self.existing_closed = true;
        Ok(())
    }

    pub fn mark_existing_empty_inner(&mut self) -> Result<(), &'static str> {
        if self.finished {
            return Err("office collector already finished");
        }
        if self.existing_closed {
            return Err("existing offices already finalized");
        }
        if self.existing_stream.is_started() {
            return Err("existing office stream already received bytes");
        }
        self.existing_closed = true;
        Ok(())
    }

    pub fn feed_candidate_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.finished {
            return Err("office collector already finished");
        }
        if !self.existing_closed {
            return Err("existing offices must finish before feeding candidates");
        }
        self.state
            .feed_stream(&mut self.candidate_stream, chunk, true)
    }

    pub fn finish_copy_bytes_inner(&mut self) -> Result<(Vec<u8>, usize), &'static str> {
        if self.finished {
            return Err("office collector already finished");
        }
        if !self.existing_closed {
            return Err("existing offices must finish before finalizing candidates");
        }
        self.candidate_stream.require_complete()?;
        self.finished = true;
        self.state.index.heads = Vec::new();
        self.state.index.next = Vec::new();

        if self.state.has_collision {
            return Err("office_collision");
        }

        if self.state.new_count == 0 {
            return Ok((Vec::new(), 0));
        }

        let mut new_indices: Vec<u32> = Vec::with_capacity(self.state.new_count);
        for (idx, entry) in self.state.entries.iter().enumerate() {
            if entry.is_new {
                new_indices.push(idx as u32);
            }
        }
        let entries = &self.state.entries;
        let arena = &self.state.arena;
        new_indices.par_sort_unstable_by(|&left, &right| {
            let l_entry = &entries[left as usize];
            let r_entry = &entries[right as usize];
            let l_prov = &arena[l_entry.provider_off as usize
                ..l_entry.provider_off as usize + l_entry.provider_len as usize];
            let r_prov = &arena[r_entry.provider_off as usize
                ..r_entry.provider_off as usize + r_entry.provider_len as usize];
            l_prov
                .cmp(r_prov)
                .then_with(|| l_entry.location_id.cmp(&r_entry.location_id))
        });

        let estimated = COPY_HEADER.len() + new_indices.len() * 112 + 2;
        let mut out = Vec::with_capacity(estimated);
        out.extend_from_slice(COPY_HEADER);
        for idx in &new_indices {
            let entry = &entries[*idx as usize];
            let provider = &arena[entry.provider_off as usize
                ..entry.provider_off as usize + entry.provider_len as usize];
            let identity = &arena[entry.identity_off as usize
                ..entry.identity_off as usize + entry.identity_len as usize];
            out.extend_from_slice(&4i16.to_be_bytes());
            write_field(&mut out, provider);
            write_field(&mut out, &entry.location_id);
            write_field(&mut out, &entry.address_key);
            write_field(&mut out, identity);
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        Ok((out, new_indices.len()))
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl TypedOfficeInputCollector {
    #[new]
    fn py_new() -> Self {
        Self::new_inner()
    }

    fn feed_existing_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_existing_inner(bytes))
    }

    fn finish_existing(&mut self) -> pyo3::PyResult<()> {
        self.finish_existing_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn mark_existing_empty(&mut self) -> pyo3::PyResult<()> {
        self.mark_existing_empty_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_candidate_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_candidate_inner(bytes))
    }

    fn finish_copy_bytes<'py>(
        &mut self,
        py: pyo3::Python<'py>,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize)> {
        let (bytes, count) = py
            .detach(|| self.finish_copy_bytes_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes).unbind(), count))
    }
}
