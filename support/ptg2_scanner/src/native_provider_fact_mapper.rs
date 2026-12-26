// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Bounded-memory parallel provider-fact mapper emitting PostgreSQL binary COPY batches.

#[cfg(feature = "python")]
use crate::fhir_typed_mapping::feed_py_chunk;
use crate::fhir_typed_mapping::{
    read_be_i16, require_i32_field, require_i64_field, require_non_null_field, write_field,
    write_hex_digest, write_pg_jsonb_string, CopyStreamState, FastHashMap, COPY_SIGNATURE,
};
use crate::npi_identifier::{npi_validity, NpiValidity};
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};

pub const DEFAULT_FACT_SPILL_ROWS: usize = 1_000_000;
const PARALLEL_FACT_CHUNK_ROWS: usize = 4096;
const SPOOLED_FACT_RECORD_BYTES: usize = 12;

/// Format PostgreSQL `jsonb_build_array(generation_id, source_key, 'npi', npi_text, network_id)::text`
/// and return its raw 32-byte SHA-256 digest.
pub fn native_provider_evidence_raw(
    generation_id: &[u8],
    source_key: &[u8],
    npi_text: &[u8],
    network_id: i32,
    scratch: &mut Vec<u8>,
) -> [u8; 32] {
    scratch.clear();
    scratch.push(b'[');
    write_pg_jsonb_string(scratch, generation_id);
    scratch.extend_from_slice(b", ");
    write_pg_jsonb_string(scratch, source_key);
    scratch.extend_from_slice(b", \"npi\", ");
    write_pg_jsonb_string(scratch, npi_text);
    scratch.extend_from_slice(b", ");
    let mut num_buf = itoa::Buffer::new();
    scratch.extend_from_slice(num_buf.format(network_id).as_bytes());
    scratch.push(b']');
    let digest = Sha256::digest(&scratch);
    let mut raw = [0u8; 32];
    raw.copy_from_slice(&digest);
    raw
}

/// Format PostgreSQL `jsonb_build_array(generation_id, source_key, 'npi', npi_text, network_id)::text`
/// and return its lowercase SHA-256 hex digest.
pub fn native_provider_evidence_id(
    generation_id: &[u8],
    source_key: &[u8],
    npi_text: &[u8],
    network_id: i32,
    scratch: &mut Vec<u8>,
) -> [u8; 64] {
    let raw =
        native_provider_evidence_raw(generation_id, source_key, npi_text, network_id, scratch);
    let mut hex = [0u8; 64];
    write_hex_digest(&mut hex, &raw);
    hex
}

pub(super) struct BoundNativeFactKey {
    pub(super) source_slot: i32,
    pub(super) network_id: i32,
    pub(super) generation_id: Box<[u8]>,
    pub(super) source_key: Box<[u8]>,
}

#[derive(Clone, Copy)]
pub(super) struct PendingNativeFact {
    pub(super) binding_idx: u32,
    pub(super) npi: i64,
}

fn spill_pending_facts(
    spool_file: &mut Option<File>,
    spooled_rows: &mut usize,
    pending_facts: &mut Vec<PendingNativeFact>,
) -> Result<(), &'static str> {
    if pending_facts.is_empty() {
        return Ok(());
    }
    if spool_file.is_none() {
        *spool_file = Some(
            tempfile::tempfile().map_err(|_| "failed to create native provider fact spool file")?,
        );
    }
    let file = spool_file.as_mut().expect("spool file initialized");
    let mut raw = Vec::with_capacity(pending_facts.len() * SPOOLED_FACT_RECORD_BYTES);
    for fact in pending_facts.iter() {
        raw.extend_from_slice(&fact.binding_idx.to_le_bytes());
        raw.extend_from_slice(&fact.npi.to_le_bytes());
    }
    file.write_all(&raw)
        .map_err(|_| "failed to write native provider fact spool file")?;
    *spooled_rows += pending_facts.len();
    pending_facts.clear();
    Ok(())
}

#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct NativeProviderFactMapper {
    bindings_by_slot: FastHashMap<i32, FastHashMap<Box<[u8]>, Vec<u32>>>,
    bindings: Vec<BoundNativeFactKey>,
    stream: CopyStreamState,
    pending_facts: Vec<PendingNativeFact>,
    pending_cursor: usize,
    spool_file: Option<File>,
    spooled_rows: usize,
    spool_threshold_rows: usize,
    stream_finalized: bool,
    include_source_slot: bool,
}

impl NativeProviderFactMapper {
    pub fn new_inner(include_source_slot: bool) -> Self {
        Self::with_spool_threshold_inner(include_source_slot, DEFAULT_FACT_SPILL_ROWS)
    }

    pub fn with_spool_threshold_inner(
        include_source_slot: bool,
        spool_threshold_rows: usize,
    ) -> Self {
        Self {
            bindings_by_slot: FastHashMap::default(),
            bindings: Vec::new(),
            stream: CopyStreamState::default(),
            pending_facts: Vec::new(),
            pending_cursor: 0,
            spool_file: None,
            spooled_rows: 0,
            spool_threshold_rows: spool_threshold_rows.max(1),
            stream_finalized: false,
            include_source_slot,
        }
    }

    pub fn has_pending_inner(&self) -> bool {
        self.spooled_rows > 0 || self.pending_cursor < self.pending_facts.len()
    }

    pub fn register_binding_inner(
        &mut self,
        source_slot: i32,
        source_key: &str,
        network_id: i32,
        generation_id: &str,
    ) -> Result<(), &'static str> {
        if network_id <= 0 {
            return Err("invalid non-positive network_id in NativeProviderFactMapper");
        }
        let next_idx = self.bindings.len();
        if next_idx >= u32::MAX as usize {
            return Err("native provider binding capacity exceeded");
        }
        let key_bytes: Box<[u8]> = source_key.as_bytes().into();
        let slot_map = self.bindings_by_slot.entry(source_slot).or_default();
        let entry = slot_map.entry(key_bytes.clone()).or_default();
        if let Some(&existing_idx) = entry
            .iter()
            .find(|&&idx| self.bindings[idx as usize].network_id == network_id)
        {
            if self.bindings[existing_idx as usize].generation_id.as_ref()
                != generation_id.as_bytes()
            {
                return Err("conflicting generation_id for native provider binding");
            }
            return Ok(());
        }
        let binding_idx = next_idx as u32;
        self.bindings.push(BoundNativeFactKey {
            source_slot,
            network_id,
            generation_id: generation_id.as_bytes().into(),
            source_key: key_bytes,
        });
        entry.push(binding_idx);
        Ok(())
    }

    pub fn begin_stream_inner(&mut self) -> Result<(), &'static str> {
        if self.has_pending_inner() {
            return Err("drain pending native provider facts before starting a new stream");
        }
        if self.stream.is_started() && !self.stream.is_failed() {
            self.stream.require_complete()?;
        }
        self.stream.reset();
        self.pending_facts.clear();
        self.pending_cursor = 0;
        self.spool_file = None;
        self.spooled_rows = 0;
        self.stream_finalized = false;
        Ok(())
    }

    pub fn feed_bytes_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.stream_finalized {
            return Err("cannot feed bytes into finalized native provider stream");
        }
        let bindings_by_slot = &self.bindings_by_slot;
        let pending_facts = &mut self.pending_facts;
        let spool_file = &mut self.spool_file;
        let spooled_rows = &mut self.spooled_rows;
        let spool_threshold_rows = self.spool_threshold_rows;
        self.stream.feed(chunk, |buf, pos, eof| {
            while !*eof {
                if buf.len() - *pos < 2 {
                    break;
                }
                let start = *pos;
                let field_count = read_be_i16(buf, start);
                if field_count == -1 {
                    *pos += 2;
                    *eof = true;
                    break;
                }
                if field_count != 3 {
                    return Err("expected 3 columns in native provider_fact COPY stream");
                }
                *pos += 2;
                let Some(source_slot) = require_i32_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(source_key) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(npi) = require_i64_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                if !(1_000_000_000..=2_999_999_999).contains(&npi) {
                    continue;
                }
                if let Some(binding_ids) = bindings_by_slot
                    .get(&source_slot)
                    .and_then(|slot_map| slot_map.get(source_key))
                {
                    for &binding_idx in binding_ids {
                        pending_facts.push(PendingNativeFact { binding_idx, npi });
                        if pending_facts.len() >= spool_threshold_rows {
                            spill_pending_facts(spool_file, spooled_rows, pending_facts)?;
                        }
                    }
                }
            }
            Ok(())
        })
    }

    fn finalize_stream_for_drain(&mut self) -> Result<(), &'static str> {
        if self.stream_finalized {
            return Ok(());
        }
        if self.stream.is_started() || self.stream.is_failed() {
            self.stream.require_complete()?;
        }
        self.stream.reset();
        if let Some(file) = self.spool_file.as_mut() {
            file.seek(SeekFrom::Start(0))
                .map_err(|_| "failed to rewind native provider fact spool file")?;
        }
        self.stream_finalized = true;
        Ok(())
    }

    fn take_pending_batch(
        &mut self,
        max_rows: usize,
    ) -> Result<Vec<PendingNativeFact>, &'static str> {
        let remaining = self.spooled_rows + (self.pending_facts.len() - self.pending_cursor);
        let mut batch = Vec::with_capacity(max_rows.min(remaining));
        if self.spooled_rows > 0 {
            let from_spool = max_rows.min(self.spooled_rows);
            let mut raw = vec![0u8; from_spool * SPOOLED_FACT_RECORD_BYTES];
            let file = self.spool_file.as_mut().expect("spool file present");
            file.read_exact(&mut raw)
                .map_err(|_| "failed to read native provider fact spool file")?;
            for rec in raw.as_chunks::<SPOOLED_FACT_RECORD_BYTES>().0 {
                let binding_idx = u32::from_le_bytes([rec[0], rec[1], rec[2], rec[3]]);
                let npi = i64::from_le_bytes([
                    rec[4], rec[5], rec[6], rec[7], rec[8], rec[9], rec[10], rec[11],
                ]);
                batch.push(PendingNativeFact { binding_idx, npi });
            }
            self.spooled_rows -= from_spool;
            if self.spooled_rows == 0 {
                self.spool_file = None;
            }
        }
        if batch.len() < max_rows && self.pending_cursor < self.pending_facts.len() {
            let take_mem =
                (max_rows - batch.len()).min(self.pending_facts.len() - self.pending_cursor);
            batch.extend_from_slice(
                &self.pending_facts[self.pending_cursor..self.pending_cursor + take_mem],
            );
            self.pending_cursor += take_mem;
            if self.pending_cursor == self.pending_facts.len() {
                self.pending_facts.clear();
                self.pending_cursor = 0;
            }
        }
        Ok(batch)
    }

    fn encode_fact_batch(&self, facts: &[PendingNativeFact]) -> (Vec<u8>, usize) {
        let bindings = &self.bindings;
        let include_slot = self.include_source_slot;
        let col_count: i16 = if include_slot { 5 } else { 4 };
        let encoded_chunks: Vec<(Vec<u8>, usize)> = facts
            .par_chunks(PARALLEL_FACT_CHUNK_ROWS)
            .map(|slice| {
                let mut out = Vec::with_capacity(slice.len() * 112);
                let mut scratch = Vec::with_capacity(192);
                let mut npi_buf = itoa::Buffer::new();
                let mut count = 0usize;
                for fact in slice {
                    let npi_str = npi_buf.format(fact.npi);
                    if npi_validity(npi_str) != NpiValidity::Valid {
                        continue;
                    }
                    let binding = &bindings[fact.binding_idx as usize];
                    let evidence_hex = native_provider_evidence_id(
                        &binding.generation_id,
                        &binding.source_key,
                        npi_str.as_bytes(),
                        binding.network_id,
                        &mut scratch,
                    );
                    out.extend_from_slice(&col_count.to_be_bytes());
                    write_field(&mut out, &binding.network_id.to_be_bytes());
                    write_field(&mut out, b"npi");
                    write_field(&mut out, npi_str.as_bytes());
                    write_field(&mut out, &evidence_hex);
                    if include_slot {
                        write_field(&mut out, &binding.source_slot.to_be_bytes());
                    }
                    count += 1;
                }
                (out, count)
            })
            .collect();
        let total_rows: usize = encoded_chunks.iter().map(|(_, count)| *count).sum();
        if total_rows == 0 {
            return (Vec::new(), 0);
        }
        let total_bytes: usize = encoded_chunks.iter().map(|(buf, _)| buf.len()).sum();
        let mut copy_bytes = Vec::with_capacity(19 + total_bytes + 2);
        copy_bytes.extend_from_slice(COPY_SIGNATURE);
        copy_bytes.extend_from_slice(&0u32.to_be_bytes());
        copy_bytes.extend_from_slice(&0u32.to_be_bytes());
        for (buf, _) in encoded_chunks {
            copy_bytes.extend_from_slice(&buf);
        }
        copy_bytes.extend_from_slice(&(-1i16).to_be_bytes());
        (copy_bytes, total_rows)
    }

    pub fn drain_copy_batch_inner(
        &mut self,
        max_rows: usize,
    ) -> Result<(Vec<u8>, usize), &'static str> {
        if max_rows == 0 {
            return Err("max_rows must be positive");
        }
        self.finalize_stream_for_drain()?;
        loop {
            let batch = self.take_pending_batch(max_rows)?;
            if batch.is_empty() {
                return Ok((Vec::new(), 0));
            }
            let (copy_bytes, row_count) = self.encode_fact_batch(&batch);
            if row_count > 0 {
                return Ok((copy_bytes, row_count));
            }
        }
    }

    pub fn drain_copy_bytes_inner(&mut self) -> Result<(Vec<u8>, usize), &'static str> {
        self.finalize_stream_for_drain()?;
        let total = self.spooled_rows + (self.pending_facts.len() - self.pending_cursor);
        if total == 0 {
            return Ok((Vec::new(), 0));
        }
        let batch = self.take_pending_batch(total)?;
        Ok(self.encode_fact_batch(&batch))
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl NativeProviderFactMapper {
    #[new]
    #[pyo3(signature = (include_source_slot=true, spool_threshold_rows=None))]
    fn py_new(include_source_slot: bool, spool_threshold_rows: Option<usize>) -> Self {
        Self::with_spool_threshold_inner(
            include_source_slot,
            spool_threshold_rows.unwrap_or(DEFAULT_FACT_SPILL_ROWS),
        )
    }

    fn has_pending(&self) -> bool {
        self.has_pending_inner()
    }

    fn register_binding(
        &mut self,
        source_slot: i32,
        source_key: &str,
        network_id: i32,
        generation_id: &str,
    ) -> pyo3::PyResult<()> {
        self.register_binding_inner(source_slot, source_key, network_id, generation_id)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn begin_stream(&mut self) -> pyo3::PyResult<()> {
        self.begin_stream_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_bytes_inner(bytes))
    }

    fn drain_copy_batch(
        &mut self,
        py: pyo3::Python<'_>,
        max_rows: usize,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize)> {
        let (bytes, row_count) = py
            .detach(|| self.drain_copy_batch_inner(max_rows))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes).unbind(), row_count))
    }

    fn drain_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize)> {
        let (bytes, row_count) = py
            .detach(|| self.drain_copy_bytes_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes).unbind(), row_count))
    }
}
