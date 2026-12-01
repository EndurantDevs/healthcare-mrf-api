// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Streaming binary COPY demultiplexer and parallel provider-fact mapper for native ACA/PTG sources.

#[cfg(feature = "python")]
use crate::fhir_typed_mapping::feed_py_chunk;
use crate::fhir_typed_mapping::{consume_copy_header, read_be_i16, read_be_i32, write_hex_digest};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};

#[path = "native_provider_fact_mapper.rs"]
mod fact_mapper;
pub use fact_mapper::{
    native_provider_evidence_id, NativeProviderFactMapper, DEFAULT_FACT_SPILL_ROWS,
};

const CAPTURE_DIGEST_PREFIX: &[u8] = b"registry-native-provider-capture-v1:binary:";
const COPY_HEADER_FULL: [u8; 19] = [
    b'P', b'G', b'C', b'O', b'P', b'Y', b'\n', 0xff, b'\r', b'\n', 0x00, 0, 0, 0, 0, 0, 0, 0, 0,
];
const COPY_TRAILER: [u8; 2] = [0xff, 0xff];
pub const DEFAULT_MAX_CAPTURE_BYTES: usize = 2 * 1024 * 1024 * 1024;
pub const DEFAULT_SPOOL_THRESHOLD_BYTES: usize = 4 * 1024 * 1024;

enum SlotStorage {
    Memory { buf: Vec<u8>, read_pos: usize },
    SpoolFile(File),
    Closed,
}

struct DemuxSlot {
    storage: SlotStorage,
    digest: Sha256,
    row_count: usize,
    byte_count: usize,
    max_capture_bytes: usize,
    spool_threshold_bytes: usize,
}

impl DemuxSlot {
    fn new(max_capture_bytes: usize, spool_threshold_bytes: usize) -> Result<Self, &'static str> {
        let mut digest = Sha256::new();
        digest.update(CAPTURE_DIGEST_PREFIX);
        let mut slot = Self {
            storage: SlotStorage::Memory {
                buf: Vec::new(),
                read_pos: 0,
            },
            digest,
            row_count: 0,
            byte_count: 0,
            max_capture_bytes,
            spool_threshold_bytes,
        };
        slot.write_packet(&COPY_HEADER_FULL)?;
        Ok(slot)
    }

    fn write_packet(&mut self, packet: &[u8]) -> Result<(), &'static str> {
        let next_bytes = self
            .byte_count
            .checked_add(packet.len())
            .ok_or("registry_native_provider_copy_bounds")?;
        if next_bytes > self.max_capture_bytes {
            return Err("registry_native_provider_copy_bounds");
        }
        self.byte_count = next_bytes;
        self.digest.update(packet);
        match &mut self.storage {
            SlotStorage::Memory { buf, .. } => {
                if buf.len() + packet.len() > self.spool_threshold_bytes {
                    let mut file = tempfile::tempfile()
                        .map_err(|_| "registry_native_provider_copy_changed")?;
                    file.write_all(buf)
                        .and_then(|_| file.write_all(packet))
                        .map_err(|_| "registry_native_provider_copy_changed")?;
                    self.storage = SlotStorage::SpoolFile(file);
                } else {
                    buf.extend_from_slice(packet);
                }
            }
            SlotStorage::SpoolFile(file) => {
                file.write_all(packet)
                    .map_err(|_| "registry_native_provider_copy_changed")?;
            }
            SlotStorage::Closed => return Err("registry_native_provider_copy_changed"),
        }
        Ok(())
    }

    fn append_two_col_tuple(&mut self, two_col_payload: &[u8]) -> Result<(), &'static str> {
        self.write_packet(&[0x00, 0x02])?;
        self.write_packet(two_col_payload)?;
        self.row_count += 1;
        Ok(())
    }

    fn finalize(&mut self) -> Result<(usize, String), &'static str> {
        self.write_packet(&COPY_TRAILER)?;
        self.reset_reader()?;
        let finalized = std::mem::replace(&mut self.digest, Sha256::new()).finalize();
        let mut hex = [0u8; 64];
        write_hex_digest(&mut hex, &finalized);
        let hex_str = std::str::from_utf8(&hex)
            .map_err(|_| "registry_native_provider_copy_changed")?
            .to_owned();
        Ok((self.row_count, hex_str))
    }

    fn reset_reader(&mut self) -> Result<(), &'static str> {
        match &mut self.storage {
            SlotStorage::Memory { read_pos, .. } => {
                *read_pos = 0;
                Ok(())
            }
            SlotStorage::SpoolFile(file) => file
                .seek(SeekFrom::Start(0))
                .map(|_| ())
                .map_err(|_| "registry_native_provider_copy_changed"),
            SlotStorage::Closed => Err("registry_native_provider_copy_changed"),
        }
    }

    fn read_chunk(&mut self, max_bytes: usize) -> Result<Vec<u8>, &'static str> {
        if max_bytes == 0 {
            return Ok(Vec::new());
        }
        match &mut self.storage {
            SlotStorage::Memory { buf, read_pos } => {
                if *read_pos >= buf.len() {
                    return Ok(Vec::new());
                }
                let end = (*read_pos).saturating_add(max_bytes).min(buf.len());
                let slice = buf[*read_pos..end].to_vec();
                *read_pos = end;
                Ok(slice)
            }
            SlotStorage::SpoolFile(file) => {
                let mut out = vec![0u8; max_bytes];
                let count = file
                    .read(&mut out)
                    .map_err(|_| "registry_native_provider_copy_changed")?;
                out.truncate(count);
                Ok(out)
            }
            SlotStorage::Closed => Err("registry_native_provider_copy_changed"),
        }
    }

    fn close(&mut self) {
        self.storage = SlotStorage::Closed;
    }
}

#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct AcaDemuxSlotReader {
    slot: DemuxSlot,
}

impl AcaDemuxSlotReader {
    fn from_slot(slot: DemuxSlot) -> Self {
        Self { slot }
    }

    pub fn reset_inner(&mut self) -> Result<(), &'static str> {
        self.slot.reset_reader()
    }

    pub fn read_chunk_inner(&mut self, max_bytes: usize) -> Result<Vec<u8>, &'static str> {
        self.slot.read_chunk(max_bytes)
    }

    pub fn read_all_inner(&mut self) -> Result<Vec<u8>, &'static str> {
        let mut collected = Vec::new();
        loop {
            let chunk = self.slot.read_chunk(1024 * 1024)?;
            if chunk.is_empty() {
                break;
            }
            collected.extend_from_slice(&chunk);
        }
        Ok(collected)
    }

    pub fn close_inner(&mut self) {
        self.slot.close();
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl AcaDemuxSlotReader {
    fn seek(&mut self, offset: i64) -> pyo3::PyResult<i64> {
        if offset != 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "registry_native_provider_copy_changed",
            ));
        }
        self.reset_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(0)
    }

    #[pyo3(signature = (size=-1))]
    fn read(
        &mut self,
        py: pyo3::Python<'_>,
        size: isize,
    ) -> pyo3::PyResult<pyo3::Py<pyo3::types::PyBytes>> {
        let bytes = if size >= 0 {
            py.detach(|| self.read_chunk_inner(size as usize))
        } else {
            py.detach(|| self.read_all_inner())
        }
        .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(pyo3::types::PyBytes::new(py, &bytes).unbind())
    }

    fn close(&mut self) {
        self.close_inner();
    }
}

#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct AcaBinaryDemuxer {
    slots: Vec<Option<DemuxSlot>>,
    header_done: bool,
    eof: bool,
    finished: bool,
    pending: Vec<u8>,
}

impl AcaBinaryDemuxer {
    pub fn new_inner(
        slot_count: usize,
        max_capture_bytes: usize,
        spool_threshold_bytes: usize,
    ) -> Result<Self, &'static str> {
        let mut slots = Vec::with_capacity(slot_count);
        for _ in 0..slot_count {
            slots.push(Some(DemuxSlot::new(
                max_capture_bytes,
                spool_threshold_bytes,
            )?));
        }
        Ok(Self {
            slots,
            header_done: false,
            eof: false,
            finished: false,
            pending: Vec::new(),
        })
    }

    fn parse_buffer(&mut self, buf: &[u8]) -> Result<usize, &'static str> {
        let mut pos = 0usize;
        if !self.header_done {
            let Some(header_end) =
                consume_copy_header(buf).map_err(|_| "registry_native_provider_copy_changed")?
            else {
                return Ok(0);
            };
            self.header_done = true;
            pos = header_end;
        }
        let total_len = buf.len();
        while !self.eof && total_len - pos >= 2 {
            let field_count = read_be_i16(buf, pos);
            if field_count == -1 {
                pos += 2;
                self.eof = true;
                break;
            }
            if field_count != 3 {
                return Err("registry_native_provider_copy_changed");
            }
            if total_len - pos < 14 {
                break;
            }
            let slot_len = read_be_i32(buf, pos + 2);
            let slot_index_i32 = read_be_i32(buf, pos + 6);
            let key_len_i32 = read_be_i32(buf, pos + 10);
            if slot_len != 4
                || key_len_i32 < 0
                || slot_index_i32 < 0
                || (slot_index_i32 as usize) >= self.slots.len()
            {
                return Err("registry_native_provider_copy_changed");
            }
            let key_len = key_len_i32 as usize;
            let tuple_end = pos
                .checked_add(14)
                .and_then(|base| base.checked_add(key_len))
                .and_then(|mid| mid.checked_add(12))
                .ok_or("registry_native_provider_copy_changed")?;
            if total_len < tuple_end {
                break;
            }
            let npi_len = read_be_i32(buf, pos + 14 + key_len);
            if npi_len != 8 {
                return Err("registry_native_provider_copy_changed");
            }
            let slot = self.slots[slot_index_i32 as usize]
                .as_mut()
                .ok_or("registry_native_provider_copy_changed")?;
            slot.append_two_col_tuple(&buf[pos + 10..tuple_end])?;
            pos = tuple_end;
        }
        if self.eof && pos < total_len {
            return Err("registry_native_provider_copy_changed");
        }
        Ok(pos)
    }

    pub fn feed_bytes_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.finished {
            return Err("registry_native_provider_copy_changed");
        }
        if chunk.is_empty() {
            return Ok(());
        }
        if self.eof {
            return Err("registry_native_provider_copy_changed");
        }
        if self.pending.is_empty() {
            let consumed = self.parse_buffer(chunk)?;
            if consumed < chunk.len() {
                self.pending.extend_from_slice(&chunk[consumed..]);
            }
            return Ok(());
        }
        let mut combined = std::mem::take(&mut self.pending);
        combined.extend_from_slice(chunk);
        let consumed = self.parse_buffer(&combined)?;
        if consumed < combined.len() {
            self.pending.extend_from_slice(&combined[consumed..]);
        }
        Ok(())
    }

    pub fn finish_inner(&mut self) -> Result<Vec<(usize, String)>, &'static str> {
        if self.finished || !self.eof || !self.pending.is_empty() {
            return Err("registry_native_provider_copy_changed");
        }
        self.finished = true;
        let mut summaries = Vec::with_capacity(self.slots.len());
        for slot_opt in &mut self.slots {
            let slot = slot_opt
                .as_mut()
                .ok_or("registry_native_provider_copy_changed")?;
            summaries.push(slot.finalize()?);
        }
        Ok(summaries)
    }

    pub fn take_slot_reader_inner(
        &mut self,
        slot_index: usize,
    ) -> Result<AcaDemuxSlotReader, &'static str> {
        if !self.finished {
            return Err("registry_native_provider_copy_changed");
        }
        let slot = self
            .slots
            .get_mut(slot_index)
            .and_then(Option::take)
            .ok_or("registry_native_provider_copy_changed")?;
        Ok(AcaDemuxSlotReader::from_slot(slot))
    }

    pub fn close_all_inner(&mut self) {
        for slot_opt in &mut self.slots {
            if let Some(slot) = slot_opt.as_mut() {
                slot.close();
            }
            *slot_opt = None;
        }
        self.pending.clear();
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl AcaBinaryDemuxer {
    #[new]
    #[pyo3(signature = (slot_count, max_capture_bytes=DEFAULT_MAX_CAPTURE_BYTES, spool_threshold_bytes=DEFAULT_SPOOL_THRESHOLD_BYTES))]
    fn py_new(
        slot_count: usize,
        max_capture_bytes: usize,
        spool_threshold_bytes: usize,
    ) -> pyo3::PyResult<Self> {
        Self::new_inner(slot_count, max_capture_bytes, spool_threshold_bytes)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_bytes_inner(bytes))
    }

    fn finish(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<Vec<(usize, String)>> {
        py.detach(|| self.finish_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn take_slot_reader(&mut self, slot_index: usize) -> pyo3::PyResult<AcaDemuxSlotReader> {
        self.take_slot_reader_inner(slot_index)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn close_all(&mut self) {
        self.close_all_inner();
    }
}

#[cfg(test)]
#[path = "native_provider_mapping_tests.rs"]
mod tests;
