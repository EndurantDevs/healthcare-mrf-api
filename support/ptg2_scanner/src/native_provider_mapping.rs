// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Streaming binary COPY demultiplexer and parallel provider-fact mapper for native ACA/PTG sources.

#[cfg(feature = "python")]
use crate::fhir_typed_mapping::feed_py_chunk;
use crate::fhir_typed_mapping::{consume_copy_header, read_be_i16, read_be_i32, write_hex_digest};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::sync::Arc;

#[path = "aca_sorted_capture.rs"]
mod aca_sorted_capture;
pub use aca_sorted_capture::{
    AcaSortedCapture, DEFAULT_ACA_MAX_IN_MEM_ROWS, DEFAULT_ACA_MAX_SPILL_BYTES,
};
#[path = "native_provider_fact_mapper.rs"]
mod fact_mapper;
pub use fact_mapper::{
    native_provider_evidence_id, native_provider_evidence_raw, NativeProviderFactMapper,
    DEFAULT_FACT_SPILL_ROWS,
};
#[path = "provider_only_spool.rs"]
mod po_spool;
pub use po_spool::{
    CompactNpiEvidenceRow, NativeFactWorkerMapper, ProviderOnlySortedSpool,
    DEFAULT_SPOOL_IN_MEMORY_ROWS,
};

const CAPTURE_DIGEST_PREFIX: &[u8] = b"registry-native-provider-capture-v1:binary:";
const COPY_HEADER_FULL: [u8; 19] = [
    b'P', b'G', b'C', b'O', b'P', b'Y', b'\n', 0xff, b'\r', b'\n', 0x00, 0, 0, 0, 0, 0, 0, 0, 0,
];
const COPY_TRAILER: [u8; 2] = [0xff, 0xff];
pub const DEFAULT_MAX_CAPTURE_BYTES: usize = 2 * 1024 * 1024 * 1024;
pub const DEFAULT_SPOOL_THRESHOLD_BYTES: usize = 4 * 1024 * 1024;

enum SlotStorage {
    Memory {
        buf: Vec<u8>,
        read_pos: usize,
    },
    SpoolFile(File),
    #[cfg(unix)]
    SharedExtent {
        file: Arc<File>,
        start: u64,
        length: u64,
        read_pos: u64,
    },
    Closed,
}

struct OrderedSlotMeta {
    start: u64,
    length: u64,
    started: bool,
    digest: Sha256,
    row_count: usize,
    byte_count: usize,
}

impl OrderedSlotMeta {
    fn new(max_capture_bytes: usize) -> Result<Self, &'static str> {
        if COPY_HEADER_FULL.len() > max_capture_bytes {
            return Err("registry_native_provider_copy_bounds");
        }
        let mut digest = Sha256::new();
        digest.update(CAPTURE_DIGEST_PREFIX);
        digest.update(COPY_HEADER_FULL);
        Ok(Self {
            start: 0,
            length: 0,
            started: false,
            digest,
            row_count: 0,
            byte_count: COPY_HEADER_FULL.len(),
        })
    }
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
            #[cfg(unix)]
            SlotStorage::SharedExtent { .. } => {
                return Err("registry_native_provider_copy_changed")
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
            #[cfg(unix)]
            SlotStorage::SharedExtent { read_pos, .. } => {
                *read_pos = 0;
                Ok(())
            }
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
            #[cfg(unix)]
            SlotStorage::SharedExtent {
                file,
                start,
                length,
                read_pos,
            } => {
                let header_len = COPY_HEADER_FULL.len() as u64;
                let body_end = header_len
                    .checked_add(*length)
                    .ok_or("registry_native_provider_copy_changed")?;
                let total_len = body_end
                    .checked_add(COPY_TRAILER.len() as u64)
                    .ok_or("registry_native_provider_copy_changed")?;
                if *read_pos >= total_len {
                    return Ok(Vec::new());
                }
                let remaining = (total_len - *read_pos).min(max_bytes as u64) as usize;
                let mut out = Vec::with_capacity(remaining);
                while out.len() < remaining && *read_pos < total_len {
                    let want = remaining - out.len();
                    if *read_pos < header_len {
                        let off = *read_pos as usize;
                        let take = want.min(COPY_HEADER_FULL.len() - off);
                        out.extend_from_slice(&COPY_HEADER_FULL[off..off + take]);
                        *read_pos += take as u64;
                    } else if *read_pos < body_end {
                        let body_off = *read_pos - header_len;
                        let take = want.min((body_end - *read_pos) as usize);
                        let base_len = out.len();
                        out.resize(base_len + take, 0);
                        let file_off = start
                            .checked_add(body_off)
                            .ok_or("registry_native_provider_copy_changed")?;
                        let count = file
                            .read_at(&mut out[base_len..], file_off)
                            .map_err(|_| "registry_native_provider_copy_changed")?;
                        if count == 0 {
                            return Err("registry_native_provider_copy_changed");
                        }
                        out.truncate(base_len + count);
                        *read_pos += count as u64;
                    } else {
                        let off = (*read_pos - body_end) as usize;
                        let take = want.min(COPY_TRAILER.len() - off);
                        out.extend_from_slice(&COPY_TRAILER[off..off + take]);
                        *read_pos += take as u64;
                    }
                }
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
    ordered_slots: Option<Vec<OrderedSlotMeta>>,
    ordered_writer: Option<BufWriter<File>>,
    ordered_file_len: u64,
    last_slot: Option<usize>,
    max_capture_bytes: usize,
    spool_threshold_bytes: usize,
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
        Self::new_inner_with_mode(slot_count, max_capture_bytes, spool_threshold_bytes, false)
    }

    pub fn new_inner_with_mode(
        slot_count: usize,
        max_capture_bytes: usize,
        spool_threshold_bytes: usize,
        ordered: bool,
    ) -> Result<Self, &'static str> {
        #[cfg(unix)]
        if ordered {
            let mut ordered_slots = Vec::with_capacity(slot_count);
            for _ in 0..slot_count {
                ordered_slots.push(OrderedSlotMeta::new(max_capture_bytes)?);
            }
            let file = tempfile::tempfile().map_err(|_| "registry_native_provider_copy_changed")?;
            return Ok(Self {
                slots: Vec::new(),
                ordered_slots: Some(ordered_slots),
                ordered_writer: Some(BufWriter::with_capacity(64 * 1024, file)),
                ordered_file_len: 0,
                last_slot: None,
                max_capture_bytes,
                spool_threshold_bytes,
                header_done: false,
                eof: false,
                finished: false,
                pending: Vec::new(),
            });
        }
        let _ = ordered;
        let mut slots = Vec::with_capacity(slot_count);
        for _ in 0..slot_count {
            slots.push(Some(DemuxSlot::new(
                max_capture_bytes,
                spool_threshold_bytes,
            )?));
        }
        Ok(Self {
            slots,
            ordered_slots: None,
            ordered_writer: None,
            ordered_file_len: 0,
            last_slot: None,
            max_capture_bytes,
            spool_threshold_bytes,
            header_done: false,
            eof: false,
            finished: false,
            pending: Vec::new(),
        })
    }

    fn slot_count(&self) -> usize {
        if let Some(ordered) = self.ordered_slots.as_ref() {
            ordered.len()
        } else {
            self.slots.len()
        }
    }

    fn append_tuple_to_slot(
        &mut self,
        slot_idx: usize,
        two_col_payload: &[u8],
    ) -> Result<(), &'static str> {
        if let Some(ordered_slots) = self.ordered_slots.as_mut() {
            if let Some(prev) = self.last_slot
                && slot_idx < prev
            {
                return Err("registry_native_provider_copy_changed");
            }
            self.last_slot = Some(slot_idx);
            let meta = ordered_slots
                .get_mut(slot_idx)
                .ok_or("registry_native_provider_copy_changed")?;
            let tuple_bytes = 2usize
                .checked_add(two_col_payload.len())
                .ok_or("registry_native_provider_copy_bounds")?;
            let next_bytes = meta
                .byte_count
                .checked_add(tuple_bytes)
                .ok_or("registry_native_provider_copy_bounds")?;
            if next_bytes > self.max_capture_bytes {
                return Err("registry_native_provider_copy_bounds");
            }
            let writer = self
                .ordered_writer
                .as_mut()
                .ok_or("registry_native_provider_copy_changed")?;
            if !meta.started {
                meta.start = self.ordered_file_len;
                meta.started = true;
            }
            writer
                .write_all(&[0x00, 0x02])
                .and_then(|_| writer.write_all(two_col_payload))
                .map_err(|_| "registry_native_provider_copy_changed")?;
            let next_file_len = self
                .ordered_file_len
                .checked_add(tuple_bytes as u64)
                .ok_or("registry_native_provider_copy_bounds")?;
            let next_slot_len = meta
                .length
                .checked_add(tuple_bytes as u64)
                .ok_or("registry_native_provider_copy_bounds")?;
            self.ordered_file_len = next_file_len;
            meta.length = next_slot_len;
            meta.byte_count = next_bytes;
            meta.digest.update([0x00, 0x02]);
            meta.digest.update(two_col_payload);
            meta.row_count += 1;
            return Ok(());
        }
        let slot = self.slots[slot_idx]
            .as_mut()
            .ok_or("registry_native_provider_copy_changed")?;
        slot.append_two_col_tuple(two_col_payload)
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
                || (slot_index_i32 as usize) >= self.slot_count()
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
            self.append_tuple_to_slot(slot_index_i32 as usize, &buf[pos + 10..tuple_end])?;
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
        #[cfg(unix)]
        if let Some(ordered_slots) = self.ordered_slots.take() {
            let mut writer = self
                .ordered_writer
                .take()
                .ok_or("registry_native_provider_copy_changed")?;
            writer
                .flush()
                .map_err(|_| "registry_native_provider_copy_changed")?;
            let file = writer
                .into_inner()
                .map_err(|_| "registry_native_provider_copy_changed")?;
            let shared_file = Arc::new(file);
            let mut summaries = Vec::with_capacity(ordered_slots.len());
            let mut built_slots = Vec::with_capacity(ordered_slots.len());
            for mut meta in ordered_slots {
                let next_bytes = meta
                    .byte_count
                    .checked_add(COPY_TRAILER.len())
                    .ok_or("registry_native_provider_copy_bounds")?;
                if next_bytes > self.max_capture_bytes {
                    return Err("registry_native_provider_copy_bounds");
                }
                meta.digest.update(COPY_TRAILER);
                let finalized = meta.digest.finalize();
                let mut hex = [0u8; 64];
                write_hex_digest(&mut hex, &finalized);
                let hex_str = std::str::from_utf8(&hex)
                    .map_err(|_| "registry_native_provider_copy_changed")?
                    .to_owned();
                summaries.push((meta.row_count, hex_str));
                built_slots.push(Some(DemuxSlot {
                    storage: SlotStorage::SharedExtent {
                        file: Arc::clone(&shared_file),
                        start: meta.start,
                        length: meta.length,
                        read_pos: 0,
                    },
                    digest: Sha256::new(),
                    row_count: meta.row_count,
                    byte_count: next_bytes,
                    max_capture_bytes: self.max_capture_bytes,
                    spool_threshold_bytes: self.spool_threshold_bytes,
                }));
            }
            self.slots = built_slots;
            return Ok(summaries);
        }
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
        self.ordered_writer = None;
        self.ordered_slots = None;
        for slot_opt in &mut self.slots {
            if let Some(slot) = slot_opt.as_mut() {
                slot.close();
            }
            *slot_opt = None;
        }
        self.pending = Vec::new();
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl AcaBinaryDemuxer {
    #[new]
    #[pyo3(signature = (slot_count, max_capture_bytes=DEFAULT_MAX_CAPTURE_BYTES, spool_threshold_bytes=DEFAULT_SPOOL_THRESHOLD_BYTES, ordered=false))]
    fn py_new(
        slot_count: usize,
        max_capture_bytes: usize,
        spool_threshold_bytes: usize,
        ordered: bool,
    ) -> pyo3::PyResult<Self> {
        Self::new_inner_with_mode(
            slot_count,
            max_capture_bytes,
            spool_threshold_bytes,
            ordered,
        )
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
