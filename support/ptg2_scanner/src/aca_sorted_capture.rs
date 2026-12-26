// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Bounded parallel-shard sorter and deduplicator for unsorted compact ACA binary COPY streams.

#[cfg(feature = "python")]
use crate::fhir_typed_mapping::feed_py_chunk;
use crate::fhir_typed_mapping::{read_be_i16, read_be_i32, write_hex_digest};
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{BufWriter, Write};
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};

use super::{
    AcaDemuxSlotReader, DemuxSlot, OrderedSlotMeta, SlotStorage, CAPTURE_DIGEST_PREFIX,
    COPY_HEADER_FULL, COPY_TRAILER,
};
#[cfg(any(feature = "python", test))]
use super::{DEFAULT_MAX_CAPTURE_BYTES, DEFAULT_SPOOL_THRESHOLD_BYTES};

type SlotSummary = (usize, String);
type BuiltSlotList = (Vec<SlotSummary>, Vec<Option<DemuxSlot>>);
type SpillBuiltSlots = (Vec<SlotSummary>, Vec<Option<DemuxSlot>>, u64);
type FinishResult = (Vec<SlotSummary>, u64, u64);

pub const DEFAULT_ACA_MAX_IN_MEM_ROWS: usize = 16_000_000;
pub const DEFAULT_ACA_MAX_SPILL_BYTES: u64 = 8 * 1024 * 1024 * 1024;
const MIN_ACA_NPI: i64 = 1_000_000_000;
const MAX_ACA_NPI: i64 = 2_999_999_999;
const SHARD_FLUSH_BATCH_ROWS: usize = 65_536;
const MAX_MERGE_FANIN: usize = 16;
const RUN_READ_BUF_U64S: usize = 8192;
const SLOT_WRITE_BUF_BYTES: usize = 64 * 1024;
const COPY_SIG_PREFIX: &[u8; 11] = b"PGCOPY\n\xff\r\n\x00";

#[inline]
fn read_be_i64(buf: &[u8], offset: usize) -> i64 {
    i64::from_be_bytes([
        buf[offset],
        buf[offset + 1],
        buf[offset + 2],
        buf[offset + 3],
        buf[offset + 4],
        buf[offset + 5],
        buf[offset + 6],
        buf[offset + 7],
    ])
}

struct SpillRun {
    file: File,
    len_rows: usize,
    bytes: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HeaderState {
    ReadingFixed,
    SkippingExt(usize),
    Done,
}

struct ShardParser {
    header_state: HeaderState,
    eof: bool,
    finished: bool,
    failed: bool,
    pending: Vec<u8>,
    local_buf: Vec<u64>,
    parsed_rows: u64,
}

impl ShardParser {
    fn new() -> Self {
        Self {
            header_state: HeaderState::ReadingFixed,
            eof: false,
            finished: false,
            failed: false,
            pending: Vec::new(),
            local_buf: Vec::with_capacity(SHARD_FLUSH_BATCH_ROWS.min(4096)),
            parsed_rows: 0,
        }
    }

    fn parse_buffer(
        &mut self,
        buf: &[u8],
        ordinal_count: usize,
        flush_threshold: usize,
        store: &Mutex<CaptureStore>,
    ) -> Result<usize, &'static str> {
        let mut pos = 0usize;
        let total_len = buf.len();
        if self.header_state == HeaderState::ReadingFixed {
            if total_len < 19 {
                return Ok(0);
            }
            if &buf[..11] != COPY_SIG_PREFIX {
                return Err("registry_native_provider_copy_changed");
            }
            let flags = u32::from_be_bytes([buf[11], buf[12], buf[13], buf[14]]);
            if (flags & 0xFFFF_0000) != 0 {
                return Err("registry_native_provider_copy_changed");
            }
            let ext_len = read_be_i32(buf, 15);
            if ext_len < 0 {
                return Err("registry_native_provider_copy_changed");
            }
            pos = 19;
            self.header_state = if ext_len == 0 {
                HeaderState::Done
            } else {
                HeaderState::SkippingExt(ext_len as usize)
            };
        }
        if let HeaderState::SkippingExt(rem) = self.header_state {
            let avail = total_len - pos;
            if avail < rem {
                self.header_state = HeaderState::SkippingExt(rem - avail);
                return Ok(total_len);
            }
            pos += rem;
            self.header_state = HeaderState::Done;
        }
        while !self.eof && total_len - pos >= 2 {
            let field_count = read_be_i16(buf, pos);
            if field_count == -1 {
                pos += 2;
                self.eof = true;
                break;
            }
            if field_count != 2 {
                return Err("registry_native_provider_copy_changed");
            }
            if total_len - pos < 22 {
                break;
            }
            let ord_len = read_be_i32(buf, pos + 2);
            let ord_i32 = read_be_i32(buf, pos + 6);
            let npi_len = read_be_i32(buf, pos + 10);
            let npi_i64 = read_be_i64(buf, pos + 14);
            if ord_len != 4
                || ord_i32 < 0
                || (ord_i32 as usize) >= ordinal_count
                || npi_len != 8
                || !(MIN_ACA_NPI..=MAX_ACA_NPI).contains(&npi_i64)
            {
                return Err("registry_native_provider_copy_changed");
            }
            let packed = ((ord_i32 as u64) << 32) | (npi_i64 as u64);
            self.local_buf.push(packed);
            self.parsed_rows += 1;
            pos += 22;
            if self.local_buf.len() >= flush_threshold {
                self.flush_local(store)?;
            }
        }
        if self.eof && pos < total_len {
            return Err("registry_native_provider_copy_changed");
        }
        Ok(pos)
    }

    fn feed_chunk(
        &mut self,
        chunk: &[u8],
        ordinal_count: usize,
        flush_threshold: usize,
        store: &Mutex<CaptureStore>,
    ) -> Result<(), &'static str> {
        if self.failed || self.finished {
            self.failed = true;
            return Err("registry_native_provider_copy_changed");
        }
        if chunk.is_empty() {
            return Ok(());
        }
        if self.eof {
            self.failed = true;
            return Err("registry_native_provider_copy_changed");
        }
        let result = if self.pending.is_empty() {
            match self.parse_buffer(chunk, ordinal_count, flush_threshold, store) {
                Ok(consumed) => {
                    if consumed < chunk.len() {
                        self.pending.extend_from_slice(&chunk[consumed..]);
                    }
                    Ok(())
                }
                Err(err) => Err(err),
            }
        } else {
            let mut combined = std::mem::take(&mut self.pending);
            combined.extend_from_slice(chunk);
            match self.parse_buffer(&combined, ordinal_count, flush_threshold, store) {
                Ok(consumed) => {
                    if consumed < combined.len() {
                        self.pending.extend_from_slice(&combined[consumed..]);
                    }
                    Ok(())
                }
                Err(err) => Err(err),
            }
        };
        if let Err(err) = result {
            self.failed = true;
            return Err(err);
        }
        if self.local_buf.len() >= flush_threshold
            && let Err(err) = self.flush_local(store)
        {
            self.failed = true;
            return Err(err);
        }
        Ok(())
    }

    fn flush_local(&mut self, store: &Mutex<CaptureStore>) -> Result<(), &'static str> {
        if self.local_buf.is_empty() {
            return Ok(());
        }
        let mut guard = store
            .lock()
            .map_err(|_| "registry_native_provider_copy_changed")?;
        let res = guard.append_slice(&self.local_buf);
        self.local_buf.clear();
        res
    }

    fn finish(&mut self, store: &Mutex<CaptureStore>) -> Result<u64, &'static str> {
        if self.failed {
            return Err("registry_native_provider_copy_changed");
        }
        if self.finished {
            return Ok(self.parsed_rows);
        }
        if self.header_state != HeaderState::Done || !self.eof || !self.pending.is_empty() {
            self.failed = true;
            return Err("registry_native_provider_copy_changed");
        }
        if let Err(err) = self.flush_local(store) {
            self.failed = true;
            return Err(err);
        }
        self.finished = true;
        Ok(self.parsed_rows)
    }
}

struct CaptureStore {
    in_mem: Vec<u64>,
    runs: Vec<SpillRun>,
    live_spill_bytes: u64,
    total_input_rows: u64,
    max_in_mem_rows: usize,
    max_spill_bytes: u64,
    closed: bool,
    failed: bool,
}

impl CaptureStore {
    fn new(max_in_mem_rows: usize, max_spill_bytes: u64) -> Self {
        Self {
            in_mem: Vec::new(),
            runs: Vec::new(),
            live_spill_bytes: 0,
            total_input_rows: 0,
            max_in_mem_rows,
            max_spill_bytes,
            closed: false,
            failed: false,
        }
    }

    fn append_slice(&mut self, mut slice: &[u64]) -> Result<(), &'static str> {
        if self.closed || self.failed {
            return Err("registry_native_provider_copy_changed");
        }
        while !slice.is_empty() {
            if self.in_mem.len() >= self.max_in_mem_rows
                && let Err(err) = self.compact_or_spill_in_mem()
            {
                self.failed = true;
                return Err(err);
            }
            let room = self.max_in_mem_rows.saturating_sub(self.in_mem.len());
            if room == 0 {
                if let Err(err) = self.spill_sorted_in_mem() {
                    self.failed = true;
                    return Err(err);
                }
                continue;
            }
            let take = room.min(slice.len());
            let (head, tail) = slice.split_at(take);
            self.total_input_rows =
                self.total_input_rows
                    .checked_add(take as u64)
                    .ok_or_else(|| {
                        self.failed = true;
                        "registry_native_provider_copy_bounds"
                    })?;
            self.in_mem.extend_from_slice(head);
            slice = tail;
            if self.in_mem.len() >= self.max_in_mem_rows
                && let Err(err) = self.compact_or_spill_in_mem()
            {
                self.failed = true;
                return Err(err);
            }
        }
        Ok(())
    }

    fn compact_or_spill_in_mem(&mut self) -> Result<(), &'static str> {
        self.in_mem.par_sort_unstable();
        self.in_mem.dedup();
        let keep_limit = self.max_in_mem_rows / 2;
        if self.runs.is_empty() && keep_limit > 0 && self.in_mem.len() < keep_limit {
            return Ok(());
        }
        self.spill_sorted_in_mem()
    }

    fn spill_sorted_in_mem(&mut self) -> Result<(), &'static str> {
        if self.in_mem.is_empty() {
            return Ok(());
        }
        let run_bytes = (self.in_mem.len() as u64)
            .checked_mul(8)
            .ok_or("registry_native_provider_copy_bounds")?;
        let next_live = self
            .live_spill_bytes
            .checked_add(run_bytes)
            .ok_or("registry_native_provider_copy_bounds")?;
        if next_live > self.max_spill_bytes {
            return Err("registry_native_provider_copy_bounds");
        }
        let mut file = tempfile::tempfile().map_err(|_| "registry_native_provider_copy_changed")?;
        write_u64_slice_le(&mut file, &self.in_mem)?;
        self.runs.push(SpillRun {
            file,
            len_rows: self.in_mem.len(),
            bytes: run_bytes,
        });
        self.live_spill_bytes = next_live;
        self.in_mem.clear();
        Ok(())
    }

    fn clear(&mut self) {
        self.closed = true;
        self.failed = true;
        self.in_mem = Vec::new();
        self.runs.clear();
        self.live_spill_bytes = 0;
    }
}

fn write_u64_slice_le(file: &mut File, values: &[u64]) -> Result<(), &'static str> {
    let mut writer = BufWriter::with_capacity(SLOT_WRITE_BUF_BYTES, file);
    for &value in values {
        writer
            .write_all(&value.to_le_bytes())
            .map_err(|_| "registry_native_provider_copy_changed")?;
    }
    writer
        .flush()
        .map_err(|_| "registry_native_provider_copy_changed")
}

struct RunReader<'a> {
    file: &'a File,
    next_offset: u64,
    remaining_rows: usize,
    buf: Vec<u64>,
    pos: usize,
}

impl<'a> RunReader<'a> {
    fn new(run: &'a SpillRun) -> Self {
        Self {
            file: &run.file,
            next_offset: 0,
            remaining_rows: run.len_rows,
            buf: Vec::new(),
            pos: 0,
        }
    }

    fn refill(&mut self) -> Result<bool, &'static str> {
        if self.remaining_rows == 0 {
            return Ok(false);
        }
        let take_rows = self.remaining_rows.min(RUN_READ_BUF_U64S);
        let mut raw = vec![0u8; take_rows * 8];
        read_exact_at_compat(self.file, &mut raw, self.next_offset)?;
        self.next_offset = self
            .next_offset
            .checked_add(raw.len() as u64)
            .ok_or("registry_native_provider_copy_bounds")?;
        self.remaining_rows -= take_rows;
        self.buf.clear();
        self.buf.reserve(take_rows);
        for &chunk in raw.as_chunks::<8>().0 {
            self.buf.push(u64::from_le_bytes(chunk));
        }
        self.pos = 0;
        Ok(true)
    }

    fn next_val(&mut self) -> Result<Option<u64>, &'static str> {
        if self.pos >= self.buf.len() && !self.refill()? {
            return Ok(None);
        }
        let val = self.buf[self.pos];
        self.pos += 1;
        Ok(Some(val))
    }
}

#[cfg(unix)]
fn read_exact_at_compat(
    file: &File,
    mut buf: &mut [u8],
    mut offset: u64,
) -> Result<(), &'static str> {
    while !buf.is_empty() {
        let count = file
            .read_at(buf, offset)
            .map_err(|_| "registry_native_provider_copy_changed")?;
        if count == 0 {
            return Err("registry_native_provider_copy_changed");
        }
        buf = &mut buf[count..];
        offset = offset
            .checked_add(count as u64)
            .ok_or("registry_native_provider_copy_bounds")?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn read_exact_at_compat(file: &File, buf: &mut [u8], offset: u64) -> Result<(), &'static str> {
    let mut cloned = file
        .try_clone()
        .map_err(|_| "registry_native_provider_copy_changed")?;
    cloned
        .seek(SeekFrom::Start(offset))
        .and_then(|_| cloned.read_exact(buf))
        .map_err(|_| "registry_native_provider_copy_changed")
}

fn compact_runs_to_fanin(
    mut current_runs: Vec<SpillRun>,
    mut live_spill_bytes: u64,
    max_spill_bytes: u64,
) -> Result<Vec<SpillRun>, &'static str> {
    while current_runs.len() > MAX_MERGE_FANIN {
        let mut remaining = current_runs;
        let mut next_runs = Vec::with_capacity(remaining.len().div_ceil(MAX_MERGE_FANIN));
        while !remaining.is_empty() {
            let take = remaining.len().min(MAX_MERGE_FANIN);
            let tail = remaining.split_off(take);
            let group = remaining;
            remaining = tail;
            if group.len() == 1 {
                next_runs.extend(group);
                continue;
            }
            let group_bytes: u64 = group.iter().map(|r| r.bytes).sum();
            let merged_run = merge_group_into_run(&group, live_spill_bytes, max_spill_bytes)?;
            let merged_bytes = merged_run.bytes;
            // Drop input tempfiles immediately so their spill space is reclaimed before the next group.
            drop(group);
            live_spill_bytes = live_spill_bytes
                .saturating_sub(group_bytes)
                .checked_add(merged_bytes)
                .ok_or("registry_native_provider_copy_bounds")?;
            next_runs.push(merged_run);
        }
        current_runs = next_runs;
    }
    Ok(current_runs)
}

fn merge_group_into_run(
    group: &[SpillRun],
    live_spill_bytes: u64,
    max_spill_bytes: u64,
) -> Result<SpillRun, &'static str> {
    let mut readers: Vec<RunReader<'_>> = group.iter().map(RunReader::new).collect();
    let mut heap: BinaryHeap<Reverse<(u64, usize)>> = BinaryHeap::with_capacity(readers.len());
    for (idx, reader) in readers.iter_mut().enumerate() {
        if let Some(val) = reader.next_val()? {
            heap.push(Reverse((val, idx)));
        }
    }
    let dst_file = tempfile::tempfile().map_err(|_| "registry_native_provider_copy_changed")?;
    let mut writer = BufWriter::with_capacity(SLOT_WRITE_BUF_BYTES, dst_file);
    let mut last_emitted: Option<u64> = None;
    let mut emitted_rows = 0usize;
    let mut run_bytes = 0u64;
    while let Some(Reverse((val, idx))) = heap.pop() {
        if let Some(next) = readers[idx].next_val()? {
            heap.push(Reverse((next, idx)));
        }
        if last_emitted == Some(val) {
            continue;
        }
        last_emitted = Some(val);
        run_bytes = run_bytes
            .checked_add(8)
            .ok_or("registry_native_provider_copy_bounds")?;
        let peak_bytes = live_spill_bytes
            .checked_add(run_bytes)
            .ok_or("registry_native_provider_copy_bounds")?;
        if peak_bytes > max_spill_bytes {
            return Err("registry_native_provider_copy_bounds");
        }
        writer
            .write_all(&val.to_le_bytes())
            .map_err(|_| "registry_native_provider_copy_changed")?;
        emitted_rows += 1;
    }
    writer
        .flush()
        .map_err(|_| "registry_native_provider_copy_changed")?;
    let file = writer
        .into_inner()
        .map_err(|_| "registry_native_provider_copy_changed")?;
    Ok(SpillRun {
        file,
        len_rows: emitted_rows,
        bytes: run_bytes,
    })
}

#[inline]
fn encode_two_col_tuple(dst: &mut Vec<u8>, key: &[u8], npi: u32) {
    dst.extend_from_slice(&[0x00, 0x02]);
    dst.extend_from_slice(&(key.len() as i32).to_be_bytes());
    dst.extend_from_slice(key);
    dst.extend_from_slice(&8i32.to_be_bytes());
    dst.extend_from_slice(&(npi as i64).to_be_bytes());
}

fn finalize_digest_hex(digest: Sha256) -> Result<String, &'static str> {
    let finalized = digest.finalize();
    let mut hex = [0u8; 64];
    write_hex_digest(&mut hex, &finalized);
    std::str::from_utf8(&hex)
        .map_err(|_| "registry_native_provider_copy_changed")
        .map(str::to_owned)
}

#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct AcaSortedCapture {
    slot_count: usize,
    ordinals: Vec<(u32, Box<[u8]>)>,
    slot_ord_ranges: Vec<(u32, u32)>,
    max_capture_bytes: usize,
    spool_threshold_bytes: usize,
    shard_flush_rows: usize,
    shards: Mutex<Vec<Arc<Mutex<ShardParser>>>>,
    default_shard: Mutex<Option<usize>>,
    store: Mutex<CaptureStore>,
    slots: Vec<Option<DemuxSlot>>,
    finished: bool,
    closed: bool,
}

impl AcaSortedCapture {
    pub fn new_inner(
        slot_source_keys: Vec<Vec<String>>,
        max_capture_bytes: usize,
        spool_threshold_bytes: usize,
        max_in_mem_rows: usize,
        max_spill_bytes: u64,
    ) -> Result<Self, &'static str> {
        let min_frame = COPY_HEADER_FULL
            .len()
            .checked_add(COPY_TRAILER.len())
            .ok_or("registry_native_provider_copy_bounds")?;
        if max_in_mem_rows == 0 || max_capture_bytes < min_frame {
            return Err("registry_native_provider_copy_bounds");
        }
        let slot_count = slot_source_keys.len();
        let mut ordinals: Vec<(u32, Box<[u8]>)> = Vec::new();
        let mut slot_ord_ranges: Vec<(u32, u32)> = Vec::with_capacity(slot_count);
        for (slot_idx, keys) in slot_source_keys.into_iter().enumerate() {
            let slot_u32 =
                u32::try_from(slot_idx).map_err(|_| "registry_native_provider_copy_bounds")?;
            let start_ord = u32::try_from(ordinals.len())
                .map_err(|_| "registry_native_provider_copy_bounds")?;
            for key in keys {
                let raw = key.into_bytes();
                if raw.len() > i32::MAX as usize {
                    return Err("registry_native_provider_copy_bounds");
                }
                if ordinals.len() > start_ord as usize
                    && let Some((_, prev)) = ordinals.last()
                    && prev.as_ref() >= raw.as_slice()
                {
                    return Err("registry_native_provider_copy_changed");
                }
                if ordinals.len() >= i32::MAX as usize {
                    return Err("registry_native_provider_copy_bounds");
                }
                ordinals.push((slot_u32, raw.into_boxed_slice()));
            }
            let end_ord = u32::try_from(ordinals.len())
                .map_err(|_| "registry_native_provider_copy_bounds")?;
            slot_ord_ranges.push((start_ord, end_ord));
        }
        Ok(Self {
            slot_count,
            ordinals,
            slot_ord_ranges,
            max_capture_bytes,
            spool_threshold_bytes,
            shard_flush_rows: SHARD_FLUSH_BATCH_ROWS.min(max_in_mem_rows).max(1),
            shards: Mutex::new(Vec::new()),
            default_shard: Mutex::new(None),
            store: Mutex::new(CaptureStore::new(max_in_mem_rows, max_spill_bytes)),
            slots: Vec::new(),
            finished: false,
            closed: false,
        })
    }

    pub fn open_shard_inner(&self) -> Result<usize, &'static str> {
        if self.finished || self.closed {
            return Err("registry_native_provider_copy_changed");
        }
        let mut guard = self
            .shards
            .lock()
            .map_err(|_| "registry_native_provider_copy_changed")?;
        let id = guard.len();
        guard.push(Arc::new(Mutex::new(ShardParser::new())));
        Ok(id)
    }

    fn shard_handle(&self, shard_id: usize) -> Result<Arc<Mutex<ShardParser>>, &'static str> {
        let guard = self
            .shards
            .lock()
            .map_err(|_| "registry_native_provider_copy_changed")?;
        guard
            .get(shard_id)
            .cloned()
            .ok_or("registry_native_provider_copy_changed")
    }

    pub fn feed_shard_bytes_inner(
        &self,
        shard_id: usize,
        chunk: &[u8],
    ) -> Result<(), &'static str> {
        if self.finished || self.closed {
            return Err("registry_native_provider_copy_changed");
        }
        let shard = self.shard_handle(shard_id)?;
        let mut parser = shard
            .lock()
            .map_err(|_| "registry_native_provider_copy_changed")?;
        parser.feed_chunk(
            chunk,
            self.ordinals.len(),
            self.shard_flush_rows,
            &self.store,
        )
    }

    pub fn finish_shard_inner(&self, shard_id: usize) -> Result<u64, &'static str> {
        if self.finished || self.closed {
            return Err("registry_native_provider_copy_changed");
        }
        let shard = self.shard_handle(shard_id)?;
        let mut parser = shard
            .lock()
            .map_err(|_| "registry_native_provider_copy_changed")?;
        parser.finish(&self.store)
    }

    pub fn feed_bytes_inner(&self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.finished || self.closed {
            return Err("registry_native_provider_copy_changed");
        }
        let shard_id = {
            let mut default_guard = self
                .default_shard
                .lock()
                .map_err(|_| "registry_native_provider_copy_changed")?;
            if let Some(id) = *default_guard {
                id
            } else {
                let id = self.open_shard_inner()?;
                *default_guard = Some(id);
                id
            }
        };
        self.feed_shard_bytes_inner(shard_id, chunk)
    }

    fn flush_all_shards(&self) -> Result<(), &'static str> {
        let shards = {
            let guard = self
                .shards
                .lock()
                .map_err(|_| "registry_native_provider_copy_changed")?;
            if guard.is_empty() {
                return Err("registry_native_provider_copy_changed");
            }
            guard.clone()
        };
        for shard in shards {
            let mut parser = shard
                .lock()
                .map_err(|_| "registry_native_provider_copy_changed")?;
            parser.finish(&self.store)?;
        }
        Ok(())
    }

    fn build_slots_in_memory(&self, sorted_unique: &[u64]) -> Result<BuiltSlotList, &'static str> {
        let mut slot_slices: Vec<&[u64]> = Vec::with_capacity(self.slot_count);
        let mut extents: Vec<(u64, u64)> = Vec::with_capacity(self.slot_count);
        let mut file_cursor = 0u64;
        for &(start_ord, end_ord) in &self.slot_ord_ranges {
            let lo = sorted_unique.partition_point(|&v| ((v >> 32) as u32) < start_ord);
            let hi = sorted_unique.partition_point(|&v| ((v >> 32) as u32) < end_ord);
            let slice = &sorted_unique[lo..hi];
            let mut body_len = 0usize;
            for &val in slice {
                let ord = (val >> 32) as usize;
                let key_len = self.ordinals[ord].1.len();
                let tuple_len = 18usize
                    .checked_add(key_len)
                    .ok_or("registry_native_provider_copy_bounds")?;
                body_len = body_len
                    .checked_add(tuple_len)
                    .ok_or("registry_native_provider_copy_bounds")?;
            }
            let total_bytes = COPY_HEADER_FULL
                .len()
                .checked_add(body_len)
                .and_then(|n| n.checked_add(COPY_TRAILER.len()))
                .ok_or("registry_native_provider_copy_bounds")?;
            if total_bytes > self.max_capture_bytes {
                return Err("registry_native_provider_copy_bounds");
            }
            let start = file_cursor;
            let len_u64 = body_len as u64;
            file_cursor = file_cursor
                .checked_add(len_u64)
                .ok_or("registry_native_provider_copy_bounds")?;
            slot_slices.push(slice);
            extents.push((start, len_u64));
        }

        #[cfg(unix)]
        {
            let shared_file = Arc::new(
                tempfile::tempfile().map_err(|_| "registry_native_provider_copy_changed")?,
            );
            let per_slot: Result<Vec<(SlotSummary, DemuxSlot)>, &'static str> = (0..self
                .slot_count)
                .into_par_iter()
                .map(|slot_idx| {
                    let slice = slot_slices[slot_idx];
                    let (start, length) = extents[slot_idx];
                    let mut digest = Sha256::new();
                    digest.update(CAPTURE_DIGEST_PREFIX);
                    digest.update(COPY_HEADER_FULL);
                    let mut out = Vec::with_capacity(SLOT_WRITE_BUF_BYTES);
                    let mut write_off = start;
                    for &val in slice {
                        let ord = (val >> 32) as usize;
                        let npi = val as u32;
                        let key = &self.ordinals[ord].1;
                        encode_two_col_tuple(&mut out, key, npi);
                        if out.len() >= SLOT_WRITE_BUF_BYTES {
                            digest.update(&out);
                            shared_file
                                .write_all_at(&out, write_off)
                                .map_err(|_| "registry_native_provider_copy_changed")?;
                            write_off += out.len() as u64;
                            out.clear();
                        }
                    }
                    if !out.is_empty() {
                        digest.update(&out);
                        shared_file
                            .write_all_at(&out, write_off)
                            .map_err(|_| "registry_native_provider_copy_changed")?;
                        write_off += out.len() as u64;
                    }
                    if write_off != start + length {
                        return Err("registry_native_provider_copy_changed");
                    }
                    digest.update(COPY_TRAILER);
                    let hex_str = finalize_digest_hex(digest)?;
                    let byte_count =
                        COPY_HEADER_FULL.len() + (length as usize) + COPY_TRAILER.len();
                    let demux_slot = DemuxSlot {
                        storage: SlotStorage::SharedExtent {
                            file: Arc::clone(&shared_file),
                            start,
                            length,
                            read_pos: 0,
                        },
                        digest: Sha256::new(),
                        row_count: slice.len(),
                        byte_count,
                        max_capture_bytes: self.max_capture_bytes,
                        spool_threshold_bytes: self.spool_threshold_bytes,
                    };
                    Ok(((slice.len(), hex_str), demux_slot))
                })
                .collect();
            let results = per_slot?;
            let mut summaries = Vec::with_capacity(self.slot_count);
            let mut built_slots = Vec::with_capacity(self.slot_count);
            for (summary, slot) in results {
                summaries.push(summary);
                built_slots.push(Some(slot));
            }
            Ok((summaries, built_slots))
        }

        #[cfg(not(unix))]
        {
            let mut summaries = Vec::with_capacity(self.slot_count);
            let mut built_slots = Vec::with_capacity(self.slot_count);
            let mut tuple_buf = Vec::new();
            for slice in slot_slices {
                let mut slot = DemuxSlot::new(self.max_capture_bytes, self.spool_threshold_bytes)?;
                for &val in slice {
                    let ord = (val >> 32) as usize;
                    let npi = val as u32;
                    tuple_buf.clear();
                    encode_two_col_tuple(&mut tuple_buf, &self.ordinals[ord].1, npi);
                    slot.write_packet(&tuple_buf)?;
                    slot.row_count += 1;
                }
                summaries.push(slot.finalize()?);
                built_slots.push(Some(slot));
            }
            Ok((summaries, built_slots))
        }
    }

    fn build_slots_from_spill(
        &self,
        runs: Vec<SpillRun>,
        live_spill_bytes: u64,
        max_spill_bytes: u64,
    ) -> Result<SpillBuiltSlots, &'static str> {
        let merged_runs = compact_runs_to_fanin(runs, live_spill_bytes, max_spill_bytes)?;
        let mut readers: Vec<RunReader<'_>> = merged_runs.iter().map(RunReader::new).collect();
        let mut heap: BinaryHeap<Reverse<(u64, usize)>> = BinaryHeap::with_capacity(readers.len());
        for (idx, reader) in readers.iter_mut().enumerate() {
            if let Some(val) = reader.next_val()? {
                heap.push(Reverse((val, idx)));
            }
        }
        let mut ordered_slots = Vec::with_capacity(self.slot_count);
        for _ in 0..self.slot_count {
            ordered_slots.push(OrderedSlotMeta::new(self.max_capture_bytes)?);
        }
        let out_file = tempfile::tempfile().map_err(|_| "registry_native_provider_copy_changed")?;
        let mut writer = BufWriter::with_capacity(SLOT_WRITE_BUF_BYTES, out_file);
        let mut out_file_len = 0u64;
        let mut last_emitted: Option<u64> = None;
        let mut unique_rows = 0u64;
        let mut tuple_buf = Vec::with_capacity(128);

        while let Some(Reverse((val, idx))) = heap.pop() {
            if let Some(next) = readers[idx].next_val()? {
                heap.push(Reverse((next, idx)));
            }
            if last_emitted == Some(val) {
                continue;
            }
            last_emitted = Some(val);
            unique_rows += 1;
            let ord = (val >> 32) as usize;
            let npi = val as u32;
            let (slot_u32, ref key) = self.ordinals[ord];
            let meta = ordered_slots
                .get_mut(slot_u32 as usize)
                .ok_or("registry_native_provider_copy_changed")?;
            tuple_buf.clear();
            encode_two_col_tuple(&mut tuple_buf, key, npi);
            let next_bytes = meta
                .byte_count
                .checked_add(tuple_buf.len())
                .ok_or("registry_native_provider_copy_bounds")?;
            if next_bytes > self.max_capture_bytes {
                return Err("registry_native_provider_copy_bounds");
            }
            if !meta.started {
                meta.start = out_file_len;
                meta.started = true;
            }
            writer
                .write_all(&tuple_buf)
                .map_err(|_| "registry_native_provider_copy_changed")?;
            out_file_len = out_file_len
                .checked_add(tuple_buf.len() as u64)
                .ok_or("registry_native_provider_copy_bounds")?;
            meta.length = meta
                .length
                .checked_add(tuple_buf.len() as u64)
                .ok_or("registry_native_provider_copy_bounds")?;
            meta.byte_count = next_bytes;
            meta.digest.update(&tuple_buf);
            meta.row_count += 1;
        }
        writer
            .flush()
            .map_err(|_| "registry_native_provider_copy_changed")?;
        let final_file = writer
            .into_inner()
            .map_err(|_| "registry_native_provider_copy_changed")?;
        #[cfg(unix)]
        {
            let shared_file = Arc::new(final_file);
            let mut summaries = Vec::with_capacity(self.slot_count);
            let mut built_slots = Vec::with_capacity(self.slot_count);
            for mut meta in ordered_slots {
                let next_bytes = meta
                    .byte_count
                    .checked_add(COPY_TRAILER.len())
                    .ok_or("registry_native_provider_copy_bounds")?;
                if next_bytes > self.max_capture_bytes {
                    return Err("registry_native_provider_copy_bounds");
                }
                meta.digest.update(COPY_TRAILER);
                let hex_str = finalize_digest_hex(meta.digest)?;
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
            Ok((summaries, built_slots, unique_rows))
        }
        #[cfg(not(unix))]
        {
            let _ = (final_file, ordered_slots, unique_rows);
            Err("registry_native_provider_copy_changed")
        }
    }

    pub fn finish_inner(&mut self) -> Result<FinishResult, &'static str> {
        if self.finished || self.closed {
            return Err("registry_native_provider_copy_changed");
        }
        self.flush_all_shards()?;
        self.finished = true;
        let (mut in_mem, runs, live_spill_bytes, total_input_rows, max_spill_bytes) = {
            let mut store = self
                .store
                .lock()
                .map_err(|_| "registry_native_provider_copy_changed")?;
            if store.closed || store.failed {
                return Err("registry_native_provider_copy_changed");
            }
            if !store.runs.is_empty() && !store.in_mem.is_empty() {
                store.in_mem.par_sort_unstable();
                store.in_mem.dedup();
                if let Err(err) = store.spill_sorted_in_mem() {
                    store.failed = true;
                    return Err(err);
                }
            }
            let in_mem = std::mem::take(&mut store.in_mem);
            let runs = std::mem::take(&mut store.runs);
            let live_spill_bytes = store.live_spill_bytes;
            let total_input_rows = store.total_input_rows;
            let max_spill_bytes = store.max_spill_bytes;
            store.live_spill_bytes = 0;
            (
                in_mem,
                runs,
                live_spill_bytes,
                total_input_rows,
                max_spill_bytes,
            )
        };
        let (summaries, built_slots, unique_rows) = if runs.is_empty() {
            in_mem.par_sort_unstable();
            in_mem.dedup();
            let unique_rows = in_mem.len() as u64;
            let (summaries, built_slots) = self.build_slots_in_memory(&in_mem)?;
            drop(in_mem);
            (summaries, built_slots, unique_rows)
        } else {
            drop(in_mem);
            self.build_slots_from_spill(runs, live_spill_bytes, max_spill_bytes)?
        };
        let summed_rows: u64 = summaries.iter().map(|(cnt, _)| *cnt as u64).sum();
        if summed_rows != unique_rows {
            return Err("registry_native_provider_copy_changed");
        }
        self.slots = built_slots;
        Ok((summaries, total_input_rows, unique_rows))
    }

    pub fn take_slot_reader_inner(
        &mut self,
        slot_index: usize,
    ) -> Result<AcaDemuxSlotReader, &'static str> {
        if !self.finished || self.closed {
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
        self.finished = true;
        self.closed = true;
        if let Ok(mut store) = self.store.lock() {
            store.clear();
        }
        if let Ok(mut shards) = self.shards.lock() {
            shards.clear();
        }
        for slot_opt in &mut self.slots {
            if let Some(slot) = slot_opt.as_mut() {
                slot.close();
            }
            *slot_opt = None;
        }
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl AcaSortedCapture {
    #[new]
    #[pyo3(signature = (slot_source_keys, max_capture_bytes=DEFAULT_MAX_CAPTURE_BYTES, spool_threshold_bytes=DEFAULT_SPOOL_THRESHOLD_BYTES, max_in_mem_rows=DEFAULT_ACA_MAX_IN_MEM_ROWS, max_spill_bytes=DEFAULT_ACA_MAX_SPILL_BYTES))]
    fn py_new(
        slot_source_keys: Vec<Vec<String>>,
        max_capture_bytes: usize,
        spool_threshold_bytes: usize,
        max_in_mem_rows: usize,
        max_spill_bytes: u64,
    ) -> pyo3::PyResult<Self> {
        Self::new_inner(
            slot_source_keys,
            max_capture_bytes,
            spool_threshold_bytes,
            max_in_mem_rows,
            max_spill_bytes,
        )
        .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn open_shard(&self) -> pyo3::PyResult<usize> {
        self.open_shard_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_shard_copy_bytes(
        &self,
        py: pyo3::Python<'_>,
        shard_id: usize,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| {
            self.feed_shard_bytes_inner(shard_id, bytes)
        })
    }

    fn finish_shard(&self, py: pyo3::Python<'_>, shard_id: usize) -> pyo3::PyResult<u64> {
        py.detach(|| self.finish_shard_inner(shard_id))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_copy_bytes(
        &self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_bytes_inner(bytes))
    }

    fn finish(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<FinishResult> {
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
#[path = "aca_sorted_capture_tests.rs"]
mod tests;
