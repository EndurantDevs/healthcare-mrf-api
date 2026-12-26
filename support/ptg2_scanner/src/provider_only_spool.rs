// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Bounded-memory parallel provider-only spool with exact COLLATE "C" ordering and binary COPY drain.

#[cfg(feature = "python")]
use crate::fhir_typed_mapping::feed_py_chunk;
use crate::fhir_typed_mapping::{
    read_be_i16, require_i32_field, require_i64_field, require_non_null_field, write_field,
    write_hex_digest, CopyStreamState, FastHashMap, COPY_SIGNATURE,
};
use crate::npi_identifier::{npi_validity, NpiValidity};
use rayon::prelude::*;
use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::fs::File;
#[cfg(not(unix))]
use std::io::{Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};

use super::fact_mapper::{native_provider_evidence_raw, BoundNativeFactKey, PendingNativeFact};

pub const DEFAULT_SPOOL_IN_MEMORY_ROWS: usize = 2_000_000;
const COMPACT_ROW_BYTES: usize = 40;
const GENERAL_ROW_HEADER_BYTES: usize = 44;
const PARALLEL_HASH_CHUNK_ROWS: usize = 4096;
const PARALLEL_ENCODE_CHUNK_ROWS: usize = 4096;
const RUN_READER_BUFFER_ROWS: usize = 1638;
const GENERAL_READER_BUFFER_BYTES: usize = 65_536;

/// Order-isomorphic 40-byte representation of `(network_id, 'npi', npi_text, evidence_id)`.
///
/// For 10-digit NPIs in `1_000_000_000..=2_999_999_999`, `u32` order equals ASCII `COLLATE "C"`
/// order, and raw 32-byte SHA-256 order equals lowercase 64-char hex `COLLATE "C"` order.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct CompactNpiEvidenceRow {
    pub network_id: i32,
    pub npi_u32: u32,
    pub evidence_raw: [u8; 32],
}

impl Ord for CompactNpiEvidenceRow {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.network_id
            .cmp(&other.network_id)
            .then_with(|| self.npi_u32.cmp(&other.npi_u32))
            .then_with(|| self.evidence_raw.cmp(&other.evidence_raw))
    }
}

impl PartialOrd for CompactNpiEvidenceRow {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl CompactNpiEvidenceRow {
    #[inline]
    fn to_le_bytes(self) -> [u8; COMPACT_ROW_BYTES] {
        let mut out = [0u8; COMPACT_ROW_BYTES];
        out[0..4].copy_from_slice(&self.network_id.to_le_bytes());
        out[4..8].copy_from_slice(&self.npi_u32.to_le_bytes());
        out[8..40].copy_from_slice(&self.evidence_raw);
        out
    }

    #[inline]
    fn from_le_bytes(raw: &[u8; COMPACT_ROW_BYTES]) -> Self {
        let network_id = i32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
        let npi_u32 = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
        let mut evidence_raw = [0u8; 32];
        evidence_raw.copy_from_slice(&raw[8..40]);
        Self {
            network_id,
            npi_u32,
            evidence_raw,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct GeneralEvidenceRow {
    network_id: i32,
    provider_system: Box<[u8]>,
    provider_id: Box<[u8]>,
    evidence_raw: [u8; 32],
}

impl Ord for GeneralEvidenceRow {
    fn cmp(&self, other: &Self) -> Ordering {
        self.network_id
            .cmp(&other.network_id)
            .then_with(|| self.provider_system.cmp(&other.provider_system))
            .then_with(|| self.provider_id.cmp(&other.provider_id))
            .then_with(|| self.evidence_raw.cmp(&other.evidence_raw))
    }
}

impl PartialOrd for GeneralEvidenceRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn cmp_compact_vs_general(
    compact: &CompactNpiEvidenceRow,
    general: &GeneralEvidenceRow,
) -> Ordering {
    compact
        .network_id
        .cmp(&general.network_id)
        .then_with(|| b"npi".as_slice().cmp(general.provider_system.as_ref()))
        .then_with(|| {
            let mut npi_buf = itoa::Buffer::new();
            npi_buf
                .format(compact.npi_u32)
                .as_bytes()
                .cmp(general.provider_id.as_ref())
        })
        .then_with(|| compact.evidence_raw.cmp(&general.evidence_raw))
}

fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

fn decode_hex_32(hex: &[u8]) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (idx, pair) in hex.as_chunks::<2>().0.iter().enumerate() {
        let hi = decode_hex_nibble(pair[0])?;
        let lo = decode_hex_nibble(pair[1])?;
        out[idx] = (hi << 4) | lo;
    }
    Some(out)
}

fn parse_compact_npi(provider_system: &[u8], provider_id: &[u8]) -> Option<u32> {
    if provider_system != b"npi" || provider_id.len() != 10 {
        return None;
    }
    if provider_id[0] != b'1' && provider_id[0] != b'2' {
        return None;
    }
    let mut val = 0u32;
    for &ch in provider_id {
        if !ch.is_ascii_digit() {
            return None;
        }
        val = val * 10 + (ch - b'0') as u32;
    }
    Some(val)
}

#[derive(Default)]
struct NativeBindingTable {
    bindings_by_slot: FastHashMap<i32, FastHashMap<Box<[u8]>, Vec<u32>>>,
    bindings: Vec<BoundNativeFactKey>,
}

impl NativeBindingTable {
    fn register_binding(
        &mut self,
        source_slot: i32,
        source_key: &str,
        network_id: i32,
        generation_id: &str,
    ) -> Result<(), &'static str> {
        if network_id <= 0 {
            return Err("invalid non-positive network_id in ProviderOnlySortedSpool");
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

    fn clear(&mut self) {
        self.bindings_by_slot.clear();
        self.bindings.clear();
    }
}

#[derive(Clone, Copy)]
struct SpoolRun {
    offset: u64,
    row_count: usize,
}

#[cfg(unix)]
fn read_exact_at_file(file: &File, buf: &mut [u8], offset: u64) -> Result<(), &'static str> {
    file.read_exact_at(buf, offset)
        .map_err(|_| "failed to read provider-only spill run")
}

#[cfg(not(unix))]
fn read_exact_at_file(file: &File, buf: &mut [u8], offset: u64) -> Result<(), &'static str> {
    use std::io::Read;
    let mut cloned = file
        .try_clone()
        .map_err(|_| "failed to clone provider-only spill file")?;
    cloned
        .seek(SeekFrom::Start(offset))
        .map_err(|_| "failed to seek provider-only spill run")?;
    cloned
        .read_exact(buf)
        .map_err(|_| "failed to read provider-only spill run")
}

#[cfg(unix)]
fn write_all_at_file(file: &File, buf: &[u8], offset: u64) -> Result<(), &'static str> {
    file.write_all_at(buf, offset)
        .map_err(|_| "failed to write provider-only spill run")
}

#[cfg(not(unix))]
fn write_all_at_file(file: &File, buf: &[u8], offset: u64) -> Result<(), &'static str> {
    let mut cloned = file
        .try_clone()
        .map_err(|_| "failed to clone provider-only spill file")?;
    cloned
        .seek(SeekFrom::Start(offset))
        .map_err(|_| "failed to seek provider-only spill file")?;
    cloned
        .write_all(buf)
        .map_err(|_| "failed to write provider-only spill run")
}

fn read_run_row_at(
    file: &File,
    run: SpoolRun,
    row_idx: usize,
) -> Result<CompactNpiEvidenceRow, &'static str> {
    let mut raw = [0u8; COMPACT_ROW_BYTES];
    let byte_off = run.offset + (row_idx as u64) * (COMPACT_ROW_BYTES as u64);
    read_exact_at_file(file, &mut raw, byte_off)?;
    Ok(CompactNpiEvidenceRow::from_le_bytes(&raw))
}

fn run_lower_bound_network(
    file: &File,
    run: SpoolRun,
    target_network: i32,
) -> Result<usize, &'static str> {
    let mut lo = 0usize;
    let mut hi = run.row_count;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let row = read_run_row_at(file, run, mid)?;
        if row.network_id < target_network {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

struct RunSliceReader {
    file: Arc<File>,
    run: SpoolRun,
    next_row: usize,
    end_row: usize,
    buf: Vec<CompactNpiEvidenceRow>,
    buf_pos: usize,
}

impl RunSliceReader {
    fn new(file: Arc<File>, run: SpoolRun, start_row: usize, end_row: usize) -> Self {
        Self {
            file,
            run,
            next_row: start_row,
            end_row: end_row.min(run.row_count),
            buf: Vec::new(),
            buf_pos: 0,
        }
    }

    fn next_row(&mut self) -> Result<Option<CompactNpiEvidenceRow>, &'static str> {
        if self.buf_pos < self.buf.len() {
            let row = self.buf[self.buf_pos];
            self.buf_pos += 1;
            return Ok(Some(row));
        }
        if self.next_row >= self.end_row {
            return Ok(None);
        }
        let take = (self.end_row - self.next_row).min(RUN_READER_BUFFER_ROWS);
        let mut raw = vec![0u8; take * COMPACT_ROW_BYTES];
        let byte_off = self.run.offset + (self.next_row as u64) * (COMPACT_ROW_BYTES as u64);
        read_exact_at_file(&self.file, &mut raw, byte_off)?;
        self.buf.clear();
        self.buf.reserve(take);
        for chunk in raw.as_chunks::<COMPACT_ROW_BYTES>().0 {
            self.buf.push(CompactNpiEvidenceRow::from_le_bytes(chunk));
        }
        self.next_row += take;
        self.buf_pos = 1;
        Ok(Some(self.buf[0]))
    }
}

enum CompactSource {
    Spill {
        reader: RunSliceReader,
        run_idx: usize,
    },
    InMem {
        cursor: usize,
        end: usize,
    },
}

struct CompactKWayMerger {
    sources: Vec<CompactSource>,
    heap: BinaryHeap<Reverse<(CompactNpiEvidenceRow, usize)>>,
    last_emitted: Option<CompactNpiEvidenceRow>,
}

impl CompactKWayMerger {
    fn new(
        in_mem: &[CompactNpiEvidenceRow],
        in_mem_range: (usize, usize),
        spill_file: Option<&Arc<File>>,
        run_ranges: &[(usize, SpoolRun, usize, usize)],
    ) -> Result<Self, &'static str> {
        let mut sources = Vec::with_capacity(run_ranges.len() + 1);
        let mut heap = BinaryHeap::with_capacity(run_ranges.len() + 1);
        if in_mem_range.0 < in_mem_range.1 {
            let src_idx = sources.len();
            heap.push(Reverse((in_mem[in_mem_range.0], src_idx)));
            sources.push(CompactSource::InMem {
                cursor: in_mem_range.0 + 1,
                end: in_mem_range.1,
            });
        }
        if let Some(file) = spill_file {
            for &(run_idx, run, start_row, end_row) in run_ranges {
                if start_row >= end_row {
                    continue;
                }
                let mut reader = RunSliceReader::new(Arc::clone(file), run, start_row, end_row);
                if let Some(first) = reader.next_row()? {
                    let src_idx = sources.len();
                    heap.push(Reverse((first, src_idx)));
                    sources.push(CompactSource::Spill { reader, run_idx });
                }
            }
        }
        Ok(Self {
            sources,
            heap,
            last_emitted: None,
        })
    }

    fn next_unique(
        &mut self,
        in_mem: &[CompactNpiEvidenceRow],
        excluded_before_run: &FastHashMap<i32, usize>,
    ) -> Result<Option<CompactNpiEvidenceRow>, &'static str> {
        while let Some(Reverse((row, src_idx))) = self.heap.pop() {
            let mut is_excluded = false;
            match &mut self.sources[src_idx] {
                CompactSource::InMem { cursor, end } => {
                    if *cursor < *end {
                        self.heap.push(Reverse((in_mem[*cursor], src_idx)));
                        *cursor += 1;
                    }
                }
                CompactSource::Spill { reader, run_idx } => {
                    if excluded_before_run
                        .get(&row.network_id)
                        .is_some_and(|&cutoff| *run_idx < cutoff)
                    {
                        is_excluded = true;
                    }
                    if let Some(next) = reader.next_row()? {
                        self.heap.push(Reverse((next, src_idx)));
                    }
                }
            }
            if is_excluded {
                continue;
            }
            if self.last_emitted == Some(row) {
                continue;
            }
            self.last_emitted = Some(row);
            return Ok(Some(row));
        }
        Ok(None)
    }
}

struct GeneralSpoolRun {
    offset: u64,
    byte_len: u64,
    network_offsets: Vec<(i32, u64)>,
}

impl GeneralSpoolRun {
    fn byte_range_for_network(&self, network_id: i32) -> Option<(u64, u64)> {
        let idx = self
            .network_offsets
            .partition_point(|&(nid, _)| nid < network_id);
        if idx < self.network_offsets.len() && self.network_offsets[idx].0 == network_id {
            let start = self.network_offsets[idx].1;
            let end = if idx + 1 < self.network_offsets.len() {
                self.network_offsets[idx + 1].1
            } else {
                self.offset + self.byte_len
            };
            if start < end {
                return Some((start, end));
            }
        }
        None
    }
}

struct GeneralRunSliceReader {
    file: Arc<File>,
    next_offset: u64,
    end_offset: u64,
    raw_buf: Vec<u8>,
    raw_pos: usize,
}

impl GeneralRunSliceReader {
    fn new(file: Arc<File>, start_offset: u64, end_offset: u64) -> Self {
        Self {
            file,
            next_offset: start_offset,
            end_offset,
            raw_buf: Vec::new(),
            raw_pos: 0,
        }
    }

    fn ensure_bytes(&mut self, needed: usize) -> Result<(), &'static str> {
        if self.raw_buf.len() - self.raw_pos >= needed {
            return Ok(());
        }
        if self.raw_pos > 0 {
            self.raw_buf.drain(..self.raw_pos);
            self.raw_pos = 0;
        }
        let shortfall = needed - self.raw_buf.len();
        let remaining = (self.end_offset - self.next_offset) as usize;
        if shortfall > remaining {
            return Err("truncated general provider-only spill run");
        }
        let take = remaining.min(shortfall.max(GENERAL_READER_BUFFER_BYTES));
        let prev_len = self.raw_buf.len();
        self.raw_buf.resize(prev_len + take, 0);
        read_exact_at_file(&self.file, &mut self.raw_buf[prev_len..], self.next_offset)?;
        self.next_offset += take as u64;
        Ok(())
    }

    fn next_row(&mut self) -> Result<Option<GeneralEvidenceRow>, &'static str> {
        if self.raw_pos == self.raw_buf.len() && self.next_offset == self.end_offset {
            return Ok(None);
        }
        self.ensure_bytes(GENERAL_ROW_HEADER_BYTES)?;
        let base = self.raw_pos;
        let hdr = &self.raw_buf[base..base + GENERAL_ROW_HEADER_BYTES];
        let network_id = i32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        let sys_len = u32::from_le_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]) as usize;
        let pid_len = u32::from_le_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]) as usize;
        let mut evidence_raw = [0u8; 32];
        evidence_raw.copy_from_slice(&hdr[12..44]);
        let total = GENERAL_ROW_HEADER_BYTES
            .checked_add(sys_len)
            .and_then(|v| v.checked_add(pid_len))
            .ok_or("general provider-only spill row size overflow")?;
        self.ensure_bytes(total)?;
        let base = self.raw_pos;
        let sys_start = base + GENERAL_ROW_HEADER_BYTES;
        let pid_start = sys_start + sys_len;
        let provider_system: Box<[u8]> = self.raw_buf[sys_start..pid_start].into();
        let provider_id: Box<[u8]> = self.raw_buf[pid_start..pid_start + pid_len].into();
        self.raw_pos = base + total;
        Ok(Some(GeneralEvidenceRow {
            network_id,
            provider_system,
            provider_id,
            evidence_raw,
        }))
    }
}

enum GeneralSource {
    Spill {
        reader: GeneralRunSliceReader,
        run_idx: usize,
    },
    InMem {
        cursor: usize,
        end: usize,
    },
}

struct GeneralKWayMerger {
    sources: Vec<GeneralSource>,
    heap: BinaryHeap<Reverse<(GeneralEvidenceRow, usize)>>,
    last_emitted: Option<GeneralEvidenceRow>,
}

impl GeneralKWayMerger {
    fn new(
        in_mem: &[GeneralEvidenceRow],
        in_mem_range: (usize, usize),
        spill_file: Option<&Arc<File>>,
        run_ranges: &[(usize, u64, u64)],
    ) -> Result<Self, &'static str> {
        let mut sources = Vec::with_capacity(run_ranges.len() + 1);
        let mut heap = BinaryHeap::with_capacity(run_ranges.len() + 1);
        if in_mem_range.0 < in_mem_range.1 {
            let src_idx = sources.len();
            heap.push(Reverse((in_mem[in_mem_range.0].clone(), src_idx)));
            sources.push(GeneralSource::InMem {
                cursor: in_mem_range.0 + 1,
                end: in_mem_range.1,
            });
        }
        if let Some(file) = spill_file {
            for &(run_idx, start_off, end_off) in run_ranges {
                if start_off >= end_off {
                    continue;
                }
                let mut reader = GeneralRunSliceReader::new(Arc::clone(file), start_off, end_off);
                if let Some(first) = reader.next_row()? {
                    let src_idx = sources.len();
                    heap.push(Reverse((first, src_idx)));
                    sources.push(GeneralSource::Spill { reader, run_idx });
                }
            }
        }
        Ok(Self {
            sources,
            heap,
            last_emitted: None,
        })
    }

    fn next_unique(
        &mut self,
        in_mem: &[GeneralEvidenceRow],
        excluded_before_run: &FastHashMap<i32, usize>,
    ) -> Result<Option<GeneralEvidenceRow>, &'static str> {
        while let Some(Reverse((row, src_idx))) = self.heap.pop() {
            let mut is_excluded = false;
            match &mut self.sources[src_idx] {
                GeneralSource::InMem { cursor, end } => {
                    if *cursor < *end {
                        self.heap.push(Reverse((in_mem[*cursor].clone(), src_idx)));
                        *cursor += 1;
                    }
                }
                GeneralSource::Spill { reader, run_idx } => {
                    if excluded_before_run
                        .get(&row.network_id)
                        .is_some_and(|&cutoff| *run_idx < cutoff)
                    {
                        is_excluded = true;
                    }
                    if let Some(next) = reader.next_row()? {
                        self.heap.push(Reverse((next, src_idx)));
                    }
                }
            }
            if is_excluded {
                continue;
            }
            if self.last_emitted.as_ref() == Some(&row) {
                continue;
            }
            self.last_emitted = Some(row.clone());
            return Ok(Some(row));
        }
        Ok(None)
    }
}

struct DrainCursor {
    compact: CompactKWayMerger,
    pending_compact: Option<CompactNpiEvidenceRow>,
    general: GeneralKWayMerger,
    pending_general: Option<GeneralEvidenceRow>,
}

struct SpoolInner {
    in_mem: Vec<CompactNpiEvidenceRow>,
    in_mem_sorted: bool,
    general_rows: Vec<GeneralEvidenceRow>,
    general_sorted: bool,
    spill_file: Option<Arc<File>>,
    spill_len: u64,
    runs: Vec<SpoolRun>,
    general_spill_file: Option<Arc<File>>,
    general_spill_len: u64,
    general_runs: Vec<GeneralSpoolRun>,
    coarse_counts: FastHashMap<i32, u64>,
    excluded_before_run: FastHashMap<i32, usize>,
    general_excluded_before_run: FastHashMap<i32, usize>,
    cursor: Option<DrainCursor>,
    closed: bool,
    failed: bool,
}

type NetworkRunRanges = ((usize, usize), Vec<(usize, SpoolRun, usize, usize)>);
type GeneralNetworkRunRanges = ((usize, usize), Vec<(usize, u64, u64)>);

impl SpoolInner {
    fn new() -> Self {
        Self {
            in_mem: Vec::new(),
            in_mem_sorted: true,
            general_rows: Vec::new(),
            general_sorted: true,
            spill_file: None,
            spill_len: 0,
            runs: Vec::new(),
            general_spill_file: None,
            general_spill_len: 0,
            general_runs: Vec::new(),
            coarse_counts: FastHashMap::default(),
            excluded_before_run: FastHashMap::default(),
            general_excluded_before_run: FastHashMap::default(),
            cursor: None,
            closed: false,
            failed: false,
        }
    }

    fn check_ready(&self) -> Result<(), &'static str> {
        if self.closed {
            return Err("provider-only spool is closed");
        }
        if self.failed {
            return Err("provider-only spool failed");
        }
        Ok(())
    }

    fn write_sorted_run(&mut self, rows: &[CompactNpiEvidenceRow]) -> Result<(), &'static str> {
        if rows.is_empty() {
            return Ok(());
        }
        if self.spill_file.is_none() {
            let tmp = tempfile::tempfile()
                .map_err(|_| "failed to create provider-only sorted spill file")?;
            self.spill_file = Some(Arc::new(tmp));
            self.spill_len = 0;
        }
        let file_arc = self.spill_file.as_ref().expect("spill file initialized");
        let offset = self.spill_len;
        let mut write_offset = offset;
        let mut raw_buf = Vec::with_capacity(65_536 * COMPACT_ROW_BYTES);
        for chunk in rows.chunks(65_536) {
            raw_buf.clear();
            for row in chunk {
                raw_buf.extend_from_slice(&row.to_le_bytes());
            }
            write_all_at_file(file_arc, &raw_buf, write_offset)?;
            write_offset += raw_buf.len() as u64;
        }
        let written_bytes = (rows.len() as u64) * (COMPACT_ROW_BYTES as u64);
        self.spill_len += written_bytes;
        self.runs.push(SpoolRun {
            offset,
            row_count: rows.len(),
        });
        Ok(())
    }

    fn write_general_sorted_run(
        &mut self,
        rows: &[GeneralEvidenceRow],
    ) -> Result<(), &'static str> {
        if rows.is_empty() {
            return Ok(());
        }
        if self.general_spill_file.is_none() {
            let tmp = tempfile::tempfile()
                .map_err(|_| "failed to create general provider-only spill file")?;
            self.general_spill_file = Some(Arc::new(tmp));
            self.general_spill_len = 0;
        }
        let file_arc = self
            .general_spill_file
            .as_ref()
            .expect("general spill file initialized");
        let offset = self.general_spill_len;
        let mut write_offset = offset;
        let mut raw_buf = Vec::with_capacity(GENERAL_READER_BUFFER_BYTES * 2);
        let mut network_offsets: Vec<(i32, u64)> = Vec::new();
        let mut last_net: Option<i32> = None;
        for row in rows {
            let sys_len = u32::try_from(row.provider_system.len())
                .map_err(|_| "general provider_system exceeds u32 length")?;
            let pid_len = u32::try_from(row.provider_id.len())
                .map_err(|_| "general provider_id exceeds u32 length")?;
            let row_offset = write_offset + raw_buf.len() as u64;
            if last_net != Some(row.network_id) {
                network_offsets.push((row.network_id, row_offset));
                last_net = Some(row.network_id);
            }
            raw_buf.extend_from_slice(&row.network_id.to_le_bytes());
            raw_buf.extend_from_slice(&sys_len.to_le_bytes());
            raw_buf.extend_from_slice(&pid_len.to_le_bytes());
            raw_buf.extend_from_slice(&row.evidence_raw);
            raw_buf.extend_from_slice(&row.provider_system);
            raw_buf.extend_from_slice(&row.provider_id);
            if raw_buf.len() >= GENERAL_READER_BUFFER_BYTES {
                write_all_at_file(file_arc, &raw_buf, write_offset)?;
                write_offset += raw_buf.len() as u64;
                raw_buf.clear();
            }
        }
        if !raw_buf.is_empty() {
            write_all_at_file(file_arc, &raw_buf, write_offset)?;
            write_offset += raw_buf.len() as u64;
        }
        let byte_len = write_offset - offset;
        self.general_spill_len = write_offset;
        self.general_runs.push(GeneralSpoolRun {
            offset,
            byte_len,
            network_offsets,
        });
        Ok(())
    }

    fn ensure_sorted(&mut self) {
        if !self.in_mem_sorted {
            self.in_mem.par_sort_unstable();
            self.in_mem.dedup();
            self.in_mem_sorted = true;
        }
        if !self.general_sorted {
            self.general_rows.par_sort_unstable();
            self.general_rows.dedup();
            self.general_sorted = true;
        }
    }

    fn start_drain_cursor(&mut self) -> Result<(), &'static str> {
        self.check_ready()?;
        self.ensure_sorted();
        let run_ranges: Vec<(usize, SpoolRun, usize, usize)> = self
            .runs
            .iter()
            .enumerate()
            .map(|(run_idx, &run)| (run_idx, run, 0usize, run.row_count))
            .collect();
        let mut compact = CompactKWayMerger::new(
            &self.in_mem,
            (0, self.in_mem.len()),
            self.spill_file.as_ref(),
            &run_ranges,
        )?;
        let pending_compact = compact.next_unique(&self.in_mem, &self.excluded_before_run)?;
        let gen_run_ranges: Vec<(usize, u64, u64)> = self
            .general_runs
            .iter()
            .enumerate()
            .map(|(run_idx, run)| (run_idx, run.offset, run.offset + run.byte_len))
            .collect();
        let mut general = GeneralKWayMerger::new(
            &self.general_rows,
            (0, self.general_rows.len()),
            self.general_spill_file.as_ref(),
            &gen_run_ranges,
        )?;
        let pending_general =
            general.next_unique(&self.general_rows, &self.general_excluded_before_run)?;
        self.cursor = Some(DrainCursor {
            compact,
            pending_compact,
            general,
            pending_general,
        });
        Ok(())
    }

    fn network_run_ranges(&self, network_id: i32) -> Result<NetworkRunRanges, &'static str> {
        let mem_start = self
            .in_mem
            .partition_point(|row| row.network_id < network_id);
        let mem_end = self
            .in_mem
            .partition_point(|row| row.network_id <= network_id);
        let cutoff = self
            .excluded_before_run
            .get(&network_id)
            .copied()
            .unwrap_or(0);
        let mut run_ranges = Vec::new();
        if let Some(file) = self.spill_file.as_ref() {
            for (run_idx, &run) in self.runs.iter().enumerate() {
                if run_idx < cutoff {
                    continue;
                }
                let start = run_lower_bound_network(file, run, network_id)?;
                if start < run.row_count {
                    let first = read_run_row_at(file, run, start)?;
                    if first.network_id == network_id {
                        let end = if network_id == i32::MAX {
                            run.row_count
                        } else {
                            run_lower_bound_network(file, run, network_id + 1)?
                        };
                        if start < end {
                            run_ranges.push((run_idx, run, start, end));
                        }
                    }
                }
            }
        }
        Ok(((mem_start, mem_end), run_ranges))
    }

    fn general_network_run_ranges(&self, network_id: i32) -> GeneralNetworkRunRanges {
        let mem_start = self
            .general_rows
            .partition_point(|row| row.network_id < network_id);
        let mem_end = self
            .general_rows
            .partition_point(|row| row.network_id <= network_id);
        let cutoff = self
            .general_excluded_before_run
            .get(&network_id)
            .copied()
            .unwrap_or(0);
        let mut run_ranges = Vec::new();
        for (run_idx, run) in self.general_runs.iter().enumerate() {
            if run_idx < cutoff {
                continue;
            }
            if let Some((start, end)) = run.byte_range_for_network(network_id) {
                run_ranges.push((run_idx, start, end));
            }
        }
        ((mem_start, mem_end), run_ranges)
    }
}

struct SpoolShared {
    max_in_memory_rows: usize,
    inner: Mutex<SpoolInner>,
}

impl SpoolShared {
    fn mark_failed(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.failed = true;
            guard.cursor = None;
        }
    }

    fn push_compact_rows(
        &self,
        rows: Vec<CompactNpiEvidenceRow>,
        counts: FastHashMap<i32, u64>,
    ) -> Result<(), &'static str> {
        let (mut compact_to_spill, mut general_to_spill) = {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| "provider-only spool lock poisoned")?;
            guard.check_ready()?;
            for (net_id, count) in counts {
                if count > 0 {
                    *guard.coarse_counts.entry(net_id).or_insert(0) += count;
                }
            }
            if !rows.is_empty() {
                guard.in_mem.extend_from_slice(&rows);
                guard.in_mem_sorted = false;
                guard.cursor = None;
            }
            self.take_rows_for_spill(&mut guard)
        };
        self.write_spilled_batches(&mut compact_to_spill, &mut general_to_spill)
    }

    fn push_general_rows(&self, rows: Vec<GeneralEvidenceRow>) -> Result<(), &'static str> {
        if rows.is_empty() {
            return Ok(());
        }
        let (mut compact_to_spill, mut general_to_spill) = {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| "provider-only spool lock poisoned")?;
            guard.check_ready()?;
            guard.general_rows.extend(rows);
            guard.general_sorted = false;
            guard.cursor = None;
            self.take_rows_for_spill(&mut guard)
        };
        self.write_spilled_batches(&mut compact_to_spill, &mut general_to_spill)
    }

    fn take_rows_for_spill(
        &self,
        guard: &mut SpoolInner,
    ) -> (Vec<CompactNpiEvidenceRow>, Vec<GeneralEvidenceRow>) {
        if guard.in_mem.len() + guard.general_rows.len() < self.max_in_memory_rows {
            return (Vec::new(), Vec::new());
        }
        let compact = if !guard.in_mem.is_empty()
            && (guard.in_mem.len() >= guard.general_rows.len()
                || guard.in_mem.len() >= self.max_in_memory_rows)
        {
            guard.in_mem_sorted = true;
            std::mem::take(&mut guard.in_mem)
        } else {
            Vec::new()
        };
        let general = if !guard.general_rows.is_empty()
            && (guard.in_mem.len() + guard.general_rows.len() >= self.max_in_memory_rows)
        {
            guard.general_sorted = true;
            std::mem::take(&mut guard.general_rows)
        } else {
            Vec::new()
        };
        (compact, general)
    }

    fn write_spilled_batches(
        &self,
        compact_to_spill: &mut Vec<CompactNpiEvidenceRow>,
        general_to_spill: &mut Vec<GeneralEvidenceRow>,
    ) -> Result<(), &'static str> {
        if !compact_to_spill.is_empty() {
            compact_to_spill.par_sort_unstable();
            compact_to_spill.dedup();
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| "provider-only spool lock poisoned")?;
            guard.check_ready()?;
            if let Err(err) = guard.write_sorted_run(compact_to_spill) {
                guard.failed = true;
                guard.cursor = None;
                return Err(err);
            }
        }
        if !general_to_spill.is_empty() {
            general_to_spill.par_sort_unstable();
            general_to_spill.dedup();
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| "provider-only spool lock poisoned")?;
            guard.check_ready()?;
            if let Err(err) = guard.write_general_sorted_run(general_to_spill) {
                guard.failed = true;
                guard.cursor = None;
                return Err(err);
            }
        }
        Ok(())
    }
}

enum DrainItem {
    Compact(CompactNpiEvidenceRow),
    General(GeneralEvidenceRow),
}

fn encode_drain_items(items: &[DrainItem]) -> Vec<u8> {
    if items.is_empty() {
        return Vec::new();
    }
    let encoded_chunks: Vec<Vec<u8>> = items
        .par_chunks(PARALLEL_ENCODE_CHUNK_ROWS)
        .map(|slice| {
            let mut out = Vec::with_capacity(slice.len() * 104);
            let mut npi_buf = itoa::Buffer::new();
            let mut hex_buf = [0u8; 64];
            for item in slice {
                out.extend_from_slice(&4i16.to_be_bytes());
                match item {
                    DrainItem::Compact(row) => {
                        let npi_str = npi_buf.format(row.npi_u32);
                        write_hex_digest(&mut hex_buf, &row.evidence_raw);
                        write_field(&mut out, &row.network_id.to_be_bytes());
                        write_field(&mut out, b"npi");
                        write_field(&mut out, npi_str.as_bytes());
                        write_field(&mut out, &hex_buf);
                    }
                    DrainItem::General(row) => {
                        write_hex_digest(&mut hex_buf, &row.evidence_raw);
                        write_field(&mut out, &row.network_id.to_be_bytes());
                        write_field(&mut out, &row.provider_system);
                        write_field(&mut out, &row.provider_id);
                        write_field(&mut out, &hex_buf);
                    }
                }
            }
            out
        })
        .collect();
    let total_bytes: usize = encoded_chunks.iter().map(Vec::len).sum();
    let mut copy_bytes = Vec::with_capacity(19 + total_bytes + 2);
    copy_bytes.extend_from_slice(COPY_SIGNATURE);
    copy_bytes.extend_from_slice(&0u32.to_be_bytes());
    copy_bytes.extend_from_slice(&0u32.to_be_bytes());
    for chunk in encoded_chunks {
        copy_bytes.extend_from_slice(&chunk);
    }
    copy_bytes.extend_from_slice(&(-1i16).to_be_bytes());
    copy_bytes
}

#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct NativeFactWorkerMapper {
    bindings: Arc<NativeBindingTable>,
    spool: Arc<SpoolShared>,
    stream: CopyStreamState,
    stream_open: bool,
    failed: bool,
    pending: Vec<PendingNativeFact>,
}

impl NativeFactWorkerMapper {
    pub fn begin_stream_inner(&mut self) -> Result<(), &'static str> {
        if self.failed {
            return Err("native fact worker mapper failed");
        }
        if self.stream_open {
            return Err("finish active native COPY stream before starting a new stream");
        }
        if !self.pending.is_empty() {
            return Err("flush pending native facts before starting a new stream");
        }
        self.stream.reset();
        self.stream_open = true;
        Ok(())
    }

    pub fn pending_len_inner(&self) -> usize {
        self.pending.len()
    }

    pub fn feed_bytes_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.failed {
            return Err("native fact worker mapper failed");
        }
        if !self.stream_open {
            return Err("native COPY stream is not open");
        }
        let bindings_by_slot = &self.bindings.bindings_by_slot;
        let pending = &mut self.pending;
        let res = self.stream.feed(chunk, |buf, pos, eof| {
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
                        pending.push(PendingNativeFact { binding_idx, npi });
                    }
                }
            }
            Ok(())
        });
        if let Err(err) = res {
            self.failed = true;
            self.spool.mark_failed();
            return Err(err);
        }
        Ok(())
    }

    pub fn flush_into_spool_inner(&mut self, finalize_stream: bool) -> Result<usize, &'static str> {
        if self.failed {
            return Err("native fact worker mapper failed");
        }
        if finalize_stream {
            if !self.stream_open {
                return Err("native COPY stream is not open");
            }
            if !self.stream.is_started() {
                self.failed = true;
                self.spool.mark_failed();
                return Err("empty or unstarted native provider_fact COPY stream");
            }
            if let Err(err) = self.stream.require_complete() {
                self.failed = true;
                self.spool.mark_failed();
                return Err(err);
            }
            self.stream.reset();
            self.stream_open = false;
        }
        if self.pending.is_empty() {
            return Ok(0);
        }
        let facts = std::mem::take(&mut self.pending);
        let bindings = &self.bindings.bindings;
        let mut mapped_chunks: Vec<Vec<CompactNpiEvidenceRow>> = facts
            .par_chunks(PARALLEL_HASH_CHUNK_ROWS)
            .map(|slice| {
                let mut rows = Vec::with_capacity(slice.len());
                let mut scratch = Vec::with_capacity(192);
                let mut npi_buf = itoa::Buffer::new();
                for fact in slice {
                    let npi_str = npi_buf.format(fact.npi);
                    if npi_validity(npi_str) != NpiValidity::Valid {
                        continue;
                    }
                    let binding = &bindings[fact.binding_idx as usize];
                    let evidence_raw = native_provider_evidence_raw(
                        &binding.generation_id,
                        &binding.source_key,
                        npi_str.as_bytes(),
                        binding.network_id,
                        &mut scratch,
                    );
                    rows.push(CompactNpiEvidenceRow {
                        network_id: binding.network_id,
                        npi_u32: fact.npi as u32,
                        evidence_raw,
                    });
                }
                rows
            })
            .collect();
        let total_rows: usize = mapped_chunks.iter().map(Vec::len).sum();
        if total_rows == 0 {
            return Ok(0);
        }
        let mut combined = Vec::with_capacity(total_rows);
        for chunk in &mut mapped_chunks {
            combined.append(chunk);
        }
        combined.par_sort_unstable();
        combined.dedup();
        let emitted = combined.len();
        let mut local_counts = FastHashMap::default();
        let mut idx = 0usize;
        while idx < combined.len() {
            let net_id = combined[idx].network_id;
            let start = idx;
            while idx < combined.len() && combined[idx].network_id == net_id {
                idx += 1;
            }
            *local_counts.entry(net_id).or_insert(0) += (idx - start) as u64;
        }
        if let Err(err) = self.spool.push_compact_rows(combined, local_counts) {
            self.failed = true;
            return Err(err);
        }
        Ok(emitted)
    }
}

#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct ProviderOnlySortedSpool {
    bindings: Arc<NativeBindingTable>,
    shared: Arc<SpoolShared>,
    po_stream: CopyStreamState,
    po_stream_open: bool,
    po_stream_failed: bool,
    po_pending_compact: Vec<CompactNpiEvidenceRow>,
    po_pending_general: Vec<GeneralEvidenceRow>,
    po_pending_counts: FastHashMap<i32, u64>,
}

impl ProviderOnlySortedSpool {
    pub fn new_inner(max_in_memory_rows: usize) -> Self {
        Self {
            bindings: Arc::new(NativeBindingTable::default()),
            shared: Arc::new(SpoolShared {
                max_in_memory_rows: max_in_memory_rows.max(1),
                inner: Mutex::new(SpoolInner::new()),
            }),
            po_stream: CopyStreamState::default(),
            po_stream_open: false,
            po_stream_failed: false,
            po_pending_compact: Vec::new(),
            po_pending_general: Vec::new(),
            po_pending_counts: FastHashMap::default(),
        }
    }

    fn check_po_stream_idle(&self) -> Result<(), &'static str> {
        if self.po_stream_failed {
            return Err("provider-only COPY stream failed");
        }
        if self.po_stream_open
            || !self.po_pending_compact.is_empty()
            || !self.po_pending_general.is_empty()
        {
            return Err("provider-only COPY stream is active or has unflushed rows");
        }
        Ok(())
    }

    pub fn register_binding_inner(
        &mut self,
        source_slot: i32,
        source_key: &str,
        network_id: i32,
        generation_id: &str,
    ) -> Result<(), &'static str> {
        self.check_po_stream_idle()?;
        {
            let guard = self
                .shared
                .inner
                .lock()
                .map_err(|_| "provider-only spool lock poisoned")?;
            guard.check_ready()?;
        }
        let table = Arc::get_mut(&mut self.bindings)
            .ok_or("cannot register binding while worker mappers are active")?;
        table.register_binding(source_slot, source_key, network_id, generation_id)
    }

    pub fn clear_bindings_inner(&mut self) -> Result<(), &'static str> {
        self.check_po_stream_idle()?;
        {
            let guard = self
                .shared
                .inner
                .lock()
                .map_err(|_| "provider-only spool lock poisoned")?;
            guard.check_ready()?;
        }
        let table = Arc::get_mut(&mut self.bindings)
            .ok_or("cannot clear bindings while worker mappers are active")?;
        table.clear();
        Ok(())
    }

    pub fn new_worker_mapper_inner(&self) -> NativeFactWorkerMapper {
        NativeFactWorkerMapper {
            bindings: Arc::clone(&self.bindings),
            spool: Arc::clone(&self.shared),
            stream: CopyStreamState::default(),
            stream_open: false,
            failed: false,
            pending: Vec::new(),
        }
    }

    pub fn begin_po_4col_stream_inner(&mut self) -> Result<(), &'static str> {
        self.check_po_stream_idle()?;
        {
            let guard = self
                .shared
                .inner
                .lock()
                .map_err(|_| "provider-only spool lock poisoned")?;
            guard.check_ready()?;
        }
        self.po_stream.reset();
        self.po_stream_open = true;
        Ok(())
    }

    pub fn feed_po_4col_bytes_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.po_stream_failed {
            return Err("provider-only COPY stream failed");
        }
        if !self.po_stream_open {
            return Err("provider-only COPY stream is not open");
        }
        let pending_compact = &mut self.po_pending_compact;
        let pending_general = &mut self.po_pending_general;
        let pending_counts = &mut self.po_pending_counts;
        let res = self.po_stream.feed(chunk, |buf, pos, eof| {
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
                if field_count != 4 {
                    return Err("expected 4 columns in provider-only COPY stream");
                }
                *pos += 2;
                let Some(network_id) = require_i32_field(buf, pos)? else {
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
                let Some(evidence_id) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                if network_id <= 0 {
                    return Err("invalid non-positive network_id in provider-only COPY stream");
                }
                let evidence_raw = decode_hex_32(evidence_id)
                    .ok_or("invalid hex evidence_id in provider-only COPY stream")?;
                if let Some(npi_u32) = parse_compact_npi(provider_system, provider_id) {
                    *pending_counts.entry(network_id).or_insert(0) += 1;
                    pending_compact.push(CompactNpiEvidenceRow {
                        network_id,
                        npi_u32,
                        evidence_raw,
                    });
                } else {
                    std::str::from_utf8(provider_system).map_err(|_| {
                        "invalid utf-8 provider_system in provider-only COPY stream"
                    })?;
                    std::str::from_utf8(provider_id)
                        .map_err(|_| "invalid utf-8 provider_id in provider-only COPY stream")?;
                    *pending_counts.entry(network_id).or_insert(0) += 1;
                    pending_general.push(GeneralEvidenceRow {
                        network_id,
                        provider_system: provider_system.into(),
                        provider_id: provider_id.into(),
                        evidence_raw,
                    });
                }
            }
            Ok(())
        });
        if let Err(err) = res {
            self.po_stream_failed = true;
            self.shared.mark_failed();
            return Err(err);
        }
        if self.po_pending_compact.len() + self.po_pending_general.len()
            > self.shared.max_in_memory_rows / 4
            && let Err(err) = self.flush_po_4col_pending()
        {
            self.po_stream_failed = true;
            self.shared.mark_failed();
            return Err(err);
        }
        Ok(())
    }

    fn flush_po_4col_pending(&mut self) -> Result<(), &'static str> {
        let compact = std::mem::take(&mut self.po_pending_compact);
        let general = std::mem::take(&mut self.po_pending_general);
        let counts = std::mem::take(&mut self.po_pending_counts);
        if !compact.is_empty() || !counts.is_empty() {
            self.shared.push_compact_rows(compact, counts)?;
        }
        if !general.is_empty() {
            self.shared.push_general_rows(general)?;
        }
        Ok(())
    }

    pub fn finish_po_4col_stream_inner(&mut self) -> Result<(), &'static str> {
        if self.po_stream_failed {
            return Err("provider-only COPY stream failed");
        }
        if !self.po_stream_open {
            return Err("provider-only COPY stream is not open");
        }
        if !self.po_stream.is_started() {
            self.po_stream_failed = true;
            self.shared.mark_failed();
            return Err("empty or unstarted provider-only COPY stream");
        }
        if let Err(err) = self.po_stream.require_complete() {
            self.po_stream_failed = true;
            self.shared.mark_failed();
            return Err(err);
        }
        self.po_stream.reset();
        self.po_stream_open = false;
        if let Err(err) = self.flush_po_4col_pending() {
            self.po_stream_failed = true;
            self.shared.mark_failed();
            return Err(err);
        }
        Ok(())
    }

    pub fn coarse_counts_by_network_inner(&self) -> Result<HashMap<i32, u64>, &'static str> {
        self.check_po_stream_idle()?;
        let guard = self
            .shared
            .inner
            .lock()
            .map_err(|_| "provider-only spool lock poisoned")?;
        guard.check_ready()?;
        let mut out = HashMap::with_capacity(guard.coarse_counts.len());
        for (&net_id, &count) in &guard.coarse_counts {
            if count > 0 {
                out.insert(net_id, count);
            }
        }
        Ok(out)
    }

    pub fn distinct_providers_for_networks_inner(
        &self,
        network_ids: &[i32],
    ) -> Result<Vec<(i32, String, String)>, &'static str> {
        self.check_po_stream_idle()?;
        let mut guard = self
            .shared
            .inner
            .lock()
            .map_err(|_| "provider-only spool lock poisoned")?;
        guard.check_ready()?;
        guard.ensure_sorted();
        let mut wanted: Vec<i32> = network_ids.to_vec();
        wanted.sort_unstable();
        wanted.dedup();
        let empty_excl = FastHashMap::default();
        let mut results: Vec<(i32, String, String)> = Vec::new();
        for net_id in wanted {
            let (mem_range, run_ranges) = guard.network_run_ranges(net_id)?;
            let mut merger = CompactKWayMerger::new(
                &guard.in_mem,
                mem_range,
                guard.spill_file.as_ref(),
                &run_ranges,
            )?;
            let mut last_npi: Option<u32> = None;
            while let Some(row) = merger.next_unique(&guard.in_mem, &empty_excl)? {
                if last_npi != Some(row.npi_u32) {
                    last_npi = Some(row.npi_u32);
                    results.push((net_id, "npi".to_string(), row.npi_u32.to_string()));
                }
            }
            let (gen_mem_range, gen_run_ranges) = guard.general_network_run_ranges(net_id);
            let mut gen_merger = GeneralKWayMerger::new(
                &guard.general_rows,
                gen_mem_range,
                guard.general_spill_file.as_ref(),
                &gen_run_ranges,
            )?;
            let mut last_gen: Option<(String, String)> = None;
            while let Some(row) = gen_merger.next_unique(&guard.general_rows, &empty_excl)? {
                let sys = std::str::from_utf8(row.provider_system.as_ref())
                    .map_err(|_| "invalid utf-8 provider_system in provider-only spool")?;
                let pid = std::str::from_utf8(row.provider_id.as_ref())
                    .map_err(|_| "invalid utf-8 provider_id in provider-only spool")?;
                let is_same = last_gen
                    .as_ref()
                    .is_some_and(|(prev_sys, prev_pid)| prev_sys == sys && prev_pid == pid);
                if !is_same {
                    let sys_owned = sys.to_owned();
                    let pid_owned = pid.to_owned();
                    results.push((net_id, sys_owned.clone(), pid_owned.clone()));
                    last_gen = Some((sys_owned, pid_owned));
                }
            }
        }
        Ok(results)
    }

    pub fn exclude_networks_inner(&self, broken_ids: &[i32]) -> Result<usize, &'static str> {
        self.check_po_stream_idle()?;
        let mut guard = self
            .shared
            .inner
            .lock()
            .map_err(|_| "provider-only spool lock poisoned")?;
        guard.check_ready()?;
        guard.ensure_sorted();
        let mut drop_ids: Vec<i32> = broken_ids.to_vec();
        drop_ids.sort_unstable();
        drop_ids.dedup();
        if drop_ids.is_empty() {
            return Ok(0);
        }
        let empty_excl = FastHashMap::default();
        let mut removed = 0usize;
        for &net_id in &drop_ids {
            let (mem_range, run_ranges) = guard.network_run_ranges(net_id)?;
            let mut merger = CompactKWayMerger::new(
                &guard.in_mem,
                mem_range,
                guard.spill_file.as_ref(),
                &run_ranges,
            )?;
            while merger.next_unique(&guard.in_mem, &empty_excl)?.is_some() {
                removed += 1;
            }
            let (gen_mem_range, gen_run_ranges) = guard.general_network_run_ranges(net_id);
            let mut gen_merger = GeneralKWayMerger::new(
                &guard.general_rows,
                gen_mem_range,
                guard.general_spill_file.as_ref(),
                &gen_run_ranges,
            )?;
            while gen_merger
                .next_unique(&guard.general_rows, &empty_excl)?
                .is_some()
            {
                removed += 1;
            }
        }
        let drop_set: HashSet<i32> = drop_ids.iter().copied().collect();
        guard
            .in_mem
            .retain(|row| !drop_set.contains(&row.network_id));
        guard
            .general_rows
            .retain(|row| !drop_set.contains(&row.network_id));
        let runs_len = guard.runs.len();
        let gen_runs_len = guard.general_runs.len();
        for net_id in drop_ids {
            guard.coarse_counts.remove(&net_id);
            guard.excluded_before_run.insert(net_id, runs_len);
            guard
                .general_excluded_before_run
                .insert(net_id, gen_runs_len);
        }
        guard.cursor = None;
        Ok(removed)
    }

    pub fn begin_drain_inner(&self) -> Result<(), &'static str> {
        self.check_po_stream_idle()?;
        let mut guard = self
            .shared
            .inner
            .lock()
            .map_err(|_| "provider-only spool lock poisoned")?;
        guard.start_drain_cursor()
    }

    pub fn drain_sorted_copy_batch_inner(
        &self,
        max_rows: usize,
    ) -> Result<(Vec<u8>, usize), &'static str> {
        if max_rows == 0 {
            return Err("max_rows must be positive");
        }
        self.check_po_stream_idle()?;
        let mut guard = self
            .shared
            .inner
            .lock()
            .map_err(|_| "provider-only spool lock poisoned")?;
        guard.check_ready()?;
        if guard.cursor.is_none() {
            guard.start_drain_cursor()?;
        }
        let inner = &mut *guard;
        let cursor = inner.cursor.as_mut().expect("drain cursor initialized");
        let mut items = Vec::with_capacity(max_rows.min(250_000));
        while items.len() < max_rows {
            match (cursor.pending_compact, cursor.pending_general.as_ref()) {
                (None, None) => break,
                (Some(compact_row), None) => {
                    items.push(DrainItem::Compact(compact_row));
                    cursor.pending_compact = cursor
                        .compact
                        .next_unique(&inner.in_mem, &inner.excluded_before_run)?;
                }
                (None, Some(_)) => {
                    let general_row = cursor.pending_general.take().expect("pending general row");
                    items.push(DrainItem::General(general_row));
                    cursor.pending_general = cursor
                        .general
                        .next_unique(&inner.general_rows, &inner.general_excluded_before_run)?;
                }
                (Some(compact_row), Some(general_row)) => {
                    match cmp_compact_vs_general(&compact_row, general_row) {
                        Ordering::Less => {
                            items.push(DrainItem::Compact(compact_row));
                            cursor.pending_compact = cursor
                                .compact
                                .next_unique(&inner.in_mem, &inner.excluded_before_run)?;
                        }
                        Ordering::Greater => {
                            let general_row =
                                cursor.pending_general.take().expect("pending general row");
                            items.push(DrainItem::General(general_row));
                            cursor.pending_general = cursor.general.next_unique(
                                &inner.general_rows,
                                &inner.general_excluded_before_run,
                            )?;
                        }
                        Ordering::Equal => {
                            items.push(DrainItem::Compact(compact_row));
                            cursor.pending_compact = cursor
                                .compact
                                .next_unique(&inner.in_mem, &inner.excluded_before_run)?;
                            cursor.pending_general = cursor.general.next_unique(
                                &inner.general_rows,
                                &inner.general_excluded_before_run,
                            )?;
                        }
                    }
                }
            }
        }
        if items.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let count = items.len();
        let bytes = encode_drain_items(&items);
        Ok((bytes, count))
    }

    pub fn is_empty_inner(&self) -> Result<bool, &'static str> {
        self.check_po_stream_idle()?;
        let guard = self
            .shared
            .inner
            .lock()
            .map_err(|_| "provider-only spool lock poisoned")?;
        guard.check_ready()?;
        Ok(guard.coarse_counts.values().all(|&count| count == 0))
    }

    pub fn close_inner(&mut self) {
        self.po_stream.reset();
        self.po_stream_open = false;
        self.po_stream_failed = false;
        self.po_pending_compact.clear();
        self.po_pending_general.clear();
        self.po_pending_counts.clear();
        if let Ok(mut guard) = self.shared.inner.lock() {
            guard.closed = true;
            guard.in_mem.clear();
            guard.in_mem.shrink_to_fit();
            guard.general_rows.clear();
            guard.general_rows.shrink_to_fit();
            guard.runs.clear();
            guard.spill_file = None;
            guard.spill_len = 0;
            guard.general_runs.clear();
            guard.general_spill_file = None;
            guard.general_spill_len = 0;
            guard.coarse_counts.clear();
            guard.excluded_before_run.clear();
            guard.general_excluded_before_run.clear();
            guard.cursor = None;
        }
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl NativeFactWorkerMapper {
    fn begin_stream(&mut self) -> pyo3::PyResult<()> {
        self.begin_stream_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn pending_len(&self) -> usize {
        self.pending_len_inner()
    }

    fn feed_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_bytes_inner(bytes))
    }

    #[pyo3(signature = (finalize_stream=false))]
    fn flush_into_spool(
        &mut self,
        py: pyo3::Python<'_>,
        finalize_stream: bool,
    ) -> pyo3::PyResult<usize> {
        py.detach(|| self.flush_into_spool_inner(finalize_stream))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl ProviderOnlySortedSpool {
    #[new]
    #[pyo3(signature = (max_in_memory_rows=None))]
    fn py_new(max_in_memory_rows: Option<usize>) -> Self {
        Self::new_inner(max_in_memory_rows.unwrap_or(DEFAULT_SPOOL_IN_MEMORY_ROWS))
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

    fn clear_bindings(&mut self) -> pyo3::PyResult<()> {
        self.clear_bindings_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn new_worker_mapper(&self) -> NativeFactWorkerMapper {
        self.new_worker_mapper_inner()
    }

    fn begin_po_4col_stream(&mut self) -> pyo3::PyResult<()> {
        self.begin_po_4col_stream_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_po_4col_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_po_4col_bytes_inner(bytes))
    }

    fn finish_po_4col_stream(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
        py.detach(|| self.finish_po_4col_stream_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn coarse_counts_by_network(&self) -> pyo3::PyResult<HashMap<i32, u64>> {
        self.coarse_counts_by_network_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn distinct_providers_for_networks(
        &self,
        py: pyo3::Python<'_>,
        network_ids: Vec<i32>,
    ) -> pyo3::PyResult<Vec<(i32, String, String)>> {
        py.detach(|| self.distinct_providers_for_networks_inner(&network_ids))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn exclude_networks(
        &self,
        py: pyo3::Python<'_>,
        broken_ids: Vec<i32>,
    ) -> pyo3::PyResult<usize> {
        py.detach(|| self.exclude_networks_inner(&broken_ids))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn begin_drain(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
        py.detach(|| self.begin_drain_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn drain_sorted_copy_batch(
        &self,
        py: pyo3::Python<'_>,
        max_rows: usize,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize)> {
        let (bytes, row_count) = py
            .detach(|| self.drain_sorted_copy_batch_inner(max_rows))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes).unbind(), row_count))
    }

    fn is_empty(&self) -> pyo3::PyResult<bool> {
        self.is_empty_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn close(&mut self) {
        self.close_inner();
    }
}
