//! Streaming PostgreSQL binary COPY slice-ref digest compiler for network candidates.

use rayon::prelude::*;
use sha2::{Digest, Sha256};
use xxhash_rust::xxh3::xxh3_64;

const COPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\x00";
pub(crate) const BUCKET_COUNT: usize = 64;
pub(crate) const MAX_KEY_BYTES: usize = 1024;
const EMPTY_SLOT: u32 = u32::MAX;
pub(crate) const PG_INT4_OID: i32 = 23;
const SLICE_ID_V2_DOMAIN: &[u8] = b"network-slice-id-v2\0";

pub type SliceRefRow = (i32, i32, i64, String);

struct SliceRefV2Row {
    network_id: i32,
    office_bucket: i32,
    slice_id: [u8; 16],
    row_count: i64,
    content_sha256: String,
    office_ids: Vec<i32>,
}

pub(crate) fn deterministic_slice_uuid_v2(
    artifact_uuid: &[u8; 16],
    network_id: i32,
    office_bucket: i32,
    content_digest: &[u8],
) -> [u8; 16] {
    let mut hasher = Sha256::new();
    hasher.update(SLICE_ID_V2_DOMAIN);
    hasher.update(artifact_uuid);
    hasher.update(network_id.to_be_bytes());
    hasher.update(office_bucket.to_be_bytes());
    hasher.update(content_digest);
    let digest = hasher.finalize();
    let mut uuid = [0u8; 16];
    uuid.copy_from_slice(&digest[..16]);
    uuid[6] = (uuid[6] & 0x0f) | 0x40;
    uuid[8] = (uuid[8] & 0x3f) | 0x80;
    uuid
}

pub(crate) fn push_copy_header(out: &mut Vec<u8>) {
    out.extend_from_slice(COPY_SIGNATURE);
    out.extend_from_slice(&0u32.to_be_bytes());
    out.extend_from_slice(&0u32.to_be_bytes());
}

pub(crate) fn push_copy_trailer(out: &mut Vec<u8>) {
    out.extend_from_slice(&(-1i16).to_be_bytes());
}

#[derive(Default)]
pub(crate) struct KeyInterner {
    pub(crate) arena: Vec<u8>,
    pub(crate) offsets: Vec<usize>,
    hash_heads: Vec<u32>,
    next_in_chain: Vec<u32>,
}

impl KeyInterner {
    pub(crate) fn new() -> Self {
        Self {
            arena: Vec::new(),
            offsets: vec![0],
            hash_heads: vec![EMPTY_SLOT; 1024],
            next_in_chain: Vec::new(),
        }
    }

    pub(crate) fn key_count(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    pub(crate) fn key_slice(&self, id: usize) -> &[u8] {
        &self.arena[self.offsets[id]..self.offsets[id + 1]]
    }

    fn rehash(&mut self) {
        let new_cap = (self.hash_heads.len() * 2).max(1024);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_SLOT; new_cap];
        for id in 0..self.key_count() {
            let bucket = (xxh3_64(self.key_slice(id)) as usize) & mask;
            self.next_in_chain[id] = heads[bucket];
            heads[bucket] = id as u32;
        }
        self.hash_heads = heads;
    }

    pub(crate) fn intern(&mut self, key: &[u8]) -> Result<u32, &'static str> {
        let hash = xxh3_64(key);
        let mask = self.hash_heads.len() - 1;
        let mut cursor = self.hash_heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            if self.key_slice(idx) == key {
                return Ok(cursor);
            }
            cursor = self.next_in_chain[idx];
        }
        let next_id = self.key_count();
        if next_id >= EMPTY_SLOT as usize {
            return Err("slice location key capacity exceeded");
        }
        if (next_id + 1) * 10 > self.hash_heads.len() * 7 {
            self.rehash();
        }
        let mask = self.hash_heads.len() - 1;
        let bucket = (hash as usize) & mask;
        self.arena.extend_from_slice(key);
        self.offsets.push(self.arena.len());
        self.next_in_chain.push(self.hash_heads[bucket]);
        let id = next_id as u32;
        self.hash_heads[bucket] = id;
        Ok(id)
    }

    pub(crate) fn drop_index(&mut self) {
        self.hash_heads = Vec::new();
        self.next_in_chain = Vec::new();
    }
}

fn read_be_i16(bytes: &[u8], offset: usize) -> i16 {
    i16::from_be_bytes([bytes[offset], bytes[offset + 1]])
}

fn read_be_i32(bytes: &[u8], offset: usize) -> i32 {
    i32::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ])
}

fn read_be_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ])
}

pub(crate) fn hex_digest(digest: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(digest.len() * 2);
    for &byte in digest {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct NetworkSliceRefHasher {
    header_parsed: bool,
    eof: bool,
    pub(crate) finished: bool,
    pending: Vec<u8>,
    pub(crate) interner: KeyInterner,
    buckets: Vec<Vec<u64>>,
    v2_artifact_uuid: [u8; 16],
    pub(crate) v2_sorted_ids: Vec<u32>,
    v2_office_networks: Vec<Vec<i32>>,
    v2_dict_cursor: usize,
    v2_slices: Vec<SliceRefV2Row>,
    v2_slice_cursor: usize,
    pub(crate) factored: crate::network_slice_hasher_factored::FactoredSliceState,
}

impl Default for NetworkSliceRefHasher {
    fn default() -> Self {
        Self::new_inner()
    }
}

impl NetworkSliceRefHasher {
    pub fn new_inner() -> Self {
        Self {
            header_parsed: false,
            eof: false,
            finished: false,
            pending: Vec::new(),
            interner: KeyInterner::new(),
            buckets: (0..BUCKET_COUNT).map(|_| Vec::new()).collect(),
            v2_artifact_uuid: [0u8; 16],
            v2_sorted_ids: Vec::new(),
            v2_office_networks: Vec::new(),
            v2_dict_cursor: 0,
            v2_slices: Vec::new(),
            v2_slice_cursor: 0,
            factored: crate::network_slice_hasher_factored::FactoredSliceState::new(),
        }
    }

    fn consume_header(buf: &[u8]) -> Result<Option<usize>, &'static str> {
        if buf.len() < 19 {
            return Ok(None);
        }
        if &buf[..11] != COPY_SIGNATURE {
            return Err("invalid PostgreSQL binary COPY header");
        }
        let flags = read_be_u32(buf, 11);
        if (flags & 0xFFFF_0000) != 0 {
            return Err("unsupported critical PostgreSQL binary COPY flags");
        }
        let ext_len = read_be_u32(buf, 15) as usize;
        let header_end = 19usize
            .checked_add(ext_len)
            .ok_or("PostgreSQL binary COPY header overflow")?;
        if buf.len() < header_end {
            return Ok(None);
        }
        Ok(Some(header_end))
    }

    fn parse_slice(&mut self, buf: &[u8]) -> Result<usize, &'static str> {
        let mut pos = 0usize;
        if !self.header_parsed {
            let Some(end) = Self::consume_header(buf)? else {
                return Ok(0);
            };
            self.header_parsed = true;
            pos = end;
        }
        while !self.eof {
            if buf.len() - pos < 2 {
                break;
            }
            let field_count = read_be_i16(buf, pos);
            if field_count == -1 {
                pos += 2;
                self.eof = true;
                break;
            }
            if field_count != 3 {
                return Err("expected 3 columns in slice COPY stream");
            }
            if buf.len() - pos < 22 {
                break;
            }
            let net_len = read_be_i32(buf, pos + 2);
            let bucket_len = read_be_i32(buf, pos + 10);
            let key_len_i32 = read_be_i32(buf, pos + 18);
            if net_len != 4 || bucket_len != 4 || !(1..=MAX_KEY_BYTES as i32).contains(&key_len_i32)
            {
                return Err("invalid column length in slice COPY stream");
            }
            let key_len = key_len_i32 as usize;
            let tuple_end = pos + 22 + key_len;
            if buf.len() < tuple_end {
                break;
            }
            let network_id = read_be_i32(buf, pos + 6);
            let office_bucket = read_be_i32(buf, pos + 14);
            if network_id <= 0 || !(0..BUCKET_COUNT as i32).contains(&office_bucket) {
                return Err("invalid network_id or office_bucket in slice COPY stream");
            }
            let key_bytes = &buf[pos + 22..tuple_end];
            let key_id = self.interner.intern(key_bytes)?;
            let packed = ((network_id as u32 as u64) << 32) | (key_id as u64);
            self.buckets[office_bucket as usize].push(packed);
            pos = tuple_end;
        }
        if self.eof && pos < buf.len() {
            return Err("trailing bytes after PostgreSQL binary COPY trailer");
        }
        Ok(pos)
    }

    pub(crate) fn is_flat_stream_started(&self) -> bool {
        self.header_parsed || !self.pending.is_empty() || self.eof
    }

    pub(crate) fn clear_flat_v2_outputs(&mut self) {
        self.v2_office_networks = Vec::new();
        self.v2_dict_cursor = 0;
        self.v2_slices = Vec::new();
        self.v2_slice_cursor = 0;
    }

    pub fn feed_bytes_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.finished || self.factored.released {
            return Err("slice ref hasher already finished");
        }
        if self.factored.is_any_stream_started() {
            return Err("cannot mix flat and factored slice ingestion");
        }
        if chunk.is_empty() {
            return Ok(());
        }
        if self.eof {
            return Err("bytes received after PostgreSQL binary COPY trailer");
        }
        if self.pending.is_empty() {
            let consumed = self.parse_slice(chunk)?;
            if consumed < chunk.len() {
                self.pending.extend_from_slice(&chunk[consumed..]);
            }
            return Ok(());
        }
        let mut combined = std::mem::take(&mut self.pending);
        combined.extend_from_slice(chunk);
        let consumed = self.parse_slice(&combined)?;
        if consumed < combined.len() {
            self.pending.extend_from_slice(&combined[consumed..]);
        }
        Ok(())
    }

    pub fn finish_inner(&mut self, domain: &[u8]) -> Result<Vec<SliceRefRow>, &'static str> {
        if self.finished {
            return Err("slice ref hasher already finished");
        }
        if !self.eof || !self.pending.is_empty() {
            return Err("incomplete PostgreSQL binary COPY stream");
        }
        self.finished = true;
        self.interner.drop_index();

        let key_count = self.interner.key_count();
        let mut sorted_ids: Vec<u32> = (0..key_count as u32).collect();
        let arena = &self.interner.arena;
        let offsets = &self.interner.offsets;
        sorted_ids.par_sort_unstable_by(|&left, &right| {
            let left_idx = left as usize;
            let right_idx = right as usize;
            arena[offsets[left_idx]..offsets[left_idx + 1]]
                .cmp(&arena[offsets[right_idx]..offsets[right_idx + 1]])
        });

        let mut rank_by_old_id = vec![0u32; key_count];
        for (rank, &old_id) in sorted_ids.iter().enumerate() {
            rank_by_old_id[old_id as usize] = rank as u32;
        }

        let mut buckets = std::mem::take(&mut self.buckets);
        let per_bucket_results: Result<Vec<Vec<SliceRefRow>>, &'static str> = buckets
            .par_iter_mut()
            .enumerate()
            .map(|(bucket_idx, entries)| {
                for entry in entries.iter_mut() {
                    let net = *entry >> 32;
                    let old_id = (*entry & 0xFFFF_FFFF) as usize;
                    *entry = (net << 32) | (rank_by_old_id[old_id] as u64);
                }
                entries.sort_unstable();
                let mut rows = Vec::new();
                let mut cursor = 0usize;
                while cursor < entries.len() {
                    let net_u32 = (entries[cursor] >> 32) as u32;
                    let mut hasher = Sha256::new();
                    hasher.update(domain);
                    let mut count = 0i64;
                    let mut prev_rank: Option<u32> = None;
                    while cursor < entries.len() && (entries[cursor] >> 32) as u32 == net_u32 {
                        let rank = (entries[cursor] & 0xFFFF_FFFF) as u32;
                        if prev_rank == Some(rank) {
                            return Err("duplicate location_key inside slice");
                        }
                        prev_rank = Some(rank);
                        let old_id = sorted_ids[rank as usize] as usize;
                        let key_bytes = &arena[offsets[old_id]..offsets[old_id + 1]];
                        hasher.update((key_bytes.len() as u32).to_be_bytes());
                        hasher.update(key_bytes);
                        count += 1;
                        cursor += 1;
                    }
                    let digest = hasher.finalize();
                    rows.push((
                        net_u32 as i32,
                        bucket_idx as i32,
                        count,
                        hex_digest(&digest),
                    ));
                }
                Ok(rows)
            })
            .collect();

        let mut all_rows: Vec<SliceRefRow> = per_bucket_results?.into_iter().flatten().collect();
        all_rows.sort_unstable_by_key(|row| (row.0, row.1));
        Ok(all_rows)
    }

    pub fn finish_v2_inner(
        &mut self,
        domain: &[u8],
        artifact_uuid: [u8; 16],
    ) -> Result<(i64, i64), &'static str> {
        if self.finished {
            return Err("slice ref hasher already finished");
        }
        if !self.eof || !self.pending.is_empty() {
            return Err("incomplete PostgreSQL binary COPY stream");
        }
        if artifact_uuid == [0u8; 16] {
            return Err("artifact_candidate_id must be non-nil");
        }
        self.finished = true;
        self.interner.drop_index();

        let key_count = self.interner.key_count();
        if key_count >= i32::MAX as usize {
            return Err("slice office dictionary capacity exceeded");
        }
        let mut sorted_ids: Vec<u32> = (0..key_count as u32).collect();
        let arena = &self.interner.arena;
        let offsets = &self.interner.offsets;
        sorted_ids.par_sort_unstable_by(|&left, &right| {
            let left_idx = left as usize;
            let right_idx = right as usize;
            arena[offsets[left_idx]..offsets[left_idx + 1]]
                .cmp(&arena[offsets[right_idx]..offsets[right_idx + 1]])
        });

        let mut rank_by_old_id = vec![0u32; key_count];
        for (rank, &old_id) in sorted_ids.iter().enumerate() {
            rank_by_old_id[old_id as usize] = rank as u32;
        }

        let mut buckets = std::mem::take(&mut self.buckets);
        let per_bucket_results: Result<Vec<Vec<SliceRefV2Row>>, &'static str> = buckets
            .par_iter_mut()
            .enumerate()
            .map(|(bucket_idx, entries)| {
                for entry in entries.iter_mut() {
                    let net = *entry >> 32;
                    let old_id = (*entry & 0xFFFF_FFFF) as usize;
                    *entry = (net << 32) | (rank_by_old_id[old_id] as u64);
                }
                entries.sort_unstable();
                let mut rows = Vec::new();
                let mut cursor = 0usize;
                while cursor < entries.len() {
                    let net_u32 = (entries[cursor] >> 32) as u32;
                    let mut hasher = Sha256::new();
                    hasher.update(domain);
                    let mut office_ids = Vec::new();
                    let mut prev_rank: Option<u32> = None;
                    while cursor < entries.len() && (entries[cursor] >> 32) as u32 == net_u32 {
                        let rank = (entries[cursor] & 0xFFFF_FFFF) as u32;
                        if prev_rank == Some(rank) {
                            return Err("duplicate location_key inside slice");
                        }
                        prev_rank = Some(rank);
                        let old_id = sorted_ids[rank as usize] as usize;
                        let key_bytes = &arena[offsets[old_id]..offsets[old_id + 1]];
                        hasher.update((key_bytes.len() as u32).to_be_bytes());
                        hasher.update(key_bytes);
                        office_ids.push((rank + 1) as i32);
                        cursor += 1;
                    }
                    let digest = hasher.finalize();
                    let row_count = office_ids.len() as i64;
                    let slice_id = deterministic_slice_uuid_v2(
                        &artifact_uuid,
                        net_u32 as i32,
                        bucket_idx as i32,
                        &digest,
                    );
                    rows.push(SliceRefV2Row {
                        network_id: net_u32 as i32,
                        office_bucket: bucket_idx as i32,
                        slice_id,
                        row_count,
                        content_sha256: hex_digest(&digest),
                        office_ids,
                    });
                }
                Ok(rows)
            })
            .collect();

        let mut all_slices: Vec<SliceRefV2Row> =
            per_bucket_results?.into_iter().flatten().collect();
        all_slices.sort_unstable_by_key(|row| (row.network_id, row.office_bucket));
        let mut office_networks: Vec<Vec<i32>> = (0..key_count).map(|_| Vec::new()).collect();
        for slice in &all_slices {
            for &office_id in &slice.office_ids {
                let list = &mut office_networks[(office_id - 1) as usize];
                if list.last().copied() != Some(slice.network_id) {
                    list.push(slice.network_id);
                }
            }
        }
        let total_slices = all_slices.len() as i64;
        let total_edges: i64 = all_slices.iter().map(|row| row.row_count).sum();
        self.v2_artifact_uuid = artifact_uuid;
        self.v2_sorted_ids = sorted_ids;
        self.v2_office_networks = office_networks;
        self.v2_dict_cursor = 0;
        self.v2_slices = all_slices;
        self.v2_slice_cursor = 0;
        Ok((total_slices, total_edges))
    }

    pub fn take_v2_dict_copy_chunk_inner(
        &mut self,
        max_bytes: usize,
    ) -> Result<Option<Vec<u8>>, &'static str> {
        if self.factored.released {
            return Err("slice ref hasher already released");
        }
        if !self.finished {
            return Err("slice ref hasher is not finished");
        }
        if self.factored.prepared {
            return Err("factored slice state requires compile_v2_bucket");
        }
        if self.v2_dict_cursor >= self.v2_sorted_ids.len() {
            return Ok(None);
        }
        let budget = max_bytes.max(128);
        let mut out = Vec::with_capacity(budget.min(4 * 1024 * 1024));
        push_copy_header(&mut out);
        let mut emitted = 0usize;
        while self.v2_dict_cursor < self.v2_sorted_ids.len() {
            let old_id = self.v2_sorted_ids[self.v2_dict_cursor] as usize;
            let key_bytes = self.interner.key_slice(old_id);
            let net_ids = &self.v2_office_networks[self.v2_dict_cursor];
            let array_bytes = 20 + 8 * net_ids.len();
            let row_bytes = 2 + 8 + 4 + key_bytes.len() + 4 + array_bytes;
            if emitted > 0 && out.len() + row_bytes + 2 > budget {
                break;
            }
            let office_id = (self.v2_dict_cursor + 1) as i32;
            let net_ids = std::mem::take(&mut self.v2_office_networks[self.v2_dict_cursor]);
            out.extend_from_slice(&3i16.to_be_bytes());
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&office_id.to_be_bytes());
            out.extend_from_slice(&(key_bytes.len() as i32).to_be_bytes());
            out.extend_from_slice(key_bytes);
            crate::fhir_typed_mapping::factored_mapper::encode_pg_i32_array(&mut out, &net_ids);
            self.v2_dict_cursor += 1;
            emitted += 1;
        }
        push_copy_trailer(&mut out);
        if self.v2_dict_cursor >= self.v2_sorted_ids.len() {
            self.v2_sorted_ids = Vec::new();
            self.v2_office_networks = Vec::new();
            self.interner = KeyInterner::default();
        }
        Ok(Some(out))
    }

    pub fn take_v2_ref_copy_chunk_inner(
        &mut self,
        max_bytes: usize,
    ) -> Result<Option<Vec<u8>>, &'static str> {
        if self.factored.released {
            return Err("slice ref hasher already released");
        }
        if !self.finished {
            return Err("slice ref hasher is not finished");
        }
        if self.factored.prepared {
            return Err("factored slice state requires compile_v2_bucket");
        }
        if self.v2_slice_cursor >= self.v2_slices.len() {
            return Ok(None);
        }
        let budget = max_bytes.max(256);
        let mut out = Vec::with_capacity(budget.min(4 * 1024 * 1024));
        push_copy_header(&mut out);
        let mut emitted = 0usize;
        while self.v2_slice_cursor < self.v2_slices.len() {
            let row = &self.v2_slices[self.v2_slice_cursor];
            let array_bytes = 20 + 8 * row.office_ids.len();
            let row_bytes =
                2 + 8 + 8 + 20 + 20 + 12 + 4 + row.content_sha256.len() + 4 + array_bytes;
            if emitted > 0 && out.len() + row_bytes + 2 > budget {
                break;
            }
            let row = &mut self.v2_slices[self.v2_slice_cursor];
            let office_ids = std::mem::take(&mut row.office_ids);
            out.extend_from_slice(&7i16.to_be_bytes());
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&row.network_id.to_be_bytes());
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&row.office_bucket.to_be_bytes());
            out.extend_from_slice(&16i32.to_be_bytes());
            out.extend_from_slice(&self.v2_artifact_uuid);
            out.extend_from_slice(&16i32.to_be_bytes());
            out.extend_from_slice(&row.slice_id);
            out.extend_from_slice(&8i32.to_be_bytes());
            out.extend_from_slice(&row.row_count.to_be_bytes());
            let digest_bytes = row.content_sha256.as_bytes();
            out.extend_from_slice(&(digest_bytes.len() as i32).to_be_bytes());
            out.extend_from_slice(digest_bytes);
            let array_len = (20 + 8 * office_ids.len()) as i32;
            out.extend_from_slice(&array_len.to_be_bytes());
            out.extend_from_slice(&1i32.to_be_bytes());
            out.extend_from_slice(&0i32.to_be_bytes());
            out.extend_from_slice(&PG_INT4_OID.to_be_bytes());
            out.extend_from_slice(&(office_ids.len() as i32).to_be_bytes());
            out.extend_from_slice(&1i32.to_be_bytes());
            for office_id in office_ids {
                out.extend_from_slice(&4i32.to_be_bytes());
                out.extend_from_slice(&office_id.to_be_bytes());
            }
            self.v2_slice_cursor += 1;
            emitted += 1;
        }
        push_copy_trailer(&mut out);
        if self.v2_slice_cursor >= self.v2_slices.len() {
            self.v2_slices = Vec::new();
        }
        Ok(Some(out))
    }
}

#[cfg(feature = "python")]
type PyCompiledBucket<'py> = (
    Vec<pyo3::Bound<'py, pyo3::types::PyBytes>>,
    Vec<pyo3::Bound<'py, pyo3::types::PyBytes>>,
    i64,
    i64,
);

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl NetworkSliceRefHasher {
    #[new]
    fn py_new() -> Self {
        Self::new_inner()
    }

    fn feed_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        use pyo3::types::{PyByteArray, PyByteArrayMethods, PyBytes, PyBytesMethods};
        if let Ok(raw_bytes) = chunk.cast::<PyBytes>() {
            let slice = raw_bytes.as_bytes();
            return py
                .detach(|| self.feed_bytes_inner(slice))
                .map_err(pyo3::exceptions::PyValueError::new_err);
        }
        if let Ok(raw_bytearray) = chunk.cast::<PyByteArray>() {
            let owned = raw_bytearray.to_vec();
            return py
                .detach(|| self.feed_bytes_inner(&owned))
                .map_err(pyo3::exceptions::PyValueError::new_err);
        }
        Err(pyo3::exceptions::PyTypeError::new_err(
            "expected bytes or bytearray",
        ))
    }

    fn finish(&mut self, py: pyo3::Python<'_>, domain: &[u8]) -> pyo3::PyResult<Vec<SliceRefRow>> {
        py.detach(|| self.finish_inner(domain))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn finish_v2(
        &mut self,
        py: pyo3::Python<'_>,
        domain: &[u8],
        artifact_uuid: &[u8],
    ) -> pyo3::PyResult<(i64, i64)> {
        let uuid: [u8; 16] = artifact_uuid.try_into().map_err(|_| {
            pyo3::exceptions::PyValueError::new_err("artifact_uuid must be 16 bytes")
        })?;
        py.detach(|| self.finish_v2_inner(domain, uuid))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn take_v2_dict_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        max_bytes: usize,
    ) -> pyo3::PyResult<Option<pyo3::Bound<'py, pyo3::types::PyBytes>>> {
        let chunk = py
            .detach(|| self.take_v2_dict_copy_chunk_inner(max_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(chunk.map(|bytes| pyo3::types::PyBytes::new(py, &bytes)))
    }

    fn take_v2_ref_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        max_bytes: usize,
    ) -> pyo3::PyResult<Option<pyo3::Bound<'py, pyo3::types::PyBytes>>> {
        let chunk = py
            .detach(|| self.take_v2_ref_copy_chunk_inner(max_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(chunk.map(|bytes| pyo3::types::PyBytes::new(py, &bytes)))
    }

    fn feed_network_set_dict_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            self.feed_network_set_dict_bytes_inner(bytes)
        })
    }

    fn feed_factored_office_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            self.feed_factored_office_bytes_inner(bytes)
        })
    }

    fn feed_factored_office_checked_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            self.feed_factored_office_checked_bytes_inner(bytes)
        })
    }

    fn init_factored_office_shards(&mut self, shard_count: usize) -> pyo3::PyResult<()> {
        self.init_factored_office_shards_inner(shard_count)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_factored_office_checked_shard_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        shard_id: usize,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            self.feed_factored_office_checked_shard_bytes_inner(shard_id, bytes)
        })
    }

    fn finish_factored_office_shards(&mut self) -> pyo3::PyResult<()> {
        self.finish_factored_office_shards_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn factored_binding_check_totals(&self) -> (i64, i64, i64) {
        self.factored_binding_check_totals_inner()
    }

    fn prepare_v2_factored(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<(i64, i64)> {
        py.detach(|| self.prepare_v2_factored_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn compile_v2_bucket<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        bucket_idx: usize,
        domain: &[u8],
        artifact_uuid: &[u8],
        max_chunk_bytes: usize,
    ) -> pyo3::PyResult<PyCompiledBucket<'py>> {
        let uuid: [u8; 16] = artifact_uuid.try_into().map_err(|_| {
            pyo3::exceptions::PyValueError::new_err("artifact_uuid must be 16 bytes")
        })?;
        let (dict_chunks, ref_chunks, slice_count, edge_count) = py
            .detach(|| self.compile_v2_bucket_inner(bucket_idx, domain, uuid, max_chunk_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        let py_dict = dict_chunks
            .into_iter()
            .map(|b| pyo3::types::PyBytes::new(py, &b))
            .collect();
        let py_refs = ref_chunks
            .into_iter()
            .map(|b| pyo3::types::PyBytes::new(py, &b))
            .collect();
        Ok((py_dict, py_refs, slice_count, edge_count))
    }

    fn release_v2_factored(&mut self) {
        self.release_v2_factored_inner();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_copy_stream(rows: &[(i32, i32, &str)]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(COPY_SIGNATURE);
        out.extend_from_slice(&0u32.to_be_bytes());
        out.extend_from_slice(&0u32.to_be_bytes());
        for &(net_id, bucket, key) in rows {
            out.extend_from_slice(&3i16.to_be_bytes());
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&net_id.to_be_bytes());
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&bucket.to_be_bytes());
            out.extend_from_slice(&(key.len() as i32).to_be_bytes());
            out.extend_from_slice(key.as_bytes());
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    fn expected_sha256(domain: &[u8], keys: &[&str]) -> String {
        let mut sorted: Vec<&str> = keys.to_vec();
        sorted.sort_unstable();
        let mut h = Sha256::new();
        h.update(domain);
        for key in sorted {
            h.update((key.len() as u32).to_be_bytes());
            h.update(key.as_bytes());
        }
        hex_digest(&h.finalize())
    }

    #[test]
    fn streams_split_chunks_and_matches_c_sorted_framed_sha256() {
        let domain = b"network-office-slice-v1\0";
        let rows = [
            (20, 7, "loc-z"),
            (10, 3, "loc-b"),
            (10, 3, "loc-a"),
            (10, 5, "loc-a"),
            (20, 7, "loc-1"),
        ];
        let payload = encode_copy_stream(&rows);
        for chunk_size in [1usize, 3, 7, 19, 64, payload.len()] {
            let mut hasher = NetworkSliceRefHasher::new_inner();
            for chunk in payload.chunks(chunk_size) {
                hasher.feed_bytes_inner(chunk).unwrap();
            }
            let result = hasher.finish_inner(domain).unwrap();
            assert_eq!(
                result,
                vec![
                    (10, 3, 2, expected_sha256(domain, &["loc-a", "loc-b"])),
                    (10, 5, 1, expected_sha256(domain, &["loc-a"])),
                    (20, 7, 2, expected_sha256(domain, &["loc-1", "loc-z"])),
                ]
            );
        }
    }

    #[test]
    fn handles_empty_copy_stream() {
        let payload = encode_copy_stream(&[]);
        let mut hasher = NetworkSliceRefHasher::new_inner();
        hasher.feed_bytes_inner(&payload).unwrap();
        assert!(hasher
            .finish_inner(b"network-office-slice-v1\0")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn rejects_duplicate_key_within_slice() {
        let payload = encode_copy_stream(&[(10, 3, "loc-a"), (10, 3, "loc-a")]);
        let mut hasher = NetworkSliceRefHasher::new_inner();
        hasher.feed_bytes_inner(&payload).unwrap();
        assert_eq!(
            hasher
                .finish_inner(b"network-office-slice-v1\0")
                .unwrap_err(),
            "duplicate location_key inside slice"
        );
    }

    #[test]
    fn emits_v2_dictionary_and_int4_array_copy_chunks_matching_v1_digests() {
        let domain = b"network-office-slice-v1\0";
        let rows = [
            (20, 7, "loc-z"),
            (10, 3, "loc-b"),
            (10, 3, "loc-a"),
            (10, 5, "loc-a"),
            (20, 7, "loc-1"),
        ];
        let payload = encode_copy_stream(&rows);
        let artifact_uuid = [0x11u8; 16];
        let mut v2 = NetworkSliceRefHasher::new_inner();
        v2.feed_bytes_inner(&payload).unwrap();
        let (slice_count, edge_count) = v2.finish_v2_inner(domain, artifact_uuid).unwrap();
        assert_eq!((slice_count, edge_count), (3, 5));

        // Force tiny chunks so chunk splitting exercises header/trailer boundaries.
        let mut dict_entries: Vec<(i32, String, Vec<i32>)> = Vec::new();
        while let Some(chunk) = v2.take_v2_dict_copy_chunk_inner(1).unwrap() {
            assert_eq!(&chunk[..11], COPY_SIGNATURE);
            let mut pos = 19usize;
            loop {
                let ncols = read_be_i16(&chunk, pos);
                pos += 2;
                if ncols == -1 {
                    break;
                }
                assert_eq!(ncols, 3);
                assert_eq!(read_be_i32(&chunk, pos), 4);
                let office_id = read_be_i32(&chunk, pos + 4);
                pos += 8;
                let key_len = read_be_i32(&chunk, pos) as usize;
                pos += 4;
                let key = std::str::from_utf8(&chunk[pos..pos + key_len])
                    .unwrap()
                    .to_string();
                pos += key_len;
                let arr_len = read_be_i32(&chunk, pos) as usize;
                pos += 4;
                let mut net_ids = Vec::new();
                crate::network_stats::decode_pg_int4_array(
                    &chunk[pos..pos + arr_len],
                    &mut net_ids,
                )
                .unwrap();
                pos += arr_len;
                dict_entries.push((office_id, key, net_ids));
            }
            assert_eq!(pos, chunk.len());
        }
        assert_eq!(
            dict_entries,
            vec![
                (1, "loc-1".to_string(), vec![20]),
                (2, "loc-a".to_string(), vec![10]),
                (3, "loc-b".to_string(), vec![10]),
                (4, "loc-z".to_string(), vec![20]),
            ]
        );

        let mut ref_entries: Vec<(i32, i32, i64, String, Vec<i32>)> = Vec::new();
        while let Some(chunk) = v2.take_v2_ref_copy_chunk_inner(1).unwrap() {
            assert_eq!(&chunk[..11], COPY_SIGNATURE);
            let mut pos = 19usize;
            loop {
                let ncols = read_be_i16(&chunk, pos);
                pos += 2;
                if ncols == -1 {
                    break;
                }
                assert_eq!(ncols, 7);
                assert_eq!(read_be_i32(&chunk, pos), 4);
                let net_id = read_be_i32(&chunk, pos + 4);
                pos += 8;
                assert_eq!(read_be_i32(&chunk, pos), 4);
                let bucket = read_be_i32(&chunk, pos + 4);
                pos += 8;
                assert_eq!(read_be_i32(&chunk, pos), 16);
                assert_eq!(&chunk[pos + 4..pos + 20], &artifact_uuid);
                pos += 20;
                assert_eq!(read_be_i32(&chunk, pos), 16);
                assert_ne!(&chunk[pos + 4..pos + 20], &[0u8; 16]);
                pos += 20;
                assert_eq!(read_be_i32(&chunk, pos), 8);
                let row_count = i64::from_be_bytes(chunk[pos + 4..pos + 12].try_into().unwrap());
                pos += 12;
                let digest_len = read_be_i32(&chunk, pos) as usize;
                pos += 4;
                let digest_hex = std::str::from_utf8(&chunk[pos..pos + digest_len])
                    .unwrap()
                    .to_string();
                pos += digest_len;
                let arr_len = read_be_i32(&chunk, pos) as usize;
                pos += 4;
                let arr_slice = &chunk[pos..pos + arr_len];
                pos += arr_len;
                let mut ids = Vec::new();
                crate::network_stats::decode_pg_int4_array(arr_slice, &mut ids).unwrap();
                ref_entries.push((net_id, bucket, row_count, digest_hex, ids));
            }
            assert_eq!(pos, chunk.len());
        }
        assert_eq!(
            ref_entries,
            vec![
                (
                    10,
                    3,
                    2,
                    expected_sha256(domain, &["loc-a", "loc-b"]),
                    vec![2, 3]
                ),
                (10, 5, 1, expected_sha256(domain, &["loc-a"]), vec![2]),
                (
                    20,
                    7,
                    2,
                    expected_sha256(domain, &["loc-1", "loc-z"]),
                    vec![1, 4]
                ),
            ]
        );
    }
}
