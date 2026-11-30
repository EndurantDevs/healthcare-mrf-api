//! Streaming PostgreSQL binary COPY slice-ref digest compiler for network candidates.

use rayon::prelude::*;
use sha2::{Digest, Sha256};
use xxhash_rust::xxh3::xxh3_64;

const COPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\x00";
const BUCKET_COUNT: usize = 64;
const MAX_KEY_BYTES: usize = 1024;
const EMPTY_SLOT: u32 = u32::MAX;

pub type SliceRefRow = (i32, i32, i64, String);

#[derive(Default)]
struct KeyInterner {
    arena: Vec<u8>,
    offsets: Vec<usize>,
    hash_heads: Vec<u32>,
    next_in_chain: Vec<u32>,
}

impl KeyInterner {
    fn new() -> Self {
        Self {
            arena: Vec::new(),
            offsets: vec![0],
            hash_heads: vec![EMPTY_SLOT; 1024],
            next_in_chain: Vec::new(),
        }
    }

    fn key_count(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    fn key_slice(&self, id: usize) -> &[u8] {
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

    fn intern(&mut self, key: &[u8]) -> Result<u32, &'static str> {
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

    fn drop_index(&mut self) {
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

fn hex_digest(digest: &[u8]) -> String {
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
    finished: bool,
    pending: Vec<u8>,
    interner: KeyInterner,
    buckets: Vec<Vec<u64>>,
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

    pub fn feed_bytes_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.finished {
            return Err("slice ref hasher already finished");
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
}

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
}
