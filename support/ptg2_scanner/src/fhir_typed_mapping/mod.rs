// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Streaming PostgreSQL binary COPY processors for typed FHIR mapping.
//!
//! Accelerates three Stage 6 hot paths without per-row Python overhead:
//! - `TypedOfficeInputCollector`: single-pass office deduplication, collision detection, and PK-ordered COPY encoding.
//! - `TypedOfficeMatchVerifier`: parallel canonicalization and ambiguity filtering for shared office address matches.
//! - `TypedPairMapper`: parallel binding/office resolution, exact PostgreSQL `jsonb_build_array::text` SHA-256
//!   evidence hashing, and binary COPY membership encoding across bounded `Tid Range Scan` chunks.

mod array_codec;
mod batch_graph_scanner;
mod batch_office_resolver;
mod batch_office_resolver_emit;
#[cfg(feature = "python")]
mod batch_office_resolver_py;
#[cfg(test)]
mod batch_resolver_tests;
mod compact_v2_copy;
mod compact_v2_stream;
#[cfg(test)]
mod compact_v2_stream_tests;
pub(crate) mod factored_mapper;
mod hyperedge_mapper;
mod hyperedge_producer;
#[cfg(feature = "python")]
mod hyperedge_py;
#[cfg(test)]
mod hyperedge_tests;
mod office_inputs;
mod office_verifier;
#[cfg(feature = "python")]
mod office_verifier_py;
mod office_verifier_shard;
mod pair_mapper;
mod pair_producer;
mod streaming_capture;
mod streaming_capture_emit;
mod streaming_capture_helpers;
#[cfg(test)]
mod streaming_capture_tests;
#[cfg(test)]
mod tests;

pub use batch_graph_scanner::TypedBatchGraphScanner;
pub use batch_office_resolver::TypedBatchOfficeResolver;
pub use factored_mapper::FactoredNetworkSetInterner;
pub use hyperedge_mapper::TypedHyperedgeMapper;
pub use hyperedge_producer::TypedHyperedgeProducer;
pub use office_inputs::TypedOfficeInputCollector;
pub use office_verifier::{TypedOfficeMatchVerifier, TypedOfficeScanShard};
pub use pair_mapper::{PairMappingTotals, TypedPairMapper};
pub(crate) use pair_producer::feed_copy_rows;
pub use pair_producer::TypedPairProducer;
pub use streaming_capture::{
    FeedPageStatus, StreamingCaptureConfig, StreamingCaptureCounts, StreamingTypedHyperedgeCapture,
};

use crate::network_membership_codec::write_field as write_codec_field;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use xxhash_rust::xxh3::{xxh3_64, xxh3_64_with_seed};

#[inline]
pub(crate) fn write_field(out: &mut Vec<u8>, bytes: &[u8]) {
    write_codec_field(bytes, out);
}

#[cfg(feature = "python")]
pub(crate) fn feed_py_chunk<T, F>(
    py: pyo3::Python<'_>,
    chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    consume: F,
) -> pyo3::PyResult<T>
where
    T: Send,
    F: FnOnce(&[u8]) -> Result<T, &'static str> + Send,
{
    use pyo3::types::{PyByteArray, PyByteArrayMethods, PyBytes, PyBytesMethods};
    if let Ok(raw_bytes) = chunk.cast::<PyBytes>() {
        let slice = raw_bytes.as_bytes();
        return py
            .detach(|| consume(slice))
            .map_err(pyo3::exceptions::PyValueError::new_err);
    }
    if let Ok(raw_bytearray) = chunk.cast::<PyByteArray>() {
        let owned = raw_bytearray.to_vec();
        return py
            .detach(|| consume(&owned))
            .map_err(pyo3::exceptions::PyValueError::new_err);
    }
    if let Ok(buffer) = pyo3::buffer::PyBuffer::<u8>::get(chunk) {
        let owned = buffer.to_vec(py)?;
        return py
            .detach(|| consume(&owned))
            .map_err(pyo3::exceptions::PyValueError::new_err);
    }
    Err(pyo3::exceptions::PyTypeError::new_err(
        "expected bytes, bytearray, or byte buffer",
    ))
}

pub(crate) const COPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\x00";
const EVIDENCE_DOMAIN: &[u8] = b"fhir-direct-network-office-v3";
const PAIR_PARALLEL_SLICE_ROWS: usize = 4096;
pub(crate) const EMPTY_SLOT: u32 = u32::MAX;

#[derive(Default)]
pub(crate) struct Xxh3Hasher(u64);

impl Hasher for Xxh3Hasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        self.0 = xxh3_64_with_seed(bytes, self.0);
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.0 = xxh3_64_with_seed(&value.to_le_bytes(), self.0);
    }
}

pub(crate) type FastHashMap<K, V> = HashMap<K, V, BuildHasherDefault<Xxh3Hasher>>;

#[inline]
pub(crate) fn read_be_i16(bytes: &[u8], offset: usize) -> i16 {
    i16::from_be_bytes([bytes[offset], bytes[offset + 1]])
}

#[inline]
pub(crate) fn read_be_i32(bytes: &[u8], offset: usize) -> i32 {
    i32::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ])
}

#[inline]
pub(crate) fn read_be_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ])
}

#[inline]
pub(crate) fn read_be_i64(bytes: &[u8], offset: usize) -> i64 {
    i64::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
        bytes[offset + 4],
        bytes[offset + 5],
        bytes[offset + 6],
        bytes[offset + 7],
    ])
}

pub(crate) fn consume_copy_header(buf: &[u8]) -> Result<Option<usize>, &'static str> {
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

#[inline]
pub(crate) fn next_field_slice<'a>(
    buf: &'a [u8],
    pos: &mut usize,
) -> Result<Option<Option<&'a [u8]>>, &'static str> {
    if buf.len() - *pos < 4 {
        return Ok(None);
    }
    let len = read_be_i32(buf, *pos);
    if len == -1 {
        *pos += 4;
        return Ok(Some(None));
    }
    if len < 0 {
        return Err("invalid negative field length in PostgreSQL binary COPY stream");
    }
    let field_len = len as usize;
    let end = (*pos + 4)
        .checked_add(field_len)
        .ok_or("PostgreSQL binary COPY field overflow")?;
    if buf.len() < end {
        return Ok(None);
    }
    let slice = &buf[*pos + 4..end];
    *pos = end;
    Ok(Some(Some(slice)))
}

#[inline]
pub(crate) fn require_non_null_field<'a>(
    buf: &'a [u8],
    pos: &mut usize,
) -> Result<Option<&'a [u8]>, &'static str> {
    match next_field_slice(buf, pos)? {
        None => Ok(None),
        Some(None) => Err("unexpected NULL field in PostgreSQL binary COPY stream"),
        Some(Some(slice)) => Ok(Some(slice)),
    }
}

#[inline]
pub(crate) fn require_uuid_field(
    buf: &[u8],
    pos: &mut usize,
) -> Result<Option<[u8; 16]>, &'static str> {
    match require_non_null_field(buf, pos)? {
        None => Ok(None),
        Some(slice) => {
            if slice.len() != 16 {
                return Err("expected 16-byte UUID in PostgreSQL binary COPY stream");
            }
            let mut out = [0u8; 16];
            out.copy_from_slice(slice);
            Ok(Some(out))
        }
    }
}

#[inline]
pub(crate) fn require_i16_field(buf: &[u8], pos: &mut usize) -> Result<Option<i16>, &'static str> {
    match require_non_null_field(buf, pos)? {
        None => Ok(None),
        Some(slice) => {
            if slice.len() != 2 {
                return Err("expected 2-byte smallint in PostgreSQL binary COPY stream");
            }
            Ok(Some(read_be_i16(slice, 0)))
        }
    }
}

#[inline]
pub(crate) fn require_i32_field(buf: &[u8], pos: &mut usize) -> Result<Option<i32>, &'static str> {
    match require_non_null_field(buf, pos)? {
        None => Ok(None),
        Some(slice) => {
            if slice.len() != 4 {
                return Err("expected 4-byte integer in PostgreSQL binary COPY stream");
            }
            Ok(Some(read_be_i32(slice, 0)))
        }
    }
}

#[inline]
pub(crate) fn require_i64_field(buf: &[u8], pos: &mut usize) -> Result<Option<i64>, &'static str> {
    match require_non_null_field(buf, pos)? {
        None => Ok(None),
        Some(slice) => {
            if slice.len() != 8 {
                return Err("expected 8-byte bigint in PostgreSQL binary COPY stream");
            }
            Ok(Some(read_be_i64(slice, 0)))
        }
    }
}

#[derive(Default)]
pub(crate) struct CopyStreamState {
    header_parsed: bool,
    eof: bool,
    failed: bool,
    started: bool,
    pending: Vec<u8>,
}

impl CopyStreamState {
    pub(crate) fn reset(&mut self) {
        self.header_parsed = false;
        self.eof = false;
        self.failed = false;
        self.started = false;
        self.pending.clear();
    }

    pub(crate) fn is_started(&self) -> bool {
        self.started
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.failed
    }

    pub(crate) fn poison(&mut self) {
        self.failed = true;
    }

    pub(crate) fn require_complete(&self) -> Result<(), &'static str> {
        if self.failed {
            return Err("corrupted PostgreSQL binary COPY stream");
        }
        if !self.eof || !self.pending.is_empty() {
            return Err("incomplete PostgreSQL binary COPY stream");
        }
        Ok(())
    }

    pub(crate) fn feed<F>(&mut self, chunk: &[u8], mut parse: F) -> Result<(), &'static str>
    where
        F: FnMut(&[u8], &mut usize, &mut bool) -> Result<(), &'static str>,
    {
        if self.failed {
            return Err("corrupted PostgreSQL binary COPY stream");
        }
        if chunk.is_empty() {
            return Ok(());
        }
        self.started = true;
        if self.eof {
            self.failed = true;
            return Err("bytes received after PostgreSQL binary COPY trailer");
        }
        let result = if self.pending.is_empty() {
            match self.parse_buffer(chunk, &mut parse) {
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
            match self.parse_buffer(&combined, &mut parse) {
                Ok(consumed) => {
                    if consumed == 0 {
                        self.pending = combined;
                    } else if consumed < combined.len() {
                        combined.drain(..consumed);
                        self.pending = combined;
                    }
                    Ok(())
                }
                Err(err) => Err(err),
            }
        };
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn parse_buffer<F>(&mut self, buf: &[u8], parse: &mut F) -> Result<usize, &'static str>
    where
        F: FnMut(&[u8], &mut usize, &mut bool) -> Result<(), &'static str>,
    {
        let mut pos = 0usize;
        if !self.header_parsed {
            let Some(end) = consume_copy_header(buf)? else {
                return Ok(0);
            };
            self.header_parsed = true;
            pos = end;
        }
        let mut eof = self.eof;
        parse(buf, &mut pos, &mut eof)?;
        self.eof = eof;
        if self.eof && pos < buf.len() {
            return Err("trailing bytes after PostgreSQL binary COPY trailer");
        }
        Ok(pos)
    }
}

#[inline]
fn hash_provider_uuid(provider_id: &[u8], id_bytes: &[u8; 16]) -> u64 {
    let mut key_buf = [0u8; 64];
    let provider_len = provider_id.len();
    if provider_len + 16 <= key_buf.len() {
        key_buf[..provider_len].copy_from_slice(provider_id);
        key_buf[provider_len..provider_len + 16].copy_from_slice(id_bytes);
        xxh3_64(&key_buf[..provider_len + 16])
    } else {
        let mut owned = Vec::with_capacity(provider_len + 16);
        owned.extend_from_slice(provider_id);
        owned.extend_from_slice(id_bytes);
        xxh3_64(&owned)
    }
}

#[inline]
pub(crate) fn parse_uuid_str(text: &str) -> Option<[u8; 16]> {
    let bytes = text.as_bytes();
    if bytes.len() != 36
        || bytes[8] != b'-'
        || bytes[13] != b'-'
        || bytes[18] != b'-'
        || bytes[23] != b'-'
    {
        return None;
    }
    let mut out = [0u8; 16];
    let mut dst = 0usize;
    let mut src = 0usize;
    while src < 36 {
        if src == 8 || src == 13 || src == 18 || src == 23 {
            src += 1;
            continue;
        }
        let hi = hex_nibble(bytes[src])?;
        let lo = hex_nibble(bytes[src + 1])?;
        out[dst] = (hi << 4) | lo;
        dst += 1;
        src += 2;
    }
    Some(out)
}

#[inline]
fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[inline]
pub(crate) fn write_hex_digest(out: &mut [u8; 64], digest: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for (idx, &byte) in digest.iter().enumerate() {
        out[idx * 2] = HEX[(byte >> 4) as usize];
        out[idx * 2 + 1] = HEX[(byte & 0x0f) as usize];
    }
}

/// Write a single JSONB double-quoted string matching PostgreSQL `jsonb_out`.
#[inline]
pub(crate) fn write_pg_jsonb_string(out: &mut Vec<u8>, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    for &byte in bytes {
        match byte {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            0x08 => out.extend_from_slice(b"\\b"),
            0x0c => out.extend_from_slice(b"\\f"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0x00..=0x1f => {
                out.extend_from_slice(b"\\u00");
                out.push(HEX[(byte >> 4) as usize]);
                out.push(HEX[(byte & 0x0f) as usize]);
            }
            _ => out.push(byte),
        }
    }
    out.push(b'"');
}

/// Format a PostgreSQL `jsonb_build_array(...)::text` string array byte-for-byte identically to PostgreSQL `jsonb_out`.
pub fn write_pg_jsonb_text_array(out: &mut Vec<u8>, elements: &[&[u8]]) {
    out.push(b'[');
    for (index, element) in elements.iter().enumerate() {
        if index > 0 {
            out.extend_from_slice(b", ");
        }
        write_pg_jsonb_string(out, element);
    }
    out.push(b']');
}

pub fn pair_evidence_id(
    generation: &[u8],
    resource_type: &[u8],
    resource_id: &[u8],
    network_source_key: &[u8],
    location_resource_id: &[u8],
    evidence_basis: &[u8],
    scratch: &mut Vec<u8>,
) -> [u8; 64] {
    scratch.clear();
    write_pg_jsonb_text_array(
        scratch,
        &[
            EVIDENCE_DOMAIN,
            generation,
            resource_type,
            resource_id,
            network_source_key,
            location_resource_id,
            evidence_basis,
        ],
    );
    let digest = Sha256::digest(&scratch);
    let mut hex = [0u8; 64];
    write_hex_digest(&mut hex, &digest);
    hex
}

const PG_TEXT_OID: i32 = 25;

pub(crate) fn pg_text_array_len(field: &[u8]) -> Result<usize, &'static str> {
    if field.len() < 12 {
        return Err("truncated PostgreSQL binary text[] header");
    }
    let ndim = read_be_i32(field, 0);
    let elem_oid = read_be_i32(field, 8);
    if elem_oid != PG_TEXT_OID {
        return Err("unexpected PostgreSQL binary array element OID");
    }
    if ndim == 0 {
        if field.len() != 12 {
            return Err("trailing bytes in empty PostgreSQL binary text[]");
        }
        return Ok(0);
    }
    if ndim != 1 {
        return Err("unsupported PostgreSQL binary text[] dimensionality");
    }
    if field.len() < 20 {
        return Err("truncated PostgreSQL binary 1D text[] dimensions");
    }
    let dim_len = read_be_i32(field, 12);
    if dim_len < 0 {
        return Err("negative PostgreSQL binary text[] length");
    }
    Ok(dim_len as usize)
}

pub(crate) fn decode_pg_text_array<'a>(
    field: &'a [u8],
    out: &mut Vec<&'a [u8]>,
) -> Result<(), &'static str> {
    out.clear();
    let count = pg_text_array_len(field)?;
    if count == 0 && read_be_i32(field, 0) == 0 {
        return Ok(());
    }
    out.reserve(count);
    let mut pos = 20usize;
    for _ in 0..count {
        if field.len() - pos < 4 {
            return Err("truncated PostgreSQL binary text[] element length");
        }
        let item_len = read_be_i32(field, pos);
        pos += 4;
        if item_len == -1 {
            continue;
        }
        if item_len < 0 {
            return Err("invalid negative PostgreSQL binary text[] element length");
        }
        let end = pos
            .checked_add(item_len as usize)
            .ok_or("PostgreSQL binary text[] element overflow")?;
        if end > field.len() {
            return Err("truncated PostgreSQL binary text[] element payload");
        }
        out.push(&field[pos..end]);
        pos = end;
    }
    if pos != field.len() {
        return Err("trailing bytes in PostgreSQL binary text[] payload");
    }
    Ok(())
}
