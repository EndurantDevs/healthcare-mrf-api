// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Binary COPY row scanners, compact RLE storage, and parallel role-key uniqueness check for compact-v2.

use super::hyperedge_producer::{AcceptedRole, ArenaSpan};
use super::{next_field_slice, read_be_i16, read_be_i32, require_i16_field, require_i64_field};
use crate::fhir_witness_page::{is_lower_hex_64, is_source_resource_id_for_kind};
use rayon::prelude::*;
use std::collections::BTreeSet;
use xxhash_rust::xxh3::xxh3_64;

const ENTITY_COPY_COLS: i16 = 6;
const ROLE_COPY_COLS: i16 = 8;

pub(super) enum SmallRle {
    Inline { items: [(u32, i64); 2], len: u8 },
    Heap(Vec<(u32, i64)>),
}

impl SmallRle {
    #[inline]
    pub(super) fn as_slice(&self) -> &[(u32, i64)] {
        match self {
            Self::Inline { items, len } => &items[..*len as usize],
            Self::Heap(vec) => vec.as_slice(),
        }
    }

    #[inline]
    pub(super) fn from_sorted_u32(sorted: &[u32]) -> Self {
        if sorted.len() <= 2 {
            let mut items = [(0u32, 0i64); 2];
            let mut out_len = 0usize;
            for &id in sorted {
                if out_len > 0 && items[out_len - 1].0 == id {
                    items[out_len - 1].1 += 1;
                } else {
                    items[out_len] = (id, 1);
                    out_len += 1;
                }
            }
            Self::Inline {
                items,
                len: out_len as u8,
            }
        } else {
            let mut out: Vec<(u32, i64)> = Vec::with_capacity(sorted.len());
            for &id in sorted {
                if let Some(last) = out.last_mut()
                    && last.0 == id
                {
                    last.1 += 1;
                } else {
                    out.push((id, 1));
                }
            }
            if out.len() <= 2 {
                let mut items = [(0u32, 0i64); 2];
                for (dst, src) in items.iter_mut().zip(out.iter()) {
                    *dst = *src;
                }
                Self::Inline {
                    items,
                    len: out.len() as u8,
                }
            } else {
                Self::Heap(out)
            }
        }
    }
}

pub(super) type FieldRange = (usize, usize);

pub(super) struct RawEntityRow {
    pub(super) rtype: FieldRange,
    pub(super) rid: FieldRange,
    pub(super) hash: FieldRange,
    pub(super) acquired: Option<FieldRange>,
    pub(super) read_bytes: i64,
    pub(super) body: Option<FieldRange>,
}

pub(super) struct RawRoleRow {
    pub(super) rtype: FieldRange,
    pub(super) rid: FieldRange,
    pub(super) hash: FieldRange,
    pub(super) acquired: Option<FieldRange>,
    pub(super) read_bytes: i64,
    pub(super) network_state: i16,
    pub(super) network_set_id: Option<i32>,
    pub(super) body: Option<FieldRange>,
}

#[inline]
fn next_field_range(
    buf: &[u8],
    pos: &mut usize,
) -> Result<Option<Option<FieldRange>>, &'static str> {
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
    let start = *pos + 4;
    let end = start
        .checked_add(len as usize)
        .ok_or("PostgreSQL binary COPY field overflow")?;
    if buf.len() < end {
        return Ok(None);
    }
    *pos = end;
    Ok(Some(Some((start, end))))
}

#[inline]
fn require_field_range(buf: &[u8], pos: &mut usize) -> Result<Option<FieldRange>, &'static str> {
    match next_field_range(buf, pos)? {
        None => Ok(None),
        Some(None) => Err("unexpected NULL field in PostgreSQL binary COPY stream"),
        Some(Some(range)) => Ok(Some(range)),
    }
}

#[inline]
fn optional_i32_field(buf: &[u8], pos: &mut usize) -> Result<Option<Option<i32>>, &'static str> {
    match next_field_slice(buf, pos)? {
        None => Ok(None),
        Some(None) => Ok(Some(None)),
        Some(Some(slice)) => {
            if slice.len() != 4 {
                return Err("expected 4-byte integer in PostgreSQL binary COPY stream");
            }
            Ok(Some(Some(read_be_i32(slice, 0))))
        }
    }
}

#[inline]
pub(super) fn decode_str(buf: &[u8], range: FieldRange) -> Result<&str, &'static str> {
    std::str::from_utf8(&buf[range.0..range.1]).map_err(|_| "page_bounds")
}

#[inline]
pub(super) fn validate_common_fields(
    resource_type: &str,
    resource_id: &str,
    payload_hash: &str,
    acquired: Option<&str>,
    allowed_kinds: &BTreeSet<String>,
    completion_v3: bool,
) -> Result<(), &'static str> {
    if !allowed_kinds.contains(resource_type)
        || !is_source_resource_id_for_kind(resource_type, resource_id)
    {
        return Err("resource_identity");
    }
    if !is_lower_hex_64(payload_hash) {
        return Err("resource_hash");
    }
    let marker_ok = match (completion_v3, acquired) {
        (true, Some(value)) => is_lower_hex_64(value),
        (false, None) => true,
        _ => false,
    };
    if !marker_ok {
        return Err("resource_scope");
    }
    Ok(())
}

pub(super) fn scan_entity_rows(
    buf: &[u8],
    pos: &mut usize,
    eof: &mut bool,
) -> Result<Vec<RawEntityRow>, &'static str> {
    let mut rows = Vec::new();
    while buf.len() - *pos >= 2 {
        let row_start = *pos;
        let ncols = read_be_i16(buf, *pos);
        *pos += 2;
        if ncols == -1 {
            *eof = true;
            break;
        }
        if ncols != ENTITY_COPY_COLS {
            return Err("unexpected compact-v2 entity binary COPY column count");
        }
        let (Some(rtype), Some(rid), Some(hash), Some(acquired), Some(read_bytes), Some(body)) = (
            require_field_range(buf, pos)?,
            require_field_range(buf, pos)?,
            require_field_range(buf, pos)?,
            next_field_range(buf, pos)?,
            require_i64_field(buf, pos)?,
            next_field_range(buf, pos)?,
        ) else {
            *pos = row_start;
            break;
        };
        rows.push(RawEntityRow {
            rtype,
            rid,
            hash,
            acquired,
            read_bytes,
            body,
        });
    }
    Ok(rows)
}

pub(super) fn scan_role_rows(
    buf: &[u8],
    pos: &mut usize,
    eof: &mut bool,
) -> Result<Vec<RawRoleRow>, &'static str> {
    let mut rows = Vec::new();
    while buf.len() - *pos >= 2 {
        let row_start = *pos;
        let ncols = read_be_i16(buf, *pos);
        *pos += 2;
        if ncols == -1 {
            *eof = true;
            break;
        }
        if ncols != ROLE_COPY_COLS {
            return Err("unexpected compact-v2 role binary COPY column count");
        }
        let (
            Some(rtype),
            Some(rid),
            Some(hash),
            Some(acquired),
            Some(read_bytes),
            Some(network_state),
            Some(network_set_id),
            Some(body),
        ) = (
            require_field_range(buf, pos)?,
            require_field_range(buf, pos)?,
            require_field_range(buf, pos)?,
            next_field_range(buf, pos)?,
            require_i64_field(buf, pos)?,
            require_i16_field(buf, pos)?,
            optional_i32_field(buf, pos)?,
            next_field_range(buf, pos)?,
        )
        else {
            *pos = row_start;
            break;
        };
        rows.push(RawRoleRow {
            rtype,
            rid,
            hash,
            acquired,
            read_bytes,
            network_state,
            network_set_id,
            body,
        });
    }
    Ok(rows)
}

pub(super) fn verify_unique_role_keys(
    accepted_roles: &[AcceptedRole],
    accepted_arena: &[u8],
    extra_role_ids: &[Vec<ArenaSpan>; 2],
    extra_arena: &[u8],
) -> Result<(), &'static str> {
    const BUCKETS: usize = 64;
    const TAG_SHIFT: u32 = 62;
    const IDX_MASK: u64 = (1u64 << TAG_SHIFT) - 1;
    let total = accepted_roles.len() + extra_role_ids[0].len() + extra_role_ids[1].len();
    if total <= 1 {
        return Ok(());
    }
    let per_bucket_est = (total / BUCKETS).saturating_add(16);
    let mut buckets: Vec<Vec<(u64, u64)>> = (0..BUCKETS)
        .map(|_| Vec::with_capacity(per_bucket_est))
        .collect();

    for (idx, role) in accepted_roles.iter().enumerate() {
        let rid = role.resource_id.slice(accepted_arena);
        let h = xxh3_64(rid);
        let tag = u64::from(role.is_affiliation) << TAG_SHIFT;
        buckets[(h as usize) & (BUCKETS - 1)].push((h, tag | (idx as u64)));
    }
    for (kind_idx, extra) in extra_role_ids.iter().enumerate() {
        let tag = (2u64 | (kind_idx as u64)) << TAG_SHIFT;
        for (idx, span) in extra.iter().enumerate() {
            let rid = span.slice(extra_arena);
            let h = xxh3_64(rid);
            buckets[(h as usize) & (BUCKETS - 1)].push((h, tag | (idx as u64)));
        }
    }

    let slice_for = |encoded: u64| -> (bool, &[u8]) {
        let tag = encoded >> TAG_SHIFT;
        let idx = (encoded & IDX_MASK) as usize;
        let is_aff = (tag & 1) != 0;
        if (tag & 2) == 0 {
            (
                is_aff,
                accepted_roles[idx].resource_id.slice(accepted_arena),
            )
        } else {
            (
                is_aff,
                extra_role_ids[usize::from(is_aff)][idx].slice(extra_arena),
            )
        }
    };

    buckets.par_iter_mut().try_for_each(|bucket| {
        if bucket.len() <= 1 {
            return Ok(());
        }
        bucket.sort_unstable_by_key(|&(h, enc)| (((enc >> TAG_SHIFT) & 1), h));
        let mut i = 0usize;
        while i + 1 < bucket.len() {
            let (h0, enc0) = bucket[i];
            let aff0 = (enc0 >> TAG_SHIFT) & 1;
            let mut j = i + 1;
            while j < bucket.len() && bucket[j].0 == h0 && ((bucket[j].1 >> TAG_SHIFT) & 1) == aff0
            {
                j += 1;
            }
            if j > i + 1 {
                for a in i..j {
                    let (_, s_a) = slice_for(bucket[a].1);
                    for &(_, enc_b) in &bucket[(a + 1)..j] {
                        let (_, s_b) = slice_for(enc_b);
                        if s_a == s_b {
                            return Err("resource_order");
                        }
                    }
                }
            }
            i = j;
        }
        Ok(())
    })
}
