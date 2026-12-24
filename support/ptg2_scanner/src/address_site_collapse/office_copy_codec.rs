// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PostgreSQL binary COPY decoder/encoder helpers for office_key streaming planning.

use crate::fhir_typed_mapping::{next_field_slice, read_be_i16, read_be_i32, read_be_i64};

const PG_TEXT_OID: i32 = 25;
const MAX_PG_ARRAY_DIM: i32 = 6;

#[derive(Debug, Clone)]
pub(crate) struct CandidateRow {
    pub(crate) premise_key: Option<[u8; 16]>,
    pub(crate) address_key: Option<[u8; 16]>,
    pub(crate) location_key: String,
    pub(crate) entity_type: String,
    pub(crate) row_type: String,
    pub(crate) address_precision: Option<String>,
    pub(crate) first_line: String,
    pub(crate) second_line: String,
    pub(crate) formatted_address_len: usize,
    pub(crate) confidence_score: Option<i16>,
    pub(crate) effective_score: Option<i16>,
    pub(crate) source_count: i32,
    pub(crate) distinct_payer_count: i32,
    pub(crate) distinct_fhir_payer_count: i32,
    pub(crate) srid_count: i32,
    pub(crate) source_record_ids: Vec<String>,
    pub(crate) is_pmb: bool,
    pub(crate) is_inferred_npi: bool,
    pub(crate) has_conflicting_premise: bool,
    pub(crate) is_visible_eligible: bool,
}

pub(crate) fn encode_pg_text_array(items: &[&str]) -> Result<Vec<u8>, &'static str> {
    if items.is_empty() {
        let mut buf = Vec::with_capacity(12);
        buf.extend_from_slice(&0i32.to_be_bytes());
        buf.extend_from_slice(&0i32.to_be_bytes());
        buf.extend_from_slice(&PG_TEXT_OID.to_be_bytes());
        return Ok(buf);
    }
    let mut total_len = 20usize;
    for item in items {
        total_len = total_len
            .checked_add(4)
            .and_then(|v| v.checked_add(item.len()))
            .ok_or("text[] payload length overflow")?;
    }
    let mut buf = Vec::with_capacity(total_len);
    let count = i32::try_from(items.len()).map_err(|_| "text[] length exceeds i32")?;
    buf.extend_from_slice(&1i32.to_be_bytes());
    buf.extend_from_slice(&0i32.to_be_bytes());
    buf.extend_from_slice(&PG_TEXT_OID.to_be_bytes());
    buf.extend_from_slice(&count.to_be_bytes());
    buf.extend_from_slice(&1i32.to_be_bytes());
    for item in items {
        let len = i32::try_from(item.len()).map_err(|_| "text[] element exceeds i32")?;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(item.as_bytes());
    }
    Ok(buf)
}

pub(crate) fn format_uuid_bytes(bytes: &[u8; 16]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = [0u8; 36];
    let mut idx = 0usize;
    for (byte_pos, &byte) in bytes.iter().enumerate() {
        if matches!(byte_pos, 4 | 6 | 8 | 10) {
            out[idx] = b'-';
            idx += 1;
        }
        out[idx] = HEX[(byte >> 4) as usize];
        out[idx + 1] = HEX[(byte & 0x0f) as usize];
        idx += 2;
    }
    String::from_utf8(out.to_vec()).expect("hex ASCII is valid UTF-8")
}

fn opt_i64_field(buf: &[u8], pos: &mut usize) -> Result<Option<Option<i64>>, &'static str> {
    match next_field_slice(buf, pos)? {
        None => Ok(None),
        Some(None) => Ok(Some(None)),
        Some(Some(slice)) => {
            if slice.len() != 8 {
                return Err("expected 8-byte bigint in office candidates binary COPY stream");
            }
            Ok(Some(Some(read_be_i64(slice, 0))))
        }
    }
}

fn opt_i32_field(buf: &[u8], pos: &mut usize) -> Result<Option<Option<i32>>, &'static str> {
    match next_field_slice(buf, pos)? {
        None => Ok(None),
        Some(None) => Ok(Some(None)),
        Some(Some(slice)) => {
            if slice.len() != 4 {
                return Err("expected 4-byte integer in office candidates binary COPY stream");
            }
            Ok(Some(Some(read_be_i32(slice, 0))))
        }
    }
}

fn opt_i16_field(buf: &[u8], pos: &mut usize) -> Result<Option<Option<i16>>, &'static str> {
    match next_field_slice(buf, pos)? {
        None => Ok(None),
        Some(None) => Ok(Some(None)),
        Some(Some(slice)) => {
            if slice.len() != 2 {
                return Err("expected 2-byte smallint in office candidates binary COPY stream");
            }
            Ok(Some(Some(read_be_i16(slice, 0))))
        }
    }
}

fn opt_bool_field(buf: &[u8], pos: &mut usize) -> Result<Option<bool>, &'static str> {
    match next_field_slice(buf, pos)? {
        None => Ok(None),
        Some(None) => Ok(Some(false)),
        Some(Some(slice)) => {
            if slice.len() != 1 || slice[0] > 1 {
                return Err("expected 1-byte boolean in office candidates binary COPY stream");
            }
            Ok(Some(slice[0] != 0))
        }
    }
}

fn opt_uuid_field(buf: &[u8], pos: &mut usize) -> Result<Option<Option<[u8; 16]>>, &'static str> {
    match next_field_slice(buf, pos)? {
        None => Ok(None),
        Some(None) => Ok(Some(None)),
        Some(Some(slice)) => {
            if slice.len() != 16 {
                return Err("expected 16-byte uuid in office candidates binary COPY stream");
            }
            let mut uuid = [0u8; 16];
            uuid.copy_from_slice(slice);
            Ok(Some(Some(uuid)))
        }
    }
}

fn opt_text_field(buf: &[u8], pos: &mut usize) -> Result<Option<Option<String>>, &'static str> {
    match next_field_slice(buf, pos)? {
        None => Ok(None),
        Some(None) => Ok(Some(None)),
        Some(Some(slice)) => {
            let text = std::str::from_utf8(slice)
                .map_err(|_| "invalid UTF-8 text in office candidates binary COPY stream")?;
            Ok(Some(Some(text.to_owned())))
        }
    }
}

fn decode_pg_text_array_any_dim(field: &[u8]) -> Result<Vec<String>, &'static str> {
    if field.len() < 12 {
        return Err("truncated PostgreSQL binary text[] header");
    }
    let ndim = read_be_i32(field, 0);
    let flags = read_be_i32(field, 4);
    let elem_oid = read_be_i32(field, 8);
    if flags != 0 && flags != 1 {
        return Err("invalid PostgreSQL binary text[] flags");
    }
    if elem_oid != PG_TEXT_OID {
        return Err("unexpected PostgreSQL binary array element OID");
    }
    if ndim == 0 {
        if field.len() != 12 {
            return Err("trailing bytes in empty PostgreSQL binary text[]");
        }
        return Ok(Vec::new());
    }
    if !(1..=MAX_PG_ARRAY_DIM).contains(&ndim) {
        return Err("invalid PostgreSQL binary text[] dimensionality");
    }
    let ndim_usize = ndim as usize;
    let header_end = 12usize
        .checked_add(
            ndim_usize
                .checked_mul(8)
                .ok_or("text[] dimension header overflow")?,
        )
        .ok_or("text[] dimension header overflow")?;
    if field.len() < header_end {
        return Err("truncated PostgreSQL binary text[] dimension header");
    }
    let mut total_elems = 1usize;
    for dim_idx in 0..ndim_usize {
        let dim_len = read_be_i32(field, 12 + dim_idx * 8);
        if dim_len < 0 {
            return Err("negative PostgreSQL binary text[] dimension length");
        }
        total_elems = total_elems
            .checked_mul(dim_len as usize)
            .ok_or("text[] total element count overflow")?;
    }
    let mut pos = header_end;
    let mut items = Vec::with_capacity(total_elems.min(256));
    for _ in 0..total_elems {
        if field.len() - pos < 4 {
            return Err("truncated PostgreSQL binary text[] element length");
        }
        let item_len = read_be_i32(field, pos);
        pos += 4;
        if item_len == -1 {
            continue;
        }
        if item_len < 0 {
            return Err("negative PostgreSQL binary text[] element length");
        }
        let end = pos
            .checked_add(item_len as usize)
            .ok_or("text[] element payload overflow")?;
        if end > field.len() {
            return Err("truncated PostgreSQL binary text[] element payload");
        }
        let text = std::str::from_utf8(&field[pos..end])
            .map_err(|_| "invalid UTF-8 in PostgreSQL binary text[] element")?;
        if !text.is_empty() {
            items.push(text.to_owned());
        }
        pos = end;
    }
    if pos != field.len() {
        return Err("trailing bytes in PostgreSQL binary text[] payload");
    }
    Ok(items)
}

fn opt_text_array_field(buf: &[u8], pos: &mut usize) -> Result<Option<Vec<String>>, &'static str> {
    match next_field_slice(buf, pos)? {
        None => Ok(None),
        Some(None) => Ok(Some(Vec::new())),
        Some(Some(slice)) => Ok(Some(decode_pg_text_array_any_dim(slice)?)),
    }
}

pub(crate) fn decode_candidate_tuple(
    buf: &[u8],
    pos: &mut usize,
) -> Result<Option<(Option<i64>, CandidateRow)>, &'static str> {
    let Some(npi) = opt_i64_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(premise_key) = opt_uuid_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(address_key) = opt_uuid_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(location_key_opt) = opt_text_field(buf, pos)? else {
        return Ok(None);
    };
    let location_key = location_key_opt.unwrap_or_default();
    let Some(entity_type_opt) = opt_text_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(row_type_opt) = opt_text_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(address_precision) = opt_text_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(first_line_opt) = opt_text_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(second_line_opt) = opt_text_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(fmt_len_opt) = opt_i32_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(confidence_score) = opt_i16_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(effective_score) = opt_i16_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(source_count_opt) = opt_i32_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(distinct_payer_opt) = opt_i32_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(distinct_fhir_payer_opt) = opt_i32_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(srid_count_opt) = opt_i32_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(source_record_ids) = opt_text_array_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(is_pmb) = opt_bool_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(is_inferred_npi) = opt_bool_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(has_conflicting_premise) = opt_bool_field(buf, pos)? else {
        return Ok(None);
    };
    let Some(is_visible_eligible) = opt_bool_field(buf, pos)? else {
        return Ok(None);
    };

    Ok(Some((
        npi,
        CandidateRow {
            premise_key,
            address_key,
            location_key,
            entity_type: entity_type_opt.unwrap_or_default(),
            row_type: row_type_opt.unwrap_or_default(),
            address_precision,
            first_line: first_line_opt.unwrap_or_default(),
            second_line: second_line_opt.unwrap_or_default(),
            formatted_address_len: fmt_len_opt.unwrap_or(0).max(0) as usize,
            confidence_score,
            effective_score,
            source_count: source_count_opt.unwrap_or(0),
            distinct_payer_count: distinct_payer_opt.unwrap_or(0),
            distinct_fhir_payer_count: distinct_fhir_payer_opt.unwrap_or(0),
            srid_count: srid_count_opt.unwrap_or(0),
            source_record_ids,
            is_pmb,
            is_inferred_npi,
            has_conflicting_premise,
            is_visible_eligible,
        },
    )))
}
