// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Binary COPY decoders, numeric token helpers, and output chunk writer for `network_loo_scorer`.

use crate::fhir_typed_mapping::{next_field_slice, read_be_i16, read_be_i32};

pub(crate) const PG_INT2_OID: i32 = 21;
pub(crate) const PG_INT4_OID: i32 = 23;
const MIN_CHUNK_BYTES: usize = 4 * 1024;

/// Exact PostgreSQL JSONB numeric equality to `1` (`@> '{"_complete_debit": 1}'::jsonb`).
pub(crate) fn is_json_numeric_one(raw: &str) -> bool {
    let token = raw.trim();
    let bytes = token.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_digit() {
        return false;
    }
    let (mantissa, exp_part) = match token.find(['e', 'E']) {
        Some(pos) => (&token[..pos], Some(&token[pos + 1..])),
        None => (token, None),
    };
    let exp: i64 = match exp_part {
        Some(part) => match part.parse::<i64>() {
            Ok(val) => val,
            Err(_) => return false,
        },
        None => 0,
    };
    let mut seen_dot = false;
    let mut int_digits: i64 = 0;
    let mut frac_digits: i64 = 0;
    let mut one_pos_before_dot: Option<i64> = None;
    let mut one_pos_after_dot: Option<i64> = None;
    for byte in mantissa.bytes() {
        match byte {
            b'.' => {
                if seen_dot {
                    return false;
                }
                seen_dot = true;
            }
            b'0' => {
                if seen_dot {
                    frac_digits += 1;
                } else {
                    int_digits += 1;
                }
            }
            b'1' => {
                if one_pos_before_dot.is_some() || one_pos_after_dot.is_some() {
                    return false;
                }
                if seen_dot {
                    frac_digits += 1;
                    one_pos_after_dot = Some(frac_digits);
                } else {
                    one_pos_before_dot = Some(int_digits);
                    int_digits += 1;
                }
            }
            b'2'..=b'9' => return false,
            _ => return false,
        }
    }
    let digit_power = if let Some(idx) = one_pos_before_dot {
        (int_digits - 1) - idx
    } else if let Some(frac_idx) = one_pos_after_dot {
        -frac_idx
    } else {
        return false;
    };
    digit_power.checked_add(exp) == Some(0)
}

#[inline]
fn has_nonzero_mantissa_digit(token: &str) -> bool {
    let mantissa = match token.find(['e', 'E']) {
        Some(pos) => &token[..pos],
        None => token,
    };
    mantissa.bytes().any(|byte| matches!(byte, b'1'..=b'9'))
}

/// Parse a JSON numeric token into a normal finite `f64`, rejecting underflow and subnormals.
#[inline]
pub(crate) fn parse_json_finite_f64(raw: &str) -> Option<f64> {
    let token = raw.trim();
    let first = *token.as_bytes().first()?;
    if !first.is_ascii_digit() && first != b'-' {
        return None;
    }
    let val = token.parse::<f64>().ok()?;
    if !val.is_finite() {
        return None;
    }
    if val == 0.0 {
        return (!has_nonzero_mantissa_digit(token)).then_some(val);
    }
    if val.abs() < f64::MIN_POSITIVE {
        return None;
    }
    Some(val)
}

#[inline]
pub(crate) fn pg_least_opt(left: Option<f64>, right: Option<f64>) -> Option<f64> {
    match (left, right) {
        (Some(x), Some(y)) => Some(if x < y { x } else { y }),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

#[inline]
pub(crate) fn pg_greatest_opt(left: Option<f64>, right: Option<f64>) -> Option<f64> {
    match (left, right) {
        (Some(x), Some(y)) => Some(if x > y { x } else { y }),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

#[inline]
pub(crate) fn trim_ascii_slice(mut bytes: &[u8]) -> &[u8] {
    while let Some(&first) = bytes.first() {
        if first.is_ascii_whitespace() {
            bytes = &bytes[1..];
        } else {
            break;
        }
    }
    while let Some(&last) = bytes.last() {
        if last.is_ascii_whitespace() {
            bytes = &bytes[..bytes.len() - 1];
        } else {
            break;
        }
    }
    bytes
}

pub(crate) enum ArrayDecodeOutcome {
    Ok,
    Fallback,
}

pub(crate) fn decode_pg_nullable_int4_array(
    bytes: &[u8],
    out: &mut Vec<Option<i32>>,
) -> Result<ArrayDecodeOutcome, &'static str> {
    out.clear();
    if bytes.len() < 12 {
        return Err("truncated PostgreSQL integer[] header");
    }
    let ndim = read_be_i32(bytes, 0);
    let elem_oid = read_be_i32(bytes, 8);
    if elem_oid != PG_INT4_OID {
        return Err("unexpected PostgreSQL array element OID (expected int4)");
    }
    if ndim == 0 {
        if bytes.len() != 12 {
            return Err("trailing bytes in empty PostgreSQL integer[]");
        }
        return Ok(ArrayDecodeOutcome::Ok);
    }
    if ndim != 1 {
        return Ok(ArrayDecodeOutcome::Fallback);
    }
    if bytes.len() < 20 {
        return Err("truncated PostgreSQL integer[] dimension header");
    }
    let dim_len = read_be_i32(bytes, 12);
    if dim_len < 0 {
        return Err("negative PostgreSQL integer[] length");
    }
    let count = dim_len as usize;
    if count > (bytes.len() - 20) / 4 {
        return Err("truncated PostgreSQL integer[] element payload");
    }
    out.try_reserve(count)
        .map_err(|_| "PostgreSQL integer[] allocation limit exceeded")?;
    let mut cursor = 20usize;
    for _ in 0..count {
        if cursor + 4 > bytes.len() {
            return Err("truncated PostgreSQL integer[] element header");
        }
        let elem_len = read_be_i32(bytes, cursor);
        cursor += 4;
        if elem_len == -1 {
            out.push(None);
        } else if elem_len == 4 {
            if cursor + 4 > bytes.len() {
                return Err("truncated PostgreSQL integer[] element payload");
            }
            out.push(Some(read_be_i32(bytes, cursor)));
            cursor += 4;
        } else {
            return Err("unexpected PostgreSQL integer[] element length");
        }
    }
    if cursor != bytes.len() {
        return Err("trailing bytes in PostgreSQL integer[]");
    }
    Ok(ArrayDecodeOutcome::Ok)
}

pub(crate) struct RawTupleChunkWriter {
    chunks: Vec<Vec<u8>>,
    current: Vec<u8>,
    chunk_budget: usize,
    max_total_bytes: usize,
    total_bytes: usize,
}

impl RawTupleChunkWriter {
    pub(crate) fn new(chunk_budget: usize, max_total_bytes: usize) -> Self {
        Self {
            chunks: Vec::new(),
            current: Vec::new(),
            chunk_budget: chunk_budget.max(MIN_CHUNK_BYTES),
            max_total_bytes: max_total_bytes.max(MIN_CHUNK_BYTES),
            total_bytes: 0,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.chunks.clear();
        self.current.clear();
        self.total_bytes = 0;
    }

    pub(crate) fn push_loo_row(
        &mut self,
        location_key: &[u8],
        scores: &[i16],
        max_score: i16,
    ) -> bool {
        let Some(arr_elem_bytes) = scores.len().checked_mul(6) else {
            return false;
        };
        let Some(arr_bytes) = arr_elem_bytes.checked_add(20) else {
            return false;
        };
        let Some(row_bytes) = location_key
            .len()
            .checked_add(arr_bytes)
            .and_then(|v| v.checked_add(16))
        else {
            return false;
        };
        if row_bytes > i32::MAX as usize {
            return false;
        }
        let Some(next_total) = self.total_bytes.checked_add(row_bytes) else {
            return false;
        };
        if next_total > self.max_total_bytes {
            return false;
        }
        if !self.current.is_empty() && self.current.len() + row_bytes > self.chunk_budget {
            self.chunks.push(std::mem::take(&mut self.current));
        }
        if self.current.is_empty() {
            self.current
                .reserve(self.chunk_budget.min(4 * 1024 * 1024).max(row_bytes));
        }
        let buf = &mut self.current;
        buf.extend_from_slice(&3i16.to_be_bytes());
        buf.extend_from_slice(&(location_key.len() as i32).to_be_bytes());
        buf.extend_from_slice(location_key);
        buf.extend_from_slice(&(arr_bytes as i32).to_be_bytes());
        buf.extend_from_slice(&1i32.to_be_bytes());
        buf.extend_from_slice(&0i32.to_be_bytes());
        buf.extend_from_slice(&PG_INT2_OID.to_be_bytes());
        buf.extend_from_slice(&(scores.len() as i32).to_be_bytes());
        buf.extend_from_slice(&1i32.to_be_bytes());
        for &score in scores {
            buf.extend_from_slice(&2i32.to_be_bytes());
            buf.extend_from_slice(&score.to_be_bytes());
        }
        buf.extend_from_slice(&2i32.to_be_bytes());
        buf.extend_from_slice(&max_score.to_be_bytes());
        self.total_bytes = next_total;
        true
    }

    pub(crate) fn finish(&mut self) -> Vec<Vec<u8>> {
        if !self.current.is_empty() {
            self.chunks.push(std::mem::take(&mut self.current));
        }
        std::mem::take(&mut self.chunks)
    }
}

pub(crate) struct StagedRowFields<'a> {
    pub(crate) location_key: Option<&'a [u8]>,
    pub(crate) net_ids_bytes: Option<&'a [u8]>,
    pub(crate) confidence_score: Option<i32>,
    pub(crate) precision_code: i16,
    pub(crate) row_anchor_fallback: bool,
    pub(crate) low_payer_count: bool,
    pub(crate) global_logit: Option<f32>,
    pub(crate) has_building_key: bool,
    pub(crate) payer_positive_logits: Option<&'a [u8]>,
}

fn read_opt_bool(field: Option<&[u8]>, name: &'static str) -> Result<bool, &'static str> {
    let bytes = field.ok_or(name)?;
    if bytes.len() != 1 {
        return Err(name);
    }
    Ok(bytes[0] != 0)
}

fn read_opt_i32(field: Option<&[u8]>, name: &'static str) -> Result<Option<i32>, &'static str> {
    match field {
        None => Ok(None),
        Some(bytes) if bytes.len() == 4 => Ok(Some(read_be_i32(bytes, 0))),
        Some(_) => Err(name),
    }
}

fn read_opt_f32(field: Option<&[u8]>, name: &'static str) -> Result<Option<f32>, &'static str> {
    match field {
        None => Ok(None),
        Some(bytes) if bytes.len() == 4 => Ok(Some(f32::from_bits(u32::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3],
        ])))),
        Some(_) => Err(name),
    }
}

fn read_i16_required(field: Option<&[u8]>, name: &'static str) -> Result<i16, &'static str> {
    let bytes = field.ok_or(name)?;
    if bytes.len() != 2 {
        return Err(name);
    }
    Ok(read_be_i16(bytes, 0))
}

pub(crate) fn decode_staged_row_fields<'a>(
    buf: &'a [u8],
    pos: &mut usize,
) -> Result<Option<StagedRowFields<'a>>, &'static str> {
    let Some(location_key) = next_field_slice(buf, pos)? else {
        return Ok(None);
    };
    let Some(net_ids_bytes) = next_field_slice(buf, pos)? else {
        return Ok(None);
    };
    let Some(conf_field) = next_field_slice(buf, pos)? else {
        return Ok(None);
    };
    let Some(prec_field) = next_field_slice(buf, pos)? else {
        return Ok(None);
    };
    let Some(anchor_field) = next_field_slice(buf, pos)? else {
        return Ok(None);
    };
    let Some(low_payer_field) = next_field_slice(buf, pos)? else {
        return Ok(None);
    };
    let Some(global_logit_field) = next_field_slice(buf, pos)? else {
        return Ok(None);
    };
    let Some(has_bldg_field) = next_field_slice(buf, pos)? else {
        return Ok(None);
    };
    let Some(logits_field) = next_field_slice(buf, pos)? else {
        return Ok(None);
    };

    Ok(Some(StagedRowFields {
        location_key,
        net_ids_bytes,
        confidence_score: read_opt_i32(conf_field, "invalid confidence_score in LOO COPY stream")?,
        precision_code: read_i16_required(prec_field, "invalid precision_code in LOO COPY stream")?,
        row_anchor_fallback: read_opt_bool(
            anchor_field,
            "invalid row_anchor_fallback in LOO COPY stream",
        )?,
        low_payer_count: read_opt_bool(
            low_payer_field,
            "invalid low_payer_count in LOO COPY stream",
        )?,
        global_logit: read_opt_f32(
            global_logit_field,
            "invalid global_logit in LOO COPY stream",
        )?,
        has_building_key: read_opt_bool(
            has_bldg_field,
            "invalid has_building_key in LOO COPY stream",
        )?,
        payer_positive_logits: logits_field,
    }))
}
