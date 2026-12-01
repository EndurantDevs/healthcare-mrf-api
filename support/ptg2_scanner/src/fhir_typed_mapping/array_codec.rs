// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PostgreSQL binary COPY encoders and decoders for 1D `int4[]`, `int8[]`, and `bool` fields.

use super::{read_be_i32, read_be_i64, require_non_null_field};

const PG_INT4_OID: i32 = 23;
const PG_INT8_OID: i32 = 20;

#[inline]
pub(crate) fn write_bool_field(out: &mut Vec<u8>, flag: bool) {
    out.extend_from_slice(&1i32.to_be_bytes());
    out.push(u8::from(flag));
}

#[inline]
pub(crate) fn require_bool_field(
    buf: &[u8],
    pos: &mut usize,
) -> Result<Option<bool>, &'static str> {
    match require_non_null_field(buf, pos)? {
        None => Ok(None),
        Some(slice) => match slice {
            [0] => Ok(Some(false)),
            [1] => Ok(Some(true)),
            _ => Err("expected 1-byte boolean in PostgreSQL binary COPY stream"),
        },
    }
}

pub(crate) fn write_i32_array_field(out: &mut Vec<u8>, values: &[i32]) -> Result<(), &'static str> {
    let count = i32::try_from(values.len()).map_err(|_| "int4[] length overflow")?;
    let payload_len = 20usize
        .checked_add(
            values
                .len()
                .checked_mul(8)
                .ok_or("int4[] byte size overflow")?,
        )
        .and_then(|n| i32::try_from(n).ok())
        .ok_or("int4[] field size overflow")?;
    out.extend_from_slice(&payload_len.to_be_bytes());
    if values.is_empty() {
        return Err("empty int4[] not permitted in hyperedge set");
    }
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&PG_INT4_OID.to_be_bytes());
    out.extend_from_slice(&count.to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    for &val in values {
        out.extend_from_slice(&4i32.to_be_bytes());
        out.extend_from_slice(&val.to_be_bytes());
    }
    Ok(())
}

pub(crate) fn write_i64_array_field(out: &mut Vec<u8>, values: &[i64]) -> Result<(), &'static str> {
    let count = i32::try_from(values.len()).map_err(|_| "int8[] length overflow")?;
    let payload_len = 20usize
        .checked_add(
            values
                .len()
                .checked_mul(12)
                .ok_or("int8[] byte size overflow")?,
        )
        .and_then(|n| i32::try_from(n).ok())
        .ok_or("int8[] field size overflow")?;
    out.extend_from_slice(&payload_len.to_be_bytes());
    if values.is_empty() {
        return Err("empty int8[] not permitted in hyperedge set");
    }
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&PG_INT8_OID.to_be_bytes());
    out.extend_from_slice(&count.to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    for &val in values {
        out.extend_from_slice(&8i32.to_be_bytes());
        out.extend_from_slice(&val.to_be_bytes());
    }
    Ok(())
}

fn parse_1d_array_header(field: &[u8], expected_oid: i32) -> Result<usize, &'static str> {
    if field.len() < 12 {
        return Err("truncated PostgreSQL binary array header");
    }
    let ndim = read_be_i32(field, 0);
    let elem_oid = read_be_i32(field, 8);
    if elem_oid != expected_oid {
        return Err("unexpected PostgreSQL binary array element OID");
    }
    if ndim == 0 {
        if field.len() != 12 {
            return Err("trailing bytes in empty PostgreSQL binary array");
        }
        return Ok(0);
    }
    if ndim != 1 || field.len() < 20 {
        return Err("unsupported PostgreSQL binary array dimensionality");
    }
    let count = read_be_i32(field, 12);
    if count < 0 {
        return Err("negative PostgreSQL binary array length");
    }
    Ok(count as usize)
}

pub(crate) fn decode_pg_i32_array(field: &[u8], out: &mut Vec<i32>) -> Result<(), &'static str> {
    out.clear();
    let count = parse_1d_array_header(field, PG_INT4_OID)?;
    if count == 0 && read_be_i32(field, 0) == 0 {
        return Ok(());
    }
    let expected_bytes = 20usize
        .checked_add(count.checked_mul(8).ok_or("int4[] byte size overflow")?)
        .ok_or("int4[] byte size overflow")?;
    if field.len() != expected_bytes {
        return Err("unexpected PostgreSQL binary int4[] byte length");
    }
    out.reserve(count);
    let mut pos = 20usize;
    for _ in 0..count {
        if read_be_i32(field, pos) != 4 {
            return Err("unexpected NULL or non-4-byte element in int4[]");
        }
        out.push(read_be_i32(field, pos + 4));
        pos += 8;
    }
    Ok(())
}

pub(crate) fn decode_pg_i64_array(field: &[u8], out: &mut Vec<i64>) -> Result<(), &'static str> {
    out.clear();
    let count = parse_1d_array_header(field, PG_INT8_OID)?;
    if count == 0 && read_be_i32(field, 0) == 0 {
        return Ok(());
    }
    let expected_bytes = 20usize
        .checked_add(count.checked_mul(12).ok_or("int8[] byte size overflow")?)
        .ok_or("int8[] byte size overflow")?;
    if field.len() != expected_bytes {
        return Err("unexpected PostgreSQL binary int8[] byte length");
    }
    out.reserve(count);
    let mut pos = 20usize;
    for _ in 0..count {
        if read_be_i32(field, pos) != 8 {
            return Err("unexpected NULL or non-8-byte element in int8[]");
        }
        out.push(read_be_i64(field, pos + 4));
        pos += 12;
    }
    Ok(())
}
