use crate::compact_model::to_io_error;
use ptg2_scanner::manifest::GLOBAL_ID_BYTES;
use std::io;
use std::io::Read;

pub(crate) const PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND: &str =
    "by_code_provider_shard_v1";
pub(crate) const PTG2_SERVING_BINARY_BY_CODE_DICTIONARY_KIND: &str = "by_code_price_dictionary";
pub(crate) const PTG2_SERVING_BINARY_PROVIDER_COUNT_DICTIONARY_KIND: &str =
    "provider_set_count_dictionary";
pub(crate) const PTG2_SERVING_BINARY_V3_FORMAT: &str = "postgres_binary_v3";
pub(crate) const PTG2_SERVING_BINARY_BY_CODE_PRICE_PAGE_V4_KIND: &str = "by_code_price_page_v4";
pub(crate) const PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_KIND: &str = "provider_set_page_v3_s2";
pub(crate) const PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_KIND: &str = "provider_set_codes_v3";
pub(crate) const PTG2_SERVING_BINARY_PRICE_SET_ATOM_MEMBERSHIPS_V3_KIND: &str =
    "price_set_atom_memberships_v3";
pub(crate) const PTG2_SERVING_BINARY_PRICE_ATOMS_V3_KIND: &str = "price_atoms_v3";
pub(crate) const PTG2_SERVING_BINARY_BY_CODE_ASSIGNED_V3_ENCODER_KIND: &str = "by_code_assigned_v3";
pub(crate) const PTG2_SERVING_BINARY_PRICE_DICTIONARY_V3_ENCODER_KIND: &str =
    "by_code_price_dictionary_v3";
pub(crate) const PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_BLOCK_SPAN: i64 = 1024;
// Keep the existing writer span until manifest-driven readers are deployed.
pub(crate) const PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_SPAN: i64 = 8192;
pub(crate) const PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_BLOCK_SPAN: i64 = 1;
pub(crate) const PTG2_SERVING_BINARY_PRICE_MEMBERSHIPS_V3_BLOCK_SPAN: i64 = 512;
pub(crate) const PTG2_SERVING_BINARY_PRICE_ATOMS_V3_BLOCK_SPAN: i64 = 512;
pub(crate) const PTG2_SERVING_BINARY_V3_PAGE_ROWS: usize = 64;
pub(crate) const PTG2_SERVING_BINARY_PAGE_FORMAT_VERSION: u8 = 4;
pub(crate) const PTG2_SERVING_BINARY_V3_GROUPED_FORMAT_VERSION: u8 = 2;
pub(crate) const PTG2_SERVING_BINARY_PRICE_ATOM_V3_ATTRIBUTE_COUNT: usize = 7;
#[cfg(test)]
pub(crate) const PTG2_SERVING_BINARY_V3_ATOM_COUNT_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_V3_ATOM_COUNT";
#[cfg(test)]
pub(crate) const PTG2_SERVING_BINARY_V3_ATOM_KEY_BITS_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_V3_ATOM_KEY_BITS";
pub(crate) const PTG2_SERVING_BINARY_BLOCK_BYTES_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_BLOCK_BYTES";
pub(crate) const PTG2_SERVING_BINARY_V3_PROVIDER_CODE_SORT_CHUNK_BYTES_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_V3_PROVIDER_CODE_SORT_CHUNK_BYTES";
pub(crate) const PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION";
pub(crate) const PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_LEVEL_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_LEVEL";
pub(crate) const PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_MIN_BYTES_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_MIN_BYTES";
pub(crate) const PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_MIN_SAVINGS_PCT_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_MIN_SAVINGS_PCT";
pub(crate) const DEFAULT_SERVING_BINARY_BLOCK_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const DEFAULT_SERVING_BINARY_V3_PROVIDER_CODE_SORT_CHUNK_BYTES: usize =
    128 * 1024 * 1024;
pub(crate) const DEFAULT_SERVING_BINARY_COMPRESSION_MIN_BYTES: usize = 128;
pub(crate) const DEFAULT_SERVING_BINARY_COMPRESSION_MIN_SAVINGS_PCT: f64 = 2.0;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ServingBinaryTargetCopyFormat {
    SharedBinary,
}

impl ServingBinaryTargetCopyFormat {
    pub(crate) fn label(self) -> &'static str {
        "postgres_binary_shared_blocks"
    }
}

pub(crate) fn serving_parse_global_id_binary(field: &[u8]) -> io::Result<[u8; GLOBAL_ID_BYTES]> {
    if field.len() != GLOBAL_ID_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PostgreSQL binary COPY 128-bit id must contain {GLOBAL_ID_BYTES} bytes, got {}",
                field.len()
            ),
        ));
    }
    let mut out = [0u8; GLOBAL_ID_BYTES];
    out.copy_from_slice(field);
    Ok(out)
}

pub(crate) fn read_exact_optional<R: Read>(reader: &mut R, buffer: &mut [u8]) -> io::Result<bool> {
    let mut offset = 0usize;
    while offset < buffer.len() {
        match reader.read(&mut buffer[offset..])? {
            0 if offset == 0 => return Ok(false),
            0 => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected EOF inside PostgreSQL binary COPY stream",
                ));
            }
            read_bytes => offset += read_bytes,
        }
    }
    Ok(true)
}

fn read_i16_be<R: Read>(reader: &mut R) -> io::Result<Option<i16>> {
    let mut buffer = [0u8; 2];
    if !read_exact_optional(reader, &mut buffer)? {
        return Ok(None);
    }
    Ok(Some(i16::from_be_bytes(buffer)))
}

pub(crate) fn read_i32_be<R: Read>(reader: &mut R) -> io::Result<i32> {
    let mut buffer = [0u8; 4];
    reader.read_exact(&mut buffer)?;
    Ok(i32::from_be_bytes(buffer))
}

pub(crate) fn read_pg_binary_copy_header<R: Read>(reader: &mut R) -> io::Result<()> {
    let mut signature = [0u8; 11];
    reader.read_exact(&mut signature)?;
    if &signature != b"PGCOPY\n\xff\r\n\0" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary COPY stream has an invalid header",
        ));
    }
    let _flags = read_i32_be(reader)?;
    let extension_length = read_i32_be(reader)?;
    if extension_length < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary COPY stream has a negative extension length",
        ));
    }
    if extension_length > 0 {
        let mut extension = vec![0u8; extension_length as usize];
        reader.read_exact(&mut extension)?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn pg_binary_i32(field: &[u8], name: &str) -> io::Result<i32> {
    if field.len() != 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PostgreSQL binary COPY field {name} must be int4, got {} bytes",
                field.len()
            ),
        ));
    }
    let mut buffer = [0u8; 4];
    buffer.copy_from_slice(field);
    Ok(i32::from_be_bytes(buffer))
}

pub(crate) fn pg_binary_u64(field: &[u8], name: &str) -> io::Result<u64> {
    match field.len() {
        4 => {
            let mut buffer = [0u8; 4];
            buffer.copy_from_slice(field);
            let value = i32::from_be_bytes(buffer);
            if value < 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("PostgreSQL binary COPY field {name} cannot be negative"),
                ));
            }
            Ok(value as u64)
        }
        8 => {
            let mut buffer = [0u8; 8];
            buffer.copy_from_slice(field);
            let value = i64::from_be_bytes(buffer);
            if value < 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("PostgreSQL binary COPY field {name} cannot be negative"),
                ));
            }
            Ok(value as u64)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PostgreSQL binary COPY field {name} must be int4 or int8, got {} bytes",
                field.len()
            ),
        )),
    }
}

fn read_pg_binary_nullable_field<R: Read>(reader: &mut R) -> io::Result<Option<Vec<u8>>> {
    let field_length = read_i32_be(reader)?;
    if field_length == -1 {
        return Ok(None);
    }
    if field_length < -1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary COPY field has invalid length {field_length}"),
        ));
    }
    let mut field = vec![0u8; field_length as usize];
    reader.read_exact(&mut field)?;
    Ok(Some(field))
}

pub(crate) fn read_pg_binary_copy_row<R: Read>(
    reader: &mut R,
    expected_field_count: i16,
    label: &str,
) -> io::Result<Option<Vec<Option<Vec<u8>>>>> {
    let field_count = read_i16_be(reader)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("{label} PostgreSQL binary COPY stream is missing its trailer"),
        )
    })?;
    if field_count == -1 {
        return Ok(None);
    }
    if field_count != expected_field_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{label} PostgreSQL binary COPY row must have {expected_field_count} fields, got {field_count}"
            ),
        ));
    }
    (0..field_count)
        .map(|_| read_pg_binary_nullable_field(reader))
        .collect::<io::Result<Vec<_>>>()
        .map(Some)
}

pub(crate) fn required_pg_binary_field<'a>(
    fields: &'a [Option<Vec<u8>>],
    index: usize,
    name: &str,
) -> io::Result<&'a [u8]> {
    fields.get(index).and_then(Option::as_deref).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary COPY field {name} cannot be NULL"),
        )
    })
}

pub(crate) fn pg_binary_nonnegative_i64(field: &[u8], name: &str) -> io::Result<i64> {
    let value = pg_binary_u64(field, name)?;
    i64::try_from(value).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary COPY field {name} exceeds i64"),
        )
    })
}

pub(crate) fn pg_binary_nonnegative_int8(field: &[u8], name: &str) -> io::Result<u64> {
    if field.len() != 8 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PostgreSQL binary COPY field {name} must be int8, got {} bytes",
                field.len()
            ),
        ));
    }
    let value = i64::from_be_bytes(field.try_into().map_err(to_io_error)?);
    if value < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary COPY field {name} cannot be negative"),
        ));
    }
    Ok(value as u64)
}

#[cfg(test)]
pub(crate) fn pg_binary_nonnegative_i32(field: &[u8], name: &str) -> io::Result<i32> {
    let value = pg_binary_nonnegative_i64(field, name)?;
    i32::try_from(value).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary COPY field {name} exceeds i32"),
        )
    })
}

pub(crate) fn pg_binary_optional_nonnegative_i64(
    field: Option<&[u8]>,
    name: &str,
) -> io::Result<Option<i64>> {
    field
        .map(|value| pg_binary_nonnegative_i64(value, name))
        .transpose()
}

pub(crate) fn decimal_text_field(field: &[u8]) -> Option<&str> {
    let text = std::str::from_utf8(field).ok()?;
    let unsigned = text
        .strip_prefix('-')
        .or_else(|| text.strip_prefix('+'))
        .unwrap_or(text);
    if unsigned.is_empty() {
        return None;
    }
    let mut decimal_points = 0usize;
    let mut digit_count = 0usize;
    for byte in unsigned.bytes() {
        if byte == b'.' {
            decimal_points += 1;
        } else if byte.is_ascii_digit() {
            digit_count += 1;
        } else {
            return None;
        }
    }
    (decimal_points <= 1 && digit_count > 0).then_some(text)
}

pub(crate) fn pg_binary_numeric_text(field: &[u8]) -> io::Result<String> {
    const NUMERIC_POS: u16 = 0x0000;
    const NUMERIC_NEG: u16 = 0x4000;

    if field.len() < 8 || !field.len().is_multiple_of(2) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary numeric field has an invalid byte count",
        ));
    }
    let read_i16 = |offset: usize| i16::from_be_bytes([field[offset], field[offset + 1]]);
    let digit_count = read_i16(0);
    let weight = read_i16(2);
    let sign = u16::from_be_bytes([field[4], field[5]]);
    let display_scale = read_i16(6);
    if digit_count < 0 || display_scale < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary numeric field has negative metadata",
        ));
    }
    let digit_count = digit_count as usize;
    let expected_bytes = digit_count
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(8))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PostgreSQL binary numeric field length overflows usize",
            )
        })?;
    if field.len() != expected_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary numeric digit count does not match its byte count",
        ));
    }
    if !matches!(sign, NUMERIC_POS | NUMERIC_NEG) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary negotiated_rate must be a finite numeric value",
        ));
    }
    let mut digits = Vec::with_capacity(digit_count);
    for digit_bytes in field[8..].as_chunks::<2>().0 {
        let digit = u16::from_be_bytes(*digit_bytes);
        if digit > 9999 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PostgreSQL binary numeric digit exceeds base 10000",
            ));
        }
        digits.push(digit);
    }
    if digits
        .first()
        .is_some_and(|digit| *digit == 0 && digit_count > 0)
        || digits
            .last()
            .is_some_and(|digit| *digit == 0 && digit_count > 0)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary numeric field has non-canonical zero groups",
        ));
    }

    let nonzero = digits.iter().any(|digit| *digit != 0);
    let mut text = String::new();
    if sign == NUMERIC_NEG && nonzero {
        text.push('-');
    }
    if weight < 0 {
        text.push('0');
    } else {
        for group_power in (0..=i32::from(weight)).rev() {
            let digit_index = i32::from(weight) - group_power;
            let digit = usize::try_from(digit_index)
                .ok()
                .and_then(|index| digits.get(index))
                .copied()
                .unwrap_or(0);
            if group_power == i32::from(weight) {
                text.push_str(&digit.to_string());
            } else {
                text.push_str(&format!("{digit:04}"));
            }
        }
    }

    let display_scale = display_scale as usize;
    if display_scale > 0 {
        text.push('.');
        let fractional_groups = display_scale.div_ceil(4);
        let mut fractional = String::with_capacity(fractional_groups.saturating_mul(4));
        for group_offset in 1..=fractional_groups {
            let digit_index = i32::from(weight) + group_offset as i32;
            let digit = usize::try_from(digit_index)
                .ok()
                .and_then(|index| digits.get(index))
                .copied()
                .unwrap_or(0);
            fractional.push_str(&format!("{digit:04}"));
        }
        text.push_str(&fractional[..display_scale]);
    }
    Ok(text)
}

pub(crate) fn pg_binary_negotiated_rate(field: &[u8]) -> io::Result<String> {
    if let Some(text) = decimal_text_field(field) {
        return Ok(text.to_owned());
    }
    pg_binary_numeric_text(field)
}
