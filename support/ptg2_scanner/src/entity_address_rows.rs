//! Bounded preparation of source address rows without changing database identity rules.

use rayon::prelude::*;

use crate::contact_canon::canonicalize_contact_number;
use crate::network_membership_codec::COPY_HEADER;

pub const CONTRACT: &str = "entity_address_rows.v1";
pub const MAX_ROWS: usize = 50_000;
pub const MAX_INPUT_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_COPY_BYTES: usize = 32 * 1024 * 1024;
const MAX_FIELD_BYTES: usize = 1024 * 1024;
const INPUT_WIDTH: i16 = 14;
const OUTPUT_WIDTH: i16 = 27;
const PARALLEL_ROW_THRESHOLD: usize = 2_048;
const PARALLEL_CHUNK_ROWS: usize = 1_024;

#[derive(Debug, PartialEq, Eq)]
pub struct PreparedRows {
    pub copy_bytes: Vec<u8>,
    pub row_count: usize,
}

type ParsedCopyRow<'a> = (&'a [u8], [Option<&'a str>; 13]);

fn parse_copy_rows<'a>(input: &'a [u8]) -> Result<Vec<ParsedCopyRow<'a>>, &'static str> {
    if input.len() > MAX_INPUT_BYTES {
        return Err("Address row input exceeds byte limit");
    }
    let mut reader = CopyReader { input, offset: 0 };
    if reader.take(COPY_HEADER.len())? != COPY_HEADER {
        return Err("Address row COPY header differs");
    }
    let mut parsed = Vec::with_capacity((input.len() / 128).clamp(16, MAX_ROWS));
    let mut previous_id = 0i64;
    loop {
        let width = i16::from_be_bytes(reader.take(2)?.try_into().unwrap());
        if width == -1 {
            if reader.offset != input.len() {
                return Err("Unexpected data after address row COPY trailer");
            }
            break;
        }
        if width != INPUT_WIDTH || parsed.len() == MAX_ROWS {
            return Err("Address row COPY width or row limit differs");
        }
        let ordinal = reader.field()?.ok_or("Address row ordinal is null")?;
        let row_id = i64::from_be_bytes(
            ordinal
                .try_into()
                .map_err(|_| "Address row ordinal is not a bigint")?,
        );
        if row_id <= previous_id {
            return Err("Address row ordinals must be positive and strictly increasing");
        }
        previous_id = row_id;
        let mut fields = [None; 13];
        for field in &mut fields {
            *field = reader
                .field()?
                .map(|bytes| {
                    let text =
                        std::str::from_utf8(bytes).map_err(|_| "Address row text is not UTF-8")?;
                    if memchr::memchr(0, bytes).is_some() {
                        return Err("Address row text contains a null byte");
                    }
                    Ok(text)
                })
                .transpose()?;
        }
        parsed.push((ordinal, fields));
    }
    Ok(parsed)
}

fn encode_copy_chunk(rows: &[ParsedCopyRow<'_>]) -> Result<Vec<u8>, &'static str> {
    let mut chunk = Vec::with_capacity(rows.len().saturating_mul(256).min(MAX_COPY_BYTES));
    let mut scratch = String::with_capacity(256);
    for &(ordinal, fields) in rows {
        chunk.extend_from_slice(&OUTPUT_WIDTH.to_be_bytes());
        append_field(&mut chunk, Some(ordinal))?;
        encode_prepared_fields(&mut chunk, &mut scratch, fields)?;
    }
    Ok(chunk)
}

/// The first field is a positive bigint ordinal; all remaining input fields are text.
pub fn prepare_entity_address_rows(input: &[u8]) -> Result<PreparedRows, &'static str> {
    let parsed = parse_copy_rows(input)?;
    let row_count = parsed.len();
    if row_count < PARALLEL_ROW_THRESHOLD {
        let mut output =
            Vec::with_capacity(input.len().saturating_mul(2).clamp(64, MAX_COPY_BYTES));
        output.extend_from_slice(COPY_HEADER);
        let mut scratch = String::with_capacity(256);
        for (ordinal, fields) in parsed {
            output.extend_from_slice(&OUTPUT_WIDTH.to_be_bytes());
            append_field(&mut output, Some(ordinal))?;
            encode_prepared_fields(&mut output, &mut scratch, fields)?;
        }
        output.extend_from_slice(&(-1i16).to_be_bytes());
        return Ok(PreparedRows {
            copy_bytes: output,
            row_count,
        });
    }
    let chunks: Vec<Vec<u8>> = parsed
        .par_chunks(PARALLEL_CHUNK_ROWS)
        .map(encode_copy_chunk)
        .collect::<Result<Vec<_>, _>>()?;
    let total_bytes = COPY_HEADER.len() + chunks.iter().map(Vec::len).sum::<usize>() + 2;
    if total_bytes > MAX_COPY_BYTES {
        return Err("Prepared address rows exceed byte limit");
    }
    let mut output = Vec::with_capacity(total_bytes);
    output.extend_from_slice(COPY_HEADER);
    for chunk in chunks {
        output.extend_from_slice(&chunk);
    }
    output.extend_from_slice(&(-1i16).to_be_bytes());
    Ok(PreparedRows {
        copy_bytes: output,
        row_count,
    })
}

struct CopyReader<'a> {
    input: &'a [u8],
    offset: usize,
}

impl<'a> CopyReader<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8], &'static str> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or("Address row COPY length overflow")?;
        let value = self
            .input
            .get(self.offset..end)
            .ok_or("Address row COPY is truncated")?;
        self.offset = end;
        Ok(value)
    }

    fn field(&mut self) -> Result<Option<&'a [u8]>, &'static str> {
        let length = i32::from_be_bytes(self.take(4)?.try_into().unwrap());
        if length == -1 {
            return Ok(None);
        }
        if length < 0 || length as usize > MAX_FIELD_BYTES {
            return Err("Address row COPY field length differs");
        }
        self.take(length as usize).map(Some)
    }
}

fn append_field(output: &mut Vec<u8>, value: Option<&[u8]>) -> Result<(), &'static str> {
    let bytes = value.unwrap_or_default();
    if output.len() + 4 + bytes.len() + 2 > MAX_COPY_BYTES {
        return Err("Prepared address rows exceed byte limit");
    }
    let length = value.map_or(-1, |value| value.len() as i32);
    output.extend_from_slice(&length.to_be_bytes());
    output.extend_from_slice(bytes);
    Ok(())
}

#[cfg(test)]
struct PreparedFields {
    text: Vec<Option<String>>,
    case_safe: bool,
    contact_safe: bool,
}

pub(crate) fn trim_slice(value: Option<&str>) -> Option<&str> {
    value
        .map(|value| value.trim_matches(' '))
        .filter(|value| !value.is_empty())
}

pub(crate) fn nullish_slice(value: Option<&str>) -> Option<&str> {
    trim_slice(value).filter(|value| {
        !(value.eq_ignore_ascii_case("null")
            || value.eq_ignore_ascii_case("none")
            || value.eq_ignore_ascii_case("undefined"))
    })
}

/// Match PostgreSQL libc `towlower`: non-contextual 1-to-1 per-character lowercasing.
#[inline]
pub(crate) fn pg_lower_char(ch: char) -> char {
    if ch == '\u{0130}' {
        return 'i';
    }
    let mut lower = ch.to_lowercase();
    if lower.len() == 1 {
        lower.next().unwrap_or(ch)
    } else {
        ch
    }
}

/// Match PostgreSQL libc `towupper`: 1-to-1 simple uppercase (multi-char expansions stay unchanged).
#[inline]
pub(crate) fn pg_upper_char(ch: char) -> char {
    let mut upper = ch.to_uppercase();
    if upper.len() == 1 {
        upper.next().unwrap_or(ch)
    } else {
        ch
    }
}

fn is_default_us_country_with_locale(country: Option<&str>, unicode_case: bool) -> bool {
    let mut country_letters = [0u8; 24];
    let mut len = 0usize;
    let raw = country.unwrap_or_default();
    if unicode_case {
        for ch in raw.chars().map(pg_upper_char) {
            if ch.is_ascii_uppercase() {
                if len == country_letters.len() {
                    return false;
                }
                country_letters[len] = ch as u8;
                len += 1;
            }
        }
    } else {
        for byte in raw.bytes() {
            if byte.is_ascii_alphabetic() {
                if len == country_letters.len() {
                    return false;
                }
                country_letters[len] = byte.to_ascii_uppercase();
                len += 1;
            }
        }
    }
    matches!(
        &country_letters[..len],
        b"" | b"US" | b"USA" | b"UNITEDSTATES" | b"UNITEDSTATESOFAMERICA"
    )
}

fn is_default_us_country(country: Option<&str>) -> bool {
    is_default_us_country_with_locale(country, false)
}

fn append_contact_fields(
    output: &mut Vec<u8>,
    scratch: &mut String,
    raw: Option<&str>,
    country_kind: &'static str,
) -> Result<(), &'static str> {
    let raw = raw.unwrap_or_default();
    let (main, extension) = split_sql_extension(raw);
    scratch.clear();
    if main.trim_matches(' ').starts_with('+') {
        scratch.push('+');
    }
    for byte in main.bytes() {
        if byte.is_ascii_digit() {
            scratch.push(byte as char);
        }
    }
    let canonical = canonicalize_contact_number(Some(scratch.as_str()), Some(country_kind));
    append_field(output, canonical.number.as_deref().map(str::as_bytes))?;
    append_field(output, extension.map(str::as_bytes))
}

fn append_alnum_norm_field(
    output: &mut Vec<u8>,
    scratch: &mut String,
    case_safe: bool,
    value: Option<&str>,
) -> Result<(), &'static str> {
    if !case_safe {
        return append_field(output, None);
    }
    scratch.clear();
    for byte in value.unwrap_or_default().bytes() {
        if byte.is_ascii_alphanumeric() {
            scratch.push(byte.to_ascii_lowercase() as char);
        }
    }
    append_field(output, (!scratch.is_empty()).then_some(scratch.as_bytes()))
}

fn append_upper_norm_field(
    output: &mut Vec<u8>,
    scratch: &mut String,
    case_safe: bool,
    trimmed: Option<&str>,
) -> Result<(), &'static str> {
    if !case_safe {
        return append_field(output, None);
    }
    let Some(trimmed) = trimmed else {
        return append_field(output, None);
    };
    scratch.clear();
    for byte in trimmed.bytes() {
        scratch.push(byte.to_ascii_uppercase() as char);
    }
    append_field(output, Some(scratch.as_bytes()))
}

fn append_digits_field(
    output: &mut Vec<u8>,
    scratch: &mut String,
    value: Option<&str>,
    limit: usize,
) -> Result<(), &'static str> {
    scratch.clear();
    for byte in value.unwrap_or_default().bytes() {
        if byte.is_ascii_digit() {
            scratch.push(byte as char);
            if scratch.len() == limit {
                break;
            }
        }
    }
    append_field(output, (!scratch.is_empty()).then_some(scratch.as_bytes()))
}

fn encode_prepared_fields(
    output: &mut Vec<u8>,
    scratch: &mut String,
    fields: [Option<&str>; 13],
) -> Result<(), &'static str> {
    let case_safe = [4, 5, 6, 7, 9]
        .iter()
        .all(|index| fields[*index].is_none_or(str::is_ascii));
    let contact_safe = [9, 10, 11]
        .iter()
        .all(|index| fields[*index].is_none_or(str::is_ascii));

    let first_line = trim_slice(fields[4]);
    let second_line = trim_slice(fields[5]);
    let city_name = trim_slice(fields[6]);
    let state_name = trim_slice(fields[7]);
    let postal_code = trim_slice(fields[8]);
    let country_code = trim_slice(fields[9]).unwrap_or("US");
    let telephone_number = nullish_slice(fields[10]);
    let fax_number = nullish_slice(fields[11]);

    append_field(output, trim_slice(fields[0]).map(str::as_bytes))?;
    append_field(output, trim_slice(fields[1]).map(str::as_bytes))?;
    append_field(
        output,
        Some(trim_slice(fields[2]).unwrap_or("primary").as_bytes()),
    )?;
    append_field(output, trim_slice(fields[3]).map(str::as_bytes))?;
    append_field(output, first_line.map(str::as_bytes))?;
    append_field(output, second_line.map(str::as_bytes))?;
    append_field(output, city_name.map(str::as_bytes))?;
    append_field(output, state_name.map(str::as_bytes))?;
    append_field(output, postal_code.map(str::as_bytes))?;
    append_field(output, Some(country_code.as_bytes()))?;
    append_field(output, telephone_number.map(str::as_bytes))?;
    append_field(output, fax_number.map(str::as_bytes))?;
    append_field(output, trim_slice(fields[12]).map(str::as_bytes))?;

    if contact_safe {
        let country_kind = if is_default_us_country(fields[9]) {
            "US"
        } else {
            "other"
        };
        append_contact_fields(output, scratch, fields[10], country_kind)?;
        append_contact_fields(output, scratch, fields[11], country_kind)?;
    } else {
        for _ in 0..4 {
            append_field(output, None)?;
        }
    }

    append_alnum_norm_field(output, scratch, case_safe, first_line)?;
    append_alnum_norm_field(output, scratch, case_safe, second_line)?;
    append_alnum_norm_field(output, scratch, case_safe, city_name)?;
    append_upper_norm_field(output, scratch, case_safe, state_name)?;
    append_digits_field(output, scratch, postal_code, 5)?;
    append_upper_norm_field(output, scratch, case_safe, Some(country_code))?;
    append_digits_field(output, scratch, telephone_number, usize::MAX)?;

    append_field(output, Some(&[u8::from(case_safe)]))?;
    append_field(output, Some(&[u8::from(contact_safe)]))
}

#[derive(Debug, PartialEq, Eq)]
pub struct AddressGroupFields {
    pub street_key: String,
    pub line1_norm: Option<String>,
    pub line2_norm: Option<String>,
    pub city_norm: Option<String>,
    pub state_code: Option<String>,
    pub zip5: Option<String>,
    pub country_norm: Option<String>,
    pub keyable: bool,
}

pub(crate) fn prepare_address_group_fields(fields: [Option<&str>; 6]) -> AddressGroupFields {
    prepare_address_group_fields_with_locale(fields, true)
}

pub(crate) fn prepare_address_group_fields_with_locale(
    fields: [Option<&str>; 6],
    unicode_locale: bool,
) -> AddressGroupFields {
    let [first, second, city, state, postal, country] = fields;
    let zip5 = digits(postal, 5);
    AddressGroupFields {
        street_key: street_soft_norm(first),
        line1_norm: alnum_norm_with_locale(first, unicode_locale),
        line2_norm: alnum_norm_with_locale(second, unicode_locale),
        city_norm: alnum_norm_with_locale(city, unicode_locale),
        state_code: upper_norm_with_locale(state, unicode_locale),
        keyable: source_keyable_with_locale(fields, zip5.as_deref(), unicode_locale),
        zip5,
        country_norm: upper_norm_with_locale(country, unicode_locale),
    }
}

fn source_keyable_with_locale(
    fields: [Option<&str>; 6],
    zip5: Option<&str>,
    unicode_locale: bool,
) -> bool {
    let state = fields[3];
    trim_text(state).is_some()
        && !matches!(
            letters_upper_with_locale(state, unicode_locale).as_str(),
            "NULL" | "NONE" | "NA" | "NAN" | "UN" | "UNKNOWN" | "UNSPECIFIED" | "XX" | "ZZ"
        )
        && zip5.is_some_and(|zip| !matches!(zip, "00000" | "99999"))
        && matches!(
            letters_upper_with_locale(fields[5], unicode_locale).as_str(),
            "" | "US" | "USA" | "UNITEDSTATES" | "UNITEDSTATESOFAMERICA"
        )
        && (source_text_present_with_locale(fields[0], unicode_locale)
            || source_text_present_with_locale(fields[2], unicode_locale))
}

fn source_text_present_with_locale(value: Option<&str>, unicode_locale: bool) -> bool {
    // SQL permits a nonempty raw value even when punctuation leaves its token empty.
    trim_text(value).is_some()
        && !matches!(
            alnum_norm_with_locale(value, unicode_locale).as_deref(),
            Some("null" | "none" | "na" | "nan" | "unknown" | "unspecified")
        )
}

fn letters_upper_with_locale(value: Option<&str>, unicode_case: bool) -> String {
    let raw = value.unwrap_or_default();
    if unicode_case {
        raw.chars()
            .map(pg_upper_char)
            .filter(char::is_ascii_uppercase)
            .collect()
    } else {
        raw.chars()
            .filter(char::is_ascii_alphabetic)
            .map(|ch| ch.to_ascii_uppercase())
            .collect()
    }
}

fn street_soft_norm(value: Option<&str>) -> String {
    let lowered = value.unwrap_or_default().to_lowercase();
    let mut normalized = String::new();
    // SQL word boundaries include Unicode alphanumerics and underscores before final ASCII stripping.
    for word in lowered.split(|ch: char| !ch.is_alphanumeric() && ch != '_') {
        let word = match word {
            "west" => "w",
            "east" => "e",
            "north" => "n",
            "south" => "s",
            "street" => "st",
            "avenue" => "ave",
            "road" => "rd",
            "boulevard" => "blvd",
            "drive" => "dr",
            "lane" => "ln",
            "highway" => "hwy",
            _ => word,
        };
        normalized.extend(word.chars().filter(char::is_ascii_alphanumeric));
    }
    normalized
}

#[cfg(test)]
fn prepare_fields(fields: [Option<&str>; 13]) -> PreparedFields {
    let case_safe = [4, 5, 6, 7, 9]
        .iter()
        .all(|index| fields[*index].is_none_or(str::is_ascii));
    let contact_safe = [9, 10, 11]
        .iter()
        .all(|index| fields[*index].is_none_or(str::is_ascii));
    let mut text = fields.map(trim_text).to_vec();
    text[2].get_or_insert_with(|| "primary".to_owned());
    text[9].get_or_insert_with(|| "US".to_owned());
    text[10] = nullish_text(fields[10]);
    text[11] = nullish_text(fields[11]);
    let contacts = if contact_safe {
        let phone = prepare_contact(fields[10], fields[9]);
        let fax = prepare_contact(fields[11], fields[9]);
        [phone.0, phone.1, fax.0, fax.1]
    } else {
        [None, None, None, None]
    };
    let normalization = [
        case_safe.then(|| alnum_norm(text[4].as_deref())).flatten(),
        case_safe.then(|| alnum_norm(text[5].as_deref())).flatten(),
        case_safe.then(|| alnum_norm(text[6].as_deref())).flatten(),
        case_safe.then(|| upper_norm(text[7].as_deref())).flatten(),
        digits(text[8].as_deref(), 5),
        case_safe.then(|| upper_norm(text[9].as_deref())).flatten(),
        digits(text[10].as_deref(), usize::MAX),
    ];
    text.extend(contacts);
    text.extend(normalization);
    PreparedFields {
        text,
        case_safe,
        contact_safe,
    }
}

fn trim_text(value: Option<&str>) -> Option<String> {
    trim_slice(value).map(str::to_owned)
}

#[cfg(test)]
fn nullish_text(value: Option<&str>) -> Option<String> {
    nullish_slice(value).map(str::to_owned)
}

#[cfg(test)]
fn alnum_norm(value: Option<&str>) -> Option<String> {
    alnum_norm_with_locale(value, true)
}

fn alnum_norm_with_locale(value: Option<&str>, unicode_case: bool) -> Option<String> {
    let raw = value.unwrap_or_default();
    let normalized: String = if unicode_case {
        raw.chars()
            .map(pg_lower_char)
            .filter(char::is_ascii_alphanumeric)
            .collect()
    } else {
        raw.bytes()
            .filter(u8::is_ascii_alphanumeric)
            .map(|b| b.to_ascii_lowercase() as char)
            .collect()
    };
    (!normalized.is_empty()).then_some(normalized)
}

#[cfg(test)]
fn upper_norm(value: Option<&str>) -> Option<String> {
    upper_norm_with_locale(value, true)
}

fn upper_norm_with_locale(value: Option<&str>, unicode_case: bool) -> Option<String> {
    trim_slice(value).map(|s| {
        if unicode_case {
            s.chars().map(pg_upper_char).collect()
        } else {
            s.to_ascii_uppercase()
        }
    })
}

fn digits(value: Option<&str>, limit: usize) -> Option<String> {
    let normalized: String = value
        .unwrap_or_default()
        .chars()
        .filter(char::is_ascii_digit)
        .take(limit)
        .collect();
    (!normalized.is_empty()).then_some(normalized)
}

#[cfg(test)]
pub(crate) fn prepare_contact(
    raw: Option<&str>,
    country: Option<&str>,
) -> (Option<String>, Option<String>) {
    prepare_contact_with_locale(raw, country, false, false)
}

pub(crate) fn prepare_contact_with_locale(
    raw: Option<&str>,
    country: Option<&str>,
    unicode_space: bool,
    unicode_case: bool,
) -> (Option<String>, Option<String>) {
    let raw = raw.unwrap_or_default();
    let (main, extension) = split_sql_extension_with_locale(raw, unicode_space);
    let default_us = is_default_us_country_with_locale(country, unicode_case);
    let mut number = String::new();
    if main.trim_matches(' ').starts_with('+') {
        number.push('+');
    }
    number.extend(main.chars().filter(char::is_ascii_digit));
    // The shared primitive receives the SQL-compatible prefix and country classification.
    let canonical =
        canonicalize_contact_number(Some(&number), Some(if default_us { "US" } else { "other" }));
    (canonical.number, extension.map(str::to_owned))
}

fn split_sql_extension(value: &str) -> (&str, Option<&str>) {
    split_sql_extension_with_locale(value, false)
}

fn split_sql_extension_with_locale(value: &str, unicode_locale: bool) -> (&str, Option<&str>) {
    let is_space = |ch: char| sql_pg_space(ch, unicode_locale);
    let end = value.trim_end_matches(is_space).len();
    let digits_start = value[..end]
        .trim_end_matches(|ch: char| ch.is_ascii_digit())
        .len();
    if !(1..=16).contains(&(end - digits_start)) {
        return (value, None);
    }
    let prefix = value[..digits_start].trim_end_matches(is_space);
    for marker in ["extension", "ext.", "ext", ";ext=", "#", "x"] {
        if prefix.len() >= marker.len() {
            let start = prefix.len() - marker.len();
            if prefix.is_char_boundary(start) && prefix[start..].eq_ignore_ascii_case(marker) {
                let main = prefix[..start].trim_end_matches(is_space);
                return (main, Some(&value[digits_start..end]));
            }
        }
    }
    (value, None)
}

fn sql_pg_space(ch: char, unicode_locale: bool) -> bool {
    matches!(ch, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c')
        || (unicode_locale
            && matches!(
                ch,
                '\u{1680}'
                    | '\u{2000}'..='\u{2006}'
                    | '\u{2008}'..='\u{200a}'
                    | '\u{2028}'
                    | '\u{2029}'
                    | '\u{205f}'
                    | '\u{3000}'
            ))
}

#[cfg(test)]
#[path = "entity_address_rows_tests.rs"]
mod tests;
