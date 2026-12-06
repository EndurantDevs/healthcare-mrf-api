// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Streaming RFC 8259 validator for retained UHC formulary drug JSON arrays.

use std::collections::HashSet;
use std::io::Read;
use struson::reader::{
    DuplicateNameDetection, JsonReader, JsonStreamReader, ReaderSettings, ValueType,
};

const MAX_PYTHON_INT_DIGITS: usize = 4_300;
const MAX_DECIMAL_EMAX: i128 = 999_999_999_999_999_999;
const MIN_DECIMAL_ETINY: i128 = -1_999_999_999_999_999_997;
const SURROGATE_PREFIXES: [[u8; 4]; 6] = [
    *b"\\ud8", *b"\\ud9", *b"\\uda", *b"\\udb", *b"\\udc", *b"\\udd",
];
const SURROGATE_EXTRA_PREFIXES: [[u8; 4]; 2] = [*b"\\ude", *b"\\udf"];

#[derive(Clone, Copy)]
pub struct UhcJsonLimits {
    pub max_nesting_depth: usize,
    pub max_record_bytes: usize,
    pub max_scalar_bytes: usize,
}

pub fn chunk_has_surrogate_escape(overlap: &[u8], chunk: &[u8]) -> (bool, Vec<u8>) {
    let mut combined = Vec::with_capacity(overlap.len() + chunk.len());
    combined.extend(overlap.iter().map(u8::to_ascii_lowercase));
    combined.extend(chunk.iter().map(u8::to_ascii_lowercase));
    let found = combined.windows(4).any(|window| {
        SURROGATE_PREFIXES.iter().any(|prefix| window == prefix)
            || SURROGATE_EXTRA_PREFIXES
                .iter()
                .any(|prefix| window == prefix)
    });
    let tail_start = combined.len().saturating_sub(3);
    (found, combined[tail_start..].to_vec())
}

fn decimal_display_byte_len(raw: &str) -> Result<usize, &'static str> {
    let (is_neg, unsigned) = match raw.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, raw),
    };
    let (mantissa, exp_part) = match unsigned.find(['e', 'E']) {
        Some(idx) => (&unsigned[..idx], Some(&unsigned[idx + 1..])),
        None => (unsigned, None),
    };
    let raw_exp: i128 = match exp_part {
        Some(exp_str) => exp_str
            .parse::<i128>()
            .map_err(|_| "JSON scalar is invalid")?,
        None => 0,
    };
    let (int_part, frac_part) = match mantissa.find('.') {
        Some(dot_idx) => (&mantissa[..dot_idx], &mantissa[dot_idx + 1..]),
        None => (mantissa, ""),
    };
    let mut sig_len = 0usize;
    let mut seen_nonzero = false;
    for byte in int_part.bytes().chain(frac_part.bytes()) {
        if !byte.is_ascii_digit() {
            return Err("JSON scalar is invalid");
        }
        if byte != b'0' {
            seen_nonzero = true;
        }
        if seen_nonzero {
            sig_len += 1;
        }
    }
    let coeff_digits = sig_len.max(1);
    if (coeff_digits as i128) > MAX_DECIMAL_EMAX {
        return Err("JSON scalar is invalid");
    }
    let scale = raw_exp
        .checked_sub(frac_part.len() as i128)
        .ok_or("JSON scalar is invalid")?;
    let adjusted = scale
        .checked_add((coeff_digits as i128) - 1)
        .ok_or("JSON scalar is invalid")?;
    if adjusted > MAX_DECIMAL_EMAX || scale < MIN_DECIMAL_ETINY {
        return Err("JSON scalar is invalid");
    }
    let sign_len = usize::from(is_neg);
    if scale <= 0 && adjusted >= -6 {
        if scale == 0 {
            return Ok(sign_len + coeff_digits);
        }
        if adjusted >= 0 {
            return Ok(sign_len + coeff_digits + 1);
        }
        let leading_zeros = (-1 - adjusted) as usize;
        return Ok(sign_len + 2 + leading_zeros + coeff_digits);
    }
    let mantissa_len = if coeff_digits == 1 {
        1
    } else {
        coeff_digits + 1
    };
    let exp_digits = adjusted.unsigned_abs().to_string().len();
    Ok(sign_len + mantissa_len + 2 + exp_digits)
}

pub fn number_event_bytes(raw: &str) -> Result<usize, &'static str> {
    if !raw.contains(['.', 'e', 'E']) {
        let digits = raw.strip_prefix('-').unwrap_or(raw);
        if digits.is_empty() || digits.len() > MAX_PYTHON_INT_DIGITS {
            return Err("JSON scalar is invalid");
        }
        let is_zero = digits.bytes().all(|b| b == b'0');
        let rendered_len = if is_zero { 1 } else { raw.len() };
        return Ok(rendered_len + 1);
    }
    Ok(decimal_display_byte_len(raw)? + 1)
}

struct ValidationContext {
    limits: UhcJsonLimits,
    event_index: usize,
    item_byte_count: usize,
}

impl ValidationContext {
    fn tick<F: FnMut() -> Result<(), ()>>(&mut self, check: &mut F) -> Result<(), &'static str> {
        if self.event_index > 0 && self.event_index.is_multiple_of(1_024) {
            check().map_err(|()| "cancelled")?;
        }
        self.event_index += 1;
        Ok(())
    }

    fn add_bytes(&mut self, delta: usize) -> Result<(), &'static str> {
        self.item_byte_count = self
            .item_byte_count
            .checked_add(delta)
            .ok_or("JSON record is too large")?;
        if self.item_byte_count > self.limits.max_record_bytes {
            return Err("JSON record is too large");
        }
        Ok(())
    }
}

fn read_bounded_string<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    max_scalar_bytes: usize,
) -> Result<usize, &'static str> {
    let mut str_reader = json_reader
        .next_string_reader()
        .map_err(|_| "UHC drug JSON structure is invalid")?;
    let mut total_bytes = 0usize;
    let mut scratch = [0u8; 8192];
    loop {
        let read_count = str_reader
            .read(&mut scratch)
            .map_err(|_| "UHC drug JSON structure is invalid")?;
        if read_count == 0 {
            break;
        }
        total_bytes += read_count;
        if total_bytes > max_scalar_bytes {
            return Err("JSON scalar is too large");
        }
    }
    Ok(total_bytes)
}

enum ContainerFrame {
    Object(HashSet<Box<str>>),
    Array,
}

fn validate_item_object<R: Read, F: FnMut() -> Result<(), ()>>(
    json_reader: &mut JsonStreamReader<R>,
    ctx: &mut ValidationContext,
    cancel_check: &mut F,
) -> Result<(), &'static str> {
    json_reader
        .begin_object()
        .map_err(|_| "UHC drug JSON structure is invalid")?;
    ctx.item_byte_count = 1;
    if ctx.item_byte_count > ctx.limits.max_record_bytes {
        return Err("JSON record is too large");
    }
    let mut stack: Vec<ContainerFrame> = vec![ContainerFrame::Object(HashSet::new())];
    while let Some(top) = stack.last_mut() {
        let has_next = json_reader
            .has_next()
            .map_err(|_| "UHC drug JSON structure is invalid")?;
        if !has_next {
            ctx.tick(cancel_check)?;
            ctx.add_bytes(1)?;
            match stack.pop() {
                Some(ContainerFrame::Object(_)) => json_reader
                    .end_object()
                    .map_err(|_| "UHC drug JSON structure is invalid")?,
                Some(ContainerFrame::Array) => json_reader
                    .end_array()
                    .map_err(|_| "UHC drug JSON structure is invalid")?,
                None => unreachable!(),
            }
            continue;
        }
        if let ContainerFrame::Object(keys) = top {
            ctx.tick(cancel_check)?;
            let key = json_reader
                .next_name_owned()
                .map_err(|_| "UHC drug JSON structure is invalid")?;
            if key.len() > ctx.limits.max_scalar_bytes {
                return Err("JSON scalar is too large");
            }
            ctx.add_bytes(key.len() + 2)?;
            if !keys.insert(key.into_boxed_str()) {
                return Err("duplicate JSON key is invalid");
            }
        }
        ctx.tick(cancel_check)?;
        let value_type = json_reader
            .peek()
            .map_err(|_| "UHC drug JSON structure is invalid")?;
        match value_type {
            ValueType::Object => {
                json_reader
                    .begin_object()
                    .map_err(|_| "UHC drug JSON structure is invalid")?;
                ctx.add_bytes(1)?;
                stack.push(ContainerFrame::Object(HashSet::new()));
                if stack.len() + 1 > ctx.limits.max_nesting_depth {
                    return Err("JSON nesting is invalid");
                }
            }
            ValueType::Array => {
                json_reader
                    .begin_array()
                    .map_err(|_| "UHC drug JSON structure is invalid")?;
                ctx.add_bytes(1)?;
                stack.push(ContainerFrame::Array);
                if stack.len() + 1 > ctx.limits.max_nesting_depth {
                    return Err("JSON nesting is invalid");
                }
            }
            ValueType::String => {
                let str_bytes = read_bounded_string(json_reader, ctx.limits.max_scalar_bytes)?;
                ctx.add_bytes(str_bytes + 2)?;
            }
            ValueType::Number => {
                let raw_num = json_reader
                    .next_number_as_str()
                    .map_err(|_| "UHC drug JSON structure is invalid")?;
                let num_bytes = number_event_bytes(raw_num)?;
                ctx.add_bytes(num_bytes)?;
            }
            ValueType::Boolean => {
                let flag = json_reader
                    .next_bool()
                    .map_err(|_| "UHC drug JSON structure is invalid")?;
                ctx.add_bytes(if flag { 5 } else { 6 })?;
            }
            ValueType::Null => {
                json_reader
                    .next_null()
                    .map_err(|_| "UHC drug JSON structure is invalid")?;
                ctx.add_bytes(5)?;
            }
        }
    }
    Ok(())
}

pub fn count_uhc_drug_reader_items<R: Read, F: FnMut() -> Result<(), ()>>(
    reader: R,
    limits: UhcJsonLimits,
    mut cancel_check: F,
) -> Result<usize, &'static str> {
    let settings = ReaderSettings {
        allow_empty_document: false,
        allow_comments: false,
        allow_trailing_comma: false,
        allow_multi_top_level_values: false,
        track_path: false,
        max_nesting_depth: Some(
            u32::try_from(limits.max_nesting_depth.saturating_add(4)).unwrap_or(u32::MAX),
        ),
        restrict_number_values: false,
        duplicate_name_detection: DuplicateNameDetection::Disabled,
    };
    let mut json_reader = JsonStreamReader::new_custom(reader, settings);
    json_reader
        .begin_array()
        .map_err(|_| "UHC drug JSON structure is invalid")?;
    let mut ctx = ValidationContext {
        limits,
        event_index: 0,
        item_byte_count: 0,
    };
    let mut item_count = 0usize;
    loop {
        let has_next = json_reader
            .has_next()
            .map_err(|_| "UHC drug JSON structure is invalid")?;
        if !has_next {
            ctx.tick(&mut cancel_check)?;
            json_reader
                .end_array()
                .map_err(|_| "UHC drug JSON structure is invalid")?;
            break;
        }
        ctx.tick(&mut cancel_check)?;
        let next_kind = json_reader
            .peek()
            .map_err(|_| "UHC drug JSON structure is invalid")?;
        if next_kind != ValueType::Object {
            return Err("array item is not an object");
        }
        item_count += 1;
        validate_item_object(&mut json_reader, &mut ctx, &mut cancel_check)?;
    }
    json_reader
        .consume_trailing_whitespace()
        .map_err(|_| "UHC drug JSON structure is invalid")?;
    if item_count == 0 {
        return Err("UHC drug JSON structure is invalid");
    }
    Ok(item_count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn validates_surrogate_pairs_duplicates_and_number_limits() {
        let default_limits = UhcJsonLimits {
            max_nesting_depth: 32,
            max_record_bytes: 67_108_864,
            max_scalar_bytes: 1_048_576,
        };
        let valid = br#"[{"nested":{"rows":[1,2]}},{"value":null},{"emoji":"\ud83d\ude00"}]"#;
        let count = count_uhc_drug_reader_items(Cursor::new(valid), default_limits, || Ok(()));
        assert_eq!(count, Ok(3));

        let lone_surrogate = br#"[{"value":"\ud800"}]"#;
        assert!(count_uhc_drug_reader_items(
            Cursor::new(lone_surrogate),
            default_limits,
            || Ok(())
        )
        .is_err());

        let dup = br#"[{"plans":[{"years":[2026],"years":[2027]}]}]"#;
        assert!(count_uhc_drug_reader_items(Cursor::new(dup), default_limits, || Ok(())).is_err());

        let huge_int = format!("[{{\"value\":{}}}]", "9".repeat(5_000));
        assert!(count_uhc_drug_reader_items(
            Cursor::new(huge_int.as_bytes()),
            default_limits,
            || Ok(())
        )
        .is_err());

        let huge_exp = br#"[{"value":1e999999999999999999999999}]"#;
        assert!(
            count_uhc_drug_reader_items(Cursor::new(huge_exp), default_limits, || Ok(())).is_err()
        );
    }
}
