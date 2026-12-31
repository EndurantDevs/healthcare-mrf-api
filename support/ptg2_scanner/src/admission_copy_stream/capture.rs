// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Bounded JSON capture and number/ASCII canonicalization for admission COPY streams.

use crate::retained_fhir_capture::hash::write_string;
use std::collections::BTreeMap;
use std::io::Read;
use struson::reader::{JsonReader, JsonStreamReader, ValueType};

const CAPTURE_MAX_EVENTS: usize = 1024 * 1024;
const CAPTURE_MAX_ESTIMATED_BYTES: usize = 1024 * 1024;
const PYTHON_MAX_INT_DIGITS: usize = 4_300;

#[derive(Clone)]
pub(super) enum CapturedValue {
    Null,
    Bool(bool),
    Int(String),
    Float(f64),
    Str(String),
    Array(Vec<CapturedValue>),
    Object(Vec<(String, CapturedValue)>),
}

pub(super) struct CaptureBudget {
    pub allow_payload_numbers: bool,
    pub events: usize,
    pub estimated_bytes: usize,
}

impl CaptureBudget {
    pub fn new(allow_payload_numbers: bool) -> Self {
        Self {
            allow_payload_numbers,
            events: 0,
            estimated_bytes: 0,
        }
    }

    pub fn add(&mut self, bytes: usize) -> Result<(), &'static str> {
        self.events += 1;
        self.estimated_bytes = self
            .estimated_bytes
            .checked_add(bytes)
            .ok_or("provider_directory_admission_capture_unbounded")?;
        if self.events > CAPTURE_MAX_EVENTS || self.estimated_bytes > CAPTURE_MAX_ESTIMATED_BYTES {
            return Err("provider_directory_admission_capture_unbounded");
        }
        Ok(())
    }

    pub fn reset_event_bytes(&mut self) {
        self.estimated_bytes = 0;
    }

    pub fn add_bytes(&mut self, bytes: usize) -> Result<(), &'static str> {
        self.estimated_bytes = self
            .estimated_bytes
            .checked_add(bytes)
            .ok_or("provider_directory_admission_capture_unbounded")?;
        if self.estimated_bytes > CAPTURE_MAX_ESTIMATED_BYTES {
            return Err("provider_directory_admission_capture_unbounded");
        }
        Ok(())
    }
}

fn json_escaped_utf8_bytes_len(bytes: &[u8]) -> usize {
    let mut total = 0usize;
    for &byte in bytes {
        total += match byte {
            b'"' | b'\\' | 0x08 | 0x0c | b'\n' | b'\r' | b'\t' => 2,
            0x00..=0x1f => 6,
            _ => 1,
        };
    }
    total
}

fn read_captured_string<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    budget: &mut CaptureBudget,
) -> Result<String, &'static str> {
    budget.add(2)?;
    let mut string_reader = json_reader
        .next_string_reader()
        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
    let mut raw_bytes = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let read_len = string_reader
            .read(&mut chunk)
            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
        if read_len == 0 {
            break;
        }
        let escaped_len = json_escaped_utf8_bytes_len(&chunk[..read_len]);
        budget.add_bytes(escaped_len)?;
        raw_bytes.extend_from_slice(&chunk[..read_len]);
    }
    String::from_utf8(raw_bytes).map_err(|_| "provider_directory_admission_copy_parse_invalid")
}

fn skip_captured_string<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    budget: &mut CaptureBudget,
) -> Result<(), &'static str> {
    budget.reset_event_bytes();
    budget.add(2)?;
    let mut string_reader = json_reader
        .next_string_reader()
        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
    let mut chunk = [0u8; 4096];
    loop {
        let read_len = string_reader
            .read(&mut chunk)
            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
        if read_len == 0 {
            break;
        }
        let escaped_len = json_escaped_utf8_bytes_len(&chunk[..read_len]);
        budget.add_bytes(escaped_len)?;
    }
    Ok(())
}

pub(super) fn skip_captured_value<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    budget: &mut CaptureBudget,
) -> Result<(), &'static str> {
    enum SkipFrame {
        Array,
        Object,
    }
    let mut stack: Vec<SkipFrame> = Vec::new();
    loop {
        let kind = json_reader
            .peek()
            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
        match kind {
            ValueType::Null => {
                json_reader
                    .next_null()
                    .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                budget.reset_event_bytes();
                budget.add(4)?;
            }
            ValueType::Boolean => {
                let flag = json_reader
                    .next_bool()
                    .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                budget.reset_event_bytes();
                budget.add(if flag { 4 } else { 5 })?;
            }
            ValueType::Number => {
                let raw = json_reader
                    .next_number_as_str()
                    .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                let (_val, len) = normalize_decimal_number(raw, budget.allow_payload_numbers)?;
                budget.reset_event_bytes();
                budget.add(len)?;
            }
            ValueType::String => {
                skip_captured_string(json_reader, budget)?;
            }
            ValueType::Array => {
                json_reader
                    .begin_array()
                    .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                budget.reset_event_bytes();
                budget.add(1)?;
                stack.push(SkipFrame::Array);
            }
            ValueType::Object => {
                json_reader
                    .begin_object()
                    .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                budget.reset_event_bytes();
                budget.add(1)?;
                stack.push(SkipFrame::Object);
            }
        }
        loop {
            let Some(frame) = stack.last() else {
                return Ok(());
            };
            if json_reader
                .has_next()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?
            {
                if matches!(frame, SkipFrame::Object) {
                    let key_ref = json_reader
                        .next_name()
                        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                    let key_budget = 2usize
                        .checked_add(json_escaped_utf8_bytes_len(key_ref.as_bytes()))
                        .and_then(|value| value.checked_add(1))
                        .ok_or("provider_directory_admission_capture_unbounded")?;
                    budget.reset_event_bytes();
                    budget.add(key_budget)?;
                }
                break;
            }
            match stack.pop() {
                Some(SkipFrame::Array) => {
                    json_reader
                        .end_array()
                        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                }
                Some(SkipFrame::Object) => {
                    json_reader
                        .end_object()
                        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                }
                None => unreachable!(),
            }
            budget.reset_event_bytes();
            budget.add(1)?;
        }
    }
}

pub(super) fn require_captured_ascii(val: &CapturedValue) -> Result<(), &'static str> {
    match val {
        CapturedValue::Null | CapturedValue::Bool(_) | CapturedValue::Int(_) => Ok(()),
        CapturedValue::Float(_) => Err("provider_directory_admission_proof_shape_invalid"),
        CapturedValue::Str(s) => {
            if s.is_ascii() {
                Ok(())
            } else {
                Err("provider_directory_admission_proof_non_ascii")
            }
        }
        CapturedValue::Array(items) => items.iter().try_for_each(require_captured_ascii),
        CapturedValue::Object(entries) => entries.iter().try_for_each(|(k, v)| {
            if !k.is_ascii() {
                return Err("provider_directory_admission_proof_non_ascii");
            }
            require_captured_ascii(v)
        }),
    }
}

fn normalize_decimal_number(
    raw: &str,
    allow_payload: bool,
) -> Result<(CapturedValue, usize), &'static str> {
    if !raw.contains(['.', 'e', 'E']) {
        let digits = raw.strip_prefix('-').unwrap_or(raw);
        if digits.is_empty() || digits.len() > PYTHON_MAX_INT_DIGITS {
            return Err("provider_directory_admission_copy_parse_invalid");
        }
        let canonical = if digits.bytes().all(|b| b == b'0') {
            "0".to_owned()
        } else {
            raw.to_owned()
        };
        let len = canonical.len();
        return Ok((CapturedValue::Int(canonical), len));
    }
    if !allow_payload {
        return Err("provider_directory_admission_proof_shape_invalid");
    }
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
            .map_err(|_| "provider_directory_admission_number_invalid")?,
        None => 0,
    };
    let (int_part, frac_part) = match mantissa.find('.') {
        Some(idx) => (&mantissa[..idx], &mantissa[idx + 1..]),
        None => (mantissa, ""),
    };
    let mut sig = String::new();
    for ch in int_part.chars().chain(frac_part.chars()) {
        if !ch.is_ascii_digit() {
            return Err("provider_directory_admission_copy_parse_invalid");
        }
        if !sig.is_empty() || ch != '0' {
            sig.push(ch);
        }
    }
    if sig.is_empty() {
        return Ok((CapturedValue::Int("0".to_owned()), 1));
    }
    let frac_len = i128::try_from(frac_part.len())
        .map_err(|_| "provider_directory_admission_number_invalid")?;
    let scale = raw_exp
        .checked_sub(frac_len)
        .ok_or("provider_directory_admission_number_invalid")?;
    let trimmed_sig = sig.trim_end_matches('0');
    let trailing_zeros = i128::try_from(sig.len() - trimmed_sig.len())
        .map_err(|_| "provider_directory_admission_number_invalid")?;
    let effective_scale = scale
        .checked_add(trailing_zeros)
        .ok_or("provider_directory_admission_number_invalid")?;
    let sig_len =
        i128::try_from(sig.len()).map_err(|_| "provider_directory_admission_number_invalid")?;
    let adjusted = scale
        .checked_add(sig_len)
        .and_then(|value| value.checked_sub(1))
        .ok_or("provider_directory_admission_number_invalid")?;
    if effective_scale >= 0 {
        if adjusted > 4095 {
            return Err("provider_directory_admission_number_invalid");
        }
        let mut rendered = String::with_capacity((adjusted as usize) + 2);
        if is_neg {
            rendered.push('-');
        }
        rendered.push_str(trimmed_sig);
        for _ in 0..(effective_scale as usize) {
            rendered.push('0');
        }
        let len = rendered.len();
        return Ok((CapturedValue::Int(rendered), len));
    }
    let parsed_float = raw
        .parse::<f64>()
        .map_err(|_| "provider_directory_admission_number_invalid")?;
    if !parsed_float.is_finite() {
        return Err("provider_directory_admission_number_invalid");
    }
    let float_text = serde_json::to_string(&parsed_float).unwrap_or_default();
    if !decimal_strings_equal(&float_text, is_neg, trimmed_sig, effective_scale) {
        return Err("provider_directory_admission_number_invalid");
    }
    let rendered_len = float_text.len();
    Ok((CapturedValue::Float(parsed_float), rendered_len))
}

fn decimal_strings_equal(
    float_str: &str,
    expected_neg: bool,
    expected_sig: &str,
    expected_scale: i128,
) -> bool {
    let (is_neg, unsigned) = match float_str.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, float_str),
    };
    if is_neg != expected_neg {
        return false;
    }
    let (mantissa, exp_part) = match unsigned.find(['e', 'E']) {
        Some(idx) => (&unsigned[..idx], Some(&unsigned[idx + 1..])),
        None => (unsigned, None),
    };
    let Ok(raw_exp) = exp_part.map_or(Ok(0i128), str::parse::<i128>) else {
        return false;
    };
    let (int_part, frac_part) = match mantissa.find('.') {
        Some(idx) => (&mantissa[..idx], &mantissa[idx + 1..]),
        None => (mantissa, ""),
    };
    let mut sig = String::new();
    for ch in int_part.chars().chain(frac_part.chars()) {
        if !sig.is_empty() || ch != '0' {
            sig.push(ch);
        }
    }
    let trimmed = sig.trim_end_matches('0');
    let Ok(trailing) = i128::try_from(sig.len() - trimmed.len()) else {
        return false;
    };
    let Ok(frac_len) = i128::try_from(frac_part.len()) else {
        return false;
    };
    let Some(scale) = raw_exp
        .checked_sub(frac_len)
        .and_then(|value| value.checked_add(trailing))
    else {
        return false;
    };
    trimmed == expected_sig && scale == expected_scale
}

pub(super) fn read_captured_value<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    budget: &mut CaptureBudget,
) -> Result<CapturedValue, &'static str> {
    let kind = json_reader
        .peek()
        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
    match kind {
        ValueType::Null => {
            json_reader
                .next_null()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
            budget.add(4)?;
            Ok(CapturedValue::Null)
        }
        ValueType::Boolean => {
            let flag = json_reader
                .next_bool()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
            budget.add(if flag { 4 } else { 5 })?;
            Ok(CapturedValue::Bool(flag))
        }
        ValueType::Number => {
            let raw = json_reader
                .next_number_as_str()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
            let (val, len) = normalize_decimal_number(raw, budget.allow_payload_numbers)?;
            budget.add(len)?;
            Ok(val)
        }
        ValueType::String => {
            let text = read_captured_string(json_reader, budget)?;
            Ok(CapturedValue::Str(text))
        }
        ValueType::Array => {
            json_reader
                .begin_array()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
            budget.add(1)?;
            let mut items = Vec::new();
            while json_reader
                .has_next()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?
            {
                items.push(read_captured_value(json_reader, budget)?);
            }
            json_reader
                .end_array()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
            budget.add(1)?;
            Ok(CapturedValue::Array(items))
        }
        ValueType::Object => {
            json_reader
                .begin_object()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
            budget.add(1)?;
            let mut entries: Vec<(String, CapturedValue)> = Vec::new();
            let mut index_by_key: BTreeMap<String, usize> = BTreeMap::new();
            while json_reader
                .has_next()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?
            {
                let key_ref = json_reader
                    .next_name()
                    .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                let key_budget = 2usize
                    .checked_add(json_escaped_utf8_bytes_len(key_ref.as_bytes()))
                    .and_then(|value| value.checked_add(1))
                    .ok_or("provider_directory_admission_capture_unbounded")?;
                budget.add(key_budget)?;
                let key = key_ref.to_owned();
                let val = read_captured_value(json_reader, budget)?;
                if let Some(&existing_idx) = index_by_key.get(&key) {
                    entries[existing_idx].1 = val;
                } else {
                    index_by_key.insert(key.clone(), entries.len());
                    entries.push((key, val));
                }
            }
            json_reader
                .end_object()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
            budget.add(1)?;
            Ok(CapturedValue::Object(entries))
        }
    }
}

pub(super) fn write_captured_json(value: &CapturedValue, sorted_ascii: bool, out: &mut Vec<u8>) {
    match value {
        CapturedValue::Null => out.extend_from_slice(b"null"),
        CapturedValue::Bool(true) => out.extend_from_slice(b"true"),
        CapturedValue::Bool(false) => out.extend_from_slice(b"false"),
        CapturedValue::Int(digits) => out.extend_from_slice(digits.as_bytes()),
        CapturedValue::Float(num) => {
            let text = serde_json::to_string(num).unwrap_or_else(|_| "0.0".to_owned());
            out.extend_from_slice(text.as_bytes());
        }
        CapturedValue::Str(text) => write_string(text, sorted_ascii, out),
        CapturedValue::Array(items) => {
            out.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_captured_json(item, sorted_ascii, out);
            }
            out.push(b']');
        }
        CapturedValue::Object(entries) => {
            out.push(b'{');
            if sorted_ascii {
                let mut sorted_refs: Vec<&(String, CapturedValue)> = entries.iter().collect();
                sorted_refs.sort_by(|a, b| a.0.cmp(&b.0));
                for (idx, (key, item)) in sorted_refs.into_iter().enumerate() {
                    if idx > 0 {
                        out.push(b',');
                    }
                    write_string(key, true, out);
                    out.push(b':');
                    write_captured_json(item, true, out);
                }
            } else {
                for (idx, (key, item)) in entries.iter().enumerate() {
                    if idx > 0 {
                        out.push(b',');
                    }
                    write_string(key, false, out);
                    out.push(b':');
                    write_captured_json(item, false, out);
                }
            }
            out.push(b'}');
        }
    }
}
