//! Address-canonical materialization helpers.

use crate::copy_format::write_copy_text_fields;
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::Path;
use std::sync::OnceLock;

#[path = "address_format.rs"]
pub mod display;

#[path = "address_canon_v7.rs"]
mod v7;

pub(crate) use v7::{
    can_peel_rm_prefix, dir_word_to_letter, floor_value_norm_v7, fold_address_text,
    is_compound_route_slash_prefix, is_guarded_route_hash_prefix, is_guarded_route_matcher_prefix,
    wing_value_norm_v7,
};

const PUB28_SOURCE: &str = include_str!("../../../process/ext/address_pub28.py");
pub const ADDRESS_IDENTITY_VERSION: u8 = 2;
pub const ADDRESS_IDENTITY_PREFIX: &str = "v2";
pub const ADDRESS_CANON_RULESET_VERSION: u8 = 9;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct CanonicalAddress {
    pub address_key: Option<String>,
    pub identity_key: Option<String>,
    pub premise_key: Option<String>,
    pub premise_identity_key: Option<String>,
    pub line1_norm: Option<String>,
    pub unit_norm: String,
    pub city_norm: Option<String>,
    pub state_code: Option<String>,
    pub zip5: Option<String>,
    pub zip4: Option<String>,
    pub country_code: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AddressEvidenceFeatures {
    pub street: Option<String>,
    pub unit: String,
    pub direction: Option<String>,
    pub suffix: Option<String>,
    pub directionless: Option<String>,
    pub suffixless: Option<String>,
    pub completion: Option<String>,
}

#[derive(Debug, Clone)]
struct Pub28Tables {
    suffix: HashMap<String, String>,
    directional: HashMap<String, String>,
    state: HashMap<String, String>,
    unit: HashMap<String, String>,
    unit_no_range: HashSet<String>,
    invalid_unit_values: HashSet<String>,
    unit_keys_by_len: Vec<String>,
    unit_prefixes_by_len: Vec<String>,
}

#[derive(Debug, Clone)]
struct UnitDecision {
    unit: String,
    street_text: String,
}

#[derive(Debug, Clone)]
struct UnitMatch {
    matched: bool,
    unit: String,
    has_value: bool,
}

fn tables() -> &'static Pub28Tables {
    static TABLES: OnceLock<Pub28Tables> = OnceLock::new();
    TABLES.get_or_init(load_pub28_tables)
}

fn load_pub28_tables() -> Pub28Tables {
    let suffix = parse_py_dict(PUB28_SOURCE, "PUB28_STREET_SUFFIX_MAP");
    let directional = parse_py_dict(PUB28_SOURCE, "PUB28_DIRECTIONAL_MAP");
    let state = parse_py_dict(PUB28_SOURCE, "PUB28_STATE_MAP");
    let unit = parse_py_dict(PUB28_SOURCE, "PUB28_UNIT_DESIGNATOR_MAP");
    let unit_no_range = parse_py_set(PUB28_SOURCE, "PUB28_UNIT_NO_RANGE");
    let invalid_unit_values = parse_py_set(PUB28_SOURCE, "PUB28_INVALID_UNIT_VALUES");
    let mut unit_keys_by_len: Vec<String> = unit.keys().cloned().collect();
    unit_keys_by_len.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    let mut unit_prefixes_by_len: Vec<String> = unit.values().cloned().collect();
    unit_prefixes_by_len.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    unit_prefixes_by_len.dedup();
    Pub28Tables {
        suffix,
        directional,
        state,
        unit,
        unit_no_range,
        invalid_unit_values,
        unit_keys_by_len,
        unit_prefixes_by_len,
    }
}

fn parse_py_dict(source: &str, name: &str) -> HashMap<String, String> {
    let body = assignment_body(source, name);
    let mut parser = PyLiteralParser::new(body);
    let mut out = HashMap::new();
    loop {
        parser.skip_noise();
        if parser.done() {
            break;
        }
        let key = parser.parse_string();
        parser.skip_noise();
        parser.expect(':');
        parser.skip_noise();
        let value = parser.parse_string();
        out.insert(key, value);
        parser.skip_noise();
        parser.consume(',');
    }
    out
}

fn parse_py_set(source: &str, name: &str) -> HashSet<String> {
    let body = assignment_body(source, name);
    let mut parser = PyLiteralParser::new(body);
    let mut out = HashSet::new();
    loop {
        parser.skip_noise();
        if parser.done() {
            break;
        }
        out.insert(parser.parse_string());
        parser.skip_noise();
        parser.consume(',');
    }
    out
}

fn assignment_body<'a>(source: &'a str, name: &str) -> &'a str {
    let start = source
        .find(name)
        .unwrap_or_else(|| panic!("missing Pub28 assignment: {name}"));
    let open = source[start..]
        .find('{')
        .map(|offset| start + offset)
        .unwrap_or_else(|| panic!("missing Pub28 body: {name}"));
    let mut depth = 0i32;
    let mut in_string = false;
    let mut escaped = false;
    for (offset, ch) in source[open..].char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '\'' {
                in_string = false;
            }
            continue;
        }
        if ch == '\'' {
            in_string = true;
            continue;
        }
        if ch == '{' {
            depth += 1;
            continue;
        }
        if ch == '}' {
            depth -= 1;
            if depth == 0 {
                return &source[open + 1..open + offset];
            }
        }
    }
    panic!("unterminated Pub28 body: {name}");
}

struct PyLiteralParser<'a> {
    value: &'a str,
    pos: usize,
}

impl<'a> PyLiteralParser<'a> {
    fn new(value: &'a str) -> Self {
        Self { value, pos: 0 }
    }

    fn done(&self) -> bool {
        self.pos >= self.value.len()
    }

    fn skip_noise(&mut self) {
        while let Some(ch) = self.peek() {
            if ch.is_whitespace() {
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<char> {
        self.value[self.pos..].chars().next()
    }

    fn consume(&mut self, expected: char) -> bool {
        if self.peek() == Some(expected) {
            self.pos += expected.len_utf8();
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: char) {
        assert!(
            self.consume(expected),
            "expected {expected:?} in Python literal near {:?}",
            &self.value[self.pos..self.value.len().min(self.pos + 20)]
        );
    }

    fn parse_string(&mut self) -> String {
        let quote = self.peek().expect("Python string literal is missing");
        assert!(matches!(quote, '\'' | '"'), "Python string quote differs");
        self.pos += 1;
        let mut out = String::new();
        while let Some(ch) = self.peek() {
            self.pos += ch.len_utf8();
            if ch == quote {
                return out;
            }
            if ch == '\\' {
                let Some(next) = self.peek() else {
                    break;
                };
                self.pos += next.len_utf8();
                out.push(next);
            } else {
                out.push(ch);
            }
        }
        panic!("unterminated Python string literal");
    }
}

fn ascii_alnum_lower(value: &str) -> String {
    value
        .chars()
        .flat_map(|ch| ch.to_lowercase())
        .filter(|ch| ch.is_ascii_alphanumeric())
        .collect()
}

fn ascii_letters_upper(value: &str) -> String {
    value
        .chars()
        .filter(|ch| ch.is_ascii_alphabetic())
        .map(|ch| ch.to_ascii_uppercase())
        .collect()
}

fn digits(value: &str) -> String {
    value.chars().filter(|ch| ch.is_ascii_digit()).collect()
}

fn city_norm(value: Option<&str>) -> Option<String> {
    let folded = v7::fold_address_text(value.unwrap_or(""));
    let cleaned = ascii_alnum_lower(&folded);
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

fn state_code(value: Option<&str>) -> Option<String> {
    let cleaned = ascii_letters_upper(value.unwrap_or(""));
    if cleaned.is_empty() {
        return None;
    }
    tables().state.get(&cleaned).cloned()
}

fn zip5_norm(value: Option<&str>) -> Option<String> {
    let cleaned = digits(value.unwrap_or(""));
    match cleaned.len() {
        0..=2 => None,
        3 | 4 => Some(format!("{:0>5}", cleaned)),
        _ => Some(cleaned.chars().take(5).collect()),
    }
}

fn zip4_norm(value: Option<&str>) -> Option<String> {
    let cleaned = digits(value.unwrap_or(""));
    let zip4: String = cleaned.chars().skip(5).take(4).collect();
    if zip4.is_empty() {
        None
    } else {
        Some(zip4)
    }
}

fn country_code(value: Option<&str>) -> String {
    let cleaned = ascii_letters_upper(value.unwrap_or(""));
    if cleaned.is_empty()
        || matches!(
            cleaned.as_str(),
            "US" | "USA" | "UNITEDSTATES" | "UNITEDSTATESOFAMERICA"
        )
    {
        "US".to_string()
    } else {
        cleaned
    }
}

fn unit_prefix(value: &str) -> Option<String> {
    let raw = value.trim().to_ascii_lowercase();
    if raw == "#" {
        return Some("ste".to_string());
    }
    let cleaned = ascii_alnum_lower(&raw);
    tables().unit.get(&cleaned).cloned()
}

fn single_letter_unit_prefix_allowed(prefix: &str) -> bool {
    v7::is_single_letter_prefix_v7(prefix)
}

fn floor_value_norm(value: &str) -> Option<String> {
    v7::floor_value_norm_v7(value)
}

fn tail_unit(value: &str) -> Option<(String, usize)> {
    v7::tail_unit_v7(value).map(|(unit, start, _)| (unit, start))
}

fn strip_duplicate_tail_unit(street_text: String, unit: &str) -> String {
    if unit.is_empty() {
        return street_text;
    }
    if let Some((tail_unit, start)) = tail_unit(&street_text)
        && tail_unit == unit
    {
        return street_text[..start].to_string();
    }
    street_text
}

fn finalize_unit_decision(street_text: String, initial_unit: String) -> UnitDecision {
    let mut collected = vec![initial_unit];
    let trimmed = v7::peel_additional_units_v7(street_text, &mut collected);
    let has_street = trimmed.bytes().any(|b| b.is_ascii_alphanumeric());
    UnitDecision {
        unit: v7::combine_unit_parts_v7(collected, has_street),
        street_text: trimmed,
    }
}

fn collapse_spaces_lower(value: &str) -> String {
    value
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn repeated_line2_suffix_decision(l1: &str, l2: &str) -> Option<UnitDecision> {
    let l1_clean = collapse_spaces_lower(l1);
    let l2_clean = collapse_spaces_lower(l2);
    if l1_clean.is_empty() || l2_clean.is_empty() {
        return None;
    }
    if l1_clean != l2_clean && !l1_clean.ends_with(&format!(" {l2_clean}")) {
        return None;
    }
    let (unit, _) = tail_unit(&format!(" {l2_clean} "))?;
    let street_text = strip_duplicate_tail_unit(format!(" {l1_clean} "), &unit);
    Some(finalize_unit_decision(street_text, unit))
}

fn repeated_bare_line2_unit_decision(l1: &str, l2: &str) -> Option<UnitDecision> {
    let l1_clean = collapse_spaces_lower(l1);
    let l2_clean = collapse_spaces_lower(l2);
    if l1_clean.is_empty()
        || l2_clean.is_empty()
        || !(l1_clean.ends_with(&format!(" {l2_clean}"))
            || l1_clean.ends_with(&format!("#{l2_clean}")))
    {
        return None;
    }
    let bare_value = ascii_alnum_lower(&l2_clean);
    if bare_value.is_empty() {
        return None;
    }
    let normalized_bare = v7::strip_unit_leading_zeros(&bare_value);
    let street_text = format!(" {l1_clean} ");
    let (unit, _) = tail_unit(&street_text)?;
    let matches_tail_value = tables().unit.values().any(|prefix| {
        unit.strip_prefix(prefix.as_str())
            .is_some_and(|value| value == bare_value || value == normalized_bare)
    });
    if !matches_tail_value {
        return None;
    }
    let street_text = strip_duplicate_tail_unit(street_text, &unit);
    Some(finalize_unit_decision(street_text, unit))
}

fn is_inline_unit_excluded_mapped_suffix(mapped: &str) -> bool {
    matches!(
        mapped,
        "byp" | "expy" | "fwy" | "hwy" | "loop" | "rte" | "skwy" | "spur" | "tpke" | "trwy"
    )
}

fn is_inline_unit_route_prefix(token: &str) -> bool {
    matches!(
        token,
        "alt"
            | "bia"
            | "bus"
            | "business"
            | "cnty"
            | "co"
            | "country"
            | "county"
            | "cr"
            | "farm"
            | "fire"
            | "fm"
            | "forest"
            | "frontage"
            | "fs"
            | "hc"
            | "highway"
            | "hwy"
            | "indian"
            | "interstate"
            | "market"
            | "military"
            | "national"
            | "old"
            | "parish"
            | "pr"
            | "private"
            | "pvt"
            | "ranch"
            | "range"
            | "rm"
            | "route"
            | "rr"
            | "rt"
            | "rte"
            | "rural"
            | "service"
            | "sh"
            | "sr"
            | "st"
            | "state"
            | "svc"
            | "township"
            | "twp"
            | "us"
    )
}

fn is_inline_unit_compass_letter(token: &str) -> bool {
    matches!(token, "n" | "s" | "e" | "w")
}

fn is_inline_unit_digits(token: &str) -> bool {
    let bytes = token.as_bytes();
    (1..=5).contains(&bytes.len()) && bytes.iter().all(|b| b.is_ascii_digit())
}

fn is_inline_unit_single_alpha(token: &str) -> bool {
    let bytes = token.as_bytes();
    bytes.len() == 1 && bytes[0].is_ascii_lowercase()
}

fn is_inline_unit_alnum(token: &str) -> bool {
    let bytes = token.as_bytes();
    if bytes.is_empty() || bytes.len() > 7 {
        return false;
    }
    if bytes[0].is_ascii_digit() {
        let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
        (1..=5).contains(&digits)
            && (digits == bytes.len()
                || (digits + 1 == bytes.len() && bytes[digits].is_ascii_lowercase()))
    } else if bytes[0].is_ascii_lowercase() {
        let rest = &bytes[1..];
        let digits = rest.iter().take_while(|b| b.is_ascii_digit()).count();
        (1..=5).contains(&digits)
            && (digits == rest.len()
                || (digits + 1 == rest.len() && rest[digits].is_ascii_lowercase()))
    } else {
        false
    }
}

fn inline_trailing_unit_decision(joined: &str, preserve_compounds: bool) -> Option<UnitDecision> {
    let owned_tokens: Vec<String>;
    let tokens: Vec<&str> = if preserve_compounds {
        owned_tokens = street_tokens_from_text(joined);
        owned_tokens.iter().map(String::as_str).collect()
    } else {
        joined
            .split(|ch: char| !ch.is_ascii_alphanumeric())
            .filter(|tok| !tok.is_empty())
            .collect()
    };
    if tokens.len() < 4 || !house_number_token(tokens[0]) {
        return None;
    }
    let tbl = tables();
    if tokens.len() == 5
        && tokens[0].bytes().all(|b| b.is_ascii_digit())
        && tbl.directional.contains_key(tokens[1])
        && (tokens[2].bytes().all(|b| b.is_ascii_digit())
            || numeric_ordinal_value(tokens[2]).is_some())
        && tbl.directional.contains_key(tokens[3])
        && is_inline_unit_alnum(tokens[4])
        && numeric_ordinal_value(tokens[4]).is_none()
    {
        return Some(UnitDecision {
            unit: tokens[4].to_string(),
            street_text: format!(" {} ", tokens[..4].join(" ")),
        });
    }
    let suffix_idx = (2..tokens.len()).rev().find(|&idx| {
        tbl.suffix.get(tokens[idx]).is_some_and(|mapped| {
            !is_inline_unit_excluded_mapped_suffix(mapped)
                || (matches!(mapped.as_str(), "tpke" | "byp")
                    && idx >= 2
                    && !is_inline_unit_route_prefix(tokens[idx - 1])
                    && !tbl.directional.contains_key(tokens[idx - 1]))
        })
    })?;
    if is_inline_unit_route_prefix(tokens[suffix_idx - 1]) {
        return None;
    }
    let mut tail_start = suffix_idx + 1;
    if tail_start >= tokens.len() {
        return None;
    }
    if tbl.directional.contains_key(tokens[tail_start]) && tail_start + 1 < tokens.len() {
        tail_start += 1;
    }
    let tail = &tokens[tail_start..];
    if tail.is_empty() || tail.len() > 2 {
        return None;
    }
    if tail
        .iter()
        .any(|tok| tbl.unit.contains_key(*tok) || tbl.suffix.contains_key(*tok))
    {
        return None;
    }
    let unit = if tail.len() == 1 {
        let t0 = tail[0];
        if numeric_ordinal_value(t0).is_some()
            || t0.strip_suffix('h').is_some_and(|digits| {
                !digits.is_empty()
                    && digits.bytes().all(|b| b.is_ascii_digit())
                    && digits.bytes().any(|b| b != b'0')
            })
        {
            return None;
        }
        if is_inline_unit_single_alpha(t0) {
            if is_inline_unit_compass_letter(t0) {
                return None;
            }
            t0.to_string()
        } else if is_inline_unit_alnum(t0) {
            t0.to_string()
        } else {
            return None;
        }
    } else {
        let (t0, t1) = (tail[0], tail[1]);
        if (is_inline_unit_digits(t0) && is_inline_unit_single_alpha(t1))
            || (is_inline_unit_single_alpha(t0)
                && !is_inline_unit_compass_letter(t0)
                && is_inline_unit_digits(t1))
        {
            format!("{t0}{t1}")
        } else {
            return None;
        }
    };
    Some(UnitDecision {
        unit,
        street_text: format!(" {} ", tokens[..tail_start].join(" ")),
    })
}

fn ascii_tokens(value: &str) -> Vec<&str> {
    value
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|tok| !tok.is_empty())
        .collect()
}

fn has_street_suffix(tokens: &[&str]) -> bool {
    tokens
        .iter()
        .skip(1)
        .any(|token| street_token_is_suffix(token))
        || v7::has_route_designator_v7(tokens, false)
}

/// Find a street type after the street name (`MAIN ST`) or before a number (`HIGHWAY 6`).
fn has_named_street_type(tokens: &[&str]) -> bool {
    let mut named = false;
    for (index, token) in tokens.iter().enumerate().skip(1) {
        let numbered = tokens
            .get(index + 1)
            .is_some_and(|next| next.bytes().any(|byte| byte.is_ascii_digit()));
        if street_token_is_suffix(token) && (named || numbered) {
            return true;
        }
        named = named || !address_evidence_token_is_directional(token);
    }
    v7::has_route_designator_v7(tokens, true)
}

fn is_street_word(token: &str) -> bool {
    street_token_is_suffix(token) || address_evidence_token_is_directional(token)
}

/// Tell whether line 1 is only a name and line 2 is the street address.
fn is_swapped_street_line(line1_tokens: &[&str], line2_tokens: &[&str]) -> bool {
    let Some(first) = line1_tokens.first() else {
        return false;
    };
    if house_number_token(first) || cardinal_word_value(first).is_some() {
        return false;
    }
    line2_tokens.len() >= 3
        && house_number_token(line2_tokens[0])
        && has_street_suffix(line2_tokens)
}

fn is_unit_line(line: &str) -> bool {
    let floor = v7::parse_full_floor_v7(line);
    if floor.matched && !floor.unit.is_empty() {
        return true;
    }
    let wing = v7::parse_full_wing_v7(line);
    if wing.matched && !wing.unit.is_empty() {
        return true;
    }
    let unit = v7::parse_full_unit_v7(line);
    unit.matched && !unit.unit.is_empty()
}

fn is_line2_label(token: &str) -> bool {
    let word = token.trim_start_matches('-');
    unit_prefix(word).is_some() || matches!(word, "box" | "pmb" | "pobox")
}

/// Split line 2 into words; a leading hyphen marks a word joined to the one before (`200-AB`).
///
/// The hyphen must touch both words: `200 -RADIOLOGY` is a unit and a name.
fn line2_unit_tokens(l2: &str) -> Vec<String> {
    let mut tokens: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut previous = ' ';
    let mut joined = false;
    let mut after_label = false;
    for ch in l2.chars() {
        if ch.is_ascii_alphanumeric() {
            if current.is_empty() && joined {
                current.push('-');
            }
            current.push(ch);
        } else {
            joined = ch == '-' && previous.is_ascii_alphanumeric();
            if !current.is_empty() {
                after_label = is_line2_label(&current);
                tokens.push(std::mem::take(&mut current));
            }
            if ch == '#' {
                // The number sign belongs to the label before it (`APT #5`, `PMB #204`).
                if !after_label {
                    tokens.push("#".to_string());
                }
                after_label = true;
            }
        }
        joined = joined && !ch.is_ascii_alphanumeric();
        previous = ch;
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

#[derive(Default)]
struct Line2Phrases {
    kept: Vec<String>,
    dropped: Vec<String>,
    bare: String,
}

/// Split line 2 into unit phrases, other words and a leading bare unit value.
///
/// `None` means line 2 holds unit text this rule cannot read (`STUDIO 3`, `BLDG C`).
fn line2_unit_phrases(tokens: &[String]) -> Option<Line2Phrases> {
    let mut phrases = Line2Phrases::default();
    let mut index = 0;
    while index < tokens.len() {
        let token = tokens[index].trim_start_matches('-');
        let raw_following = tokens
            .get(index + 1)
            .map_or("", |next| next.trim_start_matches('-'));
        let prefix = unit_prefix(token);
        let has_prefix = prefix.is_some();
        let (following, base_end) = if has_prefix
            && matches!(raw_following, "no" | "num" | "number")
            && index + 2 < tokens.len()
        {
            let value_idx = if tokens[index + 2] == "#" && index + 3 < tokens.len() {
                index + 3
            } else {
                index + 2
            };
            (tokens[value_idx].trim_start_matches('-'), value_idx + 1)
        } else {
            (raw_following, index + 2)
        };
        let mut value = following.to_string();
        let mut value_end = base_end;
        while let Some(joined) = tokens.get(value_end).filter(|next| next.starts_with('-')) {
            value.push_str(joined);
            value_end += 1;
        }
        if matches!(following, "floor" | "floors" | "fl" | "flr")
            && floor_value_norm(token).is_some()
        {
            phrases
                .kept
                .extend([token.to_string(), "floor".to_string()]);
            index += 2;
        } else if prefix.as_deref() == Some("fl") && floor_value_norm(following).is_some() {
            phrases
                .kept
                .extend([following.to_string(), "floor".to_string()]);
            index = base_end;
        } else if following == "wing"
            && let Some(wing_unit) = v7::wing_value_norm_v7(token)
        {
            phrases
                .kept
                .extend(["wing".to_string(), wing_unit[4..].to_string()]);
            index += 2;
        } else if let Some(prefix) = prefix.filter(|prefix| {
            value.bytes().any(|byte| byte.is_ascii_digit())
                || (single_letter_unit_prefix_allowed(prefix)
                    && is_inline_unit_single_alpha(following))
                || (v7::is_dir_word_prefix_v7(prefix)
                    && following.len() > 1
                    && v7::dir_word_to_letter(following).is_some())
        }) {
            if v7::is_dir_word_prefix_v7(&prefix)
                && following.len() > 1
                && let Some(dir_letter) = v7::dir_word_to_letter(following)
            {
                value = dir_letter.to_string();
            }
            index = value_end;
            let starts_floor = tokens.get(index + 1).is_some_and(|word| {
                matches!(
                    word.trim_start_matches('-'),
                    "floor" | "floors" | "fl" | "flr"
                )
            }) && floor_value_norm(&tokens[index]).is_some();
            if let Some(extra) = tokens.get(index).filter(|extra| {
                !starts_floor
                    && ((extra.len() == 1 && extra.as_bytes()[0].is_ascii_lowercase())
                        || (is_inline_unit_single_alpha(&value)
                            && is_inline_unit_alnum(extra)
                            && extra.as_bytes()[0].is_ascii_digit()))
            }) {
                value = format!("{value}-{extra}");
                index += 1;
            }
            phrases.kept.extend([prefix, value]);
        } else if index == 0 && is_inline_unit_alnum(token) {
            phrases.bare = token.to_string();
            index += 1;
        } else if matches!(token, "box" | "pmb" | "pobox")
            && !following.is_empty()
            && following.bytes().all(|byte| byte.is_ascii_digit())
        {
            phrases.dropped.push(token.to_string());
            index += 2;
        } else if token.bytes().any(|byte| byte.is_ascii_digit())
            || (has_prefix && is_inline_unit_single_alpha(following))
        {
            return None;
        } else {
            phrases.dropped.push(token.to_string());
            index += 1;
        }
    }
    Some(phrases)
}

fn has_guarded_route_hash_in_line2(l1: &str, l2: &str) -> bool {
    for (pos, ch) in l2.char_indices() {
        if ch == '#' && v7::is_guarded_route_hash_prefix(&format!("{l1} {}", &l2[..pos])) {
            return true;
        }
    }
    false
}

/// Reduce an annotated line 2 to its unit phrases; `None` keeps line 2 as written.
///
/// A practice, building or department name on line 2 is not part of the street.
/// Without a street type on line 1, line 2 may continue the street (`123 MARTIN` / `LUTHER KING JR`).
fn line2_units_only(l1: &str, l2: &str, line1_tokens: &[&str]) -> Option<String> {
    if line1_tokens.len() < 2 || !house_number_token(line1_tokens[0]) {
        return None;
    }
    if !has_street_suffix(line1_tokens) {
        return None;
    }
    if inline_trailing_unit_decision(&format!(" {l1} {l2} "), false).is_some() {
        return None; // `A` or `105 C` is an unlabelled unit, not a name
    }
    if has_guarded_route_hash_in_line2(l1, l2) {
        return None;
    }
    let phrases = line2_unit_phrases(&line2_unit_tokens(l2))?;
    if phrases.dropped.is_empty() || phrases.dropped.iter().all(|token| token.len() == 1) {
        return None;
    }
    if phrases.dropped.iter().all(|token| is_street_word(token)) {
        return None;
    }
    // `100 LAKE` / `MICHIGAN DRIVE NW`: the first street word is a name, line 2 continues it.
    let after_type = phrases
        .dropped
        .last()
        .is_some_and(|last| address_evidence_token_is_directional(last));
    let ends_in_type = phrases
        .dropped
        .iter()
        .rev()
        .nth(usize::from(after_type))
        .is_some_and(|word| street_token_is_suffix(word));
    if ends_in_type && !has_named_street_type(line1_tokens) {
        return None;
    }
    if !phrases.bare.is_empty() {
        // A number before another unit continues the street (`RANCH RD` / `2222 SUITE 100`).
        // Alone it stays an unlabelled inline unit: joined for the office key, stripped for the premise key.
        if !phrases.kept.is_empty()
            || inline_trailing_unit_decision(&format!(" {l1} {} ", phrases.bare), false).is_none()
        {
            return None;
        }
        return Some(phrases.bare);
    }
    Some(phrases.kept.join(" "))
}

/// Remove names from a two-line address before unit and street parsing.
fn line_pair(l1: String, l2: String) -> (String, String) {
    let line2_tokens = ascii_tokens(&l2);
    if line2_tokens.is_empty() || is_unit_line(&l2) {
        return (l1, l2);
    }
    let line1_tokens = ascii_tokens(&l1);
    if !line1_tokens.is_empty() && line1_tokens == line2_tokens {
        return (l1, String::new());
    }
    let l1_clean = collapse_spaces_lower(&l1);
    let l2_clean = collapse_spaces_lower(&l2);
    if l1_clean.ends_with(&format!(" {l2_clean}")) {
        if line2_tokens.len() == 1 && address_evidence_token_is_directional(line2_tokens[0]) {
            return (l1, String::new());
        }
        return (l1, l2);
    }
    if is_swapped_street_line(&line1_tokens, &line2_tokens) {
        let unit_line = if is_unit_line(&l1) { l1 } else { String::new() };
        return (l2, unit_line);
    }
    match line2_units_only(&l1, &l2, &line1_tokens) {
        Some(units_only) => (l1, units_only),
        None => (l1, l2),
    }
}

pub(crate) fn street_suffix_contains(word: &str) -> bool {
    tables().suffix.contains_key(word)
}

pub(crate) fn premise_unit_decision(line1: Option<&str>, line2: Option<&str>) -> (String, String) {
    let decision = unit_decision(line1, line2);
    if decision.unit.is_empty()
        && let Some(inline) = inline_trailing_unit_decision(&decision.street_text, true)
    {
        return (inline.unit, inline.street_text);
    }
    (decision.unit, decision.street_text)
}

fn unit_decision(line1: Option<&str>, line2: Option<&str>) -> UnitDecision {
    let folded_l1 = v7::fold_address_text(line1.unwrap_or(""));
    let folded_l2 = v7::fold_address_text(line2.unwrap_or(""));
    let norm_l1 = v7::normalize_po_box_text(&folded_l1);
    let norm_l2 = v7::normalize_po_box_text(&folded_l2);
    let (l1, l2) = line_pair(norm_l1.clone(), norm_l2.clone());
    let line2_floor_match = v7::parse_full_floor_v7(&l2);
    if line2_floor_match.matched && !line2_floor_match.unit.is_empty() {
        let unit = line2_floor_match.unit;
        let street_text = strip_duplicate_tail_unit(format!(" {l1} "), &unit);
        return finalize_unit_decision(street_text, unit);
    }
    let line2_wing_match = v7::parse_full_wing_v7(&l2);
    if line2_wing_match.matched && !line2_wing_match.unit.is_empty() {
        let unit = line2_wing_match.unit;
        let street_text = strip_duplicate_tail_unit(format!(" {l1} "), &unit);
        return finalize_unit_decision(street_text, unit);
    }
    let is_bare_pobox_hash = {
        let t1 = l1.trim();
        let rest = t1
            .strip_prefix("pobox")
            .map(|s| s.trim_start_matches([' ', '.']));
        let bare_pobox = rest.is_some_and(|s| {
            let trimmed = s.trim_end_matches('.');
            trimmed.is_empty() || trimmed == "no"
        });
        bare_pobox && l2.trim_start().starts_with('#')
    };
    let is_split_mail_stop = {
        let t1 = l1.trim().trim_end_matches('.');
        let ends_mail = t1.ends_with("mail")
            && t1
                .get(..t1.len().saturating_sub(4))
                .and_then(|p| p.chars().next_back())
                .is_none_or(|c| !c.is_ascii_alphanumeric());
        let matches_mailstop_tail = |tail: &str| {
            let tail = tail.strip_prefix('#').map_or(tail, str::trim_start);
            let bytes = tail.as_bytes();
            bytes.first().is_some_and(u8::is_ascii_digit)
                || (bytes.first() == Some(&b'-') && bytes.get(1).is_some_and(u8::is_ascii_digit))
                || (bytes.first().is_some_and(u8::is_ascii_lowercase)
                    && (bytes.get(1).is_some_and(u8::is_ascii_digit)
                        || (bytes.get(1) == Some(&b'-')
                            && bytes.get(2).is_some_and(u8::is_ascii_digit))))
        };
        let t2 = l2.trim_start();
        let starts_stop = t2.strip_prefix("stop").is_some_and(|after| {
            after
                .chars()
                .next()
                .is_none_or(|c| !c.is_ascii_alphanumeric())
                && {
                    let after = after.strip_prefix('.').unwrap_or(after).trim_start();
                    let after = after
                        .strip_prefix(['-', ':', '/', '#'])
                        .map_or(after, str::trim_start);
                    matches_mailstop_tail(after)
                        || ["number", "num", "no"].into_iter().any(|kw| {
                            after.strip_prefix(kw).is_some_and(|after_kw| {
                                let after_kw =
                                    after_kw.strip_prefix('.').unwrap_or(after_kw).trim_start();
                                matches_mailstop_tail(after_kw)
                            })
                        })
                }
        });
        ends_mail && starts_stop
    };
    if !is_bare_pobox_hash && !is_split_mail_stop {
        let line2_match = v7::parse_full_unit_v7_guarded(&l2, false, Some(&l1));
        if line2_match.matched {
            if !line2_match.unit.is_empty() {
                let unit = line2_match.unit;
                let street_text = strip_duplicate_tail_unit(format!(" {l1} "), &unit);
                return finalize_unit_decision(street_text, unit);
            }
            return UnitDecision {
                unit: String::new(),
                street_text: format!(" {l1} {l2} "),
            };
        }
    }
    if let Some(decision) = repeated_bare_line2_unit_decision(&l1, &l2) {
        return decision;
    }
    if let Some(decision) = repeated_line2_suffix_decision(&l1, &l2) {
        return decision;
    }
    let joined = if !l1.is_empty() && !l2.is_empty() {
        let joined_src = if l1 == norm_l1 && l2 == norm_l2 {
            format!("{folded_l1} {folded_l2}")
        } else {
            format!("{l1} {l2}")
        };
        format!(" {} ", v7::normalize_po_box_text(&joined_src))
    } else {
        format!(" {l1} {l2} ")
    };
    if let Some((unit, start, has_value)) = v7::tail_unit_v7(&joined)
        && (has_value || l2.trim().is_empty())
    {
        return finalize_unit_decision(format!("{} ", &joined[..start]), unit);
    }
    UnitDecision {
        unit: String::new(),
        street_text: joined,
    }
}

fn is_route_alnum_token(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_digit() {
        return false;
    }
    let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
    digits == bytes.len() || (digits + 1 == bytes.len() && bytes[digits].is_ascii_lowercase())
}

fn is_route_alpha_num_token(value: &str) -> bool {
    let bytes = value.as_bytes();
    let lead_alpha = bytes.iter().take_while(|b| b.is_ascii_lowercase()).count();
    lead_alpha > 0 && is_route_alnum_token(&value[lead_alpha..])
}

fn is_numeric_compound_token(value: &str) -> bool {
    let bytes = value.as_bytes();
    let mut idx = bytes.iter().take_while(|b| b.is_ascii_lowercase()).count();
    let lead_digits = bytes[idx..]
        .iter()
        .take_while(|b| b.is_ascii_digit())
        .count();
    if lead_digits == 0 {
        return false;
    }
    idx += lead_digits;
    if idx < bytes.len() && bytes[idx].is_ascii_lowercase() {
        idx += 1;
    }
    let mut has_sep = false;
    while idx < bytes.len() {
        if !matches!(bytes[idx], b'-' | b'/' | b'_' | b',') {
            return false;
        }
        has_sep = true;
        idx += 1;
        let seg_digits = bytes[idx..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count();
        if seg_digits == 0 {
            return false;
        }
        idx += seg_digits;
        if idx < bytes.len() && bytes[idx].is_ascii_lowercase() {
            idx += 1;
        }
    }
    has_sep
}

fn is_single_dash_sep(sep: &str) -> bool {
    let mut found_dash = false;
    for byte in sep.bytes() {
        if byte.is_ascii_whitespace() {
            continue;
        }
        if byte == b'-' && !found_dash {
            found_dash = true;
        } else {
            return false;
        }
    }
    found_dash
}

fn has_compound_punct_sep(sep: &str) -> bool {
    sep.bytes().any(|b| matches!(b, b'&' | b'/' | b'+' | b'-'))
}

fn is_pure_space_sep(sep: &str) -> bool {
    !sep.is_empty() && sep.bytes().all(|b| b.is_ascii_whitespace())
}

pub(crate) fn street_token_norm(value: &str) -> String {
    let lowered = value.to_ascii_lowercase();
    if is_numeric_compound_token(&lowered) {
        return lowered;
    }
    let token = ascii_alnum_lower(value);
    if token.is_empty() {
        return String::new();
    }
    if let Some(ordinal) = numeric_ordinal_value(&token) {
        return ordinal;
    }
    if token == "saint" {
        return "st".to_string();
    }
    let mapped = tables()
        .directional
        .get(&token)
        .or_else(|| tables().suffix.get(&token))
        .cloned()
        .unwrap_or(token);
    tables()
        .directional
        .get(&mapped)
        .or_else(|| tables().suffix.get(&mapped))
        .cloned()
        .unwrap_or(mapped)
}

fn numeric_ordinal_value(token: &str) -> Option<String> {
    let suffix = ["st", "nd", "rd", "th"]
        .iter()
        .find(|suffix| token.ends_with(**suffix))?;
    let digits = &token[..token.len() - suffix.len()];
    if digits.is_empty() || !digits.chars().all(|ch| ch.is_ascii_digit()) {
        return None;
    }
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn ordinal_h_typo_value(token: &str) -> Option<String> {
    v7::ordinal_typo_value_v7(token)
}

fn ordinal_word_value(token: &str) -> Option<&'static str> {
    match token {
        "first" => Some("1"),
        "second" => Some("2"),
        "third" => Some("3"),
        "fourth" => Some("4"),
        "fifth" => Some("5"),
        "sixth" => Some("6"),
        "seventh" => Some("7"),
        "eighth" => Some("8"),
        "ninth" => Some("9"),
        "tenth" => Some("10"),
        "eleventh" => Some("11"),
        "twelfth" => Some("12"),
        "thirteenth" => Some("13"),
        "fourteenth" => Some("14"),
        "fifteenth" => Some("15"),
        "sixteenth" => Some("16"),
        "seventeenth" => Some("17"),
        "eighteenth" => Some("18"),
        "nineteenth" => Some("19"),
        "twentieth" => Some("20"),
        "thirtieth" => Some("30"),
        _ => None,
    }
}

fn street_token_is_suffix(value: &str) -> bool {
    let token = ascii_alnum_lower(value);
    tables().suffix.contains_key(&token)
}

pub(crate) fn address_evidence_token_is_directional(value: &str) -> bool {
    tables().directional.contains_key(&ascii_alnum_lower(value))
}

pub(crate) fn address_evidence_token_is_suffix(value: &str) -> bool {
    street_token_is_suffix(value)
}

pub(crate) fn address_evidence_unit_prefix(value: &str) -> Option<String> {
    unit_prefix(value)
}

pub(crate) fn address_evidence_unit_parts(value: &str) -> Option<(&str, &str)> {
    if value.is_empty() || value.contains('~') {
        return None;
    }
    tables().unit_prefixes_by_len.iter().find_map(|prefix| {
        value
            .strip_prefix(prefix)
            .filter(|tail| !tail.is_empty())
            .map(|tail| (prefix.as_str(), tail))
    })
}

pub(crate) fn address_evidence_is_pmb(unit_norm: &str) -> bool {
    v7::is_pmb_unit_norm(unit_norm)
}

pub(crate) fn address_evidence_route_marker(value: &str) -> bool {
    let token = ascii_alnum_lower(value);
    matches!(
        token.as_str(),
        "route"
            | "rte"
            | "rt"
            | "interstate"
            | "ih"
            | "us"
            | "sr"
            | "sh"
            | "cr"
            | "i"
            | "fm"
            | "rm"
    ) || tables()
        .suffix
        .get(&token)
        .is_some_and(|mapped| mapped == "hwy")
}

fn cardinal_word_value(token: &str) -> Option<&'static str> {
    match token {
        "one" => Some("1"),
        "two" => Some("2"),
        "three" => Some("3"),
        "four" => Some("4"),
        "five" => Some("5"),
        "six" => Some("6"),
        "seven" => Some("7"),
        "eight" => Some("8"),
        "nine" => Some("9"),
        "ten" => Some("10"),
        "eleven" => Some("11"),
        "twelve" => Some("12"),
        "thirteen" => Some("13"),
        "fourteen" => Some("14"),
        "fifteen" => Some("15"),
        "sixteen" => Some("16"),
        "seventeen" => Some("17"),
        "eighteen" => Some("18"),
        "nineteen" => Some("19"),
        "twenty" => Some("20"),
        "thirty" => Some("30"),
        _ => None,
    }
}

fn street_token_norm_context(token: &str, next_token: Option<&str>) -> String {
    let lowered = token.to_ascii_lowercase();
    if is_numeric_compound_token(&lowered) {
        return lowered;
    }
    let cleaned = ascii_alnum_lower(token);
    if cleaned.is_empty() {
        return String::new();
    }
    if next_token.is_some_and(|next| ascii_alnum_lower(next) == "mile") {
        if let Some(value) = cardinal_word_value(&cleaned) {
            return value.to_string();
        }
        if let Some(value) = ordinal_word_value(&cleaned) {
            return value.to_string();
        }
    }
    if next_token.is_some_and(street_token_is_suffix) {
        if let Some(value) = ordinal_word_value(&cleaned) {
            return value.to_string();
        }
        if let Some(value) = ordinal_h_typo_value(&cleaned) {
            return value;
        }
    }
    street_token_norm(&cleaned)
}

fn street_tokens_from_text(street_text: &str) -> Vec<String> {
    let raw = v7::normalize_po_box_text(&v7::fold_address_text(street_text));
    let bytes = raw.as_bytes();
    let unit_table = &tables().unit;
    let mut tokens: Vec<String> = Vec::new();
    let mut last_non_digit = "";
    let mut prev_raw_tok = "";
    let mut prev_end = 0usize;
    let mut raw_idx = 0usize;
    let mut idx = 0usize;
    while idx < bytes.len() {
        if !bytes[idx].is_ascii_alphanumeric() {
            idx += 1;
            continue;
        }
        let start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_alphanumeric() {
            idx += 1;
        }
        let tok = &raw[start..idx];
        let sep = &raw[prev_end..start];
        let tok_is_num = is_route_alnum_token(tok);
        let tok_is_alpha_num = !tok_is_num && is_route_alpha_num_token(tok);
        let prev_is_num = is_route_alnum_token(prev_raw_tok);
        let prev_is_alpha_num = !prev_is_num && is_route_alpha_num_token(prev_raw_tok);
        let can_join = tok_is_num
            && ((raw_idx >= 3 && (prev_is_num || prev_is_alpha_num))
                || (raw_idx == 2 && prev_is_alpha_num));
        if can_join && is_single_dash_sep(sep) {
            let last = tokens.last_mut().unwrap();
            last.push('-');
            last.push_str(tok);
        } else if can_join && has_compound_punct_sep(sep) {
            let last = tokens.last_mut().unwrap();
            last.push('/');
            last.push_str(tok);
        } else if can_join && is_pure_space_sep(sep) && !unit_table.contains_key(last_non_digit) {
            let last = tokens.last_mut().unwrap();
            last.push('_');
            last.push_str(tok);
        } else if can_join && !sep.is_empty() && !unit_table.contains_key(last_non_digit) {
            let last = tokens.last_mut().unwrap();
            last.push(',');
            last.push_str(tok);
        } else {
            tokens.push(tok.to_owned());
            if !tok_is_num && !tok_is_alpha_num {
                last_non_digit = tok;
            }
        }
        prev_raw_tok = tok;
        prev_end = idx;
        raw_idx += 1;
    }
    v7::expand_street_tokens_v7(tokens)
}

fn street_tokens(line1: Option<&str>, line2: Option<&str>) -> Vec<String> {
    street_tokens_from_text(&unit_decision(line1, line2).street_text)
}

fn normalized_tokens(tokens: &[String]) -> Vec<String> {
    (0..tokens.len())
        .map(|idx| street_token_norm_context(&tokens[idx], tokens.get(idx + 1).map(String::as_str)))
        .collect()
}

fn house_number_token(value: &str) -> bool {
    let bytes = value.as_bytes();
    let digit_count = bytes
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    digit_count > 0
        && (digit_count == bytes.len()
            || (digit_count + 1 == bytes.len() && bytes[digit_count].is_ascii_alphabetic()))
}

fn edge_direction_index(tokens: &[String]) -> Option<usize> {
    if tokens
        .first()
        .is_some_and(|token| address_evidence_token_is_directional(token))
    {
        return Some(0);
    }
    if tokens.len() >= 2
        && house_number_token(&ascii_alnum_lower(&tokens[0]))
        && address_evidence_token_is_directional(&tokens[1])
    {
        return Some(1);
    }
    tokens
        .last()
        .filter(|token| address_evidence_token_is_directional(token))
        .map(|_| tokens.len() - 1)
}

fn street_norm_from_text(street_text: &str) -> Option<String> {
    let tokens = street_tokens_from_text(street_text);
    let mut out = String::new();
    for token in normalized_tokens(&tokens) {
        out.push_str(&token);
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

#[cfg(test)]
fn street_norm(line1: Option<&str>, line2: Option<&str>) -> Option<String> {
    street_norm_from_text(&unit_decision(line1, line2).street_text)
}

fn nonempty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

pub(crate) fn address_evidence_features(
    line1: Option<&str>,
    line2: Option<&str>,
) -> AddressEvidenceFeatures {
    let tokens = street_tokens(line1, line2);
    let normalized = normalized_tokens(&tokens);
    let direction_index = edge_direction_index(&tokens);
    let suffix_index = (tokens.len() >= 2 && street_token_is_suffix(&tokens[tokens.len() - 1]))
        .then(|| tokens.len() - 1);
    let retained_count = tokens.len() - usize::from(direction_index.is_some());
    let completion_suffix_index = (retained_count >= 2)
        .then(|| {
            (0..tokens.len())
                .rfind(|index| Some(*index) != direction_index)
                .filter(|index| street_token_is_suffix(&tokens[*index]))
        })
        .flatten();
    let direction = direction_index.map(|index| street_token_norm(&tokens[index]));
    let suffix = suffix_index.map(|index| street_token_norm(&tokens[index]));
    let directionless_tokens: Vec<String> = tokens
        .iter()
        .enumerate()
        .filter(|(index, _)| Some(*index) != direction_index)
        .map(|(_, token)| token.clone())
        .collect();
    let directionless = nonempty(normalized_tokens(&directionless_tokens).concat());
    let suffixless = nonempty(
        tokens
            .iter()
            .enumerate()
            .take(suffix_index.unwrap_or(tokens.len()))
            .map(|(index, token)| {
                street_token_norm_context(token, tokens.get(index + 1).map(String::as_str))
            })
            .collect::<String>(),
    );
    let completion = nonempty(
        normalized
            .iter()
            .enumerate()
            .filter(|(index, _)| {
                Some(*index) != direction_index && Some(*index) != completion_suffix_index
            })
            .map(|(_, token)| token.as_str())
            .collect(),
    );
    AddressEvidenceFeatures {
        street: nonempty(normalized.concat()),
        unit: unit_norm(line1, line2),
        direction,
        suffix,
        directionless,
        suffixless,
        completion,
    }
}

fn unit_norm(line1: Option<&str>, line2: Option<&str>) -> String {
    unit_decision(line1, line2).unit
}

fn key_from_identity(identity: Option<&str>) -> Option<String> {
    let identity = identity?;
    let digest = Sha256::digest(identity.as_bytes());
    Some(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        digest[0],
        digest[1],
        digest[2],
        digest[3],
        digest[4],
        digest[5],
        digest[6],
        digest[7],
        digest[8],
        digest[9],
        digest[10],
        digest[11],
        digest[12],
        digest[13],
        digest[14],
        digest[15],
    ))
}

fn identity_key_v1(
    street: Option<&str>,
    unit: &str,
    city: Option<&str>,
    state: Option<&str>,
    zip: Option<&str>,
    country: &str,
) -> Option<String> {
    if country != "US" {
        return None;
    }
    let (street, city, precision) = match street {
        Some(street) => (street, "", "street"),
        None => ("", city?, "city_zip"),
    };
    Some(format!(
        "{}|{}|{}|{}|{}|{}|{}|{}",
        ADDRESS_IDENTITY_PREFIX, street, unit, city, state?, zip?, country, precision
    ))
}

pub fn pub28_sha256() -> String {
    let mut hasher = Sha256::new();
    hasher.update(PUB28_SOURCE.as_bytes());
    let digest = hasher.finalize();
    lower_hex(digest.as_ref())
}

fn lower_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

pub fn canon_version_json() -> String {
    serde_json::json!({
        "identity_version": ADDRESS_IDENTITY_VERSION,
        "identity_prefix": ADDRESS_IDENTITY_PREFIX,
        "ruleset_version": ADDRESS_CANON_RULESET_VERSION,
        "pub28_sha256": pub28_sha256(),
    })
    .to_string()
}

/// Parse canonical `(line1_norm, unit_norm)` without locality normalization or UUID hashing.
pub fn parse_street_and_unit_norm(
    first_line: Option<&str>,
    second_line: Option<&str>,
) -> (Option<String>, String) {
    let unit = unit_decision(first_line, second_line);
    let street = street_norm_from_text(&unit.street_text);
    (street, unit.unit)
}

/// Return the street portion with detected unit prefixes/suffixes peeled off.
pub(crate) fn unit_decision_street_text(
    first_line: Option<&str>,
    second_line: Option<&str>,
) -> String {
    unit_decision(first_line, second_line).street_text
}

pub fn canonicalize_address(
    first_line: Option<&str>,
    second_line: Option<&str>,
    city: Option<&str>,
    state: Option<&str>,
    zip: Option<&str>,
    country: Option<&str>,
) -> CanonicalAddress {
    let unit = unit_decision(first_line, second_line);
    let street = street_norm_from_text(&unit.street_text);
    let city = city_norm(city);
    let state = state_code(state);
    let zip5 = zip5_norm(zip);
    let country = country_code(country);
    let identity = |line: Option<&str>, suite: &str, city: Option<&str>| {
        identity_key_v1(
            line,
            suite,
            city,
            state.as_deref(),
            zip5.as_deref(),
            &country,
        )
    };
    let identity_key = identity(street.as_deref(), &unit.unit, city.as_deref());
    let address_key = key_from_identity(identity_key.as_deref());

    // A premise omits the unit. An inline unit may still be part of the office street.
    let premise_identity_key = if unit.unit.is_empty()
        && let Some(inline) = inline_trailing_unit_decision(&unit.street_text, true)
    {
        identity(
            street_norm_from_text(&inline.street_text).as_deref(),
            "",
            None,
        )
    } else if unit.unit.is_empty() && street.is_some() {
        identity_key.clone()
    } else {
        identity(street.as_deref(), "", None)
    };
    let premise_key = if premise_identity_key == identity_key {
        address_key.clone()
    } else {
        key_from_identity(premise_identity_key.as_deref())
    };
    CanonicalAddress {
        address_key,
        identity_key,
        premise_key,
        premise_identity_key,
        line1_norm: street,
        unit_norm: unit.unit,
        city_norm: city,
        state_code: state.map(|value| value.chars().take(32).collect()),
        zip5,
        zip4: zip4_norm(zip),
        country_code: country,
    }
}

pub fn decode_copy_field(value: &str) -> Option<String> {
    if value == "\\N" {
        return None;
    }
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('b') => out.push('\u{0008}'),
            Some('f') => out.push('\u{000c}'),
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('v') => out.push('\u{000b}'),
            Some('\\') => out.push('\\'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    Some(out)
}

fn canonicalize_copy_line<W: Write>(writer: &mut W, line: &str) -> io::Result<()> {
    let fields: Vec<Option<String>> = line
        .trim_end_matches(['\r', '\n'])
        .split('\t')
        .map(decode_copy_field)
        .collect();
    if fields.len() != 9 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "address canonical COPY row has {} fields, expected 9",
                fields.len()
            ),
        ));
    }
    let canonical = canonicalize_address(
        fields[3].as_deref(),
        fields[4].as_deref(),
        fields[5].as_deref(),
        fields[6].as_deref(),
        fields[7].as_deref(),
        fields[8].as_deref(),
    );
    let address_key = fields[2].as_deref().or(canonical.address_key.as_deref());
    write_copy_text_fields(
        writer,
        &[
            fields[0].as_deref(),
            fields[1].as_deref(),
            fields[2].as_deref(),
            address_key,
            canonical.address_key.as_deref(),
            canonical.identity_key.as_deref(),
            canonical.premise_key.as_deref(),
            canonical.line1_norm.as_deref(),
            Some(&canonical.unit_norm),
            canonical.city_norm.as_deref(),
            canonical.state_code.as_deref(),
            canonical.zip5.as_deref(),
            canonical.zip4.as_deref(),
            Some(&canonical.country_code),
            fields[3].as_deref(),
            fields[4].as_deref(),
            fields[5].as_deref(),
            fields[6].as_deref(),
            fields[7].as_deref(),
        ],
    )
}

pub fn canonicalize_copy_file(input_path: &Path, output_path: &Path) -> io::Result<()> {
    let input = BufReader::new(File::open(input_path)?);
    let mut writer = BufWriter::with_capacity(256 * 1024, File::create(output_path)?);
    let mut chunk = Vec::with_capacity(16_384);
    for line in input.lines() {
        chunk.push(line?);
        if chunk.len() == 16_384 {
            flush_canonicalize_copy_chunk(&mut writer, &chunk)?;
            chunk.clear();
        }
    }
    if !chunk.is_empty() {
        flush_canonicalize_copy_chunk(&mut writer, &chunk)?;
    }
    writer.flush()
}

fn flush_canonicalize_copy_chunk<W: Write>(writer: &mut W, lines: &[String]) -> io::Result<()> {
    let encoded: Vec<Vec<u8>> = lines
        .par_iter()
        .map(|line| {
            let mut buffer = Vec::with_capacity(256);
            canonicalize_copy_line(&mut buffer, line)?;
            Ok(buffer)
        })
        .collect::<io::Result<Vec<_>>>()?;
    for row in encoded {
        writer.write_all(&row)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    const GOLDEN: &str = include_str!("../../../tests/fixtures/address_canonical_golden.json");

    #[test]
    fn canonicalizes_explicit_golden_cases() {
        let payload: Value = serde_json::from_str(GOLDEN).unwrap();
        let cases = payload["explicit_cases"].as_array().unwrap();
        assert!(cases.len() >= 270);
        for case in cases {
            let get = |key: &str| case.get(key).and_then(|value| value.as_str());
            let result = canonicalize_address(
                get("first_line"),
                get("second_line"),
                get("city"),
                get("state"),
                get("zip"),
                get("country"),
            );
            assert_eq!(
                result.identity_key.as_deref(),
                get("expected_identity_key"),
                "{}",
                get("id").unwrap_or("<missing>")
            );
            assert_eq!(
                result.address_key.as_deref(),
                get("expected_address_key"),
                "{}",
                get("id").unwrap_or("<missing>")
            );
            assert_eq!(
                result.premise_identity_key.as_deref(),
                get("expected_premise_identity_key"),
                "{}",
                get("id").unwrap_or("<missing>")
            );
            assert_eq!(
                result.premise_key.as_deref(),
                get("expected_premise_key"),
                "{}",
                get("id").unwrap_or("<missing>")
            );
        }
    }

    #[test]
    fn shares_normalized_fields_without_losing_office_or_premise_precision() {
        let address = |street, unit, country| {
            canonicalize_address(
                street,
                unit,
                Some("Example City"),
                Some("Massachusetts"),
                Some("2138"),
                Some(country),
            )
        };
        let bare = address(Some("123 Main Street"), None, "United States");
        assert_eq!(
            bare.identity_key.as_deref(),
            Some("v2|123mainst|||MA|02138|US|street")
        );
        assert_eq!(bare.premise_key, bare.address_key);
        for office in [
            address(Some("123 Main Street"), Some("Suite 42"), "US"),
            address(Some("123 Main St 42"), None, "USA"),
        ] {
            assert!(office.address_key.is_some());
            assert_ne!(office.address_key, bare.address_key);
            assert_eq!(office.premise_key, bare.address_key);
            assert_eq!(office.premise_identity_key, bare.identity_key);
        }

        let city = address(None, None, "US");
        assert_eq!(
            city.identity_key.as_deref(),
            Some("v2|||examplecity|MA|02138|US|city_zip")
        );
        assert!(city.premise_key.is_none());
        assert!(city.premise_identity_key.is_none());
        let foreign = address(Some("123 Main Street"), Some("Suite 42"), "CA");
        assert!(foreign.address_key.is_none());
        assert!(foreign.premise_key.is_none());
    }

    #[test]
    fn exposes_canonical_version_payload() {
        let payload: Value = serde_json::from_str(&canon_version_json()).unwrap();
        assert_eq!(payload["identity_version"], ADDRESS_IDENTITY_VERSION);
        assert_eq!(payload["identity_prefix"], ADDRESS_IDENTITY_PREFIX);
        assert_eq!(payload["ruleset_version"], ADDRESS_CANON_RULESET_VERSION);
        assert_eq!(payload["pub28_sha256"].as_str().unwrap().len(), 64);
    }

    #[test]
    fn canonicalizes_postgres_copy_line() {
        let line =
            "1\t(0,1)\t\\N\t27 Dr Mellichamp Dr\u{00a0}Ste 100\t\\N\tBLUFFTON\tSC\t29910\tUS";
        let mut output = Vec::new();
        canonicalize_copy_line(&mut output, line).unwrap();
        let output = String::from_utf8(output).unwrap();
        let fields: Vec<&str> = output.trim_end().split('\t').collect();
        assert_eq!(fields[0], "1");
        assert_eq!(fields[1], "(0,1)");
        assert_eq!(fields[3], "3e3ea29f-8c26-17ba-dcc8-74424e66fd32");
        assert_eq!(fields[5], "v2|27drmellichampdr|ste100||SC|29910|US|street");
    }

    #[test]
    fn decodes_postgres_copy_control_escapes() {
        assert_eq!(
            decode_copy_field(r"a\b\f\v\t\n\r\\"),
            Some("a\u{0008}\u{000c}\u{000b}\t\n\r\\".to_owned()),
        );
    }

    #[test]
    fn candidate_units_are_deduplicated_without_reinterpreting_suffixes() {
        assert!(v7::is_spaced_suffix_prefix_v7("ste"));
        assert!(v7::is_spaced_suffix_prefix_v7("apt"));
        assert!(!v7::is_spaced_suffix_prefix_v7("dept"));
        assert_eq!(v7::normalize_unit_value_v7("ste", "2 b").0, "ste2b");
        assert_eq!(v7::normalize_unit_value_v7("apt", "2 b").0, "apt2b");
        assert_eq!(v7::normalize_unit_value_v7("dept", "2 b").0, "");

        let street = " 123 main st ste 7 ".to_owned();
        assert_eq!(
            tail_unit(&street).map(|tail| tail.0),
            Some("ste7".to_owned())
        );
        assert_eq!(strip_duplicate_tail_unit(street, "ste7"), " 123 main st");
        assert_eq!(
            strip_duplicate_tail_unit("123 main st".to_owned(), ""),
            "123 main st"
        );
        assert_eq!(
            strip_duplicate_tail_unit("123 main st ste 7".to_owned(), "apt7"),
            "123 main st ste 7"
        );
    }

    #[test]
    fn canonicalizes_ordinal_and_saint_tokens() {
        assert!(std::panic::catch_unwind(|| assignment_body("", "MISSING")).is_err());
        assert!(std::panic::catch_unwind(|| assignment_body("MISSING = []", "MISSING")).is_err());
        assert_eq!(numeric_ordinal_value("1xst"), None);
        assert_eq!(ordinal_h_typo_value("1xh"), None);
        assert!(repeated_bare_line2_unit_decision("123 main st ste 7", "7").is_some());
        assert_eq!(
            street_norm(Some("200 14 St"), None),
            street_norm(Some("200 14th St"), None)
        );
        assert_eq!(
            street_norm(Some("200 14h St"), None),
            street_norm(Some("200 14th St"), None)
        );
        assert_eq!(
            street_norm(Some("200 First Ave"), None),
            street_norm(Some("200 1st Ave"), None)
        );
        assert_eq!(
            street_norm(Some("200 Saint Clair Ave"), None),
            street_norm(Some("200 St Clair Ave"), None)
        );
        assert_ne!(
            street_norm(Some("14H Main St"), None),
            street_norm(Some("14 Main St"), None)
        );
    }

    #[test]
    fn preserves_unit_like_city_zip_values() {
        let dept_1234 = canonicalize_address(
            Some("DEPARTMENT 1234"),
            Some(""),
            Some("KNOXVILLE"),
            Some("TN"),
            Some("37995"),
            Some("US"),
        );
        let dept_5678 = canonicalize_address(
            Some("DEPARTMENT 5678"),
            Some(""),
            Some("KNOXVILLE"),
            Some("TN"),
            Some("37995"),
            Some("US"),
        );

        assert_eq!(
            dept_1234.identity_key.as_deref(),
            Some("v2||dept1234|knoxville|TN|37995|US|city_zip")
        );
        assert_eq!(
            dept_5678.identity_key.as_deref(),
            Some("v2||dept5678|knoxville|TN|37995|US|city_zip")
        );
        assert_ne!(dept_1234.address_key, dept_5678.address_key);
    }

    #[test]
    fn pads_short_zip_and_rejects_unknown_state() {
        let padded_zip = canonicalize_address(
            Some("1 Main St"),
            Some(""),
            Some("Cambridge"),
            Some("MA"),
            Some("2138"),
            Some("US"),
        );
        let unknown_state = canonicalize_address(
            Some("1 Main St"),
            Some(""),
            Some("Los Angeles"),
            Some("calif"),
            Some("90001"),
            Some("US"),
        );

        assert_eq!(
            padded_zip.identity_key.as_deref(),
            Some("v2|1mainst|||MA|02138|US|street")
        );
        assert!(unknown_state.identity_key.is_none());
        assert!(unknown_state.address_key.is_none());
    }

    #[test]
    fn canonicalizes_floor_hyphen_actual_npi_case_like_python_and_sql() {
        let result = canonicalize_address(
            Some("519 S. ROSELLE RD."),
            Some("2ND FLOOR-PULMANARY"),
            Some("SCHAUMBURG"),
            Some("IL"),
            Some("601932925"),
            Some("US"),
        );
        assert_eq!(
            result.identity_key.as_deref(),
            Some("v2|519srosellerd|||IL|60193|US|street")
        );
    }

    #[test]
    fn normalizes_unit_value_with_whitespace_before_trailing_punctuation_like_python_and_sql() {
        let result = canonicalize_address(
            Some("4344 CONVOY ST."),
            Some("STE T ."),
            Some("SAN DIEGO"),
            Some("CA"),
            Some("921113737"),
            Some("US"),
        );
        assert_eq!(
            result.identity_key.as_deref(),
            Some("v2|4344convoyst|stet||CA|92111|US|street")
        );
        assert_eq!(
            result.identity_key,
            canonicalize_address(
                Some("4344 CONVOY ST"),
                Some("STE T"),
                Some("SAN DIEGO"),
                Some("CA"),
                Some("92111"),
                Some("US"),
            )
            .identity_key
        );
    }

    #[test]
    fn canon_v7_unifies_diacritics_compound_units_po_boxes_and_guards_false_merges() {
        let po_hash = canonicalize_address(
            Some("PO Box #10200"),
            None,
            Some("Example City"),
            Some("TX"),
            Some("75001"),
            Some("US"),
        );
        let po_plain = canonicalize_address(
            Some("Post Office Box 10200"),
            None,
            Some("Example City"),
            Some("TX"),
            Some("75001"),
            Some("US"),
        );
        assert_eq!(po_hash.identity_key, po_plain.identity_key);

        let multi_a = canonicalize_address(
            Some("200 NE Pine St Fl 4"),
            Some("Bldg 2"),
            Some("Example City"),
            Some("OR"),
            Some("97001"),
            Some("US"),
        );
        let multi_b = canonicalize_address(
            Some("200 NE Pine St Bldg 2 Flr 4"),
            None,
            Some("Example City"),
            Some("OR"),
            Some("97001"),
            Some("US"),
        );
        assert_eq!(multi_a.identity_key, multi_b.identity_key);
        assert_eq!(multi_a.unit_norm, "bldg2");

        let diacritic = canonicalize_address(
            Some("500 N La Cañada Dr"),
            None,
            Some("Example City"),
            Some("AZ"),
            Some("85001"),
            Some("US"),
        );
        let ascii = canonicalize_address(
            Some("500 N La Canada Dr"),
            None,
            Some("Example City"),
            Some("AZ"),
            Some("85001"),
            Some("US"),
        );
        assert_eq!(diacritic.identity_key, ascii.identity_key);

        let pharmacy = canonicalize_address(
            Some("100 Oak Rd"),
            Some("PHARMACY"),
            Some("Example City"),
            Some("TX"),
            Some("75001"),
            Some("US"),
        );
        let bare = canonicalize_address(
            Some("100 Oak Rd"),
            None,
            Some("Example City"),
            Some("TX"),
            Some("75001"),
            Some("US"),
        );
        assert_eq!(pharmacy.identity_key, bare.identity_key);

        let leading_zero = canonicalize_address(
            Some("0100 SW Maple St"),
            None,
            Some("Example City"),
            Some("OR"),
            Some("97001"),
            Some("US"),
        );
        let without_zero = canonicalize_address(
            Some("100 SW Maple St"),
            None,
            Some("Example City"),
            Some("OR"),
            Some("97001"),
            Some("US"),
        );
        assert_ne!(
            leading_zero.premise_identity_key,
            without_zero.premise_identity_key
        );

        let rural_a = canonicalize_address(
            Some("HC 1 Box 100"),
            None,
            Some("Example City"),
            Some("PR"),
            Some("00601"),
            Some("US"),
        );
        let rural_b = canonicalize_address(
            Some("HC 1 Box 200"),
            None,
            Some("Example City"),
            Some("PR"),
            Some("00601"),
            Some("US"),
        );
        assert_ne!(rural_a.premise_identity_key, rural_b.premise_identity_key);

        let fm_a = canonicalize_address(
            Some("1200 Farm To Market Road 500"),
            None,
            Some("Example City"),
            Some("TX"),
            Some("75001"),
            Some("US"),
        );
        let fm_b = canonicalize_address(
            Some("1200 Farm To Market Road 600"),
            None,
            Some("Example City"),
            Some("TX"),
            Some("75001"),
            Some("US"),
        );
        assert_ne!(fm_a.premise_identity_key, fm_b.premise_identity_key);
    }

    #[test]
    fn normalizes_inline_trailing_units_and_preserves_routes_grids_and_directionals() {
        let bare = canonicalize_address(
            Some("1521 GULL RD 146 E"),
            None,
            Some("KALAMAZOO"),
            Some("MI"),
            Some("49048"),
            Some("US"),
        );
        let labeled = canonicalize_address(
            Some("1521 GULL RD STE 146E"),
            None,
            Some("KALAMAZOO"),
            Some("MI"),
            Some("49048"),
            Some("US"),
        );
        assert_eq!(bare.unit_norm, "");
        assert_eq!(bare.premise_key, labeled.premise_key);
        assert_eq!(
            bare.premise_identity_key.as_deref(),
            Some("v2|1521gullrd|||MI|49048|US|street")
        );

        let ct = canonicalize_address(
            Some("3711 ELMSLEY CT 101"),
            None,
            Some("RICHMOND"),
            Some("VA"),
            Some("23233"),
            Some("US"),
        );
        assert_eq!(ct.unit_norm, "");
        assert_eq!(
            ct.premise_identity_key.as_deref(),
            Some("v2|3711elmsleyct|||VA|23233|US|street")
        );

        let letter = canonicalize_address(
            Some("5629 STADIUM DR A"),
            None,
            Some("KALAMAZOO"),
            Some("MI"),
            Some("49009"),
            Some("US"),
        );
        assert_eq!(letter.unit_norm, "");
        assert_eq!(
            letter.premise_identity_key.as_deref(),
            Some("v2|5629stadiumdr|||MI|49009|US|street")
        );

        let post_dir_unit = canonicalize_address(
            Some("100 M ST NW 400"),
            None,
            Some("WASHINGTON"),
            Some("DC"),
            Some("20001"),
            Some("US"),
        );
        assert_eq!(post_dir_unit.unit_norm, "");
        assert_eq!(
            post_dir_unit.premise_identity_key.as_deref(),
            Some("v2|100mstnw|||DC|20001|US|street")
        );

        for untouched in [
            "100 M 55",
            "100 US 131",
            "100 I 94",
            "100 SR 7",
            "100 SH 6",
            "100 CR 12",
            "100 FM 1960",
            "100 HWY 55",
            "1234 COUNTY RD 12",
            "500 CO RD 45",
            "700 STATE RD 7",
            "800 ST RD 7",
            "900 TWP RD 42",
            "2965 W 3500 S",
            "12391 S 4000 W",
            "100 MAIN ST E",
            "100 M ST NW",
            "100 MAIN ST 1ST",
        ] {
            let res = canonicalize_address(
                Some(untouched),
                None,
                Some("TESTVILLE"),
                Some("MI"),
                Some("48104"),
                Some("US"),
            );
            assert_eq!(
                res.premise_identity_key, res.identity_key,
                "should not strip inline unit from {untouched}"
            );
        }

        let five_word = canonicalize_address(
            Some("15000 FIVE MILE RD"),
            None,
            Some("LIVONIA"),
            Some("MI"),
            Some("48154"),
            Some("US"),
        );
        let five_num = canonicalize_address(
            Some("15000 5 MILE RD"),
            None,
            Some("LIVONIA"),
            Some("MI"),
            Some("48154"),
            Some("US"),
        );
        assert_eq!(five_word.premise_key, five_num.premise_key);
        assert_eq!(
            five_word.premise_identity_key.as_deref(),
            Some("v2|150005milerd|||MI|48154|US|street")
        );
        let two_rivers = canonicalize_address(
            Some("100 TWO RIVERS DR"),
            None,
            Some("TESTVILLE"),
            Some("MI"),
            Some("48104"),
            Some("US"),
        );
        assert_eq!(
            two_rivers.premise_identity_key.as_deref(),
            Some("v2|100tworiversdr|||MI|48104|US|street")
        );
    }

    #[test]
    fn canon_v7_preserves_compound_unit_separators_and_guards_spaced_digits() {
        let canon = |l1: &str, l2: &str| {
            canonicalize_address(
                Some(l1),
                Some(l2),
                Some("Austin"),
                Some("TX"),
                Some("78701"),
                Some("US"),
            )
        };
        for (left, right, expected) in [
            ("Ste 1 & 2", "Ste 1-2", "ste1-2"),
            ("Ste 1/2", "Ste 01 & 02", "ste1-2"),
            ("Ste 10/12", "Ste 10-12", "ste10-12"),
            ("Ste 10 & 12", "Ste 10& 12", "ste10-12"),
            ("Ste 331&332", "Ste 331-332", "ste331-332"),
            ("Ste A & B", "Ste A-B", "stea-b"),
            ("Ste 1A-2B", "Ste 1-A & 2-B", "ste1a-2b"),
            ("Ste 10-12 North", "Ste 10/12 N", "ste10-12n"),
            ("Ste 10 & 12 N", "Ste 10-12 North", "ste10-12n"),
            ("Ste 1-A", "Ste 1A", "ste1a"),
            ("Ste 1 A", "Ste 1A", "ste1a"),
            ("Ste B-200", "Ste B200", "steb200"),
            ("Ste B 200", "Ste B200", "steb200"),
            ("Ste 200-AB", "Ste 200AB", "ste200ab"),
            ("Ste 100-North", "Ste 100N", "ste100n"),
        ] {
            let a = canon("100 Main St", left);
            let b = canon("100 Main St", right);
            assert_eq!(a.unit_norm, expected, "left={left}");
            assert_eq!(b.unit_norm, expected, "right={right}");
            assert_eq!(a.identity_key, b.identity_key, "{left} vs {right}");
        }
        for (left, right) in [
            ("Ste 1 & 2", "Ste 12"),
            ("Ste 10/12", "Ste 1012"),
            ("Ste 10-12", "Ste 1012"),
            ("Ste A & B", "Ste AB"),
            ("Ste 1A-2B", "Ste 1A2B"),
            ("Ste 10-12 North", "Ste 1012 North"),
            ("Ste 2-8/2-9", "Ste 2829"),
            ("Ste 1 2", "Ste 12"),
            ("Fl 1 2", "Fl 12"),
            ("Bldg 3 4", "Bldg 34"),
            ("Apt 3 5", "Apt 35"),
        ] {
            let a = canon("100 Main St", left);
            let b = canon("100 Main St", right);
            assert_ne!(
                a.identity_key, b.identity_key,
                "must stay distinct: {left} vs {right}"
            );
        }
    }

    #[test]
    fn canon_v8_strips_noise_subpremises_and_guards_containers_highways_and_lockboxes() {
        let canon = |l1: &str, l2: &str| {
            canonicalize_address(
                Some(l1),
                Some(l2),
                Some("Austin"),
                Some("TX"),
                Some("78701"),
                Some("US"),
            )
        };
        for ((l1a, l2a), (l1b, l2b)) in [
            (("100 Main St", "Floor 3"), ("100 Main St", "")),
            (("100 Main St", "9th & 12th Floor"), ("100 Main St", "")),
            (
                ("100 Main St", "6th, 7th and 8th Floors"),
                ("100 Main St", ""),
            ),
            (("100 Main St", "Floors 1 and 2"), ("100 Main St", "")),
            (
                ("100 Main St, 2nd Floor East Wing Suite 208", ""),
                ("100 Main St", "Suite 208"),
            ),
            (("100 Main St", "5th Flr D Wing"), ("100 Main St", "")),
            (
                ("100 Main St, Office 200", ""),
                ("100 Main St", "Suite 200"),
            ),
            (("100 Main St, Office", ""), ("100 Main St", "")),
            (
                ("100 Main St, Building A, Suite 200", ""),
                ("100 Main St, Suite 200", "Building A"),
            ),
            (
                ("100 Main St, Building A", "Suite 200"),
                ("100 Main St", "Building A, Suite 200"),
            ),
            (
                ("100 Main St, Tower 1 Apt 1407", ""),
                ("100 Main St", "Tower 1, Apt 1407"),
            ),
            (
                ("100 Main St, Pavilion B, Suite 300", ""),
                ("100 Main St", "Pavilion B, Suite 300"),
            ),
            (("100 Main St, Mail Stop 196", ""), ("100 Main St", "")),
            (("100 Main St, M/S 123", ""), ("100 Main St", "")),
            (("100 Main St, # MS 8414", ""), ("100 Main St", "")),
            (("100 Main St, PMB # 84", ""), ("100 Main St", "PMB 84")),
            (
                ("100 Main St, Ste 320 PMB 236", ""),
                ("100 Main St", "Suite 320, PMB 236"),
            ),
            (("100 Main St, Hangar 4", ""), ("100 Main St", "")),
        ] {
            assert_eq!(
                canon(l1a, l2a).identity_key,
                canon(l1b, l2b).identity_key,
                "expected match: ({l1a:?}, {l2a:?}) vs ({l1b:?}, {l2b:?})"
            );
        }
        for ((l1a, l2a), (l1b, l2b)) in [
            (("100 Main St", "Building A"), ("100 Main St", "")),
            (("100 Main St", "Building A"), ("100 Main St", "Building B")),
            (
                ("100 Main St", "Building A, Suite 200"),
                ("100 Main St", "Building B, Suite 200"),
            ),
            (
                ("100 Main St", "Tower 1, Suite 10"),
                ("100 Main St", "Tower 2, Suite 10"),
            ),
            (("100 Main St", "Room 405"), ("100 Main St", "Room 406")),
            (("100 Main St", "PMB 84"), ("100 Main St", "")),
            (("100 Main St", "Tower 1"), ("100 Main St", "")),
            (("100 Main St", "Pavilion B"), ("100 Main St", "")),
            (("334-A MS 15 S", ""), ("334-A MS 16 S", "")),
            (("100 Red Wing Rd", ""), ("100 Blue Wing Rd", "")),
            (("100 East Wing", ""), ("100 West Wing", "")),
            (("100 Ocean Front, Ste 200", ""), ("100 Ocean, Ste 200", "")),
            (("DEPARTMENT 1234", ""), ("DEPARTMENT 5678", "")),
        ] {
            assert_ne!(
                canon(l1a, l2a).identity_key,
                canon(l1b, l2b).identity_key,
                "expected distinct: ({l1a:?}, {l2a:?}) vs ({l1b:?}, {l2b:?})"
            );
        }
    }
}
