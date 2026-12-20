//! Zero-regex linear-time text scanners mirroring `api/npi_address_unit_signature.py`.

use crate::address_canon::{
    dir_word_to_letter, floor_value_norm_v7, fold_address_text, street_suffix_contains,
    wing_value_norm_v7,
};
use std::collections::BTreeSet;

pub(super) const PLACEHOLDER_UNIT_VALUES: &[&str] =
    &["range", "na", "none", "null", "tbd", "unknown", "xxx"];

pub(super) const STREET_SUFFIX_NEG_AHEAD_WORDS: &[&str] = &[
    "st",
    "street",
    "rd",
    "road",
    "ave",
    "avenue",
    "blvd",
    "boulevard",
    "dr",
    "drive",
    "ln",
    "lane",
    "ct",
    "court",
    "cir",
    "circle",
    "way",
    "pl",
    "place",
    "pkwy",
    "parkway",
    "hwy",
    "highway",
    "ter",
    "terrace",
    "trl",
    "trail",
    "loop",
    "sq",
    "square",
    "pike",
    "expy",
    "fwy",
];

pub(super) const FLOOR_WORDS: &[&str] = &[
    "floors", "floor", "flrs", "flr", "fl", "levels", "level", "lvls", "lvl",
];

pub(super) const ORDINAL_WORDS: &[(&str, &str)] = &[
    ("seventeenth", "17"),
    ("thirteenth", "13"),
    ("fourteenth", "14"),
    ("eighteenth", "18"),
    ("nineteenth", "19"),
    ("fifteenth", "15"),
    ("sixteenth", "16"),
    ("twentieth", "20"),
    ("thirtieth", "30"),
    ("eleventh", "11"),
    ("twelfth", "12"),
    ("seventh", "7"),
    ("second", "2"),
    ("fourth", "4"),
    ("eighth", "8"),
    ("first", "1"),
    ("third", "3"),
    ("fifth", "5"),
    ("sixth", "6"),
    ("ninth", "9"),
    ("tenth", "10"),
];

pub(super) const CARDINAL_FLOOR_WORDS: &[(&str, &str)] = &[
    ("seventeen", "17"),
    ("thirteen", "13"),
    ("fourteen", "14"),
    ("eighteen", "18"),
    ("nineteen", "19"),
    ("fifteen", "15"),
    ("sixteen", "16"),
    ("eleven", "11"),
    ("twelve", "12"),
    ("twenty", "20"),
    ("thirty", "30"),
    ("three", "3"),
    ("seven", "7"),
    ("eight", "8"),
    ("four", "4"),
    ("five", "5"),
    ("nine", "9"),
    ("one", "1"),
    ("two", "2"),
    ("six", "6"),
    ("ten", "10"),
];

const NAMED_CONTAINER_UNIT_EXCLUDED: &[&str] = &[
    "ste",
    "suite",
    "suites",
    "unit",
    "units",
    "apt",
    "apts",
    "apartment",
    "apartments",
    "rm",
    "room",
    "rooms",
    "ofc",
    "office",
    "fl",
    "flr",
    "flrs",
    "floor",
    "floors",
    "lvl",
    "lvls",
    "level",
    "levels",
    "wing",
    "wings",
    "bldg",
    "bldgs",
    "building",
    "buildings",
    "twr",
    "twrs",
    "tower",
    "towers",
    "pav",
    "pavilion",
    "annex",
    "plaza",
    "pmb",
    "no",
    "num",
    "number",
    "the",
    "at",
    "in",
    "of",
    "on",
    "and",
    "or",
    "to",
    "for",
    "by",
    "with",
    "from",
];

const NON_TENANT_VALUE_WORDS: &[&str] = &[
    "building",
    "bldg",
    "buildings",
    "bldgs",
    "tower",
    "twr",
    "towers",
    "twrs",
    "pavilion",
    "pav",
    "plaza",
    "annex",
    "center",
    "park",
    "complex",
    "suite",
    "ste",
    "suites",
    "unit",
    "units",
    "room",
    "rm",
    "rooms",
    "apt",
    "apartment",
    "apartments",
    "office",
    "ofc",
    "floor",
    "fl",
    "flr",
    "floors",
    "level",
    "lvl",
    "levels",
    "wing",
    "wings",
    "pmb",
    "north",
    "south",
    "east",
    "west",
];

const COMPOUND_COMMA_UNIT_WORDS: &[&str] = &[
    "ste",
    "suite",
    "suites",
    "unit",
    "units",
    "apt",
    "apts",
    "apartment",
    "apartments",
    "rm",
    "room",
    "rooms",
    "bldg",
    "bldgs",
    "building",
    "buildings",
    "twr",
    "twrs",
    "tower",
    "towers",
    "pav",
    "pavilion",
    "fl",
    "flr",
    "flrs",
    "floor",
    "floors",
    "lvl",
    "lvls",
    "level",
    "levels",
    "wing",
    "wings",
    "north",
    "south",
    "east",
    "west",
    "ne",
    "nw",
    "se",
    "sw",
    "central",
    "main",
    "pmb",
    "basement",
    "mezzanine",
    "penthouse",
];

const TENANT_STOP_KEYWORDS: &[&str] = &[
    "ste",
    "suite",
    "suites",
    "unit",
    "units",
    "room",
    "rooms",
    "rm",
    "apt",
    "apts",
    "apartment",
    "apartments",
    "office",
    "ofc",
    "pmb",
    "bldg",
    "bldgs",
    "building",
    "buildings",
    "twr",
    "twrs",
    "tower",
    "towers",
    "pav",
    "pavilion",
    "fl",
    "flr",
    "flrs",
    "floor",
    "floors",
    "lvl",
    "lvls",
    "level",
    "levels",
    "wing",
    "wings",
];

const UNIT_SURFACE_START_WORDS: &[&str] = &[
    "ste",
    "suite",
    "suites",
    "unit",
    "units",
    "apt",
    "apts",
    "apartment",
    "apartments",
    "rm",
    "room",
    "rooms",
    "pmb",
    "bldg",
    "bldgs",
    "building",
    "buildings",
    "twr",
    "twrs",
    "tower",
    "towers",
    "pav",
    "pavilion",
    "floors",
    "floor",
    "flrs",
    "flr",
    "fl",
    "levels",
    "level",
    "lvls",
    "lvl",
    "wing",
    "wings",
    "basement",
    "mezzanine",
    "penthouse",
];

const WING_DIRECTIONAL_WORDS: &[&str] = &[
    "northeast",
    "northwest",
    "southeast",
    "southwest",
    "north",
    "south",
    "east",
    "west",
    "ne",
    "nw",
    "se",
    "sw",
];

const CONTAINER_ROMAN_AND_DIR_WORDS: &[&str] = &[
    "northeast",
    "northwest",
    "southeast",
    "southwest",
    "north",
    "south",
    "east",
    "west",
    "viii",
    "iii",
    "vii",
    "ii",
    "iv",
    "vi",
    "ix",
    "ne",
    "nw",
    "se",
    "sw",
];

const PRECEDING_FLOOR_CONTEXT_WORDS: &[&str] = &[
    "ste",
    "suite",
    "unit",
    "apt",
    "apartment",
    "rm",
    "room",
    "bldg",
    "building",
    "twr",
    "tower",
    "ofc",
    "office",
    "no",
    "num",
    "number",
    "hwy",
    "highway",
    "route",
    "rte",
    "rt",
    "rd",
    "road",
    "ave",
    "avenue",
    "st",
    "street",
    "blvd",
    "boulevard",
    "dr",
    "drive",
    "pkwy",
    "parkway",
    "fwy",
    "expy",
    "cr",
    "sr",
    "fm",
];

const PRECEDING_UNIT_DESIGNATOR_WORDS: &[&str] = &[
    "ste",
    "suite",
    "unit",
    "apt",
    "apartment",
    "rm",
    "room",
    "bldg",
    "building",
    "twr",
    "tower",
    "ofc",
    "office",
];

#[inline]
pub(super) fn is_py_word_char(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_'
}

#[inline]
pub(super) fn is_wb_at(text: &str, pos: usize) -> bool {
    let before = text[..pos].chars().next_back().is_some_and(is_py_word_char);
    let after = text[pos..].chars().next().is_some_and(is_py_word_char);
    before != after
}

#[inline]
pub(super) fn is_wb_before(text: &str, pos: usize) -> bool {
    text[..pos]
        .chars()
        .next_back()
        .is_none_or(|ch| !is_py_word_char(ch))
}

#[inline]
pub(super) fn is_wb_after(text: &str, pos: usize) -> bool {
    text[pos..]
        .chars()
        .next()
        .is_none_or(|ch| !is_py_word_char(ch))
}

#[inline]
pub(super) fn is_wb_or_digit_or_hash_after(text: &str, pos: usize) -> bool {
    match text[pos..].chars().next() {
        None => true,
        Some(ch) => !is_py_word_char(ch) || ch.is_ascii_digit() || ch == '#',
    }
}

#[inline]
pub(super) fn skip_ws(text: &str, mut pos: usize) -> usize {
    while let Some(ch) = text[pos..].chars().next() {
        if ch.is_whitespace() {
            pos += ch.len_utf8();
        } else {
            break;
        }
    }
    pos
}

#[inline]
pub(super) fn skip_hspace(text: &str, mut pos: usize) -> usize {
    let bytes = text.as_bytes();
    while pos < bytes.len() && (bytes[pos] == b' ' || bytes[pos] == b'\t') {
        pos += 1;
    }
    pos
}

#[inline]
pub(super) fn match_ascii_ci(text: &str, pos: usize, lit_lower: &str) -> Option<usize> {
    let end = pos + lit_lower.len();
    if end <= text.len() && text.as_bytes()[pos..end].eq_ignore_ascii_case(lit_lower.as_bytes()) {
        Some(end)
    } else {
        None
    }
}

#[inline]
pub(super) fn match_word_ci(text: &str, pos: usize, lit_lower: &str) -> Option<usize> {
    if !is_wb_before(text, pos) {
        return None;
    }
    let end = match_ascii_ci(text, pos, lit_lower)?;
    is_wb_after(text, end).then_some(end)
}

#[inline]
pub(super) fn match_any_word_ci(text: &str, pos: usize, words: &[&str]) -> Option<usize> {
    if !is_wb_before(text, pos) {
        return None;
    }
    let mut end = pos;
    let bytes = text.as_bytes();
    while end < bytes.len() && bytes[end].is_ascii_alphabetic() {
        end += 1;
    }
    if end == pos || !is_wb_after(text, end) {
        return None;
    }
    let candidate = &text[pos..end];
    words
        .iter()
        .any(|word| candidate.eq_ignore_ascii_case(word))
        .then_some(end)
}

#[inline]
pub(super) fn match_any_word_ci_slice<'a>(
    text: &'a str,
    pos: usize,
    words: &[&str],
) -> Option<(&'a str, usize)> {
    let end = match_any_word_ci(text, pos, words)?;
    Some((&text[pos..end], end))
}

#[inline]
pub(super) fn match_any_prefix_lookahead_ci(
    text: &str,
    pos: usize,
    words: &[&str],
) -> Option<usize> {
    if !is_wb_before(text, pos) {
        return None;
    }
    for word in words {
        if let Some(end) = match_ascii_ci(text, pos, word)
            && is_wb_or_digit_or_hash_after(text, end)
        {
            return Some(end);
        }
    }
    None
}

#[inline]
pub(super) fn is_placeholder_unit_value(value: &str) -> bool {
    PLACEHOLDER_UNIT_VALUES.contains(&value)
}

pub(super) fn has_street_suffix_ahead(text: &str, pos: usize) -> bool {
    let after_ws = skip_ws(text, pos);
    if after_ws == pos {
        return false;
    }
    match_any_word_ci(text, after_ws, STREET_SUFFIX_NEG_AHEAD_WORDS).is_some()
}

pub(super) fn blank_spans(text: &str, spans: &[(usize, usize)]) -> String {
    if spans.is_empty() {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    for (byte_idx, ch) in text.char_indices() {
        if spans
            .iter()
            .any(|&(start, end)| byte_idx >= start && byte_idx < end)
        {
            out.push('|');
        } else {
            out.push(ch);
        }
    }
    out
}

pub(super) fn floor_extra_norm(cleaned: &str) -> Option<&'static str> {
    if let Some((_, val)) = CARDINAL_FLOOR_WORDS
        .iter()
        .find(|(word, _)| *word == cleaned)
    {
        return Some(*val);
    }
    match cleaned {
        "ground" | "gnd" | "g" => Some("g"),
        "mezzanine" | "mezz" | "m" => Some("m"),
        "basement" | "bsmt" => Some("b"),
        "b1" => Some("b1"),
        "b2" => Some("b2"),
        "lower" | "ll" => Some("ll"),
        "upper" => Some("upper"),
        "penthouse" => Some("ph"),
        _ => None,
    }
}

pub(super) fn strip_leading_zeros(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut alpha_end = 0usize;
    while alpha_end < bytes.len() && bytes[alpha_end].is_ascii_lowercase() {
        alpha_end += 1;
    }
    let mut zero_end = alpha_end;
    while zero_end < bytes.len() && bytes[zero_end] == b'0' {
        zero_end += 1;
    }
    if zero_end == alpha_end || zero_end >= bytes.len() {
        return value.to_string();
    }
    let rest = &bytes[zero_end..];
    if !(b'1'..=b'9').contains(&rest[0]) {
        return value.to_string();
    }
    let mut digit_end = 1usize;
    while digit_end < rest.len() && rest[digit_end].is_ascii_digit() {
        digit_end += 1;
    }
    let valid_tail = digit_end == rest.len()
        || (digit_end + 1 == rest.len() && rest[digit_end].is_ascii_lowercase());
    if valid_tail {
        let mut out = String::with_capacity(alpha_end + rest.len());
        out.push_str(&value[..alpha_end]);
        out.push_str(&value[zero_end..]);
        out
    } else {
        value.to_string()
    }
}

pub(super) fn roman_to_arabic(value: &str) -> Option<&'static str> {
    match value {
        "ii" => Some("2"),
        "iii" => Some("3"),
        "iv" => Some("4"),
        "vi" => Some("6"),
        "vii" => Some("7"),
        "viii" => Some("8"),
        "ix" => Some("9"),
        _ => None,
    }
}

pub(super) fn norm_container_value(value: &str) -> String {
    let stripped = strip_leading_zeros(value);
    let mapped = roman_to_arabic(&stripped).unwrap_or(&stripped);
    dir_word_to_letter(mapped).unwrap_or(mapped).to_string()
}

pub(super) fn deglue_single_num_prefix(part: &str) -> &str {
    for prefix in ["number", "num", "nbr", "no"] {
        if let Some(rest) = part.strip_prefix(prefix)
            && rest.as_bytes().first().is_some_and(u8::is_ascii_digit)
        {
            return rest;
        }
    }
    part
}

pub(super) fn deglue_num_token(raw_val: &str) -> String {
    if let Some((left, right)) = raw_val.split_once('-') {
        format!(
            "{}-{}",
            deglue_single_num_prefix(left),
            deglue_single_num_prefix(right)
        )
    } else {
        deglue_single_num_prefix(raw_val).to_string()
    }
}

pub(super) fn is_preceding_context(prefix: &str, words: &[&str]) -> bool {
    let trimmed = prefix.trim_end_matches(char::is_whitespace);
    if trimmed.ends_with('#') {
        return true;
    }
    let without_dot = trimmed.strip_suffix('.').unwrap_or(trimmed);
    let mut word_start = without_dot.len();
    for (idx, ch) in without_dot.char_indices().rev() {
        if ch.is_ascii_alphabetic() {
            word_start = idx;
        } else {
            break;
        }
    }
    if word_start == without_dot.len() || !is_wb_before(without_dot, word_start) {
        return false;
    }
    let word = &without_dot[word_start..];
    words.iter().any(|cand| word.eq_ignore_ascii_case(cand))
}

pub(super) fn is_preceding_floor_context(prefix: &str) -> bool {
    is_preceding_context(prefix, PRECEDING_FLOOR_CONTEXT_WORDS)
}

pub(super) fn is_preceding_unit_designator(prefix: &str) -> bool {
    is_preceding_context(prefix, PRECEDING_UNIT_DESIGNATOR_WORDS)
}

pub(super) fn match_floor_prefix_delim(text: &str, pos: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    if pos >= bytes.len() {
        return None;
    }
    let after_dot = if bytes[pos] == b'.' { pos + 1 } else { pos };
    let after_ws1 = skip_ws(text, after_dot);
    if after_ws1 < bytes.len() && matches!(bytes[after_ws1], b':' | b'/' | b'#') {
        return Some(skip_ws(text, after_ws1 + 1));
    }
    if after_ws1 > after_dot {
        return Some(after_ws1);
    }
    if bytes[pos].is_ascii_digit() {
        return Some(pos);
    }
    None
}

pub(super) fn match_ordinal_suffix(text: &str, pos: usize) -> Option<usize> {
    for suffix in ["st", "nd", "rd", "th"] {
        if let Some(end) = match_ascii_ci(text, pos, suffix) {
            return Some(end);
        }
    }
    None
}

pub(super) fn match_floor_value_v7(text: &str, pos: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    if pos >= bytes.len() {
        return None;
    }
    if bytes[pos].is_ascii_digit() {
        let mut end = pos;
        while end < bytes.len() && bytes[end].is_ascii_digit() {
            end += 1;
        }
        if let Some(ord_end) = match_ordinal_suffix(text, end) {
            return Some(ord_end);
        }
        return Some(end);
    }
    for (word, _) in ORDINAL_WORDS {
        if let Some(end) = match_ascii_ci(text, pos, word) {
            return Some(end);
        }
    }
    if let Some(end) = match_ascii_ci(text, pos, "ground") {
        return Some(end);
    }
    match_ascii_ci(text, pos, "gnd")
}

pub(super) fn match_floor_endpt_candidates(text: &str, pos: usize) -> Vec<usize> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(4);
    if pos >= bytes.len() {
        return out;
    }
    let mut push_unique = |end: usize| {
        if !out.contains(&end) {
            out.push(end);
        }
    };
    // Ordered branches matching _FLOOR_ENDPT_PATTERN:
    // 1. 0*[0-9]{1,2}(?:st|nd|rd|th)?
    // 2. 0*[0-9]{1,2}[a-z]
    // 3. FLOOR_VALUE_V7_PATTERN ([0-9]+(?:st|nd|rd|th)? | ordinals | ground | gnd)
    // 4. cardinal words
    // 5. mezzanine|mezz|basement|bsmt|lower|upper|penthouse|ll|b1|b2|g|m
    if bytes[pos].is_ascii_digit() {
        let mut zeros = pos;
        while zeros < bytes.len() && bytes[zeros] == b'0' {
            zeros += 1;
        }
        let mut digits_end = zeros;
        while digits_end < bytes.len() && bytes[digits_end].is_ascii_digit() {
            digits_end += 1;
        }
        let total_digits = digits_end - pos;
        let non_zero_digits = digits_end - zeros;
        let fits_one_two = non_zero_digits <= 2 && total_digits >= 1;
        if fits_one_two {
            if let Some(ord_end) = match_ordinal_suffix(text, digits_end) {
                push_unique(ord_end);
            }
            push_unique(digits_end);
            if digits_end < bytes.len() && bytes[digits_end].is_ascii_alphabetic() {
                push_unique(digits_end + 1);
            }
        }
        // Fallback to FLOOR_VALUE_V7_PATTERN: [0-9]+(?:st|nd|rd|th)?
        if let Some(ord_end) = match_ordinal_suffix(text, digits_end) {
            push_unique(ord_end);
        }
        push_unique(digits_end);
        return out;
    }
    for (word, _) in ORDINAL_WORDS {
        if let Some(end) = match_ascii_ci(text, pos, word) {
            push_unique(end);
        }
    }
    for word in ["ground", "gnd"] {
        if let Some(end) = match_ascii_ci(text, pos, word) {
            push_unique(end);
        }
    }
    for (word, _) in CARDINAL_FLOOR_WORDS {
        if let Some(end) = match_ascii_ci(text, pos, word) {
            push_unique(end);
        }
    }
    for word in [
        "mezzanine",
        "mezz",
        "basement",
        "bsmt",
        "lower",
        "upper",
        "penthouse",
        "ll",
        "b1",
        "b2",
        "g",
        "m",
    ] {
        if let Some(end) = match_ascii_ci(text, pos, word) {
            push_unique(end);
        }
    }
    out
}

fn match_floor_endpt_wb(text: &str, pos: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    if pos >= bytes.len() {
        return None;
    }
    if bytes[pos].is_ascii_digit() {
        let mut zeros = pos;
        while zeros < bytes.len() && bytes[zeros] == b'0' {
            zeros += 1;
        }
        let mut digits_end = zeros;
        while digits_end < bytes.len() && bytes[digits_end].is_ascii_digit() {
            digits_end += 1;
        }
        let non_zero_digits = digits_end - zeros;
        if non_zero_digits <= 2 {
            if let Some(ord_end) = match_ordinal_suffix(text, digits_end)
                && is_wb_after(text, ord_end)
            {
                return Some(ord_end);
            }
            if is_wb_after(text, digits_end) {
                return Some(digits_end);
            }
            if digits_end < bytes.len()
                && bytes[digits_end].is_ascii_alphabetic()
                && is_wb_after(text, digits_end + 1)
            {
                return Some(digits_end + 1);
            }
        }
        if let Some(ord_end) = match_ordinal_suffix(text, digits_end)
            && is_wb_after(text, ord_end)
        {
            return Some(ord_end);
        }
        return is_wb_after(text, digits_end).then_some(digits_end);
    }
    let mut tok_end = pos;
    while tok_end < bytes.len() && bytes[tok_end].is_ascii_alphanumeric() {
        tok_end += 1;
    }
    if tok_end == pos || !is_wb_after(text, tok_end) {
        return None;
    }
    let tok = &text[pos..tok_end];
    if ORDINAL_WORDS
        .iter()
        .any(|(w, _)| tok.eq_ignore_ascii_case(w))
        || CARDINAL_FLOOR_WORDS
            .iter()
            .any(|(w, _)| tok.eq_ignore_ascii_case(w))
        || [
            "ground",
            "gnd",
            "mezzanine",
            "mezz",
            "basement",
            "bsmt",
            "lower",
            "upper",
            "penthouse",
            "ll",
            "b1",
            "b2",
            "g",
            "m",
        ]
        .iter()
        .any(|w| tok.eq_ignore_ascii_case(w))
    {
        return Some(tok_end);
    }
    None
}

fn match_floor_suffix_endpt_wb(text: &str, pos: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    if pos >= bytes.len() {
        return None;
    }
    if bytes[pos].is_ascii_digit() {
        let mut zeros = pos;
        while zeros < bytes.len() && bytes[zeros] == b'0' {
            zeros += 1;
        }
        let mut digits_end = zeros;
        while digits_end < bytes.len() && bytes[digits_end].is_ascii_digit() {
            digits_end += 1;
        }
        if digits_end - zeros > 2 {
            return None;
        }
        if let Some(ord_end) = match_ordinal_suffix(text, digits_end)
            && is_wb_after(text, ord_end)
        {
            return Some(ord_end);
        }
        return is_wb_after(text, digits_end).then_some(digits_end);
    }
    let mut tok_end = pos;
    while tok_end < bytes.len() && bytes[tok_end].is_ascii_alphabetic() {
        tok_end += 1;
    }
    if tok_end == pos || !is_wb_after(text, tok_end) {
        return None;
    }
    let tok = &text[pos..tok_end];
    if ORDINAL_WORDS
        .iter()
        .any(|(w, _)| tok.eq_ignore_ascii_case(w))
        || [
            "ground",
            "gnd",
            "mezzanine",
            "mezz",
            "basement",
            "bsmt",
            "lower",
            "upper",
        ]
        .iter()
        .any(|w| tok.eq_ignore_ascii_case(w))
    {
        return Some(tok_end);
    }
    None
}

pub(super) fn match_floor_list_sep(text: &str, pos: usize) -> Option<usize> {
    let ws1 = skip_ws(text, pos);
    let bytes = text.as_bytes();
    if ws1 >= bytes.len() {
        return None;
    }
    match bytes[ws1] {
        b',' => {
            let after_comma = skip_ws(text, ws1 + 1);
            if after_comma < bytes.len() && bytes[after_comma] == b'&' {
                return Some(skip_ws(text, after_comma + 1));
            }
            if let Some(and_end) = match_word_ci(text, after_comma, "and") {
                return Some(skip_ws(text, and_end));
            }
            Some(after_comma)
        }
        b'/' | b'&' | b'-' => Some(skip_ws(text, ws1 + 1)),
        _ => {
            let and_end = match_word_ci(text, ws1, "and")?;
            Some(skip_ws(text, and_end))
        }
    }
}

fn match_floor_list_v7_at(text: &str, start: usize) -> Option<usize> {
    let first_end = match_floor_value_v7(text, start)?;
    if !is_wb_after(text, first_end) {
        return None;
    }
    let mut cur_end = first_end;
    for _ in 0..4 {
        let Some(next_start) = match_floor_list_sep(text, cur_end) else {
            break;
        };
        let Some(next_end) = match_floor_value_v7(text, next_start) else {
            break;
        };
        if !is_wb_after(text, next_end) {
            break;
        }
        cur_end = next_end;
    }
    Some(cur_end)
}

fn match_floor_list_any_at(text: &str, start: usize) -> Option<usize> {
    // Ordered alternation matching _FLOOR_LIST_ANY_PATTERN:
    // 1. FLOOR_LIST_V7_PATTERN (with trailing \b)
    if let Some(end) = match_floor_list_v7_at(text, start) {
        return Some(end);
    }
    // 2. _FLOOR_ENDPT_PATTERN (?:\s*[,/&-]|\s+and\s+) _FLOOR_ENDPT_PATTERN \b
    if let Some(end1) = match_floor_endpt_wb(text, start) {
        let ws1 = skip_ws(text, end1);
        let bytes = text.as_bytes();
        let next_start = if ws1 < bytes.len() && matches!(bytes[ws1], b',' | b'/' | b'&' | b'-') {
            Some(ws1 + 1)
        } else if ws1 > end1 {
            match_ascii_ci(text, ws1, "and").and_then(|and_end| {
                let ws2 = skip_ws(text, and_end);
                (ws2 > and_end).then_some(ws2)
            })
        } else {
            None
        };
        if let Some(ns) = next_start
            && let Some(end2) = match_floor_endpt_wb(text, ns)
        {
            return Some(end2);
        }
        // 3. _FLOOR_ENDPT_PATTERN \b
        return Some(end1);
    }
    None
}

pub(super) fn normalize_floor_parts(raw_floor_text: &str) -> Vec<String> {
    let lowered = raw_floor_text.trim().to_ascii_lowercase();
    if lowered.is_empty() {
        return Vec::new();
    }
    let mut raw_parts: Vec<&str> = Vec::new();
    let mut part_start = 0usize;
    let mut scan = 0usize;
    while scan < lowered.len() {
        if let Some(sep_end) = match_floor_list_sep(&lowered, scan)
            && sep_end > scan
        {
            raw_parts.push(&lowered[part_start..scan]);
            part_start = sep_end;
            scan = sep_end;
            continue;
        }
        let ch = lowered[scan..].chars().next().expect("valid utf8");
        scan += ch.len_utf8();
    }
    raw_parts.push(&lowered[part_start..]);

    let mut parts: Vec<String> = Vec::new();
    for raw_part in raw_parts {
        let trimmed_start =
            raw_part.trim_start_matches(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '-'));
        let cleaned = trimmed_start.trim_end_matches(|ch: char| !ch.is_ascii_alphanumeric());
        if cleaned.is_empty() || cleaned.starts_with('-') {
            continue;
        }
        let norm = if cleaned.bytes().all(|b| b == b'0') {
            "0".to_string()
        } else if let Some(rest) = cleaned.strip_prefix('0')
            && rest.trim_start_matches('0').len() == 1
            && rest.trim_start_matches('0').as_bytes()[0].is_ascii_lowercase()
        {
            format!("0{}", rest.trim_start_matches('0'))
        } else if let Some(v7_norm) = floor_value_norm_v7(cleaned) {
            v7_norm
        } else if let Some(extra) = floor_extra_norm(cleaned) {
            extra.to_string()
        } else {
            let bytes = cleaned.as_bytes();
            let zeros = bytes.iter().take_while(|b| **b == b'0').count();
            let rest = &bytes[zeros..];
            let digits = rest.iter().take_while(|b| b.is_ascii_digit()).count();
            if (1..=2).contains(&digits)
                && (b'1'..=b'9').contains(&rest[0])
                && digits + 1 == rest.len()
                && rest[digits].is_ascii_lowercase()
            {
                strip_leading_zeros(cleaned)
            } else {
                String::new()
            }
        };
        if !norm.is_empty() && !parts.contains(&norm) {
            parts.push(norm);
        }
    }
    parts
}

pub(super) fn find_signed_floor_span(text: &str, start_from: usize) -> Option<(usize, usize)> {
    let bytes = text.as_bytes();
    for (pos, ch) in text[start_from..].char_indices() {
        let abs_pos = start_from + pos;
        // Branch 1: \b{_FLOOR_WORD_PATTERN}\.?\s*-\s*0*[0-9]{1,3}[a-z]?\b
        if ch.is_ascii_alphabetic()
            && let Some(fw_end) = match_any_word_ci(text, abs_pos, FLOOR_WORDS)
        {
            let after_dot = if bytes.get(fw_end) == Some(&b'.') {
                fw_end + 1
            } else {
                fw_end
            };
            let after_ws1 = skip_ws(text, after_dot);
            if bytes.get(after_ws1) == Some(&b'-') {
                let num_start = skip_ws(text, after_ws1 + 1);
                if let Some(num_end) = match_signed_floor_num(text, num_start) {
                    return Some((abs_pos, num_end));
                }
            }
        }
        // Branch 2: (?:^|[\s,;(])-\s*0*[0-9]{1,3}(?:st|nd|rd|th)?\s+{_FLOOR_WORD_PATTERN}\b
        let dash_pos = if abs_pos == 0 && ch == '-' {
            Some(0)
        } else if ch.is_whitespace() || matches!(ch, ',' | ';' | '(') {
            let next = abs_pos + ch.len_utf8();
            (bytes.get(next) == Some(&b'-')).then_some(next)
        } else {
            None
        };
        if let Some(dash_pos) = dash_pos {
            let num_start = skip_ws(text, dash_pos + 1);
            if let Some(num_end) = match_signed_floor_ord_num(text, num_start) {
                let after_ws = skip_ws(text, num_end);
                if after_ws > num_end
                    && let Some(fw_end) = match_any_word_ci(text, after_ws, FLOOR_WORDS)
                {
                    return Some((abs_pos, fw_end));
                }
            }
        }
    }
    None
}

fn match_signed_floor_num(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    if !bytes.get(start).is_some_and(u8::is_ascii_digit) {
        return None;
    }
    let mut zeros = start;
    while zeros < bytes.len() && bytes[zeros] == b'0' {
        zeros += 1;
    }
    let mut digits_end = zeros;
    while digits_end < bytes.len() && bytes[digits_end].is_ascii_digit() {
        digits_end += 1;
    }
    if digits_end - zeros > 3 {
        return None;
    }
    let mut end = digits_end;
    if bytes.get(end).is_some_and(u8::is_ascii_alphabetic) {
        end += 1;
    }
    is_wb_after(text, end).then_some(end)
}

fn match_signed_floor_ord_num(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    if !bytes.get(start).is_some_and(u8::is_ascii_digit) {
        return None;
    }
    let mut zeros = start;
    while zeros < bytes.len() && bytes[zeros] == b'0' {
        zeros += 1;
    }
    let mut digits_end = zeros;
    while digits_end < bytes.len() && bytes[digits_end].is_ascii_digit() {
        digits_end += 1;
    }
    if digits_end - zeros > 3 {
        return None;
    }
    if let Some(ord_end) = match_ordinal_suffix(text, digits_end) {
        return Some(ord_end);
    }
    Some(digits_end)
}

pub(super) fn has_signed_floor(text: &str) -> bool {
    find_signed_floor_span(text, 0).is_some()
}

pub(super) fn find_all_signed_floor_spans(text: &str) -> Vec<(usize, usize)> {
    let mut spans = Vec::new();
    let mut pos = 0usize;
    while let Some((start, end)) = find_signed_floor_span(text, pos) {
        spans.push((start, end));
        pos = end.max(pos + 1);
    }
    spans
}

fn has_floor_suffix_blocking_lookahead(text: &str, after_floor_word: usize) -> bool {
    // Matches \.?(?:\s*[:/]\s*|\s+)0*[0-9]{1,3}[a-z]?\b(?!\s*(?:st|nd|rd|th)?\s+{_FLOOR_WORD_PATTERN}\b)
    let bytes = text.as_bytes();
    let after_dot = if bytes.get(after_floor_word) == Some(&b'.') {
        after_floor_word + 1
    } else {
        after_floor_word
    };
    let ws1 = skip_ws(text, after_dot);
    let num_start = if bytes.get(ws1).is_some_and(|b| matches!(b, b':' | b'/')) {
        skip_ws(text, ws1 + 1)
    } else if ws1 > after_dot {
        ws1
    } else {
        return false;
    };
    let Some(num_end) = match_signed_floor_num(text, num_start) else {
        return false;
    };
    // Inner negative lookahead: (?!\s*(?:st|nd|rd|th)?\s+{_FLOOR_WORD_PATTERN}\b)
    // Wait: if num_end already included a single letter [a-z], check whether backtracking without the letter allows ordinal?
    // Actually if the number is e.g. "3rd floor", "3rd" has 2 letters so match_signed_floor_num returns None!
    // What if it is "3 floor"? Then match_signed_floor_num returns after '3', inner lookahead sees "\s+floor\b" -> inner lookahead FAILS -> outer negative lookahead SUCCEEDS (not blocking!).
    let ws2 = skip_ws(text, num_end);
    let (after_opt_ord, ws3) = if let Some(ord_end) = match_ordinal_suffix(text, ws2) {
        (ord_end, skip_ws(text, ord_end))
    } else {
        (num_end, ws2)
    };
    if ws3 > after_opt_ord && match_any_word_ci(text, ws3, FLOOR_WORDS).is_some() {
        return false;
    }
    true
}

fn match_floor_suffix_at(text: &str, start: usize) -> Option<(usize, usize)> {
    if !is_wb_before(text, start) {
        return None;
    }
    // (?<!-)(?<!-\s)
    if let Some(prev) = text[..start].chars().next_back() {
        if prev == '-' {
            return None;
        }
        if prev.is_whitespace() {
            let before_ws = start - prev.len_utf8();
            if text[..before_ws].ends_with('-') {
                return None;
            }
        }
    }
    // Collect all valid list prefix endpoints (1..=5 items) to allow greedy matching with backtracking if needed
    let first_end = match_floor_suffix_endpt_wb(text, start)?;
    let mut ends = [0usize; 5];
    ends[0] = first_end;
    let mut count = 1usize;
    let mut cur_end = first_end;
    while count < 5 {
        let Some(next_start) = match_floor_list_sep(text, cur_end) else {
            break;
        };
        let Some(next_end) = match_floor_suffix_endpt_wb(text, next_start) else {
            break;
        };
        ends[count] = next_end;
        count += 1;
        cur_end = next_end;
    }
    // Try longest (greedy) down to shortest
    for idx in (0..count).rev() {
        let list_end = ends[idx];
        let after_ws = skip_ws(text, list_end);
        if after_ws == list_end {
            continue;
        }
        let Some(fw_end) = match_any_word_ci(text, after_ws, FLOOR_WORDS) else {
            continue;
        };
        if has_floor_suffix_blocking_lookahead(text, fw_end) {
            continue;
        }
        if has_street_suffix_ahead(text, fw_end) {
            continue;
        }
        return Some((list_end, fw_end));
    }
    None
}

pub(super) fn find_first_floor_suffix(
    text: &str,
    start_from: usize,
) -> Option<(usize, usize, usize)> {
    for (offset, ch) in text[start_from..].char_indices() {
        if !ch.is_ascii_alphanumeric() {
            continue;
        }
        let abs_pos = start_from + offset;
        if let Some((list_end, fw_end)) = match_floor_suffix_at(text, abs_pos) {
            return Some((abs_pos, list_end, fw_end));
        }
    }
    None
}

pub(super) fn match_floor_word_prefix_no_lead_wb(text: &str, pos: usize) -> Option<usize> {
    for word in FLOOR_WORDS {
        if let Some(end) = match_ascii_ci(text, pos, word)
            && (is_wb_after(text, end) || text.as_bytes().get(end).is_some_and(u8::is_ascii_digit))
        {
            return Some(end);
        }
    }
    None
}

pub(super) fn match_floor_word_prefix(text: &str, pos: usize) -> Option<usize> {
    if !is_wb_before(text, pos) {
        return None;
    }
    match_floor_word_prefix_no_lead_wb(text, pos)
}

pub(super) fn find_first_floor_prefix(
    text: &str,
    start_from: usize,
) -> Option<(usize, usize, usize)> {
    for (offset, ch) in text[start_from..].char_indices() {
        if !ch.is_ascii_alphabetic() {
            continue;
        }
        let abs_pos = start_from + offset;
        let Some(fw_end) = match_floor_word_prefix(text, abs_pos) else {
            continue;
        };
        let Some(val_start) = match_floor_prefix_delim(text, fw_end) else {
            continue;
        };
        if let Some(val_end) = match_floor_list_any_at(text, val_start) {
            return Some((abs_pos, val_start, val_end));
        }
    }
    None
}

pub(super) fn extract_floors_and_blank(text: &str, floors: &mut Vec<String>) -> String {
    let mut suffix_spans: Vec<(usize, usize)> = Vec::new();
    let mut pos = 0usize;
    while let Some((start, list_end, end)) = find_first_floor_suffix(text, pos) {
        if is_preceding_floor_context(&text[..start]) {
            let ch = text[start..].chars().next().expect("valid utf8");
            pos = start + ch.len_utf8();
            continue;
        }
        pos = end;
        let normalized = normalize_floor_parts(&text[start..list_end]);
        if normalized.is_empty() {
            continue;
        }
        suffix_spans.push((start, end));
        for val in normalized {
            if !floors.contains(&val) {
                floors.push(val);
            }
        }
    }
    let rem_text = blank_spans(text, &suffix_spans);

    let mut prefix_spans: Vec<(usize, usize)> = Vec::new();
    let mut p_pos = 0usize;
    while let Some((start, val_start, end)) = find_first_floor_prefix(&rem_text, p_pos) {
        p_pos = end;
        let normalized = normalize_floor_parts(&rem_text[val_start..end]);
        if normalized.is_empty() {
            continue;
        }
        prefix_spans.push((start, end));
        for val in normalized {
            if !floors.contains(&val) {
                floors.push(val);
            }
        }
    }
    let rem_text = blank_spans(&rem_text, &prefix_spans);

    let mut standalone_spans: Vec<(usize, usize)> = Vec::new();
    let mut s_pos = 0usize;
    while s_pos < rem_text.len() {
        let ch = rem_text[s_pos..].chars().next().expect("valid utf8");
        if ch.is_ascii_alphabetic()
            && let Some((word, end)) =
                match_any_word_ci_slice(&rem_text, s_pos, &["basement", "mezzanine", "penthouse"])
            && !has_street_suffix_ahead(&rem_text, end)
        {
            if let Some(norm) = floor_extra_norm(&word.to_ascii_lowercase()) {
                standalone_spans.push((s_pos, end));
                let norm_s = norm.to_string();
                if !floors.contains(&norm_s) {
                    floors.push(norm_s);
                }
            }
            s_pos = end;
            continue;
        }
        s_pos += ch.len_utf8();
    }
    blank_spans(&rem_text, &standalone_spans)
}

fn match_wing_value_at(text: &str, pos: usize, allow_extra: bool) -> Option<usize> {
    let bytes = text.as_bytes();
    if pos >= bytes.len() {
        return None;
    }
    if bytes[pos].is_ascii_digit() {
        let mut digits_end = pos;
        while digits_end < bytes.len() && bytes[digits_end].is_ascii_digit() {
            digits_end += 1;
        }
        if !(1..=3).contains(&(digits_end - pos)) {
            return None;
        }
        if bytes.get(digits_end).is_some_and(u8::is_ascii_alphabetic)
            && is_wb_after(text, digits_end + 1)
        {
            return Some(digits_end + 1);
        }
        return is_wb_after(text, digits_end).then_some(digits_end);
    }
    if !bytes[pos].is_ascii_alphabetic() {
        return None;
    }
    let mut tok_end = pos;
    while tok_end < bytes.len() && bytes[tok_end].is_ascii_alphabetic() {
        tok_end += 1;
    }
    if !is_wb_after(text, tok_end) {
        return None;
    }
    let tok = &text[pos..tok_end];
    if tok.len() == 1
        || WING_DIRECTIONAL_WORDS
            .iter()
            .any(|w| tok.eq_ignore_ascii_case(w))
        || (allow_extra
            && ["central", "main", "new", "old"]
                .iter()
                .any(|w| tok.eq_ignore_ascii_case(w)))
    {
        return Some(tok_end);
    }
    None
}

fn is_trailing_wing_punct(text: &str) -> bool {
    let mut pos = skip_ws(text, 0);
    if text.as_bytes().get(pos) == Some(&b')') {
        pos += 1;
    }
    text[pos..]
        .chars()
        .all(|ch| ch.is_whitespace() || matches!(ch, '.' | ',' | ';' | ':' | '-'))
}

fn norm_wing_any(raw_wing: &str) -> Option<String> {
    let lower = raw_wing.to_ascii_lowercase();
    if let Some(norm) = wing_value_norm_v7(&lower) {
        return Some(norm);
    }
    match lower.as_str() {
        "central" | "main" | "new" | "old" => Some(format!("wing{lower}")),
        _ => None,
    }
}

pub(super) fn find_first_wing_prefix(
    text: &str,
    start_from: usize,
) -> Option<(usize, usize, usize)> {
    for (offset, ch) in text[start_from..].char_indices() {
        if !ch.eq_ignore_ascii_case(&'w') {
            continue;
        }
        let abs_pos = start_from + offset;
        let Some(wing_end) = match_word_ci(text, abs_pos, "wing") else {
            continue;
        };
        let val_start = skip_ws(text, wing_end);
        if val_start == wing_end {
            continue;
        }
        if let Some(val_end) = match_wing_value_at(text, val_start, true) {
            return Some((abs_pos, val_start, val_end));
        }
    }
    None
}

pub(super) fn find_first_wing_suffix(
    text: &str,
    start_from: usize,
) -> Option<(usize, usize, usize)> {
    for (offset, ch) in text[start_from..].char_indices() {
        if !ch.is_ascii_alphanumeric() {
            continue;
        }
        let abs_pos = start_from + offset;
        if !is_wb_before(text, abs_pos) {
            continue;
        }
        let Some(val_end) = match_wing_value_at(text, abs_pos, true) else {
            continue;
        };
        let after_ws = skip_ws(text, val_end);
        if after_ws == val_end {
            continue;
        }
        let Some(wing_end) = match_word_ci(text, after_ws, "wing") else {
            continue;
        };
        if has_street_suffix_ahead(text, wing_end) {
            continue;
        }
        return Some((abs_pos, val_end, wing_end));
    }
    None
}

pub(super) fn extract_wings_and_blank(text: &str, wings: &mut Vec<String>) -> String {
    // 1. WING_V7_RE: ^\s*\(?\s*(WING_VALUE_V7)\s+wing\.?\s*\)?[\s.,;:-]*$
    {
        let mut p = skip_ws(text, 0);
        if text.as_bytes().get(p) == Some(&b'(') {
            p = skip_ws(text, p + 1);
        }
        if let Some(val_end) = match_wing_value_at(text, p, false) {
            let after_ws = skip_ws(text, val_end);
            if after_ws > val_end
                && let Some(mut wing_end) = match_word_ci(text, after_ws, "wing")
            {
                if text.as_bytes().get(wing_end) == Some(&b'.') {
                    wing_end += 1;
                }
                if is_trailing_wing_punct(&text[wing_end..])
                    && let Some(norm) = wing_value_norm_v7(&text[p..val_end])
                    && !wings.contains(&norm)
                {
                    wings.push(norm);
                }
            }
        }
    }
    // 2. WING_TAIL_V7_RE: (^|[\s,(/-])(WING_VALUE_V7)\s+wing\.?\s*\)?[\s.,;:-]*$
    {
        let mut pos = 0usize;
        while pos < text.len() {
            let ch = text[pos..].chars().next().expect("valid utf8");
            let val_start =
                if pos == 0 && !(ch.is_whitespace() || matches!(ch, ',' | '(' | '/' | '-')) {
                    0
                } else if ch.is_whitespace() || matches!(ch, ',' | '(' | '/' | '-') {
                    pos + ch.len_utf8()
                } else {
                    pos += ch.len_utf8();
                    continue;
                };
            if let Some(val_end) = match_wing_value_at(text, val_start, false) {
                let after_ws = skip_ws(text, val_end);
                if after_ws > val_end
                    && let Some(mut wing_end) = match_word_ci(text, after_ws, "wing")
                {
                    if text.as_bytes().get(wing_end) == Some(&b'.') {
                        wing_end += 1;
                    }
                    if is_trailing_wing_punct(&text[wing_end..]) {
                        if !is_preceding_unit_designator(&text[..val_start])
                            && let Some(norm) = wing_value_norm_v7(&text[val_start..val_end])
                            && !wings.contains(&norm)
                        {
                            wings.push(norm);
                        }
                        break;
                    }
                }
            }
            pos += ch.len_utf8();
        }
    }
    // 3. _WING_PREFIX_ANY_RE
    let mut prefix_spans: Vec<(usize, usize)> = Vec::new();
    let mut pos = 0usize;
    while let Some((start, val_start, end)) = find_first_wing_prefix(text, pos) {
        pos = end;
        if let Some(norm) = norm_wing_any(&text[val_start..end]) {
            prefix_spans.push((start, end));
            if !wings.contains(&norm) {
                wings.push(norm);
            }
        }
    }
    let rem_text = blank_spans(text, &prefix_spans);
    // 4. _WING_SUFFIX_ANY_RE
    let mut suffix_spans: Vec<(usize, usize)> = Vec::new();
    let mut s_pos = 0usize;
    while let Some((start, val_end, end)) = find_first_wing_suffix(&rem_text, s_pos) {
        s_pos = end;
        if is_preceding_unit_designator(&rem_text[..start]) {
            continue;
        }
        if let Some(norm) = norm_wing_any(&rem_text[start..val_end]) {
            suffix_spans.push((start, end));
            if !wings.contains(&norm) {
                wings.push(norm);
            }
        }
    }
    blank_spans(&rem_text, &suffix_spans)
}

fn named_container_prefix(word: &str) -> Option<&'static str> {
    if word.eq_ignore_ascii_case("tower") || word.eq_ignore_ascii_case("twr") {
        Some("twr")
    } else if word.eq_ignore_ascii_case("building") || word.eq_ignore_ascii_case("bldg") {
        Some("bldg")
    } else if word.eq_ignore_ascii_case("pavilion") || word.eq_ignore_ascii_case("pav") {
        Some("pav")
    } else {
        None
    }
}

pub(super) fn extract_named_containers_from_surface(
    text: &str,
    is_unit_line: bool,
    containers: &mut Vec<(String, String)>,
    seen_containers: &mut BTreeSet<(String, String)>,
) -> String {
    let mut matched_spans: Vec<(usize, usize)> = Vec::new();
    let mut pos = 0usize;
    while pos < text.len() {
        let ch = text[pos..].chars().next().expect("valid utf8");
        if ch.is_ascii_alphabetic() && is_wb_before(text, pos) {
            let mut w1_end = pos;
            let bytes = text.as_bytes();
            while w1_end < bytes.len() && bytes[w1_end].is_ascii_alphabetic() {
                w1_end += 1;
            }
            let w1_len = w1_end - pos;
            if (1..=20).contains(&w1_len) && is_wb_after(text, w1_end) {
                let after_ws = skip_ws(text, w1_end);
                if after_ws > w1_end
                    && let Some((w2, w2_end)) = match_any_word_ci_slice(
                        text,
                        after_ws,
                        &["tower", "twr", "building", "bldg", "pavilion", "pav"],
                    )
                    && !has_street_suffix_ahead(text, w2_end)
                {
                    let raw_name = text[pos..w1_end].to_ascii_lowercase();
                    let excluded = NAMED_CONTAINER_UNIT_EXCLUDED.contains(&raw_name.as_str())
                        || (!is_unit_line && street_suffix_contains(&raw_name));
                    if !excluded && !is_preceding_unit_designator(&text[..pos]) {
                        matched_spans.push((pos, w2_end));
                        let prefix = named_container_prefix(w2).expect("matched container word");
                        let norm_name = dir_word_to_letter(&raw_name)
                            .unwrap_or(&raw_name)
                            .to_string();
                        let norm_entry = (prefix.to_string(), norm_container_value(&norm_name));
                        if seen_containers.insert(norm_entry) {
                            containers.push((prefix.to_string(), norm_name));
                        }
                    }
                    // Python finditer consumes the regex match even if skipped by excluded/preceding guard!
                    pos = w2_end;
                    continue;
                }
            }
        }
        pos += ch.len_utf8();
    }
    blank_spans(text, &matched_spans)
}

fn match_container_value_candidates(text: &str, pos: usize) -> Vec<usize> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(3);
    if pos >= bytes.len() {
        return out;
    }
    let mut push_unique = |end: usize| {
        if !out.contains(&end) {
            out.push(end);
        }
    };
    // 1. [0-9]{1,4}[a-z]?(?:-[0-9a-z]{1,6})? \b
    if bytes[pos].is_ascii_digit() {
        let mut d_end = pos;
        while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
            d_end += 1;
        }
        if !(1..=4).contains(&(d_end - pos)) {
            return out;
        }
        let mut cur = d_end;
        if bytes.get(cur).is_some_and(u8::is_ascii_alphabetic) {
            cur += 1;
        }
        if bytes.get(cur) == Some(&b'-') {
            let seg_start = cur + 1;
            let mut seg_end = seg_start;
            while seg_end < bytes.len() && bytes[seg_end].is_ascii_alphanumeric() {
                seg_end += 1;
            }
            if (1..=6).contains(&(seg_end - seg_start)) && is_wb_after(text, seg_end) {
                push_unique(seg_end);
            }
        }
        if is_wb_after(text, cur) {
            push_unique(cur);
        }
        return out;
    }
    if !bytes[pos].is_ascii_alphabetic() {
        return out;
    }
    // 2. [a-z](?:[0-9]{1,5}[a-z]?|-[0-9]{1,5}[a-z]?)? \b
    let after_first = pos + 1;
    if bytes.get(after_first).is_some_and(u8::is_ascii_digit) {
        let mut d_end = after_first;
        while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
            d_end += 1;
        }
        if (1..=5).contains(&(d_end - after_first)) {
            let mut cur = d_end;
            if bytes.get(cur).is_some_and(u8::is_ascii_alphabetic) {
                cur += 1;
            }
            if is_wb_after(text, cur) {
                push_unique(cur);
            }
        }
    } else if bytes.get(after_first) == Some(&b'-')
        && bytes.get(after_first + 1).is_some_and(u8::is_ascii_digit)
    {
        let d_start = after_first + 1;
        let mut d_end = d_start;
        while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
            d_end += 1;
        }
        if (1..=5).contains(&(d_end - d_start)) {
            let mut cur = d_end;
            if bytes.get(cur).is_some_and(u8::is_ascii_alphabetic) {
                cur += 1;
            }
            if is_wb_after(text, cur) {
                push_unique(cur);
            }
        }
    }
    if is_wb_after(text, after_first) {
        push_unique(after_first);
    }
    // 3. ii|iii|iv|vi|vii|viii|ix|northeast|northwest|southeast|southwest|north|south|east|west|ne|nw|se|sw \b
    let mut tok_end = pos;
    while tok_end < bytes.len() && bytes[tok_end].is_ascii_alphabetic() {
        tok_end += 1;
    }
    if is_wb_after(text, tok_end) {
        let tok = &text[pos..tok_end];
        if CONTAINER_ROMAN_AND_DIR_WORDS
            .iter()
            .any(|w| tok.eq_ignore_ascii_case(w))
        {
            push_unique(tok_end);
        }
    }
    out
}

fn skip_sep_dot_hash_colon_dash(text: &str, mut pos: usize) -> usize {
    while let Some(ch) = text[pos..].chars().next() {
        if ch.is_whitespace() || matches!(ch, '.' | '#' | ':' | '-') {
            pos += ch.len_utf8();
        } else {
            break;
        }
    }
    pos
}

fn match_opt_num_marker_after(text: &str, pos: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let after_dot = if bytes.get(pos) == Some(&b'.') {
        pos + 1
    } else {
        pos
    };
    let word_pos = skip_ws(text, after_dot);
    for kw in ["number", "num", "no"] {
        if let Some(kw_end) = match_ascii_ci(text, word_pos, kw) {
            if !is_wb_before(text, word_pos) || !is_wb_after(text, kw_end) {
                continue;
            }
            return Some(kw_end);
        }
    }
    None
}

pub(super) fn extract_containers_and_blank(
    text: &str,
    containers: &mut Vec<(String, String)>,
    seen_containers: &mut BTreeSet<(String, String)>,
) -> String {
    let mut matched_spans: Vec<(usize, usize)> = Vec::new();
    let mut pos = 0usize;
    while pos < text.len() {
        let ch = text[pos..].chars().next().expect("valid utf8");
        if ch.is_ascii_alphabetic() && is_wb_before(text, pos) {
            let matched_kind = ["building", "bldg", "tower", "twr", "pavilion", "pav"]
                .iter()
                .find_map(|kw| {
                    match_ascii_ci(text, pos, kw).and_then(|end| {
                        is_wb_or_digit_or_hash_after(text, end).then_some((*kw, end))
                    })
                });
            if let Some((kind_word, kind_end)) = matched_kind {
                // Try with optional num marker first, then without (greedy optional),
                // backtracking to shorter container values when a street suffix follows.
                let val_match = match_opt_num_marker_after(text, kind_end)
                    .and_then(|after_no| {
                        let vs = skip_sep_dot_hash_colon_dash(text, after_no);
                        match_container_value_candidates(text, vs)
                            .into_iter()
                            .find(|&ve| !has_street_suffix_ahead(text, ve))
                            .map(|ve| (vs, ve))
                    })
                    .or_else(|| {
                        let vs = skip_sep_dot_hash_colon_dash(text, kind_end);
                        match_container_value_candidates(text, vs)
                            .into_iter()
                            .find(|&ve| !has_street_suffix_ahead(text, ve))
                            .map(|ve| (vs, ve))
                    });
                if let Some((vs, ve)) = val_match {
                    let raw_val = text[vs..ve].trim().to_ascii_lowercase();
                    let prefix = named_container_prefix(kind_word).expect("container kind");
                    matched_spans.push((pos, ve));
                    let norm_entry = (prefix.to_string(), norm_container_value(&raw_val));
                    if seen_containers.insert(norm_entry) {
                        containers.push((prefix.to_string(), raw_val));
                    }
                    pos = ve;
                    continue;
                }
            }
        }
        pos += ch.len_utf8();
    }
    blank_spans(text, &matched_spans)
}

fn match_mailbox_kind_at(text: &str, pos: usize) -> Option<(&'static str, usize)> {
    if !is_wb_before(text, pos) {
        return None;
    }
    let bytes = text.as_bytes();
    if let Some(end) = match_ascii_ci(text, pos, "pmb")
        && is_wb_or_digit_or_hash_after(text, end)
    {
        return Some(("pmb", end));
    }
    if let Some(after_priv) = match_ascii_ci(text, pos, "private") {
        let ws = skip_ws(text, after_priv);
        if ws > after_priv
            && let Some(after_mail) = match_ascii_ci(text, ws, "mail")
        {
            let ws2 = skip_ws(text, after_mail);
            if let Some(end) = match_ascii_ci(text, ws2, "box")
                && is_wb_or_digit_or_hash_after(text, end)
            {
                return Some(("privatemailbox", end));
            }
        }
    }
    // po\s*box | p\.?o\.?\s*box
    if bytes
        .get(pos)
        .is_some_and(|b| b.eq_ignore_ascii_case(&b'p'))
    {
        let mut p = pos + 1;
        if bytes.get(p) == Some(&b'.') {
            p += 1;
        }
        if bytes.get(p).is_some_and(|b| b.eq_ignore_ascii_case(&b'o')) {
            p += 1;
            if bytes.get(p) == Some(&b'.') {
                p += 1;
            }
            p = skip_ws(text, p);
            if let Some(end) = match_ascii_ci(text, p, "box")
                && is_wb_or_digit_or_hash_after(text, end)
            {
                return Some(("pobox", end));
            }
        }
    }
    None
}

pub(super) fn has_mailbox_token(text: &str) -> bool {
    for (pos, ch) in text.char_indices() {
        if (ch.eq_ignore_ascii_case(&'p')) && match_mailbox_kind_at(text, pos).is_some() {
            return true;
        }
    }
    false
}

const TENANT_KIND_WORDS: &[&str] = &[
    "apartment",
    "office",
    "suite",
    "unit",
    "room",
    "ste",
    "apt",
    "ofc",
    "rm",
];

fn match_tenant_kind_word(text: &str, pos: usize) -> Option<(&'static str, usize)> {
    if !is_wb_before(text, pos) {
        return None;
    }
    for kw in TENANT_KIND_WORDS {
        if let Some(end) = match_ascii_ci(text, pos, kw)
            && is_wb_or_digit_or_hash_after(text, end)
        {
            return Some((*kw, end));
        }
    }
    None
}

fn match_tenant_kind_candidates(text: &str, pos: usize) -> Vec<(String, usize)> {
    let bytes = text.as_bytes();
    if bytes.get(pos) == Some(&b'#') {
        return vec![(String::new(), pos + 1)];
    }
    if let Some((mb_kind, end)) = match_mailbox_kind_at(text, pos) {
        return vec![(mb_kind.to_string(), end)];
    }
    // (?:(?:ste|suite|unit|room|rm|apt|apartment|office|ofc)\.?\s+)?(?:ste|suite|unit|room|rm|apt|apartment|office|ofc)(?=\b|[0-9#])
    if !is_wb_before(text, pos) {
        return Vec::new();
    }
    let mut candidates = Vec::with_capacity(2);
    // Try doubled prefix first (greedy optional!), then single prefix fallback
    for kw1 in TENANT_KIND_WORDS {
        if let Some(kw1_end) = match_ascii_ci(text, pos, kw1) {
            let after_dot = if bytes.get(kw1_end) == Some(&b'.') {
                kw1_end + 1
            } else {
                kw1_end
            };
            let ws = skip_ws(text, after_dot);
            if ws > after_dot
                && let Some((kw2, kw2_end)) = match_tenant_kind_word(text, ws)
            {
                candidates.push((format!("{kw1}{kw2}"), kw2_end));
                break;
            }
        }
    }
    if let Some((kw, end)) = match_tenant_kind_word(text, pos) {
        candidates.push((kw.to_string(), end));
    }
    candidates
}

fn is_tenant_stop_keyword_at(text: &str, pos: usize) -> bool {
    match_any_prefix_lookahead_ci(text, pos, TENANT_STOP_KEYWORDS).is_some()
}

fn match_tenant_val_at(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut end = start;
    while end < bytes.len() && bytes[end].is_ascii_alphanumeric() {
        end += 1;
    }
    if end == start {
        return None;
    }
    // Option A: one or more (?:(?:-|\s*[/&]\s*)(?!TENANT_STOP_KEYWORDS(?=\b|[0-9#]))[a-z0-9]+)
    let mut cur = end;
    let mut extended_sep = false;
    loop {
        let next_start = if bytes.get(cur) == Some(&b'-') {
            Some(cur + 1)
        } else {
            let ws1 = skip_ws(text, cur);
            if bytes.get(ws1).is_some_and(|b| matches!(b, b'/' | b'&')) {
                Some(skip_ws(text, ws1 + 1))
            } else {
                None
            }
        };
        let Some(ns) = next_start else {
            break;
        };
        if !bytes.get(ns).is_some_and(u8::is_ascii_alphanumeric) {
            break;
        }
        if is_tenant_stop_keyword_at(text, ns) {
            break;
        }
        let mut seg_end = ns;
        while seg_end < bytes.len() && bytes[seg_end].is_ascii_alphanumeric() {
            seg_end += 1;
        }
        cur = seg_end;
        extended_sep = true;
    }
    if extended_sep {
        return Some(cur);
    }
    // Option B: \s+[a-z](?=\b|[\s,])(?!\s+(?:wing|fl|flr|floor|lvl|level|bldg|building|twr|tower)\b)
    let ws = skip_ws(text, end);
    if ws > end && bytes.get(ws).is_some_and(u8::is_ascii_alphabetic) && {
        let after_letter = ws + 1;
        let ok_boundary = is_wb_after(text, after_letter)
            || text[after_letter..]
                .chars()
                .next()
                .is_some_and(|c| c.is_whitespace() || c == ',');
        let blocked_next = {
            let ws2 = skip_ws(text, after_letter);
            ws2 > after_letter
                && match_any_word_ci(
                    text,
                    ws2,
                    &[
                        "wing", "fl", "flr", "floor", "lvl", "level", "bldg", "building", "twr",
                        "tower",
                    ],
                )
                .is_some()
        };
        ok_boundary && !blocked_next
    } {
        return Some(ws + 1);
    }
    Some(end)
}

pub(super) struct TenantBlankMatch {
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) kind_alpha: String,
    pub(super) raw_val: String,
}

pub(super) fn find_tenant_blank_matches(text: &str) -> Vec<TenantBlankMatch> {
    let mut matches = Vec::new();
    let mut pos = 0usize;
    while pos < text.len() {
        let ch = text[pos..].chars().next().expect("valid utf8");
        if ch == '#' || ch.is_ascii_alphabetic() {
            let mut matched_end: Option<usize> = None;
            for (kind_alpha, kind_end) in match_tenant_kind_candidates(text, pos) {
                // Try greedy optional no/num/number first, backtrack if no val follows
                let val_span = match_opt_num_marker_after(text, kind_end)
                    .and_then(|after_no| {
                        let vs = skip_sep_dot_hash_colon_dash(text, after_no);
                        match_tenant_val_at(text, vs).map(|ve| (vs, ve))
                    })
                    .or_else(|| {
                        let vs = skip_sep_dot_hash_colon_dash(text, kind_end);
                        match_tenant_val_at(text, vs).map(|ve| (vs, ve))
                    });
                if let Some((vs, ve)) = val_span {
                    matches.push(TenantBlankMatch {
                        start: pos,
                        end: ve,
                        kind_alpha,
                        raw_val: text[vs..ve].trim().to_ascii_lowercase(),
                    });
                    matched_end = Some(ve);
                    break;
                }
            }
            if let Some(ve) = matched_end {
                pos = ve;
                continue;
            }
        }
        pos += ch.len_utf8();
    }
    matches
}

fn normalize_slash_amp_spaces(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0usize;
    while i < chars.len() {
        if chars[i].is_whitespace() {
            let ws_start = i;
            while i < chars.len() && chars[i].is_whitespace() {
                i += 1;
            }
            if i < chars.len() && matches!(chars[i], '/' | '&') {
                let sep = chars[i];
                i += 1;
                while i < chars.len() && chars[i].is_whitespace() {
                    i += 1;
                }
                out.push(sep);
            } else {
                for &c in &chars[ws_start..i] {
                    out.push(c);
                }
            }
        } else if matches!(chars[i], '/' | '&') {
            out.push(chars[i]);
            i += 1;
            while i < chars.len() && chars[i].is_whitespace() {
                i += 1;
            }
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

pub(super) fn extract_unparsed_tenants_from_text(text: &str) -> Vec<(String, String)> {
    if !text.chars().any(char::is_alphanumeric) {
        return Vec::new();
    }
    let mut recovered: Vec<(String, String)> = Vec::new();
    for m in find_tenant_blank_matches(text) {
        if NON_TENANT_VALUE_WORDS.contains(&m.raw_val.as_str())
            || matches!(m.kind_alpha.as_str(), "pmb" | "privatemailbox" | "pobox")
        {
            continue;
        }
        if matches!(m.kind_alpha.as_str(), "office" | "ofc")
            && !(m.raw_val.chars().any(|c| c.is_ascii_digit()) || m.raw_val.chars().count() == 1)
        {
            continue;
        }
        let prefix = if matches!(m.kind_alpha.as_str(), "apt" | "apartment") {
            "apt"
        } else {
            "ste"
        };
        let candidates: Vec<String> =
            if m.raw_val.contains(' ') && !m.raw_val.contains('/') && !m.raw_val.contains('&') {
                let alnum_only: String = m
                    .raw_val
                    .chars()
                    .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
                    .collect();
                vec![
                    strip_leading_zeros(&m.raw_val),
                    strip_leading_zeros(&alnum_only),
                ]
            } else {
                vec![strip_leading_zeros(&normalize_slash_amp_spaces(&m.raw_val))]
            };
        for cand in candidates {
            if !cand.is_empty() && !is_placeholder_unit_value(&cand) {
                let pair = (prefix.to_string(), cand);
                if !recovered.contains(&pair) {
                    recovered.push(pair);
                }
            }
        }
    }
    recovered
}

pub(super) fn blank_recognized_tenants(
    text: &str,
    known_tenants: &BTreeSet<String>,
    is_placeholder_unit: bool,
) -> String {
    let mut spans: Vec<(usize, usize)> = Vec::new();
    for m in find_tenant_blank_matches(text) {
        if NON_TENANT_VALUE_WORDS.contains(&m.raw_val.as_str())
            || matches!(m.kind_alpha.as_str(), "pmb" | "privatemailbox" | "pobox")
        {
            continue;
        }
        if matches!(m.kind_alpha.as_str(), "office" | "ofc")
            && !(m.raw_val.chars().any(|c| c.is_ascii_digit()) || m.raw_val.chars().count() == 1)
        {
            continue;
        }
        let alnum_only: String = m
            .raw_val
            .chars()
            .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            .collect();
        let clean_val = strip_leading_zeros(&alnum_only);
        let raw_norm = strip_leading_zeros(&m.raw_val);
        if known_tenants.contains(&clean_val)
            || known_tenants.contains(&raw_norm)
            || (is_placeholder_unit && is_placeholder_unit_value(&clean_val))
        {
            spans.push((m.start, m.end));
        }
    }
    blank_spans(text, &spans)
}

pub(super) fn has_compound_unit_sep(text: &str) -> bool {
    let bytes = text.as_bytes();
    for (pos, ch) in text.char_indices() {
        if matches!(ch, '/' | '&' | '+' | ';') {
            return true;
        }
        if ch.eq_ignore_ascii_case(&'a') && match_word_ci(text, pos, "and").is_some() {
            return true;
        }
        if ch == ',' {
            let after_ws = skip_ws(text, pos + 1);
            if after_ws >= bytes.len() {
                continue;
            }
            let next_b = bytes[after_ws];
            if !(next_b.is_ascii_alphanumeric() || next_b == b'#') {
                continue;
            }
            if is_allowed_comma_unit_continuation(text, after_ws) {
                continue;
            }
            return true;
        }
    }
    false
}

fn is_allowed_comma_unit_continuation(text: &str, pos: usize) -> bool {
    // 1. COMPOUND_COMMA_UNIT_WORDS \b
    if match_any_word_ci(text, pos, COMPOUND_COMMA_UNIT_WORDS).is_some() {
        return true;
    }
    // 2. [a-z]\s+wing\b
    let bytes = text.as_bytes();
    if bytes[pos].is_ascii_alphabetic() {
        let ws = skip_ws(text, pos + 1);
        if ws > pos + 1 && match_word_ci(text, ws, "wing").is_some() {
            return true;
        }
    }
    // 3. [0-9]{1,2}(?:st|nd|rd|th)?\s+(?:fl|flr|flrs|floor|floors|lvl|lvls|level|levels)\b
    if bytes[pos].is_ascii_digit() {
        let mut d_end = pos;
        while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
            d_end += 1;
        }
        if (1..=2).contains(&(d_end - pos)) {
            let after_ord = match_ordinal_suffix(text, d_end).unwrap_or(d_end);
            let ws = skip_ws(text, after_ord);
            if ws > after_ord && match_any_word_ci(text, ws, FLOOR_WORDS).is_some() {
                return true;
            }
        }
    }
    // 4. (?:ORDINAL_WORDS|ground|gnd|mezzanine|mezz|basement|bsmt|lower|upper)\s+FLOOR_WORDS\b
    let mut tok_end = pos;
    while tok_end < bytes.len() && bytes[tok_end].is_ascii_alphabetic() {
        tok_end += 1;
    }
    if tok_end > pos {
        let tok = &text[pos..tok_end];
        let is_fl_word = ORDINAL_WORDS
            .iter()
            .any(|(w, _)| tok.eq_ignore_ascii_case(w))
            || [
                "ground",
                "gnd",
                "mezzanine",
                "mezz",
                "basement",
                "bsmt",
                "lower",
                "upper",
            ]
            .iter()
            .any(|w| tok.eq_ignore_ascii_case(w));
        if is_fl_word {
            let ws = skip_ws(text, tok_end);
            if ws > tok_end && match_any_word_ci(text, ws, FLOOR_WORDS).is_some() {
                return true;
            }
        }
    }
    false
}

pub(super) fn find_first_unit_surface_start(text: &str) -> Option<usize> {
    for (pos, ch) in text.char_indices() {
        if ch == '#' {
            return Some(pos);
        }
        if ch.is_ascii_alphabetic()
            && let Some(end) = match_any_prefix_lookahead_ci(text, pos, UNIT_SURFACE_START_WORDS)
            && !has_street_suffix_ahead(text, end)
        {
            return Some(pos);
        }
    }
    None
}

pub(super) fn lstrip_tail_sep(text: &str) -> &str {
    let mut pos = 0usize;
    while pos < text.len() {
        let ch = text[pos..].chars().next().expect("valid utf8");
        if ch.is_whitespace() || matches!(ch, ',' | '.') {
            pos += ch.len_utf8();
            continue;
        }
        if ch == '-' {
            let after_ws = skip_ws(text, pos + 1);
            if !text
                .as_bytes()
                .get(after_ws)
                .is_some_and(u8::is_ascii_digit)
            {
                pos += 1;
                continue;
            }
        }
        break;
    }
    text[pos..].trim()
}

pub(super) fn raw_tail_after_street_core<'a>(raw_street: &'a str, street_core: &str) -> &'a str {
    if raw_street.is_empty() || street_core.is_empty() {
        return "";
    }
    let char_offsets: Vec<(usize, char)> = raw_street.char_indices().collect();
    for i in 0..char_offsets.len() {
        let (c_pos, ch) = char_offsets[i];
        let end_byte = c_pos + ch.len_utf8();
        if ch.is_whitespace() {
            continue;
        }
        if let Some(&(_, next_ch)) = char_offsets.get(i + 1)
            && next_ch.is_alphanumeric()
        {
            continue;
        }
        if fold_address_text(&raw_street[..end_byte]).trim() == street_core {
            return lstrip_tail_sep(&raw_street[end_byte..]);
        }
    }
    ""
}

pub(super) fn compute_hygiene_flags(raw_l1: &str, raw_l2: &str) -> (bool, i64) {
    let combined_owned = format!("{raw_l1} {raw_l2}");
    let combined = combined_owned.trim();
    if combined.is_empty() {
        return (false, 0);
    }
    let is_placeholder = has_placeholder_unit_phrase(combined);
    let penalty = i64::from(if has_duplicate_unit_phrase(combined) {
        2
    } else {
        0
    }) + i64::from(if has_repeated_unit_word(combined) {
        1
    } else {
        0
    });
    (is_placeholder, penalty)
}

fn has_placeholder_unit_phrase(text: &str) -> bool {
    const WORDS: &[&str] = &[
        "ste", "suite", "unit", "apt", "rm", "room", "bldg", "building", "fl", "floor",
    ];
    const PLACEHOLDERS: &[&str] = &[
        "range", "none", "n/a", "na", "null", "tbd", "unknown", "xxx",
    ];
    for (pos, ch) in text.char_indices() {
        if !ch.is_ascii_alphabetic() || !is_wb_before(text, pos) {
            continue;
        }
        for word in WORDS {
            let Some(end) = match_ascii_ci(text, pos, word) else {
                continue;
            };
            let mut p = skip_ws(text, end);
            if text.as_bytes().get(p) == Some(&b'#') {
                p = skip_ws(text, p + 1);
            }
            for ph in PLACEHOLDERS {
                if let Some(ph_end) = match_ascii_ci(text, p, ph)
                    && is_wb_after(text, ph_end)
                {
                    return true;
                }
            }
        }
    }
    false
}

fn has_duplicate_unit_phrase_indexed(text: &str, words: &[&str]) -> bool {
    let bytes = text.as_bytes();
    let len = bytes.len();
    let mut run_end = vec![0usize; len + 1];
    let mut cur_end = len;
    for idx in (0..len).rev() {
        if bytes[idx].is_ascii_alphanumeric() || bytes[idx] == b'-' {
            run_end[idx] = cur_end;
        } else {
            cur_end = idx;
            run_end[idx] = idx;
        }
    }

    let mut buckets: std::collections::HashMap<(usize, String), Vec<(usize, usize)>> =
        std::collections::HashMap::new();
    for (pos, ch) in text.char_indices() {
        if !ch.is_ascii_alphabetic() || !is_wb_before(text, pos) {
            continue;
        }
        for (word_idx, word) in words.iter().enumerate() {
            let Some(w_end) = match_ascii_ci(text, pos, word) else {
                continue;
            };
            let mut val_start = skip_ws(text, w_end);
            if bytes.get(val_start) == Some(&b'#') {
                val_start = skip_ws(text, val_start + 1);
            }
            if val_start >= len || run_end[val_start] == val_start {
                continue;
            }
            let mut seg_end = val_start;
            while seg_end < len && bytes[seg_end].is_ascii_alphanumeric() {
                seg_end += 1;
            }
            let first_seg = text[val_start..seg_end].to_ascii_lowercase();
            buckets
                .entry((word_idx, first_seg))
                .or_default()
                .push((pos, val_start));
        }
    }

    for entries in buckets.values() {
        if entries.len() < 2 {
            continue;
        }
        for (idx_i, &(_, val_start)) in entries.iter().enumerate() {
            let max_end = run_end[val_start];
            for &(q, q2) in &entries[idx_i + 1..] {
                if q <= val_start {
                    continue;
                }
                let mut sep_end = q;
                while sep_end > val_start {
                    let prev_ch = text[..sep_end].chars().next_back().expect("valid utf8");
                    if prev_ch.is_whitespace() {
                        sep_end -= prev_ch.len_utf8();
                    } else {
                        break;
                    }
                }
                let mut cand_ends = [None, None];
                let mut cand_count = 0usize;
                if sep_end > val_start && sep_end <= max_end {
                    cand_ends[cand_count] = Some(sep_end);
                    cand_count += 1;
                }
                if sep_end > val_start
                    && matches!(bytes[sep_end - 1], b',' | b';' | b'/' | b'|' | b'-')
                {
                    let mut before_sep = sep_end - 1;
                    while before_sep > val_start {
                        let prev_ch = text[..before_sep].chars().next_back().expect("valid utf8");
                        if prev_ch.is_whitespace() {
                            before_sep -= prev_ch.len_utf8();
                        } else {
                            break;
                        }
                    }
                    if before_sep > val_start && before_sep <= max_end {
                        cand_ends[cand_count] = Some(before_sep);
                        cand_count += 1;
                    }
                }
                if cand_count == 0 {
                    if sep_end > max_end + 1 {
                        break;
                    }
                    continue;
                }
                for val_end in cand_ends[..cand_count].iter().flatten().copied() {
                    if !is_wb_at(text, val_end) {
                        continue;
                    }
                    let val = &text[val_start..val_end];
                    if let Some(v2_end) = match_ascii_ci(text, q2, val)
                        && is_wb_at(text, v2_end)
                    {
                        return true;
                    }
                }
            }
        }
    }
    false
}

fn has_duplicate_unit_phrase(text: &str) -> bool {
    const WORDS: &[&str] = &[
        "bldg",
        "building",
        "twr",
        "tower",
        "pav",
        "pavilion",
        "ste",
        "suite",
        "apt",
        "apartment",
        "unit",
        "rm",
        "room",
        "fl",
        "floor",
    ];
    if text.len() > 128 {
        return has_duplicate_unit_phrase_indexed(text, WORDS);
    }
    let bytes = text.as_bytes();
    for (pos, ch) in text.char_indices() {
        if !ch.is_ascii_alphabetic() || !is_wb_before(text, pos) {
            continue;
        }
        for word in WORDS {
            let Some(w_end) = match_ascii_ci(text, pos, word) else {
                continue;
            };
            let mut p = skip_ws(text, w_end);
            if bytes.get(p) == Some(&b'#') {
                p = skip_ws(text, p + 1);
            }
            let val_start = p;
            let mut val_max_end = p;
            while val_max_end < bytes.len()
                && (bytes[val_max_end].is_ascii_alphanumeric() || bytes[val_max_end] == b'-')
            {
                val_max_end += 1;
            }
            if val_max_end == val_start {
                continue;
            }
            // Backtrack val_end from val_max_end down to val_start + 1
            for val_end in (val_start + 1..=val_max_end).rev() {
                if !is_wb_at(text, val_end) {
                    continue;
                }
                let val = &text[val_start..val_end];
                let mut q = skip_ws(text, val_end);
                if bytes
                    .get(q)
                    .is_some_and(|b| matches!(b, b',' | b';' | b'/' | b'|' | b'-'))
                {
                    q = skip_ws(text, q + 1);
                }
                let Some(w2_end) = match_ascii_ci(text, q, word) else {
                    continue;
                };
                let mut q2 = skip_ws(text, w2_end);
                if bytes.get(q2) == Some(&b'#') {
                    q2 = skip_ws(text, q2 + 1);
                }
                if let Some(v2_end) = match_ascii_ci(text, q2, val)
                    && is_wb_at(text, v2_end)
                {
                    return true;
                }
            }
        }
    }
    false
}

fn has_repeated_unit_word(text: &str) -> bool {
    const WORDS: &[&str] = &[
        "suite", "ste", "building", "bldg", "tower", "twr", "room", "rm", "unit", "apt", "floor",
        "fl",
    ];
    for (pos, ch) in text.char_indices() {
        if !ch.is_ascii_alphabetic() {
            continue;
        }
        let Some((word, w_end)) = match_any_word_ci_slice(text, pos, WORDS) else {
            continue;
        };
        let next = skip_ws(text, w_end);
        if next > w_end && match_word_ci(text, next, word).is_some() {
            return true;
        }
    }
    false
}

pub(super) fn extract_alnum_tokens_lower(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() {
            cur.push(ch.to_ascii_lowercase());
        } else if !cur.is_empty() {
            out.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

pub(super) fn extract_residue_unit_tokens_lower(text: &str) -> Vec<String> {
    // Matches [a-z0-9]+(?:-[a-z0-9]+)?
    let lowered = text.to_ascii_lowercase();
    let bytes = lowered.as_bytes();
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < bytes.len() {
        if !bytes[pos].is_ascii_alphanumeric() {
            pos += 1;
            continue;
        }
        let start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_alphanumeric() {
            pos += 1;
        }
        if bytes.get(pos) == Some(&b'-')
            && bytes.get(pos + 1).is_some_and(u8::is_ascii_alphanumeric)
        {
            pos += 1;
            while pos < bytes.len() && bytes[pos].is_ascii_alphanumeric() {
                pos += 1;
            }
        }
        out.push(lowered[start..pos].to_string());
    }
    out
}

const COMPACT_FLOOR_WORDS: &[&str] = &[
    "seventeenth",
    "thirteenth",
    "fourteenth",
    "eighteenth",
    "nineteenth",
    "fifteenth",
    "sixteenth",
    "twentieth",
    "thirtieth",
    "mezzanine",
    "penthouse",
    "seventeen",
    "thirteen",
    "fourteen",
    "eighteen",
    "nineteen",
    "eleventh",
    "basement",
    "twelfth",
    "seventh",
    "fifteen",
    "sixteen",
    "second",
    "fourth",
    "eighth",
    "eleven",
    "twelve",
    "twenty",
    "thirty",
    "ground",
    "first",
    "third",
    "fifth",
    "sixth",
    "ninth",
    "tenth",
    "three",
    "seven",
    "eight",
    "lower",
    "upper",
    "four",
    "five",
    "nine",
    "main",
    "mezz",
    "bsmt",
    "one",
    "two",
    "six",
    "ten",
    "gnd",
    "sub",
    "ph",
    "ll",
];

pub(super) fn is_qualifier_residue_token(token: &str) -> bool {
    if matches!(token, "fly" | "flu" | "swing" | "ewing") || token.is_empty() {
        return false;
    }
    // 1. (?:flr?s?|lvls?)(?:[0-9]+[a-z]?|[a-z]|COMPACT_FLOOR_WORDS)?
    for pfx in ["flrs", "flr", "fls", "fl", "lvls", "lvl"] {
        if let Some(rest) = token.strip_prefix(pfx)
            && (rest.is_empty()
                || (rest.len() == 1 && rest.as_bytes()[0].is_ascii_lowercase())
                || is_digits_opt_letter(rest)
                || COMPACT_FLOOR_WORDS.contains(&rest))
        {
            return true;
        }
    }
    // 2. (?:[0-9]+(?:st|nd|rd|th)?|COMPACT_FLOOR_WORDS)(?:flr?s?|lvls?)
    for sfx in ["flrs", "flr", "fls", "fl", "lvls", "lvl"] {
        if let Some(head) = token.strip_suffix(sfx)
            && (COMPACT_FLOOR_WORDS.contains(&head) || is_digits_opt_ordinal(head))
        {
            return true;
        }
    }
    // 3. [a-z0-9]*(?:floors?|levels?|wings?)(?:[0-9]+[a-z]?|[a-z])?
    // 4. (?:floors?|levels?|wings?)[a-z0-9]+
    for kw in ["floors", "floor", "levels", "level", "wings", "wing"] {
        if let Some(rest) = token.strip_prefix(kw)
            && !rest.is_empty()
            && rest.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return true;
        }
        let mut search = 0usize;
        while let Some(idx) = token[search..].find(kw) {
            let abs = search + idx;
            let after = &token[abs + kw.len()..];
            if token[..abs].bytes().all(|b| b.is_ascii_alphanumeric())
                && (after.is_empty()
                    || (after.len() == 1 && after.as_bytes()[0].is_ascii_lowercase())
                    || is_digits_opt_letter(after))
            {
                return true;
            }
            search = abs + 1;
        }
    }
    // 5. (?:sub)?(?:bsmt|basement)[0-9]?|mezz[0-9]?|mezzanine[0-9]?|gnd|ground|penthouse[0-9]?|ph[0-9]?|ll[0-9]?|lower|upper
    let stripped_sub = token.strip_prefix("sub").unwrap_or(token);
    if is_word_opt_digit(stripped_sub, "bsmt") || is_word_opt_digit(stripped_sub, "basement") {
        return true;
    }
    is_word_opt_digit(token, "mezz")
        || is_word_opt_digit(token, "mezzanine")
        || matches!(token, "gnd" | "ground" | "lower" | "upper")
        || is_word_opt_digit(token, "penthouse")
        || is_word_opt_digit(token, "ph")
        || is_word_opt_digit(token, "ll")
}

fn is_digits_opt_letter(s: &str) -> bool {
    let b = s.as_bytes();
    let d = b.iter().take_while(|c| c.is_ascii_digit()).count();
    d > 0 && (d == b.len() || (d + 1 == b.len() && b[d].is_ascii_lowercase()))
}

fn is_digits_opt_ordinal(s: &str) -> bool {
    let b = s.as_bytes();
    let d = b.iter().take_while(|c| c.is_ascii_digit()).count();
    d > 0 && (d == b.len() || matches!(&s[d..], "st" | "nd" | "rd" | "th"))
}

fn is_word_opt_digit(s: &str, word: &str) -> bool {
    s.strip_prefix(word).is_some_and(|rest| {
        rest.is_empty() || (rest.len() == 1 && rest.as_bytes()[0].is_ascii_digit())
    })
}

pub(super) fn is_container_residue_token(token: &str) -> bool {
    if token == "pavo" || token.is_empty() {
        return false;
    }
    for pfx in ["building", "bldg", "tower", "twr"] {
        if let Some(rest) = token.strip_prefix(pfx)
            && rest.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return true;
        }
    }
    for pfx in ["pavilions", "pavillions", "pavilion", "pavillion", "pav"] {
        if let Some(rest) = token.strip_prefix(pfx)
            && (rest.is_empty()
                || (rest.len() == 1 && rest.as_bytes()[0].is_ascii_lowercase())
                || is_digits_opt_letter(rest))
        {
            return true;
        }
    }
    false
}
