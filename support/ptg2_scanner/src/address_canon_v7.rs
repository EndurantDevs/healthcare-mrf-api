//! V7 canonical address text, unit, and street normalization helpers.

use super::{
    ascii_alnum_lower, house_number_token, numeric_ordinal_value, ordinal_word_value,
    street_token_is_suffix, tables, unit_prefix, Pub28Tables, UnitMatch,
};

pub(super) fn fold_address_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        out.push(fold_char(ch));
    }
    out
}

fn fold_char(ch: char) -> char {
    match ch {
        'A'..='Z' => ch.to_ascii_lowercase(),
        'À' | 'Á' | 'Â' | 'Ã' | 'Ä' | 'Å' | 'à' | 'á' | 'â' | 'ã' | 'ä' | 'å' => 'a',
        'Ç' | 'ç' => 'c',
        'È' | 'É' | 'Ê' | 'Ë' | 'è' | 'é' | 'ê' | 'ë' => 'e',
        'Ì' | 'Í' | 'Î' | 'Ï' | 'ì' | 'í' | 'î' | 'ï' => 'i',
        'Ñ' | 'ñ' => 'n',
        'Ò' | 'Ó' | 'Ô' | 'Õ' | 'Ö' | 'ò' | 'ó' | 'ô' | 'õ' | 'ö' => 'o',
        'Ù' | 'Ú' | 'Û' | 'Ü' | 'ù' | 'ú' | 'û' | 'ü' => 'u',
        'Ý' | 'ý' | 'ÿ' => 'y',
        '\u{2013}' | '\u{2014}' | '\u{2212}' => '-',
        '\u{2018}' | '\u{2019}' => '\'',
        '\u{00a0}' | '\u{202f}' | '\u{2009}' | '\u{200a}' | '\u{2007}' | '\u{2006}'
        | '\u{2005}' | '\u{2004}' | '\u{2003}' | '\u{2002}' | '\u{2001}' | '\u{2000}'
        | '\u{2008}' | '\u{1680}' | '\u{205f}' | '\u{3000}' | '\u{2028}' | '\u{2029}'
        | '\u{0085}' => ' ',
        other => other,
    }
}

fn is_word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn is_word_start(bytes: &[u8], pos: usize) -> bool {
    pos == 0 || !is_word_byte(bytes[pos - 1])
}

fn is_word_end(bytes: &[u8], pos: usize) -> bool {
    pos >= bytes.len() || !is_word_byte(bytes[pos])
}

fn skip_spaces(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    pos
}

fn match_po_box_phrase(bytes: &[u8], start: usize) -> Option<usize> {
    if !is_word_start(bytes, start) {
        return None;
    }
    if bytes[start..].starts_with(b"post") {
        let after_post = skip_spaces(bytes, start + 4);
        if after_post > start + 4 && bytes[after_post..].starts_with(b"office") {
            let after_office = skip_spaces(bytes, after_post + 6);
            if after_office > after_post + 6
                && bytes[after_office..].starts_with(b"box")
                && is_word_end(bytes, after_office + 3)
            {
                let mut end = after_office + 3;
                if bytes.get(end) == Some(&b'.') {
                    end += 1;
                }
                return Some(end);
            }
        }
    }
    if bytes[start] == b'p' {
        if let Some(end) = match_dotted_po_phrase(bytes, start) {
            return Some(end);
        }
        if bytes[start..].starts_with(b"pob") && is_word_end(bytes, start + 3) {
            let mut end = start + 3;
            if bytes.get(end) == Some(&b'.') {
                end += 1;
            }
            return Some(end);
        }
    }
    None
}

fn match_dotted_po_phrase(bytes: &[u8], start: usize) -> Option<usize> {
    let mut pos = skip_spaces(bytes, start + 1);
    let had_dot1 = bytes.get(pos) == Some(&b'.');
    if had_dot1 {
        pos = skip_spaces(bytes, pos + 1);
    }
    if bytes.get(pos) != Some(&b'o') {
        return None;
    }
    pos = skip_spaces(bytes, pos + 1);
    let had_dot2 = bytes.get(pos) == Some(&b'.');
    if had_dot2 {
        pos = skip_spaces(bytes, pos + 1);
    }
    if bytes[pos..].starts_with(b"box") && is_word_end(bytes, pos + 3) {
        let mut end = pos + 3;
        if bytes.get(end) == Some(&b'.') {
            end += 1;
        }
        return Some(end);
    }
    if had_dot1 && had_dot2 && bytes.get(pos) == Some(&b'b') {
        let after_b = pos + 1;
        if bytes.get(after_b) == Some(&b'.') && is_word_end(bytes, after_b + 1) {
            return Some(after_b + 1);
        }
        if is_word_end(bytes, after_b) {
            return Some(after_b);
        }
    }
    None
}

pub(super) fn normalize_po_box_text(folded: &str) -> String {
    let bytes = folded.as_bytes();
    let mut pass1 = String::with_capacity(folded.len() + 8);
    let mut pos = 0usize;
    while pos < bytes.len() {
        if let Some(end) = match_po_box_phrase(bytes, pos) {
            pass1.push_str(" pobox ");
            pos = end;
        } else {
            let ch = folded[pos..].chars().next().expect("valid utf8");
            pass1.push(ch);
            pos += ch.len_utf8();
        }
    }
    absorb_pobox_hash(&pass1)
}

fn absorb_pobox_hash(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut pos = 0usize;
    while pos < bytes.len() {
        if is_word_start(bytes, pos) && bytes[pos..].starts_with(b"pobox") {
            let mut scan = pos + 5;
            if bytes.get(scan) == Some(&b'.') {
                scan += 1;
            }
            scan = skip_spaces(bytes, scan);
            if bytes[scan..].starts_with(b"no")
                && !bytes
                    .get(scan + 2)
                    .is_some_and(|b| b.is_ascii_alphanumeric())
            {
                scan += 2;
                if bytes.get(scan) == Some(&b'.') {
                    scan += 1;
                }
                scan = skip_spaces(bytes, scan);
            }
            if bytes.get(scan) == Some(&b'#') {
                scan = skip_spaces(bytes, scan + 1);
                let val_start = scan;
                while scan < bytes.len() && bytes[scan].is_ascii_alphanumeric() {
                    scan += 1;
                }
                if scan > val_start {
                    out.push_str("pobox ");
                    out.push_str(&text[val_start..scan]);
                    pos = scan;
                    continue;
                }
            }
        }
        let ch = text[pos..].chars().next().expect("valid utf8");
        out.push(ch);
        pos += ch.len_utf8();
    }
    out
}

pub(super) fn dir_word_to_letter(word: &str) -> Option<&'static str> {
    match word {
        "north" | "n" => Some("n"),
        "south" | "s" => Some("s"),
        "east" | "e" => Some("e"),
        "west" | "w" => Some("w"),
        "northeast" | "ne" => Some("ne"),
        "northwest" | "nw" => Some("nw"),
        "southeast" | "se" => Some("se"),
        "southwest" | "sw" => Some("sw"),
        _ => None,
    }
}

pub(super) fn is_single_letter_prefix_v7(prefix: &str) -> bool {
    matches!(
        prefix,
        "apt" | "ste" | "unit" | "bldg" | "rm" | "ofc" | "lot" | "spc"
    )
}

pub(super) fn is_spaced_suffix_prefix_v7(prefix: &str) -> bool {
    matches!(prefix, "ste" | "apt" | "unit" | "rm" | "bldg")
}

pub(super) fn is_dir_word_prefix_v7(prefix: &str) -> bool {
    matches!(
        prefix,
        "ste" | "apt" | "unit" | "bldg" | "fl" | "rm" | "ofc"
    )
}

pub(super) fn strip_unit_leading_zeros(cleaned: &str) -> String {
    let bytes = cleaned.as_bytes();
    if bytes.is_empty() || bytes[0] != b'0' {
        return cleaned.to_string();
    }
    let zeros = bytes.iter().take_while(|b| **b == b'0').count();
    let rest = &bytes[zeros..];
    if rest.is_empty() || !rest[0].is_ascii_digit() {
        return cleaned.to_string();
    }
    let digits = rest.iter().take_while(|b| b.is_ascii_digit()).count();
    let valid_tail =
        digits == rest.len() || (digits + 1 == rest.len() && rest[digits].is_ascii_lowercase());
    if valid_tail {
        cleaned[zeros..].to_string()
    } else {
        cleaned.to_string()
    }
}

pub(super) fn floor_value_norm_v7(value: &str) -> Option<String> {
    let folded = fold_address_text(value);
    let trimmed = folded.trim_matches(|ch: char| !ch.is_ascii_alphanumeric());
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return None;
    }
    if matches!(trimmed, "ground" | "gnd") {
        return Some("g".to_string());
    }
    if let Some(num) = numeric_ordinal_value(trimmed) {
        return (num.len() <= 3).then_some(num);
    }
    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let digits = trimmed.trim_start_matches('0');
        return (!digits.is_empty() && digits.len() <= 3).then(|| digits.to_string());
    }
    ordinal_word_value(trimmed).map(str::to_string)
}

fn normalize_hyphen_unit_atom(prefix: &str, raw_atom: &str) -> String {
    let segments: Vec<String> = raw_atom
        .split('-')
        .map(ascii_alnum_lower)
        .filter(|seg| !seg.is_empty())
        .collect();
    if segments.is_empty() {
        return String::new();
    }
    if segments.len() == 1 {
        return strip_unit_leading_zeros(&segments[0]);
    }
    if segments.len() == 2 {
        let left = &segments[0];
        let right = &segments[1];
        if left.bytes().all(|b| b.is_ascii_digit()) && right.bytes().all(|b| b.is_ascii_lowercase())
        {
            let suffix = if is_dir_word_prefix_v7(prefix) && right.len() > 1 {
                dir_word_to_letter(right).unwrap_or(right.as_str())
            } else {
                right.as_str()
            };
            return format!("{}{suffix}", strip_unit_leading_zeros(left));
        }
        if left.bytes().all(|b| b.is_ascii_lowercase()) && right.bytes().all(|b| b.is_ascii_digit())
        {
            return format!("{left}{}", strip_unit_leading_zeros(right));
        }
    }
    segments
        .iter()
        .map(|seg| strip_unit_leading_zeros(seg))
        .collect::<Vec<_>>()
        .join("-")
}

fn normalize_compound_unit_core(prefix: &str, token: &str) -> String {
    let parts: Vec<String> = token
        .split(['/', '&'])
        .map(|piece| normalize_hyphen_unit_atom(prefix, piece))
        .filter(|norm| !norm.is_empty())
        .collect();
    if parts.is_empty() {
        return String::new();
    }
    if parts.len() == 1 {
        let single = &parts[0];
        if !single.contains('-')
            && is_dir_word_prefix_v7(prefix)
            && let Some(dir) = dir_word_to_letter(single)
        {
            return dir.to_string();
        }
        return single.clone();
    }
    parts.join("-")
}

fn collapse_spaces_around_compound_seps(folded: &str) -> String {
    let mut out = String::with_capacity(folded.len());
    let mut chars = folded.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch.is_ascii_whitespace() {
            let mut look = chars.clone();
            while look.peek().is_some_and(|c| c.is_ascii_whitespace()) {
                look.next();
            }
            if look.peek().is_some_and(|c| matches!(c, '/' | '&')) {
                while chars.peek().is_some_and(|c| c.is_ascii_whitespace()) {
                    chars.next();
                }
                continue;
            }
            out.push(' ');
        } else if matches!(ch, '/' | '&') {
            out.push(ch);
            while chars.peek().is_some_and(|c| c.is_ascii_whitespace()) {
                chars.next();
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn normalize_single_part(prefix: &str, token: &str, tbl: &Pub28Tables) -> String {
    let cleaned = normalize_compound_unit_core(prefix, token);
    if cleaned.is_empty() {
        return String::new();
    }
    let is_single_alpha = is_single_letter_prefix_v7(prefix)
        && cleaned.len() == 1
        && cleaned.bytes().all(|b| b.is_ascii_alphabetic());
    if !is_single_alpha && tbl.invalid_unit_values.contains(&cleaned) {
        return String::new();
    }
    format!("{prefix}{cleaned}")
}

fn is_digits_1_to_5_opt_alpha(value: &str) -> bool {
    let bytes = value.as_bytes();
    let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
    (1..=5).contains(&digits)
        && (digits == bytes.len()
            || (digits + 1 == bytes.len() && bytes[digits].is_ascii_lowercase()))
}

fn normalize_two_parts(
    prefix: &str,
    first_raw: &str,
    second_raw: &str,
    tbl: &Pub28Tables,
) -> String {
    let second_clean = ascii_alnum_lower(second_raw);
    let second_has_sep = second_raw.bytes().any(|b| matches!(b, b'/' | b'&' | b'-'));
    let cleaned = if first_raw.len() == 1
        && first_raw.as_bytes()[0].is_ascii_lowercase()
        && is_digits_1_to_5_opt_alpha(second_raw)
    {
        if !is_spaced_suffix_prefix_v7(prefix) {
            return String::new();
        }
        format!("{first_raw}{}", strip_unit_leading_zeros(second_raw))
    } else if !second_has_sep
        && second_clean.len() > 1
        && dir_word_to_letter(&second_clean).is_some()
    {
        if !is_dir_word_prefix_v7(prefix) {
            return String::new();
        }
        let core = normalize_compound_unit_core(prefix, first_raw);
        if core.is_empty() {
            return String::new();
        }
        format!("{core}{}", dir_word_to_letter(&second_clean).unwrap())
    } else if !second_has_sep
        && second_clean.len() == 1
        && second_clean.as_bytes()[0].is_ascii_lowercase()
    {
        if !is_spaced_suffix_prefix_v7(prefix) {
            return String::new();
        }
        let core = normalize_compound_unit_core(prefix, first_raw);
        if core.is_empty() {
            return String::new();
        }
        format!("{core}{second_clean}")
    } else {
        return String::new();
    };
    if cleaned.is_empty() || tbl.invalid_unit_values.contains(&cleaned) {
        return String::new();
    }
    format!("{prefix}{cleaned}")
}

pub(super) fn normalize_unit_value_v7(raw_prefix: &str, raw_value: &str) -> (String, bool) {
    let Some(prefix) = unit_prefix(raw_prefix) else {
        return (String::new(), false);
    };
    let tbl = tables();
    let folded = fold_address_text(raw_value);
    let trimmed = folded.trim();
    if trimmed.is_empty() {
        return if tbl.unit_no_range.contains(&prefix) {
            (prefix, false)
        } else {
            (String::new(), false)
        };
    }
    if prefix == "fl" {
        if let Some(floor_val) = floor_value_norm_v7(trimmed) {
            return (format!("fl{floor_val}"), true);
        }
        let outer = trimmed.trim_matches(|ch: char| !ch.is_ascii_alphanumeric());
        let digits = outer.bytes().take_while(|b| b.is_ascii_digit()).count();
        let rest = &outer[digits..];
        if digits >= 4 && (rest.is_empty() || matches!(rest, "st" | "nd" | "rd" | "th")) {
            return (String::new(), false);
        }
    }
    let compact = collapse_spaces_around_compound_seps(trimmed);
    let parts: Vec<&str> = compact.split_whitespace().collect();
    if parts.len() == 1 {
        let unit = normalize_single_part(&prefix, parts[0], tbl);
        let ok = !unit.is_empty();
        return (unit, ok);
    }
    if parts.len() == 2 {
        let unit = normalize_two_parts(&prefix, parts[0], parts[1], tbl);
        let ok = !unit.is_empty();
        return (unit, ok);
    }
    (String::new(), false)
}

fn is_trailing_unit_remainder_allowed(remainder: &str) -> bool {
    let mut bytes = remainder.as_bytes();
    while !bytes.is_empty() && bytes[0].is_ascii_whitespace() {
        bytes = &bytes[1..];
    }
    if bytes.first() == Some(&b')') {
        bytes = &bytes[1..];
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_whitespace() || matches!(b, b'.' | b',' | b';' | b':' | b'-'))
}

fn consume_unit_value(text: &str, start: usize, require_digit_start: bool) -> Option<&str> {
    let bytes = text.as_bytes();
    if start >= bytes.len() {
        return None;
    }
    if require_digit_start && !bytes[start].is_ascii_digit() {
        return None;
    }
    if !bytes[start].is_ascii_alphanumeric() {
        return None;
    }
    // Branch A: single letter + spaces + 1..5 digits + optional alpha (only when !require_digit_start)
    if !require_digit_start && bytes[start].is_ascii_lowercase() {
        let after_ws = skip_spaces(bytes, start + 1);
        if after_ws > start + 1 && after_ws < bytes.len() && bytes[after_ws].is_ascii_digit() {
            let mut end = after_ws;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            let digit_count = end - after_ws;
            if (1..=5).contains(&digit_count) {
                if end < bytes.len() && bytes[end].is_ascii_lowercase() {
                    end += 1;
                }
                if is_trailing_unit_remainder_allowed(&text[end..]) {
                    return Some(&text[start..end]);
                }
            }
        }
    }
    // Branch B: alnum/hyphenated + optional / or & second part + optional trailing dir word / single alnum
    let mut pos = start + 1;
    while pos < bytes.len() && (bytes[pos].is_ascii_alphanumeric() || bytes[pos] == b'-') {
        pos += 1;
    }
    let after_sep_ws = skip_spaces(bytes, pos);
    if after_sep_ws < bytes.len() && matches!(bytes[after_sep_ws], b'/' | b'&') {
        let rhs_start = skip_spaces(bytes, after_sep_ws + 1);
        let mut rhs_end = rhs_start;
        while rhs_end < bytes.len()
            && (bytes[rhs_end].is_ascii_alphanumeric() || bytes[rhs_end] == b'-')
        {
            rhs_end += 1;
        }
        if rhs_end > rhs_start {
            pos = rhs_end;
        }
    }
    let tail_ws = skip_spaces(bytes, pos);
    if tail_ws > pos && tail_ws < bytes.len() {
        if let Some(dir_end) = match_trailing_dir_word(bytes, tail_ws, require_digit_start)
            && is_trailing_unit_remainder_allowed(&text[dir_end..])
        {
            return Some(&text[start..dir_end]);
        }
        if bytes[tail_ws].is_ascii_lowercase()
            && is_trailing_unit_remainder_allowed(&text[tail_ws + 1..])
        {
            return Some(&text[start..tail_ws + 1]);
        }
    }
    if is_trailing_unit_remainder_allowed(&text[pos..]) {
        return Some(&text[start..pos]);
    }
    None
}

fn match_trailing_dir_word(bytes: &[u8], start: usize, _short_only: bool) -> Option<usize> {
    let words: &[&[u8]] = &[
        b"northeast",
        b"northwest",
        b"southeast",
        b"southwest",
        b"north",
        b"south",
        b"east",
        b"west",
        b"ne",
        b"nw",
        b"se",
        b"sw",
    ];
    for word in words {
        if bytes[start..].starts_with(word) {
            return Some(start + word.len());
        }
    }
    None
}

fn match_text_unit_after_key(text: &str, key_end: usize) -> Option<Option<&str>> {
    let bytes = text.as_bytes();
    let mut pos = key_end;
    let had_dot = bytes.get(pos) == Some(&b'.');
    if had_dot {
        pos += 1;
    }
    let after_ws = skip_spaces(bytes, pos);
    let had_ws = after_ws > pos;
    let had_punct_sep = bytes
        .get(after_ws)
        .is_some_and(|b| matches!(b, b'-' | b':' | b'/'));
    if had_punct_sep {
        let after_punct = skip_spaces(bytes, after_ws + 1);
        return parse_separated_unit_val(text, after_punct);
    }
    if bytes.get(after_ws) == Some(&b'#') {
        let after_hash = skip_spaces(bytes, after_ws + 1);
        return consume_unit_value(text, after_hash, false).map(Some);
    }
    if had_dot || had_ws {
        return parse_separated_unit_val(text, after_ws);
    }
    if pos < bytes.len() && bytes[pos].is_ascii_digit() {
        return consume_unit_value(text, pos, true).map(Some);
    }
    if is_trailing_unit_remainder_allowed(&text[pos..]) {
        return Some(None);
    }
    None
}

fn parse_separated_unit_val(text: &str, start: usize) -> Option<Option<&str>> {
    let bytes = text.as_bytes();
    let mut pos = start;
    for marker in [b"number".as_slice(), b"num".as_slice(), b"no".as_slice()] {
        if bytes[pos..].starts_with(marker) {
            let mut end = pos + marker.len();
            if bytes.get(end) == Some(&b'.') {
                end += 1;
            }
            let next = skip_spaces(bytes, end);
            if next > pos + marker.len() || bytes.get(end) == Some(&b'.') {
                pos = next;
                break;
            }
        }
    }
    if bytes.get(pos) == Some(&b'#') {
        pos = skip_spaces(bytes, pos + 1);
    }
    if let Some(val) = consume_unit_value(text, pos, false) {
        return Some(Some(val));
    }
    if is_trailing_unit_remainder_allowed(&text[pos..]) {
        return Some(None);
    }
    None
}

pub(super) fn parse_unit_at_v7(text: &str, start: usize) -> UnitMatch {
    let tail = &text[start..];
    if tail.starts_with('#') {
        let val_start = skip_spaces(text.as_bytes(), start + 1);
        if let Some(val) = consume_unit_value(text, val_start, false) {
            let (unit, has_value) = normalize_unit_value_v7("#", val);
            return UnitMatch {
                matched: true,
                unit,
                has_value,
            };
        }
        return no_unit_match();
    }
    for key in &tables().unit_keys_by_len {
        if key == "#" || !tail.starts_with(key.as_str()) {
            continue;
        }
        if let Some(opt_val) = match_text_unit_after_key(text, start + key.len()) {
            let (unit, has_value) = normalize_unit_value_v7(key, opt_val.unwrap_or(""));
            return UnitMatch {
                matched: true,
                unit,
                has_value,
            };
        }
    }
    no_unit_match()
}

pub(super) fn parse_floor_at_v7(text: &str, start: usize) -> UnitMatch {
    let bytes = text.as_bytes();
    let mut pos = start;
    while pos < bytes.len() && bytes[pos].is_ascii_alphanumeric() {
        pos += 1;
    }
    if pos == start {
        return no_unit_match();
    }
    let Some(floor_val) = floor_value_norm_v7(&text[start..pos]) else {
        return no_unit_match();
    };
    let word_start = skip_spaces(bytes, pos);
    if word_start == pos {
        return no_unit_match();
    }
    let word_len = if bytes[word_start..].starts_with(b"floor") {
        5
    } else if bytes[word_start..].starts_with(b"flr") {
        3
    } else if bytes[word_start..].starts_with(b"fl") {
        2
    } else {
        return no_unit_match();
    };
    let mut end = word_start + word_len;
    if bytes.get(end) == Some(&b'.') {
        end += 1;
    }
    if !is_trailing_unit_remainder_allowed(&text[end..]) {
        return no_unit_match();
    }
    UnitMatch {
        matched: true,
        unit: format!("fl{floor_val}"),
        has_value: true,
    }
}

pub(super) fn parse_full_unit_v7(text: &str) -> UnitMatch {
    let bytes = text.as_bytes();
    let mut start = skip_spaces(bytes, 0);
    if bytes.get(start) == Some(&b'(') {
        start = skip_spaces(bytes, start + 1);
    }
    parse_unit_at_v7(text, start)
}

pub(super) fn parse_full_floor_v7(text: &str) -> UnitMatch {
    let bytes = text.as_bytes();
    let mut start = skip_spaces(bytes, 0);
    if bytes.get(start) == Some(&b'(') {
        start = skip_spaces(bytes, start + 1);
    }
    parse_floor_at_v7(text, start)
}

fn is_tail_lead_char(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, ',' | '(' | '/' | '-')
}

pub(super) fn tail_unit_v7(text: &str) -> Option<(String, usize, bool)> {
    for (idx, ch) in text.char_indices() {
        let start = if idx == 0 && !is_tail_lead_char(ch) {
            0
        } else if is_tail_lead_char(ch) {
            idx + ch.len_utf8()
        } else {
            continue;
        };
        let floor = parse_floor_at_v7(text, start);
        if floor.matched && !floor.unit.is_empty() {
            return Some((floor.unit, idx, true));
        }
    }
    for (idx, ch) in text.char_indices() {
        let start = if idx == 0 && !is_tail_lead_char(ch) {
            0
        } else if is_tail_lead_char(ch) {
            idx + ch.len_utf8()
        } else {
            continue;
        };
        let candidate = parse_unit_at_v7(text, start);
        if candidate.matched && !candidate.unit.is_empty() {
            return Some((candidate.unit, idx, candidate.has_value));
        }
    }
    if !text.contains("pobox") {
        let bytes = text.as_bytes();
        for idx in 1..bytes.len() {
            if bytes[idx] == b'#' && bytes[idx - 1].is_ascii_alphanumeric() {
                let candidate = parse_unit_at_v7(text, idx);
                if candidate.matched && !candidate.unit.is_empty() {
                    return Some((candidate.unit, idx, candidate.has_value));
                }
            }
        }
    }
    None
}

pub(super) fn strip_trailing_pmb(text: &str) -> Option<String> {
    if text.contains("pobox") {
        return None;
    }
    let bytes = text.as_bytes();
    for (idx, ch) in text.char_indices() {
        let start = if idx == 0 && !is_tail_lead_char(ch) {
            0
        } else if is_tail_lead_char(ch) {
            idx + ch.len_utf8()
        } else {
            continue;
        };
        if !bytes[start..].starts_with(b"pmb") {
            continue;
        }
        let mut pos = start + 3;
        if bytes.get(pos) == Some(&b'.') {
            pos += 1;
        }
        pos = skip_spaces(bytes, pos);
        if bytes
            .get(pos)
            .is_some_and(|b| matches!(b, b'-' | b':' | b'/' | b'#'))
        {
            pos = skip_spaces(bytes, pos + 1);
        }
        if bytes.get(pos) == Some(&b'#') {
            pos = skip_spaces(bytes, pos + 1);
        }
        let digit_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == digit_start {
            continue;
        }
        if pos < bytes.len() && bytes[pos].is_ascii_lowercase() {
            pos += 1;
        }
        if is_trailing_unit_remainder_allowed(&text[pos..]) {
            let rem = &text[..idx];
            let tok_count = rem
                .split(|c: char| !c.is_ascii_alphanumeric())
                .filter(|t| !t.is_empty())
                .count();
            if tok_count >= 2 {
                return Some(format!("{rem} "));
            }
        }
    }
    None
}

pub(super) fn peel_additional_units_v7(mut street: String, collected: &mut Vec<String>) -> String {
    for _ in 0..4 {
        if let Some(trimmed) = strip_trailing_pmb(&street) {
            street = trimmed;
            continue;
        }
        let Some((unit_extra, cut_at, has_value)) = tail_unit_v7(&street) else {
            break;
        };
        if !has_value {
            break;
        }
        let rem = &street[..cut_at];
        let rem_tokens: Vec<&str> = rem
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|t| !t.is_empty())
            .collect();
        if rem_tokens.len() < 2 || !(house_number_token(rem_tokens[0]) || rem_tokens[0] == "pobox")
        {
            break;
        }
        collected.push(unit_extra);
        street = format!("{rem} ");
    }
    street
}

fn unit_sort_rank(unit: &str) -> (u8, &'static str) {
    const RANKS: &[(&str, u8)] = &[
        ("bldg", 1),
        ("wing", 2),
        ("lbby", 4),
        ("bsmt", 4),
        ("frnt", 4),
        ("rear", 4),
        ("side", 4),
        ("lowr", 4),
        ("uppr", 4),
        ("unit", 5),
        ("dept", 5),
        ("trlr", 5),
        ("pier", 5),
        ("slip", 5),
        ("hngr", 5),
        ("stop", 5),
        ("ste", 5),
        ("apt", 5),
        ("ofc", 5),
        ("spc", 5),
        ("lot", 5),
        ("key", 5),
        ("fl", 3),
        ("ph", 4),
        ("rm", 5),
    ];
    for &(prefix, rank) in RANKS {
        if unit.starts_with(prefix) {
            return (rank, prefix);
        }
    }
    (9, "")
}

pub(super) fn combine_unit_parts_v7(units: Vec<String>) -> String {
    let mut unique: Vec<String> = Vec::new();
    for unit in units {
        if !unit.is_empty() && !unique.contains(&unit) {
            unique.push(unit);
        }
    }
    if unique.len() <= 1 {
        return unique.into_iter().next().unwrap_or_default();
    }
    unique.sort_by(|left, right| {
        let (lr, lp) = unit_sort_rank(left);
        let (rr, rp) = unit_sort_rank(right);
        lr.cmp(&rr)
            .then_with(|| lp.cmp(rp))
            .then_with(|| left.cmp(right))
    });
    unique.concat()
}

pub(super) fn has_route_designator_v7(tokens: &[&str], named_only: bool) -> bool {
    for (idx, &tok) in tokens.iter().enumerate().skip(1) {
        let is_route = if named_only {
            matches!(tok, "interstate" | "us" | "sr" | "sh" | "cr" | "fm" | "ih")
        } else {
            matches!(
                tok,
                "interstate" | "us" | "sr" | "sh" | "cr" | "fm" | "ih" | "i"
            )
        };
        if is_route
            && tokens
                .get(idx + 1)
                .is_some_and(|next| next.bytes().any(|b| b.is_ascii_digit()))
        {
            return true;
        }
    }
    false
}

fn tens_word_value(tok: &str) -> Option<u32> {
    match tok {
        "twenty" => Some(20),
        "thirty" => Some(30),
        "forty" => Some(40),
        "fifty" => Some(50),
        "sixty" => Some(60),
        "seventy" => Some(70),
        "eighty" => Some(80),
        "ninety" => Some(90),
        _ => None,
    }
}

fn units_ord_word_value(tok: &str) -> Option<u32> {
    match tok {
        "first" => Some(1),
        "second" => Some(2),
        "third" => Some(3),
        "fourth" => Some(4),
        "fifth" => Some(5),
        "sixth" => Some(6),
        "seventh" => Some(7),
        "eighth" => Some(8),
        "ninth" => Some(9),
        _ => None,
    }
}

fn units_card_word_value(tok: &str) -> Option<u32> {
    match tok {
        "one" => Some(1),
        "two" => Some(2),
        "three" => Some(3),
        "four" => Some(4),
        "five" => Some(5),
        "six" => Some(6),
        "seven" => Some(7),
        "eight" => Some(8),
        "nine" => Some(9),
        _ => None,
    }
}

fn split_glued_dir_ordinal(tok: &str) -> Option<(&'static str, String)> {
    const DIRS: &[&str] = &["ne", "nw", "se", "sw", "n", "s", "e", "w"];
    for &dir in DIRS {
        if let Some(rest) = tok.strip_prefix(dir)
            && let Some(num) = numeric_ordinal_value(rest)
        {
            return Some((dir, num));
        }
    }
    None
}

pub(super) fn expand_street_tokens_v7(tokens: Vec<String>) -> Vec<String> {
    let mut expanded = Vec::with_capacity(tokens.len());
    let mut idx = 0usize;
    while idx < tokens.len() {
        let tok = tokens[idx].as_str();
        let next = tokens.get(idx + 1).map(String::as_str).unwrap_or("");
        let third = tokens.get(idx + 2).map(String::as_str).unwrap_or("");
        if let Some(tens) = tens_word_value(tok)
            && !third.is_empty()
        {
            if let Some(unit) = units_ord_word_value(next)
                && (street_token_is_suffix(third) || third == "mile")
            {
                let num = tens + unit;
                let suffix = match num % 10 {
                    1 => "st",
                    2 => "nd",
                    3 => "rd",
                    _ => "th",
                };
                expanded.push(format!("{num}{suffix}"));
                idx += 2;
                continue;
            }
            if let Some(unit) = units_card_word_value(next)
                && third == "mile"
            {
                expanded.push((tens + unit).to_string());
                idx += 2;
                continue;
            }
        }
        if street_token_is_suffix(next)
            && let Some((dir, num)) = split_glued_dir_ordinal(tok)
        {
            expanded.push(dir.to_string());
            expanded.push(num);
            idx += 1;
            continue;
        }
        expanded.push(tokens[idx].clone());
        idx += 1;
    }
    expanded
}

pub(super) fn ordinal_typo_value_v7(token: &str) -> Option<String> {
    let bytes = token.as_bytes();
    let last = *bytes.last()?;
    if !matches!(last, b'h' | b'd' | b't') {
        return None;
    }
    let digits = &token[..token.len() - 1];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let trimmed = digits.trim_start_matches('0');
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn no_unit_match() -> UnitMatch {
    UnitMatch {
        matched: false,
        unit: String::new(),
        has_value: false,
    }
}
