//! V7 canonical address text, unit, and street normalization helpers.

use super::{
    ascii_alnum_lower, house_number_token, numeric_ordinal_value, ordinal_word_value,
    street_token_is_suffix, tables, unit_prefix, Pub28Tables, UnitMatch,
};

pub(crate) fn fold_address_text(raw: &str) -> String {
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
        '\u{2010}'..='\u{2015}' | '\u{2212}' | '\u{fe58}' | '\u{fe63}' | '\u{ff0d}' => '-',
        '\u{2018}' | '\u{2019}' => '\'',
        '\u{00a0}' | '\u{202f}' | '\u{2009}' | '\u{200a}' | '\u{2007}' | '\u{2006}'
        | '\u{2005}' | '\u{2004}' | '\u{2003}' | '\u{2002}' | '\u{2001}' | '\u{2000}'
        | '\u{2008}' | '\u{1680}' | '\u{205f}' | '\u{3000}' | '\u{2028}' | '\u{2029}'
        | '\u{0085}' | '\u{000b}' | '\u{000c}' => ' ',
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
    while pos < bytes.len() && (bytes[pos].is_ascii_whitespace() || bytes[pos] == 0x0b) {
        pos += 1;
    }
    pos
}

fn skip_box_seps(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len()
        && (bytes[pos].is_ascii_whitespace()
            || matches!(
                bytes[pos],
                b'.' | b'/' | b',' | b':' | b';' | b'_' | b'-' | 0x0b
            ))
    {
        pos += 1;
    }
    pos
}

fn match_box_word(bytes: &[u8], pos: usize) -> Option<usize> {
    if bytes.get(pos) != Some(&b'b') {
        return None;
    }
    let o_pos = skip_box_seps(bytes, pos + 1);
    if bytes.get(o_pos) != Some(&b'o') {
        return None;
    }
    let x_pos = skip_box_seps(bytes, o_pos + 1);
    if bytes.get(x_pos) != Some(&b'x') {
        return None;
    }
    let after_x = x_pos + 1;
    if bytes.get(after_x).is_some_and(u8::is_ascii_digit) {
        return Some(after_x);
    }
    if !is_word_end(bytes, after_x) {
        return None;
    }
    let mut end = after_x;
    if bytes.get(end) == Some(&b'.') {
        end += 1;
    }
    Some(end)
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
                && let Some(end) = match_box_word(bytes, after_office)
            {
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
    if let Some(end) = match_box_word(bytes, pos) {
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

pub(super) fn has_mail_stop_number_lookahead(
    bytes: &[u8],
    start: usize,
    allow_no_word: bool,
) -> bool {
    let mut pos = skip_spaces(bytes, start);
    if bytes
        .get(pos)
        .is_some_and(|b| matches!(b, b'-' | b':' | b'/' | b'#'))
    {
        pos = skip_spaces(bytes, pos + 1);
    }
    if allow_no_word {
        for word in [b"number".as_slice(), b"num".as_slice(), b"no".as_slice()] {
            if pos + word.len() <= bytes.len()
                && bytes[pos..pos + word.len()].eq_ignore_ascii_case(word)
            {
                let mut next = pos + word.len();
                if bytes.get(next) == Some(&b'.') {
                    next += 1;
                }
                pos = skip_spaces(bytes, next);
                break;
            }
        }
        if bytes.get(pos) == Some(&b'#') {
            pos = skip_spaces(bytes, pos + 1);
        }
    }
    if bytes.get(pos).is_some_and(|b| b.is_ascii_alphabetic()) {
        pos += 1;
    }
    if bytes.get(pos) == Some(&b'-') {
        pos += 1;
    }
    bytes.get(pos).is_some_and(|b| b.is_ascii_digit())
}

pub(super) fn match_mail_stop_marker(bytes: &[u8], start: usize) -> Option<(usize, bool)> {
    // Returns Some((end, is_long_mailstop)) where is_long_mailstop=true for "mail stop" and false for "m/s" / "# ms".
    if is_word_start(bytes, start)
        && start + 4 <= bytes.len()
        && bytes[start..start + 4].eq_ignore_ascii_case(b"mail")
    {
        let after_mail = skip_spaces(bytes, start + 4);
        if after_mail > start + 4
            && after_mail + 4 <= bytes.len()
            && bytes[after_mail..after_mail + 4].eq_ignore_ascii_case(b"stop")
            && is_word_end(bytes, after_mail + 4)
        {
            let mut end = after_mail + 4;
            if bytes.get(end) == Some(&b'.') {
                end += 1;
            }
            if has_mail_stop_number_lookahead(bytes, end, true) {
                return Some((end, true));
            }
        }
    }
    if is_word_start(bytes, start) && bytes[start].eq_ignore_ascii_case(&b'm') {
        let after_m = skip_spaces(bytes, start + 1);
        if bytes.get(after_m) == Some(&b'/') {
            let after_slash = skip_spaces(bytes, after_m + 1);
            if bytes
                .get(after_slash)
                .is_some_and(|b| b.eq_ignore_ascii_case(&b's'))
                && is_word_end(bytes, after_slash + 1)
            {
                let mut end = after_slash + 1;
                if bytes.get(end) == Some(&b'.') {
                    end += 1;
                }
                if has_mail_stop_number_lookahead(bytes, end, false) {
                    return Some((end, false));
                }
            }
        }
    }
    if bytes[start] == b'#' {
        let after_hash = skip_spaces(bytes, start + 1);
        if after_hash + 2 <= bytes.len()
            && bytes[after_hash..after_hash + 2].eq_ignore_ascii_case(b"ms")
            && is_word_end(bytes, after_hash + 2)
        {
            let mut end = after_hash + 2;
            if bytes.get(end) == Some(&b'.') {
                end += 1;
            }
            if has_mail_stop_number_lookahead(bytes, end, false) {
                return Some((end, false));
            }
        }
    }
    None
}

fn normalize_mail_stop_text(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 8);
    let mut pos = 0usize;
    while pos < bytes.len() {
        if let Some((end, _)) = match_mail_stop_marker(bytes, pos) {
            out.push_str(" mailstop ");
            pos = end;
        } else {
            let ch = text[pos..].chars().next().expect("valid utf8");
            out.push(ch);
            pos += ch.len_utf8();
        }
    }
    out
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
    let pass2 = absorb_pobox_hash(&pass1);
    normalize_mail_stop_text(&pass2)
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

pub(crate) fn dir_word_to_letter(word: &str) -> Option<&'static str> {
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
        "apt" | "ste" | "unit" | "bldg" | "twr" | "pav" | "rm" | "ofc" | "lot" | "spc" | "wing"
    )
}

pub(super) fn is_spaced_suffix_prefix_v7(prefix: &str) -> bool {
    matches!(
        prefix,
        "ste" | "apt" | "unit" | "ofc" | "rm" | "bldg" | "twr" | "pav"
    )
}

pub(super) fn is_dir_word_prefix_v7(prefix: &str) -> bool {
    matches!(
        prefix,
        "ste" | "apt" | "unit" | "bldg" | "twr" | "pav" | "fl" | "rm" | "ofc" | "wing"
    )
}

fn output_unit_prefix(prefix: &str) -> &str {
    if prefix == "ofc" {
        "ste"
    } else {
        prefix
    }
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

pub(crate) fn floor_value_norm_v7(value: &str) -> Option<String> {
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

fn consume_floor_list_sep(bytes: &[u8], start: usize) -> Option<usize> {
    let pos = skip_spaces(bytes, start);
    if pos >= bytes.len() {
        return None;
    }
    match bytes[pos] {
        b',' => {
            let after_comma = skip_spaces(bytes, pos + 1);
            if bytes.get(after_comma) == Some(&b'&') {
                return Some(skip_spaces(bytes, after_comma + 1));
            }
            if bytes[after_comma..].starts_with(b"and") && is_word_end(bytes, after_comma + 3) {
                return Some(skip_spaces(bytes, after_comma + 3));
            }
            Some(after_comma)
        }
        b'/' | b'&' | b'-' => Some(skip_spaces(bytes, pos + 1)),
        b'a' if pos > start && bytes[pos..].starts_with(b"and") && is_word_end(bytes, pos + 3) => {
            Some(skip_spaces(bytes, pos + 3))
        }
        _ => None,
    }
}

fn consume_floor_list_at(text: &str, start: usize) -> Option<(String, usize)> {
    let bytes = text.as_bytes();
    let mut pos = start;
    let mut norms: Vec<String> = Vec::with_capacity(5);
    loop {
        let atom_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_alphanumeric() {
            pos += 1;
        }
        if pos == atom_start {
            return None;
        }
        let norm = floor_value_norm_v7(&text[atom_start..pos])?;
        norms.push(norm);
        let atom_end = pos;
        if norms.len() >= 5 {
            return Some((norms.join("-"), atom_end));
        }
        let Some(next_start) = consume_floor_list_sep(bytes, atom_end) else {
            return Some((norms.join("-"), atom_end));
        };
        let mut peek_end = next_start;
        while peek_end < bytes.len() && bytes[peek_end].is_ascii_alphanumeric() {
            peek_end += 1;
        }
        if peek_end == next_start || floor_value_norm_v7(&text[next_start..peek_end]).is_none() {
            return Some((norms.join("-"), atom_end));
        }
        pos = next_start;
    }
}

pub(super) fn floor_list_norm_v7(value: &str) -> Option<String> {
    let folded = fold_address_text(value);
    let trimmed = folded.trim();
    if trimmed.is_empty() {
        return None;
    }
    let bytes = trimmed.as_bytes();
    let mut pos = 0usize;
    let mut norms: Vec<String> = Vec::with_capacity(5);
    loop {
        let mut next_sep_start = pos;
        let mut found_sep: Option<usize> = None;
        while next_sep_start < bytes.len() {
            let b = bytes[next_sep_start];
            if matches!(b, b',' | b'/' | b'&' | b'-') {
                found_sep = consume_floor_list_sep(bytes, next_sep_start);
                break;
            }
            if b.is_ascii_whitespace() {
                let ws_end = skip_spaces(bytes, next_sep_start);
                if ws_end < bytes.len() {
                    if matches!(bytes[ws_end], b',' | b'/' | b'&' | b'-') {
                        found_sep = consume_floor_list_sep(bytes, next_sep_start);
                        break;
                    }
                    if bytes[ws_end..].starts_with(b"and") && is_word_end(bytes, ws_end + 3) {
                        found_sep = Some(skip_spaces(bytes, ws_end + 3));
                        break;
                    }
                }
            }
            next_sep_start += 1;
        }
        let part = &trimmed[pos..next_sep_start];
        norms.push(floor_value_norm_v7(part)?);
        if norms.len() > 5 {
            return None;
        }
        match found_sep {
            Some(after_sep) => {
                if after_sep >= bytes.len() {
                    return None;
                }
                pos = after_sep;
            }
            None => break,
        }
    }
    Some(norms.join("-"))
}

pub(crate) fn wing_value_norm_v7(value: &str) -> Option<String> {
    let folded = fold_address_text(value);
    let trimmed = folded.trim_matches(|ch: char| !ch.is_ascii_alphanumeric());
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return None;
    }
    if let Some(dir) = dir_word_to_letter(trimmed) {
        return Some(format!("wing{dir}"));
    }
    if trimmed.len() == 1 && trimmed.as_bytes()[0].is_ascii_lowercase() {
        return Some(format!("wing{trimmed}"));
    }
    let bytes = trimmed.as_bytes();
    let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
    if (1..=3).contains(&digits)
        && (digits == bytes.len()
            || (digits + 1 == bytes.len() && bytes[digits].is_ascii_lowercase()))
    {
        return Some(format!("wing{}", strip_unit_leading_zeros(trimmed)));
    }
    None
}

fn has_street_type_v7(tokens: &[&str]) -> bool {
    tokens
        .iter()
        .skip(1)
        .any(|token| street_token_is_suffix(token))
        || has_route_designator_v7(tokens, false)
}

pub(super) fn can_peel_guarded_tail(prefix_text: &str, allow_after_floor: bool) -> bool {
    let folded = fold_address_text(prefix_text);
    let rem_tokens: Vec<&str> = folded
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|t| !t.is_empty())
        .collect();
    if rem_tokens.is_empty() {
        return true;
    }
    let trimmed_end = folded.trim_end();
    if trimmed_end.ends_with(',') || trimmed_end.ends_with('#') {
        return true;
    }
    if has_street_type_v7(&rem_tokens) {
        return true;
    }
    if !house_number_token(rem_tokens[0]) {
        return true;
    }
    allow_after_floor
        && matches!(
            *rem_tokens.last().unwrap(),
            "floor" | "floors" | "flr" | "fl"
        )
}

pub(super) fn can_peel_rm_tail(prefix_text: &str) -> bool {
    let folded = fold_address_text(prefix_text);
    let rem_tokens: Vec<&str> = folded
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|t| !t.is_empty())
        .collect();
    if rem_tokens.is_empty() {
        return true;
    }
    let trimmed_end = folded.trim_end();
    if trimmed_end.ends_with(',') || trimmed_end.ends_with('#') {
        return true;
    }
    if !house_number_token(rem_tokens[0]) {
        return true;
    }
    let mut idx = 1usize;
    if rem_tokens[0].bytes().all(|b| b.is_ascii_digit())
        && idx < rem_tokens.len()
        && rem_tokens[idx].len() == 1
        && rem_tokens[idx].as_bytes()[0].is_ascii_lowercase()
    {
        idx += 1;
    }
    while idx < rem_tokens.len() && super::address_evidence_token_is_directional(rem_tokens[idx]) {
        idx += 1;
    }
    idx < rem_tokens.len()
}

pub(super) fn is_pmb_unit_norm(unit_text: &str) -> bool {
    !unit_text.is_empty() && unit_text.split('~').any(|part| part.starts_with("pmb"))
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
    format!("{}{cleaned}", output_unit_prefix(prefix))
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
    format!("{}{cleaned}", output_unit_prefix(prefix))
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
        if let Some(floor_val) = floor_list_norm_v7(trimmed) {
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
    parse_unit_at_v7_guarded(text, start, false, None, None)
}

fn is_route_hash_sep_byte(b: u8) -> bool {
    b.is_ascii_whitespace() || matches!(b, b'-' | b'_')
}

fn prev_route_hash_word<'a>(
    text: &'a str,
    bytes: &[u8],
    before: usize,
) -> Option<(usize, &'a str, bool, bool)> {
    let mut sep_start = before;
    while sep_start > 0 && is_route_hash_sep_byte(bytes[sep_start - 1]) {
        sep_start -= 1;
    }
    let had_sep = sep_start < before;
    let (p_end, had_dot) = if sep_start > 0 && bytes[sep_start - 1] == b'.' {
        (sep_start - 1, true)
    } else {
        (sep_start, false)
    };
    if !had_sep && !had_dot {
        return None;
    }
    let mut p_start = p_end;
    while p_start > 0 && bytes[p_start - 1].is_ascii_alphanumeric() {
        p_start -= 1;
    }
    (p_start < p_end).then_some((p_start, &text[p_start..p_end], had_dot, had_sep))
}

fn strip_guarded_route_hash_suffix(folded: &str) -> Option<&str> {
    let bytes = folded.as_bytes();
    let mut end = bytes.len();
    while end > 0 && is_route_hash_sep_byte(bytes[end - 1]) {
        end -= 1;
    }
    if end > 0 && bytes[end - 1] == b'.' {
        end -= 1;
    }
    let mut start = end;
    while start > 0 && bytes[start - 1].is_ascii_alphanumeric() {
        start -= 1;
    }
    if start == end {
        return None;
    }
    let word = &folded[start..end];
    if matches!(word, "hwy" | "highway" | "route" | "rte" | "rt") {
        if let Some((p1, w1, dot1, sep1)) = prev_route_hash_word(folded, bytes, start) {
            if w1 == "market" && !dot1 && sep1 {
                if matches!(word, "hwy" | "highway")
                    && let Some((p2, w2, dot2, sep2)) = prev_route_hash_word(folded, bytes, p1)
                {
                    if matches!(w2, "farm" | "ranch") && !dot2 && sep2 {
                        return Some(&folded[..p2]);
                    }
                    if w2 == "to"
                        && !dot2
                        && sep2
                        && let Some((p3, w3, dot3, sep3)) = prev_route_hash_word(folded, bytes, p2)
                        && matches!(w3, "farm" | "ranch")
                        && !dot3
                        && sep3
                    {
                        return Some(&folded[..p3]);
                    }
                }
                return Some(&folded[..p1]);
            }
            if w1 == "s"
                && sep1
                && let Some((p2, w2, _, _)) = prev_route_hash_word(folded, bytes, p1)
                && w2 == "u"
            {
                return Some(&folded[..p2]);
            }
            if matches!(w1, "co" | "st") {
                return Some(&folded[..p1]);
            }
            if !dot1
                && sep1
                && matches!(
                    w1,
                    "county"
                        | "state"
                        | "ranch"
                        | "us"
                        | "interstate"
                        | "sr"
                        | "sh"
                        | "cr"
                        | "fm"
                        | "rm"
                        | "ih"
                        | "rr"
                )
            {
                return Some(&folded[..p1]);
            }
        }
        return Some(&folded[..start]);
    }
    if matches!(word, "rd" | "road") {
        let (p1, w1, dot1, sep1) = prev_route_hash_word(folded, bytes, start)?;
        if w1 == "market" && !dot1 && sep1 {
            if let Some((p2, w2, dot2, sep2)) = prev_route_hash_word(folded, bytes, p1) {
                if matches!(w2, "farm" | "ranch") && !dot2 && sep2 {
                    return Some(&folded[..p2]);
                }
                if w2 == "to"
                    && !dot2
                    && sep2
                    && let Some((p3, w3, dot3, sep3)) = prev_route_hash_word(folded, bytes, p2)
                    && matches!(w3, "farm" | "ranch")
                    && !dot3
                    && sep3
                {
                    return Some(&folded[..p3]);
                }
            }
            return Some(&folded[..p1]);
        }
        if matches!(w1, "co" | "st") {
            return Some(&folded[..p1]);
        }
        if !dot1 && sep1 && matches!(w1, "county" | "state" | "ranch" | "fm" | "rm" | "rr") {
            return Some(&folded[..p1]);
        }
        return None;
    }
    if word == "market" {
        let (p1, w1, dot1, sep1) = prev_route_hash_word(folded, bytes, start)?;
        if matches!(w1, "farm" | "ranch") && !dot1 && sep1 {
            return Some(&folded[..p1]);
        }
        if w1 == "to"
            && !dot1
            && sep1
            && let Some((p2, w2, dot2, sep2)) = prev_route_hash_word(folded, bytes, p1)
            && matches!(w2, "farm" | "ranch")
            && !dot2
            && sep2
        {
            return Some(&folded[..p2]);
        }
        return None;
    }
    if word == "s" {
        let (p1, w1, _, _) = prev_route_hash_word(folded, bytes, start)?;
        return (w1 == "u").then_some(&folded[..p1]);
    }
    if matches!(
        word,
        "us" | "sr" | "sh" | "cr" | "fm" | "rm" | "ih" | "interstate" | "i" | "rr"
    ) {
        return Some(&folded[..start]);
    }
    None
}

fn is_compact_route_num_tok_with_prefixes(tok: &str, prefixes: &[&str]) -> bool {
    for &pfx in prefixes {
        if let Some(rest) = tok.strip_prefix(pfx) {
            let bytes = rest.as_bytes();
            if bytes.is_empty() || !bytes[0].is_ascii_digit() {
                continue;
            }
            let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
            if digits == bytes.len()
                || (digits + 1 == bytes.len() && bytes[digits].is_ascii_lowercase())
            {
                return true;
            }
        }
    }
    false
}

fn is_compact_prefixed_route_num_tok(tok: &str) -> bool {
    const PREFIXES: &[&str] = &[
        "hwy", "rte", "us", "ih", "sr", "sh", "cr", "fm", "rm", "rr", "rt", "i",
    ];
    is_compact_route_num_tok_with_prefixes(tok, PREFIXES)
}

fn is_compact_route_num_tok(tok: &str) -> bool {
    const PREFIXES: &[&str] = &[
        "hwy", "rte", "us", "ih", "sr", "sh", "cr", "fm", "rm", "rr", "rt", "i", "",
    ];
    is_compact_route_num_tok_with_prefixes(tok, PREFIXES)
}

fn is_compound_route_keyword(tok: &str) -> bool {
    matches!(
        tok,
        "us" | "state"
            | "st"
            | "sr"
            | "sh"
            | "county"
            | "co"
            | "cr"
            | "interstate"
            | "ih"
            | "i"
            | "route"
            | "rte"
            | "rt"
            | "hwy"
            | "highway"
            | "road"
            | "rd"
            | "farm"
            | "ranch"
            | "to"
            | "market"
            | "fm"
            | "rm"
            | "rr"
    )
}

pub(crate) fn is_compound_route_slash_prefix(before: &str) -> bool {
    let trimmed = before.trim_end_matches(|c: char| c.is_ascii_whitespace());
    if !(trimmed.ends_with('/') || trimmed.ends_with('&')) {
        return false;
    }
    let tokens: Vec<&str> = before
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|t| !t.is_empty())
        .collect();
    if tokens.len() < 2 || !house_number_token(tokens[0]) {
        return false;
    }
    let is_house_suffix = tokens[0].bytes().all(|b| b.is_ascii_digit())
        && tokens[1].len() == 1
        && tokens[1].as_bytes()[0].is_ascii_lowercase()
        && !(tokens[1] == "i" && tokens.get(2).is_some_and(|t| house_number_token(t)))
        && !(tokens[1] == "u" && tokens.get(2) == Some(&"s"));
    let tail = &tokens[if is_house_suffix { 2 } else { 1 }..];
    let has_us_pair = tail.windows(2).any(|pair| pair == ["u", "s"]);
    if tail.is_empty()
        || !tail
            .iter()
            .any(|tok| tok.bytes().any(|b| b.is_ascii_digit()))
        || (!has_us_pair
            && !tail.iter().any(|&tok| {
                is_compound_route_keyword(tok) || is_compact_prefixed_route_num_tok(tok)
            }))
    {
        return false;
    }
    let tbl = tables();
    tail.iter().enumerate().all(|(i, &tok)| {
        tbl.directional.contains_key(tok)
            || is_compound_route_keyword(tok)
            || (tok == "u" && tail.get(i + 1) == Some(&"s"))
            || is_compact_route_num_tok(tok)
    })
}

pub(crate) fn can_peel_rm_prefix(prefix_text: &str) -> bool {
    let folded = fold_address_text(prefix_text);
    can_peel_rm_tail(&folded) && !is_compound_route_slash_prefix(&folded)
}

pub(crate) fn is_guarded_route_hash_prefix(prefix_text: &str) -> bool {
    let folded = fold_address_text(prefix_text);
    let Some(before) = strip_guarded_route_hash_suffix(&folded) else {
        return false;
    };
    !can_peel_rm_tail(before) || is_compound_route_slash_prefix(before)
}

pub(crate) fn is_guarded_route_matcher_prefix(prefix_text: &str) -> bool {
    let folded = fold_address_text(prefix_text);
    let stripped =
        folded.trim_end_matches(|c: char| c.is_ascii_whitespace() || matches!(c, ',' | '#'));
    is_compound_route_slash_prefix(stripped) || is_guarded_route_hash_prefix(stripped)
}

fn parse_unit_at_v7_guarded(
    text: &str,
    start: usize,
    skip_pmb: bool,
    guard_prefix: Option<&str>,
    rm_guard_prefix: Option<&str>,
) -> UnitMatch {
    let tail = &text[start..];
    if tail.starts_with('#') {
        if guard_prefix.is_some_and(is_guarded_route_hash_prefix) {
            return no_unit_match();
        }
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
            if key == "pmb" && skip_pmb {
                return no_unit_match();
            }
            if key == "ms"
                && guard_prefix.is_some_and(|prefix| !can_peel_guarded_tail(prefix, false))
            {
                return no_unit_match();
            }
            if key == "rm"
                && rm_guard_prefix
                    .or(guard_prefix)
                    .is_some_and(|prefix| !can_peel_rm_prefix(prefix))
            {
                return no_unit_match();
            }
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
    let Some((floor_val, list_end)) = consume_floor_list_at(text, start) else {
        return no_unit_match();
    };
    let word_start = skip_spaces(bytes, list_end);
    if word_start == list_end {
        return no_unit_match();
    }
    let word_len = if bytes[word_start..].starts_with(b"floors") {
        6
    } else if bytes[word_start..].starts_with(b"floor") {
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

pub(super) fn parse_floor_prefix_at_v7(text: &str, start: usize) -> UnitMatch {
    let bytes = text.as_bytes();
    let word_len = if bytes[start..].starts_with(b"floors") {
        6
    } else if bytes[start..].starts_with(b"floor") {
        5
    } else if bytes[start..].starts_with(b"flr") {
        3
    } else if bytes[start..].starts_with(b"fl") {
        2
    } else {
        return no_unit_match();
    };
    let mut pos = start + word_len;
    if bytes.get(pos) == Some(&b'.') {
        pos += 1;
    }
    let after_ws = skip_spaces(bytes, pos);
    let val_start = if bytes
        .get(after_ws)
        .is_some_and(|b| matches!(b, b'-' | b':' | b'/' | b'#'))
    {
        skip_spaces(bytes, after_ws + 1)
    } else if after_ws > pos {
        after_ws
    } else {
        return no_unit_match();
    };
    let Some((floor_val, list_end)) = consume_floor_list_at(text, val_start) else {
        return no_unit_match();
    };
    if !is_trailing_unit_remainder_allowed(&text[list_end..]) {
        return no_unit_match();
    }
    UnitMatch {
        matched: true,
        unit: format!("fl{floor_val}"),
        has_value: true,
    }
}

pub(super) fn parse_wing_at_v7(text: &str, start: usize) -> UnitMatch {
    let bytes = text.as_bytes();
    let mut pos = start;
    while pos < bytes.len() && bytes[pos].is_ascii_alphanumeric() {
        pos += 1;
    }
    if pos == start {
        return no_unit_match();
    }
    let Some(wing_unit) = wing_value_norm_v7(&text[start..pos]) else {
        return no_unit_match();
    };
    let word_start = skip_spaces(bytes, pos);
    if word_start == pos || !bytes[word_start..].starts_with(b"wing") {
        return no_unit_match();
    }
    let mut end = word_start + 4;
    if bytes.get(end) == Some(&b'.') {
        end += 1;
    }
    if !is_trailing_unit_remainder_allowed(&text[end..]) {
        return no_unit_match();
    }
    UnitMatch {
        matched: true,
        unit: wing_unit,
        has_value: true,
    }
}

pub(super) fn parse_full_unit_v7(text: &str) -> UnitMatch {
    parse_full_unit_v7_guarded(text, false, None)
}

pub(super) fn parse_full_unit_v7_guarded(
    text: &str,
    skip_pmb: bool,
    guard_prefix: Option<&str>,
) -> UnitMatch {
    let bytes = text.as_bytes();
    let mut start = skip_spaces(bytes, 0);
    if bytes.get(start) == Some(&b'(') {
        start = skip_spaces(bytes, start + 1);
    }
    parse_unit_at_v7_guarded(text, start, skip_pmb, guard_prefix, guard_prefix)
}

pub(super) fn parse_full_floor_v7(text: &str) -> UnitMatch {
    let bytes = text.as_bytes();
    let mut start = skip_spaces(bytes, 0);
    if bytes.get(start) == Some(&b'(') {
        start = skip_spaces(bytes, start + 1);
    }
    let suffix_match = parse_floor_at_v7(text, start);
    if suffix_match.matched && !suffix_match.unit.is_empty() {
        return suffix_match;
    }
    parse_floor_prefix_at_v7(text, start)
}

pub(super) fn parse_full_wing_v7(text: &str) -> UnitMatch {
    let bytes = text.as_bytes();
    let mut start = skip_spaces(bytes, 0);
    if bytes.get(start) == Some(&b'(') {
        start = skip_spaces(bytes, start + 1);
    }
    parse_wing_at_v7(text, start)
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
        let floor = parse_floor_prefix_at_v7(text, start);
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
        let wing = parse_wing_at_v7(text, start);
        if wing.matched && !wing.unit.is_empty() && can_peel_guarded_tail(&text[..idx], true) {
            return Some((wing.unit, idx, true));
        }
    }
    let has_pobox = text.contains("pobox");
    for (idx, ch) in text.char_indices() {
        let start = if idx == 0 && !is_tail_lead_char(ch) {
            0
        } else if is_tail_lead_char(ch) {
            idx + ch.len_utf8()
        } else {
            continue;
        };
        let rm_guard = if ch == '/' {
            &text[..start]
        } else {
            &text[..idx]
        };
        let candidate =
            parse_unit_at_v7_guarded(text, start, false, Some(&text[..idx]), Some(rm_guard));
        if candidate.matched && !candidate.unit.is_empty() {
            return Some((candidate.unit, idx, candidate.has_value));
        }
    }
    if !has_pobox {
        let bytes = text.as_bytes();
        for idx in 1..bytes.len() {
            if bytes[idx] == b'#' && bytes[idx - 1].is_ascii_alphanumeric() {
                if is_guarded_route_hash_prefix(&text[..idx]) {
                    continue;
                }
                let candidate = parse_unit_at_v7(text, idx);
                if candidate.matched && !candidate.unit.is_empty() {
                    return Some((candidate.unit, idx, candidate.has_value));
                }
            }
        }
    }
    None
}

pub(super) fn peel_additional_units_v7(mut street: String, collected: &mut Vec<String>) -> String {
    for _ in 0..6 {
        let Some((unit_extra, cut_at, has_value)) = tail_unit_v7(&street) else {
            break;
        };
        let rem = &street[..cut_at];
        let rem_tokens: Vec<&str> = rem
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|t| !t.is_empty())
            .collect();
        if rem_tokens.len() < 2 || !(house_number_token(rem_tokens[0]) || rem_tokens[0] == "pobox")
        {
            break;
        }
        if !(has_value
            || super::has_named_street_type(&rem_tokens)
            || rem.trim_end().ends_with(','))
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
        ("twr", 1),
        ("pav", 1),
        ("ste", 5),
        ("apt", 5),
        ("ofc", 5),
        ("spc", 5),
        ("lot", 5),
        ("key", 5),
        ("pmb", 6),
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

fn is_kept_street_unit_prefix(prefix: &str) -> bool {
    matches!(
        prefix,
        "ste" | "unit" | "apt" | "rm" | "bldg" | "twr" | "pav" | "pmb"
    )
}

pub(super) fn combine_unit_parts_v7(units: Vec<String>, has_street: bool) -> String {
    let mut unique: Vec<String> = Vec::new();
    for unit in units {
        if !unit.is_empty() && !unique.contains(&unit) {
            unique.push(unit);
        }
    }
    let mut kept: Vec<String> = if !has_street {
        unique
    } else {
        unique
            .into_iter()
            .filter(|u| is_kept_street_unit_prefix(unit_sort_rank(u).1))
            .collect()
    };
    if kept.len() <= 1 {
        return kept.into_iter().next().unwrap_or_default();
    }
    kept.sort_by(|left, right| {
        let (lr, lp) = unit_sort_rank(left);
        let (rr, rp) = unit_sort_rank(right);
        lr.cmp(&rr)
            .then_with(|| lp.cmp(rp))
            .then_with(|| left.cmp(right))
    });
    kept.join("~")
}

pub(super) fn has_route_designator_v7(tokens: &[&str], named_only: bool) -> bool {
    for (idx, &tok) in tokens.iter().enumerate().skip(1) {
        let is_route = if named_only {
            matches!(
                tok,
                "interstate" | "us" | "sr" | "sh" | "cr" | "fm" | "rm" | "ih"
            )
        } else {
            matches!(
                tok,
                "interstate" | "us" | "sr" | "sh" | "cr" | "fm" | "rm" | "ih" | "i"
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
