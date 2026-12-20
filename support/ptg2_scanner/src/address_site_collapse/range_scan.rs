//! Zero-regex linear-time multi-unit and range scanners mirroring `api/npi_address_unit_signature.py`.

use crate::address_canon::fold_address_text;

use super::scan::{
    find_first_floor_prefix, find_first_floor_suffix, find_first_unit_surface_start,
    find_first_wing_prefix, find_first_wing_suffix, find_signed_floor_span, has_signed_floor,
    is_wb_after, is_wb_before, lstrip_tail_sep, match_any_word_ci, match_ascii_ci,
    match_floor_endpt_candidates, match_floor_prefix_delim, match_floor_word_prefix,
    match_floor_word_prefix_no_lead_wb, match_ordinal_suffix, match_word_ci,
    raw_tail_after_street_core, skip_hspace, skip_ws, CARDINAL_FLOOR_WORDS, FLOOR_WORDS,
    ORDINAL_WORDS,
};

const PLURAL_UNIT_WORDS: &[&str] = &[
    "suites",
    "rooms",
    "units",
    "apartments",
    "apts",
    "bldgs",
    "buildings",
    "towers",
    "twrs",
    "floors",
    "flrs",
    "levels",
    "lvls",
    "wings",
];

// Exact Python alternation order from `_RANGE_UNIT_PREFIX` in `api/npi_address_unit_signature.py`.
const RANGE_UNIT_PREFIX_WORDS: &[&str] = &[
    "ste",
    "suite",
    "unit",
    "apt",
    "apartment",
    "rm",
    "room",
    "office",
    "ofc",
    "bldg",
    "building",
    "twr",
    "tower",
    "fl",
    "flr",
    "floor",
    "lvl",
    "level",
    "wing",
];

const LETTER_RANGE_LEAD_WORDS: &[&str] = RANGE_UNIT_PREFIX_WORDS;

const RANGE_DESIGNATOR_PREFIX_WORDS: &[&str] = &[
    "ste", "unit", "rm", "room", "apt", "ofc", "bldg", "twr", "pav", "fl", "flr", "lvl", "no",
    "num", "nbr",
];

#[inline]
pub(super) fn safe_i64(digits: &str) -> Option<i64> {
    if !digits.is_empty() && digits.len() <= 18 && digits.bytes().all(|b| b.is_ascii_digit()) {
        digits.parse::<i64>().ok()
    } else {
        None
    }
}

pub(super) fn is_numeric_range(left: &str, right: &str) -> bool {
    let (Some(left_int), Some(right_int)) = (safe_i64(left), safe_i64(right)) else {
        return false;
    };
    if right_int <= left_int {
        return false;
    }
    if left.len() == right.len() {
        true
    } else {
        right_int - left_int <= 10
    }
}

pub(super) fn is_mixed_alnum_range_groups(
    prefix_a: &str,
    digits_a: &str,
    suffix_a: &str,
    prefix_b: &str,
    digits_b: &str,
    suffix_b: &str,
) -> bool {
    if prefix_a.is_empty() && suffix_a.is_empty() && prefix_b.is_empty() && suffix_b.is_empty() {
        return false;
    }
    let (Some(num_a), Some(num_b)) = (safe_i64(digits_a), safe_i64(digits_b)) else {
        return false;
    };
    let p_a = prefix_a.to_ascii_lowercase();
    let p_b = prefix_b.to_ascii_lowercase();
    if RANGE_DESIGNATOR_PREFIX_WORDS.contains(&p_a.as_str())
        || RANGE_DESIGNATOR_PREFIX_WORDS.contains(&p_b.as_str())
    {
        return false;
    }
    if p_a == p_b {
        num_b > num_a
            || (num_b == num_a && suffix_b.to_ascii_lowercase() > suffix_a.to_ascii_lowercase())
    } else {
        (p_a.is_empty() || p_b.is_empty() || p_b > p_a) && num_b >= num_a
    }
}

fn has_plural_unit_word(text: &str) -> bool {
    for (pos, ch) in text.char_indices() {
        if ch.is_ascii_alphabetic() && match_any_word_ci(text, pos, PLURAL_UNIT_WORDS).is_some() {
            return true;
        }
    }
    false
}

fn match_floor_range_conn(text: &str, pos: usize) -> Option<usize> {
    let ws1 = skip_ws(text, pos);
    let bytes = text.as_bytes();
    if ws1 >= bytes.len() {
        return None;
    }
    if matches!(bytes[ws1], b'-' | b'&' | b'/') {
        return Some(skip_ws(text, ws1 + 1));
    }
    for kw in ["through", "thru", "to"] {
        if let Some(end) = match_ascii_ci(text, ws1, kw) {
            return Some(skip_ws(text, end));
        }
    }
    if let Some(end) = match_word_ci(text, ws1, "and") {
        return Some(skip_ws(text, end));
    }
    None
}

pub(super) fn find_first_explicit_floor_range(text: &str) -> Option<usize> {
    for (pos, ch) in text.char_indices() {
        if !ch.is_ascii_alphanumeric() || !is_wb_before(text, pos) {
            continue;
        }
        // Branch 1: \b FLOOR_WORD PREFIX_DELIM ENDPT \s* CONN \s* (?:FLOOR_WORD PREFIX_DELIM)? ENDPT \b
        if ch.is_ascii_alphabetic()
            && let Some(fw_end) = match_floor_word_prefix(text, pos)
            && let Some(e1_start) = match_floor_prefix_delim(text, fw_end)
        {
            for e1_end in match_floor_endpt_candidates(text, e1_start) {
                let Some(after_conn) = match_floor_range_conn(text, e1_end) else {
                    continue;
                };
                let ok_with_fw = match_floor_word_prefix_no_lead_wb(text, after_conn)
                    .and_then(|fw2| match_floor_prefix_delim(text, fw2))
                    .is_some_and(|e2s| {
                        match_floor_endpt_candidates(text, e2s)
                            .into_iter()
                            .any(|e2e| is_wb_after(text, e2e))
                    });
                let ok_without_fw = match_floor_endpt_candidates(text, after_conn)
                    .into_iter()
                    .any(|e2e| is_wb_after(text, e2e));
                if ok_with_fw || ok_without_fw {
                    return Some(pos);
                }
            }
        }
        // Branch 2: \b ENDPT \s* CONN \s* ENDPT \s+ FLOOR_WORD \b
        for e1_end in match_floor_endpt_candidates(text, pos) {
            let Some(after_conn) = match_floor_range_conn(text, e1_end) else {
                continue;
            };
            for e2_end in match_floor_endpt_candidates(text, after_conn) {
                let ws_after = skip_ws(text, e2_end);
                if ws_after > e2_end && match_any_word_ci(text, ws_after, FLOOR_WORDS).is_some() {
                    return Some(pos);
                }
            }
        }
    }
    None
}

pub(super) fn unit_surface_tail(folded_street: &str) -> &str {
    if folded_street.is_empty() {
        return "";
    }
    let candidates = [
        find_first_unit_surface_start(folded_street),
        find_first_explicit_floor_range(folded_street),
        find_signed_floor_span(folded_street, 0).map(|(s, _)| s),
        find_first_floor_prefix(folded_street, 0).map(|(s, _, _)| s),
        find_first_floor_suffix(folded_street, 0).map(|(s, _, _)| s),
        find_first_wing_prefix(folded_street, 0).map(|(s, _, _)| s),
        find_first_wing_suffix(folded_street, 0).map(|(s, _, _)| s),
    ];
    match candidates.into_iter().flatten().min() {
        Some(min_start) => &folded_street[min_start..],
        None => "",
    }
}

pub(super) fn resolve_unit_surfaces(
    folded_l1: &str,
    folded_l2: &str,
    street_text: &str,
) -> Vec<(String, bool)> {
    let street_core = street_text
        .trim()
        .trim_end_matches(|ch: char| ch.is_whitespace() || ch == ',');
    let starts_l2 = !street_core.is_empty()
        && !folded_l2.is_empty()
        && folded_l2.starts_with(street_core)
        && folded_l2[street_core.len()..]
            .chars()
            .next()
            .is_none_or(|c| !c.is_alphanumeric());
    let is_swapped = starts_l2 && !folded_l1.starts_with(street_core);
    let (street_line, unit_line) = if is_swapped {
        (folded_l2, folded_l1)
    } else {
        (folded_l1, folded_l2)
    };
    let mut surfaces: Vec<(String, bool)> = Vec::new();
    if !unit_line.is_empty() {
        surfaces.push((unit_line.to_string(), true));
    }
    let tail_after_core = if !street_core.is_empty()
        && street_line.starts_with(street_core)
        && street_line[street_core.len()..]
            .chars()
            .next()
            .is_none_or(|c| !c.is_alphanumeric())
    {
        lstrip_tail_sep(&street_line[street_core.len()..])
    } else {
        ""
    };
    let regex_tail = unit_surface_tail(street_line);
    let street_tail = if tail_after_core.chars().count() >= regex_tail.chars().count() {
        tail_after_core
    } else {
        regex_tail
    };
    if !street_tail.is_empty() {
        surfaces.push((street_tail.to_string(), false));
    }
    surfaces
}

pub(super) fn has_raw_unicode_dash_range(
    first_line: &str,
    second_line: &str,
    folded_l1: &str,
    folded_l2: &str,
    street_text: &str,
) -> bool {
    let has_udash = first_line.contains(['–', '—']) || second_line.contains(['–', '—']);
    if !has_udash {
        return false;
    }
    let street_core = street_text
        .trim()
        .trim_end_matches(|ch: char| ch.is_whitespace() || ch == ',');
    let starts_l2 = !street_core.is_empty()
        && !folded_l2.is_empty()
        && folded_l2.starts_with(street_core)
        && folded_l2[street_core.len()..]
            .chars()
            .next()
            .is_none_or(|c| !c.is_alphanumeric());
    let is_swapped = starts_l2 && !folded_l1.starts_with(street_core);
    let (raw_street, raw_unit_line) = if is_swapped {
        (second_line.trim(), first_line.trim())
    } else {
        (first_line.trim(), second_line.trim())
    };
    let mut raw_surfaces: Vec<&str> = Vec::new();
    if !raw_unit_line.is_empty() {
        raw_surfaces.push(raw_unit_line);
    }
    let raw_tail_core = raw_tail_after_street_core(raw_street, street_core);
    let raw_tail_regex = unit_surface_tail(raw_street);
    let raw_tail = if raw_tail_core.chars().count() >= raw_tail_regex.chars().count() {
        raw_tail_core
    } else {
        raw_tail_regex
    };
    if !raw_tail.is_empty() {
        raw_surfaces.push(raw_tail);
    }
    raw_surfaces.into_iter().any(has_range_span)
}

fn range_unit_prefix_ends_forward(text: &str, pos: usize) -> Vec<usize> {
    let mut out = Vec::new();
    if !is_wb_before(text, pos) {
        return out;
    }
    let bytes = text.as_bytes();
    for kw in RANGE_UNIT_PREFIX_WORDS {
        if let Some(end) = match_ascii_ci(text, pos, kw) {
            let after_dot = if bytes.get(end) == Some(&b'.') {
                end + 1
            } else {
                end
            };
            let next = skip_ws(text, after_dot);
            if !out.contains(&next) {
                out.push(next);
            }
        }
    }
    out
}

fn range_num_marker_ends_forward(text: &str, pos: usize) -> Vec<usize> {
    let mut out = Vec::new();
    let bytes = text.as_bytes();
    for kw in ["number", "num", "nbr", "no"] {
        if let Some(end) = match_ascii_ci(text, pos, kw) {
            let after_dot = if bytes.get(end) == Some(&b'.') {
                end + 1
            } else {
                end
            };
            let next = skip_ws(text, after_dot);
            if !out.contains(&next) {
                out.push(next);
            }
        }
    }
    if bytes.get(pos) == Some(&b'#') {
        let next = skip_ws(text, pos + 1);
        if !out.contains(&next) {
            out.push(next);
        }
    }
    out
}

/// Return all valid starting positions after optional `_RANGE_UNIT_PREFIX _RANGE_NUM_MARKER`
/// in exact Python regex backtracking order, plus whether any non-empty prefix was consumed.
fn range_prefix_candidates_forward(text: &str, pos: usize) -> Vec<(usize, bool)> {
    let mut out = Vec::with_capacity(6);
    let mut push_unique = |p: usize, non_empty: bool| {
        if !out.iter().any(|&(ep, ne)| ep == p && ne == non_empty) {
            out.push((p, non_empty));
        }
    };
    for after_u in range_unit_prefix_ends_forward(text, pos) {
        for after_n in range_num_marker_ends_forward(text, after_u) {
            push_unique(after_n, true);
        }
        push_unique(after_u, true);
    }
    for after_n in range_num_marker_ends_forward(text, pos) {
        push_unique(after_n, true);
    }
    push_unique(pos, false);
    out
}

fn match_inner_sep_forward(text: &str, pos: usize) -> Option<usize> {
    // (?:[ \t]*[-–—][ \t]*|[ \t]+)
    let h1 = skip_hspace(text, pos);
    if let Some(ch) = text[h1..].chars().next()
        && matches!(ch, '-' | '–' | '—')
    {
        return Some(skip_hspace(text, h1 + ch.len_utf8()));
    }
    if h1 > pos {
        return Some(h1);
    }
    None
}

fn is_range_conn_word_at(text: &str, pos: usize) -> bool {
    match_word_ci(text, pos, "through").is_some()
        || match_word_ci(text, pos, "thru").is_some()
        || match_word_ci(text, pos, "to").is_some()
}

fn match_range_alnum_endpt_forward(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    if start >= bytes.len() {
        return None;
    }
    // Try optional prefix [a-z]{1,4} + optional inner_sep before digits, OR direct digits
    let mut digit_starts = [None, None];
    let mut count = 0usize;
    if bytes[start].is_ascii_alphabetic() {
        let mut p_end = start;
        while p_end < bytes.len() && bytes[p_end].is_ascii_alphabetic() && p_end - start < 4 {
            p_end += 1;
        }
        // Try prefix lengths from longest down to 1
        for pe in (start + 1..=p_end).rev() {
            if let Some(after_sep) = match_inner_sep_forward(text, pe)
                && bytes.get(after_sep).is_some_and(u8::is_ascii_digit)
            {
                digit_starts[count] = Some(after_sep);
                count += 1;
                break;
            }
            if bytes.get(pe).is_some_and(u8::is_ascii_digit) {
                digit_starts[count] = Some(pe);
                count += 1;
                break;
            }
        }
    }
    if bytes[start].is_ascii_digit() {
        digit_starts[count] = Some(start);
        count += 1;
    }
    for d_start in digit_starts[..count].iter().flatten().copied() {
        let mut d_end = d_start;
        while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
            d_end += 1;
        }
        // Optional tail: (?:_RANGE_INNER_SEP (?!through\b|thru\b|to\b) [a-z]{1,4} | [a-z]{1,4} | -[0-9]+)
        if let Some(after_sep) = match_inner_sep_forward(text, d_end)
            && !is_range_conn_word_at(text, after_sep)
            && bytes.get(after_sep).is_some_and(u8::is_ascii_alphabetic)
        {
            let mut s_end = after_sep;
            while s_end < bytes.len() && bytes[s_end].is_ascii_alphabetic() && s_end - after_sep < 4
            {
                s_end += 1;
            }
            if is_wb_after(text, s_end) {
                return Some(s_end);
            }
        }
        if bytes.get(d_end).is_some_and(u8::is_ascii_alphabetic) {
            let mut s_end = d_end;
            while s_end < bytes.len() && bytes[s_end].is_ascii_alphabetic() && s_end - d_end < 4 {
                s_end += 1;
            }
            if is_wb_after(text, s_end) {
                return Some(s_end);
            }
        }
        if bytes.get(d_end) == Some(&b'-') && bytes.get(d_end + 1).is_some_and(u8::is_ascii_digit) {
            let mut d2_end = d_end + 1;
            while d2_end < bytes.len() && bytes[d2_end].is_ascii_digit() {
                d2_end += 1;
            }
            if is_wb_after(text, d2_end) {
                return Some(d2_end);
            }
        }
        if is_wb_after(text, d_end) {
            return Some(d_end);
        }
    }
    None
}

fn match_word_or_letter_endpt_forward(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    if !bytes.get(start).is_some_and(u8::is_ascii_alphabetic) {
        return None;
    }
    let mut end = start;
    while end < bytes.len() && bytes[end].is_ascii_alphabetic() {
        end += 1;
    }
    if !is_wb_after(text, end) {
        return None;
    }
    let tok = &text[start..end];
    if tok.len() == 1
        || ORDINAL_WORDS
            .iter()
            .any(|(w, _)| tok.eq_ignore_ascii_case(w))
        || CARDINAL_FLOOR_WORDS
            .iter()
            .any(|(w, _)| tok.eq_ignore_ascii_case(w))
    {
        return Some(end);
    }
    None
}

fn has_left_unit_range_endpt(text: &str, end: usize) -> bool {
    if end == 0 {
        return false;
    }
    // Walk back to find candidate left endpoint starts within a bounded window (<= 48 bytes before `end`)
    let window_start = text[..end]
        .char_indices()
        .rev()
        .take(48)
        .last()
        .map_or(0, |(idx, _)| idx);
    for (offset, ch) in text[window_start..end].char_indices() {
        if !ch.is_ascii_alphanumeric() {
            continue;
        }
        let abs = window_start + offset;
        // Option 2: \b(?:[a-z]|ORDINAL|CARDINAL) ending exactly at `end`
        if is_wb_before(text, abs)
            && let Some(m_end) = match_word_or_letter_endpt_forward(text, abs)
            && m_end == end
        {
            return true;
        }
        // Option 1: (?:_RANGE_UNIT_PREFIX _RANGE_NUM_MARKER|\b)_RANGE_ALNUM_ENDPT ending exactly at `end`
        // Because both _RANGE_UNIT_PREFIX and _RANGE_NUM_MARKER are optional, the lead can match empty at `abs`.
        if let Some(m_end) = match_range_alnum_endpt_forward(text, abs)
            && m_end == end
        {
            return true;
        }
    }
    false
}

fn has_right_unit_range_endpt(text: &str, start: usize) -> bool {
    // _RANGE_UNIT_PREFIX (?: _RANGE_NUM_MARKER _RANGE_ALNUM_ENDPT | [a-z]|ORDINAL|CARDINAL ) \b
    let mut after_unit_list = range_unit_prefix_ends_forward(text, start);
    if !after_unit_list.contains(&start) {
        after_unit_list.push(start);
    }
    for pos_u in after_unit_list {
        for after_m in range_num_marker_ends_forward(text, pos_u) {
            if match_range_alnum_endpt_forward(text, after_m).is_some() {
                return true;
            }
        }
        if match_range_alnum_endpt_forward(text, pos_u).is_some() {
            return true;
        }
        if match_word_or_letter_endpt_forward(text, pos_u).is_some() {
            return true;
        }
    }
    false
}

fn has_explicit_unit_range(text: &str) -> bool {
    for (pos, ch) in text.char_indices() {
        if !ch.eq_ignore_ascii_case(&'t') {
            continue;
        }
        let conn_end = if let Some(e) = match_ascii_ci(text, pos, "through") {
            e
        } else if let Some(e) = match_ascii_ci(text, pos, "thru") {
            if text.as_bytes().get(e) == Some(&b'.') {
                e + 1
            } else {
                e
            }
        } else if let Some(e) = match_ascii_ci(text, pos, "to") {
            e
        } else {
            continue;
        };
        // Must have [\s-]+ before `pos` and [\s-]+ after `conn_end`
        let mut left_sep_start = pos;
        for (idx, prev_ch) in text[..pos].char_indices().rev() {
            if prev_ch.is_whitespace() || prev_ch == '-' {
                left_sep_start = idx;
            } else {
                break;
            }
        }
        if left_sep_start == pos {
            continue;
        }
        let mut right_sep_end = conn_end;
        for (off, next_ch) in text[conn_end..].char_indices() {
            if next_ch.is_whitespace() || next_ch == '-' {
                right_sep_end = conn_end + off + next_ch.len_utf8();
            } else {
                break;
            }
        }
        if right_sep_end == conn_end {
            continue;
        }
        if has_left_unit_range_endpt(text, left_sep_start)
            && has_right_unit_range_endpt(text, right_sep_end)
        {
            return true;
        }
    }
    false
}

fn parse_explicit_endpt_forward(
    text: &str,
    start: usize,
) -> Option<(String, String, String, usize)> {
    // (?:(?P<p>[a-z]{1,4}) INNER_SEP? (?P<d>[0-9]+) (?P<s>[a-z]{0,4}) | (?P<d2>[0-9]+) (?:INNER_SEP? (?P<s2>[a-z]{1,4}))?) \b
    let bytes = text.as_bytes();
    if start >= bytes.len() {
        return None;
    }
    // Branch 1: p + opt inner_sep + d + s
    if bytes[start].is_ascii_alphabetic() {
        let mut p_max = start;
        while p_max < bytes.len() && bytes[p_max].is_ascii_alphabetic() && p_max - start < 4 {
            p_max += 1;
        }
        for p_end in (start + 1..=p_max).rev() {
            let p_str = &text[start..p_end];
            let d_start_opt = match_inner_sep_forward(text, p_end)
                .filter(|&ns| bytes.get(ns).is_some_and(u8::is_ascii_digit))
                .or_else(|| {
                    bytes
                        .get(p_end)
                        .is_some_and(u8::is_ascii_digit)
                        .then_some(p_end)
                });
            if let Some(d_start) = d_start_opt {
                let mut d_end = d_start;
                while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
                    d_end += 1;
                }
                let mut s_end = d_end;
                while s_end < bytes.len() && bytes[s_end].is_ascii_alphabetic() && s_end - d_end < 4
                {
                    s_end += 1;
                }
                if is_wb_after(text, s_end) {
                    return Some((
                        p_str.to_string(),
                        text[d_start..d_end].to_string(),
                        text[d_end..s_end].to_string(),
                        s_end,
                    ));
                }
            }
        }
    }
    // Branch 2: d2 + opt (opt inner_sep + s2)
    if bytes[start].is_ascii_digit() {
        let mut d_end = start;
        while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
            d_end += 1;
        }
        let d_str = &text[start..d_end];
        if let Some(after_sep) = match_inner_sep_forward(text, d_end)
            && bytes.get(after_sep).is_some_and(u8::is_ascii_alphabetic)
        {
            let mut s_end = after_sep;
            while s_end < bytes.len() && bytes[s_end].is_ascii_alphabetic() && s_end - after_sep < 4
            {
                s_end += 1;
            }
            if is_wb_after(text, s_end) {
                return Some((
                    String::new(),
                    d_str.to_string(),
                    text[after_sep..s_end].to_string(),
                    s_end,
                ));
            }
        }
        if bytes.get(d_end).is_some_and(u8::is_ascii_alphabetic) {
            let mut s_end = d_end;
            while s_end < bytes.len() && bytes[s_end].is_ascii_alphabetic() && s_end - d_end < 4 {
                s_end += 1;
            }
            if is_wb_after(text, s_end) {
                return Some((
                    String::new(),
                    d_str.to_string(),
                    text[d_end..s_end].to_string(),
                    s_end,
                ));
            }
        }
        if is_wb_after(text, d_end) {
            return Some((String::new(), d_str.to_string(), String::new(), d_end));
        }
    }
    None
}

fn match_explicit_left_endpt(left_text: &str) -> Option<(String, String, String)> {
    // (?:^|[\s,;(/])(?:_RANGE_UNIT_PREFIX _RANGE_NUM_MARKER)? _EXPLICIT_ENDPT_CORE $
    // Walk backwards from the end collecting bounded candidate anchors in O(1) per dash:
    // prefix + marker + core can never span ',', ';', '(', '/', >1 dash, or >7 whitespace tokens.
    let len = left_text.len();
    if len == 0 || !left_text.as_bytes()[len - 1].is_ascii_alphanumeric() {
        return None;
    }
    let mut anchors: Vec<usize> = Vec::with_capacity(8);
    let mut token_count = 0usize;
    let mut dash_count = 0usize;
    let mut in_token = false;
    let mut hit_start = true;
    for (idx, ch) in left_text.char_indices().rev() {
        if matches!(ch, ',' | ';' | '(' | '/') {
            anchors.push(idx + ch.len_utf8());
            hit_start = false;
            break;
        }
        if ch.is_whitespace() {
            anchors.push(idx + ch.len_utf8());
            if in_token {
                in_token = false;
                token_count += 1;
                if token_count >= 7 {
                    hit_start = false;
                    break;
                }
            }
            continue;
        }
        if matches!(ch, '-' | '–' | '—') {
            dash_count += 1;
            if dash_count >= 2 {
                hit_start = false;
                break;
            }
        } else if !(ch.is_ascii_alphanumeric() || matches!(ch, '.' | '#')) {
            hit_start = false;
            break;
        }
        in_token = true;
    }
    if hit_start {
        anchors.push(0);
    }
    anchors.reverse();
    anchors.dedup();
    for anchor in anchors {
        for (core_start, _) in range_prefix_candidates_forward(left_text, anchor) {
            if let Some((p, d, s, end)) = parse_explicit_endpt_forward(left_text, core_start)
                && end == len
            {
                return Some((p, d, s));
            }
        }
    }
    None
}

fn match_explicit_right_endpt(right_text: &str) -> Option<(String, String, String)> {
    for (core_start, _) in range_prefix_candidates_forward(right_text, 0) {
        if let Some((p, d, s, _)) = parse_explicit_endpt_forward(right_text, core_start) {
            return Some((p, d, s));
        }
    }
    None
}

fn has_explicit_alnum_interval(scan_text: &str) -> bool {
    let mut pos = 0usize;
    while pos < scan_text.len() {
        let h_start = pos;
        let after_h = skip_hspace(scan_text, pos);
        if let Some(ch) = scan_text[after_h..].chars().next()
            && matches!(ch, '-' | '–' | '—')
        {
            let dash_end = after_h + ch.len_utf8();
            let h_end = skip_hspace(scan_text, dash_end);
            let sep_start = if after_h > h_start || h_end > dash_end || matches!(ch, '–' | '—')
            {
                h_start
            } else {
                after_h
            };
            let sep_end = if after_h > h_start || h_end > dash_end || matches!(ch, '–' | '—') {
                h_end
            } else {
                dash_end
            };
            let sep_text = &scan_text[sep_start..sep_end];
            if let Some((lp, ld, ls)) = match_explicit_left_endpt(&scan_text[..sep_start])
                && let Some((rp, rd, rs)) = match_explicit_right_endpt(&scan_text[sep_end..])
                && is_mixed_alnum_range_groups(&lp, &ld, &ls, &rp, &rd, &rs)
            {
                let has_ws_or_udash =
                    sep_text.chars().any(char::is_whitespace) || sep_text.contains(['–', '—']);
                if has_ws_or_udash
                    || (!lp.is_empty() && !rp.is_empty())
                    || (!ls.is_empty() && !rs.is_empty())
                {
                    return true;
                }
            }
            pos = sep_end;
            continue;
        }
        let next_ch = scan_text[after_h..].chars().next();
        match next_ch {
            Some(c) => pos = after_h + c.len_utf8(),
            None => break,
        }
    }
    false
}

/// Match `\s*[-–—]\s*` starting at `start`; returns `(dash_end, has_ws_or_udash)`.
fn match_range_dash(text: &str, start: usize) -> Option<(usize, bool)> {
    let ws1 = skip_ws(text, start);
    let ch = text[ws1..].chars().next()?;
    if !matches!(ch, '-' | '–' | '—') {
        return None;
    }
    let after_ch = ws1 + ch.len_utf8();
    let ws2 = skip_ws(text, after_ch);
    let has_ws_or_udash = ws1 > start || ws2 > after_ch || matches!(ch, '–' | '—');
    Some((ws2, has_ws_or_udash))
}

fn match_unit_hyphen_span_at(text: &str, pos: usize) -> Option<(usize, bool)> {
    let bytes = text.as_bytes();
    for (num1_start, _) in range_prefix_candidates_forward(text, pos) {
        if !bytes.get(num1_start).is_some_and(u8::is_ascii_digit) {
            continue;
        }
        let mut num1_end = num1_start;
        while num1_end < bytes.len() && bytes[num1_end].is_ascii_digit() {
            num1_end += 1;
        }
        let left_s = &text[num1_start..num1_end];
        let mut after_left_opts = [None, None];
        let mut opt_count = 0usize;
        if let Some(ord_end) = match_ordinal_suffix(text, num1_end) {
            after_left_opts[opt_count] = Some(ord_end);
            opt_count += 1;
        }
        after_left_opts[opt_count] = Some(num1_end);
        opt_count += 1;
        for after_left in after_left_opts[..opt_count].iter().flatten().copied() {
            let Some((dash_end, has_ws_or_udash)) = match_range_dash(text, after_left) else {
                continue;
            };
            for (num2_start, _) in range_prefix_candidates_forward(text, dash_end) {
                if !bytes.get(num2_start).is_some_and(u8::is_ascii_digit) {
                    continue;
                }
                let mut num2_end = num2_start;
                while num2_end < bytes.len() && bytes[num2_end].is_ascii_digit() {
                    num2_end += 1;
                }
                let match_end = match_ordinal_suffix(text, num2_end)
                    .filter(|&oe| is_wb_after(text, oe))
                    .or_else(|| is_wb_after(text, num2_end).then_some(num2_end));
                if let Some(end) = match_end {
                    let right_s = &text[num2_start..num2_end];
                    let is_range = is_numeric_range(left_s, right_s)
                        || (has_ws_or_udash
                            && safe_i64(left_s)
                                .zip(safe_i64(right_s))
                                .is_some_and(|(ln, rn)| rn > ln));
                    return Some((end, is_range));
                }
            }
        }
    }
    None
}

fn skip_ascii_digits(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() && bytes[pos].is_ascii_digit() {
        pos += 1;
    }
    pos
}

fn has_unit_hyphen_span(scan_text: &str) -> bool {
    let bytes = scan_text.as_bytes();
    let mut pos = 0usize;
    while pos < scan_text.len() {
        let ch = scan_text[pos..].chars().next().expect("valid utf8");
        if ch.is_ascii_alphanumeric() || ch == '#' {
            if let Some((match_end, is_range)) = match_unit_hyphen_span_at(scan_text, pos) {
                if is_range {
                    return true;
                }
                pos = match_end;
                continue;
            }
            if ch.is_ascii_digit() {
                pos = skip_ascii_digits(bytes, pos);
                continue;
            }
        }
        pos += ch.len_utf8();
    }
    false
}

fn match_letter_range_span_at(text: &str, pos: usize) -> Option<(usize, bool)> {
    let bytes = text.as_bytes();
    let mut lead_ends: Vec<usize> = Vec::with_capacity(4);
    if bytes.get(pos).is_some_and(u8::is_ascii_alphabetic) && is_wb_before(text, pos) {
        for kw in LETTER_RANGE_LEAD_WORDS {
            if let Some(kw_end) = match_ascii_ci(text, pos, kw) {
                let mut sep_end = kw_end;
                while sep_end < text.len() {
                    let next_ch = text[sep_end..].chars().next().expect("valid utf8");
                    if next_ch.is_whitespace() || matches!(next_ch, '.' | '#' | ':' | '-') {
                        sep_end += next_ch.len_utf8();
                    } else {
                        break;
                    }
                }
                if !lead_ends.contains(&sep_end) {
                    lead_ends.push(sep_end);
                }
            }
        }
    }
    if pos == 0 && !lead_ends.contains(&0) {
        lead_ends.push(0);
    }
    for lead_end in lead_ends {
        let mut after_marker_opts = range_num_marker_ends_forward(text, lead_end);
        if !after_marker_opts.contains(&lead_end) {
            after_marker_opts.push(lead_end);
        }
        for l1_pos in after_marker_opts {
            if !bytes.get(l1_pos).is_some_and(u8::is_ascii_alphabetic) {
                continue;
            }
            let l1 = bytes[l1_pos].to_ascii_lowercase();
            let Some((dash_end, _)) = match_range_dash(text, l1_pos + 1) else {
                continue;
            };
            for (l2_pos, _) in range_prefix_candidates_forward(text, dash_end) {
                if bytes.get(l2_pos).is_some_and(u8::is_ascii_alphabetic)
                    && is_wb_after(text, l2_pos + 1)
                {
                    let l2 = bytes[l2_pos].to_ascii_lowercase();
                    return Some((l2_pos + 1, l2 > l1));
                }
            }
        }
    }
    None
}

fn has_letter_range_span(scan_text: &str) -> bool {
    let mut pos = 0usize;
    while pos < scan_text.len() {
        let ch = scan_text[pos..].chars().next().expect("valid utf8");
        if (pos == 0 || ch.is_ascii_alphabetic())
            && let Some((match_end, is_range)) = match_letter_range_span_at(scan_text, pos)
        {
            if is_range {
                return true;
            }
            pos = match_end;
            continue;
        }
        pos += ch.len_utf8();
    }
    false
}

fn has_alnum_letter_range(scan_text: &str) -> bool {
    let bytes = scan_text.as_bytes();
    let mut pos = 0usize;
    while pos < scan_text.len() {
        let ch = scan_text[pos..].chars().next().expect("valid utf8");
        if ch.is_ascii_digit() && is_wb_before(scan_text, pos) {
            let mut d_end = pos;
            while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
                d_end += 1;
            }
            if bytes.get(d_end).is_some_and(u8::is_ascii_alphabetic)
                && let Some((dash_end, _)) = match_range_dash(scan_text, d_end + 1)
            {
                let left_num = &scan_text[pos..d_end];
                let left_letter = bytes[d_end].to_ascii_lowercase();
                let r_after_num = match_ascii_ci(scan_text, dash_end, left_num);
                let mut matched: Option<(usize, bool)> = None;
                for r_pos in r_after_num.into_iter().chain(std::iter::once(dash_end)) {
                    if bytes.get(r_pos).is_some_and(u8::is_ascii_alphabetic)
                        && is_wb_after(scan_text, r_pos + 1)
                    {
                        matched =
                            Some((r_pos + 1, bytes[r_pos].to_ascii_lowercase() > left_letter));
                        break;
                    }
                }
                if let Some((match_end, is_range)) = matched {
                    if is_range {
                        return true;
                    }
                    pos = match_end;
                    continue;
                }
            }
        }
        pos += ch.len_utf8();
    }
    false
}

fn has_prefix_num_range(scan_text: &str) -> bool {
    let bytes = scan_text.as_bytes();
    let mut pos = 0usize;
    while pos < scan_text.len() {
        let ch = scan_text[pos..].chars().next().expect("valid utf8");
        if ch.is_ascii_alphabetic() && is_wb_before(scan_text, pos) {
            let mut p_end = pos;
            while p_end < bytes.len() && bytes[p_end].is_ascii_alphabetic() {
                p_end += 1;
            }
            let mut d_end = p_end;
            while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
                d_end += 1;
            }
            if d_end > p_end
                && let Some((dash_end, _)) = match_range_dash(scan_text, d_end)
            {
                let prefix = &scan_text[pos..p_end];
                if let Some(r_d_start) = match_ascii_ci(scan_text, dash_end, prefix) {
                    let mut r_d_end = r_d_start;
                    while r_d_end < bytes.len() && bytes[r_d_end].is_ascii_digit() {
                        r_d_end += 1;
                    }
                    if r_d_end > r_d_start && is_wb_after(scan_text, r_d_end) {
                        let is_range = safe_i64(&scan_text[p_end..d_end])
                            .zip(safe_i64(&scan_text[r_d_start..r_d_end]))
                            .is_some_and(|(ln, rn)| rn > ln);
                        if is_range {
                            return true;
                        }
                        pos = r_d_end;
                        continue;
                    }
                }
            }
        }
        pos += ch.len_utf8();
    }
    false
}

fn has_suffix_num_range(scan_text: &str) -> bool {
    let bytes = scan_text.as_bytes();
    let mut pos = 0usize;
    while pos < scan_text.len() {
        let ch = scan_text[pos..].chars().next().expect("valid utf8");
        if ch.is_ascii_digit() && is_wb_before(scan_text, pos) {
            let mut d_end = pos;
            while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
                d_end += 1;
            }
            let mut s_end = d_end;
            while s_end < bytes.len() && bytes[s_end].is_ascii_alphabetic() {
                s_end += 1;
            }
            if s_end > d_end
                && let Some((dash_end, _)) = match_range_dash(scan_text, s_end)
            {
                let mut r_d_end = dash_end;
                while r_d_end < bytes.len() && bytes[r_d_end].is_ascii_digit() {
                    r_d_end += 1;
                }
                let suffix = &scan_text[d_end..s_end];
                if r_d_end > dash_end
                    && let Some(r_s_end) = match_ascii_ci(scan_text, r_d_end, suffix)
                    && is_wb_after(scan_text, r_s_end)
                {
                    let is_range = safe_i64(&scan_text[pos..d_end])
                        .zip(safe_i64(&scan_text[dash_end..r_d_end]))
                        .is_some_and(|(ln, rn)| rn > ln);
                    if is_range {
                        return true;
                    }
                    pos = r_s_end;
                    continue;
                }
            }
        }
        pos += ch.len_utf8();
    }
    false
}

fn match_two_part_num_range_at(text: &str, pos: usize) -> Option<(usize, bool)> {
    let bytes = text.as_bytes();
    for (la_start, _) in range_prefix_candidates_forward(text, pos) {
        if !bytes.get(la_start).is_some_and(u8::is_ascii_digit) {
            continue;
        }
        let mut la_end = la_start;
        while la_end < bytes.len() && bytes[la_end].is_ascii_digit() {
            la_end += 1;
        }
        if bytes.get(la_end) != Some(&b'-') {
            continue;
        }
        let lb_start = la_end + 1;
        let mut lb_end = lb_start;
        while lb_end < bytes.len() && bytes[lb_end].is_ascii_digit() {
            lb_end += 1;
        }
        if lb_end == lb_start {
            continue;
        }
        let Some((dash_end, has_ws_or_udash)) = match_range_dash(text, lb_end) else {
            continue;
        };
        if !has_ws_or_udash {
            continue;
        }
        for (ra_start, _) in range_prefix_candidates_forward(text, dash_end) {
            if !bytes.get(ra_start).is_some_and(u8::is_ascii_digit) {
                continue;
            }
            let mut ra_end = ra_start;
            while ra_end < bytes.len() && bytes[ra_end].is_ascii_digit() {
                ra_end += 1;
            }
            if bytes.get(ra_end) != Some(&b'-') {
                continue;
            }
            let rb_start = ra_end + 1;
            let mut rb_end = rb_start;
            while rb_end < bytes.len() && bytes[rb_end].is_ascii_digit() {
                rb_end += 1;
            }
            if rb_end > rb_start && is_wb_after(text, rb_end) {
                let is_range = matches!(
                    (
                        safe_i64(&text[la_start..la_end]),
                        safe_i64(&text[lb_start..lb_end]),
                        safe_i64(&text[ra_start..ra_end]),
                        safe_i64(&text[rb_start..rb_end]),
                    ),
                    (Some(la), Some(lb), Some(ra), Some(rb)) if (la, lb) < (ra, rb)
                );
                return Some((rb_end, is_range));
            }
        }
    }
    None
}

fn has_two_part_num_range(scan_text: &str) -> bool {
    let bytes = scan_text.as_bytes();
    let mut pos = 0usize;
    while pos < scan_text.len() {
        let ch = scan_text[pos..].chars().next().expect("valid utf8");
        if ch.is_ascii_alphanumeric() || ch == '#' {
            if let Some((match_end, is_range)) = match_two_part_num_range_at(scan_text, pos) {
                if is_range {
                    return true;
                }
                pos = match_end;
                continue;
            }
            if ch.is_ascii_digit() {
                pos = skip_ascii_digits(bytes, pos);
                continue;
            }
        }
        pos += ch.len_utf8();
    }
    false
}

struct MixedEndpt<'a> {
    prefix: &'a str,
    inner_h_a: bool,
    digits: &'a str,
    inner_h_b: bool,
    suffix: &'a str,
    end: usize,
}

fn mixed_prefix_digit_starts(text: &str, start: usize) -> Vec<(&str, bool, usize)> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(2);
    if start >= bytes.len() {
        return out;
    }
    if bytes[start].is_ascii_alphabetic() {
        let mut alpha_end = start;
        while alpha_end < bytes.len() && bytes[alpha_end].is_ascii_alphabetic() {
            alpha_end += 1;
            if alpha_end - start > 4 {
                break;
            }
        }
        let alpha_len = alpha_end - start;
        if (1..=4).contains(&alpha_len) {
            if bytes.get(alpha_end).is_some_and(u8::is_ascii_digit) {
                out.push((&text[start..alpha_end], false, alpha_end));
            } else if bytes.get(alpha_end) == Some(&b'-')
                && bytes.get(alpha_end + 1).is_some_and(u8::is_ascii_digit)
            {
                out.push((&text[start..alpha_end], true, alpha_end + 1));
            }
        }
    } else if bytes[start].is_ascii_digit() {
        out.push(("", false, start));
    }
    out
}

fn collect_mixed_left_candidates(text: &str, core_start: usize) -> Vec<MixedEndpt<'_>> {
    // Exact Python backtracking order for:
    // (?:(?P<p1>[a-z]{1,4})(?P<ih1a>-)?)?(?P<d1>[0-9]+)(?:(?P<ih1b>-)?(?P<s1>[a-z]{1,4}))??
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(6);
    for (prefix, ih1a, d_start) in mixed_prefix_digit_starts(text, core_start) {
        let mut d_end = d_start;
        while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
            d_end += 1;
        }
        let digits = &text[d_start..d_end];
        // Lazy `??` tries empty s1 first!
        out.push(MixedEndpt {
            prefix,
            inner_h_a: ih1a,
            digits,
            inner_h_b: false,
            suffix: "",
            end: d_end,
        });
        if bytes.get(d_end) == Some(&b'-')
            && bytes.get(d_end + 1).is_some_and(u8::is_ascii_alphabetic)
        {
            let s_start = d_end + 1;
            let mut s_max = s_start;
            while s_max < bytes.len() && bytes[s_max].is_ascii_alphabetic() && s_max - s_start < 4 {
                s_max += 1;
            }
            for s_end in (s_start + 1..=s_max).rev() {
                out.push(MixedEndpt {
                    prefix,
                    inner_h_a: ih1a,
                    digits,
                    inner_h_b: true,
                    suffix: &text[s_start..s_end],
                    end: s_end,
                });
            }
        } else if bytes.get(d_end).is_some_and(u8::is_ascii_alphabetic) {
            let mut s_max = d_end;
            while s_max < bytes.len() && bytes[s_max].is_ascii_alphabetic() && s_max - d_end < 4 {
                s_max += 1;
            }
            for s_end in (d_end + 1..=s_max).rev() {
                out.push(MixedEndpt {
                    prefix,
                    inner_h_a: ih1a,
                    digits,
                    inner_h_b: false,
                    suffix: &text[d_end..s_end],
                    end: s_end,
                });
            }
        }
    }
    out
}

fn match_mixed_right_first(text: &str, core_start: usize) -> Option<MixedEndpt<'_>> {
    // Exact Python greedy order for:
    // (?:(?P<p2>[a-z]{1,4})(?P<ih2a>-)?)?(?P<d2>[0-9]+)(?:(?P<ih2b>-)?(?P<s2>[a-z]{1,4}))?\b
    let bytes = text.as_bytes();
    for (prefix, ih2a, d_start) in mixed_prefix_digit_starts(text, core_start) {
        let mut d_end = d_start;
        while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
            d_end += 1;
        }
        let digits = &text[d_start..d_end];
        if bytes.get(d_end) == Some(&b'-')
            && bytes.get(d_end + 1).is_some_and(u8::is_ascii_alphabetic)
        {
            let s_start = d_end + 1;
            let mut s_end = s_start;
            while s_end < bytes.len() && bytes[s_end].is_ascii_alphabetic() && s_end - s_start < 4 {
                s_end += 1;
            }
            if is_wb_after(text, s_end) {
                return Some(MixedEndpt {
                    prefix,
                    inner_h_a: ih2a,
                    digits,
                    inner_h_b: true,
                    suffix: &text[s_start..s_end],
                    end: s_end,
                });
            }
        } else if bytes.get(d_end).is_some_and(u8::is_ascii_alphabetic) {
            let mut s_end = d_end;
            while s_end < bytes.len() && bytes[s_end].is_ascii_alphabetic() && s_end - d_end < 4 {
                s_end += 1;
            }
            if is_wb_after(text, s_end) {
                return Some(MixedEndpt {
                    prefix,
                    inner_h_a: ih2a,
                    digits,
                    inner_h_b: false,
                    suffix: &text[d_end..s_end],
                    end: s_end,
                });
            }
        }
        if is_wb_after(text, d_end) {
            return Some(MixedEndpt {
                prefix,
                inner_h_a: ih2a,
                digits,
                inner_h_b: false,
                suffix: "",
                end: d_end,
            });
        }
    }
    None
}

fn eval_mixed_alnum_match(
    l: &MixedEndpt<'_>,
    r: &MixedEndpt<'_>,
    has_ws_or_udash: bool,
    has_rhs_pfx: bool,
) -> bool {
    if !is_mixed_alnum_range_groups(l.prefix, l.digits, l.suffix, r.prefix, r.digits, r.suffix) {
        return false;
    }
    let any_inner = l.inner_h_a || l.inner_h_b || r.inner_h_a || r.inner_h_b;
    if !any_inner || has_ws_or_udash || has_rhs_pfx {
        return true;
    }
    let same_pfx = !l.prefix.is_empty()
        && l.prefix.eq_ignore_ascii_case(r.prefix)
        && l.inner_h_a
        && r.inner_h_a;
    let same_sfx = !l.suffix.is_empty()
        && l.suffix.eq_ignore_ascii_case(r.suffix)
        && l.inner_h_b
        && r.inner_h_b;
    same_pfx || same_sfx
}

fn match_mixed_alnum_span_at(text: &str, pos: usize) -> Option<(usize, bool)> {
    for (core1_start, _) in range_prefix_candidates_forward(text, pos) {
        for left in collect_mixed_left_candidates(text, core1_start) {
            let Some((dash_end, has_ws_or_udash)) = match_range_dash(text, left.end) else {
                continue;
            };
            for (core2_start, has_rhs_pfx) in range_prefix_candidates_forward(text, dash_end) {
                if let Some(right) = match_mixed_right_first(text, core2_start) {
                    let is_range =
                        eval_mixed_alnum_match(&left, &right, has_ws_or_udash, has_rhs_pfx);
                    return Some((right.end, is_range));
                }
            }
        }
    }
    None
}

fn has_mixed_alnum_span(scan_text: &str) -> bool {
    let bytes = scan_text.as_bytes();
    let mut pos = 0usize;
    while pos < scan_text.len() {
        let ch = scan_text[pos..].chars().next().expect("valid utf8");
        if ch.is_ascii_alphanumeric() || ch == '#' {
            if let Some((match_end, is_range)) = match_mixed_alnum_span_at(scan_text, pos) {
                if is_range {
                    return true;
                }
                pos = match_end;
                continue;
            }
            if ch.is_ascii_digit() {
                pos = skip_ascii_digits(bytes, pos);
                continue;
            }
        }
        pos += ch.len_utf8();
    }
    false
}

pub(super) fn has_range_span(scan_text: &str) -> bool {
    if !scan_text.contains(['-', '–', '—']) {
        return false;
    }
    has_unit_hyphen_span(scan_text)
        || has_letter_range_span(scan_text)
        || has_alnum_letter_range(scan_text)
        || has_prefix_num_range(scan_text)
        || has_suffix_num_range(scan_text)
        || has_two_part_num_range(scan_text)
        || has_explicit_alnum_interval(scan_text)
        || has_mixed_alnum_span(scan_text)
}

pub(super) fn has_unparsed_multi_unit_in_surfaces(surfaces: &[(String, bool)]) -> bool {
    surfaces.iter().any(|(text, _)| {
        has_plural_unit_word(text)
            || find_first_explicit_floor_range(text).is_some()
            || has_explicit_unit_range(text)
            || has_signed_floor(text)
            || has_range_span(text)
    })
}

pub(super) fn fold_trimmed(text: &str) -> String {
    fold_address_text(text).trim().to_string()
}
