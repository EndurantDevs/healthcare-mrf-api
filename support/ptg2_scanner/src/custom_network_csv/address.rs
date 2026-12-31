//! Address display formatting, street match keys, and mailbox/PO-box classification.

use crate::address_canon::{
    address_evidence_is_pmb, display, street_token_norm, unit_decision_street_text,
};

/// 2-letter street/road tokens excluded from PO Box alpha prefixes (mirrors address_corroboration_v9.py).
const EXCLUDED_BOX_ALPHA_PREFIXES: &[&str] = &[
    "al", "av", "bg", "bl", "br", "by", "ci", "co", "cp", "cr", "ct", "cv", "dl", "dm", "dr", "dv",
    "ex", "fm", "ft", "fw", "hl", "ht", "hw", "ih", "is", "ky", "lf", "lk", "ln", "ml", "mt", "pk",
    "pl", "pr", "pt", "pw", "rd", "rm", "rr", "rt", "sh", "sq", "sr", "st", "tp", "tr", "un", "us",
    "vl", "vw", "wl", "wy",
];

fn ascii_fold_char_preserving_case(ch: char) -> Option<char> {
    match ch {
        '!'..='~' | ' ' => Some(ch),
        '\t'..='\r'
        | '\u{0085}'
        | '\u{00a0}'
        | '\u{1680}'
        | '\u{2000}'..='\u{200a}'
        | '\u{2028}'
        | '\u{2029}'
        | '\u{202f}'
        | '\u{205f}'
        | '\u{3000}' => Some(' '),
        'À' | 'Á' | 'Â' | 'Ã' | 'Ä' | 'Å' => Some('A'),
        'à' | 'á' | 'â' | 'ã' | 'ä' | 'å' => Some('a'),
        'Ç' => Some('C'),
        'ç' => Some('c'),
        'È' | 'É' | 'Ê' | 'Ë' => Some('E'),
        'è' | 'é' | 'ê' | 'ë' => Some('e'),
        'Ì' | 'Í' | 'Î' | 'Ï' => Some('I'),
        'ì' | 'í' | 'î' | 'ï' => Some('i'),
        'Ñ' => Some('N'),
        'ñ' => Some('n'),
        'Ò' | 'Ó' | 'Ô' | 'Õ' | 'Ö' => Some('O'),
        'ò' | 'ó' | 'ô' | 'õ' | 'ö' => Some('o'),
        'Ù' | 'Ú' | 'Û' | 'Ü' => Some('U'),
        'ù' | 'ú' | 'û' | 'ü' => Some('u'),
        'Ý' => Some('Y'),
        'ý' | 'ÿ' => Some('y'),
        '\u{2010}'..='\u{2015}' | '\u{2212}' | '\u{fe58}' | '\u{fe63}' | '\u{ff0d}' => Some('-'),
        '\u{2018}' | '\u{2019}' => Some('\''),
        '\u{201c}' | '\u{201d}' => Some('"'),
        _ => None,
    }
}

fn ascii_fold_for_display(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        if let Some(mapped) = ascii_fold_char_preserving_case(ch) {
            out.push(mapped);
        }
    }
    out
}

pub(super) fn format_display_address(
    first_line: Option<&str>,
    second_line: Option<&str>,
    city: Option<&str>,
    state: Option<&str>,
    zip: Option<&str>,
    state_code: Option<&str>,
    zip5: Option<&str>,
) -> Option<String> {
    if let Some(Some(formatted)) =
        display::format_address([first_line, second_line, city, state, zip, Some("US")])
    {
        return Some(formatted);
    }
    let f1 = first_line.map(ascii_fold_for_display);
    let f2 = second_line.map(ascii_fold_for_display);
    let fc = city.map(ascii_fold_for_display);
    let fs = state.map(ascii_fold_for_display);
    let fz = zip.map(ascii_fold_for_display);
    if let Some(Some(formatted)) = display::format_address([
        f1.as_deref(),
        f2.as_deref(),
        fc.as_deref(),
        fs.as_deref(),
        fz.as_deref(),
        Some("US"),
    ]) {
        return Some(formatted);
    }
    let mut parts: Vec<String> = Vec::new();
    for item in [first_line, second_line, city] {
        if let Some(text) = item
            && !text.trim().is_empty()
        {
            parts.push(text.trim().to_owned());
        }
    }
    let state_zip = match (state_code, zip5) {
        (Some(st), Some(z)) => Some(format!("{st} {z}")),
        (Some(st), None) => Some(st.to_owned()),
        (None, Some(z)) => Some(z.to_owned()),
        (None, None) => None,
    };
    if let Some(sz) = state_zip {
        parts.push(sz);
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(", "))
    }
}

/// Match `HOUSE_NUMBER_RE = r"^\s*([0-9]+[a-zA-Z]?)\b"` from process/openaddresses.py.
fn match_leading_house_number(text: &str) -> Option<(usize, usize)> {
    let bytes = text.as_bytes();
    let mut start = 0usize;
    while start < bytes.len() && bytes[start].is_ascii_whitespace() {
        start += 1;
    }
    let digits_start = start;
    let mut pos = start;
    while pos < bytes.len() && bytes[pos].is_ascii_digit() {
        pos += 1;
    }
    if pos == digits_start {
        return None;
    }
    if pos < bytes.len() && bytes[pos].is_ascii_alphabetic() {
        pos += 1;
    }
    if pos < bytes.len() && (bytes[pos].is_ascii_alphanumeric() || bytes[pos] == b'_') {
        return None;
    }
    Some((digits_start, pos))
}

/// Exact parity with `process/openaddresses.py:_normalize_house_number`.
pub fn normalize_house_number(first_line: Option<&str>) -> Option<String> {
    let text = first_line?.trim();
    if text.is_empty() {
        return None;
    }
    if let Some((start, end)) = match_leading_house_number(text) {
        return Some(text[start..end].to_ascii_lowercase());
    }
    let cleaned: String = text
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .map(|ch| ch.to_ascii_lowercase())
        .collect();
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

/// Exact parity with `process/openaddresses.py:_street_after_house`.
fn street_after_house(first_line: Option<&str>) -> Option<&str> {
    let text = first_line?.trim();
    if text.is_empty() {
        return None;
    }
    if let Some((_start, end)) = match_leading_house_number(text) {
        let rest = text[end..].trim();
        if rest.is_empty() {
            None
        } else {
            Some(rest)
        }
    } else {
        Some(text)
    }
}

/// Exact parity with `process/openaddresses.py:_street_match_key`.
pub fn compute_street_match_key(
    first_line: Option<&str>,
    second_line: Option<&str>,
) -> Option<String> {
    let peeled = unit_decision_street_text(first_line, second_line);
    let source = if peeled.trim().is_empty() {
        first_line
    } else {
        Some(peeled.as_str())
    };
    let after = street_after_house(source)?;
    let lowered = after.to_ascii_lowercase();
    let bytes = lowered.as_bytes();
    let mut parts = String::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if !bytes[i].is_ascii_alphanumeric() {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphanumeric() {
            i += 1;
        }
        let token = &lowered[start..i];
        let normalized = street_token_norm(token);
        if !normalized.is_empty() {
            parts.push_str(&normalized);
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts)
    }
}

fn match_box_number_body(bytes: &[u8], pos: usize) -> Vec<usize> {
    let mut after_num_word = vec![pos];
    for word in [b"number".as_slice(), b"num".as_slice(), b"no".as_slice()] {
        if bytes[pos..].starts_with(word) {
            after_num_word.push(pos + word.len());
        }
    }

    let mut after_alpha = Vec::new();
    for p in after_num_word {
        after_alpha.push(p);
        if p < bytes.len() && bytes[p].is_ascii_lowercase() {
            after_alpha.push(p + 1);
        }
        if p + 2 <= bytes.len()
            && bytes[p].is_ascii_lowercase()
            && bytes[p + 1].is_ascii_lowercase()
        {
            let pair = std::str::from_utf8(&bytes[p..p + 2]).unwrap_or("");
            if !EXCLUDED_BOX_ALPHA_PREFIXES.contains(&pair) {
                after_alpha.push(p + 2);
            }
        }
    }

    let mut results = Vec::new();
    for p in after_alpha {
        let mut q = p;
        while q < bytes.len() && bytes[q].is_ascii_digit() {
            q += 1;
        }
        if q == p {
            continue;
        }
        let mut ends_after_digits = vec![q];
        if q < bytes.len() && bytes[q] == b'-' {
            let mut r = q + 1;
            while r < bytes.len() && bytes[r].is_ascii_digit() {
                r += 1;
            }
            if r > q + 1 {
                ends_after_digits.push(r);
            }
        }
        for e in ends_after_digits {
            results.push(e);
            if e < bytes.len() && bytes[e].is_ascii_lowercase() {
                results.push(e + 1);
            }
        }
    }
    results.sort_unstable();
    results.dedup();
    results
}

fn match_po_box_tail(bytes: &[u8], pos: usize) -> bool {
    if pos == bytes.len() {
        return true;
    }
    for kw in [b"pobox".as_slice(), b"pmb".as_slice(), b"box".as_slice()] {
        if bytes[pos..].starts_with(kw) {
            let next = pos + kw.len();
            if match_po_box_tail(bytes, next) {
                return true;
            }
            for body_end in match_box_number_body(bytes, next) {
                if match_po_box_tail(bytes, body_end) {
                    return true;
                }
            }
        }
    }
    false
}

/// Exact parity with `process/address_corroboration_v9.py:is_po_box_street_norm`.
pub fn is_po_box_street_norm(street_norm: Option<&str>) -> bool {
    let raw = match street_norm {
        Some(value) => value.trim().to_ascii_lowercase(),
        None => return false,
    };
    if raw.is_empty() {
        return false;
    }
    let bytes = raw.as_bytes();
    for prefix in [
        b"postofficebox".as_slice(),
        b"pobox".as_slice(),
        b"pob".as_slice(),
    ] {
        if bytes.starts_with(prefix) {
            for body_end in match_box_number_body(bytes, prefix.len()) {
                if match_po_box_tail(bytes, body_end) {
                    return true;
                }
            }
        }
    }
    false
}

/// Catch standalone non-physical lockbox/drawer lines (e.g., "Lockbox 1234", "Drawer B").
fn is_standalone_lockbox_or_drawer(first_line: Option<&str>) -> bool {
    let raw = match first_line {
        Some(value) => value.trim().to_ascii_lowercase(),
        None => return false,
    };
    if raw.is_empty() {
        return false;
    }
    let tokens: Vec<String> = raw
        .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '-')
        .filter(|tok| !tok.is_empty())
        .map(str::to_owned)
        .collect();
    if tokens.is_empty() {
        return false;
    }
    let rest: &[String] = if tokens[0] == "lockbox" || tokens[0] == "drawer" {
        &tokens[1..]
    } else if tokens.len() >= 2 && tokens[0] == "lock" && tokens[1] == "box" {
        &tokens[2..]
    } else {
        return false;
    };
    if rest.is_empty() {
        return true;
    }
    let id_tokens = if rest[0] == "no" || rest[0] == "num" || rest[0] == "number" {
        &rest[1..]
    } else {
        rest
    };
    id_tokens.len() == 1
        && id_tokens[0]
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-')
}

pub fn is_mailbox_address(
    line1_norm: Option<&str>,
    unit_norm: &str,
    first_line: Option<&str>,
) -> bool {
    is_po_box_street_norm(line1_norm)
        || address_evidence_is_pmb(unit_norm)
        || is_standalone_lockbox_or_drawer(first_line)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ascii_folding_covers_diacritics_whitespace_punctuation_and_drops_unknown() {
        let input = "ÀàÇçÈèÌìÑñÒòÙùÝýÿ\t\u{00a0}\u{3000}\u{2013}\u{2018}\u{201c}Ab1™";
        let folded = ascii_fold_for_display(input);
        assert_eq!(folded, "AaCcEeIiNnOoUuYyy   -'\"Ab1");
    }

    #[test]
    fn format_display_address_exercises_ascii_fold_and_concatenation_fallbacks() {
        // Unfoldable non-ASCII fields force concatenation fallback across all state/zip variants.
        assert_eq!(
            format_display_address(
                Some("🏥"),
                Some("🏥"),
                Some("🏥"),
                None,
                None,
                Some("TX"),
                Some("78701"),
            )
            .as_deref(),
            Some("🏥, 🏥, 🏥, TX 78701")
        );
        assert_eq!(
            format_display_address(Some("🏥"), None, None, None, None, Some("TX"), None).as_deref(),
            Some("🏥, TX")
        );
        assert_eq!(
            format_display_address(Some("🏥"), None, None, None, None, None, Some("78701"))
                .as_deref(),
            Some("🏥, 78701")
        );
        assert_eq!(
            format_display_address(Some("🏥"), Some("  "), None, None, None, None, None).as_deref(),
            Some("🏥")
        );
        assert_eq!(
            format_display_address(None, Some("   "), None, None, None, None, None),
            None
        );
    }

    #[test]
    fn house_number_and_street_match_key_edge_cases() {
        assert_eq!(normalize_house_number(None), None);
        assert_eq!(normalize_house_number(Some("   ")), None);
        assert_eq!(
            normalize_house_number(Some("  42B Main St")).as_deref(),
            Some("42b")
        );
        // Word boundary rejection on multiple letters or underscore falls back to alnum cleaning.
        assert_eq!(
            normalize_house_number(Some("123AB Main")).as_deref(),
            Some("123abmain")
        );
        assert_eq!(
            normalize_house_number(Some("123_ Main")).as_deref(),
            Some("123main")
        );
        assert_eq!(
            normalize_house_number(Some("Main St")).as_deref(),
            Some("mainst")
        );
        assert_eq!(normalize_house_number(Some("---!!!")), None);

        assert_eq!(street_after_house(None), None);
        assert_eq!(street_after_house(Some("   ")), None);
        assert_eq!(street_after_house(Some("123")), None);
        assert_eq!(street_after_house(Some("Main St")), Some("Main St"));

        assert_eq!(compute_street_match_key(None, None), None);
        assert_eq!(compute_street_match_key(Some("---"), None), None);
        assert_eq!(
            compute_street_match_key(Some("Main Street"), None).as_deref(),
            Some("mainst")
        );
    }

    #[test]
    fn mailbox_po_box_lockbox_and_drawer_variants() {
        assert!(!is_po_box_street_norm(None));
        assert!(!is_po_box_street_norm(Some("   ")));
        assert!(is_po_box_street_norm(Some("poboxnumber123")));
        assert!(is_po_box_street_norm(Some("poboxnum45")));
        assert!(is_po_box_street_norm(Some("poboxno7")));
        assert!(is_po_box_street_norm(Some("pobxa123")));
        assert!(is_po_box_street_norm(Some("pobx123")));
        assert!(!is_po_box_street_norm(Some("poboxst123")));
        assert!(is_po_box_street_norm(Some("pobox123-456a")));
        assert!(!is_po_box_street_norm(Some("pobox123-")));
        assert!(is_po_box_street_norm(Some("pobox123pmb")));
        assert!(is_po_box_street_norm(Some("pobox123pmb45")));
        assert!(is_po_box_street_norm(Some("pobox123box99")));
        assert!(!is_po_box_street_norm(Some("pobox123junk")));

        assert!(!is_standalone_lockbox_or_drawer(None));
        assert!(!is_standalone_lockbox_or_drawer(Some("   ")));
        assert!(!is_standalone_lockbox_or_drawer(Some("!!!")));
        assert!(is_standalone_lockbox_or_drawer(Some("Lockbox")));
        assert!(is_standalone_lockbox_or_drawer(Some("Drawer")));
        assert!(is_standalone_lockbox_or_drawer(Some("Lock Box 1234")));
        assert!(is_standalone_lockbox_or_drawer(Some("Lockbox No 42A")));
        assert!(is_standalone_lockbox_or_drawer(Some("Drawer Number B-7")));
        assert!(!is_standalone_lockbox_or_drawer(Some("Lockbox 12 34")));
        assert!(!is_standalone_lockbox_or_drawer(Some("100 Main St")));
        assert!(is_mailbox_address(None, "", Some("Lock Box 99")));
    }
}
