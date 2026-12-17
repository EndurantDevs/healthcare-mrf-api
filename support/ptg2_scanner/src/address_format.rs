//! SQL-v2 display labels for portable address inputs; other rows keep SQL rendering.

use super::{
    can_peel_rm_prefix, canonicalize_address, fold_address_text, is_compound_route_slash_prefix,
    is_guarded_route_hash_prefix, parse_py_dict, parse_py_set, street_norm_from_text, tables,
    unit_decision, CanonicalAddress,
};
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

const DISPLAY_SOURCE: &str = include_str!("../../../process/ext/address_format_constants.py");
const MAX_LENGTH: usize = 1024;

pub struct PreparedAddress {
    pub canonical: CanonicalAddress,
    pub formatted_address: Option<String>,
    pub entity: crate::entity_address_rows::AddressGroupFields,
}

struct DisplayTables {
    suffix: HashMap<String, String>,
    unit: HashMap<String, String>,
    unit_prefixes: Vec<String>,
    acronyms: HashSet<String>,
    ambiguous_units: HashSet<String>,
}

fn display_tables() -> &'static DisplayTables {
    static DISPLAY: OnceLock<DisplayTables> = OnceLock::new();
    DISPLAY.get_or_init(|| {
        let unit = parse_py_dict(DISPLAY_SOURCE, "ADDRESS_UNIT_PREFIX_DISPLAY");
        let mut unit_prefixes: Vec<_> = unit.keys().cloned().collect();
        unit_prefixes.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        DisplayTables {
            suffix: parse_py_dict(DISPLAY_SOURCE, "_STREET_SUFFIX_DISPLAY"),
            unit,
            unit_prefixes,
            acronyms: parse_py_set(DISPLAY_SOURCE, "_ADDRESS_ACRONYMS"),
            ambiguous_units: parse_py_set(DISPLAY_SOURCE, "_AMBIGUOUS_UNIT_WORDS"),
        }
    })
}

fn normalize_portable_fields(fields: [Option<&str>; 6]) -> Option<[Option<String>; 6]> {
    let mut normalized = [None, None, None, None, None, None];
    for (target, source) in normalized.iter_mut().zip(fields) {
        *target = match source {
            Some(value) => Some(normalize_portable_input(value)?),
            None => None,
        };
    }
    Some(normalized)
}

pub fn format_address(fields: [Option<&str>; 6]) -> Option<Option<String>> {
    let normalized = normalize_portable_fields(fields)?;
    let fields = normalized.each_ref().map(|value| value.as_deref());
    Some(render(fields))
}

pub fn prepare_address(fields: [Option<&str>; 6]) -> Option<PreparedAddress> {
    let raw_fields = fields;
    let normalized = normalize_portable_fields(fields)?;
    let fields = normalized.each_ref().map(|value| value.as_deref());
    let [first, second, city, state, postal, country] = fields;
    Some(PreparedAddress {
        canonical: canonicalize_address(first, second, city, state, postal, country),
        formatted_address: render(fields),
        entity: crate::entity_address_rows::prepare_address_group_fields(raw_fields),
    })
}

fn normalize_portable_input(value: &str) -> Option<String> {
    let mut normalized = String::with_capacity(value.len());
    let mut space_pending = false;
    for character in value.chars() {
        match character {
            // These spaces are normalized by both the canonical and display SQL contracts.
            '\t'..='\r'
            | ' '
            | '\u{0085}'
            | '\u{a0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200a}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202f}'
            | '\u{205f}'
            | '\u{3000}' => space_pending = !normalized.is_empty(),
            '!'..='~' => {
                if space_pending {
                    normalized.push(' ');
                    space_pending = false;
                }
                normalized.push(character);
            }
            _ => return None,
        }
    }
    Some(normalized)
}

fn clean(value: Option<&str>) -> Option<String> {
    let cleaned = value
        .unwrap_or_default()
        .split(|character| matches!(character, '\t'..='\r' | ' '))
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    (!cleaned.is_empty()).then_some(cleaned)
}

fn trim_punctuation(value: &str) -> Option<String> {
    let trimmed = value.trim_end_matches([' ', ',', ';', ':']);
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn compound_directions(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = String::with_capacity(value.len());
    let mut index = 0;
    while index < bytes.len() {
        let first = bytes[index].to_ascii_uppercase();
        let mut next = index + 1;
        if matches!(first, b'N' | b'S') && (index == 0 || !is_word(bytes[index - 1])) {
            while next < bytes.len() && bytes[next] == b' ' {
                next += 1;
            }
            if next < bytes.len() && bytes[next] == b'.' {
                next += 1;
                while next < bytes.len() && bytes[next] == b' ' {
                    next += 1;
                }
            } else if next == index + 1 {
                next = bytes.len();
            }
            if next < bytes.len()
                && matches!(bytes[next].to_ascii_uppercase(), b'E' | b'W')
                && (next + 1 == bytes.len() || !is_word(bytes[next + 1]))
            {
                out.push(char::from(bytes[index]));
                out.push(char::from(bytes[next]));
                index = next + 1;
                continue;
            }
        }
        out.push(char::from(bytes[index]));
        index += 1;
    }
    out
}

fn ordinal(value: &str) -> bool {
    value.len() > 2
        && value[..value.len() - 2]
            .bytes()
            .all(|byte| byte.is_ascii_digit())
        && matches!(
            &value[value.len() - 2..].to_ascii_uppercase()[..],
            "ST" | "ND" | "RD" | "TH"
        )
}

fn safe_mixed_case(value: &str) -> bool {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if !bytes[index].is_ascii_uppercase() {
            return false;
        }
        index += 1;
        let start = index;
        while index < bytes.len() && bytes[index].is_ascii_lowercase() {
            index += 1;
        }
        if index == start {
            return false;
        }
    }
    !value.is_empty()
}

fn title_word(value: &str) -> String {
    let mut bytes = value.to_ascii_lowercase().into_bytes();
    if let Some(first) = bytes.first_mut() {
        first.make_ascii_uppercase();
    }
    String::from_utf8(bytes).expect("portable display text is ASCII")
}

fn human_word(value: &str) -> String {
    let upper = value.to_ascii_uppercase();
    if ordinal(value) {
        return upper[..upper.len() - 2].to_owned()
            + &upper[upper.len() - 2..].to_ascii_lowercase();
    }
    if value.bytes().any(|byte| byte.is_ascii_digit())
        && value.bytes().any(|byte| byte.is_ascii_alphabetic())
        || display_tables().acronyms.contains(&upper)
    {
        return upper;
    }
    if safe_mixed_case(value) {
        return value.to_owned();
    }
    title_word(value)
}

fn tokens(value: &str) -> Vec<&str> {
    let bytes = value.as_bytes();
    let mut result = Vec::new();
    let mut start = 0;
    for index in 1..bytes.len() {
        if bytes[index].is_ascii_alphanumeric() != bytes[start].is_ascii_alphanumeric() {
            result.push(&value[start..index]);
            start = index;
        }
    }
    if !value.is_empty() {
        result.push(&value[start..]);
    }
    result
}

fn direction(value: &str) -> Option<&'static str> {
    match value {
        "N" => Some("North"),
        "S" => Some("South"),
        "E" => Some("East"),
        "W" => Some("West"),
        "NE" => Some("NE"),
        "NW" => Some("NW"),
        "SE" => Some("SE"),
        "SW" => Some("SW"),
        _ => None,
    }
}

fn display_suffix(value: &str) -> Option<&'static str> {
    let canonical = tables().suffix.get(&value.to_ascii_lowercase())?;
    display_tables()
        .suffix
        .get(&canonical.to_ascii_uppercase())
        .map(String::as_str)
}

fn render_text(value: &str, kind: &str, us_style: bool) -> String {
    let parts = tokens(value);
    let first_alpha = parts
        .iter()
        .position(|part| part.bytes().any(|byte| byte.is_ascii_alphabetic()));
    let suffix = parts.iter().rposition(|part| {
        part.len() > 1
            && part.bytes().any(|byte| byte.is_ascii_alphabetic())
            && direction(&part.to_ascii_uppercase()).is_none()
    });
    let mut out = String::new();
    let mut drop_period = false;
    for (index, part) in parts.iter().enumerate() {
        if !part.bytes().any(|byte| byte.is_ascii_alphanumeric()) {
            let stripped = part.trim_start_matches(' ');
            if drop_period && stripped.starts_with('.') {
                out.push_str(&part[..part.len() - stripped.len()]);
                out.push_str(&stripped[1..]);
                drop_period = false;
            } else {
                out.push_str(part);
                drop_period = drop_period && part.trim_matches(' ').is_empty();
            }
            continue;
        }
        if Some(index) != suffix {
            drop_period = false;
        }
        if us_style && matches!(kind, "line1" | "line2") && Some(index) == suffix {
            drop_period = false;
        }
        let upper = part.to_ascii_uppercase();
        let special = if us_style && matches!(kind, "line1" | "line2") {
            (Some(index) == suffix)
                .then(|| display_suffix(part))
                .flatten()
                .or_else(|| {
                    (Some(index) == first_alpha || suffix.is_some_and(|position| index > position))
                        .then(|| direction(&upper))
                        .flatten()
                })
        } else if us_style && kind == "city" && Some(index) == first_alpha {
            direction(&upper).or(match upper.as_str() {
                "FT" => Some("Fort"),
                "MT" => Some("Mount"),
                _ => None,
            })
        } else {
            None
        };
        if let Some(rendered) = special {
            out.push_str(rendered);
            drop_period = true;
        } else {
            out.push_str(&human_word(part));
        }
    }
    out
}

fn normalize_box_hash(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = String::with_capacity(value.len());
    let mut index = 0;
    while index < bytes.len() {
        if index + 3 <= bytes.len()
            && value[index..index + 3].eq_ignore_ascii_case("BOX")
            && (index == 0 || !is_word(bytes[index - 1]))
            && (index + 3 == bytes.len() || !is_word(bytes[index + 3]))
        {
            let mut next = index + 3;
            while next < bytes.len() && bytes[next] == b' ' {
                next += 1;
            }
            if next < bytes.len() && bytes[next] == b'#' {
                next += 1;
                while next < bytes.len() && bytes[next] == b' ' {
                    next += 1;
                }
                if next < bytes.len() && bytes[next].is_ascii_alphanumeric() {
                    out.push_str("BOX ");
                    out.push(char::from(bytes[next]));
                    index = next + 1;
                    continue;
                }
            }
        }
        out.push(char::from(bytes[index]));
        index += 1;
    }
    out
}

fn normalize_po_box(value: &str) -> String {
    let bytes = value.as_bytes();
    let upper = value.to_ascii_uppercase();
    let mut next = if upper.starts_with("POST OFFICE ") {
        12
    } else {
        if !upper.starts_with('P') {
            return value.to_owned();
        }
        let mut index = 1;
        while index < bytes.len() && bytes[index] == b' ' {
            index += 1;
        }
        if bytes.get(index) == Some(&b'.') {
            index += 1;
        }
        while index < bytes.len() && bytes[index] == b' ' {
            index += 1;
        }
        if bytes.get(index).map(u8::to_ascii_uppercase) != Some(b'O') {
            return value.to_owned();
        }
        index += 1;
        if bytes.get(index) == Some(&b'.') {
            index += 1;
        }
        if bytes.get(index) != Some(&b' ') {
            return value.to_owned();
        }
        while index < bytes.len() && bytes[index] == b' ' {
            index += 1;
        }
        index
    };
    if !upper[next..].starts_with("BOX") {
        return value.to_owned();
    }
    next += 3;
    if bytes.get(next) == Some(&b'.') {
        next += 1;
    }
    let separator = next;
    while next < bytes.len() && bytes[next] == b' ' {
        next += 1;
    }
    if bytes.get(next) == Some(&b'#') {
        next += 1;
        while next < bytes.len() && bytes[next] == b' ' {
            next += 1;
        }
    } else if next == separator && next != bytes.len() {
        return value.to_owned();
    }
    format!("PO Box {}", &value[next..]).trim().to_owned()
}

fn normalize_display_mailstop_same_len(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = String::with_capacity(value.len());
    let mut pos = 0usize;
    while pos < bytes.len() {
        if let Some((end, is_long)) = super::v7::match_mail_stop_marker(bytes, pos) {
            let replacement = if is_long { "mailstop" } else { "ms" };
            out.push_str(replacement);
            for _ in replacement.len()..(end - pos) {
                out.push(' ');
            }
            pos = end;
        } else {
            out.push(char::from(bytes[pos]));
            pos += 1;
        }
    }
    out
}

fn separate_unit_marker(value: &str) -> String {
    let lower = value.to_ascii_lowercase();
    let bytes = value.as_bytes();
    let mut out = String::with_capacity(value.len());
    let mut index = 0;
    while index < bytes.len() {
        if (index == 0 || matches!(bytes[index - 1], b' ' | b','))
            && let Some(prefix) = tables().unit_keys_by_len.iter().find(|prefix| {
                let end = index + prefix.len();
                lower[index..].starts_with(prefix.as_str())
                    && end + 1 < bytes.len()
                    && matches!(bytes[end], b'-' | b'/')
                    && (bytes[end + 1].is_ascii_alphanumeric() || bytes[end + 1] == b'#')
            })
        {
            out.push_str(&value[index..index + prefix.len()]);
            out.push(' ');
            index += prefix.len() + 1;
            continue;
        }
        out.push(char::from(bytes[index]));
        index += 1;
    }
    out
}

struct UnitSource<'a> {
    start: usize,
    prefix: &'a str,
    value: Option<&'a str>,
    boundary: u8,
    glued: bool,
}

fn unit_source_from(value: &str, min_start: usize) -> Option<UnitSource<'_>> {
    let lower = value.to_ascii_lowercase();
    let bytes = value.as_bytes();
    for start in min_start..bytes.len() {
        if start > 0 && !matches!(bytes[start - 1], b' ' | b',') {
            continue;
        }
        for prefix in &tables().unit_keys_by_len {
            if !lower[start..].starts_with(prefix.as_str()) {
                continue;
            }
            let prefix_end = start + prefix.len();
            let mut next = prefix_end;
            if bytes.get(next) == Some(&b'.') {
                next += 1;
            }
            while bytes.get(next) == Some(&b' ') {
                next += 1;
            }
            if bytes.get(next) == Some(&b'#') {
                next += 1;
                while bytes.get(next) == Some(&b' ') {
                    next += 1;
                }
            }
            let begin = next;
            if bytes.get(next).is_some_and(u8::is_ascii_alphanumeric) {
                next += 1;
                while bytes
                    .get(next)
                    .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
                {
                    next += 1;
                }
            }
            let mut end = next;
            while bytes.get(next) == Some(&b' ') {
                next += 1;
            }
            if end > begin && matches!(bytes.get(next), Some(b'/' | b'&')) {
                next += 1;
                while bytes.get(next) == Some(&b' ') {
                    next += 1;
                }
                let right = next;
                while bytes
                    .get(next)
                    .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
                {
                    next += 1;
                }
                if next == right {
                    continue;
                }
                end = next;
                while bytes.get(next) == Some(&b' ') {
                    next += 1;
                }
            }
            if next > end && bytes.get(next).is_some_and(u8::is_ascii_alphanumeric) {
                next += 1;
                end = next;
            }
            while bytes
                .get(next)
                .is_some_and(|byte| matches!(byte, b'.' | b',' | b';' | b':'))
            {
                next += 1;
            }
            while bytes.get(next) == Some(&b' ') {
                next += 1;
            }
            if next == bytes.len() {
                return Some(UnitSource {
                    start: if start == 0 { 0 } else { start - 1 },
                    prefix: &value[start..prefix_end],
                    value: (end > begin).then_some(&value[begin..end]),
                    boundary: if start == 0 { b' ' } else { bytes[start - 1] },
                    glued: prefix_end == begin,
                });
            }
        }
    }
    None
}

fn unit_value_display(value: &str) -> String {
    let upper = value.to_ascii_uppercase();
    if ordinal(value)
        || safe_mixed_case(value)
        || display_tables().acronyms.contains(&upper)
        || value.bytes().any(|byte| byte.is_ascii_digit())
            && value.bytes().any(|byte| byte.is_ascii_alphabetic())
    {
        return human_word(value);
    }
    tokens(value)
        .into_iter()
        .map(|part| {
            if part.bytes().any(|byte| byte.is_ascii_alphanumeric()) {
                title_word(part)
            } else {
                part.to_owned()
            }
        })
        .collect()
}

fn is_display_tenant_prefix(prefix: &str) -> bool {
    matches!(prefix, "ste" | "unit" | "apt" | "rm")
}

fn is_display_container_prefix(prefix: &str) -> bool {
    matches!(prefix, "bldg" | "twr" | "pav")
}

fn is_display_mailbox_prefix(prefix: &str) -> bool {
    prefix == "pmb"
}

fn is_display_kept_prefix(prefix: &str) -> bool {
    is_display_tenant_prefix(prefix)
        || is_display_container_prefix(prefix)
        || is_display_mailbox_prefix(prefix)
}

fn filter_display_units(units: &[(String, String)], strip_containers: bool) -> Vec<String> {
    units
        .iter()
        .filter(|(p, _)| {
            is_display_kept_prefix(p) && !(strip_containers && is_display_container_prefix(p))
        })
        .map(|(_, display)| display.clone())
        .collect()
}

fn tail_unit_display(value: &str, line_one: bool) -> Option<(Option<String>, String, String)> {
    let ms_normalized = normalize_display_mailstop_same_len(value);
    let parse_value = separate_unit_marker(&ms_normalized);
    let padded_orig = format!(" {parse_value} ");
    let padded = format!(" {} ", parse_value.to_ascii_lowercase());
    let (normalized, start, _) = super::v7::tail_unit_v7(&padded)?;
    let prefix = display_tables().unit_prefixes.iter().find(|prefix| {
        normalized == prefix.as_str()
            || (normalized.starts_with(prefix.as_str()) && normalized.len() > prefix.len())
    })?;
    let raw_value = &normalized[prefix.len()..];
    let min_src = if start == 0 { 0 } else { start + 1 };
    let source = unit_source_from(&padded_orig, min_src);
    let is_kept_class = is_display_kept_prefix(prefix);
    if is_kept_class && source.is_none() && padded[start..].contains(['/', '&']) {
        return None;
    }
    if raw_value.bytes().all(|byte| byte.is_ascii_alphabetic())
        && !raw_value.is_empty()
        && source
            .as_ref()
            .is_some_and(|item| item.start == start && item.glued && item.prefix != "#")
    {
        return None;
    }
    let source_padded = format!(" {value} ");
    let street_trimmed = source_padded[..start.min(source_padded.len())]
        .trim()
        .trim_end_matches([' ', ',', ';', ':']);
    let street = (!street_trimmed.is_empty()).then(|| street_trimmed.to_owned());
    if line_one
        && source.as_ref().is_some_and(|item| {
            display_tables()
                .ambiguous_units
                .contains(&item.prefix.to_ascii_lowercase())
                && item.boundary != b','
        })
        && !has_street_suffix(street.as_deref().unwrap_or_default())
    {
        return None;
    }
    let source_value = source
        .as_ref()
        .and_then(|item| item.value)
        .unwrap_or(raw_value);
    let display = &display_tables().unit[prefix];
    let unit = if source_value.is_empty() {
        display.clone()
    } else {
        format!("{display} {}", unit_value_display(source_value))
    };
    Some((street, prefix.clone(), unit))
}

fn has_street_suffix(value: &str) -> bool {
    let mut parts: Vec<_> = value.split_whitespace().collect();
    if parts
        .last()
        .is_some_and(|part| direction(&part.trim_end_matches('.').to_ascii_uppercase()).is_some())
    {
        parts.pop();
    }
    let value = parts.join(" ");
    let tokens = super::street_tokens(Some(&value), None);
    tokens.len() >= 2
        && tokens
            .last()
            .is_some_and(|token| tables().suffix.contains_key(token))
}

#[derive(Clone, Copy)]
struct DisplayLineFlags {
    strip_containers: bool,
    preserve_streetless: bool,
    allow_rm_unit: bool,
    allow_hash_unit: bool,
}

impl Default for DisplayLineFlags {
    fn default() -> Self {
        Self {
            strip_containers: false,
            preserve_streetless: false,
            allow_rm_unit: true,
            allow_hash_unit: true,
        }
    }
}

fn address_component(
    value: String,
    kind: &str,
    us_style: bool,
    flags: DisplayLineFlags,
) -> Option<String> {
    let original = if us_style {
        normalize_box_hash(&value)
    } else {
        value
    };
    let mut remainder = Some(original.clone());
    let mut units: Vec<(String, String)> = Vec::new();
    if us_style {
        while let Some(current) = remainder.as_deref() {
            let Some((street, prefix, unit)) = tail_unit_display(current, kind == "line1") else {
                break;
            };
            if prefix == "rm" && !flags.allow_rm_unit && street.is_none() {
                break;
            }
            if prefix == "ste"
                && !flags.allow_hash_unit
                && street.is_none()
                && current
                    .trim_start_matches(|c: char| c.is_ascii_whitespace() || c == '/')
                    .starts_with('#')
            {
                break;
            }
            if street.as_deref() == Some(current) {
                break;
            }
            units.insert(0, (prefix, unit));
            remainder = street;
        }
    }
    let mut kept_units = filter_display_units(&units, flags.strip_containers);
    if kind == "line2" {
        if remainder.is_none() && !units.is_empty() {
            if flags.preserve_streetless {
                let all_units: Vec<&str> =
                    units.iter().map(|(_, display)| display.as_str()).collect();
                return Some(all_units.join(", "));
            }
            return (!kept_units.is_empty()).then(|| kept_units.join(", "));
        }
        remainder = Some(original);
        kept_units.clear();
    }
    let Some(remainder) = remainder else {
        if kind == "line1" && !units.is_empty() {
            let all_units: Vec<&str> = units.iter().map(|(_, display)| display.as_str()).collect();
            return Some(all_units.join(", "));
        }
        return (!kept_units.is_empty()).then(|| kept_units.join(", "));
    };
    let cleaned = trim_punctuation(&normalize_po_box(&remainder));
    let rendered = cleaned.map(|text| render_text(&text, kind, us_style));
    let mut parts = Vec::new();
    if let Some(rendered) = rendered.filter(|text| !text.is_empty()) {
        parts.push(rendered);
    }
    if kind == "line1" {
        parts.extend(kept_units);
    }
    (!parts.is_empty()).then(|| parts.join(", "))
}

fn component(
    value: Option<&str>,
    kind: &str,
    us_style: bool,
    flags: DisplayLineFlags,
) -> Option<String> {
    let cleaned = trim_punctuation(&clean(value)?)?;
    let cleaned = if us_style && matches!(kind, "line1" | "line2" | "city") {
        compound_directions(&cleaned)
    } else {
        cleaned
    };
    if matches!(kind, "line1" | "line2") {
        return address_component(cleaned, kind, us_style, flags);
    }
    if kind == "postal"
        || kind == "state"
            && cleaned.len() <= 3
            && cleaned.bytes().all(|byte| byte.is_ascii_alphabetic())
    {
        return Some(cleaned.to_ascii_uppercase());
    }
    Some(render_text(&cleaned, kind, us_style))
}

fn same_display_unit(one: &str, two: &str, first: Option<&str>, second: Option<&str>) -> bool {
    let units = one.split_once(", ").map_or(one, |(_, units)| units);
    if units.contains(['/', '&']) || two.contains(['/', '&']) {
        if let (Some(a), Some(b)) = (first, second)
            && a.trim().eq_ignore_ascii_case(b.trim())
        {
            return true;
        }
        let compact = |text: &str| {
            text.to_ascii_lowercase()
                .replace(" /", "/")
                .replace("/ ", "/")
                .replace(" &", "&")
                .replace("& ", "&")
        };
        return format!(", {}, ", compact(one)).contains(&format!(", {}, ", compact(two)));
    }
    if one.len().checked_sub(two.len()).is_some_and(|start| {
        start > 0
            && one[start..].eq_ignore_ascii_case(two)
            && matches!(one.as_bytes()[start - 1], b' ' | b',' | b';')
    }) {
        return true;
    }
    let first_unit = unit_decision(first, None);
    if first_unit.unit.is_empty() {
        return false;
    }
    let first_street = street_norm_from_text(&first_unit.street_text);
    if first_street.is_none() {
        return false;
    }
    let second_unit = unit_decision(second, None);
    let combined = unit_decision(first, second);
    (first_unit.unit == second_unit.unit
        && first_street == street_norm_from_text(&second_unit.street_text))
        || (first_unit.unit == combined.unit
            && first_street == street_norm_from_text(&combined.street_text))
}

fn starts_with_abbrev_rm(trimmed: &str) -> bool {
    let bytes = trimmed.as_bytes();
    if bytes.len() < 2 || &bytes[..2] != b"rm" {
        return false;
    }
    if bytes.len() == 2 {
        return true;
    }
    let mut idx = 2;
    if bytes[idx] == b'.' {
        idx += 1;
    }
    trimmed[idx..].chars().next().is_none_or(|ch| {
        matches!(ch, '-' | ':' | '/' | '#') || ch.is_whitespace() || ch.is_ascii_digit()
    })
}

fn render(fields: [Option<&str>; 6]) -> Option<String> {
    let [first, second, city, state, postal, country] = fields;
    let cleaned_country = clean(country);
    let country_key: String = cleaned_country
        .as_deref()
        .unwrap_or_default()
        .bytes()
        .filter(u8::is_ascii_alphabetic)
        .map(|byte| char::from(byte.to_ascii_uppercase()))
        .collect();
    let us_style = cleaned_country.is_none()
        || matches!(
            country_key.as_str(),
            "US" | "USA" | "UNITEDSTATES" | "UNITEDSTATESOFAMERICA"
        );
    let line2_flags = if us_style {
        let decision = unit_decision(first, second);
        let street = street_norm_from_text(&decision.street_text);
        let preserve = street
            .as_deref()
            .is_none_or(|value| value.starts_with("pobox"));
        let l1_low = fold_address_text(first.unwrap_or(""));
        let l2_folded = fold_address_text(second.unwrap_or(""));
        let l2_low = l2_folded.trim();
        let (l2_lead_sep, l2_after_sep) = if let Some(rest) = l2_low.strip_prefix('/') {
            ("/", rest.trim_start())
        } else if let Some(rest) = l2_low.strip_prefix('&') {
            ("&", rest.trim_start())
        } else {
            ("", l2_low)
        };
        let rm_prefix = format!("{l1_low}{l2_lead_sep}");
        let allow_rm = !(!can_peel_rm_prefix(&rm_prefix) && starts_with_abbrev_rm(l2_after_sep));
        let allow_hash = !(is_guarded_route_hash_prefix(&l1_low)
            || (!l2_lead_sep.is_empty() && is_compound_route_slash_prefix(&rm_prefix)));
        DisplayLineFlags {
            strip_containers: false,
            preserve_streetless: preserve,
            allow_rm_unit: allow_rm,
            allow_hash_unit: allow_hash,
        }
    } else {
        DisplayLineFlags::default()
    };
    let line_one = component(
        first,
        "line1",
        us_style,
        DisplayLineFlags {
            strip_containers: line2_flags.strip_containers,
            ..DisplayLineFlags::default()
        },
    );
    let mut line_two = component(second, "line2", us_style, line2_flags);
    if let (Some(one), Some(two)) = (&line_one, &line_two)
        && (one.eq_ignore_ascii_case(two) || same_display_unit(one, two, first, second))
    {
        line_two = None;
    }
    let city = component(city, "city", us_style, DisplayLineFlags::default());
    let state = component(state, "state", us_style, DisplayLineFlags::default());
    let mut postal = component(postal, "postal", us_style, DisplayLineFlags::default());
    if us_style
        && let Some(value) = &postal
        && ((value.len() == 9 && value.bytes().all(|byte| byte.is_ascii_digit()))
            || (value.len() == 10
                && matches!(value.as_bytes()[5], b'-' | b' ')
                && value[..5]
                    .bytes()
                    .chain(value[6..].bytes())
                    .all(|byte| byte.is_ascii_digit())))
    {
        postal = Some(value[..5].to_owned());
    }
    let state_postal = [state, postal]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ");
    let locality = [city, (!state_postal.is_empty()).then_some(state_postal)]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(", ");
    let country = if us_style {
        None
    } else {
        cleaned_country
            .map(|value| {
                if value.len() <= 3 && value.bytes().all(|byte| byte.is_ascii_alphabetic()) {
                    value.to_ascii_uppercase()
                } else {
                    component(Some(&value), "country", false, DisplayLineFlags::default())
                        .unwrap_or_default()
                }
            })
            .filter(|value| !value.is_empty())
    };
    let mut rendered = [
        line_one,
        line_two,
        (!locality.is_empty()).then_some(locality),
        country,
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join(", ");
    if rendered.len() > MAX_LENGTH {
        rendered.truncate(MAX_LENGTH);
        rendered = rendered
            .trim_end_matches([' ', '\t', '\n', '\r', ',', ';'])
            .to_owned();
    }
    (!rendered.is_empty()).then_some(rendered)
}

#[cfg(test)]
#[path = "address_format/tests.rs"]
mod tests;
