//! Unit-signature construction, qualification, negative-tenant resolution, and conflict predicates.

use crate::address_canon::premise_unit_decision;
use std::collections::BTreeSet;

use super::range_scan::{
    fold_trimmed, has_raw_unicode_dash_range, has_unparsed_multi_unit_in_surfaces,
    is_mixed_alnum_range_groups, is_numeric_range, resolve_unit_surfaces, safe_i64,
};
use super::scan::{
    blank_recognized_tenants, blank_spans, compute_hygiene_flags, deglue_num_token,
    extract_alnum_tokens_lower, extract_containers_and_blank, extract_floors_and_blank,
    extract_named_containers_from_surface, extract_residue_unit_tokens_lower,
    extract_unparsed_tenants_from_text, extract_wings_and_blank, find_all_signed_floor_spans,
    has_compound_unit_sep, has_mailbox_token, is_container_residue_token,
    is_placeholder_unit_value, is_qualifier_residue_token, norm_container_value, roman_to_arabic,
    strip_leading_zeros,
};

pub(super) type ContainerKey = Vec<(String, String)>;
pub(super) type TenantInterval = (String, String, i64, i64);

const SORTED_UNIT_RANK_PREFIXES: &[&str] = &[
    "bldg", "bsmt", "dept", "frnt", "hngr", "lbby", "lowr", "pier", "rear", "side", "slip", "stop",
    "trlr", "unit", "uppr", "wing", "apt", "key", "lot", "ofc", "pav", "pmb", "spc", "ste", "twr",
    "fl", "ph", "rm",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnitSignature {
    pub raw_unit: String,
    pub containers: Vec<(String, String)>,
    pub tenants: Vec<(String, String)>,
    pub floors: Vec<String>,
    pub wings: Vec<String>,
    pub has_pmb: bool,
    pub other_parts: Vec<String>,
    pub has_compound_sep: bool,
    pub has_unparsed_multi_unit: bool,
    pub is_placeholder_unit: bool,
    pub hygiene_penalty: i64,
    pub residue: Vec<String>,
    pub has_conflicting_residue: bool,
    pub unparsed_tenants: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum VetoKey {
    Tenant {
        family: String,
        containers: ContainerKey,
        tenant: String,
    },
    Container {
        containers: ContainerKey,
        residue: Vec<String>,
    },
    Floor {
        floors: Vec<String>,
        residue: Vec<String>,
    },
}

#[inline]
pub(super) fn norm_tenant_value(value: &str) -> String {
    strip_leading_zeros(value)
}

#[inline]
pub(super) fn norm_containers(sig: &UnitSignature) -> ContainerKey {
    sig.containers
        .iter()
        .map(|(prefix, val)| (prefix.clone(), norm_container_value(val)))
        .collect()
}

#[inline]
pub(super) fn tenant_family(prefix: &str) -> &str {
    if matches!(prefix, "ste" | "unit" | "rm") {
        "commercial"
    } else {
        prefix
    }
}

#[inline]
pub(super) fn has_leading_zero_pattern(value: &str) -> bool {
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
        return false;
    }
    let rest = &bytes[zero_end..];
    if !(b'1'..=b'9').contains(&rest[0]) {
        return false;
    }
    let mut digit_end = 1usize;
    while digit_end < rest.len() && rest[digit_end].is_ascii_digit() {
        digit_end += 1;
    }
    digit_end == rest.len() || (digit_end + 1 == rest.len() && rest[digit_end].is_ascii_lowercase())
}

#[inline]
pub(super) fn has_roman_container(sig: &UnitSignature) -> bool {
    sig.containers
        .iter()
        .any(|(_, val)| roman_to_arabic(val).is_some())
}

pub(super) fn split_hyphen_digits(value: &str) -> Option<(&str, &str)> {
    let (left, right) = value.split_once('-')?;
    if !left.is_empty()
        && !right.is_empty()
        && left.bytes().all(|b| b.is_ascii_digit())
        && right.bytes().all(|b| b.is_ascii_digit())
    {
        Some((left, right))
    } else {
        None
    }
}

fn split_letter_digit_container(value: &str) -> Option<(&str, &str)> {
    let bytes = value.as_bytes();
    if bytes.len() < 2 || !bytes[0].is_ascii_lowercase() || !bytes[1].is_ascii_digit() {
        return None;
    }
    let mut d_end = 1usize;
    while d_end < bytes.len() && bytes[d_end].is_ascii_digit() {
        d_end += 1;
    }
    if d_end == bytes.len() || (d_end + 1 == bytes.len() && bytes[d_end].is_ascii_lowercase()) {
        Some((&value[..1], &value[1..]))
    } else {
        None
    }
}

fn split_alpha_digits_alpha(s: &str) -> Option<(&str, &str, &str)> {
    let bytes = s.as_bytes();
    let p_end = bytes.iter().take_while(|b| b.is_ascii_alphabetic()).count();
    let d_end = p_end
        + bytes[p_end..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count();
    if d_end == p_end {
        return None;
    }
    let s_end = d_end
        + bytes[d_end..]
            .iter()
            .take_while(|b| b.is_ascii_alphabetic())
            .count();
    if s_end != bytes.len() {
        return None;
    }
    Some((&s[..p_end], &s[p_end..d_end], &s[d_end..]))
}

fn parse_hyphen_negative_spec(
    lowered: &str,
    include_all_ascending: bool,
) -> (Vec<String>, Vec<TenantInterval>) {
    if let Some((left, right)) = split_hyphen_digits(lowered) {
        let (Some(start), Some(end)) = (safe_i64(left), safe_i64(right)) else {
            return (Vec::new(), Vec::new());
        };
        if end <= start {
            return (Vec::new(), Vec::new());
        }
        if is_numeric_range(left, right) || include_all_ascending {
            return (
                vec![start.to_string(), end.to_string()],
                vec![(String::new(), String::new(), start, end)],
            );
        }
        return if end - start >= 2 {
            (
                Vec::new(),
                vec![(String::new(), String::new(), start + 1, end - 1)],
            )
        } else {
            (Vec::new(), Vec::new())
        };
    }
    let Some((left_tok, right_tok)) = lowered.split_once('-') else {
        return (Vec::new(), Vec::new());
    };
    if right_tok.contains('-') {
        return (Vec::new(), Vec::new());
    }
    // ^([a-z])-([a-z])$
    if left_tok.len() == 1
        && right_tok.len() == 1
        && left_tok.as_bytes()[0].is_ascii_lowercase()
        && right_tok.as_bytes()[0].is_ascii_lowercase()
    {
        let start = left_tok.as_bytes()[0];
        let end = right_tok.as_bytes()[0];
        if end > start {
            let vals = (start..=end).map(|b| (b as char).to_string()).collect();
            return (vals, Vec::new());
        }
        return (Vec::new(), Vec::new());
    }
    // ^([0-9]+)([a-z])-(?:\1)?([a-z])$
    if left_tok.len() >= 2
        && left_tok.as_bytes()[left_tok.len() - 1].is_ascii_lowercase()
        && left_tok[..left_tok.len() - 1]
            .bytes()
            .all(|b| b.is_ascii_digit())
    {
        let digits = &left_tok[..left_tok.len() - 1];
        let start_b = left_tok.as_bytes()[left_tok.len() - 1];
        let right_letter = right_tok.strip_prefix(digits).unwrap_or(right_tok);
        if right_letter.len() == 1 && right_letter.as_bytes()[0].is_ascii_lowercase() {
            let end_b = right_letter.as_bytes()[0];
            if end_b > start_b {
                let num = norm_tenant_value(digits);
                let vals = (start_b..=end_b)
                    .map(|b| format!("{num}{}", b as char))
                    .collect();
                return (vals, Vec::new());
            }
            return (Vec::new(), Vec::new());
        }
    }
    // ^([a-z]+)([0-9]+)-\1([0-9]+)$ OR ^([a-z]+)([0-9]+)-([0-9]+)$
    if let Some((lp, ld, ls)) = split_alpha_digits_alpha(left_tok)
        && !lp.is_empty()
        && ls.is_empty()
    {
        let rhs_digits = right_tok
            .strip_prefix(lp)
            .filter(|r| !r.is_empty() && r.bytes().all(|b| b.is_ascii_digit()))
            .or_else(|| {
                (!right_tok.is_empty() && right_tok.bytes().all(|b| b.is_ascii_digit()))
                    .then_some(right_tok)
            });
        if let Some(rd) = rhs_digits {
            let (Some(start), Some(end)) = (safe_i64(ld), safe_i64(rd)) else {
                return (Vec::new(), Vec::new());
            };
            if end <= start {
                return (Vec::new(), Vec::new());
            }
            return (
                vec![format!("{lp}{start}"), format!("{lp}{end}")],
                vec![(lp.to_string(), String::new(), start, end)],
            );
        }
    }
    // ^([0-9]+)([a-z]+)-([0-9]+)\2$
    if let Some((lp, ld, ls)) = split_alpha_digits_alpha(left_tok)
        && lp.is_empty()
        && !ls.is_empty()
        && let Some(rd) = right_tok.strip_suffix(ls)
        && !rd.is_empty()
        && rd.bytes().all(|b| b.is_ascii_digit())
    {
        let (Some(start), Some(end)) = (safe_i64(ld), safe_i64(rd)) else {
            return (Vec::new(), Vec::new());
        };
        if end <= start {
            return (Vec::new(), Vec::new());
        }
        return (
            vec![format!("{start}{ls}"), format!("{end}{ls}")],
            vec![(String::new(), ls.to_string(), start, end)],
        );
    }
    // ^([a-z]*)([0-9]+)([a-z]*)-([a-z]*)([0-9]+)([a-z]*)$
    if let (Some((pa, da, sa)), Some((pb, db, sb))) = (
        split_alpha_digits_alpha(left_tok),
        split_alpha_digits_alpha(right_tok),
    ) && is_mixed_alnum_range_groups(pa, da, sa, pb, db, sb)
    {
        let endpoints = vec![norm_tenant_value(left_tok), norm_tenant_value(right_tok)];
        let intervals = if pa == pb
            && let (Some(na), Some(nb)) = (safe_i64(da), safe_i64(db))
            && nb >= na
        {
            vec![(pa.to_string(), "*".to_string(), na, nb)]
        } else {
            Vec::new()
        };
        return (endpoints, intervals);
    }
    (Vec::new(), Vec::new())
}

fn compact_slash_amp_spaces(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < chars.len() {
        if chars[i].is_whitespace() {
            let ws_start = i;
            while i < chars.len() && chars[i].is_whitespace() {
                i += 1;
            }
            if i < chars.len() && matches!(chars[i], '/' | '&') {
                out.push(chars[i]);
                i += 1;
                while i < chars.len() && chars[i].is_whitespace() {
                    i += 1;
                }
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

pub(super) fn parse_negative_tenant_spec(
    raw_val: &str,
    include_all_ascending: bool,
) -> (Vec<String>, Vec<TenantInterval>) {
    let lowered = raw_val.trim().to_ascii_lowercase();
    let base = norm_tenant_value(&compact_slash_amp_spaces(&lowered));
    if base.is_empty() || is_placeholder_unit_value(&base) {
        return (Vec::new(), Vec::new());
    }
    let mut concrete_values = vec![base];
    let mut intervals: Vec<TenantInterval> = Vec::new();
    if lowered.contains('/') || lowered.contains('&') {
        for part in lowered.split(['/', '&']) {
            if part.is_empty() {
                continue;
            }
            let (p_vals, p_ivs) = parse_negative_tenant_spec(part, include_all_ascending);
            for v in p_vals {
                if !concrete_values.contains(&v) {
                    concrete_values.push(v);
                }
            }
            for iv in p_ivs {
                if !intervals.contains(&iv) {
                    intervals.push(iv);
                }
            }
        }
        return (concrete_values, intervals);
    }
    let deglued = deglue_num_token(&lowered);
    if deglued != lowered {
        let deglued_norm = norm_tenant_value(&deglued);
        if !deglued_norm.is_empty() && !concrete_values.contains(&deglued_norm) {
            concrete_values.push(deglued_norm);
        }
    }
    let effective = if deglued != lowered {
        deglued.as_str()
    } else {
        lowered.as_str()
    };
    if !effective.contains('-') {
        return (concrete_values, Vec::new());
    }
    let (extra_vals, extra_ivs) = parse_hyphen_negative_spec(effective, include_all_ascending);
    for v in extra_vals {
        if !v.is_empty() && !concrete_values.contains(&v) {
            concrete_values.push(v);
        }
    }
    for iv in extra_ivs {
        if !intervals.contains(&iv) {
            intervals.push(iv);
        }
    }
    (concrete_values, intervals)
}

pub(super) fn is_tenant_in_interval(interval: &TenantInterval, tval: &str) -> bool {
    let (prefix, suffix, start, end) = interval;
    let Some(mut rem) = tval.strip_prefix(prefix.as_str()) else {
        return false;
    };
    if suffix == "*" {
        rem = rem.trim_end_matches(|c: char| c.is_ascii_lowercase());
    } else if !suffix.is_empty() {
        let Some(before_sfx) = rem.strip_suffix(suffix.as_str()) else {
            return false;
        };
        rem = before_sfx;
    }
    safe_i64(rem).is_some_and(|num| *start <= num && num <= *end)
}

pub(super) fn resolve_negative_tenants(
    raw_tenants: &[(String, String)],
    observed_tenants: &BTreeSet<String>,
    include_all_ascending: bool,
) -> Vec<(String, String)> {
    let mut resolved: Vec<(String, String)> = Vec::new();
    let mut seen: BTreeSet<(String, String)> = BTreeSet::new();
    for (t_prefix, raw_val) in raw_tenants {
        let (concrete_vals, intervals) = parse_negative_tenant_spec(raw_val, include_all_ascending);
        for val in concrete_vals {
            let pair = (t_prefix.clone(), val);
            if seen.insert(pair.clone()) {
                resolved.push(pair);
            }
        }
        if !intervals.is_empty() && !observed_tenants.is_empty() {
            for cand in observed_tenants {
                if intervals.iter().any(|iv| is_tenant_in_interval(iv, cand)) {
                    let pair = (t_prefix.clone(), cand.clone());
                    if seen.insert(pair.clone()) {
                        resolved.push(pair);
                    }
                }
            }
        }
    }
    resolved
}

pub(super) fn ascending_endpoint_suppliers(
    raw_tenants: &[(String, String)],
    is_compound_source: bool,
) -> Vec<(String, String, String)> {
    let mut entries: Vec<(String, String, String)> = Vec::new();
    let distinct_vals: BTreeSet<String> = raw_tenants
        .iter()
        .map(|(_, val)| norm_tenant_value(val))
        .collect();
    let is_multi = is_compound_source || distinct_vals.len() > 1;
    for (t_prefix, raw_val) in raw_tenants {
        if !raw_val.contains('-') {
            continue;
        }
        let lowered = raw_val.trim().to_ascii_lowercase();
        for raw_part in lowered.split(['/', '&']) {
            let part = raw_part.trim();
            if part.is_empty() {
                continue;
            }
            let cleaned = deglue_num_token(part);
            let Some((left, right)) = split_hyphen_digits(&cleaned) else {
                continue;
            };
            let (Some(start), Some(end)) = (safe_i64(left), safe_i64(right)) else {
                continue;
            };
            if end <= start || is_numeric_range(left, right) {
                continue;
            }
            let supplier = if !is_multi && cleaned == part {
                format!("{start}-{end}")
            } else {
                format!("ext:{part}")
            };
            for endpoint in [start.to_string(), end.to_string()] {
                let entry = (t_prefix.clone(), endpoint, supplier.clone());
                if !entries.contains(&entry) {
                    entries.push(entry);
                }
            }
        }
    }
    entries
}

pub(super) fn has_unresolved_ascending_hyphen(sig: &UnitSignature) -> bool {
    sig.tenants
        .iter()
        .chain(sig.containers.iter())
        .any(|(_, raw_val)| {
            split_hyphen_digits(raw_val).is_some_and(|(left, right)| {
                safe_i64(left)
                    .zip(safe_i64(right))
                    .is_some_and(|(l, r)| r > l)
            })
        })
}

pub(super) fn has_qualifier_residue(sig: &UnitSignature) -> bool {
    if sig.has_pmb || (sig.residue.is_empty() && !sig.has_conflicting_residue) {
        return false;
    }
    !sig.floors.is_empty()
        || !sig.wings.is_empty()
        || sig
            .residue
            .iter()
            .any(|tok| is_qualifier_residue_token(tok))
}

pub(super) fn has_container_residue(sig: &UnitSignature) -> bool {
    !sig.has_pmb
        && sig
            .residue
            .iter()
            .any(|tok| is_container_residue_token(tok))
}

pub(super) fn candidate_hyphen_join(
    raw_val: &str,
    has_compound_sep: bool,
) -> Option<(String, String, String)> {
    if has_compound_sep {
        return None;
    }
    let (left, right) = split_hyphen_digits(raw_val)?;
    if is_numeric_range(left, right) {
        return None;
    }
    let joined = format!("{left}{right}");
    Some((
        norm_tenant_value(left),
        norm_tenant_value(right),
        norm_tenant_value(&joined),
    ))
}

pub(super) fn candidate_container_pair(
    raw_val: &str,
    has_compound_sep: bool,
) -> Option<(String, String)> {
    if has_compound_sep {
        return None;
    }
    if let Some((left, right)) = raw_val.split_once('-') {
        if !left.is_empty()
            && !right.is_empty()
            && left.bytes().all(|b| b.is_ascii_digit())
            && right.bytes().all(|b| b.is_ascii_digit())
            && is_numeric_range(left, right)
        {
            return None;
        }
        let container_tok = norm_container_value(left);
        let tenant_tok = norm_tenant_value(right);
        return (!container_tok.is_empty() && !tenant_tok.is_empty())
            .then_some((container_tok, tenant_tok));
    }
    let (letter, rest) = split_letter_digit_container(raw_val)?;
    Some((letter.to_string(), norm_tenant_value(rest)))
}

pub(super) fn is_range_unit_value(unit_val: &str) -> bool {
    if !unit_val.contains('-') {
        return false;
    }
    let cleaned = deglue_num_token(&unit_val.trim().to_ascii_lowercase());
    if let Some((left, right)) = split_hyphen_digits(&cleaned) {
        return is_numeric_range(left, right);
    }
    let Some((left_tok, right_tok)) = cleaned.split_once('-') else {
        return false;
    };
    if right_tok.contains('-') {
        return false;
    }
    if left_tok.len() == 1
        && right_tok.len() == 1
        && left_tok.as_bytes()[0].is_ascii_lowercase()
        && right_tok.as_bytes()[0].is_ascii_lowercase()
    {
        return right_tok.as_bytes()[0] > left_tok.as_bytes()[0];
    }
    if left_tok.len() >= 2
        && left_tok.as_bytes()[left_tok.len() - 1].is_ascii_lowercase()
        && left_tok[..left_tok.len() - 1]
            .bytes()
            .all(|b| b.is_ascii_digit())
    {
        let digits = &left_tok[..left_tok.len() - 1];
        let start_b = left_tok.as_bytes()[left_tok.len() - 1];
        let right_letter = right_tok.strip_prefix(digits).unwrap_or(right_tok);
        if right_letter.len() == 1 && right_letter.as_bytes()[0].is_ascii_lowercase() {
            return right_letter.as_bytes()[0] > start_b;
        }
    }
    if let Some((lp, ld, ls)) = split_alpha_digits_alpha(left_tok)
        && !lp.is_empty()
        && ls.is_empty()
        && let Some(rd) = right_tok
            .strip_prefix(lp)
            .filter(|r| !r.is_empty() && r.bytes().all(|b| b.is_ascii_digit()))
            .or_else(|| {
                (!right_tok.is_empty() && right_tok.bytes().all(|b| b.is_ascii_digit()))
                    .then_some(right_tok)
            })
    {
        return safe_i64(ld).zip(safe_i64(rd)).is_some_and(|(l, r)| r > l);
    }
    if let Some((lp, ld, ls)) = split_alpha_digits_alpha(left_tok)
        && lp.is_empty()
        && !ls.is_empty()
        && let Some(rd) = right_tok.strip_suffix(ls)
        && !rd.is_empty()
        && rd.bytes().all(|b| b.is_ascii_digit())
    {
        return safe_i64(ld).zip(safe_i64(rd)).is_some_and(|(l, r)| r > l);
    }
    if let (Some((pa, da, sa)), Some((pb, db, sb))) = (
        split_alpha_digits_alpha(left_tok),
        split_alpha_digits_alpha(right_tok),
    ) {
        return is_mixed_alnum_range_groups(pa, da, sa, pb, db, sb);
    }
    false
}

pub(super) fn is_ambiguous_range_or_compound(sig: &UnitSignature) -> bool {
    if sig.has_compound_sep || sig.has_unparsed_multi_unit {
        return true;
    }
    if sig.floors.len() > 1 || sig.wings.len() > 1 {
        return true;
    }
    let distinct_tenants: BTreeSet<String> = sig
        .tenants
        .iter()
        .map(|(_, val)| norm_tenant_value(val))
        .collect();
    if distinct_tenants.len() > 1 {
        return true;
    }
    let distinct_containers: BTreeSet<(String, String)> = sig
        .containers
        .iter()
        .map(|(p, val)| (p.clone(), norm_container_value(val)))
        .collect();
    if distinct_containers.len() > 1 {
        return true;
    }
    sig.tenants
        .iter()
        .chain(sig.containers.iter())
        .any(|(_, val)| is_range_unit_value(val))
}

fn split_unit_part(part: &str) -> (&str, &str) {
    for prefix in SORTED_UNIT_RANK_PREFIXES {
        if let Some(rest) = part.strip_prefix(prefix) {
            return (prefix, rest);
        }
    }
    ("", part)
}

struct ClassifiedUnitParts {
    containers: Vec<(String, String)>,
    tenants: Vec<(String, String)>,
    floors: Vec<String>,
    wings: Vec<String>,
    other_parts: Vec<String>,
    has_pmb: bool,
}

fn classify_unit_parts(raw_unit: &str) -> ClassifiedUnitParts {
    let mut containers = Vec::new();
    let mut tenants = Vec::new();
    let mut floors = Vec::new();
    let mut wings = Vec::new();
    let mut other_parts = Vec::new();
    let mut has_pmb = false;
    if !raw_unit.is_empty() {
        for part in raw_unit.split('~').filter(|t| !t.is_empty()) {
            let (prefix, val) = split_unit_part(part);
            if matches!(prefix, "bldg" | "twr" | "pav") {
                containers.push((prefix.to_string(), val.to_string()));
            } else if matches!(prefix, "ste" | "unit" | "apt" | "rm") {
                tenants.push((prefix.to_string(), val.to_string()));
            } else if prefix == "pmb" {
                has_pmb = true;
            } else if prefix == "fl" {
                let s = part.to_string();
                if !floors.contains(&s) {
                    floors.push(s);
                }
            } else if prefix == "wing" {
                let s = part.to_string();
                if !wings.contains(&s) {
                    wings.push(s);
                }
            } else {
                other_parts.push(part.to_string());
            }
        }
    }
    ClassifiedUnitParts {
        containers,
        tenants,
        floors,
        wings,
        other_parts,
        has_pmb,
    }
}

fn append_residue_digit_tenants(rem: &str, unparsed_tenants: &mut Vec<(String, String)>) {
    if !rem.chars().any(|c| c.is_ascii_digit()) {
        return;
    }
    let signed_spans = find_all_signed_floor_spans(rem);
    let rem_digits = blank_spans(rem, &signed_spans);
    for tok in extract_residue_unit_tokens_lower(&rem_digits) {
        if !tok.bytes().any(|b| b.is_ascii_digit())
            || is_container_residue_token(&tok)
            || is_qualifier_residue_token(&tok)
        {
            continue;
        }
        let norm_tok = norm_tenant_value(&deglue_num_token(&tok));
        if !norm_tok.is_empty() && !is_placeholder_unit_value(&norm_tok) {
            let pair = ("ste".to_string(), norm_tok);
            if !unparsed_tenants.contains(&pair) {
                unparsed_tenants.push(pair);
            }
        }
    }
}

fn scan_unit_surfaces(
    surfaces: &[(String, bool)],
    containers: &mut Vec<(String, String)>,
    tenants: &[(String, String)],
    floors: &mut Vec<String>,
    wings: &mut Vec<String>,
    is_placeholder_unit: bool,
) -> (Vec<String>, Vec<(String, String)>, bool) {
    let mut known_tenants: BTreeSet<String> = BTreeSet::new();
    let mut explicit_surface_tenants: BTreeSet<String> = BTreeSet::new();
    for (_, val) in tenants {
        let lower = val.to_ascii_lowercase();
        known_tenants.insert(norm_tenant_value(&lower));
        let alnum_only: String = lower
            .chars()
            .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            .collect();
        known_tenants.insert(strip_leading_zeros(&alnum_only));
        if !val.is_empty() && !is_placeholder_unit_value(&norm_tenant_value(&lower)) {
            let cleaned: String = deglue_num_token(&lower)
                .chars()
                .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '-')
                .collect();
            explicit_surface_tenants.insert(norm_tenant_value(&cleaned));
        }
    }
    let mut seen_containers: BTreeSet<(String, String)> = containers
        .iter()
        .map(|(p, v)| (p.clone(), norm_container_value(v)))
        .collect();
    let mut residue_tokens: Vec<String> = Vec::new();
    let mut unparsed_tenants: Vec<(String, String)> = Vec::new();
    for (text, is_unit_line) in surfaces {
        let rem = extract_named_containers_from_surface(
            text,
            *is_unit_line,
            containers,
            &mut seen_containers,
        );
        let rem = extract_floors_and_blank(&rem, floors);
        let rem = extract_wings_and_blank(&rem, wings);
        let rem = extract_containers_and_blank(&rem, containers, &mut seen_containers);
        for pair in extract_unparsed_tenants_from_text(&rem) {
            let cleaned: String = deglue_num_token(&pair.1)
                .chars()
                .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '-')
                .collect();
            let norm_explicit = norm_tenant_value(&cleaned);
            if !norm_explicit.is_empty() {
                explicit_surface_tenants.insert(norm_explicit);
            }
            let has_sep = pair.1.contains(['-', '/', '&']);
            if (has_sep || !tenants.contains(&pair)) && !unparsed_tenants.contains(&pair) {
                unparsed_tenants.push(pair);
            }
        }
        let rem = blank_recognized_tenants(&rem, &known_tenants, is_placeholder_unit);
        residue_tokens.extend(extract_alnum_tokens_lower(&rem));
        append_residue_digit_tenants(&rem, &mut unparsed_tenants);
    }
    (
        residue_tokens,
        unparsed_tenants,
        explicit_surface_tenants.len() > 1,
    )
}

pub fn parse_unit_signature(first_line: &str, second_line: &str) -> UnitSignature {
    let (raw_unit, street_text) = premise_unit_decision(Some(first_line), Some(second_line));
    let ClassifiedUnitParts {
        mut containers,
        tenants,
        mut floors,
        mut wings,
        other_parts,
        mut has_pmb,
    } = classify_unit_parts(&raw_unit);
    let folded_l1 = fold_trimmed(first_line);
    let folded_l2 = fold_trimmed(second_line);
    let surfaces = resolve_unit_surfaces(&folded_l1, &folded_l2, &street_text);
    has_pmb = has_pmb || surfaces.iter().any(|(text, _)| has_mailbox_token(text));
    let (is_placeholder_unit, hygiene_penalty) = compute_hygiene_flags(first_line, second_line);
    let (residue, unparsed_tenants, has_multi_explicit_tenants) = scan_unit_surfaces(
        &surfaces,
        &mut containers,
        &tenants,
        &mut floors,
        &mut wings,
        is_placeholder_unit,
    );
    let has_unicode_dash_range = has_raw_unicode_dash_range(
        first_line,
        second_line,
        &folded_l1,
        &folded_l2,
        &street_text,
    );
    let has_compound_sep = surfaces.iter().any(|(text, _)| has_compound_unit_sep(text));
    let has_unparsed_multi_unit = has_multi_explicit_tenants
        || has_unicode_dash_range
        || has_unparsed_multi_unit_in_surfaces(&surfaces);
    UnitSignature {
        raw_unit,
        containers,
        tenants,
        floors,
        wings,
        has_pmb,
        other_parts,
        has_compound_sep,
        has_unparsed_multi_unit,
        is_placeholder_unit,
        hygiene_penalty,
        residue,
        has_conflicting_residue: false,
        unparsed_tenants,
    }
}

pub(super) fn merge_sig_qualifiers(
    base_sig: &UnitSignature,
    extra_sigs: &[UnitSignature],
) -> UnitSignature {
    if extra_sigs.is_empty() {
        return base_sig.clone();
    }
    let mut floors = base_sig.floors.clone();
    let mut wings = base_sig.wings.clone();
    let mut unparsed_tenants = base_sig.unparsed_tenants.clone();
    let mut has_pmb = base_sig.has_pmb;
    let mut has_compound = base_sig.has_compound_sep;
    let mut has_unparsed = base_sig.has_unparsed_multi_unit;
    let mut distinct_residues: BTreeSet<Vec<String>> = BTreeSet::new();
    distinct_residues.insert(base_sig.residue.clone());
    let mut has_conflicting_residue = base_sig.has_conflicting_residue;
    for extra in extra_sigs {
        for fl in &extra.floors {
            if !floors.contains(fl) {
                floors.push(fl.clone());
            }
        }
        for wg in &extra.wings {
            if !wings.contains(wg) {
                wings.push(wg.clone());
            }
        }
        for pair in &extra.unparsed_tenants {
            if !unparsed_tenants.contains(pair) {
                unparsed_tenants.push(pair.clone());
            }
        }
        has_pmb = has_pmb || extra.has_pmb;
        has_compound = has_compound || extra.has_compound_sep;
        has_unparsed = has_unparsed || extra.has_unparsed_multi_unit;
        distinct_residues.insert(extra.residue.clone());
        has_conflicting_residue = has_conflicting_residue || extra.has_conflicting_residue;
    }
    has_conflicting_residue = has_conflicting_residue || distinct_residues.len() > 1;
    let merged_residue = if !base_sig.residue.is_empty() {
        base_sig.residue.clone()
    } else {
        distinct_residues
            .iter()
            .find(|residue| !residue.is_empty())
            .cloned()
            .unwrap_or_default()
    };
    UnitSignature {
        raw_unit: base_sig.raw_unit.clone(),
        containers: base_sig.containers.clone(),
        tenants: base_sig.tenants.clone(),
        floors,
        wings,
        has_pmb,
        other_parts: base_sig.other_parts.clone(),
        has_compound_sep: has_compound,
        has_unparsed_multi_unit: has_unparsed,
        is_placeholder_unit: base_sig.is_placeholder_unit,
        hygiene_penalty: base_sig.hygiene_penalty,
        residue: merged_residue,
        has_conflicting_residue,
        unparsed_tenants,
    }
}

pub(super) fn qualifier_veto_keys(
    sig: &UnitSignature,
    observed_tenants: &BTreeSet<String>,
) -> Vec<VetoKey> {
    let ckey = norm_containers(sig);
    let combined: Vec<(String, String)> = sig
        .tenants
        .iter()
        .chain(sig.unparsed_tenants.iter())
        .cloned()
        .collect();
    let resolved = resolve_negative_tenants(&combined, observed_tenants, true);
    let mut keys: Vec<VetoKey> = Vec::new();
    let mut seen: BTreeSet<VetoKey> = BTreeSet::new();
    let mut push_unique = |key: VetoKey| {
        if seen.insert(key.clone()) {
            keys.push(key);
        }
    };
    for (t_prefix, t_val) in resolved {
        push_unique(VetoKey::Tenant {
            family: tenant_family(&t_prefix).to_string(),
            containers: ckey.clone(),
            tenant: t_val,
        });
    }
    if !sig.floors.is_empty() || !sig.wings.is_empty() {
        if !sig.residue.is_empty() {
            for tok in &sig.residue {
                if tok.bytes().any(|b| b.is_ascii_digit()) {
                    let norm_tok = norm_tenant_value(&deglue_num_token(tok));
                    if !norm_tok.is_empty() {
                        push_unique(VetoKey::Tenant {
                            family: "commercial".to_string(),
                            containers: ckey.clone(),
                            tenant: norm_tok.clone(),
                        });
                        push_unique(VetoKey::Tenant {
                            family: "apt".to_string(),
                            containers: ckey.clone(),
                            tenant: norm_tok,
                        });
                    }
                }
            }
            for pair in sig.residue.windows(2) {
                let (left_tok, right_tok) = (&pair[0], &pair[1]);
                let is_num_letter = !left_tok.is_empty()
                    && left_tok.bytes().all(|b| b.is_ascii_digit())
                    && right_tok.len() == 1
                    && right_tok.as_bytes()[0].is_ascii_alphabetic();
                let is_letter_num = left_tok.len() == 1
                    && left_tok.as_bytes()[0].is_ascii_alphabetic()
                    && !right_tok.is_empty()
                    && right_tok.bytes().all(|b| b.is_ascii_digit());
                if is_num_letter || is_letter_num {
                    let joined_tok = norm_tenant_value(&format!("{left_tok}{right_tok}"));
                    if !joined_tok.is_empty() {
                        push_unique(VetoKey::Tenant {
                            family: "commercial".to_string(),
                            containers: ckey.clone(),
                            tenant: joined_tok.clone(),
                        });
                        push_unique(VetoKey::Tenant {
                            family: "apt".to_string(),
                            containers: ckey.clone(),
                            tenant: joined_tok,
                        });
                    }
                }
            }
        }
        if sig.tenants.is_empty() {
            for fl in &sig.floors {
                let fl_val = fl.strip_prefix("fl").unwrap_or(fl.as_str());
                if fl_val.len() >= 3 && fl_val.bytes().all(|b| b.is_ascii_digit()) {
                    let norm_fl = norm_tenant_value(fl_val);
                    push_unique(VetoKey::Tenant {
                        family: "commercial".to_string(),
                        containers: ckey.clone(),
                        tenant: norm_fl.clone(),
                    });
                    push_unique(VetoKey::Tenant {
                        family: "apt".to_string(),
                        containers: ckey.clone(),
                        tenant: norm_fl,
                    });
                }
            }
        }
    }
    keys
}

pub(super) fn add_sig_observed_tenants(sig: &UnitSignature, observed: &mut BTreeSet<String>) {
    if sig.has_pmb {
        return;
    }
    let ckey = norm_containers(sig);
    for (_, raw_tval) in sig.tenants.iter().chain(sig.unparsed_tenants.iter()) {
        let tval = norm_tenant_value(raw_tval);
        if tval.is_empty() || is_placeholder_unit_value(&tval) {
            continue;
        }
        observed.insert(tval.clone());
        if let Some((l, r, j)) = candidate_hyphen_join(raw_tval, false) {
            observed.insert(l);
            observed.insert(r);
            observed.insert(j);
        }
        if let Some((c, t)) = candidate_container_pair(&tval, false) {
            observed.insert(c);
            observed.insert(t);
        }
        for (_, c_val) in &ckey {
            if c_val.len() == 1
                && c_val.as_bytes()[0].is_ascii_alphabetic()
                && tval.as_bytes().first().is_some_and(u8::is_ascii_digit)
            {
                observed.insert(format!("{c_val}{tval}"));
            }
            if !c_val.is_empty() {
                observed.insert(format!("{c_val}-{tval}"));
            }
        }
    }
    for (_, raw_cval) in &sig.containers {
        if raw_cval.contains('-')
            && let Some((c, t)) = candidate_container_pair(raw_cval, false)
        {
            observed.insert(c);
            observed.insert(t);
        }
    }
}

pub(super) fn is_bare_unit_signature(
    address_key: &str,
    site_key: &str,
    sig: &UnitSignature,
) -> bool {
    address_key == site_key
        && sig.raw_unit.is_empty()
        && sig.containers.is_empty()
        && sig.floors.is_empty()
        && sig.wings.is_empty()
        && sig.other_parts.is_empty()
        && !sig.has_pmb
        && !sig.has_compound_sep
        && !sig.has_unparsed_multi_unit
        && sig.residue.is_empty()
        && !sig.has_conflicting_residue
}

pub(super) fn has_concrete_unit_parts(sig: &UnitSignature) -> bool {
    sig.tenants
        .iter()
        .any(|(_, val)| !is_placeholder_unit_value(&norm_tenant_value(val)))
        || sig
            .containers
            .iter()
            .any(|(_, val)| !is_placeholder_unit_value(&norm_container_value(val)))
}

pub(super) fn unit_completeness_tier(is_bare: bool, sig: &UnitSignature) -> i64 {
    if sig.is_placeholder_unit {
        return 0;
    }
    if is_bare {
        return 1;
    }
    if !sig.containers.is_empty() && !sig.tenants.is_empty() {
        return 4;
    }
    if !sig.tenants.is_empty() {
        return 3;
    }
    2
}

pub(super) fn has_qualifier_conflict(first: &BTreeSet<String>, second: &BTreeSet<String>) -> bool {
    !first.is_empty() && !second.is_empty() && first != second
}

pub(super) fn has_variant_container_conflict(
    first: &BTreeSet<ContainerKey>,
    second: &BTreeSet<ContainerKey>,
) -> bool {
    if first.is_empty() || second.is_empty() {
        return false;
    }
    first != second || first.len() > 1
}

pub(super) fn has_pass2_container_conflict(
    target_base_container: &[(String, String)],
    target_containers: &BTreeSet<ContainerKey>,
    src_containers: &BTreeSet<ContainerKey>,
) -> bool {
    if src_containers.is_empty() {
        return false;
    }
    if target_base_container.is_empty() {
        return true;
    }
    has_variant_container_conflict(target_containers, src_containers)
}

pub(super) fn has_hidden_extra_unit_variant(variant_sigs: &[UnitSignature], is_bare: bool) -> bool {
    if variant_sigs.len() <= 1 {
        return false;
    }
    if is_bare {
        return variant_sigs[1..].iter().any(|vs| {
            !vs.containers.is_empty()
                || !vs.tenants.is_empty()
                || !vs.floors.is_empty()
                || !vs.wings.is_empty()
                || !vs.other_parts.is_empty()
                || vs.has_pmb
        });
    }
    let orig = &variant_sigs[0];
    let orig_containers = norm_containers(orig);
    variant_sigs[1..].iter().any(|vs| {
        norm_containers(vs) != orig_containers || vs.floors != orig.floors || vs.wings != orig.wings
    })
}

pub(super) fn has_internal_container_conflict(variant_sigs: &[UnitSignature]) -> bool {
    if variant_sigs.len() <= 1 {
        return false;
    }
    let distinct: BTreeSet<ContainerKey> = variant_sigs
        .iter()
        .filter(|vs| !vs.containers.is_empty())
        .map(norm_containers)
        .collect();
    distinct.len() > 1
}

pub(super) fn has_extra_variant_container_conflict(
    first_sig: &UnitSignature,
    first_variants: &[UnitSignature],
    second_sig: &UnitSignature,
    second_variants: &[UnitSignature],
) -> bool {
    let first_base = norm_containers(first_sig);
    let second_base = norm_containers(second_sig);
    let first_extra: BTreeSet<ContainerKey> = first_variants[1..]
        .iter()
        .filter(|vs| !vs.containers.is_empty())
        .map(norm_containers)
        .filter(|ck| *ck != first_base)
        .collect();
    let second_extra: BTreeSet<ContainerKey> = second_variants[1..]
        .iter()
        .filter(|vs| !vs.containers.is_empty())
        .map(norm_containers)
        .filter(|ck| *ck != second_base)
        .collect();
    if first_extra.is_empty() && second_extra.is_empty() {
        return false;
    }
    let first_all: BTreeSet<ContainerKey> = first_variants
        .iter()
        .filter(|vs| !vs.containers.is_empty())
        .map(norm_containers)
        .collect();
    let second_all: BTreeSet<ContainerKey> = second_variants
        .iter()
        .filter(|vs| !vs.containers.is_empty())
        .map(norm_containers)
        .collect();
    first_all.len() > 1
        || second_all.len() > 1
        || has_variant_container_conflict(&first_extra, &second_all)
        || has_variant_container_conflict(&first_all, &second_extra)
}

pub(super) fn compute_site_residue_flags<'a>(
    sig_groups: impl IntoIterator<Item = Vec<&'a UnitSignature>>,
) -> (bool, bool, bool) {
    let mut has_qualifier = false;
    let mut has_container = false;
    let mut has_multi_unit = false;
    for variant_sigs in sig_groups {
        for vs in variant_sigs {
            if vs.has_pmb {
                continue;
            }
            let is_multi = is_ambiguous_range_or_compound(vs);
            has_multi_unit = has_multi_unit || is_multi;
            has_qualifier = has_qualifier
                || has_qualifier_residue(vs)
                || ((!vs.floors.is_empty() || !vs.wings.is_empty()) && is_multi);
            has_container = has_container || has_container_residue(vs);
            if has_qualifier && has_container && has_multi_unit {
                return (true, true, true);
            }
        }
    }
    (has_qualifier, has_container, has_multi_unit)
}

pub(super) fn collect_observed_sig_tenants(sig_groups: &[Vec<&UnitSignature>]) -> BTreeSet<String> {
    let has_any_hyphen = sig_groups.iter().any(|sigs| {
        sigs.iter().any(|sig| {
            sig.tenants
                .iter()
                .chain(sig.unparsed_tenants.iter())
                .any(|(_, val)| val.contains('-'))
        })
    });
    if !has_any_hyphen {
        return BTreeSet::new();
    }
    let mut observed = BTreeSet::new();
    for sigs in sig_groups {
        for sig in sigs {
            add_sig_observed_tenants(sig, &mut observed);
        }
    }
    observed
}
