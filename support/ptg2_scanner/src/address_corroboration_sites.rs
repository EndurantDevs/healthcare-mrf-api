//! Deterministic site-compatibility splitting, typed subpremise conflict analysis,
//! and exact calendar-month date arithmetic for V9 address corroboration.

use std::collections::{BTreeSet, HashMap};

use sha2::{Digest, Sha256};

const CONTAINER_PREFIXES: &[&str] = &["bldg", "twr", "pav"];

/// Parsed 5-field site signature (`house_suffix|pre_dir|post_dir|street_core|street_suffix`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompatSigParts<'a> {
    pub hs: &'a str,
    pub pre: &'a str,
    pub post: &'a str,
    pub core: &'a str,
    pub sfx: &'a str,
}

impl<'a> CompatSigParts<'a> {
    pub fn parse(sig: &'a str) -> Option<Self> {
        if sig.is_empty() {
            return None;
        }
        let mut it = sig.split('|');
        let hs = it.next()?;
        let pre = it.next()?;
        let post = it.next()?;
        let core = it.next()?;
        let sfx = it.next()?;
        if it.next().is_some() {
            return None;
        }
        Some(Self {
            hs,
            pre,
            post,
            core,
            sfx,
        })
    }
}

/// Return true when two 5-field site signatures have no explicit contradiction.
pub fn compat_signatures_compatible(left_sig: &str, right_sig: &str) -> bool {
    let (Some(left), Some(right)) = (
        CompatSigParts::parse(left_sig),
        CompatSigParts::parse(right_sig),
    ) else {
        return true;
    };
    if !left.hs.is_empty() && !right.hs.is_empty() && left.hs != right.hs {
        return false;
    }
    if !left.pre.is_empty() && !right.pre.is_empty() && left.pre != right.pre {
        return false;
    }
    if !left.post.is_empty() && !right.post.is_empty() && left.post != right.post {
        return false;
    }
    if !left.pre.is_empty()
        && left.post.is_empty()
        && right.pre.is_empty()
        && !right.post.is_empty()
        && left.pre != right.post
    {
        return false;
    }
    if !right.pre.is_empty()
        && right.post.is_empty()
        && left.pre.is_empty()
        && !left.post.is_empty()
        && right.pre != left.post
    {
        return false;
    }
    if !left.core.is_empty() && !right.core.is_empty() && left.core != right.core {
        return false;
    }
    !(!left.sfx.is_empty() && !right.sfx.is_empty() && left.sfx != right.sfx)
}

/// Return true when `broad_sig` is compatible with and at least as specific as `narrow_sig`.
pub fn compat_subsumes(broad_sig: &str, narrow_sig: &str) -> bool {
    if !compat_signatures_compatible(broad_sig, narrow_sig) {
        return false;
    }
    let (Some(broad), Some(narrow)) = (
        CompatSigParts::parse(broad_sig),
        CompatSigParts::parse(narrow_sig),
    ) else {
        return false;
    };
    (narrow.hs.is_empty() || broad.hs == narrow.hs)
        && (narrow.pre.is_empty() || broad.pre == narrow.pre)
        && (narrow.post.is_empty() || broad.post == narrow.post)
        && (narrow.core.is_empty() || broad.core == narrow.core)
        && (narrow.sfx.is_empty() || broad.sfx == narrow.sfx)
}

/// O(N) fast-path check for whether a base-building group has any signature conflict.
pub fn has_compat_conflict<'a>(sigs: impl IntoIterator<Item = &'a str>) -> bool {
    let mut seen: [&'a str; 5] = [""; 5];
    let mut pre_only: &'a str = "";
    let mut post_only: &'a str = "";
    for sig in sigs {
        let Some(parts) = CompatSigParts::parse(sig) else {
            continue;
        };
        if !parts.pre.is_empty() && parts.post.is_empty() {
            if pre_only.is_empty() {
                pre_only = parts.pre;
            } else if pre_only != parts.pre {
                return true;
            }
        }
        if parts.pre.is_empty() && !parts.post.is_empty() {
            if post_only.is_empty() {
                post_only = parts.post;
            } else if post_only != parts.post {
                return true;
            }
        }
        let slots = [parts.hs, parts.pre, parts.post, parts.core, parts.sfx];
        for (idx, val) in slots.into_iter().enumerate() {
            if val.is_empty() {
                continue;
            }
            if seen[idx].is_empty() {
                seen[idx] = val;
            } else if seen[idx] != val {
                return true;
            }
        }
    }
    !pre_only.is_empty() && !post_only.is_empty() && pre_only != post_only
}

fn canonicalize_sig_direction(sig: &str) -> String {
    let Some(parts) = CompatSigParts::parse(sig) else {
        return sig.to_owned();
    };
    if parts.pre.is_empty() && !parts.post.is_empty() {
        return format!("{}|{}||{}|{}", parts.hs, parts.post, parts.core, parts.sfx);
    }
    if !parts.pre.is_empty() && parts.post == parts.pre {
        return format!("{}|{}||{}|{}", parts.hs, parts.pre, parts.core, parts.sfx);
    }
    sig.to_owned()
}

/// Deterministically resolve conflicting signatures via maximal-anchor matching.
/// Returns an empty map on conflict-free groups without allocating a BTreeSet.
pub fn resolve_site_signatures<'a>(sigs: &[&'a str]) -> HashMap<String, String> {
    if sigs.len() < 2 {
        return HashMap::new();
    }
    let raw_unique: Vec<&'a str> = sigs
        .iter()
        .copied()
        .filter(|s| !s.is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if raw_unique.len() < 2 {
        return HashMap::new();
    }
    let canon_by_raw: Vec<(&'a str, String)> = raw_unique
        .iter()
        .map(|&raw| (raw, canonicalize_sig_direction(raw)))
        .collect();
    let unique: Vec<&str> = canon_by_raw
        .iter()
        .map(|(_, canon)| canon.as_str())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if unique.len() < 2 || !has_compat_conflict(unique.iter().copied()) {
        return HashMap::new();
    }
    let maximal: Vec<&str> = unique
        .iter()
        .copied()
        .filter(|&sig| {
            !unique
                .iter()
                .any(|&other| other != sig && compat_subsumes(other, sig))
        })
        .collect();
    let mut resolved_by_canon: HashMap<&str, &str> = HashMap::with_capacity(unique.len());
    for &sig in &unique {
        if maximal.contains(&sig) {
            resolved_by_canon.insert(sig, sig);
            continue;
        }
        let mut compat_anchor: Option<&str> = None;
        let mut compat_count = 0usize;
        for &anchor in &maximal {
            if compat_signatures_compatible(anchor, sig) {
                compat_anchor = Some(anchor);
                compat_count += 1;
                if compat_count > 1 {
                    break;
                }
            }
        }
        let resolved = if compat_count == 1 {
            compat_anchor.unwrap()
        } else {
            sig
        };
        resolved_by_canon.insert(sig, resolved);
    }
    let mut out = HashMap::with_capacity(canon_by_raw.len());
    for (raw, canon) in &canon_by_raw {
        let resolved = resolved_by_canon
            .get(canon.as_str())
            .copied()
            .unwrap_or(canon.as_str());
        out.insert((*raw).to_owned(), resolved.to_owned());
    }
    out
}

/// Return bounded <=128-char split site key matching Python and PostgreSQL `sha256`.
pub fn site_key_for_resolved_sig(base_building_key: &str, resolved_sig: &str) -> String {
    let digest = Sha256::digest(resolved_sig.as_bytes());
    let mut hex12 = String::with_capacity(12);
    for &b in &digest[..6] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex12, "{b:02x}");
    }
    let prefix: String = base_building_key.chars().take(112).collect();
    format!("{prefix}#s:{hex12}")
}

/// Typed V9 subpremise components parsed from `unit_norm`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SubpremiseParts {
    pub containers: String,
    pub tenants_cmp: String,
    pub is_pmb: bool,
}

impl SubpremiseParts {
    #[inline]
    pub fn has_explicit_subpremise(&self) -> bool {
        !self.containers.is_empty() || !self.tenants_cmp.is_empty()
    }
}

fn normalize_tenant_part_for_conflict(part: &str) -> String {
    if let Some(rest) = part.strip_prefix("unit")
        && !rest.is_empty()
    {
        return format!("ste{rest}");
    }
    if let Some(rest) = part.strip_prefix("apt")
        && !rest.is_empty()
    {
        return format!("ste{rest}");
    }
    part.to_owned()
}

/// Parse V9 `unit_norm` (`~`-delimited) into typed container, tenant, and mailbox parts.
pub fn parse_subpremise_parts(unit_norm: &str) -> SubpremiseParts {
    if unit_norm.is_empty() {
        return SubpremiseParts::default();
    }
    let mut containers: BTreeSet<&str> = BTreeSet::new();
    let mut tenants: BTreeSet<String> = BTreeSet::new();
    let mut is_pmb = false;
    for part in unit_norm.split('~') {
        if part.is_empty() {
            continue;
        }
        if part.starts_with("pmb") {
            is_pmb = true;
            continue;
        }
        if CONTAINER_PREFIXES.iter().any(|p| part.starts_with(p)) {
            containers.insert(part);
        } else {
            tenants.insert(normalize_tenant_part_for_conflict(part));
        }
    }
    SubpremiseParts {
        containers: containers.into_iter().collect::<Vec<_>>().join("~"),
        tenants_cmp: tenants.into_iter().collect::<Vec<_>>().join("~"),
        is_pmb,
    }
}

/// Order-independently merge typed subpremise components across rows sharing an office key.
pub fn merge_subpremise_parts(target: &mut SubpremiseParts, incoming: &SubpremiseParts) {
    target.is_pmb |= incoming.is_pmb;
    if !incoming.containers.is_empty() && target.containers != incoming.containers {
        if target.containers.is_empty() {
            target.containers = incoming.containers.clone();
        } else {
            let merged: BTreeSet<&str> = target
                .containers
                .split('~')
                .chain(incoming.containers.split('~'))
                .filter(|s| !s.is_empty())
                .collect();
            target.containers = merged.into_iter().collect::<Vec<_>>().join("~");
        }
    }
    if !incoming.tenants_cmp.is_empty() && target.tenants_cmp != incoming.tenants_cmp {
        if target.tenants_cmp.is_empty() {
            target.tenants_cmp = incoming.tenants_cmp.clone();
        } else {
            let merged: BTreeSet<&str> = target
                .tenants_cmp
                .split('~')
                .chain(incoming.tenants_cmp.split('~'))
                .filter(|s| !s.is_empty())
                .collect();
            target.tenants_cmp = merged.into_iter().collect::<Vec<_>>().join("~");
        }
    }
}

#[inline]
fn is_pob_sep(b: u8) -> bool {
    !b.is_ascii_alphanumeric()
}

/// Zero-allocation lossless byte pre-filter over `l1` joined with `l2` by `' '`:
/// returns false ONLY when neither PMB nor PO Box can match across either line or their seam.
#[inline]
fn has_mailbox_hint_joined(l1: &[u8], l2: &[u8]) -> bool {
    let has_sep = !l1.is_empty() && !l2.is_empty();
    let total = l1.len() + l2.len() + usize::from(has_sep);
    if total == 0 {
        return false;
    }
    if !l1.is_ascii() || !l2.is_ascii() {
        return true;
    }
    let byte_at = |i: usize| -> u8 {
        if i < l1.len() {
            l1[i]
        } else if has_sep && i == l1.len() {
            b' '
        } else {
            l2[i - l1.len() - usize::from(has_sep)]
        }
    };
    for idx in 0..total {
        let b0 = byte_at(idx).to_ascii_lowercase();
        if b0 == b'p' {
            if idx + 2 < total
                && byte_at(idx + 1).eq_ignore_ascii_case(&b'm')
                && byte_at(idx + 2).eq_ignore_ascii_case(&b'b')
            {
                return true;
            }
            // Match any punctuation/whitespace-separated `p[^a-z0-9]*o[^a-z0-9]*b` (e.g. `P/O/B 42`, `P.O.B.`, `P_O_B`).
            let mut pos = idx + 1;
            while pos < total && is_pob_sep(byte_at(pos)) {
                pos += 1;
            }
            if pos < total && byte_at(pos).eq_ignore_ascii_case(&b'o') {
                pos += 1;
                while pos < total && is_pob_sep(byte_at(pos)) {
                    pos += 1;
                }
                if pos < total && byte_at(pos).eq_ignore_ascii_case(&b'b') {
                    return true;
                }
            }
        } else if b0 == b'b' {
            // Match any punctuation/whitespace-separated `b[^a-z0-9]*o[^a-z0-9]*x` (e.g. `Box`, `B/O/X`, `B.O.X.`).
            let mut pos = idx + 1;
            while pos < total && is_pob_sep(byte_at(pos)) {
                pos += 1;
            }
            if pos < total && byte_at(pos).eq_ignore_ascii_case(&b'o') {
                pos += 1;
                while pos < total && is_pob_sep(byte_at(pos)) {
                    pos += 1;
                }
                if pos < total && byte_at(pos).eq_ignore_ascii_case(&b'x') {
                    return true;
                }
            }
        }
    }
    false
}

/// Lossless ASCII byte pre-filter: returns false ONLY when neither PMB nor PO Box can match.
#[inline]
pub fn has_mailbox_hint(text: &str) -> bool {
    has_mailbox_hint_joined(text.as_bytes(), b"")
}

/// Parse one mailbox body `[a-z]?[0-9]+(-[0-9]+)?[a-z]?` starting at `bytes[idx]`,
/// returning the end offset if valid. Does not consume a trailing letter that begins a nested
/// `pmb`/`pobox`/`box` tag.
fn consume_mailbox_id(rest: &str, mut idx: usize, allow_hyphen: bool) -> Option<usize> {
    let bytes = rest.as_bytes();
    if idx >= bytes.len() {
        return None;
    }
    let tail = &rest[idx..];
    if tail.starts_with("number") {
        idx += 6;
    } else if tail.starts_with("num") {
        idx += 3;
    } else if tail.starts_with("no") {
        idx += 2;
    }
    if idx >= bytes.len() {
        return None;
    }
    let alpha_start = idx;
    while idx < bytes.len() && bytes[idx].is_ascii_lowercase() {
        idx += 1;
    }
    let alpha = &bytes[alpha_start..idx];
    if alpha.len() > 2
        || (alpha.len() == 2
            && matches!(
                alpha,
                b"al"
                    | b"av"
                    | b"bg"
                    | b"bl"
                    | b"br"
                    | b"by"
                    | b"ci"
                    | b"co"
                    | b"cp"
                    | b"cr"
                    | b"ct"
                    | b"cv"
                    | b"dl"
                    | b"dm"
                    | b"dr"
                    | b"dv"
                    | b"ex"
                    | b"fm"
                    | b"ft"
                    | b"fw"
                    | b"hl"
                    | b"ht"
                    | b"hw"
                    | b"ih"
                    | b"is"
                    | b"ky"
                    | b"lf"
                    | b"lk"
                    | b"ln"
                    | b"ml"
                    | b"mt"
                    | b"pk"
                    | b"pl"
                    | b"pr"
                    | b"pt"
                    | b"pw"
                    | b"rd"
                    | b"rm"
                    | b"rr"
                    | b"rt"
                    | b"sh"
                    | b"sq"
                    | b"sr"
                    | b"st"
                    | b"tp"
                    | b"tr"
                    | b"un"
                    | b"us"
                    | b"vl"
                    | b"vw"
                    | b"wl"
                    | b"wy"
            ))
    {
        return None;
    }
    let digit_start = idx;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    if idx == digit_start {
        return None;
    }
    if allow_hyphen
        && idx < bytes.len()
        && bytes[idx] == b'-'
        && idx + 1 < bytes.len()
        && bytes[idx + 1].is_ascii_digit()
    {
        idx += 1;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            idx += 1;
        }
    }
    if idx < bytes.len()
        && bytes[idx].is_ascii_lowercase()
        && !rest[idx..].starts_with("pmb")
        && !rest[idx..].starts_with("pobox")
        && !rest[idx..].starts_with("box")
    {
        idx += 1;
    }
    Some(idx)
}

/// Return true ONLY when canonical `street_norm` is a standalone PO Box identifier (optionally
/// followed by additional `pmb`/`pobox`/`box` mailbox identifiers), protecting
/// `"PO Box 42 / 123 Main St"`, `"POB Medical Center"`, and `"PO Box Rd"` from mail classification.
#[inline]
pub fn is_po_box_street_norm(street_norm: &str) -> bool {
    let Some(rest) = street_norm
        .strip_prefix("postofficebox")
        .or_else(|| street_norm.strip_prefix("pobox"))
        .or_else(|| street_norm.strip_prefix("pob"))
    else {
        return false;
    };
    let Some(mut idx) = consume_mailbox_id(rest, 0, true) else {
        return false;
    };
    while idx < rest.len() {
        let tail = &rest[idx..];
        let next_off = if tail.starts_with("pobox") {
            5
        } else if tail.starts_with("pmb") || tail.starts_with("box") {
            3
        } else {
            return false;
        };
        idx += next_off;
        if idx == rest.len() {
            return true;
        }
        let after_kw = &rest[idx..];
        if after_kw.starts_with("pobox")
            || after_kw.starts_with("pmb")
            || after_kw.starts_with("box")
        {
            continue;
        }
        let Some(after) = consume_mailbox_id(rest, idx, true) else {
            return false;
        };
        idx = after;
    }
    true
}

/// Return true when canonical address components identify a non-physical mailbox (PMB or standalone PO Box).
#[inline]
pub fn is_mailbox_canonical(street_norm: &str, unit_norm: &str) -> bool {
    is_po_box_street_norm(street_norm) || parse_subpremise_parts(unit_norm).is_pmb
}

/// Fast lossless mailbox detector for payer rows using byte pre-filter + parse-only canonicalizer.
#[inline]
pub fn is_mailbox_lines(first_line: Option<&str>, second_line: Option<&str>) -> bool {
    let l1 = first_line.unwrap_or("");
    let l2 = second_line.unwrap_or("");
    if !has_mailbox_hint_joined(l1.as_bytes(), l2.as_bytes()) {
        return false;
    }
    let (street_opt, unit_norm) =
        crate::address_canon::parse_street_and_unit_norm(first_line, second_line);
    is_mailbox_canonical(street_opt.as_deref().unwrap_or(""), &unit_norm)
}

/// Return true when two offices at the same site positively contradict on tenant or container.
pub fn subpremise_conflicts(left: &SubpremiseParts, right: &SubpremiseParts) -> bool {
    let tenant_conflict = !left.tenants_cmp.is_empty()
        && !right.tenants_cmp.is_empty()
        && left.tenants_cmp != right.tenants_cmp;
    let container_conflict = !left.containers.is_empty()
        && !right.containers.is_empty()
        && left.containers != right.containers;
    tenant_conflict || container_conflict
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

/// Subtract exact calendar months matching PostgreSQL `(ref_date - INTERVAL 'N months')::date`.
pub fn subtract_calendar_months(year: i32, month: u32, day: u32, months: u32) -> (i32, u32, u32) {
    let total_months = (year as i64) * 12 + (month as i64 - 1) - (months as i64);
    let out_year = total_months.div_euclid(12) as i32;
    let out_month = (total_months.rem_euclid(12) + 1) as u32;
    let out_day = day.min(days_in_month(out_year, out_month));
    (out_year, out_month, out_day)
}

#[cfg(test)]
mod mailbox_hint_tests {
    use super::*;

    #[test]
    fn mailbox_prefilter_covers_punctuated_pob_and_box_variants() {
        for (l1, l2, expected_street) in [
            ("P/O/B 42", "", "pob42"),
            ("_P/O/B 42", "", "pob42"),
            ("P_O_B 42", "", "pob42"),
            ("P.O. B/O/X 42", "", "pobox42"),
            ("P.O.B/O/X 42", "", "pobox42"),
            ("P.O. B/O/X42", "", "pobox42"),
            ("P.O. B.O.X. 42", "", "pobox42"),
            ("P.O. B-O-X 42", "", "pobox42"),
            ("P.O. B O X 42", "", "pobox42"),
            ("P.O. B/O/X #42", "", "pobox42"),
            ("Post Office", "Box #42", "pobox42"),
            ("Post Office", "B/O/X 42", "pobox42"),
            ("Post Office", "B/O/X #42", "pobox42"),
            ("P.O. B/", "O/X 42", "pobox42"),
            ("P.O. B", "O/X 42", "pobox42"),
            ("P.O. B/O", "/X 42", "pobox42"),
            ("P.O. B/O/", "X 42", "pobox42"),
            ("P.O. B/", "O/X #42", "pobox42"),
            ("P.O. B/", "O/X42", "pobox42"),
            ("100 Main St", "PMB\u{000b}18", "100mainst"),
        ] {
            let canon = crate::address_canon::canonicalize_address(
                Some(l1),
                Some(l2),
                Some("Austin"),
                Some("TX"),
                Some("78701"),
                Some("US"),
            );
            assert_eq!(
                canon.line1_norm.as_deref(),
                Some(expected_street),
                "street_norm mismatch for ({l1:?}, {l2:?})"
            );
            assert!(
                has_mailbox_hint_joined(l1.as_bytes(), l2.as_bytes()),
                "prefilter missed ({l1:?}, {l2:?})"
            );
            assert!(
                is_mailbox_lines(Some(l1), Some(l2)),
                "is_mailbox_lines missed ({l1:?}, {l2:?})"
            );
        }
        assert!(!is_mailbox_lines(Some("100 Main St"), Some("Ste 200")));
        assert!(!is_mailbox_lines(Some("PO Box 42"), Some("100-A Main St")));
        let ox_canon = crate::address_canon::canonicalize_address(
            Some("PO Box #OX42"),
            Some(""),
            Some("Austin"),
            Some("TX"),
            Some("78701"),
            Some("US"),
        );
        let num_canon = crate::address_canon::canonicalize_address(
            Some("PO Box #42"),
            Some(""),
            Some("Austin"),
            Some("TX"),
            Some("78701"),
            Some("US"),
        );
        assert_eq!(ox_canon.line1_norm.as_deref(), Some("poboxox42"));
        assert_ne!(ox_canon.address_key, num_canon.address_key);
    }
}
