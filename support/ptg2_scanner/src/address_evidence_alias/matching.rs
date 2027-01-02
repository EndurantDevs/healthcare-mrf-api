use super::types::{ArchiveRow, PairMatch, StreetRelation};
use crate::address_canon::{
    address_evidence_features, address_evidence_is_pmb, address_evidence_route_marker,
    address_evidence_token_is_directional, address_evidence_token_is_suffix,
    address_evidence_unit_parts, address_evidence_unit_prefix, canonicalize_address,
    is_guarded_route_matcher_prefix, AddressEvidenceFeatures, CanonicalAddress,
};

pub(super) fn street_has_house_number(
    features: &AddressEvidenceFeatures,
    source_first_line: Option<&str>,
) -> bool {
    let street_ok = features
        .street
        .as_deref()
        .is_some_and(|street| street.as_bytes().first().is_some_and(u8::is_ascii_digit));
    if !street_ok {
        return false;
    }
    let Some(first_line) = source_first_line else {
        return false;
    };
    let bytes = first_line.as_bytes();
    let Some(start) = bytes.iter().position(u8::is_ascii_alphanumeric) else {
        return false;
    };
    let end = bytes[start..]
        .iter()
        .position(|b| !b.is_ascii_alphanumeric())
        .map_or(bytes.len(), |offset| start + offset);
    let token = &bytes[start..end];
    let digits = token.iter().take_while(|b| b.is_ascii_digit()).count();
    digits > 0
        && (digits == token.len()
            || (digits + 1 == token.len() && token[digits].is_ascii_alphabetic()))
}

fn street_relation(
    source: &AddressEvidenceFeatures,
    source_first_line: Option<&str>,
    target: &AddressEvidenceFeatures,
) -> Option<StreetRelation> {
    if source.street.is_some() && source.street == target.street {
        return Some(StreetRelation::Same);
    }
    if source.direction.is_some()
        && source.direction == target.direction
        && source.directionless == target.directionless
    {
        return Some(StreetRelation::Direction);
    }
    if source.direction.is_none()
        && target.direction.is_some()
        && source.suffix == target.suffix
        && source.directionless == target.directionless
        && street_has_house_number(source, source_first_line)
    {
        return Some(StreetRelation::MissingDirection);
    }
    if source.suffix.is_some() != target.suffix.is_some()
        && source.direction == target.direction
        && source.suffixless == target.suffixless
    {
        return Some(StreetRelation::Suffix);
    }
    None
}

fn is_inferred_unit_target_prefix(prefix: &str) -> bool {
    matches!(prefix, "ste" | "unit" | "apt")
}

fn unit_synonym_rank(prefix: &str) -> Option<u8> {
    match prefix {
        "ste" => Some(0),
        "unit" => Some(1),
        "apt" => Some(2),
        "ofc" => Some(3),
        _ => None,
    }
}

fn ascii_tokens_with_spans(value: &str) -> Vec<(String, usize, usize)> {
    let mut tokens = Vec::new();
    let mut start = None;
    for (index, ch) in value.char_indices() {
        if ch.is_ascii_alphanumeric() {
            start.get_or_insert(index);
        } else if let Some(token_start) = start.take() {
            tokens.push((
                value[token_start..index].to_ascii_lowercase(),
                token_start,
                index,
            ));
        }
    }
    if let Some(token_start) = start {
        tokens.push((
            value[token_start..].to_ascii_lowercase(),
            token_start,
            value.len(),
        ));
    }
    tokens
}

fn removes_route_number(tokens: &[(String, usize, usize)], base_end: usize) -> bool {
    if base_end == 0 || base_end >= tokens.len() {
        return false;
    }
    let marker = tokens[base_end - 1].0.as_str();
    address_evidence_route_marker(marker)
        || (marker == "s" && base_end >= 2 && tokens[base_end - 2].0 == "u")
        || (matches!(marker, "road" | "rd")
            && base_end >= 2
            && matches!(
                tokens[base_end - 2].0.as_str(),
                "county" | "state" | "market" | "country"
            ))
        || (matches!(marker, "no" | "number")
            && base_end >= 2
            && address_evidence_route_marker(&tokens[base_end - 2].0))
        || (marker == "loop"
            && (base_end == 2
                || (base_end >= 2
                    && (address_evidence_token_is_directional(&tokens[base_end - 2].0)
                        || matches!(tokens[base_end - 2].0.as_str(), "business" | "state")))))
}

fn is_dash_char(ch: char) -> bool {
    matches!(
        ch,
        '-' | '\u{2010}'
            | '\u{2011}'
            | '\u{2012}'
            | '\u{2013}'
            | '\u{2014}'
            | '\u{2015}'
            | '\u{2212}'
            | '\u{fe58}'
            | '\u{fe63}'
            | '\u{ff0d}'
    )
}

fn is_matcher_space_char(ch: char) -> bool {
    ch.is_ascii_whitespace()
        || matches!(
            ch,
            '\u{000b}'
                | '\u{00a0}'
                | '\u{202f}'
                | '\u{2009}'
                | '\u{200a}'
                | '\u{2007}'
                | '\u{2006}'
                | '\u{2005}'
                | '\u{2004}'
                | '\u{2003}'
                | '\u{2002}'
                | '\u{2001}'
                | '\u{2000}'
                | '\u{2008}'
                | '\u{1680}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{0085}'
        )
}

fn join_two_unit_tokens(first_tok: &str, second_tok: &str, gap: &str) -> Option<String> {
    if !gap.is_empty() && gap.chars().all(is_matcher_space_char) {
        if first_tok.bytes().all(|b| b.is_ascii_digit())
            && second_tok.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        return Some(format!("{first_tok}{second_tok}"));
    }
    let mut trimmed = gap.trim_matches(is_matcher_space_char).chars();
    if trimmed.next().is_some_and(is_dash_char) && trimmed.next().is_none() {
        return Some(format!("{first_tok}-{second_tok}"));
    }
    None
}

fn has_compound_tail_sep(gap: &str) -> bool {
    gap.chars()
        .any(|ch| matches!(ch, '&' | '/' | '+') || is_dash_char(ch))
}

fn canonical_for(row: &ArchiveRow, first: &str, second: &str) -> CanonicalAddress {
    canonicalize_address(
        Some(first),
        Some(second),
        row.raw.city.as_deref(),
        row.raw.state.as_deref(),
        row.raw.postal.as_deref(),
        row.raw.country.as_deref(),
    )
}

fn fold_matcher_diacritics(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        let mapped = match ch {
            'À' | 'Á' | 'Â' | 'Ã' | 'Ä' | 'Å' | 'à' | 'á' | 'â' | 'ã' | 'ä' | 'å' => {
                'a'
            }
            'Ç' | 'ç' => 'c',
            'È' | 'É' | 'Ê' | 'Ë' | 'è' | 'é' | 'ê' | 'ë' => 'e',
            'Ì' | 'Í' | 'Î' | 'Ï' | 'ì' | 'í' | 'î' | 'ï' => 'i',
            'Ñ' | 'ñ' => 'n',
            'Ò' | 'Ó' | 'Ô' | 'Õ' | 'Ö' | 'ò' | 'ó' | 'ô' | 'õ' | 'ö' => 'o',
            'Ù' | 'Ú' | 'Û' | 'Ü' | 'ù' | 'ú' | 'û' | 'ü' => 'u',
            'Ý' | 'ý' | 'ÿ' => 'y',
            other => other,
        };
        out.push(mapped);
    }
    out
}

fn is_valid_folded_unit_slice(value: &str) -> bool {
    value
        .chars()
        .all(|ch| ch.is_ascii() || is_dash_char(ch) || is_matcher_space_char(ch))
}

pub(super) struct BareUnitCandidate {
    base: String,
    bare_value: String,
    base_features: AddressEvidenceFeatures,
}

pub(super) fn extract_bare_unit_candidates(source: &ArchiveRow) -> Vec<BareUnitCandidate> {
    if !source
        .raw
        .second
        .as_deref()
        .unwrap_or("")
        .trim_matches(' ')
        .is_empty()
        || !source.features.unit.is_empty()
    {
        return Vec::new();
    }
    let raw_first = source.raw.first.as_deref().unwrap_or("");
    let first = fold_matcher_diacritics(raw_first);
    let tokens = ascii_tokens_with_spans(&first);
    let mut candidates = Vec::with_capacity(2);
    for tail_size in 1..=2 {
        let Some(base_end) = tokens.len().checked_sub(tail_size) else {
            break;
        };
        if base_end < 2 {
            continue;
        }
        let tail = &tokens[base_end..];
        if tail.iter().any(|(token, _, _)| {
            address_evidence_token_is_directional(token) || address_evidence_token_is_suffix(token)
        }) || removes_route_number(&tokens, base_end)
        {
            continue;
        }
        let gap_before = &first[tokens[base_end - 1].2..tokens[base_end].1];
        if has_compound_tail_sep(gap_before) {
            continue;
        }
        if !is_valid_folded_unit_slice(&first[tokens[base_end - 1].2..]) {
            continue;
        }
        let bare_value = if tail_size == 1 {
            tail[0].0.clone()
        } else {
            let gap_between = &first[tail[0].2..tail[1].1];
            let Some(joined) = join_two_unit_tokens(&tail[0].0, &tail[1].0, gap_between) else {
                continue;
            };
            joined
        };
        let base = first[..tokens[base_end].1]
            .trim_end_matches([' ', ','])
            .to_owned();
        if is_guarded_route_matcher_prefix(&base) {
            continue;
        }
        let base_features = address_evidence_features(Some(&base), None);
        candidates.push(BareUnitCandidate {
            base,
            bare_value,
            base_features,
        });
    }
    candidates
}

pub(super) fn bare_unit_match_with_candidates(
    source: &ArchiveRow,
    target: &ArchiveRow,
    candidates: &[BareUnitCandidate],
) -> Option<PairMatch> {
    if candidates.is_empty()
        || target.features.unit.is_empty()
        || address_evidence_is_pmb(&source.features.unit)
        || address_evidence_is_pmb(&target.features.unit)
    {
        return None;
    }
    let (prefix, _) = address_evidence_unit_parts(&target.features.unit)?;
    if !is_inferred_unit_target_prefix(prefix) {
        return None;
    }
    for candidate in candidates {
        let Some(relation) = street_relation(
            &candidate.base_features,
            Some(&candidate.base),
            &target.features,
        ) else {
            continue;
        };
        let alternate_second = format!("{prefix} {}", candidate.bare_value);
        let alternate = canonical_for(source, &candidate.base, &alternate_second);
        if alternate.unit_norm != target.features.unit {
            continue;
        }
        if relation == StreetRelation::Same
            && alternate.address_key.as_deref() != target.key.as_deref()
        {
            continue;
        }
        return Some(PairMatch {
            npi: 0,
            source: 0,
            target: 0,
            rule: "candidate_confirmed_bare_unit",
            effective_first: candidate.base.clone(),
            relation,
            priority: 10,
        });
    }
    None
}

fn bare_unit_match(source: &ArchiveRow, target: &ArchiveRow) -> Option<PairMatch> {
    if !source
        .raw
        .second
        .as_deref()
        .unwrap_or("")
        .trim_matches(' ')
        .is_empty()
        || !source.features.unit.is_empty()
        || target.features.unit.is_empty()
    {
        return None;
    }
    let candidates = extract_bare_unit_candidates(source);
    bare_unit_match_with_candidates(source, target, &candidates)
}

fn punctuation_repair(value: &str) -> Option<String> {
    let mut output = String::with_capacity(value.len());
    let mut cursor = 0usize;
    let mut changed = false;
    let bytes = value.as_bytes();
    while cursor < bytes.len() {
        let ch = value[cursor..].chars().next().expect("valid UTF-8 cursor");
        if !ch.is_ascii_alphanumeric() {
            output.push(ch);
            cursor += ch.len_utf8();
            continue;
        }
        let start = cursor;
        while cursor < bytes.len() && bytes[cursor].is_ascii_alphanumeric() {
            cursor += 1;
        }
        output.push_str(&value[start..cursor]);
        let mut separator = cursor;
        while let Some(ws) = value[separator..].chars().next() {
            if !is_matcher_space_char(ws) {
                break;
            }
            separator += ws.len_utf8();
        }
        if address_evidence_unit_prefix(&value[start..cursor]).is_some()
            && separator < bytes.len()
            && bytes[separator] == b':'
        {
            separator += 1;
            while let Some(ws) = value[separator..].chars().next() {
                if !is_matcher_space_char(ws) {
                    break;
                }
                separator += ws.len_utf8();
            }
            output.push(' ');
            cursor = separator;
            changed = true;
        }
    }
    changed.then_some(output)
}

fn punctuation_match(source: &ArchiveRow, target: &ArchiveRow) -> Option<PairMatch> {
    if !source.features.unit.is_empty() || !source.has_colon {
        return None;
    }
    let first = punctuation_repair(source.raw.first.as_deref().unwrap_or(""));
    let second = punctuation_repair(source.raw.second.as_deref().unwrap_or(""));
    if first.is_none() && second.is_none() {
        return None;
    }
    let first = first.unwrap_or_else(|| source.raw.first.clone().unwrap_or_default());
    let second = second.unwrap_or_else(|| source.raw.second.clone().unwrap_or_default());
    let alternate = canonical_for(source, &first, &second);
    if alternate.unit_norm.is_empty()
        || alternate.unit_norm != target.features.unit
        || alternate.address_key.as_deref() != target.key.as_deref()
    {
        return None;
    }
    Some(PairMatch {
        npi: 0,
        source: 0,
        target: 0,
        rule: "unit_designator_punctuation",
        effective_first: first,
        relation: StreetRelation::Same,
        priority: 20,
    })
}

fn spaced_unit_match(source: &ArchiveRow, target: &ArchiveRow) -> Option<PairMatch> {
    if !source.features.unit.is_empty()
        || target.features.unit.is_empty()
        || address_evidence_is_pmb(&source.features.unit)
        || address_evidence_is_pmb(&target.features.unit)
        || source
            .raw
            .second
            .as_deref()
            .unwrap_or("")
            .trim_matches(' ')
            .is_empty()
    {
        return None;
    }
    let first = source.raw.first.as_deref().unwrap_or("");
    if is_guarded_route_matcher_prefix(first) {
        return None;
    }
    let raw_second = source.raw.second.as_deref().unwrap_or("");
    let second = fold_matcher_diacritics(raw_second);
    if !is_valid_folded_unit_slice(&second)
        || second.bytes().any(|b| matches!(b, b'&' | b'/' | b','))
    {
        return None;
    }
    let relation = street_relation(&source.marker_features, Some(first), &target.features)?;
    let (target_prefix, _) = address_evidence_unit_parts(&target.features.unit)?;
    if !is_inferred_unit_target_prefix(target_prefix) {
        return None;
    }
    let tokens = ascii_tokens_with_spans(&second);
    if !(1..=2).contains(&tokens.len())
        || tokens.iter().any(|(token, _, _)| {
            address_evidence_token_is_directional(token) || address_evidence_token_is_suffix(token)
        })
    {
        return None;
    }
    let bare_value = if tokens.len() == 1 {
        tokens[0].0.clone()
    } else {
        let gap = &second[tokens[0].2..tokens[1].1];
        join_two_unit_tokens(&tokens[0].0, &tokens[1].0, gap)?
    };
    let alternate_second = format!("{target_prefix} {bare_value}");
    if canonical_for(source, first, &alternate_second).unit_norm != target.features.unit {
        return None;
    }
    Some(PairMatch {
        npi: 0,
        source: 0,
        target: 0,
        rule: "candidate_confirmed_spaced_unit",
        effective_first: first.to_string(),
        relation,
        priority: 30,
    })
}

pub(super) fn match_pair(source: &ArchiveRow, target: &ArchiveRow) -> Option<PairMatch> {
    match_pair_with_bare(source, target, None)
}

pub(super) fn match_pair_with_bare(
    source: &ArchiveRow,
    target: &ArchiveRow,
    bare_candidates: Option<&[BareUnitCandidate]>,
) -> Option<PairMatch> {
    if source.raw_geo.is_none() || source.raw_geo != target.raw_geo {
        return None;
    }
    if address_evidence_is_pmb(&source.features.unit)
        || address_evidence_is_pmb(&target.features.unit)
    {
        return None;
    }
    let bare = match bare_candidates {
        Some(candidates) => bare_unit_match_with_candidates(source, target, candidates),
        None => bare_unit_match(source, target),
    };
    if let Some(matched) = bare {
        return Some(matched);
    }
    if let Some(matched) = punctuation_match(source, target) {
        return Some(matched);
    }
    if let Some(matched) = spaced_unit_match(source, target) {
        return Some(matched);
    }
    let relation = street_relation(
        &source.features,
        source.raw.first.as_deref(),
        &target.features,
    )?;
    if relation == StreetRelation::Same
        && !source.features.unit.is_empty()
        && !target.features.unit.is_empty()
        && source.features.unit != target.features.unit
        && let Some((src_prefix, src_val)) = address_evidence_unit_parts(&source.features.unit)
        && let Some((tgt_prefix, tgt_val)) = address_evidence_unit_parts(&target.features.unit)
        && src_val == tgt_val
        && let Some(src_rank) = unit_synonym_rank(src_prefix)
        && let Some(tgt_rank) = unit_synonym_rank(tgt_prefix)
        && src_rank > tgt_rank
    {
        return Some(PairMatch {
            npi: 0,
            source: 0,
            target: 0,
            rule: "unit_designator_synonym",
            effective_first: source.raw.first.clone().unwrap_or_default(),
            relation,
            priority: 35,
        });
    }
    if source.features.unit == target.features.unit
        && source.features.suffix.is_none()
        && target.features.suffix.is_some()
        && relation == StreetRelation::Suffix
    {
        return Some(PairMatch {
            npi: 0,
            source: 0,
            target: 0,
            rule: "terminal_suffix_omission",
            effective_first: source.raw.first.clone().unwrap_or_default(),
            relation,
            priority: 50,
        });
    }
    if source.features.unit == target.features.unit && relation == StreetRelation::MissingDirection
    {
        return Some(PairMatch {
            npi: 0,
            source: 0,
            target: 0,
            rule: "missing_directional",
            effective_first: source.raw.first.clone().unwrap_or_default(),
            relation,
            priority: 45,
        });
    }
    (source.features.unit == target.features.unit
        && source.features.direction.is_some()
        && source.features.direction == target.features.direction
        && relation == StreetRelation::Direction)
        .then(|| PairMatch {
            npi: 0,
            source: 0,
            target: 0,
            rule: "direction_relocation",
            effective_first: source.raw.first.clone().unwrap_or_default(),
            relation,
            priority: 40,
        })
}
