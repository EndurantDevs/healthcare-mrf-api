fn street_has_house_number(features: &AddressEvidenceFeatures, source_first_line: Option<&str>) -> bool {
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

fn unit_synonym_rank(prefix: &str) -> Option<u8> {
    match prefix {
        "ste" => Some(0),
        "unit" => Some(1),
        "apt" => Some(2),
        "ofc" => Some(3),
        "rm" => Some(4),
        _ => None,
    }
}
fn ascii_tokens_with_offsets(value: &str) -> Vec<(String, usize)> {
    let mut tokens = Vec::new();
    let mut start = None;
    for (index, ch) in value.char_indices() {
        if ch.is_ascii_alphanumeric() {
            start.get_or_insert(index);
        } else if let Some(token_start) = start.take() {
            tokens.push((value[token_start..index].to_ascii_lowercase(), token_start));
        }
    }
    if let Some(token_start) = start {
        tokens.push((value[token_start..].to_ascii_lowercase(), token_start));
    }
    tokens
}

fn has_explicit_unit(first: Option<&str>, second: Option<&str>) -> bool {
    for part in [first, second].into_iter().flatten() {
        if part.contains('#')
            || ascii_tokens_with_offsets(part)
                .iter()
                .any(|(token, _)| address_evidence_unit_prefix(token).is_some())
        {
            return true;
        }
    }
    false
}

fn removes_route_number(tokens: &[(String, usize)], base_end: usize) -> bool {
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

struct BareUnitCandidate<'a> {
    base: &'a str,
    bare_value: String,
    base_features: AddressEvidenceFeatures,
}

fn extract_bare_unit_candidates(source: &ArchiveRow) -> Vec<BareUnitCandidate<'_>> {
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
    let first = source.raw.first.as_deref().unwrap_or("");
    let tokens = ascii_tokens_with_offsets(first);
    let mut candidates = Vec::with_capacity(2);
    for tail_size in 1..=2 {
        let Some(base_end) = tokens.len().checked_sub(tail_size) else {
            break;
        };
        if base_end < 2 {
            continue;
        }
        let tail = &tokens[base_end..];
        if tail.iter().any(|(token, _)| {
            address_evidence_token_is_directional(token) || address_evidence_token_is_suffix(token)
        }) || removes_route_number(&tokens, base_end)
        {
            continue;
        }
        let bare_value = tail
            .iter()
            .map(|(token, _)| token.as_str())
            .collect::<String>();
        let base = first[..tokens[base_end].1].trim_end_matches([' ', ',']);
        let base_features = address_evidence_features(Some(base), None);
        candidates.push(BareUnitCandidate {
            base,
            bare_value,
            base_features,
        });
    }
    candidates
}

fn bare_unit_match_with_candidates(
    source: &ArchiveRow,
    target: &ArchiveRow,
    candidates: &[BareUnitCandidate<'_>],
) -> Option<PairMatch> {
    if candidates.is_empty() || target.features.unit.is_empty() || !target.explicit_unit {
        return None;
    }
    let (prefix, _) = address_evidence_unit_parts(&target.features.unit)?;
    let mut skipped_without_relation: Vec<&BareUnitCandidate<'_>> = Vec::new();
    for candidate in candidates {
        let Some(relation) = street_relation(
            &candidate.base_features,
            Some(candidate.base),
            &target.features,
        ) else {
            skipped_without_relation.push(candidate);
            continue;
        };
        for earlier in &skipped_without_relation {
            let earlier_second = format!("{prefix} {}", earlier.bare_value);
            if canonical_for(source, earlier.base, &earlier_second).unit_norm == target.features.unit
            {
                return None;
            }
        }
        let alternate_second = format!("{prefix} {}", candidate.bare_value);
        let alternate = canonical_for(source, candidate.base, &alternate_second);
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
            effective_first: candidate.base.to_string(),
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
        || !target.explicit_unit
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
        while separator < bytes.len() && bytes[separator].is_ascii_whitespace() {
            separator += 1;
        }
        if address_evidence_unit_prefix(&value[start..cursor]).is_some()
            && separator < bytes.len()
            && bytes[separator] == b':'
        {
            separator += 1;
            while separator < bytes.len() && bytes[separator].is_ascii_whitespace() {
                separator += 1;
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
        || source.raw.second.as_deref().unwrap_or("").trim().is_empty()
    {
        return None;
    }
    let first = source.raw.first.as_deref().unwrap_or("");
    let relation = street_relation(&source.marker_features, Some(first), &target.features)?;
    let (_, target_value) = address_evidence_unit_parts(&target.features.unit)?;
    let tokens = ascii_tokens_with_offsets(source.raw.second.as_deref().unwrap_or(""));
    if !(1..=2).contains(&tokens.len())
        || tokens.iter().any(|(token, _)| {
            address_evidence_token_is_directional(token) || address_evidence_token_is_suffix(token)
        })
        || tokens
            .iter()
            .map(|(token, _)| token.as_str())
            .collect::<String>()
            != target_value
    {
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

fn match_pair(source: &ArchiveRow, target: &ArchiveRow) -> Option<PairMatch> {
    match_pair_with_bare(source, target, None)
}

fn match_pair_with_bare(
    source: &ArchiveRow,
    target: &ArchiveRow,
    bare_candidates: Option<&[BareUnitCandidate<'_>]>,
) -> Option<PairMatch> {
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
    if source.features.unit == target.features.unit
        && relation == StreetRelation::MissingDirection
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
