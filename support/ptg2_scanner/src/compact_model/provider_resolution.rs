use super::ProviderEntry;
use super::ProviderEntryView;
use super::ProviderGroupDefinitionConflicts;
use super::ProviderRefKey;
use crate::ProviderSourceLocator;
use ptg2_scanner::dedupe::ProviderIdentifierQuarantine;
use ptg2_scanner::dedupe::SharedDedupe;
use ptg2_scanner::hashing::checksum_i64_list;
use ptg2_scanner::hashing::make_checksum;
use ptg2_scanner::hashing::xxh3_63;
use ptg2_scanner::normalize::canonical_text_list;
use ptg2_scanner::normalize::normalize_tin_type;
use ptg2_scanner::normalize::normalize_tin_value;
use ptg2_scanner::normalize::strict_npi_partition;
use ptg2_scanner::normalize::strict_npi_partition_allow_empty_tin_only;
use ptg2_scanner::normalize::StrictNpiList;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io;

pub(crate) fn provider_group_hash(
    tin: &Value,
    npi: &[i64],
    quarantined_npi: &[i64],
    quarantined_npi_text: &[String],
) -> i64 {
    let mut payload = vec![
        json!("provider_group"),
        json!(normalize_tin_type(tin.get("type"))),
        json!(normalize_tin_value(tin.get("value"))),
        json!(npi),
    ];
    if !quarantined_npi.is_empty() {
        let mut distinct_quarantined_npi = quarantined_npi.to_vec();
        distinct_quarantined_npi.sort_unstable();
        distinct_quarantined_npi.dedup();
        payload.push(json!({
            "quarantined_npi": distinct_quarantined_npi,
            "contract": "provider_group_quarantined_npi_v1",
        }));
    }
    if !quarantined_npi_text.is_empty() {
        let mut distinct_quarantined_npi_text = quarantined_npi_text.to_vec();
        distinct_quarantined_npi_text.sort_unstable();
        distinct_quarantined_npi_text.dedup();
        payload.push(json!({
            "quarantined_npi_text": distinct_quarantined_npi_text,
            "contract": "provider_group_quarantined_npi_text_v1",
        }));
    }
    make_checksum(payload)
}

pub(crate) fn validate_optional_string_value(
    value: Option<&Value>,
    field_name: &str,
) -> io::Result<()> {
    if value.is_none() || matches!(value, Some(Value::String(_) | Value::Null)) {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{field_name} must be a JSON string or null"),
    ))
}

fn validate_provider_group(
    group: &Value,
    allow_empty_npi_tin_only: bool,
) -> io::Result<StrictNpiList> {
    let group = group.as_object().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider_groups elements must be JSON objects",
        )
    })?;
    let npi_partition = if allow_empty_npi_tin_only {
        strict_npi_partition_allow_empty_tin_only(group.get("npi"))?
    } else {
        strict_npi_partition(group.get("npi"))?
    };
    if allow_empty_npi_tin_only {
        return Ok(npi_partition);
    }
    let tin = group.get("tin").and_then(Value::as_object).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider group tin must be a JSON object",
        )
    })?;
    for field_name in ["type", "value"] {
        match tin.get(field_name) {
            Some(Value::String(value)) if !value.trim().is_empty() => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("provider group tin.{field_name} must be a non-empty JSON string"),
                ));
            }
        }
    }
    validate_optional_string_value(tin.get("business_name"), "provider group tin.business_name")?;
    Ok(npi_partition)
}

fn provider_reference_network_names(provider_ref: &Value) -> io::Result<Vec<String>> {
    match provider_ref.get("network_name") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(value)) => Ok(vec![value.clone()]),
        Some(Value::Array(values)) if values.iter().all(Value::is_string) => Ok(values
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()),
        Some(Value::Array(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider reference network_name elements must be strings",
        )),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider reference network_name must be a string, an array of strings, or null",
        )),
    }
}

pub(crate) fn provider_group_payload_canonical_json(
    provider_group_hash: i64,
    tin_type: &str,
    tin_value: &str,
    npi: &[i64],
    quarantined_npi: &[i64],
    quarantined_npi_text: &[String],
) -> String {
    let tin_type_json = serde_json::to_string(tin_type).unwrap_or_else(|_| "\"\"".to_string());
    let tin_value_json = serde_json::to_string(tin_value).unwrap_or_else(|_| "\"\"".to_string());
    let npi_json = serde_json::to_string(npi).unwrap_or_else(|_| "[]".to_string());
    if quarantined_npi.is_empty() && quarantined_npi_text.is_empty() {
        format!(
            "{{\"npi\":{npi_json},\"provider_group_hash\":{provider_group_hash},\"tin_type\":{tin_type_json},\"tin_value\":{tin_value_json}}}"
        )
    } else {
        let mut distinct_quarantined_npi = quarantined_npi.to_vec();
        distinct_quarantined_npi.sort_unstable();
        distinct_quarantined_npi.dedup();
        let quarantined_json =
            serde_json::to_string(&distinct_quarantined_npi).unwrap_or_else(|_| "[]".to_string());
        if quarantined_npi_text.is_empty() {
            return format!(
                "{{\"npi\":{npi_json},\"provider_group_hash\":{provider_group_hash},\"quarantined_npi\":{quarantined_json},\"tin_type\":{tin_type_json},\"tin_value\":{tin_value_json}}}"
            );
        }
        let mut distinct_quarantined_npi_text = quarantined_npi_text.to_vec();
        distinct_quarantined_npi_text.sort_unstable();
        distinct_quarantined_npi_text.dedup();
        let quarantined_text_json = serde_json::to_string(&distinct_quarantined_npi_text)
            .expect("provider identifier strings serialize");
        format!(
            "{{\"npi\":{npi_json},\"provider_group_hash\":{provider_group_hash},\"quarantined_npi\":{quarantined_json},\"quarantined_npi_text\":{quarantined_text_json},\"tin_type\":{tin_type_json},\"tin_value\":{tin_value_json}}}"
        )
    }
}

pub(crate) fn provider_set_checksum_from_group_payloads(
    mut group_payload_jsons: Vec<String>,
) -> i64 {
    group_payload_jsons.sort_unstable();
    let mut payload = String::from("[\"provider_set\",[");
    for (idx, item) in group_payload_jsons.iter().enumerate() {
        if idx > 0 {
            payload.push(',');
        }
        payload.push_str(item);
    }
    payload.push_str("]]");
    xxh3_63(payload.as_bytes()) as i64
}

pub(crate) fn build_provider_entry_audited(
    provider_ref: &Value,
    allow_empty_npi_tin_only: bool,
) -> io::Result<(ProviderEntry, u64)> {
    let network_names = canonical_text_list(provider_reference_network_names(provider_ref)?, false);
    let groups = provider_ref
        .get("provider_groups")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider_groups must be an array",
            )
        })?;
    if groups.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider_groups must contain at least one provider group",
        ));
    }
    let build_provider_set_payload = groups.len() > 1;
    let mut group_payload_jsons: Vec<String> = Vec::new();
    let mut group_hashes: Vec<i64> = Vec::new();
    let mut group_scopes: Vec<(String, String)> = Vec::new();
    let mut provider_npis: Vec<i64> = Vec::new();
    let mut quarantined_npis: Vec<i64> = Vec::new();
    let mut quarantined_npi_texts: Vec<String> = Vec::new();
    let mut empty_npi_tin_only_normalization_count = 0u64;
    for group in groups {
        let npi_partition = validate_provider_group(group, allow_empty_npi_tin_only)?;
        if npi_partition.empty_array_normalized {
            empty_npi_tin_only_normalization_count = empty_npi_tin_only_normalization_count
                .checked_add(1)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "empty NPI TIN-only normalization count overflow",
                    )
                })?;
        }
        let tin = group.get("tin").unwrap_or(&Value::Null);
        let npi = npi_partition.valid;
        let quarantined_npi = npi_partition.quarantined;
        let quarantined_npi_text = npi_partition.quarantined_text;
        let tin_type = normalize_tin_type(tin.get("type"));
        let tin_value = normalize_tin_value(tin.get("value"));
        group_scopes.push((tin_type.clone(), tin_value.clone()));
        let group_hash = provider_group_hash(tin, &npi, &quarantined_npi, &quarantined_npi_text);
        group_hashes.push(group_hash);
        provider_npis.extend(npi.iter().copied());
        quarantined_npis.extend(quarantined_npi.iter().copied());
        quarantined_npi_texts.extend(quarantined_npi_text.iter().cloned());
        if build_provider_set_payload {
            group_payload_jsons.push(provider_group_payload_canonical_json(
                group_hash,
                &tin_type,
                &tin_value,
                &npi,
                &quarantined_npi,
                &quarantined_npi_text,
            ));
        }
    }
    group_hashes.sort_unstable();
    group_hashes.dedup();
    group_hashes.shrink_to_fit();
    provider_npis.sort_unstable();
    provider_npis.dedup();
    provider_npis.shrink_to_fit();
    quarantined_npis.sort_unstable();
    quarantined_npis.shrink_to_fit();
    quarantined_npi_texts.sort_unstable();
    quarantined_npi_texts.shrink_to_fit();
    group_scopes.sort_unstable();
    group_scopes.dedup();
    let provider_group_scope_hash = make_checksum(vec![
        json!("provider_group_scope"),
        json!(&network_names),
        json!(group_scopes),
    ]);
    let entry_hash = if build_provider_set_payload {
        provider_set_checksum_from_group_payloads(group_payload_jsons)
    } else {
        group_hashes[0]
    };
    Ok((
        ProviderEntry {
            entry_hash,
            provider_group_scope_hash,
            provider_count: i64::try_from(provider_npis.len()).unwrap_or(i64::MAX),
            provider_group_hashes: group_hashes,
            npi: provider_npis,
            quarantined_npi: quarantined_npis,
            quarantined_npi_text: quarantined_npi_texts,
            network_names,
            source_locators: Vec::new(),
        },
        empty_npi_tin_only_normalization_count,
    ))
}

#[cfg(test)]
pub(crate) fn build_provider_entry(provider_ref: &Value) -> io::Result<ProviderEntry> {
    build_provider_entry_audited(provider_ref, false).map(|(entry, _normalization_count)| entry)
}

pub(crate) fn provider_ref_key(value: &Value) -> io::Result<ProviderRefKey> {
    let Value::Number(number) = value else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider_group_id must be a JSON integer",
        ));
    };
    ProviderRefKey::from_number(number.clone(), "provider_group_id")
}

#[cfg(test)]
pub(crate) fn provider_ref_definition(
    value: &Value,
) -> io::Result<(ProviderRefKey, ProviderEntry)> {
    provider_ref_definition_audited(value, false)
        .map(|(key, entry, _normalization_count)| (key, entry))
}

pub(crate) fn provider_ref_definition_audited(
    value: &Value,
    allow_empty_npi_tin_only: bool,
) -> io::Result<(ProviderRefKey, ProviderEntry, u64)> {
    let key_value = value.get("provider_group_id").ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider reference is missing provider_group_id",
        )
    })?;
    let (entry, normalization_count) =
        build_provider_entry_audited(value, allow_empty_npi_tin_only)?;
    Ok((provider_ref_key(key_value)?, entry, normalization_count))
}

pub(crate) fn provider_identifier_quarantine_payload(
    provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
    inline_quarantine: ProviderIdentifierQuarantine,
    provider_group_conflicts: &ProviderGroupDefinitionConflicts,
    raw_source_sha256: &[u8; 32],
) -> io::Result<Value> {
    let mut quarantine = inline_quarantine;
    for entry in provider_map.values() {
        quarantine.record(&entry.quarantined_npi)?;
        quarantine.record_text(&entry.quarantined_npi_text)?;
    }
    for definitions in provider_group_conflicts.definitions_by_key.values() {
        for entry in definitions.values() {
            quarantine.record(&entry.quarantined_npi)?;
            quarantine.record_text(&entry.quarantined_npi_text)?;
        }
    }
    quarantine.payload_with_provider_group_conflicts(
        &provider_group_conflicts.payload(raw_source_sha256)?,
    )
}

pub(crate) fn record_and_clear_provider_identifier_quarantine(
    provider_map: &mut HashMap<ProviderRefKey, ProviderEntry>,
    dedupe: &SharedDedupe,
) -> io::Result<()> {
    for entry in provider_map.values_mut() {
        let quarantined_npi = std::mem::take(&mut entry.quarantined_npi);
        let quarantined_npi_text = std::mem::take(&mut entry.quarantined_npi_text);
        dedupe.record_quarantined_provider_identifiers(&quarantined_npi)?;
        dedupe.record_quarantined_provider_identifier_texts(&quarantined_npi_text)?;
    }
    Ok(())
}

pub(crate) fn empty_npi_tin_only_normalization_payload(occurrence_count: u64) -> Value {
    const HASH_DOMAIN: &[u8] = b"PTG2_V4_EMPTY_NPI_TIN_ONLY_NORMALIZATION_V1\0";
    let mut digest = Sha256::new();
    digest.update(HASH_DOMAIN);
    digest.update(occurrence_count.to_be_bytes());
    let digest = digest.finalize();
    let mut sha256 = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        write!(&mut sha256, "{byte:02x}").expect("writing to a String cannot fail");
    }
    json!({
        "contract": "ptg2_v4_empty_npi_tin_only_normalization_v1",
        "source_shape": "empty_array",
        "canonical_equivalent": "zero_marker",
        "occurrence_count": occurrence_count,
        "emitted_npi_edge_count": 0,
        "sha256": sha256,
    })
}

pub(crate) fn scanner_summary_with_v4_empty_npi_audit(
    mut summary: Value,
    factor_mode: bool,
    occurrence_count: u64,
) -> Value {
    if factor_mode {
        summary
            .as_object_mut()
            .expect("scanner summary must be a JSON object")
            .insert(
                "empty_npi_tin_only_normalization".to_string(),
                empty_npi_tin_only_normalization_payload(occurrence_count),
            );
    }
    summary
}

#[cfg(test)]
pub(crate) fn insert_provider_definition(
    provider_map: &mut HashMap<ProviderRefKey, ProviderEntry>,
    key: ProviderRefKey,
    entry: ProviderEntry,
) -> io::Result<()> {
    if let Some(existing) = provider_map.get(&key).cloned() {
        if existing == entry {
            return Ok(());
        }
        if existing.provider_group_scope_hash != entry.provider_group_scope_hash {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("conflicting provider_group_id definition: {key}"),
            ));
        }
        provider_map.insert(key, combine_provider_entries(existing, entry));
        return Ok(());
    }
    provider_map.insert(key, entry);
    Ok(())
}

#[cfg(test)]
pub(crate) fn validate_preloaded_provider_definition(
    provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
    key: &ProviderRefKey,
    entry: &ProviderEntry,
) -> io::Result<()> {
    match provider_map.get(key) {
        Some(preloaded) if preloaded == entry => Ok(()),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("provider_group_id definition changed after preflight: {key}"),
        )),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("provider_group_id definition appeared after preflight: {key}"),
        )),
    }
}

pub(crate) fn provider_set_from_ref_keys(
    provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
    refs: &[ProviderRefKey],
) -> io::Result<Option<ProviderEntry>> {
    let mut entry_hashes: HashSet<i64> = HashSet::new();
    let mut group_hashes: HashSet<i64> = HashSet::new();
    let mut provider_npis: HashSet<i64> = HashSet::new();
    let mut quarantined_npis: Vec<i64> = Vec::new();
    let mut quarantined_npi_texts: Vec<String> = Vec::new();
    let mut network_names: HashSet<String> = HashSet::new();
    for key in refs {
        let entry = provider_map.get(key).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unresolved provider reference: {key}"),
            )
        })?;
        entry_hashes.insert(entry.entry_hash);
        for group_hash in &entry.provider_group_hashes {
            group_hashes.insert(*group_hash);
        }
        for npi in &entry.npi {
            provider_npis.insert(*npi);
        }
        quarantined_npis.extend(entry.quarantined_npi.iter().copied());
        quarantined_npi_texts.extend(entry.quarantined_npi_text.iter().cloned());
        network_names.extend(entry.network_names.iter().cloned());
    }
    if entry_hashes.is_empty() {
        return Ok(None);
    }
    let mut sorted_entry_hashes: Vec<i64> = entry_hashes.into_iter().collect();
    sorted_entry_hashes.sort_unstable();
    let mut sorted_group_hashes: Vec<i64> = group_hashes.into_iter().collect();
    sorted_group_hashes.sort_unstable();
    let mut sorted_provider_npis: Vec<i64> = provider_npis.into_iter().collect();
    sorted_provider_npis.sort_unstable();
    quarantined_npis.sort_unstable();
    quarantined_npi_texts.sort_unstable();
    let mut sorted_network_names: Vec<String> = network_names.into_iter().collect();
    sorted_network_names.sort_unstable();
    let provider_count = i64::try_from(sorted_provider_npis.len()).unwrap_or(i64::MAX);
    let entry_hash = if sorted_entry_hashes.len() == 1 {
        sorted_entry_hashes[0]
    } else {
        checksum_i64_list("provider_rate_provider_set", &sorted_entry_hashes)
    };
    Ok(Some(ProviderEntry {
        entry_hash,
        provider_group_scope_hash: 0,
        provider_count,
        provider_group_hashes: sorted_group_hashes,
        npi: sorted_provider_npis,
        quarantined_npi: quarantined_npis,
        quarantined_npi_text: quarantined_npi_texts,
        network_names: sorted_network_names,
        source_locators: Vec::new(),
    }))
}

pub(crate) fn combine_provider_entries(
    first: ProviderEntry,
    second: ProviderEntry,
) -> ProviderEntry {
    let mut scope_hashes = vec![
        first.provider_group_scope_hash,
        second.provider_group_scope_hash,
    ];
    scope_hashes.sort_unstable();
    scope_hashes.dedup();
    let provider_group_scope_hash = if scope_hashes.len() == 1 {
        scope_hashes[0]
    } else {
        checksum_i64_list("provider_group_scope_set", &scope_hashes)
    };
    let mut group_hashes: Vec<i64> = first
        .provider_group_hashes
        .into_iter()
        .chain(second.provider_group_hashes)
        .collect();
    group_hashes.sort_unstable();
    group_hashes.dedup();
    let mut provider_npis: Vec<i64> = first.npi.into_iter().chain(second.npi).collect();
    provider_npis.sort_unstable();
    provider_npis.dedup();
    let mut quarantined_npis: Vec<i64> = first
        .quarantined_npi
        .into_iter()
        .chain(second.quarantined_npi)
        .collect();
    quarantined_npis.sort_unstable();
    let mut quarantined_npi_texts: Vec<String> = first
        .quarantined_npi_text
        .into_iter()
        .chain(second.quarantined_npi_text)
        .collect();
    quarantined_npi_texts.sort_unstable();
    let mut network_names: Vec<String> = first
        .network_names
        .into_iter()
        .chain(second.network_names)
        .collect();
    network_names.sort_unstable();
    network_names.dedup();
    let mut source_locators: Vec<ProviderSourceLocator> = first
        .source_locators
        .into_iter()
        .chain(second.source_locators)
        .collect();
    source_locators.sort_unstable_by_key(|locator| (locator.shard, locator.offset, locator.length));
    source_locators.dedup();
    let provider_count = i64::try_from(provider_npis.len()).unwrap_or(i64::MAX);
    let entry_hash = if group_hashes.len() == 1 {
        group_hashes[0]
    } else {
        checksum_i64_list("provider_rate_provider_set_groups", &group_hashes)
    };
    ProviderEntry {
        entry_hash,
        provider_group_scope_hash,
        provider_count,
        provider_group_hashes: group_hashes,
        npi: provider_npis,
        quarantined_npi: quarantined_npis,
        quarantined_npi_text: quarantined_npi_texts,
        network_names,
        source_locators,
    }
}

pub(crate) fn provider_entry_view_from_ref_keys<'a>(
    provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    refs: &[ProviderRefKey],
) -> io::Result<Option<ProviderEntryView<'a>>> {
    if refs.is_empty() {
        return Ok(None);
    }
    if refs.len() == 1 {
        let key = &refs[0];
        let entry = provider_map.get(key).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unresolved provider reference: {key}"),
            )
        })?;
        return Ok(Some(ProviderEntryView::Borrowed(entry)));
    }
    Ok(provider_set_from_ref_keys(provider_map, refs)?.map(ProviderEntryView::Owned))
}
