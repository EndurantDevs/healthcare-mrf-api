use super::legacy_serving_identity;
use super::procedure_identity_payload;
use super::rate_network_names;
use super::strict_optional_source_metadata_text;
use super::CompactContext;
use super::GroupedPriceSet;
use crate::compact_model::build_provider_entry_audited;
use crate::compact_model::combine_provider_entries;
use crate::compact_model::provider_set_from_ref_keys;
use crate::compact_model::rate_price_set;
use crate::compact_model::ManifestGlobalIdCache;
use crate::compact_model::PriceSetLite;
use crate::compact_model::ProviderEntry;
use crate::compact_model::ProviderRefKey;
use crate::compact_model::RateLite;
use crate::compact_model::GROUP_NEGOTIATED_RATE_CHUNKS_ENV;
use crate::copy_sinks::CompactCopySink;
use crate::copy_sinks::DictionaryCopySinks;
use crate::copy_sinks::V3ServingCodeFields;
use crate::copy_sinks::V3ServingRunSink;
use crate::env_bool;
use crate::manifest_sidecars::prepare_v3_serving_code_once;
use crate::manifest_sidecars::write_v3_serving_output;
use crate::manifest_sidecars::ManifestSidecarCollector;
use crate::manifest_sidecars::V3ServingOutputRecord;
use crate::rate_wire::procedure_has_queryable_code;
use crate::v4_factor_cache::provider_set_scope_hash;
use ptg2_scanner::copy_format::CompactCopyRow;
use ptg2_scanner::dedupe::ProviderIdentifierQuarantine;
use ptg2_scanner::hashing::semantic_hash;
use ptg2_scanner::manifest::GlobalId128;
use ptg2_scanner::normalize::normalize_catalog_code;
use ptg2_scanner::normalize::normalize_code;
use ptg2_scanner::normalize::normalize_code_system;
use ptg2_scanner::output::emit_json_record;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io;
use std::io::Write;

#[cfg(test)]
type ParsedCompactRate = (PriceSetLite, i64, Vec<i64>, Vec<i64>, i64, Vec<String>);

#[cfg(test)]
pub(crate) struct LocalCompactOutputs<'a, W: Write> {
    pub(crate) writer: &'a mut W,
    pub(crate) compact_copy_writer: &'a mut Option<CompactCopySink>,
    pub(crate) manifest_serving_copy_writer: &'a mut Option<V3ServingRunSink>,
    pub(crate) dictionary_copy_sinks: &'a mut DictionaryCopySinks,
    pub(crate) manifest_sidecars: Option<&'a mut ManifestSidecarCollector>,
    pub(crate) record_price_forward_sidecar: bool,
    pub(crate) suppress_legacy_row_output: bool,
}

#[cfg(test)]
pub(crate) struct LocalCompactDedupe<'a> {
    pub(crate) price_code_sets: &'a mut HashSet<String>,
    pub(crate) price_atoms: &'a mut HashSet<GlobalId128>,
    pub(crate) price_sets: &'a mut HashSet<GlobalId128>,
    pub(crate) price_set_entries: &'a mut HashSet<(GlobalId128, GlobalId128)>,
    pub(crate) provider_sets: &'a mut HashSet<String>,
    pub(crate) provider_set_components: &'a mut HashSet<(String, i64)>,
    pub(crate) provider_set_entries: &'a mut HashSet<(String, i64)>,
    pub(crate) provider_entry_components: &'a mut HashSet<(i64, i64)>,
    pub(crate) procedures: &'a mut HashSet<String>,
    pub(crate) provider_group_members: &'a mut HashSet<(i64, i64)>,
    pub(crate) provider_identifier_quarantine: &'a mut ProviderIdentifierQuarantine,
}

#[cfg(test)]
pub(crate) struct CompactRateBatch<'a> {
    pub(crate) provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    pub(crate) manifest_global_id_cache: &'a mut ManifestGlobalIdCache,
    pub(crate) rates: &'a [RateLite],
    pub(crate) procedure_value: &'a Value,
    pub(crate) context: &'a CompactContext,
}

#[cfg(test)]
pub(crate) fn process_compact_rate_lites<W: Write>(
    outputs: &mut LocalCompactOutputs<'_, W>,
    dedupe: &mut LocalCompactDedupe<'_>,
    batch: &mut CompactRateBatch<'_>,
) -> io::Result<()> {
    let writer = &mut outputs.writer;
    let compact_copy_writer = &mut outputs.compact_copy_writer;
    let manifest_serving_copy_writer = &mut outputs.manifest_serving_copy_writer;
    let dictionary_copy_sinks = &mut outputs.dictionary_copy_sinks;
    let provider_map = batch.provider_map;
    let manifest_global_id_cache = &mut batch.manifest_global_id_cache;
    let rates = batch.rates;
    let procedure_value = batch.procedure_value;
    let context = batch.context;
    if rates.is_empty() {
        return Ok(());
    }
    let procedure = procedure_value.as_object().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "procedure must be a JSON object",
        )
    })?;
    if !procedure_has_queryable_code(procedure) {
        return Ok(());
    }
    let reported_code_system = normalize_code_system(procedure_value.get("billing_code_type"));
    let reported_code = normalize_catalog_code(
        procedure_value.get("billing_code"),
        reported_code_system.as_deref(),
    );
    let billing_code = reported_code.clone().unwrap_or_default();
    let billing_code_type = reported_code_system.clone().unwrap_or_default();
    let negotiation_arrangement = normalize_code(procedure_value.get("negotiation_arrangement"));
    let billing_code_type_version =
        strict_optional_source_metadata_text(procedure_value, "billing_code_type_version")?;
    let procedure_name = strict_optional_source_metadata_text(procedure_value, "name")?;
    let procedure_description =
        strict_optional_source_metadata_text(procedure_value, "description")?;
    let v3_serving_code_fields = V3ServingCodeFields {
        reported_code_system: reported_code_system.as_deref(),
        reported_code: reported_code.as_deref(),
        negotiation_arrangement: negotiation_arrangement.as_deref(),
        billing_code_type_version: billing_code_type_version.as_deref(),
        procedure_name: procedure_name.as_deref(),
        procedure_description: procedure_description.as_deref(),
    };
    let mut prepared_v3_serving_code = None;
    let procedure_payload = procedure_identity_payload(procedure_value);
    let procedure_hash = semantic_hash("procedure", procedure_payload.clone());
    if dedupe.procedures.insert(procedure_hash.clone())
        && !dictionary_copy_sinks.write_procedure(
            &procedure_hash,
            procedure_value,
            &procedure_payload,
        )?
        && !outputs.suppress_legacy_row_output
    {
        emit_json_record(
            writer,
            "procedure",
            &json!({
                "procedure_hash": procedure_hash,
                "hash_prefix": &procedure_hash[..procedure_hash.len().min(16)],
                "billing_code_type": procedure_value.get("billing_code_type").cloned().unwrap_or(Value::Null),
                "billing_code_type_version": procedure_value.get("billing_code_type_version").cloned().unwrap_or(Value::Null),
                "billing_code": procedure_value.get("billing_code").cloned().unwrap_or(Value::Null),
                "name": procedure_value.get("name").cloned().unwrap_or(Value::Null),
                "description": procedure_value.get("description").cloned().unwrap_or(Value::Null),
                "canonical_payload": procedure_payload.clone(),
            }),
        )?;
    }

    let mut parsed_rates: Vec<ParsedCompactRate> = Vec::new();
    for rate in rates {
        let provider_entry = if !rate.provider_groups.is_empty() {
            let provider_ref = json!({"provider_groups": rate.provider_groups});
            dictionary_copy_sinks
                .write_provider_group_members(&provider_ref, dedupe.provider_group_members)?;
            let inline_entry = build_provider_entry_audited(&provider_ref, false)
                .map(|(entry, _normalization_count)| entry)?;
            dedupe
                .provider_identifier_quarantine
                .record(&inline_entry.quarantined_npi)?;
            dedupe
                .provider_identifier_quarantine
                .record_text(&inline_entry.quarantined_npi_text)?;
            if rate.provider_refs.is_empty() {
                inline_entry
            } else {
                let Some(referenced_entry) =
                    provider_set_from_ref_keys(provider_map, &rate.provider_refs)?
                else {
                    continue;
                };
                combine_provider_entries(referenced_entry, inline_entry)
            }
        } else {
            match provider_set_from_ref_keys(provider_map, &rate.provider_refs)? {
                Some(entry) => entry,
                None => continue,
            }
        };
        let Some(price_set) = rate_price_set(rate) else {
            continue;
        };
        let network_names = rate_network_names(rate, &provider_entry.network_names, context);
        parsed_rates.push((
            price_set.into_owned(),
            provider_entry.entry_hash,
            provider_entry.provider_group_hashes,
            provider_entry.npi,
            provider_entry.provider_count,
            network_names,
        ));
    }

    if env_bool(GROUP_NEGOTIATED_RATE_CHUNKS_ENV, false) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{GROUP_NEGOTIATED_RATE_CHUNKS_ENV} must be false for strict V3 exact source multiplicity"
            ),
        ));
    }
    let grouped: Vec<GroupedPriceSet> = parsed_rates
        .into_iter()
        .map(
            |(
                price_set,
                provider_entry_hash,
                mut provider_group_hashes,
                provider_npis,
                provider_count,
                network_names,
            )| {
                provider_group_hashes.sort_unstable();
                provider_group_hashes.dedup();
                let mut provider_entry_hashes = HashSet::new();
                provider_entry_hashes.insert(provider_entry_hash);
                let provider_group_hashes_set = provider_group_hashes
                    .iter()
                    .copied()
                    .collect::<HashSet<_>>();
                let provider_npis = provider_npis
                    .into_iter()
                    .filter(|npi| *npi > 0)
                    .collect::<HashSet<_>>();
                let mut provider_entry_components = BTreeMap::new();
                provider_entry_components.insert(provider_entry_hash, provider_group_hashes);
                GroupedPriceSet {
                    price_set,
                    provider_entry_hashes,
                    provider_group_hashes: provider_group_hashes_set,
                    provider_npis,
                    provider_count,
                    network_names: network_names.into_iter().collect(),
                    provider_entry_components,
                }
            },
        )
        .collect();

    dictionary_copy_sinks.write_manifest_code_count(
        &context.plan_id,
        reported_code_system.as_deref(),
        reported_code.as_deref(),
        grouped.len(),
    )?;

    for group in grouped {
        let mut sorted_provider_entry_hashes: Vec<i64> =
            group.provider_entry_hashes.into_iter().collect();
        sorted_provider_entry_hashes.sort_unstable();
        let mut sorted_provider_hashes: Vec<i64> =
            group.provider_group_hashes.into_iter().collect();
        sorted_provider_hashes.sort_unstable();
        let mut sorted_provider_npis: Vec<i64> = group.provider_npis.into_iter().collect();
        sorted_provider_npis.sort_unstable();
        let mut network_names: Vec<String> = group.network_names.into_iter().collect();
        network_names.sort_unstable();
        let provider_set_hash = provider_set_scope_hash(&sorted_provider_hashes, &network_names);
        let provider_count = if sorted_provider_npis.is_empty() {
            group.provider_count
        } else {
            i64::try_from(sorted_provider_npis.len()).unwrap_or(i64::MAX)
        };
        let provider_set_global_id = manifest_global_id_cache.provider_set_id(
            &provider_set_hash,
            &sorted_provider_hashes,
            &network_names,
        );
        let legacy_price_set_id =
            (!outputs.suppress_legacy_row_output).then(|| group.price_set.global_id.to_hex());
        let legacy_identity = legacy_serving_identity(
            outputs.suppress_legacy_row_output,
            context,
            &procedure_hash,
            &provider_set_hash,
            legacy_price_set_id.as_deref().unwrap_or_default(),
            &billing_code,
        );
        if dedupe.price_sets.insert(group.price_set.global_id) {
            if outputs.record_price_forward_sidecar {
                let sidecars = outputs.manifest_sidecars.as_deref_mut().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "price-forward sidecar output requires a manifest sidecar collector",
                    )
                })?;
                sidecars.record_price_set(&group.price_set)?;
            }
            dictionary_copy_sinks.write_price_atoms(
                &group.price_set.atoms,
                dedupe.price_code_sets,
                dedupe.price_atoms,
            )?;
            dictionary_copy_sinks.write_manifest_price_set_atoms(&group.price_set)?;
            dictionary_copy_sinks.write_manifest_price_set_summary(&group.price_set)?;
            dictionary_copy_sinks.write_price_set_entries(
                group.price_set.global_id,
                &group.price_set.atom_ids,
                dedupe.price_set_entries,
            )?;
        }
        if dedupe.provider_sets.insert(provider_set_hash.clone()) {
            let provider_set_global_id_128 = provider_set_global_id.to_hex();
            dictionary_copy_sinks.write_manifest_provider_set_dictionary(
                &provider_set_global_id_128,
                provider_count,
                &network_names,
            )?;
            if let Some(sidecars) = outputs.manifest_sidecars.as_deref_mut() {
                for (component_hash, component_groups) in &group.provider_entry_components {
                    sidecars.record_provider_component(*component_hash, component_groups)?;
                }
                sidecars.record_provider_set(
                    provider_set_global_id,
                    &sorted_provider_hashes,
                    &sorted_provider_entry_hashes,
                    &sorted_provider_npis,
                )?;
            }
            if !dictionary_copy_sinks.write_provider_set(
                &provider_set_hash,
                provider_count,
                &sorted_provider_hashes,
            )? && !outputs.suppress_legacy_row_output
            {
                emit_json_record(
                    writer,
                    "provider_set",
                    &json!({
                        "provider_set_hash": provider_set_hash,
                        "hash_prefix": &provider_set_hash[..provider_set_hash.len().min(16)],
                        "provider_count": provider_count,
                        "npi": Value::Null,
                        "tin_type": "set",
                        "tin_value": Value::Null,
                        "canonical_payload": {
                            "provider_group_hashes": sorted_provider_hashes,
                            "provider_group_count": sorted_provider_hashes.len(),
                            "provider_count": provider_count,
                            "provider_count_mode": "exact_npi_union",
                            "npi_inline": false,
                            "tin_type": "set",
                            "tin_value": Value::Null,
                        },
                    }),
                )?;
            }
            dictionary_copy_sinks.write_provider_set_entries(
                &provider_set_hash,
                &sorted_provider_entry_hashes,
                dedupe.provider_set_entries,
            )?;
            dictionary_copy_sinks.write_provider_set_components(
                &provider_set_hash,
                &sorted_provider_hashes,
                dedupe.provider_set_components,
            )?;
            for provider_entry_hash in &sorted_provider_entry_hashes {
                let components = group
                    .provider_entry_components
                    .get(provider_entry_hash)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                dictionary_copy_sinks.write_provider_entry_components(
                    *provider_entry_hash,
                    components,
                    dedupe.provider_entry_components,
                )?;
            }
        }
        if let Some(legacy_identity) = legacy_identity {
            let price_set_hash = legacy_price_set_id.as_deref().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "legacy serving identity is missing its price-set key",
                )
            })?;
            if let Some(copy_writer) = compact_copy_writer.as_mut() {
                copy_writer.write_row(&CompactCopyRow {
                    serving_rate_id: &legacy_identity.serving_rate_id,
                    snapshot_id: &context.snapshot_id,
                    plan_id: &context.plan_id,
                    procedure_hash: &procedure_hash,
                    procedure_code: None,
                    reported_code_system: reported_code_system.as_deref(),
                    reported_code: reported_code.as_deref(),
                    provider_set_hash: &provider_set_hash,
                    provider_count,
                    price_set_hash,
                    source_trace_set_hash: &context.source_trace_set_hash,
                    network_names: &network_names,
                })?;
            } else {
                emit_json_record(
                    writer,
                    "serving_rate_compact",
                    &json!({
                        "serving_rate_id": legacy_identity.serving_rate_id,
                        "snapshot_id": context.snapshot_id.clone(),
                        "plan_id": context.plan_id.clone(),
                        "plan_month_id": context.plan_month_id.clone(),
                        "procedure_hash": procedure_hash,
                        "procedure_code": Value::Null,
                        "reported_code_system": reported_code_system.clone(),
                        "reported_code": reported_code.clone(),
                        "billing_code": billing_code,
                        "billing_code_type": billing_code_type,
                        "rate_pack_hash": legacy_identity.rate_pack_hash,
                        "provider_set_hash": provider_set_hash,
                        "provider_count": provider_count,
                        "price_set_hash": price_set_hash,
                        "source_trace_set_hash": context.source_trace_set_hash.clone(),
                        "network_names": network_names,
                        "confidence_code": context.confidence_code.clone(),
                    }),
                )?;
            }
        }
        if let Some(copy_writer) = manifest_serving_copy_writer.as_mut() {
            let code = prepare_v3_serving_code_once(
                copy_writer,
                &mut prepared_v3_serving_code,
                v3_serving_code_fields,
            )?;
            write_v3_serving_output(
                copy_writer,
                V3ServingOutputRecord {
                    code,
                    provider_set_id: provider_set_global_id,
                    provider_count,
                    price_set_id: group.price_set.global_id,
                },
            )?;
        }
    }
    Ok(())
}
