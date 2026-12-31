use super::capture_emitted_source_rate_occurrences;
use super::legacy_serving_identity;
use super::mark_source_rate_unqueryable;
use super::procedure_identity_payload;
use super::provider_entry_view_for_worker_rate;
use super::rate_network_names;
use super::record_skipped_inline_provider_quarantine;
use super::resolve_worker_provider;
use super::strict_optional_source_metadata_text;
use super::EmittedSourceRateWitnessInput;
use super::GroupedPriceSet;
use super::SharedCompactState;
use super::SourceRateWitnessInput;
use super::SourceWitnessPopulationDelta;
use crate::compact_model::lock_manifest_sidecars;
use crate::compact_model::rate_price_set;
use crate::compact_model::to_io_error;
use crate::compact_model::RateLite;
use crate::copy_sinks::V3ServingCodeFields;
use crate::manifest_sidecars::prepare_v3_serving_code_once;
use crate::manifest_sidecars::write_v3_serving_output;
use crate::manifest_sidecars::V3ServingOutputRecord;
use crate::rate_wire::procedure_has_queryable_code;
use crate::v4_factor_cache::provider_set_scope_hash;
use crate::v4_factor_cache::CachedProviderSetScope;
use ptg2_scanner::copy_format::CompactCopyRow;
use ptg2_scanner::hashing::semantic_hash;
use ptg2_scanner::manifest::GlobalId128;
use ptg2_scanner::normalize::normalize_catalog_code;
use ptg2_scanner::normalize::normalize_code;
use ptg2_scanner::normalize::normalize_code_system;
use ptg2_scanner::output::emit_json_record;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::io;
use std::io::Write;

pub(crate) fn process_compact_rate_lites_worker_inner<W: Write>(
    state: &mut SharedCompactState<'_, W>,
    rates: &[RateLite],
    procedure_value: &Value,
    group_negotiated_rate_chunks: bool,
    source_inputs: Option<&[SourceRateWitnessInput<'_>]>,
) -> io::Result<()> {
    if group_negotiated_rate_chunks {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "strict V3 negotiated-rate grouping would lose exact source multiplicity",
        ));
    }
    if source_inputs.is_some_and(|inputs| inputs.len() != rates.len()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "source witness evidence is not aligned with parsed rates",
        ));
    }
    if source_inputs.is_some() && state.manifest_serving_copy_writer.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "source witness evidence requires the strict V3 serving writer",
        ));
    }
    let source_procedure = source_inputs
        .map(|_| {
            procedure_value.as_object().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "source witness procedure must be a JSON object",
                )
            })
        })
        .transpose()?;
    let source_procedure_json = source_inputs
        .map(|_| serde_json::to_vec(procedure_value).map_err(to_io_error))
        .transpose()?;
    let writer = &mut state.writer;
    let compact_copy_writer = &mut state.compact_copy_writer;
    let manifest_serving_copy_writer = &mut state.manifest_serving_copy_writer;
    let dictionary_copy_sinks = &mut state.dictionary_copy_sinks;
    let manifest_sidecars = state.manifest_sidecars.as_ref();
    let provider_map = state.provider_map;
    let dedupe = state.dedupe;
    let provider_set_scope_cache = &mut state.provider_set_scope_cache;
    let manifest_global_id_cache = &mut state.manifest_global_id_cache;
    let context = state.context;
    if rates.is_empty() {
        return Ok(());
    }
    let procedure = procedure_value.as_object().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "procedure must be a JSON object",
        )
    })?;
    let mut source_witness_population = SourceWitnessPopulationDelta::default();
    if !procedure_has_queryable_code(procedure) {
        for rate in rates {
            record_skipped_inline_provider_quarantine(
                rate,
                dedupe,
                provider_set_scope_cache.v4_factor_mode(),
            )?;
        }
        if let Some(source_inputs) = source_inputs {
            for _source_input in source_inputs {
                mark_source_rate_unqueryable(&mut source_witness_population)?;
            }
        }
        source_witness_population.flush(&context.source_witness)?;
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
    if dedupe.insert_procedure(&procedure_hash)
        && !dictionary_copy_sinks.write_procedure(
            &procedure_hash,
            procedure_value,
            &procedure_payload,
        )?
        && !state.suppress_legacy_row_output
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

    if !group_negotiated_rate_chunks {
        let mut code_count_rows = 0usize;
        for (rate_index, rate) in rates.iter().enumerate() {
            if let Some(semantic_progress) = provider_set_scope_cache
                .v4_factors
                .shared
                .semantic_progress
                .as_ref()
            {
                semantic_progress.record_negotiated_rate_transform_started();
            }
            let source_input = source_inputs.map(|inputs| inputs[rate_index]);
            if let Some(unresolved_reference) = rate
                .provider_refs
                .iter()
                .find(|provider_reference| !provider_map.contains_key(*provider_reference))
            {
                if source_input.is_some() {
                    record_skipped_inline_provider_quarantine(
                        rate,
                        dedupe,
                        provider_set_scope_cache.v4_factor_mode(),
                    )?;
                    mark_source_rate_unqueryable(&mut source_witness_population)?;
                    continue;
                }
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unresolved provider reference: {unresolved_reference}"),
                ));
            }
            let Some(provider_resolution) = resolve_worker_provider(
                provider_map,
                rate,
                dictionary_copy_sinks,
                dedupe,
                provider_set_scope_cache,
                context,
            )?
            else {
                if source_input.is_some() {
                    mark_source_rate_unqueryable(&mut source_witness_population)?;
                }
                continue;
            };
            let Some(price_set) = rate_price_set(rate) else {
                if source_input.is_some() {
                    mark_source_rate_unqueryable(&mut source_witness_population)?;
                }
                continue;
            };
            let sorted_provider_entry_hashes = provider_resolution.component_hashes();
            let sorted_provider_hashes = provider_resolution.provider_group_hashes();
            let sorted_provider_npis = provider_resolution.provider_npis();
            let provider_count = provider_resolution.provider_count();
            let provider_set_scope = if let Some(entry) = provider_resolution.factor_entry() {
                CachedProviderSetScope {
                    provider_set_hash: &entry.provider_set_hash,
                    provider_set_global_id: entry.provider_set_global_id,
                    network_names: &entry.network_names,
                }
            } else {
                provider_set_scope_cache.resolve(
                    provider_resolution
                        .legacy_entry()
                        .expect("legacy provider resolution has an entry"),
                    rate,
                    context,
                )
            };
            let provider_set_hash = provider_set_scope.provider_set_hash;
            let provider_set_global_id = provider_set_scope.provider_set_global_id;
            let network_names = provider_set_scope.network_names;
            let legacy_price_set_id =
                (!state.suppress_legacy_row_output).then(|| price_set.global_id.to_hex());
            let legacy_identity = legacy_serving_identity(
                state.suppress_legacy_row_output,
                context,
                &procedure_hash,
                provider_set_hash,
                legacy_price_set_id.as_deref().unwrap_or_default(),
                &billing_code,
            );
            if state
                .worker_dedupe_cache
                .insert_price_set(dedupe, price_set.global_id)
            {
                if state.record_price_forward_sidecar {
                    let sidecars = manifest_sidecars.ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "price-forward sidecar output requires a manifest sidecar collector",
                        )
                    })?;
                    lock_manifest_sidecars(sidecars)?.record_price_set(price_set.as_ref())?;
                }
                dictionary_copy_sinks.write_price_atoms_shared(
                    &price_set.atoms,
                    dedupe,
                    state.worker_dedupe_cache,
                )?;
                dictionary_copy_sinks.write_manifest_price_set_atoms(price_set.as_ref())?;
                dictionary_copy_sinks.write_manifest_price_set_summary(price_set.as_ref())?;
                dictionary_copy_sinks.write_price_set_entries_shared(
                    price_set.global_id,
                    &price_set.atom_ids,
                    dedupe,
                )?;
            }
            if state
                .worker_dedupe_cache
                .insert_provider_set(dedupe, provider_set_global_id)
            {
                let provider_set_global_id_128 = provider_set_global_id.to_hex();
                dictionary_copy_sinks.write_manifest_provider_set_dictionary(
                    &provider_set_global_id_128,
                    provider_count,
                    network_names,
                )?;
                if let Some(sidecars) = manifest_sidecars {
                    let mut sidecars = lock_manifest_sidecars(sidecars)?;
                    if provider_resolution.is_v4_factor() {
                        if let Some((component_hash, component_groups)) =
                            provider_resolution.inline_component()
                        {
                            sidecars.record_provider_component(component_hash, component_groups)?;
                        }
                        sidecars.record_provider_set(
                            provider_set_global_id,
                            &[],
                            sorted_provider_entry_hashes,
                            &[],
                        )?;
                    } else {
                        if rate.provider_refs.len() != 1 || !rate.provider_groups.is_empty() {
                            sidecars.record_provider_component(
                                sorted_provider_entry_hashes[0],
                                sorted_provider_hashes,
                            )?;
                        }
                        sidecars.record_provider_set(
                            provider_set_global_id,
                            sorted_provider_hashes,
                            sorted_provider_entry_hashes,
                            sorted_provider_npis,
                        )?;
                    }
                }
                if !provider_resolution.is_v4_factor() {
                    if !dictionary_copy_sinks.write_provider_set(
                        provider_set_hash,
                        provider_count,
                        sorted_provider_hashes,
                    )? && !state.suppress_legacy_row_output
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
                    dictionary_copy_sinks.write_provider_set_entries_shared(
                        provider_set_hash,
                        sorted_provider_entry_hashes,
                        dedupe,
                    )?;
                    dictionary_copy_sinks.write_provider_set_components_shared(
                        provider_set_hash,
                        sorted_provider_hashes,
                        dedupe,
                    )?;
                    dictionary_copy_sinks.write_provider_entry_components_shared(
                        sorted_provider_entry_hashes[0],
                        sorted_provider_hashes,
                        dedupe,
                    )?;
                }
            }
            let unique_for_legacy = match legacy_identity {
                Some(legacy_identity) => {
                    let price_set_hash = legacy_price_set_id.as_deref().ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "legacy serving identity is missing its price-set key",
                        )
                    })?;
                    let unique = dedupe
                        .insert_serving_rate(&legacy_identity.serving_rate_id)
                        .ok_or_else(|| {
                            io::Error::other(
                                "legacy serving-rate output requires serving-rate dedupe",
                            )
                        })?;
                    if unique {
                        if let Some(copy_writer) = compact_copy_writer.as_mut() {
                            copy_writer.write_row(&CompactCopyRow {
                                serving_rate_id: &legacy_identity.serving_rate_id,
                                snapshot_id: &context.snapshot_id,
                                plan_id: &context.plan_id,
                                procedure_hash: &procedure_hash,
                                procedure_code: None,
                                reported_code_system: reported_code_system.as_deref(),
                                reported_code: reported_code.as_deref(),
                                provider_set_hash,
                                provider_count,
                                price_set_hash,
                                source_trace_set_hash: &context.source_trace_set_hash,
                                network_names,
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
                    unique
                }
                None => false,
            };
            if let Some(copy_writer) = manifest_serving_copy_writer.as_mut() {
                code_count_rows += 1;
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
                        price_set_id: price_set.global_id,
                    },
                )?;
                if let Some(source_input) = source_input {
                    capture_emitted_source_rate_occurrences(EmittedSourceRateWitnessInput {
                        procedure: source_procedure.expect("source procedure validated above"),
                        rate,
                        inline_provider_groups: if provider_resolution.is_v4_factor() {
                            provider_resolution.inline_provider_groups()
                        } else {
                            &rate.provider_groups
                        },
                        emitted_provider_npis: provider_resolution.emitted_npis(),
                        emitted_price_count: price_set.atoms.len(),
                        provider_map,
                        context,
                        coordinate: source_input.coordinate,
                        procedure_json: source_procedure_json
                            .as_deref()
                            .expect("source procedure JSON created above"),
                        raw_rate: source_input.raw_rate,
                        population_delta: &mut source_witness_population,
                    })?;
                }
            } else if unique_for_legacy {
                code_count_rows += 1;
            }
        }
        dictionary_copy_sinks.write_manifest_code_count(
            &context.plan_id,
            reported_code_system.as_deref(),
            reported_code.as_deref(),
            code_count_rows,
        )?;
        source_witness_population.flush(&context.source_witness)?;
        return Ok(());
    }

    let mut by_price_set: BTreeMap<GlobalId128, GroupedPriceSet> = BTreeMap::new();
    for rate in rates {
        let Some(provider_entry) =
            provider_entry_view_for_worker_rate(provider_map, rate, dictionary_copy_sinks, dedupe)?
        else {
            continue;
        };
        let Some(price_set) = rate_price_set(rate) else {
            continue;
        };
        let provider_entry_hash = provider_entry.entry_hash();
        let group = by_price_set
            .entry(price_set.global_id)
            .or_insert_with(|| GroupedPriceSet {
                price_set: price_set.into_owned(),
                provider_entry_hashes: HashSet::new(),
                provider_group_hashes: HashSet::new(),
                provider_npis: HashSet::new(),
                provider_count: 0,
                network_names: HashSet::new(),
                provider_entry_components: BTreeMap::new(),
            });
        group.network_names.extend(rate_network_names(
            rate,
            provider_entry.network_names(),
            context,
        ));
        group
            .provider_group_hashes
            .extend(provider_entry.provider_group_hashes().iter().copied());
        group
            .provider_npis
            .extend(provider_entry.npi().iter().copied().filter(|npi| *npi > 0));
        if group.provider_entry_hashes.insert(provider_entry_hash) {
            group.provider_count += provider_entry.provider_count();
            group.provider_entry_components.insert(
                provider_entry_hash,
                provider_entry.provider_group_hashes().to_vec(),
            );
        }
    }
    let grouped: Vec<GroupedPriceSet> = by_price_set.into_values().collect();

    let mut code_count_rows = 0usize;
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
            (!state.suppress_legacy_row_output).then(|| group.price_set.global_id.to_hex());
        let legacy_identity = legacy_serving_identity(
            state.suppress_legacy_row_output,
            context,
            &procedure_hash,
            &provider_set_hash,
            legacy_price_set_id.as_deref().unwrap_or_default(),
            &billing_code,
        );
        if state
            .worker_dedupe_cache
            .insert_price_set(dedupe, group.price_set.global_id)
        {
            if state.record_price_forward_sidecar {
                let sidecars = manifest_sidecars.ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "price-forward sidecar output requires a manifest sidecar collector",
                    )
                })?;
                lock_manifest_sidecars(sidecars)?.record_price_set(&group.price_set)?;
            }
            dictionary_copy_sinks.write_price_atoms_shared(
                &group.price_set.atoms,
                dedupe,
                state.worker_dedupe_cache,
            )?;
            dictionary_copy_sinks.write_manifest_price_set_atoms(&group.price_set)?;
            dictionary_copy_sinks.write_manifest_price_set_summary(&group.price_set)?;
            dictionary_copy_sinks.write_price_set_entries_shared(
                group.price_set.global_id,
                &group.price_set.atom_ids,
                dedupe,
            )?;
        }
        if state
            .worker_dedupe_cache
            .insert_provider_set(dedupe, provider_set_global_id)
        {
            let provider_set_global_id_128 = provider_set_global_id.to_hex();
            dictionary_copy_sinks.write_manifest_provider_set_dictionary(
                &provider_set_global_id_128,
                provider_count,
                &network_names,
            )?;
            if let Some(sidecars) = manifest_sidecars {
                let mut sidecars = lock_manifest_sidecars(sidecars)?;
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
            )? && !state.suppress_legacy_row_output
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
            dictionary_copy_sinks.write_provider_set_entries_shared(
                &provider_set_hash,
                &sorted_provider_entry_hashes,
                dedupe,
            )?;
            dictionary_copy_sinks.write_provider_set_components_shared(
                &provider_set_hash,
                &sorted_provider_hashes,
                dedupe,
            )?;
            for provider_entry_hash in &sorted_provider_entry_hashes {
                let components = group
                    .provider_entry_components
                    .get(provider_entry_hash)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                dictionary_copy_sinks.write_provider_entry_components_shared(
                    *provider_entry_hash,
                    components,
                    dedupe,
                )?;
            }
        }
        let unique_for_legacy = match legacy_identity {
            Some(legacy_identity) => {
                let price_set_hash = legacy_price_set_id.as_deref().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "legacy serving identity is missing its price-set key",
                    )
                })?;
                let unique = dedupe
                    .insert_serving_rate(&legacy_identity.serving_rate_id)
                    .ok_or_else(|| {
                        io::Error::other("legacy serving-rate output requires serving-rate dedupe")
                    })?;
                if unique {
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
                unique
            }
            None => false,
        };
        if let Some(copy_writer) = manifest_serving_copy_writer.as_mut() {
            code_count_rows += 1;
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
        } else if unique_for_legacy {
            code_count_rows += 1;
        }
    }
    dictionary_copy_sinks.write_manifest_code_count(
        &context.plan_id,
        reported_code_system.as_deref(),
        reported_code.as_deref(),
        code_count_rows,
    )?;
    Ok(())
}
