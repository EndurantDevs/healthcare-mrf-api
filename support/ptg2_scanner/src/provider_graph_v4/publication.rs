use super::*;

pub(super) struct EmittedDictionaries {
    pub(super) group_copy_path: PathBuf,
    pub(super) component_copy_path: PathBuf,
    pub(super) npi_copy_path: PathBuf,
    pub(super) provider_set_audit_npi_copy_path: PathBuf,
    pub(super) provider_set_npi_prefix_override_copy_path: PathBuf,
    pub(super) provider_tax_identity_copy_path: PathBuf,
    pub(super) provider_group_tax_identity_copy_path: PathBuf,
    pub(super) pattern_copy_path: Option<PathBuf>,
}

pub(super) fn emit_dictionaries(
    output_directory: &Path,
    model: &GraphModel,
    tax_identity: &V4TaxIdentityModel,
    layout: ProviderGraphV4Layout,
    progress: &mut ProgressReporter<'_>,
    ownership: &mut OutputOwnership,
) -> ProviderGraphV4Result<EmittedDictionaries> {
    let group_path = output_directory.join("v4-provider-groups.copy");
    let mut groups = PgCopyFileWriter::create_tracked(&group_path, ownership)?;
    for (key, global) in model.group_globals.iter().enumerate() {
        groups.row(&[&(key as i32).to_be_bytes(), global])?;
    }
    groups.finish()?;
    let component_path = output_directory.join("v4-provider-components.copy");
    let mut components = PgCopyFileWriter::create_tracked(&component_path, ownership)?;
    for (key, global) in model.component_globals.iter().enumerate() {
        components.row(&[&(key as i32).to_be_bytes(), global])?;
    }
    components.finish()?;
    let npi_path = output_directory.join("v4-npi-scope.copy");
    let mut npis = PgCopyFileWriter::create_tracked(&npi_path, ownership)?;
    for (key, npi) in model.npis.iter().enumerate() {
        npis.row(&[&(key as i32).to_be_bytes(), &(*npi as i64).to_be_bytes()])?;
    }
    npis.finish()?;
    let provider_set_audit_npi_path = output_directory.join("v4-provider-set-audit-npi.copy");
    let mut provider_set_audit_npis =
        PgCopyFileWriter::create_tracked(&provider_set_audit_npi_path, ownership)?;
    for (provider_set_key, provider_group_key, npi) in &model.provider_set_audit_npis {
        provider_set_audit_npis.row(&[
            &(*provider_set_key as i32).to_be_bytes(),
            &(*provider_group_key as i32).to_be_bytes(),
            &(*npi as i64).to_be_bytes(),
        ])?;
    }
    provider_set_audit_npis.finish()?;
    let provider_set_npi_prefix_override_path =
        output_directory.join("v4-provider-set-npi-prefix-overrides.copy");
    let mut provider_set_npi_prefix_overrides =
        PgCopyFileWriter::create_tracked(&provider_set_npi_prefix_override_path, ownership)?;
    for (provider_set_key, member_count, member_digest) in
        &model.provider_set_npi_prefix_override_metadata
    {
        provider_set_npi_prefix_overrides.row(&[
            &(*provider_set_key as i32).to_be_bytes(),
            &(*member_count as i32).to_be_bytes(),
            member_digest,
        ])?;
    }
    provider_set_npi_prefix_overrides.finish()?;
    let provider_tax_identity_path = output_directory.join("v4-provider-tax-identities.copy");
    let mut provider_tax_identities =
        PgCopyFileWriter::create_tracked(&provider_tax_identity_path, ownership)?;
    let tax_row_total = tax_identity
        .tin_hmacs
        .len()
        .checked_add(tax_identity.group_rows.len())
        .ok_or(invalid(
            "V4 tax identity dictionary progress total overflows",
        ))? as u64;
    let mut tax_rows_done = 0u64;
    progress.periodic("emit_dictionaries", 0, tax_row_total, "tax_rows");
    for (tin_key, tin_hmac_sha256) in tax_identity.tin_hmacs.iter().enumerate() {
        provider_tax_identities.row(&[
            &(tin_key as i32).to_be_bytes(),
            &tin_hmac_sha256[..16],
            tin_hmac_sha256,
        ])?;
        tax_rows_done += 1;
        progress.periodic(
            "emit_dictionaries",
            tax_rows_done,
            tax_row_total,
            "tax_rows",
        );
    }
    provider_tax_identities.finish()?;
    let provider_group_tax_identity_path =
        output_directory.join("v4-provider-group-tax-identities.copy");
    let mut provider_group_tax_identities =
        PgCopyFileWriter::create_tracked(&provider_group_tax_identity_path, ownership)?;
    for (provider_group_global_id, state, tin_key, source_bitmap) in &tax_identity.group_rows {
        let tin_key_bytes = tin_key.map(|value| (value as i32).to_be_bytes());
        provider_group_tax_identities.row_nullable(&[
            Some(provider_group_global_id),
            Some(state.as_str().as_bytes()),
            tin_key_bytes.as_ref().map(|value| value.as_slice()),
            Some(source_bitmap),
        ])?;
        tax_rows_done += 1;
        progress.periodic(
            "emit_dictionaries",
            tax_rows_done,
            tax_row_total,
            "tax_rows",
        );
    }
    provider_group_tax_identities.finish()?;
    let pattern_path = if layout == ProviderGraphV4Layout::Pattern {
        let path = output_directory.join("v4-patterns.copy");
        let mut patterns = PgCopyFileWriter::create_tracked(&path, ownership)?;
        for (key, (digest, sets)) in model
            .pattern_digests
            .iter()
            .zip(&model.pattern_sets)
            .enumerate()
        {
            patterns.row(&[
                &(key as i32).to_be_bytes(),
                digest,
                &invalid_conversion(
                    i64::try_from(sets.len()),
                    "V4 pattern set count exceeds int64",
                )?
                .to_be_bytes(),
            ])?;
        }
        patterns.finish()?;
        Some(path)
    } else {
        None
    };
    Ok(EmittedDictionaries {
        group_copy_path: group_path,
        component_copy_path: component_path,
        npi_copy_path: npi_path,
        provider_set_audit_npi_copy_path: provider_set_audit_npi_path,
        provider_set_npi_prefix_override_copy_path: provider_set_npi_prefix_override_path,
        provider_tax_identity_copy_path: provider_tax_identity_path,
        provider_group_tax_identity_copy_path: provider_group_tax_identity_path,
        pattern_copy_path: pattern_path,
    })
}

/// Compile complete factor sidecars into one deterministic adaptive V4 graph.
pub fn compile_provider_graph_v4(
    shards: &[V4ProviderGraphShardDescriptor],
    provider_set_key_map_path: impl AsRef<Path>,
    output_directory: impl AsRef<Path>,
    options: ProviderGraphV4Options,
) -> ProviderGraphV4Result<ProviderGraphV4ConversionSummary> {
    compile_provider_graph_v4_with_inputs(
        shards,
        provider_set_key_map_path,
        output_directory,
        options,
        None,
        None,
    )
}

fn compile_provider_graph_v4_with_inputs(
    shards: &[V4ProviderGraphShardDescriptor],
    provider_set_key_map_path: impl AsRef<Path>,
    output_directory: impl AsRef<Path>,
    options: ProviderGraphV4Options,
    npi_scope: Option<&ProviderGraphV4NpiScopeInput>,
    inferred_taxonomy: Option<&ProviderGraphV4InferredTaxonomyInput>,
) -> ProviderGraphV4Result<ProviderGraphV4ConversionSummary> {
    let mut sink = stderr_progress_sink;
    compile_provider_graph_v4_with_progress(
        shards,
        provider_set_key_map_path,
        output_directory,
        options,
        npi_scope,
        inferred_taxonomy,
        &mut sink,
    )
}

pub(super) fn compile_provider_graph_v4_with_progress(
    shards: &[V4ProviderGraphShardDescriptor],
    provider_set_key_map_path: impl AsRef<Path>,
    output_directory: impl AsRef<Path>,
    options: ProviderGraphV4Options,
    npi_scope: Option<&ProviderGraphV4NpiScopeInput>,
    inferred_taxonomy: Option<&ProviderGraphV4InferredTaxonomyInput>,
    sink: &mut dyn FnMut(&V4ProgressEvent),
) -> ProviderGraphV4Result<ProviderGraphV4ConversionSummary> {
    options.validate()?;
    let taxonomy_inputs = match (npi_scope, inferred_taxonomy) {
        (Some(scope), Some(candidate_input)) => Some((scope, candidate_input)),
        (None, None) => None,
        _ => {
            return Err(invalid(
                "V4 NPI scope and inferred-taxonomy inputs must be supplied together",
            ));
        }
    };
    fs::create_dir_all(output_directory.as_ref())?;
    let output_directory = fs::canonicalize(output_directory.as_ref())?;
    for name in OUTPUT_NAMES {
        let path = output_directory.join(name);
        match fs::symlink_metadata(&path) {
            Ok(_) => {
                return Err(invalid(format!(
                    "V4 provider graph output already exists: {}",
                    path.display()
                )));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    let mut ownership = OutputOwnership::new(&output_directory);
    let mut progress = ProgressReporter::new(sink);
    let result = compile_provider_graph_v4_inner(
        shards,
        provider_set_key_map_path.as_ref(),
        &output_directory,
        &options,
        taxonomy_inputs,
        &mut progress,
        &mut ownership,
    );
    if result.is_ok() {
        ownership.commit();
    }
    result
}

fn compile_provider_graph_v4_inner(
    shards: &[V4ProviderGraphShardDescriptor],
    provider_set_key_map_path: &Path,
    output_directory: &Path,
    options: &ProviderGraphV4Options,
    taxonomy_inputs: Option<(
        &ProviderGraphV4NpiScopeInput,
        &ProviderGraphV4InferredTaxonomyInput,
    )>,
    progress: &mut ProgressReporter<'_>,
    ownership: &mut OutputOwnership,
) -> ProviderGraphV4Result<ProviderGraphV4ConversionSummary> {
    progress.emit("resource_admission", 0, 1, "stage", false);
    let mut resource_admission =
        resource_admission_preflight(shards, provider_set_key_map_path, options)?;
    progress.emit("resource_admission", 1, 1, "stage", false);
    let mut raw = load_raw_factors(shards, progress)?;
    let provider_sets = ProviderSetMap::read(provider_set_key_map_path)?;
    let mut model = build_graph_model(
        &mut raw,
        &provider_sets,
        progress,
        &mut resource_admission,
        options,
    )?;
    let inferred_taxonomy_model = match taxonomy_inputs {
        Some((scope, candidate_input)) => {
            validate_npi_scope_input(shards, scope, &model.npis)?;
            read_inferred_taxonomy_model(
                candidate_input,
                scope,
                model.npis.len(),
                &mut resource_admission,
            )?
        }
        None => V4InferredTaxonomyModel { rules: Vec::new() },
    };
    reserve_inferred_taxonomy_projection_memory(
        &model.npi_patterns,
        &inferred_taxonomy_model,
        options,
        &mut resource_admission,
    )?;
    let direct_inferred_taxonomy = inferred_taxonomy_projection(
        &model.npi_patterns,
        &inferred_taxonomy_model,
        ProviderGraphV4Layout::Direct,
        options,
    )?;
    let pattern_inferred_taxonomy = inferred_taxonomy_projection(
        &model.npi_patterns,
        &inferred_taxonomy_model,
        ProviderGraphV4Layout::Pattern,
        options,
    )?;
    let tax_identity = V4TaxIdentityModel::build(&raw.tax_identities, &model.group_globals)?;
    raw.tax_identities = V4TaxIdentityFactors::default();
    let tax_dictionary_projection_bytes = (tax_identity.tin_hmacs.len() as u64)
        .checked_mul(TAX_IDENTITY_DICTIONARY_ENTRY_UPPER_BOUND_BYTES)
        .ok_or(invalid(
            "resource_admission: tax identity projection byte count overflows",
        ))?;
    let tax_projection_bytes = (tax_identity.group_rows.len() as u64)
        .checked_mul(
            TAX_IDENTITY_GROUP_ENTRY_UPPER_BOUND_BYTES
                .saturating_add(tax_identity.source_bitmap_bytes as u64),
        )
        .and_then(|value| value.checked_add(tax_dictionary_projection_bytes))
        .ok_or(invalid(
            "resource_admission: tax identity projection byte count overflows",
        ))?;
    resource_admission.reconcile_tax_identity_projection(tax_projection_bytes)?;
    let mut observe = model.observe.clone();
    let sizes = compute_layout_sizes(
        &model,
        &tax_identity,
        &direct_inferred_taxonomy,
        &pattern_inferred_taxonomy,
        options,
    )?;
    let pattern_layout_component_fallback_eligible =
        record_pattern_fallback_diagnostics(&model, options, &mut observe);
    let pattern_layout_sparse_prefix_eligible = model.npi_prefix_sparse_eligible;
    let pattern_layout_serving_degree_eligible =
        pattern_layout_component_fallback_eligible && pattern_layout_sparse_prefix_eligible;
    let direct_layout_eligible =
        model.npi_prefix_complete_eligible && direct_inferred_taxonomy.eligible;
    let pattern_layout_eligible =
        pattern_layout_serving_degree_eligible && pattern_inferred_taxonomy.eligible;
    let selected_layout = choose_complete_layout(
        sizes.direct,
        direct_layout_eligible,
        sizes.pattern,
        pattern_layout_eligible,
        || {
            dual_ineligibility_summary(
                &model,
                &observe,
                &direct_inferred_taxonomy,
                &pattern_inferred_taxonomy,
                options,
            )
        },
    )?;
    select_npi_prefix_projection(&mut model, &mut observe, selected_layout)?;
    progress.emit("select_layout", 1, 1, "stage", false);

    let block_copy_path = output_directory.join("v4-graph-blocks.copy");
    let reference_manifest_path = output_directory.join("v4-graph-references.jsonl");
    let mut cas =
        CasBlockWriter::create_tracked(&block_copy_path, &reference_manifest_path, ownership)?;
    let mut selected_bitmaps = Vec::new();
    let selected_owner_count = [
        model.set_components.len(),
        model.component_groups.len(),
        model.npi_groups.len(),
        model.group_npis.len(),
        model.set_npi_prefix_overrides.len(),
    ]
    .into_iter()
    .chain(match selected_layout {
        ProviderGraphV4Layout::Direct => {
            vec![model.group_components.len(), model.set_components.len()]
        }
        ProviderGraphV4Layout::Pattern => vec![
            model.group_patterns.len(),
            model.pattern_groups.len(),
            model.pattern_sets.len(),
            model.set_patterns.len(),
            model.npi_patterns.len(),
        ],
    })
    .try_fold(0u64, |total, count| {
        total
            .checked_add(count as u64)
            .ok_or(invalid("V4 selected relation owner count overflows"))
    })?;
    let mut emission_progress =
        RelationEmissionProgress::new(selected_owner_count, &mut resource_admission, progress);
    let mut relation_summaries = vec![
        emit_relation_lists(
            &mut cas,
            RelationListSpec {
                relation: "set_components",
                owner_base: model.set_base,
                lists: &model.set_components,
            },
            options,
            &mut selected_bitmaps,
            &mut emission_progress,
            progress,
        )?,
        emit_relation_lists(
            &mut cas,
            RelationListSpec {
                relation: "component_groups",
                owner_base: 0,
                lists: &model.component_groups,
            },
            options,
            &mut selected_bitmaps,
            &mut emission_progress,
            progress,
        )?,
        emit_relation_lists(
            &mut cas,
            RelationListSpec {
                relation: "npi_groups_exact",
                owner_base: 0,
                lists: &model.npi_groups,
            },
            options,
            &mut selected_bitmaps,
            &mut emission_progress,
            progress,
        )?,
        emit_relation_lists(
            &mut cas,
            RelationListSpec {
                relation: "group_npis_exact",
                owner_base: 0,
                lists: &model.group_npis,
            },
            options,
            &mut selected_bitmaps,
            &mut emission_progress,
            progress,
        )?,
        emit_ordered_relation_lists(
            &mut cas,
            "set_npi_prefix_override",
            model.set_base,
            &model.set_npi_prefix_overrides,
            options,
            &mut emission_progress,
            progress,
        )?,
    ];
    relation_summaries.extend(match selected_layout {
        ProviderGraphV4Layout::Direct => emit_direct_relations(
            &mut cas,
            &model,
            options,
            &mut selected_bitmaps,
            &mut observe,
            &mut emission_progress,
            progress,
        )?,
        ProviderGraphV4Layout::Pattern => emit_pattern_relations(
            &mut cas,
            &model,
            options,
            &mut selected_bitmaps,
            &mut emission_progress,
            progress,
        )?,
    });
    if emission_progress.done != emission_progress.total {
        return Err(invalid("V4 selected relation owner progress is incomplete"));
    }
    selected_bitmaps.sort_by(|left, right| {
        left.relation
            .cmp(&right.relation)
            .then_with(|| left.owner_key.cmp(&right.owner_key))
    });
    // Bitmap fragments were streamed as part of their owner emission. This
    // terminal phase marker preserves monotonic dashboard phase ordering.
    progress.emit("emit_bitmaps", 1, 1, "stage", false);
    let heavy_bitmaps = selected_bitmaps;
    let selected_representation = match selected_layout {
        ProviderGraphV4Layout::Direct => "direct_v1",
        ProviderGraphV4Layout::Pattern => "pattern_v1",
    };
    let emitted_mapping_bytes = emitted_mapping_persistence_bytes(
        &relation_summaries,
        &heavy_bitmaps,
        selected_representation,
    )?;
    let selected_mapping = match selected_layout {
        ProviderGraphV4Layout::Direct => MappingPersistenceSizes {
            total_encoded_bytes: sizes.direct_mapping,
            map_payload_encoded_bytes: sizes.direct_map_payload,
            coordinate_count: sizes.direct_map_coordinate_count,
            pack_count: sizes.direct_map_pack_count,
            object_kind_count: sizes.direct_map_object_kind_count,
        },
        ProviderGraphV4Layout::Pattern => MappingPersistenceSizes {
            total_encoded_bytes: sizes.pattern_mapping,
            map_payload_encoded_bytes: sizes.pattern_map_payload,
            coordinate_count: sizes.pattern_map_coordinate_count,
            pack_count: sizes.pattern_map_pack_count,
            object_kind_count: sizes.pattern_map_object_kind_count,
        },
    };
    if emitted_mapping_bytes != selected_mapping {
        return Err(invalid(format!(
            "V4 selected packed-map plan differs from emitted coordinates: planned {selected_mapping:?}, emitted {emitted_mapping_bytes:?}"
        )));
    }
    let (block_count, block_copy_bytes) = cas.finish()?;
    let EmittedDictionaries {
        group_copy_path,
        component_copy_path,
        npi_copy_path,
        provider_set_audit_npi_copy_path,
        provider_set_npi_prefix_override_copy_path,
        provider_tax_identity_copy_path,
        provider_group_tax_identity_copy_path,
        pattern_copy_path,
    } = emit_dictionaries(
        output_directory,
        &model,
        &tax_identity,
        selected_layout,
        progress,
        ownership,
    )?;
    let inferred_taxonomy_copy_path = output_directory.join("v4-inferred-taxonomy-candidates.copy");
    let selected_inferred_taxonomy = match selected_layout {
        ProviderGraphV4Layout::Direct => &direct_inferred_taxonomy,
        ProviderGraphV4Layout::Pattern => &pattern_inferred_taxonomy,
    };
    emit_inferred_taxonomy_candidates(
        &inferred_taxonomy_copy_path,
        selected_inferred_taxonomy,
        ownership,
    )?;
    if fs::metadata(&inferred_taxonomy_copy_path)?.len() != selected_inferred_taxonomy.encoded_bytes
    {
        return Err(invalid(
            "V4 inferred-taxonomy planned bytes differ from emitted COPY",
        ));
    }
    let summary_path = output_directory.join("v4-summary.json");
    let input_digest: [u8; 32] = raw.input_digest.finalize().into();
    let mut database_output_bytes = block_copy_bytes;
    for path in [
        &group_copy_path,
        &component_copy_path,
        &npi_copy_path,
        &provider_set_audit_npi_copy_path,
        &provider_set_npi_prefix_override_copy_path,
        &provider_tax_identity_copy_path,
        &provider_group_tax_identity_copy_path,
    ] {
        database_output_bytes = database_output_bytes
            .checked_add(fs::metadata(path)?.len())
            .ok_or(invalid("V4 database output byte count overflows"))?;
    }
    if let Some(path) = pattern_copy_path.as_ref() {
        database_output_bytes = database_output_bytes
            .checked_add(fs::metadata(path)?.len())
            .ok_or(invalid("V4 database output byte count overflows"))?;
    }
    let selected_graph_bytes = match selected_layout {
        ProviderGraphV4Layout::Direct => sizes.direct_graph,
        ProviderGraphV4Layout::Pattern => sizes.pattern_graph,
    };
    if database_output_bytes != selected_graph_bytes {
        return Err(invalid(format!(
            "V4 selected bitmap plan differs from emitted graph output: planned {selected_graph_bytes}, emitted {database_output_bytes}"
        )));
    }
    let selected_encoded_bytes = match selected_layout {
        ProviderGraphV4Layout::Direct => sizes.direct,
        ProviderGraphV4Layout::Pattern => sizes.pattern,
    };
    let mut output_artifacts = vec![
        output_artifact("graph_blocks", &block_copy_path, block_count)?,
        output_artifact("graph_references", &reference_manifest_path, block_count)?,
        output_artifact(
            "provider_groups",
            &group_copy_path,
            model.group_globals.len() as u64,
        )?,
        output_artifact(
            "provider_components",
            &component_copy_path,
            model.component_globals.len() as u64,
        )?,
        output_artifact("npi_scope", &npi_copy_path, model.npis.len() as u64)?,
        output_artifact(
            "provider_set_audit_npi",
            &provider_set_audit_npi_copy_path,
            model.provider_set_audit_npis.len() as u64,
        )?,
        output_artifact(
            "provider_set_npi_prefix_overrides",
            &provider_set_npi_prefix_override_copy_path,
            model.provider_set_npi_prefix_override_metadata.len() as u64,
        )?,
        output_artifact(
            "provider_tax_identities",
            &provider_tax_identity_copy_path,
            tax_identity.tin_hmacs.len() as u64,
        )?,
        output_artifact(
            "provider_group_tax_identities",
            &provider_group_tax_identity_copy_path,
            tax_identity.group_rows.len() as u64,
        )?,
        output_artifact(
            "inferred_taxonomy_candidates",
            &inferred_taxonomy_copy_path,
            selected_inferred_taxonomy.rows.len() as u64,
        )?,
    ];
    if let Some(path) = pattern_copy_path.as_ref() {
        output_artifacts.push(output_artifact(
            "patterns",
            path,
            model.pattern_sets.len() as u64,
        )?);
    }
    let summary = ProviderGraphV4ConversionSummary {
        format: "ptg2_provider_graph_v4_factor_adaptive_v1".to_owned(),
        selected_layout,
        member_page_bytes: options.member_page_bytes as u64,
        locator_page_bytes: options.locator_page_bytes as u64,
        heavy_owner_member_threshold: options.heavy_owner_member_threshold as u64,
        heavy_bitmap_minimum_savings_bytes: options.heavy_bitmap_minimum_savings_bytes as u64,
        pattern_layout_serving_degree_eligible,
        pattern_layout_sparse_prefix_eligible,
        direct_layout_complete_prefix_eligible: model.npi_prefix_complete_eligible,
        pattern_sparse_prefix_owner_count: model.npi_prefix_sparse_owner_count,
        pattern_sparse_prefix_member_count: model.npi_prefix_sparse_member_count,
        pattern_sparse_prefix_raw_bytes: model.npi_prefix_sparse_raw_bytes,
        pattern_sparse_prefix_projection_encoded_bytes: model
            .npi_prefix_sparse_projection_encoded_bytes,
        max_set_patterns_per_set: options.max_set_patterns_per_set as u64,
        max_set_components_per_fallback_set: options.max_set_components_per_fallback_set as u64,
        max_online_group_keys_per_set: options.max_online_group_keys_per_set as u64,
        max_online_source_owners_per_set: options.max_online_source_owners_per_set as u64,
        max_online_source_members_per_set: options.max_online_source_members_per_set as u64,
        max_online_source_pages_per_set: options.max_online_source_pages_per_set as u64,
        max_online_source_bytes_per_set: options.max_online_source_bytes_per_set,
        online_group_npi_batch_size: options.online_group_npi_batch_size as u64,
        max_online_group_npi_members_per_set: options.max_online_group_npi_members_per_set as u64,
        max_online_group_npi_locator_pages_per_set: options
            .max_online_group_npi_locator_pages_per_set
            as u64,
        max_online_group_npi_member_pages_per_set: options.max_online_group_npi_member_pages_per_set
            as u64,
        max_online_group_npi_bytes_per_set: options.max_online_group_npi_bytes_per_set,
        max_online_group_npi_batches_per_set: options.max_online_group_npi_batches_per_set as u64,
        provider_expansion_rate_page_rows: options.provider_expansion_rate_page_rows as u64,
        max_online_provider_expansion_rate_rows: options.max_online_provider_expansion_rate_rows
            as u64,
        max_online_provider_expansion_provider_sets: options
            .max_online_provider_expansion_provider_sets
            as u64,
        max_online_provider_expansion_graph_batches: options
            .max_online_provider_expansion_graph_batches
            as u64,
        npi_prefix_target: options.npi_prefix_target as u64,
        max_npi_prefix_override_owners: options.max_npi_prefix_override_owners as u64,
        max_npi_prefix_override_bytes: options.max_npi_prefix_override_bytes,
        max_online_inferred_taxonomy_candidates: options.max_online_inferred_taxonomy_candidates
            as u64,
        max_online_candidate_pattern_projection_members: options
            .max_online_candidate_pattern_projection_members
            as u64,
        direct_complete_prefix_projection_encoded_bytes: model
            .npi_prefix_complete_projection_encoded_bytes,
        direct_graph_encoded_bytes: sizes.direct_graph,
        pattern_graph_encoded_bytes: sizes.pattern_graph,
        direct_mapping_persistence_encoded_bytes: sizes.direct_mapping,
        pattern_mapping_persistence_encoded_bytes: sizes.pattern_mapping,
        direct_map_payload_encoded_bytes: sizes.direct_map_payload,
        pattern_map_payload_encoded_bytes: sizes.pattern_map_payload,
        direct_map_coordinate_count: sizes.direct_map_coordinate_count,
        pattern_map_coordinate_count: sizes.pattern_map_coordinate_count,
        direct_map_pack_count: sizes.direct_map_pack_count,
        pattern_map_pack_count: sizes.pattern_map_pack_count,
        direct_map_object_kind_count: sizes.direct_map_object_kind_count,
        pattern_map_object_kind_count: sizes.pattern_map_object_kind_count,
        direct_complete_encoded_bytes: sizes.direct,
        pattern_complete_encoded_bytes: sizes.pattern,
        direct_inferred_taxonomy_encoded_bytes: sizes.direct_inferred_taxonomy,
        pattern_inferred_taxonomy_encoded_bytes: sizes.pattern_inferred_taxonomy,
        direct_inferred_taxonomy_eligible: direct_inferred_taxonomy.eligible,
        pattern_inferred_taxonomy_eligible: pattern_inferred_taxonomy.eligible,
        direct_inferred_taxonomy_rejection_reason: direct_inferred_taxonomy
            .rejection
            .as_ref()
            .map(|value| value.reason.to_owned()),
        direct_inferred_taxonomy_rejection_rule_digest: direct_inferred_taxonomy
            .rejection
            .as_ref()
            .map(|value| hex(&value.rule_digest)),
        direct_inferred_taxonomy_rejection_observed_count: direct_inferred_taxonomy
            .rejection
            .as_ref()
            .map(|value| value.observed_count),
        direct_inferred_taxonomy_rejection_cap: direct_inferred_taxonomy
            .rejection
            .as_ref()
            .map(|value| value.cap),
        pattern_inferred_taxonomy_rejection_reason: pattern_inferred_taxonomy
            .rejection
            .as_ref()
            .map(|value| value.reason.to_owned()),
        pattern_inferred_taxonomy_rejection_rule_digest: pattern_inferred_taxonomy
            .rejection
            .as_ref()
            .map(|value| hex(&value.rule_digest)),
        pattern_inferred_taxonomy_rejection_observed_count: pattern_inferred_taxonomy
            .rejection
            .as_ref()
            .map(|value| value.observed_count),
        pattern_inferred_taxonomy_rejection_cap: pattern_inferred_taxonomy
            .rejection
            .as_ref()
            .map(|value| value.cap),
        common_encoded_bytes: sizes.common,
        selected_graph_encoded_bytes: selected_graph_bytes,
        selected_encoded_bytes,
        block_copy_path,
        reference_manifest_path,
        group_copy_path,
        component_copy_path,
        npi_copy_path,
        provider_set_audit_npi_copy_path,
        provider_set_npi_prefix_override_copy_path,
        provider_tax_identity_copy_path,
        provider_group_tax_identity_copy_path,
        pattern_copy_path,
        inferred_taxonomy_copy_path,
        summary_path: summary_path.clone(),
        block_count,
        block_copy_bytes,
        relation_summaries,
        heavy_bitmaps,
        output_artifacts,
        tax_identity: tax_identity.summary()?,
        observe,
        resource_admission: resource_admission.into_summary(),
        input_byte_count: raw.input_byte_count,
        input_sha256: hex(&input_digest),
    };
    let summary_file = ownership.create(&summary_path)?;
    let mut summary_writer = BufWriter::new(summary_file);
    serde_json::to_writer_pretty(&mut summary_writer, &summary)?;
    summary_writer.flush()?;
    progress.emit("complete", 1, 1, "compile", true);
    Ok(summary)
}

pub fn compile_provider_graph_v4_manifest(
    manifest: ProviderGraphV4Manifest,
) -> ProviderGraphV4Result<ProviderGraphV4ConversionSummary> {
    compile_provider_graph_v4_with_inputs(
        &manifest.shards,
        manifest.provider_set_key_map_path,
        manifest.output_directory,
        manifest.options,
        Some(&manifest.npi_scope),
        Some(&manifest.inferred_taxonomy),
    )
}
