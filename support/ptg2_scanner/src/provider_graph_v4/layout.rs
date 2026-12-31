use super::*;

pub(super) fn mapping_persistence_bytes(
    coordinate_count_by_kind: BTreeMap<String, u64>,
    relation_metadata_bytes: u64,
    heavy_metadata_bytes: u64,
    representation: &str,
) -> ProviderGraphV4Result<MappingPersistenceSizes> {
    let mut map_block_bytes = 0u64;
    let mut map_payload_bytes = 0u64;
    let mut map_pack_metadata_bytes = 0u64;
    let mut map_pack_count = 0u64;
    let coordinate_count = coordinate_count_by_kind
        .values()
        .try_fold(0u64, |total, count| {
            total
                .checked_add(*count)
                .ok_or(invalid("V4 map coordinate count overflows"))
        })?;
    let object_kind_count = coordinate_count_by_kind.len() as u64;
    for (object_kind, coordinate_count) in coordinate_count_by_kind {
        let full_packs = coordinate_count / V4_MAP_COORDINATES_PER_PACK;
        let remainder = coordinate_count % V4_MAP_COORDINATES_PER_PACK;
        let full_pack_count = invalid_conversion(
            usize::try_from(full_packs),
            "V4 map pack count exceeds usize",
        )?;
        for pack_coordinates in std::iter::repeat_n(V4_MAP_COORDINATES_PER_PACK, full_pack_count)
            .chain((remainder > 0).then_some(remainder))
        {
            let payload_bytes = V4_MAP_HEADER_BYTES
                .checked_add(
                    pack_coordinates
                        .checked_mul(V4_MAP_RECORD_BYTES)
                        .ok_or(invalid("V4 map pack payload bytes overflow"))?,
                )
                .ok_or(invalid("V4 map pack payload bytes overflow"))?;
            map_block_bytes = map_block_bytes
                .checked_add(pg_copy_row_bytes(
                    V4_MAP_BLOCK_KIND,
                    invalid_conversion(
                        usize::try_from(payload_bytes),
                        "V4 map pack payload exceeds usize",
                    )?,
                )?)
                .ok_or(invalid("V4 map block persistence bytes overflow"))?;
            map_payload_bytes = map_payload_bytes
                .checked_add(payload_bytes)
                .ok_or(invalid("V4 map payload bytes overflow"))?;
            map_pack_count = map_pack_count
                .checked_add(1)
                .ok_or(invalid("V4 map pack count overflows"))?;
            map_pack_metadata_bytes = map_pack_metadata_bytes
                .checked_add(copy_row_encoded_bytes(&[
                    8,
                    object_kind.len(),
                    4,
                    8,
                    4,
                    8,
                    4,
                    4,
                    8,
                    8,
                    32,
                    8,
                ])?)
                .ok_or(invalid("V4 map pack metadata bytes overflow"))?;
        }
    }
    let total_encoded_bytes = map_root_row_encoded_bytes(representation)?
        .checked_add(map_block_bytes)
        .and_then(|value| value.checked_add(map_pack_metadata_bytes))
        .and_then(|value| value.checked_add(relation_metadata_bytes))
        .and_then(|value| value.checked_add(heavy_metadata_bytes))
        .ok_or(invalid("V4 mapping persistence bytes overflow"))?;
    Ok(MappingPersistenceSizes {
        total_encoded_bytes,
        map_payload_encoded_bytes: map_payload_bytes,
        coordinate_count,
        pack_count: map_pack_count,
        object_kind_count,
    })
}

pub(super) fn emitted_mapping_persistence_bytes(
    relations: &[V4RelationSummary],
    heavy_owners: &[V4HeavyBitmapSummary],
    representation: &str,
) -> ProviderGraphV4Result<MappingPersistenceSizes> {
    let mut coordinate_count_by_kind = BTreeMap::<String, u64>::new();
    let mut relation_metadata_bytes = 0u64;
    for relation in relations {
        for (object_kind, block_count) in [
            (&relation.member_object_kind, relation.member_block_count),
            (&relation.locator_object_kind, relation.locator_block_count),
        ] {
            if block_count > 0 {
                coordinate_count_by_kind.insert(object_kind.clone(), block_count);
            }
        }
        relation_metadata_bytes = relation_metadata_bytes
            .checked_add(copy_row_encoded_bytes(&[
                8,
                relation.relation.len(),
                relation.member_object_kind.len(),
                relation.locator_object_kind.len(),
                8,
                8,
                8,
                8,
                2,
                4,
                4,
                4,
                8,
            ])?)
            .ok_or(invalid("V4 emitted relation metadata bytes overflow"))?;
    }
    let mut heavy_metadata_bytes = 0u64;
    for owner in heavy_owners {
        let total = coordinate_count_by_kind
            .entry(owner.object_kind.clone())
            .or_default();
        *total = total
            .checked_add(owner.block_count)
            .ok_or(invalid("V4 emitted bitmap coordinate count overflows"))?;
        heavy_metadata_bytes = heavy_metadata_bytes
            .checked_add(copy_row_encoded_bytes(&[
                8,
                owner.relation.len(),
                8,
                owner.object_kind.len(),
                8,
                8,
                8,
                4,
                8,
            ])?)
            .ok_or(invalid("V4 emitted heavy metadata bytes overflow"))?;
    }
    mapping_persistence_bytes(
        coordinate_count_by_kind,
        relation_metadata_bytes,
        heavy_metadata_bytes,
        representation,
    )
}

pub(super) fn compute_layout_sizes(
    model: &GraphModel,
    tax_identity: &V4TaxIdentityModel,
    direct_inferred_taxonomy: &V4InferredTaxonomyProjection,
    pattern_inferred_taxonomy: &V4InferredTaxonomyProjection,
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<LayoutSizes> {
    let common_relation_plans = [
        planned_list_relation_persistence(
            "set_components",
            model.set_base,
            &model.set_components,
            options,
        )?,
        planned_list_relation_persistence("component_groups", 0, &model.component_groups, options)?,
        planned_list_relation_persistence("npi_groups_exact", 0, &model.npi_groups, options)?,
        planned_list_relation_persistence("group_npis_exact", 0, &model.group_npis, options)?,
    ];
    let common_relation_bytes = common_relation_plans.iter().try_fold(0u64, |total, plan| {
        total
            .checked_add(plan.graph_encoded_bytes)
            .ok_or(invalid("V4 common encoded byte count overflows"))
    })?;
    let tax_dictionary_bytes = tax_identity_copy_bytes(tax_identity)?;
    let common_dictionaries = dictionary_copy_bytes(&[4, 16], model.group_globals.len())?
        .checked_add(dictionary_copy_bytes(
            &[4, 16],
            model.component_globals.len(),
        )?)
        .and_then(|value| {
            value.checked_add(
                dictionary_copy_bytes(&[4, 8], model.npis.len())
                    .expect("NPI dictionary size was validated"),
            )
        })
        .and_then(|value| {
            value.checked_add(
                dictionary_copy_bytes(&[4, 4, 8], model.provider_set_audit_npis.len())
                    .expect("provider-set audit dictionary size was validated"),
            )
        })
        .and_then(|value| value.checked_add(tax_dictionary_bytes))
        .ok_or(invalid("V4 common dictionary byte count overflows"))?;
    let sparse_prefix_relation = planned_ordered_relation_persistence(
        "set_npi_prefix_override",
        model.set_base,
        model.set_npi_prefix_overrides.len(),
        model.npi_prefix_sparse_member_count,
        options,
    )?;
    let sparse_prefix_dictionary =
        dictionary_copy_bytes(&[4, 4, 32], model.npi_prefix_sparse_owner_count as usize)?;
    let complete_prefix_relation = planned_ordered_relation_persistence(
        "set_npi_prefix_override",
        model.set_base,
        model.set_npi_prefix_overrides.len(),
        model.npi_prefix_complete_member_count,
        options,
    )?;
    let complete_prefix_dictionary =
        dictionary_copy_bytes(&[4, 4, 32], model.set_npi_prefix_overrides.len())?;

    let group_set_geometries = model.group_patterns.iter().map(|pattern| {
        let members = &model.pattern_sets[*pattern as usize];
        Ok((
            members.len(),
            members.first().copied().zip(members.last().copied()),
        ))
    });
    let direct_relation_plans = [
        planned_relation_persistence(
            "group_sets_direct",
            0,
            model.group_patterns.len(),
            group_set_geometries,
            options,
        )?,
        planned_direct_set_group_persistence(model, options)?,
    ];
    let direct_projection = direct_relation_plans.iter().try_fold(0u64, |total, plan| {
        total
            .checked_add(plan.graph_encoded_bytes)
            .ok_or(invalid("V4 direct encoded byte count overflows"))
    })?;
    let group_pattern_geometries = model
        .group_patterns
        .iter()
        .map(|pattern| Ok((1usize, Some((*pattern, *pattern)))));
    let pattern_relation_plans = [
        planned_relation_persistence(
            "group_patterns",
            0,
            model.group_patterns.len(),
            group_pattern_geometries,
            options,
        )?,
        planned_list_relation_persistence("pattern_groups", 0, &model.pattern_groups, options)?,
        planned_list_relation_persistence("pattern_sets", 0, &model.pattern_sets, options)?,
        planned_list_relation_persistence(
            "set_patterns",
            model.set_base,
            &model.set_patterns,
            options,
        )?,
        planned_list_relation_persistence("npi_patterns", 0, &model.npi_patterns, options)?,
    ];
    let pattern_projection = pattern_relation_plans
        .iter()
        .try_fold(0u64, |total, plan| {
            total
                .checked_add(plan.graph_encoded_bytes)
                .ok_or(invalid("V4 pattern encoded byte count overflows"))
        })?;
    let common = common_relation_bytes
        .checked_add(common_dictionaries)
        .and_then(|value| value.checked_add(PG_COPY_HEADER.len() as u64 + 2))
        .ok_or(invalid("V4 common encoded byte count overflows"))?;
    let direct_graph = common
        .checked_add(complete_prefix_relation.graph_encoded_bytes)
        .and_then(|value| value.checked_add(complete_prefix_dictionary))
        .and_then(|value| value.checked_add(direct_projection))
        .ok_or(invalid("V4 direct complete byte count overflows"))?;
    let pattern_dictionary = dictionary_copy_bytes(&[4, 32, 8], model.pattern_sets.len())?;
    let pattern_graph = common
        .checked_add(sparse_prefix_relation.graph_encoded_bytes)
        .and_then(|value| value.checked_add(sparse_prefix_dictionary))
        .and_then(|value| value.checked_add(pattern_projection))
        .and_then(|value| value.checked_add(pattern_dictionary))
        .ok_or(invalid("V4 pattern complete byte count overflows"))?;
    let mut direct_all_relations = common_relation_plans
        .iter()
        .chain(std::iter::once(&complete_prefix_relation))
        .chain(direct_relation_plans.iter())
        .collect::<Vec<_>>();
    let mut pattern_all_relations = common_relation_plans
        .iter()
        .chain(std::iter::once(&sparse_prefix_relation))
        .chain(pattern_relation_plans.iter())
        .collect::<Vec<_>>();
    let direct_owned = direct_all_relations
        .drain(..)
        .map(|plan| PlannedRelationPersistence {
            relation: plan.relation,
            graph_encoded_bytes: plan.graph_encoded_bytes,
            coordinate_count_by_kind: plan.coordinate_count_by_kind.clone(),
            logical_member_count: plan.logical_member_count,
            vector_member_count: plan.vector_member_count,
            heavy_owner_plans: plan.heavy_owner_plans.clone(),
        })
        .collect::<Vec<_>>();
    let pattern_owned = pattern_all_relations
        .drain(..)
        .map(|plan| PlannedRelationPersistence {
            relation: plan.relation,
            graph_encoded_bytes: plan.graph_encoded_bytes,
            coordinate_count_by_kind: plan.coordinate_count_by_kind.clone(),
            logical_member_count: plan.logical_member_count,
            vector_member_count: plan.vector_member_count,
            heavy_owner_plans: plan.heavy_owner_plans.clone(),
        })
        .collect::<Vec<_>>();
    let direct_mapping = layout_mapping_persistence_bytes(&direct_owned, "direct_v1")?;
    let pattern_mapping = layout_mapping_persistence_bytes(&pattern_owned, "pattern_v1")?;
    let direct = direct_graph
        .checked_add(direct_mapping.total_encoded_bytes)
        .and_then(|value| value.checked_add(direct_inferred_taxonomy.encoded_bytes))
        .ok_or(invalid("V4 direct persistent byte count overflows"))?;
    let pattern = pattern_graph
        .checked_add(pattern_mapping.total_encoded_bytes)
        .and_then(|value| value.checked_add(pattern_inferred_taxonomy.encoded_bytes))
        .ok_or(invalid("V4 pattern persistent byte count overflows"))?;
    Ok(LayoutSizes {
        common,
        direct_graph,
        pattern_graph,
        direct_inferred_taxonomy: direct_inferred_taxonomy.encoded_bytes,
        pattern_inferred_taxonomy: pattern_inferred_taxonomy.encoded_bytes,
        direct_mapping: direct_mapping.total_encoded_bytes,
        pattern_mapping: pattern_mapping.total_encoded_bytes,
        direct_map_payload: direct_mapping.map_payload_encoded_bytes,
        pattern_map_payload: pattern_mapping.map_payload_encoded_bytes,
        direct_map_coordinate_count: direct_mapping.coordinate_count,
        pattern_map_coordinate_count: pattern_mapping.coordinate_count,
        direct_map_pack_count: direct_mapping.pack_count,
        pattern_map_pack_count: pattern_mapping.pack_count,
        direct_map_object_kind_count: direct_mapping.object_kind_count,
        pattern_map_object_kind_count: pattern_mapping.object_kind_count,
        direct,
        pattern,
    })
}

pub(super) fn record_pattern_fallback_diagnostics(
    model: &GraphModel,
    options: &ProviderGraphV4Options,
    observe: &mut V4ObserveCounters,
) -> bool {
    debug_assert_eq!(model.set_patterns.len(), model.set_components.len());
    let exact_prefix_owners = model
        .provider_set_npi_prefix_override_metadata
        .iter()
        .map(|(owner_key, _, _)| *owner_key)
        .collect::<HashSet<_>>();
    let mut overflow_set_count = 0u64;
    let mut maximum_components_per_overflow_set = 0u64;
    let mut component_over_cap_set_count = 0u64;
    let mut component_over_cap_prefix_covered_set_count = 0u64;
    let mut unsafe_set_count = 0u64;
    for (set_index, (patterns, components)) in model
        .set_patterns
        .iter()
        .zip(&model.set_components)
        .enumerate()
    {
        if patterns.len() <= options.max_set_patterns_per_set {
            continue;
        }
        overflow_set_count = overflow_set_count.saturating_add(1);
        maximum_components_per_overflow_set =
            maximum_components_per_overflow_set.max(components.len() as u64);
        if components.len() > options.max_set_components_per_fallback_set {
            component_over_cap_set_count = component_over_cap_set_count.saturating_add(1);
            let owner_key = model
                .set_base
                .checked_add(set_index as u32)
                .expect("provider-set key was validated while building the model");
            if exact_prefix_owners.contains(&owner_key) {
                component_over_cap_prefix_covered_set_count =
                    component_over_cap_prefix_covered_set_count.saturating_add(1);
            } else {
                unsafe_set_count = unsafe_set_count.saturating_add(1);
            }
        }
    }
    observe.pattern_overflow_set_count = overflow_set_count;
    observe.maximum_components_per_pattern_overflow_set = maximum_components_per_overflow_set;
    observe.pattern_component_over_cap_set_count = component_over_cap_set_count;
    observe.pattern_component_over_cap_prefix_covered_set_count =
        component_over_cap_prefix_covered_set_count;
    observe.unsafe_pattern_component_set_count = unsafe_set_count;
    unsafe_set_count == 0
}

pub(super) fn choose_layout(
    direct_bytes: u64,
    pattern_bytes: u64,
    pattern_layout_serving_degree_eligible: bool,
) -> ProviderGraphV4Layout {
    if pattern_bytes < direct_bytes && pattern_layout_serving_degree_eligible {
        ProviderGraphV4Layout::Pattern
    } else {
        ProviderGraphV4Layout::Direct
    }
}

pub(super) fn choose_complete_layout(
    direct_bytes: u64,
    direct_eligible: bool,
    pattern_bytes: u64,
    pattern_eligible: bool,
    ineligibility_detail: impl FnOnce() -> String,
) -> ProviderGraphV4Result<ProviderGraphV4Layout> {
    match (direct_eligible, pattern_eligible) {
        (true, true) => Ok(choose_layout(direct_bytes, pattern_bytes, true)),
        (true, false) => Ok(ProviderGraphV4Layout::Direct),
        (false, true) => Ok(ProviderGraphV4Layout::Pattern),
        (false, false) => Err(invalid(ineligibility_detail())),
    }
}

pub(super) fn select_npi_prefix_projection(
    model: &mut GraphModel,
    observe: &mut V4ObserveCounters,
    selected_layout: ProviderGraphV4Layout,
) -> ProviderGraphV4Result<()> {
    match selected_layout {
        ProviderGraphV4Layout::Direct => {
            if !model.npi_prefix_complete_eligible {
                return Err(invalid(
                    "V4 direct layout complete NPI prefix exceeds its configured bound",
                ));
            }
            model.provider_set_npi_prefix_override_metadata = model
                .set_npi_prefix_overrides
                .iter()
                .enumerate()
                .map(|(set_index, members)| {
                    let owner_key = model
                        .set_base
                        .checked_add(set_index as u32)
                        .ok_or(invalid("V4 complete NPI prefix owner key overflows"))?;
                    let member_count = invalid_conversion(
                        u32::try_from(members.len()),
                        "V4 complete NPI prefix member count exceeds uint32",
                    )?;
                    Ok((owner_key, member_count, npi_prefix_digest(members)))
                })
                .collect::<ProviderGraphV4Result<Vec<_>>>()?;
            observe.npi_prefix_override_owner_count =
                model.provider_set_npi_prefix_override_metadata.len() as u64;
            observe.npi_prefix_override_member_count = model.npi_prefix_complete_member_count;
            observe.npi_prefix_override_raw_bytes = model
                .npi_prefix_complete_member_count
                .checked_mul(4)
                .ok_or(invalid("V4 complete NPI prefix raw bytes overflow"))?;
            observe.npi_prefix_override_encoded_bytes = model.npi_prefix_complete_encoded_bytes;
            observe.npi_prefix_worst_provider_set_uses_override =
                observe.npi_prefix_worst_provider_set_key.is_some();
            observe.npi_prefix_worst_online_provider_set_key = None;
            observe.npi_prefix_worst_online_groups_to_target = 0;
            observe.npi_prefix_worst_online_groups_to_target_exact = false;
            observe.npi_prefix_worst_online_uses_component_fallback = false;
            observe.npi_prefix_worst_online_group_work_bound = 0;
            observe.npi_prefix_worst_online_member_count = 0;
            observe.npi_prefix_worst_online_member_digest = None;
            observe.npi_prefix_worst_online_source_owner_work = 0;
            observe.npi_prefix_worst_online_source_member_work = 0;
            observe.npi_prefix_worst_online_source_page_work = 0;
            observe.npi_prefix_worst_online_source_byte_work = 0;
            observe.npi_prefix_worst_online_group_npi_member_work = 0;
            observe.npi_prefix_worst_online_group_npi_locator_page_work = 0;
            observe.npi_prefix_worst_online_group_npi_member_page_work = 0;
            observe.npi_prefix_worst_online_group_npi_byte_work = 0;
            observe.npi_prefix_worst_online_group_npi_batch_work = 0;
        }
        ProviderGraphV4Layout::Pattern => {
            let exact_prefix_owners = model
                .provider_set_npi_prefix_override_metadata
                .iter()
                .map(|(owner_key, _, _)| *owner_key)
                .collect::<HashSet<_>>();
            for (set_index, members) in model.set_npi_prefix_overrides.iter_mut().enumerate() {
                let owner_key = model
                    .set_base
                    .checked_add(set_index as u32)
                    .ok_or(invalid("V4 sparse NPI prefix owner key overflows"))?;
                if !exact_prefix_owners.contains(&owner_key) {
                    *members = Vec::new();
                }
            }
        }
    }
    Ok(())
}
