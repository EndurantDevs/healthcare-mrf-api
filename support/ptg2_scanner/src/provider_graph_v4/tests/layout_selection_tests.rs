use super::super::*;
use super::support_tests::*;

#[test]
fn compiler_selects_pattern_and_emits_only_pattern_hot_relations() {
    let fixture = shared_pattern_fixture(64, 16);
    let summary = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap();
    assert_eq!(summary.selected_layout, ProviderGraphV4Layout::Pattern);
    assert!(summary.pattern_layout_serving_degree_eligible);
    assert_eq!(
        summary.max_set_patterns_per_set,
        DEFAULT_MAX_SET_PATTERNS_PER_SET as u64
    );
    assert_eq!(
        summary.max_set_components_per_fallback_set,
        DEFAULT_MAX_SET_COMPONENTS_PER_FALLBACK_SET as u64
    );
    assert_eq!(
        summary.max_online_group_keys_per_set,
        DEFAULT_MAX_ONLINE_GROUP_KEYS_PER_SET as u64
    );
    assert_eq!(
        summary.max_online_source_members_per_set,
        DEFAULT_MAX_ONLINE_SOURCE_MEMBERS_PER_SET as u64
    );
    assert_eq!(
        summary.max_online_source_pages_per_set,
        DEFAULT_MAX_ONLINE_SOURCE_PAGES_PER_SET as u64
    );
    assert_eq!(
        summary.online_group_npi_batch_size,
        DEFAULT_ONLINE_GROUP_NPI_BATCH_SIZE as u64
    );
    assert_eq!(
        summary.max_online_group_npi_members_per_set,
        DEFAULT_MAX_ONLINE_GROUP_NPI_MEMBERS_PER_SET as u64
    );
    assert_eq!(
        summary.max_online_group_npi_locator_pages_per_set,
        DEFAULT_MAX_ONLINE_GROUP_NPI_LOCATOR_PAGES_PER_SET as u64
    );
    assert_eq!(
        summary.max_online_group_npi_member_pages_per_set,
        DEFAULT_MAX_ONLINE_GROUP_NPI_MEMBER_PAGES_PER_SET as u64
    );
    assert_eq!(
        summary.max_online_group_npi_bytes_per_set,
        DEFAULT_MAX_ONLINE_GROUP_NPI_BYTES_PER_SET
    );
    assert_eq!(
        summary.max_online_group_npi_batches_per_set,
        DEFAULT_MAX_ONLINE_GROUP_NPI_BATCHES_PER_SET as u64
    );
    assert_eq!(
        summary.provider_expansion_rate_page_rows,
        DEFAULT_PROVIDER_EXPANSION_RATE_PAGE_ROWS as u64
    );
    assert_eq!(
        summary.max_online_provider_expansion_rate_rows,
        DEFAULT_MAX_ONLINE_PROVIDER_EXPANSION_RATE_ROWS as u64
    );
    assert_eq!(
        summary.max_online_provider_expansion_provider_sets,
        DEFAULT_MAX_ONLINE_PROVIDER_EXPANSION_PROVIDER_SETS as u64
    );
    assert_eq!(
        summary.max_online_provider_expansion_graph_batches,
        DEFAULT_MAX_ONLINE_PROVIDER_EXPANSION_GRAPH_BATCHES as u64
    );
    assert_eq!(summary.npi_prefix_target, DEFAULT_NPI_PREFIX_TARGET as u64);
    assert_eq!(summary.observe.maximum_patterns_per_set, 1);
    assert_eq!(summary.observe.maximum_components_per_set, 1);
    assert_eq!(summary.observe.pattern_overflow_set_count, 0);
    assert_eq!(
        summary.observe.maximum_components_per_pattern_overflow_set,
        0
    );
    assert_eq!(summary.observe.unsafe_pattern_component_set_count, 0);
    assert!(summary.pattern_complete_encoded_bytes < summary.direct_complete_encoded_bytes);
    assert_eq!(summary.observe.pattern_count, 1);
    assert_eq!(summary.observe.maximum_patterns_per_npi, 1);
    assert_eq!(summary.observe.npi_patterns_per_npi_p50, 1);
    assert_eq!(summary.observe.npi_patterns_per_npi_p95, 1);
    assert_eq!(summary.observe.npi_patterns_per_npi_p99, 1);
    assert_eq!(summary.observe.group_set_expansion_owner_visits, 64);
    assert_eq!(summary.observe.group_set_expansion_edge_visits, 16);
    assert!(
        summary.observe.group_set_expansion_edge_visits < summary.observe.group_set_incidence_count
    );
    assert_eq!(summary.observe.set_group_expansion_owner_visits, 0);
    assert_eq!(summary.observe.set_group_expansion_edge_visits, 0);
    assert_eq!(summary.observe.single_component_group_fast_path_count, 64);
    assert_eq!(summary.observe.multi_component_group_union_count, 0);
    assert_eq!(summary.observe.maximum_groups_per_set_computed, 0);
    assert_eq!(summary.observe.npi_prefix_simulated_set_count, 16);
    assert!(summary.observe.npi_prefix_group_merge_member_visits > 0);
    assert_eq!(summary.observe.npi_prefix_override_owner_count, 0);
    assert_eq!(summary.observe.maximum_online_group_npi_batch_work, 1);
    assert_eq!(summary.observe.maximum_online_group_npi_member_work, 2);
    assert_eq!(summary.observe.provider_set_audit_npi_count, 16);
    assert_eq!(summary.resource_admission.factor_edge_count, 272);
    assert_eq!(summary.resource_admission.factor_owner_count, 146);
    assert!(summary.resource_admission.tax_identity_projection_bytes > 0);
    assert!(summary.resource_admission.estimated_peak_bytes > 0);
    assert_eq!(
        summary.resource_admission.estimated_peak_bytes,
        summary
            .resource_admission
            .base_estimated_model_bytes
            .checked_add(summary.resource_admission.derived_projection_bytes)
            .and_then(|value| {
                value.checked_add(summary.resource_admission.tax_identity_projection_bytes)
            })
            .and_then(|value| {
                value.checked_add(summary.resource_admission.retained_scratch_high_water_bytes)
            })
            .and_then(|value| {
                value.checked_add(summary.resource_admission.bounded_emission_buffer_bytes)
            })
            .unwrap()
    );
    assert!(
        summary.resource_admission.derived_projection_bytes
            < summary.observe.group_set_incidence_count * 8,
        "shared incidence was charged like the flat expansion: derived={} flat={}",
        summary.resource_admission.derived_projection_bytes,
        summary.observe.group_set_incidence_count * 8
    );
    assert!(summary.provider_set_audit_npi_copy_path.is_file());
    assert!(summary.provider_set_npi_prefix_override_copy_path.is_file());
    assert!(summary.pattern_copy_path.as_ref().unwrap().is_file());
    assert_eq!(
        summary
            .output_artifacts
            .iter()
            .find(|artifact| artifact.name == "provider_set_npi_prefix_overrides")
            .unwrap()
            .row_count,
        0,
        "pattern representation must retain only sparse unsafe-owner prefixes",
    );
    let kinds = reference_kinds(&summary.reference_manifest_path);
    assert!(kinds
        .iter()
        .any(|kind| kind == "v4_group_patterns_members_v1"));
    assert!(kinds
        .iter()
        .any(|kind| kind == "v4_npi_groups_exact_members_v1"));
    assert!(!kinds.iter().any(|kind| kind.contains("sets_direct")));

    let references = fs::read_to_string(&summary.reference_manifest_path).unwrap();
    let locator: Value = references
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .find(|value: &Value| value["object_kind"] == "v4_set_components_locators_v1")
        .unwrap();
    assert_eq!(locator["block_key"], 1);
    assert_eq!(locator["owner_base"], 1);
    assert_eq!(locator["owner_count"], 16);

    let mut copy = Vec::new();
    File::open(&summary.block_copy_path)
        .unwrap()
        .read_to_end(&mut copy)
        .unwrap();
    assert_eq!(&copy[..PG_COPY_HEADER.len()], PG_COPY_HEADER);
    let mut offset = PG_COPY_HEADER.len();
    assert_eq!(
        i16::from_be_bytes(copy[offset..offset + 2].try_into().unwrap()),
        10
    );
    offset += 2;
    let hash_len = i32::from_be_bytes(copy[offset..offset + 4].try_into().unwrap()) as usize;
    offset += 4 + hash_len;
    let version_len = i32::from_be_bytes(copy[offset..offset + 4].try_into().unwrap()) as usize;
    offset += 4;
    assert_eq!(version_len, 2);
    assert_eq!(
        i16::from_be_bytes(copy[offset..offset + 2].try_into().unwrap()),
        SHARED_FORMAT_VERSION
    );

    let audit = fs::read(&summary.provider_set_audit_npi_copy_path).unwrap();
    let mut audit_offset = PG_COPY_HEADER.len();
    assert_eq!(
        i16::from_be_bytes(audit[audit_offset..audit_offset + 2].try_into().unwrap()),
        3
    );
    audit_offset += 2;
    let mut audit_fields = Vec::new();
    for _ in 0..3 {
        let length =
            i32::from_be_bytes(audit[audit_offset..audit_offset + 4].try_into().unwrap()) as usize;
        audit_offset += 4;
        audit_fields.push(&audit[audit_offset..audit_offset + length]);
        audit_offset += length;
    }
    assert_eq!(i32::from_be_bytes(audit_fields[0].try_into().unwrap()), 1);
    assert_eq!(i32::from_be_bytes(audit_fields[1].try_into().unwrap()), 0);
    assert_eq!(
        i64::from_be_bytes(audit_fields[2].try_into().unwrap()),
        1_234_567_890
    );
}

#[test]
fn compiler_selects_direct_for_unshared_incidence_and_direct_wins_ties() {
    let fixture = independent_fixture();
    let summary = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap();
    assert_eq!(summary.selected_layout, ProviderGraphV4Layout::Direct);
    assert!(summary.direct_layout_complete_prefix_eligible);
    assert!(summary.direct_complete_encoded_bytes < summary.pattern_complete_encoded_bytes);
    assert!(summary.pattern_copy_path.is_none());
    assert_eq!(summary.observe.provider_set_count, 2);
    assert_eq!(summary.observe.npi_prefix_override_owner_count, 2);
    assert_eq!(summary.observe.npi_prefix_override_member_count, 2);
    assert!(summary.observe.npi_prefix_worst_provider_set_uses_override);
    assert_eq!(
        summary.observe.npi_prefix_worst_online_provider_set_key,
        None
    );
    assert_eq!(
        summary
            .output_artifacts
            .iter()
            .find(|artifact| artifact.name == "provider_set_npi_prefix_overrides")
            .unwrap()
            .row_count,
        2,
        "direct representation must authenticate a complete prefix for every set",
    );
    let kinds = reference_kinds(&summary.reference_manifest_path);
    assert!(kinds
        .iter()
        .any(|kind| kind == "v4_group_sets_direct_members_v1"));
    assert!(!kinds.iter().any(|kind| kind.contains("group_patterns")));
    assert_eq!(choose_layout(100, 100, true), ProviderGraphV4Layout::Direct);
    assert_eq!(summary.observe.group_set_expansion_owner_visits, 2);
    assert_eq!(summary.observe.group_set_expansion_edge_visits, 2);
    assert_eq!(summary.observe.direct_group_set_emission_owner_visits, 2);
    assert_eq!(summary.observe.direct_group_set_emission_edge_visits, 2);
    assert_eq!(summary.observe.set_group_expansion_owner_visits, 2);
    assert_eq!(summary.observe.set_group_expansion_edge_visits, 2);
    assert_eq!(summary.observe.maximum_groups_per_set_computed, 1);
    assert_eq!(summary.observe.maximum_groups_per_set, 1);
}

#[test]
fn direct_planning_and_emission_deduplicate_overlapping_components() {
    let temporary = tempfile::tempdir().unwrap();
    let provider_set = global(1, 1);
    let components = [global(2, 1), global(2, 2)];
    let groups = [global(3, 1), global(3, 2), global(3, 3)];
    let provider_npi = npi(1_234_567_890);
    let provider_npi_group = write_membership(
        &temporary.path().join("npi-group.sidecar"),
        "overlap",
        "provider_npi_group",
        groups.into_iter().map(|group| (provider_npi, group)),
        true,
    );
    let provider_npi_scope = write_npi_scope(
        &temporary.path().join("npi-scope.copy"),
        "overlap",
        &provider_npi_group,
    );
    let shard = V4ProviderGraphShardDescriptor {
        shard_id: "overlap".to_owned(),
        provider_set_component: write_membership(
            &temporary.path().join("set-component.sidecar"),
            "overlap",
            "provider_set_component",
            [(provider_set, components[0]), (provider_set, components[1])],
            true,
        ),
        provider_component_group: write_membership(
            &temporary.path().join("component-group.sidecar"),
            "overlap",
            "provider_component_group",
            [
                (components[0], groups[0]),
                (components[0], groups[1]),
                (components[1], groups[1]),
                (components[1], groups[2]),
            ],
            true,
        ),
        provider_group_npi: write_membership(
            &temporary.path().join("group-npi.sidecar"),
            "overlap",
            "provider_group_npi",
            groups.into_iter().map(|group| (group, provider_npi)),
            true,
        ),
        provider_npi_group,
        provider_npi_scope,
        provider_group_tax_identity: write_missing_tax_identity(
            &temporary.path().join("group-tax-identity.sidecar"),
            "overlap",
            groups,
        ),
    };
    let provider_map = temporary.path().join("provider-map.copy");
    write_provider_map(&provider_map, &[provider_set], 0);
    let summary = compile_provider_graph_v4(
        std::slice::from_ref(&shard),
        &provider_map,
        temporary.path().join("output"),
        ProviderGraphV4Options::default(),
    )
    .unwrap();

    assert_eq!(summary.selected_layout, ProviderGraphV4Layout::Direct);
    for relation in ["group_sets_direct", "set_groups_direct"] {
        let geometry = summary
            .relation_summaries
            .iter()
            .find(|candidate| candidate.relation == relation)
            .unwrap();
        assert_eq!(
            geometry.logical_member_count, 3,
            "{relation} retained a duplicate component incidence"
        );
    }
    assert_eq!(summary.observe.direct_group_set_emission_edge_visits, 3);
    assert_eq!(summary.observe.set_group_expansion_edge_visits, 3);
}

#[test]
fn pattern_layout_requires_one_bounded_first_hop_per_set() {
    assert_eq!(
        choose_layout(1_000_000_000, 1_000_000, false),
        ProviderGraphV4Layout::Direct,
        "a smaller pattern projection is unsafe when neither exact first hop is bounded"
    );
    assert_eq!(
        choose_layout(1_000_000_000, 1_000_000, true),
        ProviderGraphV4Layout::Pattern,
    );
}

#[test]
fn bitmap_planned_bytes_can_reverse_the_raw_vector_choice() {
    let options = ProviderGraphV4Options {
        heavy_owner_member_threshold: 1,
        heavy_bitmap_minimum_savings_bytes: 0,
        ..ProviderGraphV4Options::default()
    };
    let dense_direct = vec![(0..5_000).collect::<Vec<u32>>()];
    let sparse_pattern = vec![(0..1_200)
        .map(|value| value * 100_000)
        .collect::<Vec<u32>>()];
    let direct_raw = relation_encoded_bytes(
        &RelationShape {
            relation: "group_sets_direct",
            owner_count: 1,
            member_count: 5_000,
        },
        &options,
    )
    .unwrap();
    let pattern_raw = relation_encoded_bytes(
        &RelationShape {
            relation: "pattern_sets",
            owner_count: 1,
            member_count: 1_200,
        },
        &options,
    )
    .unwrap();
    let direct_planned =
        planned_list_relation_persistence("group_sets_direct", 0, &dense_direct, &options)
            .unwrap()
            .graph_encoded_bytes;
    let pattern_planned =
        planned_list_relation_persistence("pattern_sets", 0, &sparse_pattern, &options)
            .unwrap()
            .graph_encoded_bytes;

    assert!(pattern_raw < direct_raw);
    assert!(direct_planned < pattern_planned);
    assert_eq!(
        choose_layout(direct_planned, pattern_planned, true),
        ProviderGraphV4Layout::Direct,
    );
}

#[test]
fn packed_map_payload_can_reverse_a_graph_only_choice() {
    let direct_coordinates = (0..4)
        .map(|index| (format!("direct-kind-{index}"), 1))
        .collect::<BTreeMap<_, _>>();
    let pattern_coordinates = (0..10)
        .map(|index| (format!("pattern-kind-{index}"), 1))
        .collect::<BTreeMap<_, _>>();
    let direct_mapping = mapping_persistence_bytes(direct_coordinates, 0, 0, "direct_v1").unwrap();
    let pattern_mapping =
        mapping_persistence_bytes(pattern_coordinates, 0, 0, "pattern_v1").unwrap();

    assert_eq!(direct_mapping.map_payload_encoded_bytes, 4 * (80 + 52));
    assert_eq!(pattern_mapping.map_payload_encoded_bytes, 10 * (80 + 52));
    assert_eq!(1_001 + direct_mapping.map_payload_encoded_bytes, 1_529);
    assert_eq!(1_000 + pattern_mapping.map_payload_encoded_bytes, 2_320);
    assert_eq!(
        choose_layout(
            1_001 + direct_mapping.total_encoded_bytes,
            1_000 + pattern_mapping.total_encoded_bytes,
            true,
        ),
        ProviderGraphV4Layout::Direct,
        "the extra persistent coordinate-map kinds must reverse the graph-only choice",
    );
}

#[test]
fn complete_direct_prefix_admission_has_no_sparse_owner_cap() {
    let options = ProviderGraphV4Options::default();
    let owner_count = options
        .max_npi_prefix_override_owners
        .checked_add(1)
        .unwrap();
    let relation_bytes = relation_encoded_bytes(
        &RelationShape {
            relation: "set_npi_prefix_override",
            owner_count,
            member_count: 0,
        },
        &options,
    )
    .unwrap();
    let projection_bytes = relation_bytes
        .checked_add(dictionary_copy_bytes(&[4, 4, 32], owner_count).unwrap())
        .unwrap();

    assert_eq!(owner_count, 2_000_001);
    assert!(complete_prefix_projection_eligible(
        projection_bytes,
        &options
    ));
}

#[test]
fn compiler_keeps_pattern_layout_when_only_overflow_sets_use_components() {
    let safe_fixture = mixed_pattern_component_fixture(1_024);
    let safe = compile_provider_graph_v4(
        std::slice::from_ref(&safe_fixture.shard),
        &safe_fixture.provider_map,
        &safe_fixture.output,
        ProviderGraphV4Options {
            max_set_patterns_per_set: 1,
            max_set_components_per_fallback_set: 2,
            ..ProviderGraphV4Options::default()
        },
    )
    .unwrap();
    assert_eq!(
        safe.selected_layout,
        ProviderGraphV4Layout::Pattern,
        "direct={} pattern={} eligible={}",
        safe.direct_complete_encoded_bytes,
        safe.pattern_complete_encoded_bytes,
        safe.pattern_layout_serving_degree_eligible,
    );
    assert!(safe.pattern_layout_serving_degree_eligible);
    assert_eq!(safe.observe.maximum_patterns_per_set, 2);
    assert_eq!(safe.observe.maximum_components_per_set, 2);
    assert_eq!(safe.observe.pattern_overflow_set_count, 1);
    assert_eq!(safe.observe.maximum_components_per_pattern_overflow_set, 2);
    assert_eq!(safe.observe.unsafe_pattern_component_set_count, 0);

    let unsafe_fixture = mixed_pattern_component_fixture(1_024);
    let unsafe_summary = compile_provider_graph_v4(
        std::slice::from_ref(&unsafe_fixture.shard),
        &unsafe_fixture.provider_map,
        &unsafe_fixture.output,
        ProviderGraphV4Options {
            max_set_patterns_per_set: 1,
            max_set_components_per_fallback_set: 1,
            ..ProviderGraphV4Options::default()
        },
    )
    .unwrap();
    assert_eq!(
        unsafe_summary.selected_layout,
        ProviderGraphV4Layout::Direct
    );
    assert!(!unsafe_summary.pattern_layout_serving_degree_eligible);
    assert_eq!(unsafe_summary.observe.unsafe_pattern_component_set_count, 1);
}

#[test]
fn pattern_over_cap_component_owner_is_safe_only_with_exact_prefix() {
    let fixture = mixed_pattern_component_fixture(1_024);
    let summary = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options {
            max_set_patterns_per_set: 1,
            max_set_components_per_fallback_set: 1,
            max_online_source_owners_per_set: 1,
            ..ProviderGraphV4Options::default()
        },
    )
    .unwrap();

    assert_eq!(summary.selected_layout, ProviderGraphV4Layout::Pattern);
    assert!(summary.pattern_layout_serving_degree_eligible);
    assert_eq!(summary.observe.pattern_component_over_cap_set_count, 1);
    assert_eq!(
        summary
            .observe
            .pattern_component_over_cap_prefix_covered_set_count,
        1,
    );
    assert_eq!(summary.observe.unsafe_pattern_component_set_count, 0);
    assert!(
        summary.observe.npi_prefix_override_owner_count
            >= summary
                .observe
                .pattern_component_over_cap_prefix_covered_set_count,
    );
}

#[test]
fn compiler_falls_back_to_pattern_when_complete_direct_prefix_exceeds_cap() {
    let fixture = independent_fixture();
    let summary = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options {
            max_npi_prefix_override_bytes: 1,
            ..ProviderGraphV4Options::default()
        },
    )
    .unwrap();

    assert_eq!(summary.selected_layout, ProviderGraphV4Layout::Pattern);
    assert!(!summary.direct_layout_complete_prefix_eligible);
    assert!(summary.pattern_layout_serving_degree_eligible);
    assert_eq!(summary.observe.npi_prefix_override_owner_count, 0);
}

#[test]
fn compiler_rejects_graph_when_neither_representation_is_bounded() {
    let fixture = mixed_pattern_component_fixture(128);
    let result = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        ProviderGraphV4Options {
            max_set_patterns_per_set: 1,
            max_set_components_per_fallback_set: 1,
            max_npi_prefix_override_bytes: 1,
            ..ProviderGraphV4Options::default()
        },
    );

    assert!(matches!(
        result,
        Err(ProviderGraphV4Error::InvalidData(message))
            if message.contains("no bounded complete online representation")
    ));
}

#[test]
fn automatic_layout_selection_uses_shape_not_source_identity() {
    let first = shared_pattern_fixture_with_shard_id(64, 16, "source-a");
    let second = shared_pattern_fixture_with_shard_id(64, 16, "renamed-source-b-long");
    let first_summary = compile_provider_graph_v4(
        std::slice::from_ref(&first.shard),
        &first.provider_map,
        &first.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap();
    let second_summary = compile_provider_graph_v4(
        std::slice::from_ref(&second.shard),
        &second.provider_map,
        &second.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap();

    assert_eq!(
        first_summary.selected_layout,
        second_summary.selected_layout
    );
    assert_eq!(
        first_summary.direct_complete_encoded_bytes,
        second_summary.direct_complete_encoded_bytes,
    );
    assert_eq!(
        first_summary.pattern_complete_encoded_bytes,
        second_summary.pattern_complete_encoded_bytes,
    );
    assert_eq!(
        first_summary.pattern_layout_serving_degree_eligible,
        second_summary.pattern_layout_serving_degree_eligible,
    );
    assert_eq!(
        first_summary.direct_layout_complete_prefix_eligible,
        second_summary.direct_layout_complete_prefix_eligible,
    );
    assert_eq!(
        first_summary.relation_summaries,
        second_summary.relation_summaries,
    );
    assert_ne!(
        first_summary.tax_identity.source_ordinal_map_digest,
        second_summary.tax_identity.source_ordinal_map_digest,
        "authenticated source provenance must retain the renamed shard",
    );

    let changed_shape = independent_fixture();
    let changed_summary = compile_provider_graph_v4(
        std::slice::from_ref(&changed_shape.shard),
        &changed_shape.provider_map,
        &changed_shape.output,
        ProviderGraphV4Options::default(),
    )
    .unwrap();
    assert_ne!(
        first_summary.selected_layout, changed_summary.selected_layout,
        "different measured graph geometry may select another representation",
    );
}

#[test]
fn compiler_is_deterministic_for_identical_factor_inputs() {
    let fixture = shared_pattern_fixture(128, 8);
    let output_two = fixture._temporary.path().join("output-two");
    let options = ProviderGraphV4Options {
        member_page_bytes: 64,
        heavy_owner_member_threshold: 1,
        heavy_bitmap_minimum_savings_bytes: 0,
        ..ProviderGraphV4Options::default()
    };
    let first = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &fixture.output,
        options.clone(),
    )
    .unwrap();
    let second = compile_provider_graph_v4(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &output_two,
        options,
    )
    .unwrap();
    assert_eq!(
        fs::read(first.block_copy_path).unwrap(),
        fs::read(second.block_copy_path).unwrap()
    );
    assert_eq!(
        fs::read(first.reference_manifest_path).unwrap(),
        fs::read(second.reference_manifest_path).unwrap()
    );
    assert_eq!(first.input_sha256, second.input_sha256);
    assert_eq!(first.heavy_bitmaps, second.heavy_bitmaps);
    assert!(!first.heavy_bitmaps.is_empty());
}
