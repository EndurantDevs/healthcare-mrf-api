// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::*;

#[test]
fn online_source_work_charges_heavy_bitmap_fragments_without_locator_pages() {
    let options = ProviderGraphV4Options {
        heavy_owner_member_threshold: 64,
        heavy_bitmap_minimum_savings_bytes: 1,
        member_page_bytes: 128,
        locator_page_bytes: 128,
        max_set_patterns_per_set: 1024,
        ..Default::default()
    };

    let dense_patterns: Vec<u32> = (0..128).collect();
    let set_patterns = vec![dense_patterns.clone(), vec![0]];
    let set_components = vec![vec![0], vec![0]];
    let pattern_groups: Vec<Vec<u32>> = (0..128).map(|idx| vec![idx]).collect();
    let component_groups = vec![vec![0]];

    let set_patterns_physical =
        relation_physical_layout("set_patterns", 0, &set_patterns, &options).unwrap();
    let set_components_physical =
        relation_physical_layout("set_components", 0, &set_components, &options).unwrap();
    let pattern_groups_physical =
        relation_physical_layout("pattern_groups", 0, &pattern_groups, &options).unwrap();
    let component_groups_physical =
        relation_physical_layout("component_groups", 0, &component_groups, &options).unwrap();

    let heavy_plan = set_patterns_physical.heavy_plans[0]
        .expect("dense set_patterns owner should select heavy bitmap");
    assert!(set_patterns_physical.heavy_plans[1].is_none());
    assert_eq!(set_patterns_physical.regular_member_offsets[1], 0);

    let expected_heavy_fragments = heavy_prefix_fragment_count(
        heavy_plan,
        &dense_patterns,
        dense_patterns.len(),
        aligned_page_bytes(options.member_page_bytes, 4),
    )
    .unwrap();
    let work_heavy = online_source_work(
        SourceWorkInputs {
            set_index: 0,
            patterns: &set_patterns[0],
            components: &set_components[0],
            set_patterns_physical: &set_patterns_physical,
            set_components_physical: &set_components_physical,
            pattern_groups_physical: &pattern_groups_physical,
            component_groups_physical: &component_groups_physical,
            pattern_groups: &pattern_groups,
            component_groups: &component_groups,
        },
        &options,
    )
    .unwrap();
    let (hop_locators, hop_members) = provider_graph_v4_admission::physical_owner_prefix_pages(
        &set_patterns[0],
        &pattern_groups,
        &pattern_groups_physical,
        options.max_online_group_keys_per_set.saturating_add(1),
        aligned_page_bytes(options.member_page_bytes, 4),
    )
    .unwrap();
    assert_eq!(
        work_heavy.pages,
        expected_heavy_fragments + hop_locators + hop_members
    );
}

#[test]
fn derive_npi_prefix_overrides_rejects_under_budget_before_large_allocation() {
    let options = ProviderGraphV4Options::default();
    let set_components = vec![vec![0]; 64];
    let component_groups = vec![vec![0]];
    let set_patterns = vec![vec![0]; 64];
    let pattern_groups = vec![vec![0]];
    let group_npis = vec![vec![0, 1, 2, 3]];
    let summary = V4ResourceAdmissionSummary {
        formula: "test".to_owned(),
        input_factor_bytes: 0,
        provider_set_key_map_bytes: 0,
        factor_edge_count: 1,
        factor_owner_count: 1,
        tax_identity_merge_bitmap_upper_bound_bytes: 0,
        tax_identity_source_ordinal_upper_bound_bytes: 0,
        tax_identity_projection_upper_bound_bytes: 0,
        base_estimated_model_bytes: 0,
        derived_projection_bytes: 0,
        tax_identity_projection_bytes: 0,
        retained_scratch_high_water_bytes: 0,
        bounded_emission_buffer_bytes: 0,
        estimated_peak_bytes: 0,
        max_estimated_model_bytes: Some(128),
        max_factor_edges: None,
    };
    let mut admission = ResourceAdmissionTracker {
        summary,
        tax_identity_projection_reconciled: true,
    };
    let err = match derive_npi_prefix_overrides(
        NpiPrefixInputs {
            set_base: 0,
            set_components: &set_components,
            component_groups: &component_groups,
            set_patterns: &set_patterns,
            pattern_groups: &pattern_groups,
            group_npis: &group_npis,
        },
        &options,
        &mut admission,
    ) {
        Ok(_) => panic!("expected resource_admission error"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("resource_admission"));
}

#[test]
fn pattern_selection_releases_unused_prefix_capacity_and_reports_caps() {
    let options = ProviderGraphV4Options {
        max_npi_prefix_override_owners: 1,
        max_npi_prefix_override_bytes: 64,
        max_set_components_per_fallback_set: 2,
        ..Default::default()
    };

    let mut model = GraphModel {
        set_base: 0,
        group_globals: vec![[1; 16]],
        component_globals: vec![[2; 16]],
        pattern_digests: vec![[3; 32]],
        npis: vec![1_000_000_001],
        provider_set_audit_npis: vec![(0, 0, 1_000_000_001)],
        set_components: vec![vec![0], vec![0]],
        component_sets: vec![vec![0, 1]],
        component_groups: vec![vec![0]],
        group_components: vec![vec![0]],
        npi_groups: vec![vec![0]],
        group_npis: vec![vec![0]],
        group_patterns: vec![0],
        pattern_groups: vec![vec![0]],
        pattern_sets: vec![vec![0, 1]],
        set_patterns: vec![vec![0], vec![0]],
        npi_patterns: vec![vec![0]],
        set_npi_prefix_overrides: vec![vec![0; 16], vec![0; 16]],
        provider_set_npi_prefix_override_metadata: vec![(1, 16, [9; 32])],
        npi_prefix_complete_member_count: 32,
        npi_prefix_complete_encoded_bytes: 256,
        npi_prefix_complete_projection_encoded_bytes: 512,
        npi_prefix_complete_eligible: false,
        npi_prefix_sparse_eligible: false,
        npi_prefix_sparse_owner_count: 3,
        npi_prefix_sparse_member_count: 48,
        npi_prefix_sparse_raw_bytes: 192,
        npi_prefix_sparse_projection_encoded_bytes: 384,
        observe: V4ObserveCounters::default(),
    };
    let mut observe = V4ObserveCounters {
        unsafe_pattern_component_set_count: 2,
        maximum_components_per_pattern_overflow_set: 9,
        ..Default::default()
    };

    let empty_taxonomy = V4InferredTaxonomyProjection {
        rows: Vec::new(),
        encoded_bytes: 0,
        eligible: true,
        rejection: None,
    };
    let err = choose_complete_layout(100, false, 90, false, || {
        dual_ineligibility_summary(&model, &observe, &empty_taxonomy, &empty_taxonomy, &options)
    })
    .unwrap_err();
    let message = err.to_string();
    assert!(message.contains("V4 graph has no bounded complete online representation"));
    assert!(
        message.contains("direct:npi_prefix_complete_projection_encoded_bytes=512 > max_npi_prefix_override_bytes=64")
    );
    assert!(message.contains("pattern:unsafe_pattern_component_set_count=2"));
    assert!(message.contains("max_set_components_per_fallback_set=2"));
    assert!(message
        .contains("pattern:npi_prefix_sparse_owner_count=3 > max_npi_prefix_override_owners=1"));
    assert!(message
        .contains("pattern:npi_prefix_sparse_raw_bytes=192 > max_npi_prefix_override_bytes=64"));

    select_npi_prefix_projection(&mut model, &mut observe, ProviderGraphV4Layout::Pattern).unwrap();
    assert!(model.set_npi_prefix_overrides[0].is_empty());
    assert_eq!(model.set_npi_prefix_overrides[0].capacity(), 0);
    assert_eq!(model.set_npi_prefix_overrides[1].len(), 16);
}
