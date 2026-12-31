use super::super::*;
use super::support_tests::*;

#[test]
fn factor_quotient_has_exact_direct_parity_without_flat_expansion() {
    let fixture = shared_pattern_fixture(64, 16);
    let mut sink = |_event: &V4ProgressEvent| {};
    let mut progress = ProgressReporter::new(&mut sink);
    let mut raw = load_raw_factors(std::slice::from_ref(&fixture.shard), &mut progress).unwrap();
    let provider_sets = ProviderSetMap::read(&fixture.provider_map).unwrap();
    let mut admission = resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &ProviderGraphV4Options::default(),
    )
    .unwrap();
    let model = build_graph_model(
        &mut raw,
        &provider_sets,
        &mut progress,
        &mut admission,
        &ProviderGraphV4Options::default(),
    )
    .unwrap();
    assert_eq!(raw.set_components.capacity(), 0);
    assert_eq!(raw.component_groups.capacity(), 0);
    assert_eq!(raw.group_npis.capacity(), 0);
    assert!(model.component_globals.capacity() <= 2 * model.component_globals.len());
    assert_eq!(model.pattern_sets.len(), 1);
    assert_eq!(model.pattern_groups[0].len(), 64);
    assert_eq!(model.pattern_sets[0], (1..=16).collect::<Vec<_>>());
    let mut scratch = Vec::new();
    for (group, components) in model.group_components.iter().enumerate() {
        sorted_union_into(
            components
                .iter()
                .map(|component| model.component_sets[*component as usize].as_slice()),
            &mut scratch,
        );
        assert_eq!(
            scratch, model.pattern_sets[model.group_patterns[group] as usize],
            "pattern projection changed exact group/set incidence"
        );
    }
    assert_eq!(model.npi_groups[0].len(), 64);
    assert_eq!(model.npi_patterns[0], vec![0]);
}

#[test]
fn repeated_multi_component_tuple_is_unioned_and_charged_once() {
    let temporary = tempfile::tempdir().unwrap();
    let sets = [global(1, 1), global(1, 2)];
    let components = [global(2, 1), global(2, 2)];
    let groups = (0..64)
        .map(|index| global(3, index + 1))
        .collect::<Vec<_>>();
    let provider_npi = npi(1_234_567_890);
    let provider_npi_group = write_membership(
        &temporary.path().join("npi-group.sidecar"),
        "tuple-cache",
        "provider_npi_group",
        groups.iter().copied().map(|group| (provider_npi, group)),
        true,
    );
    let provider_npi_scope = write_npi_scope(
        &temporary.path().join("npi-scope.copy"),
        "tuple-cache",
        &provider_npi_group,
    );
    let shard = V4ProviderGraphShardDescriptor {
        shard_id: "tuple-cache".to_owned(),
        provider_set_component: write_membership(
            &temporary.path().join("set-component.sidecar"),
            "tuple-cache",
            "provider_set_component",
            [(sets[0], components[0]), (sets[1], components[1])],
            true,
        ),
        provider_component_group: write_membership(
            &temporary.path().join("component-group.sidecar"),
            "tuple-cache",
            "provider_component_group",
            groups
                .iter()
                .copied()
                .map(|group| (components[0], group))
                .chain(groups.iter().copied().map(|group| (components[1], group))),
            true,
        ),
        provider_group_npi: write_membership(
            &temporary.path().join("group-npi.sidecar"),
            "tuple-cache",
            "provider_group_npi",
            groups.iter().copied().map(|group| (group, provider_npi)),
            true,
        ),
        provider_npi_group,
        provider_npi_scope,
        provider_group_tax_identity: write_missing_tax_identity(
            &temporary.path().join("group-tax-identity.sidecar"),
            "tuple-cache",
            groups.iter().copied(),
        ),
    };
    let provider_map = temporary.path().join("provider-map.copy");
    write_provider_map(&provider_map, &sets, 0);
    let mut sink = |_event: &V4ProgressEvent| {};
    let mut progress = ProgressReporter::new(&mut sink);
    let mut raw = load_raw_factors(std::slice::from_ref(&shard), &mut progress).unwrap();
    let provider_sets = ProviderSetMap::read(&provider_map).unwrap();
    let mut admission = resource_admission_preflight(
        std::slice::from_ref(&shard),
        &provider_map,
        &ProviderGraphV4Options::default(),
    )
    .unwrap();
    let model = build_graph_model(
        &mut raw,
        &provider_sets,
        &mut progress,
        &mut admission,
        &ProviderGraphV4Options::default(),
    )
    .unwrap();

    assert_eq!(model.observe.multi_component_group_count, 64);
    assert_eq!(model.observe.multi_component_group_union_count, 1);
    assert_eq!(model.observe.component_tuple_pattern_cache_owner_count, 1);
    assert_eq!(model.observe.component_tuple_pattern_cache_member_count, 2);
    assert_eq!(model.observe.group_set_expansion_edge_visits, 2);
    assert_eq!(model.observe.group_set_incidence_count, 128);
    assert!(model.group_patterns.iter().all(|pattern| *pattern == 0));
}

#[test]
fn prefix_override_prescreen_skips_ordinary_sets_and_keeps_group_first_order() {
    let fixture = independent_fixture();
    let options = ProviderGraphV4Options {
        npi_prefix_target: 3,
        ..ProviderGraphV4Options::default()
    };
    let mut admission = resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &options,
    )
    .unwrap();
    let ordinary_groups = (0..4_000u32).collect::<Vec<_>>();
    let ordinary_set_count = 128usize;
    let ordinary_plan = derive_npi_prefix_overrides(
        NpiPrefixInputs {
            set_base: 0,
            set_components: &vec![vec![0]; ordinary_set_count],
            component_groups: std::slice::from_ref(&ordinary_groups),
            set_patterns: &vec![vec![0]; ordinary_set_count],
            pattern_groups: std::slice::from_ref(&ordinary_groups),
            group_npis: &vec![vec![9]; ordinary_groups.len()],
        },
        &options,
        &mut admission,
    )
    .unwrap();
    assert_eq!(ordinary_plan.group_unsafe_set_count, 0);
    assert_eq!(ordinary_plan.physical_unsafe_set_count, 0);
    assert_eq!(ordinary_plan.groups_to_target.len(), ordinary_set_count);
    assert!(ordinary_plan.group_merge_member_visits > 0);
    assert!(ordinary_plan.metadata.is_empty());
    assert_eq!(ordinary_plan.worst_online_provider_set_key, Some(0));
    assert_eq!(ordinary_plan.worst_online_group_work_bound, 4_000);
    assert_eq!(ordinary_plan.worst_online_prefix_member_count, 1);
    assert_eq!(ordinary_plan.worst_online_group_npi_work.batches, 1);
    assert_eq!(ordinary_plan.worst_online_group_npi_work.member_work(), 2);
    assert_eq!(
        ordinary_plan.worst_online_prefix_member_digest,
        Some(npi_prefix_digest(&[9]))
    );
    assert_eq!(ordinary_plan.worst_online_probe_merge_member_visits, 0);

    let high_groups = (0..5_000u32).collect::<Vec<_>>();
    let mut group_npis = vec![vec![9]; high_groups.len()];
    group_npis[4_096] = vec![2];
    group_npis[4_097] = vec![7];
    let mut high_admission = resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &options,
    )
    .unwrap();
    let high_plan = derive_npi_prefix_overrides(
        NpiPrefixInputs {
            set_base: 11,
            set_components: &[vec![0]],
            component_groups: std::slice::from_ref(&high_groups),
            set_patterns: &[vec![0]],
            pattern_groups: std::slice::from_ref(&high_groups),
            group_npis: &group_npis,
        },
        &options,
        &mut high_admission,
    )
    .unwrap();
    assert_eq!(high_plan.group_unsafe_set_count, 1);
    assert_eq!(high_plan.physical_unsafe_set_count, 1);
    assert_eq!(high_plan.metadata.len(), 1);
    assert_eq!(high_plan.lists[0], vec![9, 2, 7]);
    assert_eq!(high_plan.metadata[0].0, 11);
    assert_eq!(high_plan.metadata[0].1, 3);
    assert_eq!(high_plan.metadata[0].2, npi_prefix_digest(&[9, 2, 7]));
    assert_eq!(high_plan.groups_to_target, vec![4_098]);
    assert_eq!(high_plan.worst_provider_set_key, Some(11));
    assert_eq!(high_plan.worst_groups_to_target, 4_098);
    assert!(high_plan.worst_provider_set_uses_override);
    assert_eq!(high_plan.worst_prefix_member_count, 3);
    assert_eq!(
        high_plan.worst_prefix_member_digest,
        Some(npi_prefix_digest(&[9, 2, 7]))
    );
    assert!(
        high_plan.maximum_group_npi_member_work >= high_plan.worst_group_npi_work.member_work()
    );
    assert!(
        high_plan.maximum_group_npi_locator_page_work
            >= high_plan.worst_group_npi_work.locator_pages
    );
    assert!(
        high_plan.maximum_group_npi_member_page_work >= high_plan.worst_group_npi_work.member_pages
    );
    assert!(high_plan.maximum_group_npi_byte_work >= high_plan.worst_group_npi_work.byte_work());
    assert!(high_plan.maximum_group_npi_batch_work >= high_plan.worst_group_npi_work.batches);
    assert_eq!(high_plan.worst_online_provider_set_key, None);
    assert!(high_plan.group_merge_member_visits > 4_096);
}

#[test]
fn early_complete_prefix_is_safe_despite_total_group_degree() {
    let fixture = independent_fixture();
    let options = ProviderGraphV4Options::default();
    let mut admission = resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &options,
    )
    .unwrap();
    let groups = (0..4_097u32).collect::<Vec<_>>();
    let group_npis = groups
        .iter()
        .map(|group| vec![group * 2, group * 2 + 1])
        .collect::<Vec<_>>();
    let plan = derive_npi_prefix_overrides(
        NpiPrefixInputs {
            set_base: 0,
            set_components: &[vec![0]],
            component_groups: std::slice::from_ref(&groups),
            set_patterns: &[vec![0]],
            pattern_groups: std::slice::from_ref(&groups),
            group_npis: &group_npis,
        },
        &options,
        &mut admission,
    )
    .unwrap();

    assert_eq!(plan.groups_to_target, vec![101]);
    assert_eq!(plan.group_unsafe_set_count, 0);
    assert_eq!(plan.physical_unsafe_set_count, 0);
    assert!(plan.metadata.is_empty());
}

#[test]
fn physical_work_budget_forces_sparse_override_before_online_traversal() {
    let fixture = independent_fixture();
    let options = ProviderGraphV4Options {
        npi_prefix_target: 3,
        max_online_source_members_per_set: 1,
        ..ProviderGraphV4Options::default()
    };
    let mut admission = resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &options,
    )
    .unwrap();
    let groups = (0..10u32).collect::<Vec<_>>();
    let group_npis = (0..10u32).map(|npi_key| vec![npi_key]).collect::<Vec<_>>();
    let owner_count = 50_001usize;
    let owner_factors = vec![vec![0]; owner_count];
    let plan = derive_npi_prefix_overrides(
        NpiPrefixInputs {
            set_base: 0,
            set_components: &owner_factors,
            component_groups: std::slice::from_ref(&groups),
            set_patterns: &owner_factors,
            pattern_groups: std::slice::from_ref(&groups),
            group_npis: &group_npis,
        },
        &options,
        &mut admission,
    )
    .unwrap();
    assert_eq!(plan.group_unsafe_set_count, 0);
    assert_eq!(plan.physical_unsafe_set_count, owner_count as u64);
    assert!(plan.groups_to_target.iter().all(|count| *count == 3));
    assert_eq!(plan.lists[0], vec![0, 1, 2]);
    assert_eq!(plan.metadata.len(), owner_count);
    assert!(plan.maximum_source_member_work > 1);
    assert_eq!(
        pages_for_owner_prefixes(&[0, 1], &group_npis, &[0, 1, 2], 1, 1),
        2
    );
}

#[test]
fn second_hop_work_accounts_exact_pages_dictionary_and_byte_admission() {
    let fixture = independent_fixture();
    let options = ProviderGraphV4Options {
        member_page_bytes: 16,
        locator_page_bytes: 24,
        online_group_npi_batch_size: 2,
        npi_prefix_target: 3,
        max_online_group_npi_bytes_per_set: 87,
        ..ProviderGraphV4Options::default()
    };
    let mut admission = resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &options,
    )
    .unwrap();
    let plan = derive_npi_prefix_overrides(
        NpiPrefixInputs {
            set_base: 0,
            set_components: &[vec![0]],
            component_groups: &[vec![0, 1]],
            set_patterns: &[vec![0]],
            pattern_groups: &[vec![0, 1]],
            group_npis: &[vec![0, 1], vec![1, 2]],
        },
        &options,
        &mut admission,
    )
    .unwrap();

    assert_eq!(plan.group_unsafe_set_count, 0);
    assert_eq!(plan.physical_unsafe_set_count, 1);
    assert_eq!(plan.maximum_group_npi_member_work, 7);
    assert_eq!(plan.maximum_group_npi_locator_page_work, 1);
    assert_eq!(plan.maximum_group_npi_member_page_work, 1);
    assert_eq!(plan.maximum_group_npi_byte_work, 88);
    assert_eq!(plan.maximum_group_npi_batch_work, 1);
    assert_eq!(plan.metadata.len(), 1);
    assert_eq!(plan.lists[0], vec![0, 1, 2]);
    assert_eq!(plan.worst_group_npi_work.relation_members, 4);
    assert_eq!(plan.worst_group_npi_work.dictionary_members, 3);
}

#[test]
fn second_hop_batch_cap_overrides_the_129th_group_owner() {
    let fixture = independent_fixture();
    let options = ProviderGraphV4Options {
        npi_prefix_target: 129,
        ..ProviderGraphV4Options::default()
    };
    let mut admission = resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &options,
    )
    .unwrap();
    let groups = (0..129u32).collect::<Vec<_>>();
    let group_npis = groups
        .iter()
        .copied()
        .map(|npi_key| vec![npi_key])
        .collect::<Vec<_>>();
    let plan = derive_npi_prefix_overrides(
        NpiPrefixInputs {
            set_base: 0,
            set_components: &[vec![0]],
            component_groups: std::slice::from_ref(&groups),
            set_patterns: &[vec![0]],
            pattern_groups: std::slice::from_ref(&groups),
            group_npis: &group_npis,
        },
        &options,
        &mut admission,
    )
    .unwrap();

    assert_eq!(plan.group_unsafe_set_count, 0);
    assert_eq!(plan.physical_unsafe_set_count, 1);
    assert_eq!(plan.maximum_group_npi_batch_work, 5);
    assert_eq!(plan.metadata.len(), 1);
    assert_eq!(plan.lists[0].len(), 129);
    assert!(
        plan.maximum_group_npi_member_work < options.max_online_group_npi_members_per_set as u64
    );
    assert!(plan.maximum_group_npi_byte_work < options.max_online_group_npi_bytes_per_set);
}
