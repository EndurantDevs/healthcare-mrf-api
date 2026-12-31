use super::super::*;
use super::support_tests::*;

#[test]
fn membership_validation_and_error_contract_cover_every_fail_closed_shape() {
    let temporary = tempfile::tempdir().unwrap();
    let mut ordinal = 0usize;
    let mut open = |bytes: Vec<u8>, format: &str, owners, members, globals| {
        ordinal += 1;
        let path = temporary.path().join(format!("artifact-{ordinal}"));
        let descriptor = descriptor_for_bytes(&path, &bytes, format, owners, members, globals);
        ValidatedArtifact::open(&descriptor)
    };

    let io_error = ProviderGraphV4Error::from(io::Error::other("io-error"));
    assert_eq!(io_error.to_string(), "io-error");
    assert!(io_error.source().is_some());
    let json_error =
        ProviderGraphV4Error::from(serde_json::from_slice::<Value>(b"not-json").unwrap_err());
    assert!(json_error.source().is_some());
    let invalid_error = invalid(String::from("invalid-data"));
    assert_eq!(invalid_error.to_string(), "invalid-data");
    assert!(invalid_error.source().is_none());

    for options in [
        ProviderGraphV4Options {
            member_page_bytes: 3,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            locator_page_bytes: 11,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            heavy_owner_member_threshold: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_set_patterns_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_source_owners_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_source_members_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_source_pages_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_source_bytes_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            online_group_npi_batch_size: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_group_npi_members_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_group_npi_locator_pages_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_group_npi_member_pages_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_group_npi_bytes_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_group_npi_batches_per_set: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            provider_expansion_rate_page_rows: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_provider_expansion_rate_rows: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_provider_expansion_provider_sets: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_online_provider_expansion_graph_batches: 0,
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_estimated_model_bytes: Some(0),
            ..ProviderGraphV4Options::default()
        },
        ProviderGraphV4Options {
            max_factor_edges: Some(0),
            ..ProviderGraphV4Options::default()
        },
    ] {
        assert!(options.validate().is_err());
    }

    let missing = V4MembershipArtifactDescriptor {
        path: temporary.path().join("missing"),
        metadata: V4MembershipMetadata {
            record_format: STANDARD_FORMAT.to_owned(),
            sha256: "00".repeat(32),
            byte_count: 0,
            owner_count: 0,
            member_count: 0,
            member_global_count: None,
            name: None,
            source_shard_id: None,
            shard_id: None,
        },
    };
    assert!(ValidatedArtifact::open(&missing)
        .err()
        .unwrap()
        .to_string()
        .contains("unavailable"));

    let empty_standard = standard_bytes(&[], &[]);
    let path = temporary.path().join("wrong-size");
    let mut wrong_size = descriptor_for_bytes(&path, &empty_standard, STANDARD_FORMAT, 0, 0, None);
    wrong_size.metadata.byte_count += 1;
    assert!(ValidatedArtifact::open(&wrong_size).is_err());
    let mut wrong_digest = wrong_size.clone();
    wrong_digest.metadata.byte_count -= 1;
    wrong_digest.metadata.sha256 = "00".repeat(32);
    assert!(ValidatedArtifact::open(&wrong_digest).is_err());

    assert!(open(Vec::new(), STANDARD_FORMAT, 0, 0, None).is_err());
    assert!(open(b"BADMAGIC".to_vec(), STANDARD_FORMAT, 0, 0, None).is_err());
    assert!(open(STANDARD_MAGIC.to_vec(), STANDARD_FORMAT, 0, 0, None).is_err());
    assert!(open(empty_standard.clone(), "wrong-format", 0, 0, None).is_err());
    let mut bad_version = empty_standard.clone();
    bad_version[8..12].copy_from_slice(&2u32.to_le_bytes());
    assert!(open(bad_version, STANDARD_FORMAT, 0, 0, None).is_err());

    let empty_dense = dense_bytes(&[], &[], &[]);
    assert!(open(DENSE_MAGIC.to_vec(), DENSE_FORMAT, 0, 0, Some(0)).is_err());
    assert!(open(empty_dense.clone(), "wrong-format", 0, 0, Some(0)).is_err());
    let mut bad_dense_version = empty_dense.clone();
    bad_dense_version[8..12].copy_from_slice(&2u32.to_le_bytes());
    assert!(open(bad_dense_version, DENSE_FORMAT, 0, 0, Some(0)).is_err());
    assert!(open(empty_dense.clone(), DENSE_FORMAT, 1, 0, Some(0)).is_err());
    assert!(open(empty_dense.clone(), DENSE_FORMAT, 0, 0, Some(1)).is_err());

    let owner = global(1, 1);
    let member = global(2, 1);
    assert!(open(
        standard_bytes(&[(owner, 0, 1)], &[]),
        STANDARD_FORMAT,
        1,
        0,
        None,
    )
    .is_err());
    assert!(open(
        dense_bytes(&[], &[member, member], &[]),
        DENSE_FORMAT,
        0,
        0,
        Some(2),
    )
    .is_err());
    assert!(open(
        standard_bytes(&[(owner, 0, 0), (owner, 0, 0)], &[]),
        STANDARD_FORMAT,
        2,
        0,
        None,
    )
    .is_err());
    assert!(open(
        standard_bytes(&[(owner, 1, 0)], &[]),
        STANDARD_FORMAT,
        1,
        0,
        None,
    )
    .is_err());
    assert!(open(
        standard_bytes(&[(owner, 0, 2)], &[member, member]),
        STANDARD_FORMAT,
        1,
        2,
        None,
    )
    .is_err());
    assert!(open(
        standard_bytes(&[(owner, 0, 0)], &[member]),
        STANDARD_FORMAT,
        1,
        1,
        None,
    )
    .is_err());
    assert!(open(
        dense_bytes(&[(owner, 0, 1)], &[member], &[1]),
        DENSE_FORMAT,
        1,
        1,
        Some(1),
    )
    .is_err());

    let valid_path = temporary.path().join("valid-empty");
    let valid_descriptor =
        descriptor_for_bytes(&valid_path, &empty_standard, STANDARD_FORMAT, 0, 0, None);
    let valid = ValidatedArtifact::open(&valid_descriptor).unwrap();
    assert!(valid.owner(0).is_err());
    assert!(valid.member_global(0).is_err());
    assert!(valid.dictionary_global(0).is_err());
    assert!(read_u32_le(&[], 0).is_err());
    assert!(read_u64_le(&[], 0).is_err());
    assert!(read_global_id(&[], 0).is_err());
}

#[test]
fn provider_set_map_rejects_every_ambiguous_coordinate_shape() {
    let temporary = tempfile::tempdir().unwrap();
    let mut ordinal = 0usize;
    let mut read = |payload: &str| {
        ordinal += 1;
        let path = temporary.path().join(format!("map-{ordinal}"));
        fs::write(&path, payload).unwrap();
        ProviderSetMap::read(&path)
    };
    for payload in [
        "",
        "not-hex\t0\n",
        "00000000000000000000000000000001\n",
        "00000000000000000000000000000001\tbad\n",
        "00000000000000000000000000000001\t0\textra\n",
        concat!(
            "00000000000000000000000000000001\t0\n",
            "00000000000000000000000000000001\t1\n"
        ),
        "00000000000000000000000000000001\t2\n",
        concat!(
            "00000000000000000000000000000001\t0\n",
            "00000000000000000000000000000002\t2\n"
        ),
    ] {
        assert!(read(payload).is_err(), "accepted map: {payload:?}");
    }
    let map = read(concat!(
        "00000000000000000000000000000001\t1\n",
        "00000000000000000000000000000002\t2\n"
    ))
    .unwrap();
    assert!(map.key(global(9, 9)).is_err());
    assert!(map.index(0).is_err());
    assert!(map.index(3).is_err());
}

#[test]
fn multi_component_and_empty_incidence_groups_preserve_exact_unions() {
    let temporary = tempfile::tempdir().unwrap();
    let sets = [global(1, 1), global(1, 2)];
    let components = [global(2, 1), global(2, 2), global(2, 3)];
    let groups = [global(3, 1), global(3, 2), global(3, 3)];
    let provider_npi = npi(1_234_567_890);
    let provider_npi_group = write_membership(
        &temporary.path().join("npi-group.sidecar"),
        "multi-shard",
        "provider_npi_group",
        groups.into_iter().map(|group| (provider_npi, group)),
        true,
    );
    let provider_npi_scope = write_npi_scope(
        &temporary.path().join("npi-scope.copy"),
        "multi-shard",
        &provider_npi_group,
    );
    let shard = V4ProviderGraphShardDescriptor {
        shard_id: "multi-shard".to_owned(),
        provider_set_component: write_membership(
            &temporary.path().join("set-component.sidecar"),
            "multi-shard",
            "provider_set_component",
            [(sets[0], components[0]), (sets[1], components[1])],
            true,
        ),
        provider_component_group: write_membership(
            &temporary.path().join("component-group.sidecar"),
            "multi-shard",
            "provider_component_group",
            [
                (components[0], groups[0]),
                (components[0], groups[1]),
                (components[1], groups[0]),
                (components[2], groups[2]),
            ],
            true,
        ),
        provider_group_npi: write_membership(
            &temporary.path().join("group-npi.sidecar"),
            "multi-shard",
            "provider_group_npi",
            groups.into_iter().map(|group| (group, provider_npi)),
            true,
        ),
        provider_npi_group,
        provider_npi_scope,
        provider_group_tax_identity: write_missing_tax_identity(
            &temporary.path().join("group-tax-identity.sidecar"),
            "multi-shard",
            groups,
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

    assert_eq!(model.observe.multi_component_group_count, 1);
    assert_eq!(model.observe.multi_component_group_union_count, 1);
    assert_eq!(model.observe.empty_incidence_group_count, 1);
    assert_eq!(
        model.pattern_sets[model.group_patterns[0] as usize],
        vec![0, 1]
    );
    assert!(model.pattern_sets[model.group_patterns[2] as usize].is_empty());
    assert_eq!(model.provider_set_audit_npis.len(), 2);
}

#[test]
fn member_only_globals_have_a_separate_dictionary_allowance() {
    let fixture = shared_pattern_fixture(2, 2);
    let estimate = |shard: &V4ProviderGraphShardDescriptor| {
        resource_admission_preflight(
            std::slice::from_ref(shard),
            &fixture.provider_map,
            &ProviderGraphV4Options::default(),
        )
        .unwrap()
        .summary
        .base_estimated_model_bytes
    };
    let mut shard = fixture.shard.clone();
    let baseline = estimate(&shard);
    // Referenced groups need model dictionaries even when they have no
    // corresponding group/NPI owner; owner counts are deliberately fixed.
    let globals = shard
        .provider_component_group
        .metadata
        .member_global_count
        .unwrap();
    shard.provider_component_group.metadata.member_global_count = Some(globals + 100);
    assert_eq!(estimate(&shard) - baseline, 100 * 256);
    let dense = estimate(&shard);
    shard.provider_component_group.metadata.member_count = globals + 200;
    shard.provider_component_group.metadata.member_global_count = None;
    assert!(estimate(&shard) >= dense + 100 * 256);
    let standard = estimate(&shard);
    shard.provider_component_group.metadata.record_format = STANDARD_FORMAT.to_owned();
    shard.provider_component_group.metadata.member_global_count = Some(0);
    assert_eq!(estimate(&shard), standard);
}

#[test]
fn factor_loading_and_resource_admission_reject_ambiguous_metadata() {
    let fixture = independent_fixture();
    let mut sink = |_event: &V4ProgressEvent| {};

    let mut progress = ProgressReporter::new(&mut sink);
    assert!(load_raw_factors(&[], &mut progress).is_err());
    assert!(resource_admission_preflight(
        &[],
        &fixture.provider_map,
        &ProviderGraphV4Options::default(),
    )
    .is_err());

    let mut blank = fixture.shard.clone();
    blank.shard_id = "   ".to_owned();
    let mut progress = ProgressReporter::new(&mut sink);
    assert!(load_raw_factors(&[blank], &mut progress).is_err());

    let mut progress = ProgressReporter::new(&mut sink);
    assert!(load_raw_factors(
        &[fixture.shard.clone(), fixture.shard.clone()],
        &mut progress,
    )
    .is_err());

    let mut contradictory = fixture.shard.clone();
    contradictory.provider_set_component.metadata.shard_id = Some("other".to_owned());
    let mut progress = ProgressReporter::new(&mut sink);
    assert!(load_raw_factors(&[contradictory], &mut progress).is_err());

    let mut mismatched = fixture.shard.clone();
    mismatched.provider_set_component.metadata.source_shard_id = Some("other".to_owned());
    let mut progress = ProgressReporter::new(&mut sink);
    assert!(load_raw_factors(&[mismatched], &mut progress).is_err());

    let mut progress_overflow = fixture.shard.clone();
    progress_overflow.provider_group_npi.metadata.member_count = u64::MAX;
    let mut progress = ProgressReporter::new(&mut sink);
    assert!(load_raw_factors(&[progress_overflow], &mut progress).is_err());

    let admitted = resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &ProviderGraphV4Options::default(),
    )
    .unwrap();
    let membership_edges = [
        &fixture.shard.provider_set_component,
        &fixture.shard.provider_component_group,
        &fixture.shard.provider_group_npi,
        &fixture.shard.provider_npi_group,
    ]
    .iter()
    .map(|artifact| artifact.metadata.member_count)
    .sum::<u64>();
    let membership_owners = [
        &fixture.shard.provider_set_component,
        &fixture.shard.provider_component_group,
        &fixture.shard.provider_group_npi,
        &fixture.shard.provider_npi_group,
    ]
    .iter()
    .map(|artifact| artifact.metadata.owner_count)
    .sum::<u64>();
    assert_eq!(
        admitted.summary.factor_edge_count,
        membership_edges + fixture.shard.provider_group_tax_identity.metadata.row_count
    );
    assert_eq!(
        admitted.summary.factor_owner_count,
        membership_owners
            + fixture
                .shard
                .provider_group_tax_identity
                .metadata
                .provider_group_count
    );
    assert_eq!(
        admitted.summary.tax_identity_merge_bitmap_upper_bound_bytes,
        fixture
            .shard
            .provider_group_tax_identity
            .metadata
            .provider_group_count
    );
    assert_eq!(
        admitted
            .summary
            .tax_identity_source_ordinal_upper_bound_bytes,
        TAX_SOURCE_ORDINAL_FIXED_UPPER_BOUND_BYTES
            + (fixture.shard.shard_id.len() as u64) * TAX_SOURCE_IDENTITY_COPY_UPPER_BOUND
    );

    let mut high_shard_factors = Vec::new();
    for ordinal in 0..9 {
        let mut shard = fixture.shard.clone();
        shard.shard_id = format!("disjoint-{ordinal}");
        shard
            .provider_group_tax_identity
            .metadata
            .provider_group_count = 10_000;
        shard.provider_group_tax_identity.metadata.row_count = 10_000;
        shard.provider_group_tax_identity.path = temporary_missing_path(fixture._temporary.path());
        high_shard_factors.push(shard);
    }
    let high_shard_admission = resource_admission_preflight(
        &high_shard_factors,
        &fixture.provider_map,
        &ProviderGraphV4Options::default(),
    )
    .unwrap();
    assert_eq!(
        high_shard_admission
            .summary
            .tax_identity_merge_bitmap_upper_bound_bytes,
        180_000
    );
    let pre_tax_limit = high_shard_admission
        .summary
        .estimated_peak_bytes
        .checked_sub(
            high_shard_admission
                .summary
                .tax_identity_merge_bitmap_upper_bound_bytes,
        )
        .and_then(|value| {
            value.checked_sub(
                high_shard_admission
                    .summary
                    .tax_identity_source_ordinal_upper_bound_bytes,
            )
        })
        .unwrap();
    let adversarial_output = fixture._temporary.path().join("adversarial-output");
    let failure = compile_provider_graph_v4(
        &high_shard_factors,
        &fixture.provider_map,
        &adversarial_output,
        ProviderGraphV4Options {
            max_estimated_model_bytes: Some(pre_tax_limit),
            ..ProviderGraphV4Options::default()
        },
    )
    .unwrap_err();
    assert!(failure.to_string().contains("resource_admission"));
    assert!(fs::read_dir(adversarial_output).unwrap().next().is_none());
    let pre_projection_limit = high_shard_admission
        .summary
        .estimated_peak_bytes
        .checked_sub(
            high_shard_admission
                .summary
                .tax_identity_projection_upper_bound_bytes,
        )
        .unwrap();
    let projection_output = fixture._temporary.path().join("projection-output");
    let failure = compile_provider_graph_v4(
        &high_shard_factors,
        &fixture.provider_map,
        &projection_output,
        ProviderGraphV4Options {
            max_estimated_model_bytes: Some(pre_projection_limit),
            ..ProviderGraphV4Options::default()
        },
    )
    .unwrap_err();
    assert!(failure.to_string().contains("resource_admission"));
    assert!(fs::read_dir(projection_output).unwrap().next().is_none());

    let limited_edges = ProviderGraphV4Options {
        max_factor_edges: Some(1),
        ..ProviderGraphV4Options::default()
    };
    assert!(resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &limited_edges,
    )
    .is_err());
    let limited_memory = ProviderGraphV4Options {
        max_estimated_model_bytes: Some(1),
        ..ProviderGraphV4Options::default()
    };
    assert!(resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &fixture.provider_map,
        &limited_memory,
    )
    .is_err());
    assert!(resource_admission_preflight(
        std::slice::from_ref(&fixture.shard),
        &temporary_missing_path(fixture._temporary.path()),
        &ProviderGraphV4Options::default(),
    )
    .is_err());

    for field in ["bytes", "edges", "owners"] {
        let mut overflow = fixture.shard.clone();
        let artifacts = [
            &mut overflow.provider_set_component,
            &mut overflow.provider_component_group,
            &mut overflow.provider_group_npi,
            &mut overflow.provider_npi_group,
        ];
        for artifact in artifacts {
            match field {
                "bytes" => artifact.metadata.byte_count = u64::MAX,
                "edges" => artifact.metadata.member_count = u64::MAX,
                "owners" => artifact.metadata.owner_count = u64::MAX,
                _ => unreachable!(),
            }
        }
        assert!(resource_admission_preflight(
            &[overflow],
            &fixture.provider_map,
            &ProviderGraphV4Options::default(),
        )
        .is_err());
    }

    let mut tax_edge_overflow = fixture.shard.clone();
    tax_edge_overflow
        .provider_group_tax_identity
        .metadata
        .row_count = u64::MAX;
    assert!(resource_admission_preflight(
        &[tax_edge_overflow],
        &fixture.provider_map,
        &ProviderGraphV4Options::default(),
    )
    .is_err());
    let mut tax_owner_overflow = fixture.shard.clone();
    tax_owner_overflow
        .provider_group_tax_identity
        .metadata
        .provider_group_count = u64::MAX;
    assert!(resource_admission_preflight(
        &[tax_owner_overflow],
        &fixture.provider_map,
        &ProviderGraphV4Options::default(),
    )
    .is_err());
}
