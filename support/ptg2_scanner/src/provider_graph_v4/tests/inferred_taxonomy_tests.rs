use super::super::*;
use super::support_tests::*;

#[test]
fn inferred_taxonomy_memory_is_authenticated_and_admitted_before_projection() {
    let temporary = tempfile::tempdir().unwrap();
    let scope_sha256 = hex(&[9; 32]);
    let scope = ProviderGraphV4NpiScopeInput {
        format: NPI_SCOPE_FORMAT.to_owned(),
        row_count: 1,
        source_owner_count: 1,
        input_byte_count: 0,
        input_sha256: hex(&[0; 32]),
        output_byte_count: 0,
        output_sha256: scope_sha256.clone(),
        output_path: temporary.path().join("unused.copy"),
    };
    let input = one_rule_taxonomy_input(
        &temporary.path().join("taxonomy-members.u32le"),
        &0u32.to_le_bytes(),
        &scope_sha256,
    );

    let mut corrupted = input.clone();
    corrupted.members.sha256 = hex(&[0; 32]);
    let mut tiny = blank_admission(Some(1));
    let error = read_inferred_taxonomy_model(&corrupted, &scope, 1, &mut tiny).unwrap_err();
    assert!(error.to_string().contains("checksum changed"));
    assert_eq!(tiny.summary.derived_projection_bytes, 0);

    let mut admitted = blank_admission(None);
    let model = read_inferred_taxonomy_model(&input, &scope, 1, &mut admitted).unwrap();
    assert_eq!(model.rules.len(), 1);
    assert!(admitted.summary.derived_projection_bytes >= ESTIMATED_VEC_OWNER_BYTES);
    assert!(admitted.summary.retained_scratch_high_water_bytes >= 4);
    reserve_inferred_taxonomy_projection_memory(
        &[vec![0, 1]],
        &model,
        &ProviderGraphV4Options::default(),
        &mut admitted,
    )
    .unwrap();
    let exact_peak = admitted.summary.estimated_peak_bytes;
    assert!(admitted.summary.derived_projection_bytes > input.members.byte_count);
    assert!(
        admitted.summary.retained_scratch_high_water_bytes
            >= 2 * ESTIMATED_PATTERN_POSTING_SCRATCH_BYTES
    );

    let mut limited = blank_admission(Some(exact_peak - 1));
    let limited_model = read_inferred_taxonomy_model(&input, &scope, 1, &mut limited).unwrap();
    let error = reserve_inferred_taxonomy_projection_memory(
        &[vec![0, 1]],
        &limited_model,
        &ProviderGraphV4Options::default(),
        &mut limited,
    )
    .unwrap_err();
    assert!(error.to_string().contains("resource_admission"));
}

#[test]
fn inferred_taxonomy_rejects_contract_envelope_and_member_boundaries() {
    assert!(strict_u32le_members(&[0], 1).is_err());
    assert!(strict_u32le_members(&0u32.to_le_bytes(), 0).is_err());
    let duplicate_members = [0u32.to_le_bytes(), 0u32.to_le_bytes()].concat();
    assert!(strict_u32le_members(&duplicate_members, 1).is_err());

    let temporary = tempfile::tempdir().unwrap();
    let scope_sha256 = hex(&[9; 32]);
    let scope = ProviderGraphV4NpiScopeInput {
        format: NPI_SCOPE_FORMAT.to_owned(),
        row_count: 1,
        source_owner_count: 1,
        input_byte_count: 0,
        input_sha256: hex(&[0; 32]),
        output_byte_count: 0,
        output_sha256: scope_sha256.clone(),
        output_path: temporary.path().join("unused.copy"),
    };
    let input = one_rule_taxonomy_input(
        &temporary.path().join("taxonomy-members.u32le"),
        &0u32.to_le_bytes(),
        &scope_sha256,
    );

    let mut incompatible = input.clone();
    incompatible.contract = "other".to_owned();
    assert!(
        read_inferred_taxonomy_model(&incompatible, &scope, 1, &mut blank_admission(None),)
            .is_err()
    );

    let mut missing = input.clone();
    missing.members.path = temporary.path().join("missing.u32le");
    assert!(
        read_inferred_taxonomy_model(&missing, &scope, 1, &mut blank_admission(None))
            .unwrap_err()
            .to_string()
            .contains("unavailable")
    );

    let mut wrong_size = input.clone();
    wrong_size.members.byte_count += 4;
    wrong_size.rules[0].member_count += 1;
    wrong_size.rules[0].member_byte_count += 4;
    assert!(
        read_inferred_taxonomy_model(&wrong_size, &scope, 2, &mut blank_admission(None),)
            .unwrap_err()
            .to_string()
            .contains("byte count changed")
    );

    let mut noncontiguous = input.clone();
    noncontiguous.rules[0].member_offset_bytes = 4;
    assert!(validate_inferred_taxonomy_rule_envelope(&noncontiguous).is_err());

    let mut incomplete = input.clone();
    incomplete.rule_set_digest = hex(&[0; 32]);
    assert!(validate_inferred_taxonomy_rule_envelope(&incomplete).is_err());

    let mut overflowing = input.clone();
    overflowing.rules[0].member_count = u64::MAX;
    assert!(validate_inferred_taxonomy_rule_envelope(&overflowing).is_err());

    let model = V4InferredTaxonomyModel {
        rules: vec![V4InferredTaxonomyRule {
            rule_digest: [1; 32],
            catalog_digest: [2; 32],
            member_keys: vec![1],
        }],
    };
    assert!(reserve_inferred_taxonomy_projection_memory(
        &[vec![0]],
        &model,
        &ProviderGraphV4Options::default(),
        &mut blank_admission(None),
    )
    .unwrap_err()
    .to_string()
    .contains("exceeds pattern scope"));

    let options = ProviderGraphV4Options {
        max_online_inferred_taxonomy_candidates: usize::MAX,
        ..ProviderGraphV4Options::default()
    };
    assert!(reserve_inferred_taxonomy_projection_memory(
        &[vec![0]],
        &V4InferredTaxonomyModel {
            rules: vec![inferred_rule(1, 1)],
        },
        &options,
        &mut blank_admission(None),
    )
    .unwrap_err()
    .to_string()
    .contains("candidate cap overflows"));
}

#[test]
fn manifest_compiler_consumes_authenticated_scope_and_taxonomy() {
    let fixture = shared_pattern_fixture(64, 16);
    let scope_summary = extract_provider_graph_v4_npi_scope(
        std::slice::from_ref(&fixture.shard),
        fixture._temporary.path().join("compiler-scope.copy"),
    )
    .unwrap();
    let taxonomy = one_rule_taxonomy_input(
        &fixture
            ._temporary
            .path()
            .join("compiler-taxonomy-members.u32le"),
        &0u32.to_le_bytes(),
        &scope_summary.output_sha256,
    );
    let summary = compile_provider_graph_v4_manifest(ProviderGraphV4Manifest {
        shards: vec![fixture.shard],
        provider_set_key_map_path: fixture.provider_map,
        npi_scope: scope_input(&scope_summary),
        inferred_taxonomy: taxonomy,
        output_directory: fixture.output,
        options: ProviderGraphV4Options {
            member_page_bytes: 64,
            locator_page_bytes: 48,
            heavy_owner_member_threshold: 8,
            heavy_bitmap_minimum_savings_bytes: 0,
            ..ProviderGraphV4Options::default()
        },
    })
    .unwrap();

    assert_eq!(summary.selected_layout, ProviderGraphV4Layout::Pattern);
    assert_eq!(summary.observe.pattern_count, 1);
    assert_eq!(
        summary
            .output_artifacts
            .iter()
            .find(|artifact| artifact.name == "inferred_taxonomy_candidates")
            .unwrap()
            .row_count,
        1,
    );
}

#[test]
fn manifest_compiler_persists_direct_and_pattern_rejection_layouts() {
    let direct = independent_fixture();
    let direct_scope = extract_provider_graph_v4_npi_scope(
        std::slice::from_ref(&direct.shard),
        direct._temporary.path().join("direct-scope.copy"),
    )
    .unwrap();
    let direct_members = [0u32, 1u32]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect::<Vec<_>>();
    let direct_taxonomy = one_rule_taxonomy_input(
        &direct
            ._temporary
            .path()
            .join("direct-taxonomy-members.u32le"),
        &direct_members,
        &direct_scope.output_sha256,
    );
    let direct_summary = compile_provider_graph_v4_manifest(ProviderGraphV4Manifest {
        shards: vec![direct.shard],
        provider_set_key_map_path: direct.provider_map,
        npi_scope: scope_input(&direct_scope),
        inferred_taxonomy: direct_taxonomy,
        output_directory: direct.output,
        options: ProviderGraphV4Options {
            member_page_bytes: 64,
            locator_page_bytes: 48,
            heavy_owner_member_threshold: 1,
            heavy_bitmap_minimum_savings_bytes: 0,
            ..ProviderGraphV4Options::default()
        },
    })
    .unwrap();
    assert_eq!(
        direct_summary.selected_layout,
        ProviderGraphV4Layout::Direct
    );
    assert!(direct_summary.pattern_copy_path.is_none());
    assert!(direct_summary.direct_inferred_taxonomy_eligible);
    assert!(direct_summary.pattern_inferred_taxonomy_eligible);
    assert_eq!(
        direct_summary
            .output_artifacts
            .iter()
            .find(|artifact| artifact.name == "inferred_taxonomy_candidates")
            .unwrap()
            .row_count,
        1,
    );
    assert!(reference_kinds(&direct_summary.reference_manifest_path)
        .iter()
        .any(|kind| kind.contains("sets_direct")));

    let rejected = mixed_pattern_component_fixture(64);
    let rejected_scope = extract_provider_graph_v4_npi_scope(
        std::slice::from_ref(&rejected.shard),
        rejected._temporary.path().join("rejected-scope.copy"),
    )
    .unwrap();
    let rejected_taxonomy = one_rule_taxonomy_input(
        &rejected
            ._temporary
            .path()
            .join("rejected-taxonomy-members.u32le"),
        &0u32.to_le_bytes(),
        &rejected_scope.output_sha256,
    );
    let rejected_summary = compile_provider_graph_v4_manifest(ProviderGraphV4Manifest {
        shards: vec![rejected.shard],
        provider_set_key_map_path: rejected.provider_map,
        npi_scope: scope_input(&rejected_scope),
        inferred_taxonomy: rejected_taxonomy,
        output_directory: rejected.output,
        options: ProviderGraphV4Options {
            member_page_bytes: 64,
            locator_page_bytes: 48,
            heavy_owner_member_threshold: 8,
            heavy_bitmap_minimum_savings_bytes: 0,
            max_online_candidate_pattern_projection_members: 1,
            ..ProviderGraphV4Options::default()
        },
    })
    .unwrap();
    assert_eq!(
        rejected_summary.selected_layout,
        ProviderGraphV4Layout::Direct
    );
    assert!(rejected_summary.direct_inferred_taxonomy_eligible);
    assert!(!rejected_summary.pattern_inferred_taxonomy_eligible);
    assert_eq!(
        rejected_summary
            .pattern_inferred_taxonomy_rejection_reason
            .as_deref(),
        Some(INFERRED_TAXONOMY_PATTERN_CAP_REASON),
    );
    assert!(rejected_summary
        .pattern_inferred_taxonomy_rejection_rule_digest
        .is_some());
    assert_eq!(
        rejected_summary.pattern_inferred_taxonomy_rejection_cap,
        Some(1),
    );
    assert!(rejected_summary
        .output_artifacts
        .iter()
        .all(|artifact| artifact.byte_count > 0));

    let helper_temporary = tempfile::tempdir().unwrap();
    let range_input = helper_temporary.path().join("plain-range.json");
    fs::write(&range_input, b"abcdef").unwrap();
    let range_bytes = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut range_reader =
        crate::input::open_plain_range_json_reader(&range_input, 1, 3, range_bytes).unwrap();
    let mut range_text = String::new();
    range_reader.read_to_string(&mut range_text).unwrap();
    assert_eq!(range_text, "bcd");

    let full_scan_bytes = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut full_scan_reader = crate::input::open_full_scan_reader(
        &range_input,
        full_scan_bytes,
        &crate::input::RapidgzipConfig::default(),
    )
    .unwrap();
    let mut full_scan_text = String::new();
    full_scan_reader
        .read_to_string(&mut full_scan_text)
        .unwrap();
    assert_eq!(full_scan_text, "abcdef");

    let address_input = helper_temporary.path().join("addresses.copy");
    let address_output = helper_temporary.path().join("addresses.normalized.copy");
    fs::write(&address_input, b"").unwrap();
    crate::address_canon::canonicalize_copy_file(&address_input, &address_output).unwrap();
    assert!(fs::read(address_output).unwrap().is_empty());

    assert_eq!(
        crate::config::progress_interval("HLTHPRT_PTG2_TEST_COVERAGE_UNSET", 7),
        7,
    );
    assert_ne!(
        crate::manifest::procedure_global_id(&serde_json::json!({"billing_code": "70553"})).0,
        [0; 16],
    );
    crate::progress::emit_progress(
        &range_input,
        6,
        &std::sync::Arc::new(std::sync::atomic::AtomicU64::new(6)),
        &HashMap::from([("in_network".to_owned(), 1)]),
        std::time::Instant::now(),
        true,
    );
}

#[test]
fn compact_candidate_shape_keeps_five_selected_and_five_observe_rules() {
    let retained_counts = [17_219, 25_126, 19_419, 32_148, 5_162];
    let mut rules = retained_counts
        .into_iter()
        .enumerate()
        .map(|(index, count)| inferred_rule(index as u8 + 1, count))
        .collect::<Vec<_>>();
    rules.extend((0..5).map(|index| inferred_rule(index as u8 + 6, 37_001)));
    let input = V4InferredTaxonomyModel { rules };
    let npi_patterns = vec![vec![0]; 37_001];
    let options = ProviderGraphV4Options::default();

    let direct = inferred_taxonomy_projection(
        &npi_patterns,
        &input,
        ProviderGraphV4Layout::Direct,
        &options,
    )
    .unwrap();
    let pattern = inferred_taxonomy_projection(
        &npi_patterns,
        &input,
        ProviderGraphV4Layout::Pattern,
        &options,
    )
    .unwrap();

    for projection in [&direct, &pattern] {
        assert!(projection.eligible);
        assert!(projection.rejection.is_none());
        assert_eq!(projection.rows.len(), 10);
        assert_eq!(
            projection
                .rows
                .iter()
                .filter(|row| row.observe_reason.is_none())
                .count(),
            5,
        );
        assert_eq!(
            projection
                .rows
                .iter()
                .filter(|row| {
                    row.representation == INFERRED_TAXONOMY_OBSERVE_REPRESENTATION
                        && row.observe_reason == Some(INFERRED_TAXONOMY_CANDIDATE_CAP_REASON)
                        && row.observe_count_lower_bound == Some(37_001)
                })
                .count(),
            5,
        );
        assert_eq!(
            projection
                .rows
                .iter()
                .map(|row| row.member_keys.len() / 4)
                .sum::<usize>(),
            284_079,
        );
    }
}

#[test]
fn pattern_candidate_cap_rejects_only_pattern_with_exact_witness() {
    let input = V4InferredTaxonomyModel {
        rules: vec![inferred_rule(7, 2)],
    };
    let npi_patterns = vec![vec![0, 1], vec![0, 1]];
    let options = ProviderGraphV4Options {
        max_online_candidate_pattern_projection_members: 3,
        ..ProviderGraphV4Options::default()
    };

    let direct = inferred_taxonomy_projection(
        &npi_patterns,
        &input,
        ProviderGraphV4Layout::Direct,
        &options,
    )
    .unwrap();
    let pattern = inferred_taxonomy_projection(
        &npi_patterns,
        &input,
        ProviderGraphV4Layout::Pattern,
        &options,
    )
    .unwrap();

    assert!(direct.eligible);
    assert!(direct.rejection.is_none());
    assert!(!pattern.eligible);
    let rejection = pattern.rejection.unwrap();
    assert_eq!(rejection.reason, INFERRED_TAXONOMY_PATTERN_CAP_REASON);
    assert_eq!(rejection.rule_digest, [7; 32]);
    assert_eq!(rejection.observed_count, 4);
    assert_eq!(rejection.cap, 3);
}

#[test]
fn pattern_candidate_cap_stops_at_first_sorted_rule_breach() {
    let input = V4InferredTaxonomyModel {
        rules: vec![
            V4InferredTaxonomyRule {
                rule_digest: [1; 32],
                catalog_digest: [11; 32],
                member_keys: vec![0],
            },
            V4InferredTaxonomyRule {
                rule_digest: [2; 32],
                catalog_digest: [12; 32],
                member_keys: vec![1, 2],
            },
            V4InferredTaxonomyRule {
                rule_digest: [3; 32],
                catalog_digest: [13; 32],
                member_keys: vec![2, 3],
            },
        ],
    };
    let npi_patterns = vec![vec![0], vec![0, 1], vec![0, 1], vec![0, 1]];
    let options = ProviderGraphV4Options {
        max_online_candidate_pattern_projection_members: 3,
        ..ProviderGraphV4Options::default()
    };

    let direct = inferred_taxonomy_projection(
        &npi_patterns,
        &input,
        ProviderGraphV4Layout::Direct,
        &options,
    )
    .unwrap();
    assert!(direct.eligible);
    assert_eq!(direct.rows.len(), input.rules.len());
    assert!(direct.encoded_bytes > 0);

    for _ in 0..3 {
        let pattern = inferred_taxonomy_projection(
            &npi_patterns,
            &input,
            ProviderGraphV4Layout::Pattern,
            &options,
        )
        .unwrap();
        assert!(!pattern.eligible);
        assert!(pattern.rows.is_empty());
        assert_eq!(pattern.encoded_bytes, 0);
        let rejection = pattern.rejection.unwrap();
        assert_eq!(rejection.reason, INFERRED_TAXONOMY_PATTERN_CAP_REASON);
        assert_eq!(rejection.rule_digest, [2; 32]);
        assert_eq!(rejection.observed_count, 4);
        assert_eq!(rejection.cap, 3);
    }
}
