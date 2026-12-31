use super::super::*;
use super::support_tests::*;

#[test]
fn tax_policy_descriptor_has_cross_language_vector_and_binds_every_field() {
    let fields = [
        "ptg-tin-hmac-sha256-v1:release-1",
        TAX_IDENTITY_NORMALIZATION_CONTRACT,
        TAX_IDENTITY_HMAC_CONTRACT,
        TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT,
        TAX_IDENTITY_AUTHORITY_CONTRACT,
    ];
    let expected = token_policy_descriptor_sha256_fields(fields).unwrap();
    assert_eq!(
        hex(&expected),
        "a0c06f5494f80663686be6861038a8804d9509d0fdc2d2c8cc56c259e53d761c"
    );
    for index in 0..fields.len() {
        let mut changed = fields;
        changed[index] = "changed";
        assert_ne!(
            token_policy_descriptor_sha256_fields(changed).unwrap(),
            expected,
            "descriptor field {index} was not authenticated"
        );
    }
}

#[test]
fn tax_artifact_parser_rejects_reordering_and_candidate_drift() {
    let temporary = tempfile::tempdir().unwrap();
    let groups = [global(3, 1), global(3, 2)];
    let hmac = [0x5au8; 32];
    let descriptor = write_tax_identity(
        &temporary.path().join("tax.sidecar"),
        "tax-shard",
        "ptg-tin-hmac-sha256-v1:release-1",
        [
            (groups[0], V4TaxIdentityState::MatchedEin, Some(hmac)),
            (groups[1], V4TaxIdentityState::Missing, None),
        ],
    );
    let artifact = ValidatedTaxIdentityArtifact::open(&descriptor).unwrap();
    assert_eq!(artifact.record(0).unwrap().tin_hmac_sha256, hmac);

    let header_bytes = TAX_IDENTITY_FIXED_HEADER_BYTES + descriptor.metadata.token_policy_id.len();
    let mut candidate_drift = descriptor.clone();
    let mut bytes = fs::read(&candidate_drift.path).unwrap();
    bytes[header_bytes + 17] ^= 1;
    fs::write(&candidate_drift.path, &bytes).unwrap();
    candidate_drift.metadata.sha256 = hex(&Sha256::digest(&bytes));
    assert!(ValidatedTaxIdentityArtifact::open(&candidate_drift)
        .unwrap_err()
        .to_string()
        .contains("candidate"));

    let mut reordered = write_tax_identity(
        &temporary.path().join("tax-reordered.sidecar"),
        "tax-shard",
        "ptg-tin-hmac-sha256-v1:release-1",
        [
            (groups[0], V4TaxIdentityState::MatchedEin, Some(hmac)),
            (groups[1], V4TaxIdentityState::Missing, None),
        ],
    );
    let mut bytes = fs::read(&reordered.path).unwrap();
    let first = bytes[header_bytes..header_bytes + 65].to_vec();
    let second = bytes[header_bytes + 65..header_bytes + 130].to_vec();
    bytes[header_bytes..header_bytes + 65].copy_from_slice(&second);
    bytes[header_bytes + 65..header_bytes + 130].copy_from_slice(&first);
    fs::write(&reordered.path, &bytes).unwrap();
    reordered.metadata.sha256 = hex(&Sha256::digest(&bytes));
    assert!(ValidatedTaxIdentityArtifact::open(&reordered)
        .unwrap_err()
        .to_string()
        .contains("sorted and unique"));
}

#[test]
fn tax_artifact_parser_rejects_metadata_file_and_state_boundaries() {
    let temporary = tempfile::tempdir().unwrap();
    let group = global(3, 1);
    let valid = || {
        write_tax_identity(
            &temporary.path().join(format!(
                "tax-{}.sidecar",
                fs::read_dir(temporary.path()).unwrap().count()
            )),
            "tax-shard",
            "ptg-tin-hmac-sha256-v1:release-1",
            [(group, V4TaxIdentityState::Missing, None)],
        )
    };

    let artifact = ValidatedTaxIdentityArtifact::open(&valid()).unwrap();
    assert!(artifact.record(1).is_err());

    let mut inconsistent = valid();
    inconsistent.metadata.final_file = false;
    assert!(ValidatedTaxIdentityArtifact::open(&inconsistent)
        .unwrap_err()
        .to_string()
        .contains("metadata is inconsistent"));

    let mut invalid_policy = valid();
    invalid_policy.metadata.token_policy_id = "invalid".to_owned();
    assert!(ValidatedTaxIdentityArtifact::open(&invalid_policy)
        .unwrap_err()
        .to_string()
        .contains("policy ID is invalid"));

    let mut missing_file = valid();
    missing_file.path = temporary.path().join("missing.sidecar");
    assert!(ValidatedTaxIdentityArtifact::open(&missing_file)
        .unwrap_err()
        .to_string()
        .contains("sidecar is unavailable"));

    let mut wrong_size = valid();
    wrong_size.metadata.byte_count += 1;
    assert!(ValidatedTaxIdentityArtifact::open(&wrong_size)
        .unwrap_err()
        .to_string()
        .contains("byte count metadata mismatch"));

    let mut wrong_checksum = valid();
    wrong_checksum.metadata.sha256 = hex(&[0; 32]);
    assert!(ValidatedTaxIdentityArtifact::open(&wrong_checksum)
        .unwrap_err()
        .to_string()
        .contains("checksum metadata mismatch"));

    let mut bad_header = valid();
    let mut bytes = fs::read(&bad_header.path).unwrap();
    bytes[0] ^= 1;
    fs::write(&bad_header.path, &bytes).unwrap();
    bad_header.metadata.sha256 = hex(&Sha256::digest(&bytes));
    assert!(ValidatedTaxIdentityArtifact::open(&bad_header)
        .unwrap_err()
        .to_string()
        .contains("header or size is invalid"));

    let mut token_on_unavailable = valid();
    let header_bytes =
        TAX_IDENTITY_FIXED_HEADER_BYTES + token_on_unavailable.metadata.token_policy_id.len();
    let mut bytes = fs::read(&token_on_unavailable.path).unwrap();
    bytes[header_bytes + 17] = 1;
    fs::write(&token_on_unavailable.path, &bytes).unwrap();
    token_on_unavailable.metadata.sha256 = hex(&Sha256::digest(&bytes));
    assert!(ValidatedTaxIdentityArtifact::open(&token_on_unavailable)
        .unwrap_err()
        .to_string()
        .contains("carries a token"));

    let mut invalid_state = valid();
    let mut bytes = fs::read(&invalid_state.path).unwrap();
    bytes[header_bytes + 16] = 0xff;
    fs::write(&invalid_state.path, &bytes).unwrap();
    invalid_state.metadata.sha256 = hex(&Sha256::digest(&bytes));
    assert!(ValidatedTaxIdentityArtifact::open(&invalid_state).is_err());

    let mut changed_counts = valid();
    changed_counts.metadata.missing_count = 0;
    changed_counts.metadata.malformed_count = 1;
    assert!(ValidatedTaxIdentityArtifact::open(&changed_counts)
        .unwrap_err()
        .to_string()
        .contains("state counts changed"));
}

#[test]
fn tax_merge_uses_state_priority_fixed_bitmaps_and_dense_hmac_order() {
    let temporary = tempfile::tempdir().unwrap();
    let groups = [global(3, 1), global(3, 2)];
    let lower_hmac = [0x11u8; 32];
    let higher_hmac = [0x22u8; 32];
    let policy = "ptg-tin-hmac-sha256-v1:release-1";
    let first = write_tax_identity(
        &temporary.path().join("tax-first.sidecar"),
        "source-00",
        policy,
        [
            (groups[0], V4TaxIdentityState::Missing, None),
            (groups[1], V4TaxIdentityState::Malformed, None),
        ],
    );
    let last = write_tax_identity(
        &temporary.path().join("tax-last.sidecar"),
        "source-08",
        policy,
        [
            (groups[0], V4TaxIdentityState::MatchedEin, Some(higher_hmac)),
            (groups[1], V4TaxIdentityState::UnsupportedType, None),
        ],
    );
    let source_ordinals = (0..9)
        .map(|ordinal| V4TaxSourceOrdinal {
            shard_id: format!("source-{ordinal:02}"),
            ordinal,
        })
        .collect::<Vec<_>>();
    let mut factors = V4TaxIdentityFactors {
        token_policy_id: policy.to_owned(),
        source_ordinal_sha256: tax_source_ordinal_sha256(&source_ordinals).unwrap(),
        source_ordinals,
        source_bitmap_bytes: 2,
        by_group: BTreeMap::new(),
    };
    let mut sink = |_event: &V4ProgressEvent| {};
    let mut progress = ProgressReporter::new(&mut sink);
    let mut completed = 0;
    merge_tax_identity_artifact(
        &mut factors,
        &ValidatedTaxIdentityArtifact::open(&first).unwrap(),
        0,
        &mut progress,
        &mut completed,
        4,
    )
    .unwrap();
    merge_tax_identity_artifact(
        &mut factors,
        &ValidatedTaxIdentityArtifact::open(&last).unwrap(),
        8,
        &mut progress,
        &mut completed,
        4,
    )
    .unwrap();
    let model = V4TaxIdentityModel::build(&factors, &groups).unwrap();
    assert_eq!(model.tin_hmacs, vec![higher_hmac]);
    assert_eq!(
        model.group_rows,
        vec![
            (
                groups[0],
                V4TaxIdentityState::MatchedEin,
                Some(0),
                vec![1, 1],
            ),
            (
                groups[1],
                V4TaxIdentityState::UnsupportedType,
                None,
                vec![1, 1],
            ),
        ]
    );
    assert!(V4TaxIdentityModel::build(&factors, &groups[..1])
        .unwrap_err()
        .to_string()
        .contains("group set differs"));

    let conflict = write_tax_identity(
        &temporary.path().join("tax-conflict.sidecar"),
        "source-08",
        policy,
        [(groups[0], V4TaxIdentityState::MatchedEin, Some(lower_hmac))],
    );
    assert!(merge_tax_identity_artifact(
        &mut factors,
        &ValidatedTaxIdentityArtifact::open(&conflict).unwrap(),
        8,
        &mut progress,
        &mut completed,
        5,
    )
    .unwrap_err()
    .to_string()
    .contains("conflicting full tax identity HMACs"));
}

#[test]
fn tax_dictionary_keeps_full_hmacs_distinct_after_candidate_collision() {
    let groups = [global(3, 1), global(3, 2)];
    let mut first = [0x44u8; 32];
    let mut second = first;
    first[31] = 1;
    second[31] = 2;
    let source_ordinals = vec![V4TaxSourceOrdinal {
        shard_id: "source".to_owned(),
        ordinal: 0,
    }];
    let factors = V4TaxIdentityFactors {
        token_policy_id: "ptg-tin-hmac-sha256-v1:release-1".to_owned(),
        source_ordinal_sha256: tax_source_ordinal_sha256(&source_ordinals).unwrap(),
        source_ordinals,
        source_bitmap_bytes: 1,
        by_group: BTreeMap::from([
            (
                groups[0],
                V4MergedTaxIdentity {
                    state: V4TaxIdentityState::MatchedEin,
                    tin_hmac_sha256: Some(second),
                    source_bitmap: vec![1],
                },
            ),
            (
                groups[1],
                V4MergedTaxIdentity {
                    state: V4TaxIdentityState::MatchedEin,
                    tin_hmac_sha256: Some(first),
                    source_bitmap: vec![1],
                },
            ),
        ]),
    };
    let model = V4TaxIdentityModel::build(&factors, &groups).unwrap();
    assert_eq!(first[..16], second[..16]);
    assert_eq!(model.tin_hmacs, vec![first, second]);
    assert_eq!(model.group_rows[0].2, Some(1));
    assert_eq!(model.group_rows[1].2, Some(0));
}

#[test]
fn tax_model_rejects_noncanonical_state_token_and_source_combinations() {
    let groups = [global(3, 1), global(3, 2), global(3, 3), global(3, 4)];
    let hmac = [0x31; 32];
    let source_ordinals = vec![V4TaxSourceOrdinal {
        shard_id: "source".to_owned(),
        ordinal: 0,
    }];
    let make_factors = |rows| V4TaxIdentityFactors {
        token_policy_id: "ptg-tin-hmac-sha256-v1:release-1".to_owned(),
        source_ordinal_sha256: tax_source_ordinal_sha256(&source_ordinals).unwrap(),
        source_ordinals: source_ordinals.clone(),
        source_bitmap_bytes: 1,
        by_group: rows,
    };
    let valid = make_factors(BTreeMap::from([
        (
            groups[0],
            V4MergedTaxIdentity {
                state: V4TaxIdentityState::MatchedEin,
                tin_hmac_sha256: Some(hmac),
                source_bitmap: vec![1],
            },
        ),
        (
            groups[1],
            V4MergedTaxIdentity {
                state: V4TaxIdentityState::Missing,
                tin_hmac_sha256: None,
                source_bitmap: vec![1],
            },
        ),
        (
            groups[2],
            V4MergedTaxIdentity {
                state: V4TaxIdentityState::Malformed,
                tin_hmac_sha256: None,
                source_bitmap: vec![1],
            },
        ),
        (
            groups[3],
            V4MergedTaxIdentity {
                state: V4TaxIdentityState::UnsupportedType,
                tin_hmac_sha256: None,
                source_bitmap: vec![1],
            },
        ),
    ]));
    let model = V4TaxIdentityModel::build(&valid, &groups).unwrap();
    let summary = model.summary().unwrap();
    assert_eq!(summary.provider_group_count, 4);
    assert_eq!(summary.tax_identity_count, 1);
    assert_eq!(summary.matched_ein_count, 1);
    assert_eq!(summary.missing_count, 1);
    assert_eq!(summary.malformed_count, 1);
    assert_eq!(summary.unsupported_type_count, 1);
    assert_eq!(summary.content_digest.len(), 64);

    for (value, state, priority, label) in [
        (1, V4TaxIdentityState::MatchedEin, 4, "matched_ein"),
        (2, V4TaxIdentityState::Missing, 1, "missing"),
        (3, V4TaxIdentityState::Malformed, 2, "malformed"),
        (
            4,
            V4TaxIdentityState::UnsupportedType,
            3,
            "unsupported_type",
        ),
    ] {
        assert_eq!(V4TaxIdentityState::parse(value).unwrap(), state);
        assert_eq!(state.priority(), priority);
        assert_eq!(state.as_str(), label);
        assert_eq!(state.code(), value);
    }
    assert!(V4TaxIdentityState::parse(0).is_err());

    let invalid_cases = [
        V4MergedTaxIdentity {
            state: V4TaxIdentityState::Missing,
            tin_hmac_sha256: None,
            source_bitmap: vec![0],
        },
        V4MergedTaxIdentity {
            state: V4TaxIdentityState::Missing,
            tin_hmac_sha256: None,
            source_bitmap: vec![2],
        },
        V4MergedTaxIdentity {
            state: V4TaxIdentityState::MatchedEin,
            tin_hmac_sha256: None,
            source_bitmap: vec![1],
        },
        V4MergedTaxIdentity {
            state: V4TaxIdentityState::Malformed,
            tin_hmac_sha256: Some(hmac),
            source_bitmap: vec![1],
        },
    ];
    for invalid_identity in invalid_cases {
        let factors = make_factors(BTreeMap::from([(groups[0], invalid_identity)]));
        assert!(V4TaxIdentityModel::build(&factors, &groups[..1]).is_err());
    }
    let wrong_width = make_factors(BTreeMap::from([(
        groups[0],
        V4MergedTaxIdentity {
            state: V4TaxIdentityState::Missing,
            tin_hmac_sha256: None,
            source_bitmap: vec![1, 0],
        },
    )]));
    assert!(V4TaxIdentityModel::build(&wrong_width, &groups[..1]).is_err());
}

#[test]
fn tax_projection_resource_admission_is_single_reservation_and_bounded() {
    let summary = V4ResourceAdmissionSummary {
        formula: "test".to_owned(),
        input_factor_bytes: 1,
        provider_set_key_map_bytes: 2,
        factor_edge_count: 3,
        factor_owner_count: 4,
        tax_identity_merge_bitmap_upper_bound_bytes: 0,
        tax_identity_source_ordinal_upper_bound_bytes: 0,
        tax_identity_projection_upper_bound_bytes: 8,
        base_estimated_model_bytes: 10,
        derived_projection_bytes: 0,
        tax_identity_projection_bytes: 8,
        retained_scratch_high_water_bytes: 0,
        bounded_emission_buffer_bytes: 5,
        estimated_peak_bytes: 23,
        max_estimated_model_bytes: Some(50),
        max_factor_edges: None,
    };
    let mut admission = ResourceAdmissionTracker {
        summary,
        tax_identity_projection_reconciled: false,
    };
    admission.reserve_projection("group dictionary", 4).unwrap();
    admission.reserve_scratch_members("group sort", 2).unwrap();
    admission.reconcile_tax_identity_projection(6).unwrap();
    assert!(admission.reconcile_tax_identity_projection(1).is_err());
    assert!(admission.reserve_projection("over limit", 100).is_err());
    let summary = admission.into_summary();
    assert_eq!(summary.tax_identity_projection_upper_bound_bytes, 8);
    assert_eq!(summary.tax_identity_projection_bytes, 6);
    assert_eq!(summary.derived_projection_bytes, 4);
    assert!(summary.retained_scratch_high_water_bytes >= 8);
    assert!(summary.estimated_peak_bytes <= 50);
}
