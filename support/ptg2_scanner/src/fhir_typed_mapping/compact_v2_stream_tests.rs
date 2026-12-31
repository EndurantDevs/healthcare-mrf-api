// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::streaming_capture::{
    FeedPageStatus, StreamingCaptureConfig, StreamingTypedHyperedgeCapture,
};
use super::write_field;
use crate::fhir_typed_copy::TypedCellPolicy;
use crate::fhir_witness_page::WitnessPageRow;
use crate::network_membership_codec::COPY_HEADER;
use std::collections::BTreeMap;

const HASH_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const HASH_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const HASH_C: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const HASH_D: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const VALID_NPI_1: &str = "1234567893";
const VALID_NPI_2: &str = "1245319599";

const V7_TABLES: [&str; 8] = [
    "networks",
    "locations",
    "network_sets",
    "location_sets",
    "roles",
    "provider_only_roles",
    "period_bounds",
    "organizations",
];

fn write_opt_text(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(text) => write_field(out, text.as_bytes()),
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
    }
}

fn write_opt_i32(out: &mut Vec<u8>, value: Option<i32>) {
    match value {
        Some(number) => write_field(out, &number.to_be_bytes()),
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
    }
}

type EntityCopySpec<'a> = (
    &'a str,
    &'a str,
    &'a str,
    Option<&'a str>,
    i64,
    Option<&'a str>,
);
type RoleCopySpec<'a> = (
    &'a str,
    &'a str,
    &'a str,
    Option<&'a str>,
    i64,
    i16,
    Option<i32>,
    Option<&'a str>,
);

fn encode_entity_copy(rows: &[EntityCopySpec<'_>]) -> Vec<u8> {
    let mut out = COPY_HEADER.to_vec();
    for &(rtype, rid, hash, acq, read_bytes, body) in rows {
        out.extend_from_slice(&6i16.to_be_bytes());
        write_field(&mut out, rtype.as_bytes());
        write_field(&mut out, rid.as_bytes());
        write_field(&mut out, hash.as_bytes());
        write_opt_text(&mut out, acq);
        write_field(&mut out, &read_bytes.to_be_bytes());
        write_opt_text(&mut out, body);
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn encode_role_copy(rows: &[RoleCopySpec<'_>]) -> Vec<u8> {
    let mut out = COPY_HEADER.to_vec();
    for &(rtype, rid, hash, acq, read_bytes, state, set_id, body) in rows {
        out.extend_from_slice(&8i16.to_be_bytes());
        write_field(&mut out, rtype.as_bytes());
        write_field(&mut out, rid.as_bytes());
        write_field(&mut out, hash.as_bytes());
        write_opt_text(&mut out, acq);
        write_field(&mut out, &read_bytes.to_be_bytes());
        write_field(&mut out, &state.to_be_bytes());
        write_opt_i32(&mut out, set_id);
        write_opt_text(&mut out, body);
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn collect_all_table_bytes(
    cap: &mut StreamingTypedHyperedgeCapture,
) -> BTreeMap<&'static str, Vec<u8>> {
    let mut result = BTreeMap::new();
    for table in V7_TABLES {
        let mut all = Vec::new();
        loop {
            let (bytes, count) = cap.next_table_batch_bytes(table, 100).expect("emit batch");
            if count == 0 {
                break;
            }
            all.extend_from_slice(&bytes);
        }
        result.insert(table, all);
    }
    result
}

fn base_config(
    expected: BTreeMap<String, usize>,
    completion_v3: bool,
    cell_policy: TypedCellPolicy,
) -> StreamingCaptureConfig {
    StreamingCaptureConfig {
        dataset_id: "dataset-1".to_string(),
        source_id: "source-1".to_string(),
        source_uri_base: "https://example.org/fhir".to_string(),
        as_of_iso: "2026-06-15".to_string(),
        expected_counts: expected,
        completion_v3,
        plan_tiers: false,
        cell_policy,
        max_page_bytes: 8 * 1024 * 1024,
    }
}

#[test]
fn compact_v2_stream_matches_witness_stream_byte_for_byte_with_arbitrary_splits() {
    let mut expected = BTreeMap::new();
    expected.insert("HealthcareService".to_string(), 2);
    expected.insert("Location".to_string(), 2);
    expected.insert("Organization".to_string(), 3);
    expected.insert("OrganizationAffiliation".to_string(), 1);
    expected.insert("Practitioner".to_string(), 1);
    expected.insert("PractitionerRole".to_string(), 4);

    let policy = TypedCellPolicy {
        affiliation_primary_org_fallback: true,
        role_npi_policy: true,
    };
    let org_net_a = format!(r#"{{"active":true,"npi":"{VALID_NPI_1}"}}"#);
    let org_net_b = r#"{"active":true}"#;
    let org_inactive = format!(r#"{{"active":false,"npi":"{VALID_NPI_2}"}}"#);
    let prac_body = format!(r#"{{"active":true,"npi":"{VALID_NPI_2}"}}"#);
    let loc_active = r#"{"status":"active","first_line":"100 Main St","city_name":"Boston","state_name":"MA","postal_code":"02110","country_code":"US"}"#;
    let loc_inactive = r#"{"status":"inactive","first_line":"200 Oak St","city_name":"Boston","state_name":"MA","postal_code":"02110","country_code":"US"}"#;

    // Witness baseline in strict C order.
    let mut witness_cap =
        StreamingTypedHyperedgeCapture::new_inner(base_config(expected.clone(), true, policy))
            .unwrap();
    let witness_rows = vec![
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "HealthcareService",
            resource_id: "svc-1",
            payload_hash: HASH_A,
            payload_json: "{}",
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "HealthcareService",
            resource_id: "svc-2",
            payload_hash: HASH_A,
            payload_json: "{}",
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "Location",
            resource_id: "loc-1",
            payload_hash: HASH_A,
            payload_json: loc_active,
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "Location",
            resource_id: "loc-inactive",
            payload_hash: HASH_B,
            payload_json: loc_inactive,
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "Organization",
            resource_id: "org-inactive",
            payload_hash: HASH_C,
            payload_json: &org_inactive,
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "Organization",
            resource_id: "org-net-a",
            payload_hash: HASH_A,
            payload_json: &org_net_a,
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "Organization",
            resource_id: "org-net-b",
            payload_hash: HASH_B,
            payload_json: org_net_b,
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "OrganizationAffiliation",
            resource_id: "aff-1",
            payload_hash: HASH_A,
            payload_json: r#"{"active":true,"organization_ref":"Organization/org-net-a","network_refs":["Organization/org-net-a","Organization/org-net-b","Organization/org-net-a"],"location_refs":["Location/loc-1"],"period_start":"2026-01-01T00:00:00Z","period_end":"2026-12-31"}"#,
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "Practitioner",
            resource_id: "prac-1",
            payload_hash: HASH_A,
            payload_json: &prac_body,
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "PractitionerRole",
            resource_id: "123_group_456",
            payload_hash: HASH_A,
            payload_json: r#"{"active":true,"practitioner_ref":"https://example.org/fhir/Practitioner/prac-1","network_refs":["Organization/org-net-a"],"location_refs":["Location/loc-1","Location/loc-inactive"],"period_start":"2026-02-01"}"#,
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "PractitionerRole",
            resource_id: "role-inline",
            payload_hash: HASH_B,
            payload_json: r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","network_refs":["Organization/org-net-b"],"location_refs":["Location/loc-1"]}"#,
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "PractitionerRole",
            resource_id: "role-null-nets",
            payload_hash: HASH_C,
            payload_json: r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","network_refs":null,"location_refs":["Location/loc-1"],"period_end":"2025-01-01"}"#,
            acquired_resource_sha256: Some(HASH_D),
        },
        WitnessPageRow {
            dataset_id: "dataset-1",
            resource_type: "PractitionerRole",
            resource_id: "role-provider-only",
            payload_hash: HASH_B,
            payload_json: r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","network_refs":["Organization/org-net-a","Organization/org-net-a"],"location_refs":[]}"#,
            acquired_resource_sha256: Some(HASH_D),
        },
    ];
    assert_eq!(
        witness_cap.feed_witness_rows(&witness_rows, None).unwrap(),
        FeedPageStatus::Accepted {
            has_insurance_plan: false
        }
    );
    let witness_counts = witness_cap.finalize_inner().unwrap();
    let witness_tables = collect_all_table_bytes(&mut witness_cap);

    // Compact-v2 stream with deliberately scrambled row order and tiny 7-byte COPY chunks!
    let mut compact_cap =
        StreamingTypedHyperedgeCapture::new_inner(base_config(expected, true, policy)).unwrap();
    compact_cap
        .load_compact_v2_network_refs_inner(
            vec![
                (10, vec![1, 2, 1]),
                (20, vec![1]),
                (30, vec![1, 1]),
                // Unused set referencing a nonexistent token must NOT trigger spurious fallback.
                (99, vec![999]),
            ],
            vec![
                (1, "Organization/org-net-a".to_string()),
                (2, "Organization/org-net-b".to_string()),
            ],
        )
        .unwrap();
    compact_cap
        .record_compact_v2_non_projected_counts_inner(BTreeMap::from([(
            "HealthcareService".to_string(),
            2,
        )]))
        .unwrap();

    let entity_copy = encode_entity_copy(&[
        (
            "Practitioner",
            "prac-1",
            HASH_A,
            Some(HASH_D),
            256,
            Some(&prac_body),
        ),
        (
            "Organization",
            "org-net-b",
            HASH_B,
            Some(HASH_D),
            128,
            Some(org_net_b),
        ),
        (
            "Location",
            "loc-inactive",
            HASH_B,
            Some(HASH_D),
            256,
            Some(loc_inactive),
        ),
        (
            "Organization",
            "org-net-a",
            HASH_A,
            Some(HASH_D),
            256,
            Some(&org_net_a),
        ),
        (
            "Location",
            "loc-1",
            HASH_A,
            Some(HASH_D),
            256,
            Some(loc_active),
        ),
        (
            "Organization",
            "org-inactive",
            HASH_C,
            Some(HASH_D),
            256,
            Some(&org_inactive),
        ),
    ]);
    for slice in entity_copy.chunks(7) {
        assert_eq!(
            compact_cap
                .feed_compact_v2_entity_copy_chunk_inner(slice)
                .unwrap(),
            FeedPageStatus::Accepted {
                has_insurance_plan: false
            }
        );
    }
    compact_cap.finish_compact_v2_entities_inner().unwrap();

    let role_copy = encode_role_copy(&[
        (
            "PractitionerRole",
            "role-provider-only",
            HASH_B,
            Some(HASH_D),
            256,
            2,
            Some(30),
            Some(r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","location_refs":[]}"#),
        ),
        (
            "OrganizationAffiliation",
            "aff-1",
            HASH_A,
            Some(HASH_D),
            512,
            2,
            Some(10),
            Some(
                r#"{"active":true,"organization_ref":"Organization/org-net-a","location_refs":["Location/loc-1"],"period_start":"2026-01-01T00:00:00Z","period_end":"2026-12-31"}"#,
            ),
        ),
        (
            "PractitionerRole",
            "role-null-nets",
            HASH_C,
            Some(HASH_D),
            256,
            1,
            None,
            Some(
                r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","location_refs":["Location/loc-1"],"period_end":"2025-01-01"}"#,
            ),
        ),
        (
            "PractitionerRole",
            "role-inline",
            HASH_B,
            Some(HASH_D),
            256,
            0,
            None,
            Some(
                r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","network_refs":["Organization/org-net-b"],"location_refs":["Location/loc-1"]}"#,
            ),
        ),
        (
            "PractitionerRole",
            "123_group_456",
            HASH_A,
            Some(HASH_D),
            512,
            2,
            Some(20),
            Some(
                r#"{"active":true,"practitioner_ref":"https://example.org/fhir/Practitioner/prac-1","location_refs":["Location/loc-1","Location/loc-inactive"],"period_start":"2026-02-01"}"#,
            ),
        ),
    ]);
    for slice in role_copy.chunks(11) {
        assert_eq!(
            compact_cap
                .feed_compact_v2_role_copy_chunk_inner(slice)
                .unwrap(),
            FeedPageStatus::Accepted {
                has_insurance_plan: false
            }
        );
    }
    compact_cap.finish_compact_v2_roles_inner().unwrap();

    let compact_counts = compact_cap.finalize_inner().unwrap();
    let compact_tables = collect_all_table_bytes(&mut compact_cap);
    assert_eq!(compact_counts, witness_counts);
    assert_eq!(compact_tables, witness_tables);
}

#[test]
fn compact_v2_stream_falls_back_on_missing_body_or_set_and_rejects_bad_rows() {
    let expected = BTreeMap::from([
        ("Organization".to_string(), 1),
        ("PractitionerRole".to_string(), 1),
    ]);
    let mut cap = StreamingTypedHyperedgeCapture::new_inner(base_config(
        expected.clone(),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    let null_body = encode_entity_copy(&[("Organization", "org-1", HASH_A, None, 128, None)]);
    assert_eq!(
        cap.feed_compact_v2_entity_copy_chunk_inner(&null_body)
            .unwrap(),
        FeedPageStatus::Fallback
    );

    // Missing network_set_id triggers fallback on role row.
    let mut cap2 = StreamingTypedHyperedgeCapture::new_inner(base_config(
        expected.clone(),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    let org_ok = encode_entity_copy(&[(
        "Organization",
        "org-1",
        HASH_A,
        None,
        128,
        Some(r#"{"active":true}"#),
    )]);
    cap2.feed_compact_v2_entity_copy_chunk_inner(&org_ok)
        .unwrap();
    cap2.finish_compact_v2_entities_inner().unwrap();
    let missing_set = encode_role_copy(&[(
        "PractitionerRole",
        "role-1",
        HASH_A,
        None,
        128,
        2,
        Some(777),
        Some(r#"{"active":false}"#),
    )]);
    assert_eq!(
        cap2.feed_compact_v2_role_copy_chunk_inner(&missing_set)
            .unwrap(),
        FeedPageStatus::Fallback
    );

    // Invalid resource_id raises hard resource_identity error.
    let mut cap3 = StreamingTypedHyperedgeCapture::new_inner(base_config(
        expected,
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    let bad_id = encode_entity_copy(&[(
        "Organization",
        "bad/id",
        HASH_A,
        None,
        128,
        Some(r#"{"active":true}"#),
    )]);
    assert_eq!(
        cap3.feed_compact_v2_entity_copy_chunk_inner(&bad_id)
            .unwrap_err(),
        "resource_identity"
    );
}

#[test]
fn compact_v2_stream_enforces_duplicates_oversize_nul_tokens_and_empty_sets() {
    // Duplicate Organization rejected with resource_order.
    let dup_expected = BTreeMap::from([("Organization".to_string(), 2)]);
    let mut cap = StreamingTypedHyperedgeCapture::new_inner(base_config(
        dup_expected,
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    let dup_orgs = encode_entity_copy(&[
        (
            "Organization",
            "org-1",
            HASH_A,
            None,
            128,
            Some(r#"{"active":true}"#),
        ),
        (
            "Organization",
            "org-1",
            HASH_B,
            None,
            128,
            Some(r#"{"active":true}"#),
        ),
    ]);
    assert_eq!(
        cap.feed_compact_v2_entity_copy_chunk_inner(&dup_orgs)
            .unwrap_err(),
        "resource_order"
    );
    assert!(cap.finish_compact_v2_entities_inner().is_err());

    // Oversized read_bytes triggers fallback; NUL token triggers fallback; empty token_ids counts as empty network.
    let role_expected = BTreeMap::from([
        ("Organization".to_string(), 1),
        ("PractitionerRole".to_string(), 1),
    ]);
    let mut cap_big = StreamingTypedHyperedgeCapture::new_inner(base_config(
        role_expected.clone(),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    let big_entity = encode_entity_copy(&[(
        "Organization",
        "org-1",
        HASH_A,
        None,
        5 * 1024 * 1024,
        Some(r#"{"active":true}"#),
    )]);
    assert_eq!(
        cap_big
            .feed_compact_v2_entity_copy_chunk_inner(&big_entity)
            .unwrap(),
        FeedPageStatus::Fallback
    );

    let mut cap_empty = StreamingTypedHyperedgeCapture::new_inner(base_config(
        role_expected,
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    cap_empty
        .load_compact_v2_network_refs_inner(
            vec![(1, vec![]), (2, vec![5])],
            vec![(5, "Organization/bad\0net".to_string())],
        )
        .unwrap();
    let org_ok = encode_entity_copy(&[(
        "Organization",
        "org-1",
        HASH_A,
        None,
        128,
        Some(r#"{"active":true}"#),
    )]);
    cap_empty
        .feed_compact_v2_entity_copy_chunk_inner(&org_ok)
        .unwrap();
    cap_empty.finish_compact_v2_entities_inner().unwrap();
    let empty_net_role = encode_role_copy(&[(
        "PractitionerRole",
        "role-1",
        HASH_A,
        None,
        128,
        2,
        Some(1),
        Some(r#"{"active":true}"#),
    )]);
    assert_eq!(
        cap_empty
            .feed_compact_v2_role_copy_chunk_inner(&empty_net_role)
            .unwrap(),
        FeedPageStatus::Accepted {
            has_insurance_plan: false
        }
    );
    cap_empty.finish_compact_v2_roles_inner().unwrap();
    let counts = cap_empty.finalize_inner().unwrap();
    assert_eq!(counts.provider_only_roles, 1);
    assert_eq!(counts.source_rows, 2);

    // Token containing NUL triggers fallback when referenced by a role.
    let mut cap_nul = StreamingTypedHyperedgeCapture::new_inner(base_config(
        BTreeMap::from([
            ("Organization".to_string(), 1),
            ("PractitionerRole".to_string(), 1),
        ]),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    cap_nul
        .load_compact_v2_network_refs_inner(
            vec![(2, vec![5])],
            vec![(5, "Organization/bad\0net".to_string())],
        )
        .unwrap();
    cap_nul
        .feed_compact_v2_entity_copy_chunk_inner(&org_ok)
        .unwrap();
    cap_nul.finish_compact_v2_entities_inner().unwrap();
    let nul_role = encode_role_copy(&[(
        "PractitionerRole",
        "role-1",
        HASH_A,
        None,
        128,
        2,
        Some(2),
        Some(r#"{"active":false}"#),
    )]);
    assert_eq!(
        cap_nul
            .feed_compact_v2_role_copy_chunk_inner(&nul_role)
            .unwrap(),
        FeedPageStatus::Fallback
    );
    // Fallback is terminal: subsequent finish/finalize on the same capture must be rejected.
    assert!(cap_nul.finish_compact_v2_roles_inner().is_err());
    assert!(cap_nul.finalize_inner().is_err());
}

#[test]
fn compact_v2_rejects_mixed_witness_mode_and_location_error_retry() {
    // Mixing compact-v2 after accepting witness rows must be rejected.
    let mut mixed = StreamingTypedHyperedgeCapture::new_inner(base_config(
        BTreeMap::from([
            ("Organization".to_string(), 1),
            ("Practitioner".to_string(), 1),
        ]),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    let org_witness = [WitnessPageRow {
        dataset_id: "dataset-1",
        resource_type: "Organization",
        resource_id: "org-1",
        payload_hash: HASH_A,
        payload_json: r#"{"active":true}"#,
        acquired_resource_sha256: None,
    }];
    mixed.feed_witness_rows(&org_witness, None).unwrap();
    let prac_copy = encode_entity_copy(&[(
        "Practitioner",
        "prac-1",
        HASH_A,
        None,
        128,
        Some(r#"{"active":true}"#),
    )]);
    assert!(mixed
        .feed_compact_v2_entity_copy_chunk_inner(&prac_copy)
        .is_err());
    assert!(mixed
        .load_compact_v2_network_refs_inner(vec![], vec![])
        .is_err());

    // Duplicate active street Location rejected before projection and stays terminal on retry.
    let mut dup_loc = StreamingTypedHyperedgeCapture::new_inner(base_config(
        BTreeMap::from([("Location".to_string(), 2)]),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    let loc_body = r#"{"status":"active","first_line":"100 Main St","city_name":"Boston","state_name":"MA","postal_code":"02110","country_code":"US"}"#;
    let dup_loc_copy = encode_entity_copy(&[
        ("Location", "loc-1", HASH_A, None, 256, Some(loc_body)),
        ("Location", "loc-1", HASH_B, None, 256, Some(loc_body)),
    ]);
    assert_eq!(
        dup_loc
            .feed_compact_v2_entity_copy_chunk_inner(&dup_loc_copy)
            .unwrap_err(),
        "resource_order"
    );
    assert!(dup_loc.finish_compact_v2_entities_inner().is_err());
    assert!(dup_loc.finalize_inner().is_err());
}

#[test]
fn compact_v2_rejects_raw_duplicate_keys_before_semantic_filtering() {
    // Two duplicate PractitionerRole rows with active:false both resolve to Skip,
    // still satisfy expected_counts, and must be rejected with resource_order.
    let mut dup_skipped_role = StreamingTypedHyperedgeCapture::new_inner(base_config(
        BTreeMap::from([("PractitionerRole".to_string(), 2)]),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    dup_skipped_role.finish_compact_v2_entities_inner().unwrap();
    let skipped_roles = encode_role_copy(&[
        (
            "PractitionerRole",
            "dup-role",
            HASH_A,
            None,
            128,
            0,
            None,
            Some(r#"{"active":false}"#),
        ),
        (
            "PractitionerRole",
            "dup-role",
            HASH_B,
            None,
            128,
            0,
            None,
            Some(r#"{"active":false}"#),
        ),
    ]);
    dup_skipped_role
        .feed_compact_v2_role_copy_chunk_inner(&skipped_roles)
        .unwrap();
    assert_eq!(
        dup_skipped_role
            .finish_compact_v2_roles_inner()
            .unwrap_err(),
        "resource_order"
    );
    assert!(dup_skipped_role.finish_compact_v2_roles_inner().is_err());
    assert!(dup_skipped_role.finalize_inner().is_err());

    // Duplicate across accepted hyperedge and skipped PractitionerRole must also fail.
    let mut dup_mixed_role = StreamingTypedHyperedgeCapture::new_inner(base_config(
        BTreeMap::from([
            ("Location".to_string(), 1),
            ("Organization".to_string(), 1),
            ("Practitioner".to_string(), 1),
            ("PractitionerRole".to_string(), 2),
        ]),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    let prac_body = format!(r#"{{"active":true,"npi":"{VALID_NPI_1}"}}"#);
    let loc_body = r#"{"status":"active","first_line":"100 Main St","city_name":"Boston","state_name":"MA","postal_code":"02110","country_code":"US"}"#;
    let entities = encode_entity_copy(&[
        ("Location", "loc-1", HASH_A, None, 256, Some(loc_body)),
        (
            "Organization",
            "net-1",
            HASH_A,
            None,
            128,
            Some(r#"{"active":true}"#),
        ),
        (
            "Practitioner",
            "prac-1",
            HASH_A,
            None,
            128,
            Some(&prac_body),
        ),
    ]);
    dup_mixed_role
        .feed_compact_v2_entity_copy_chunk_inner(&entities)
        .unwrap();
    dup_mixed_role.finish_compact_v2_entities_inner().unwrap();
    let mixed_roles = encode_role_copy(&[
        (
            "PractitionerRole",
            "shared-role-id",
            HASH_A,
            None,
            256,
            0,
            None,
            Some(
                r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","network_refs":["Organization/net-1"],"location_refs":["Location/loc-1"]}"#,
            ),
        ),
        (
            "PractitionerRole",
            "shared-role-id",
            HASH_B,
            None,
            128,
            0,
            None,
            Some(r#"{"active":false}"#),
        ),
    ]);
    dup_mixed_role
        .feed_compact_v2_role_copy_chunk_inner(&mixed_roles)
        .unwrap();
    assert_eq!(
        dup_mixed_role.finish_compact_v2_roles_inner().unwrap_err(),
        "resource_order"
    );

    // Duplicate inactive Location and inactive Practitioner are rejected immediately.
    let mut dup_inactive_loc = StreamingTypedHyperedgeCapture::new_inner(base_config(
        BTreeMap::from([("Location".to_string(), 2)]),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    let inactive_locs = encode_entity_copy(&[
        (
            "Location",
            "loc-inactive",
            HASH_A,
            None,
            128,
            Some(r#"{"status":"inactive"}"#),
        ),
        (
            "Location",
            "loc-inactive",
            HASH_B,
            None,
            128,
            Some(r#"{"status":"inactive"}"#),
        ),
    ]);
    assert_eq!(
        dup_inactive_loc
            .feed_compact_v2_entity_copy_chunk_inner(&inactive_locs)
            .unwrap_err(),
        "resource_order"
    );

    let mut dup_inactive_prac = StreamingTypedHyperedgeCapture::new_inner(base_config(
        BTreeMap::from([("Practitioner".to_string(), 2)]),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    let inactive_pracs = encode_entity_copy(&[
        (
            "Practitioner",
            "prac-inactive",
            HASH_A,
            None,
            128,
            Some(r#"{"active":false}"#),
        ),
        (
            "Practitioner",
            "prac-inactive",
            HASH_B,
            None,
            128,
            Some(r#"{"active":false}"#),
        ),
    ]);
    assert_eq!(
        dup_inactive_prac
            .feed_compact_v2_entity_copy_chunk_inner(&inactive_pracs)
            .unwrap_err(),
        "resource_order"
    );

    // Same resource_id across OrganizationAffiliation and PractitionerRole is distinct and allowed.
    let mut cross_type = StreamingTypedHyperedgeCapture::new_inner(base_config(
        BTreeMap::from([
            ("OrganizationAffiliation".to_string(), 1),
            ("PractitionerRole".to_string(), 1),
        ]),
        false,
        TypedCellPolicy::default(),
    ))
    .unwrap();
    cross_type.finish_compact_v2_entities_inner().unwrap();
    let distinct_roles = encode_role_copy(&[
        (
            "OrganizationAffiliation",
            "same-id",
            HASH_A,
            None,
            128,
            0,
            None,
            Some(r#"{"active":false}"#),
        ),
        (
            "PractitionerRole",
            "same-id",
            HASH_B,
            None,
            128,
            0,
            None,
            Some(r#"{"active":false}"#),
        ),
    ]);
    cross_type
        .feed_compact_v2_role_copy_chunk_inner(&distinct_roles)
        .unwrap();
    cross_type.finish_compact_v2_roles_inner().unwrap();
    assert_eq!(cross_type.finalize_inner().unwrap().source_rows, 2);
}

fn encode_network_tokens_copy(rows: &[(i32, &str)]) -> Vec<u8> {
    let mut out = COPY_HEADER.to_vec();
    for &(token_id, text) in rows {
        out.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut out, &token_id.to_be_bytes());
        write_field(&mut out, text.as_bytes());
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn encode_network_sets_copy(rows: &[(i32, &[i32])]) -> Vec<u8> {
    let mut out = COPY_HEADER.to_vec();
    for &(set_id, token_ids) in rows {
        out.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut out, &set_id.to_be_bytes());
        let mut arr = Vec::with_capacity(20 + token_ids.len() * 8);
        arr.extend_from_slice(&1i32.to_be_bytes()); // ndim
        arr.extend_from_slice(&0i32.to_be_bytes()); // has_null
        arr.extend_from_slice(&23i32.to_be_bytes()); // INT4 OID
        arr.extend_from_slice(&(token_ids.len() as i32).to_be_bytes());
        arr.extend_from_slice(&1i32.to_be_bytes()); // lower bound
        for &tid in token_ids {
            arr.extend_from_slice(&4i32.to_be_bytes());
            arr.extend_from_slice(&tid.to_be_bytes());
        }
        write_field(&mut out, &arr);
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

#[test]
fn compact_v2_binary_copy_network_dict_matches_list_loader_byte_for_byte() {
    let mut expected = BTreeMap::new();
    expected.insert("Location".to_string(), 1);
    expected.insert("Organization".to_string(), 2);
    expected.insert("Practitioner".to_string(), 1);
    expected.insert("PractitionerRole".to_string(), 3);
    let policy = TypedCellPolicy::default();

    let entity_copy = encode_entity_copy(&[
        (
            "Location",
            "loc-1",
            HASH_A,
            None,
            128,
            Some(
                r#"{"status":"active","first_line":"100 Main St","city_name":"Boston","state_name":"MA","postal_code":"02110","country_code":"US"}"#,
            ),
        ),
        (
            "Organization",
            "org-a",
            HASH_A,
            None,
            64,
            Some(r#"{"active":true}"#),
        ),
        (
            "Organization",
            "org-b",
            HASH_B,
            None,
            64,
            Some(r#"{"active":true}"#),
        ),
        (
            "Practitioner",
            "prac-1",
            HASH_A,
            None,
            64,
            Some(&format!(r#"{{"active":true,"npi":"{VALID_NPI_1}"}}"#)),
        ),
    ]);
    let role_copy = encode_role_copy(&[
        (
            "PractitionerRole",
            "role-1",
            HASH_A,
            None,
            128,
            2,
            Some(10),
            Some(
                r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","location_refs":["Location/loc-1"]}"#,
            ),
        ),
        (
            "PractitionerRole",
            "role-2",
            HASH_B,
            None,
            128,
            2,
            Some(20),
            Some(r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","location_refs":[]}"#),
        ),
        (
            "PractitionerRole",
            "role-3",
            HASH_C,
            None,
            128,
            2,
            Some(30),
            Some(
                r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","location_refs":["Location/loc-1"]}"#,
            ),
        ),
    ]);

    let mut list_cap =
        StreamingTypedHyperedgeCapture::new_inner(base_config(expected.clone(), false, policy))
            .unwrap();
    list_cap
        .load_compact_v2_network_refs_inner(
            vec![
                (10, vec![1, 2, 1]),
                (20, vec![2]),
                (30, vec![]),
                (99, vec![999]),
            ],
            vec![
                (1, "Organization/org-a".to_string()),
                (2, "Organization/org-b".to_string()),
            ],
        )
        .unwrap();
    list_cap
        .feed_compact_v2_entity_copy_chunk_inner(&entity_copy)
        .unwrap();
    list_cap.finish_compact_v2_entities_inner().unwrap();
    list_cap
        .feed_compact_v2_role_copy_chunk_inner(&role_copy)
        .unwrap();
    list_cap.finish_compact_v2_roles_inner().unwrap();
    let list_counts = list_cap.finalize_inner().unwrap();
    let list_tables = collect_all_table_bytes(&mut list_cap);

    let tokens_copy =
        encode_network_tokens_copy(&[(1, "Organization/org-a"), (2, "Organization/org-b")]);
    let sets_copy =
        encode_network_sets_copy(&[(10, &[1, 2, 1]), (20, &[2]), (30, &[]), (99, &[999])]);

    let mut copy_cap =
        StreamingTypedHyperedgeCapture::new_inner(base_config(expected.clone(), false, policy))
            .unwrap();
    for chunk in tokens_copy.chunks(7) {
        copy_cap
            .feed_compact_v2_network_tokens_copy_chunk_inner(chunk)
            .unwrap();
    }
    for chunk in sets_copy.chunks(9) {
        copy_cap
            .feed_compact_v2_network_sets_copy_chunk_inner(chunk)
            .unwrap();
    }
    copy_cap.finish_compact_v2_network_refs_inner().unwrap();
    for chunk in entity_copy.chunks(11) {
        assert_eq!(
            copy_cap
                .feed_compact_v2_entity_copy_chunk_inner(chunk)
                .unwrap(),
            FeedPageStatus::Accepted {
                has_insurance_plan: false
            }
        );
    }
    copy_cap.finish_compact_v2_entities_inner().unwrap();
    for chunk in role_copy.chunks(13) {
        assert_eq!(
            copy_cap
                .feed_compact_v2_role_copy_chunk_inner(chunk)
                .unwrap(),
            FeedPageStatus::Accepted {
                has_insurance_plan: false
            }
        );
    }
    copy_cap.finish_compact_v2_roles_inner().unwrap();
    let copy_counts = copy_cap.finalize_inner().unwrap();
    let copy_tables = collect_all_table_bytes(&mut copy_cap);

    assert_eq!(copy_counts, list_counts);
    assert_eq!(copy_tables, list_tables);

    // NUL token in binary COPY dictionary stream triggers fallback when referenced by a role.
    let mut nul_cap =
        StreamingTypedHyperedgeCapture::new_inner(base_config(expected.clone(), false, policy))
            .unwrap();
    let nul_tokens = encode_network_tokens_copy(&[(1, "Organization/org\0bad")]);
    let nul_sets = encode_network_sets_copy(&[(10, &[1])]);
    nul_cap
        .feed_compact_v2_network_tokens_copy_chunk_inner(&nul_tokens)
        .unwrap();
    nul_cap
        .feed_compact_v2_network_sets_copy_chunk_inner(&nul_sets)
        .unwrap();
    nul_cap.finish_compact_v2_network_refs_inner().unwrap();
    nul_cap
        .feed_compact_v2_entity_copy_chunk_inner(&entity_copy)
        .unwrap();
    nul_cap.finish_compact_v2_entities_inner().unwrap();
    assert_eq!(
        nul_cap
            .feed_compact_v2_role_copy_chunk_inner(&role_copy)
            .unwrap(),
        FeedPageStatus::Fallback
    );

    // Reject wrong column count in binary COPY token stream.
    let mut bad_cols =
        StreamingTypedHyperedgeCapture::new_inner(base_config(expected.clone(), false, policy))
            .unwrap();
    let mut wrong_col_buf = COPY_HEADER.to_vec();
    wrong_col_buf.extend_from_slice(&3i16.to_be_bytes());
    assert!(bad_cols
        .feed_compact_v2_network_tokens_copy_chunk_inner(&wrong_col_buf)
        .is_err());

    // Reject unfinalized streamed network refs when finishing entities.
    let mut unfin =
        StreamingTypedHyperedgeCapture::new_inner(base_config(expected.clone(), false, policy))
            .unwrap();
    unfin
        .feed_compact_v2_network_tokens_copy_chunk_inner(&tokens_copy)
        .unwrap();
    unfin
        .feed_compact_v2_entity_copy_chunk_inner(&entity_copy)
        .unwrap();
    assert!(unfin.finish_compact_v2_entities_inner().is_err());

    // Reject truncated token stream on finish_compact_v2_network_refs_inner.
    let mut trunc =
        StreamingTypedHyperedgeCapture::new_inner(base_config(expected, false, policy)).unwrap();
    trunc
        .feed_compact_v2_network_tokens_copy_chunk_inner(&tokens_copy[..tokens_copy.len() - 2])
        .unwrap();
    assert!(trunc.finish_compact_v2_network_refs_inner().is_err());
}
