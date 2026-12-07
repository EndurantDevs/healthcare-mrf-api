// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::*;
use crate::provider_directory_proof::{verify_content_page, ContentPageRow};
use crate::retained_fhir_capture::hash::verify_payload_hash_for_contract;

fn hash_json(json_str: &str, contract: &str, rt: &str) -> String {
    let Value::Object(map) = serde_json::from_str::<Value>(json_str).unwrap() else {
        panic!("object required");
    };
    verify_payload_hash_for_contract(&map, contract, rt).unwrap()
}

#[test]
fn v2_streaming_matches_full_json_across_contracts_and_families() {
    let mut verifier = CompactContentVerifier::new();
    verifier.add_tokens(&[
        (1, "https://api.example.test/fhir".to_owned()),
        (2, "HealthcareService/svc-1".to_owned()),
        (3, "HealthcareService/caf\u{00e9}\"q\\b".to_owned()),
        (4, "Organization/net-1".to_owned()),
    ]);
    verifier.add_reference_sets(&[
        (10, vec![Some(2), Some(3)]),
        (11, vec![Some(4)]),
        (12, vec![]),
        (13, vec![Some(2), None]),
        (14, vec![Some(999)]),
    ]);
    assert!(verifier.has_sets());
    assert_eq!(verifier.token_count(), 4);
    assert_eq!(verifier.set_count(), 3);
    assert_eq!(verifier.get_set_token_ids(10), Some(vec![2, 3]));
    assert_eq!(verifier.get_set_token_ids(12), Some(vec![]));
    assert_eq!(verifier.get_set_token_ids(13), None);
    assert_eq!(verifier.get_set_token_ids(14), None);

    let assembled_role = r#"{"active":true,"fhir_meta":{"lastUpdated":"2026-12-01","profile":["p1"]},"fhir_self_url":"https://api.example.test/fhir/PractitionerRole/pr-1","healthcare_service_refs":["HealthcareService/svc-1","HealthcareService/caf\u00e9\"q\\b"],"network_refs":["Organization/net-1"],"npi":"1234567890","resource_id":"pr-1","resource_url":"https://api.example.test/fhir/PractitionerRole/pr-1"}"#;
    let assembled_empty = r#"{"active":false,"healthcare_service_refs":[],"network_refs":null,"resource_id":"loc-1"}"#;

    for contract in [
        "transport_bound_v1",
        "transport_neutral_v2",
        "semantic_content_v3",
        "semantic_content_v4",
    ] {
        let role_hash = hash_json(assembled_role, contract, "PractitionerRole");
        let empty_hash = hash_json(assembled_empty, contract, "Location");
        let v2_entries = vec![
            CompactV2Row {
                resource_type: "PractitionerRole".to_owned(),
                resource_id: "pr-1".to_owned(),
                payload_hash: role_hash.clone(),
                has_acquired_sha256: false,
                payload_text: r#"{"active":true,"npi":"1234567890"}"#.to_owned(),
                provenance_json: r#"{"fhir_meta":{"lastUpdated":"2026-12-01","profile":["p1"]}}"#
                    .to_owned(),
                restore_resource_id: true,
                url_prefix_token_id: Some(1),
                url_restore_mask: 3,
                service_field_state: 2,
                service_set_id: Some(10),
                network_field_state: 2,
                network_set_id: Some(11),
            },
            CompactV2Row {
                resource_type: "Location".to_owned(),
                resource_id: "loc-1".to_owned(),
                payload_hash: empty_hash.clone(),
                has_acquired_sha256: false,
                payload_text: r#"{"active":false,"resource_id":"loc-1"}"#.to_owned(),
                provenance_json: "{}".to_owned(),
                restore_resource_id: false,
                url_prefix_token_id: None,
                url_restore_mask: 0,
                service_field_state: 2,
                service_set_id: Some(12),
                network_field_state: 1,
                network_set_id: None,
            },
            CompactV2Row {
                resource_type: "Location".to_owned(),
                resource_id: "loc-bad-set".to_owned(),
                payload_hash: empty_hash.clone(),
                has_acquired_sha256: false,
                payload_text: r#"{"active":false}"#.to_owned(),
                provenance_json: "{}".to_owned(),
                restore_resource_id: false,
                url_prefix_token_id: None,
                url_restore_mask: 0,
                service_field_state: 2,
                service_set_id: Some(13),
                network_field_state: 0,
                network_set_id: None,
            },
        ];
        let full_entries = vec![
            ContentPageRow {
                resource_type: "PractitionerRole".to_owned(),
                resource_id: "pr-1".to_owned(),
                payload_hash: role_hash,
                payload_json_text: assembled_role.to_owned(),
                has_acquired_sha256: false,
            },
            ContentPageRow {
                resource_type: "Location".to_owned(),
                resource_id: "loc-1".to_owned(),
                payload_hash: empty_hash,
                payload_json_text: assembled_empty.to_owned(),
                has_acquired_sha256: false,
            },
        ];
        let compact_out = verifier.verify_v2_page(&v2_entries, Some(contract));
        let full_out = verify_content_page(&full_entries, Some(contract));
        assert!(
            compact_out.fallback_indices.is_empty(),
            "contract={contract}"
        );
        assert_eq!(compact_out.family_runs, full_out.family_runs);
    }
}

#[test]
fn v1_and_mismatch_fallback_behave_identically() {
    let mut verifier = CompactContentVerifier::new();
    verifier.add_tokens(&[(5, "Organization/net-5".to_owned())]);
    let assembled = r#"{"active":true,"healthcare_service_refs":["HealthcareService/00112233445566778899aabbccddeeff"],"network_refs":["Organization/net-5"],"resource_id":"pr-v1"}"#;
    let expected_hash = hash_json(assembled, "semantic_content_v4", "PractitionerRole");
    let entries = vec![
        CompactV1Row {
            resource_type: "PractitionerRole".to_owned(),
            resource_id: "pr-v1".to_owned(),
            payload_hash: expected_hash,
            has_acquired_sha256: false,
            payload_text: r#"{"active":true}"#.to_owned(),
            provenance_json: "{}".to_owned(),
            restore_resource_id: true,
            service_field_state: 2,
            canonical_refs: Some(vec!["00112233-4455-6677-8899-aabbccddeeff".to_owned()]),
            fallback_refs: None,
            network_field_state: 2,
            network_token_ids: Some(vec![Some(5)]),
        },
        CompactV1Row {
            resource_type: "PractitionerRole".to_owned(),
            resource_id: "pr-bad".to_owned(),
            payload_hash: "f".repeat(64),
            has_acquired_sha256: false,
            payload_text: r#"{"active":true}"#.to_owned(),
            provenance_json: "{}".to_owned(),
            restore_resource_id: true,
            service_field_state: 0,
            canonical_refs: None,
            fallback_refs: None,
            network_field_state: 0,
            network_token_ids: None,
        },
    ];
    let checked = verifier.verify_v1_page(&entries, Some("semantic_content_v4"));
    assert_eq!(checked.fallback_indices, vec![1]);
    assert_eq!(checked.family_runs.len(), 1);
    assert_eq!(checked.family_runs[0].2, 2);
}

#[test]
fn v2_url_restore_preserves_raw_resource_type() {
    let mut verifier = CompactContentVerifier::new();
    verifier.add_tokens(&[(1, "https://api.example/fhir".to_owned())]);
    verifier.add_reference_sets(&[]);
    let raw_url_payload =
        r#"{"name":"Acme","resource_url":"https://api.example/fhir/ Organization /org-1"}"#;
    let trimmed_url_payload =
        r#"{"name":"Acme","resource_url":"https://api.example/fhir/Organization/org-1"}"#;
    let raw_hash = hash_json(raw_url_payload, "transport_bound_v1", "Organization");
    let trimmed_hash = hash_json(trimmed_url_payload, "transport_bound_v1", "Organization");
    let make_row = |ph: String| CompactV2Row {
        resource_type: " Organization ".to_owned(),
        resource_id: "org-1".to_owned(),
        payload_hash: ph,
        has_acquired_sha256: false,
        payload_text: r#"{"name":"Acme"}"#.to_owned(),
        provenance_json: "{}".to_owned(),
        restore_resource_id: false,
        url_prefix_token_id: Some(1),
        url_restore_mask: 1,
        service_field_state: 0,
        network_field_state: 0,
        service_set_id: None,
        network_set_id: None,
    };
    let ok_out = verifier.verify_v2_page(&[make_row(raw_hash)], Some("transport_bound_v1"));
    assert!(ok_out.fallback_indices.is_empty());
    let bad_out = verifier.verify_v2_page(&[make_row(trimmed_hash)], Some("transport_bound_v1"));
    assert_eq!(bad_out.fallback_indices, vec![0]);
}
