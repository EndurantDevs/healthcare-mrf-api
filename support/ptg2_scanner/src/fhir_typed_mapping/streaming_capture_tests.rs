// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::streaming_capture::{
    FeedPageStatus, StreamingCaptureConfig, StreamingTypedHyperedgeCapture,
};
use super::streaming_capture_helpers::{check_period_allowed, raw_address_sha256, PeriodCheck};
use super::write_hex_digest;
use crate::fhir_plan_tier_copy::PlanTierSelectorCache;
use crate::fhir_typed_copy::TypedCellPolicy;
use crate::fhir_witness_page::WitnessPageRow;
use std::collections::BTreeMap;

const HASH_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const HASH_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const HASH_C: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const VALID_NPI_1: &str = "1234567893";
const VALID_NPI_2: &str = "1245319599";

fn make_row<'a>(
    rtype: &'a str,
    rid: &'a str,
    hash: &'a str,
    payload: &'a str,
) -> WitnessPageRow<'a> {
    WitnessPageRow {
        dataset_id: "dataset-1",
        resource_type: rtype,
        resource_id: rid,
        payload_hash: hash,
        payload_json: payload,
        acquired_resource_sha256: None,
    }
}

#[test]
fn streaming_capture_produces_all_eight_tables_in_single_pass() {
    let mut expected = BTreeMap::new();
    expected.insert("Location".to_string(), 2);
    expected.insert("Organization".to_string(), 2);
    expected.insert("OrganizationAffiliation".to_string(), 1);
    expected.insert("Practitioner".to_string(), 1);
    expected.insert("PractitionerRole".to_string(), 3);

    let mut cap = StreamingTypedHyperedgeCapture::new_inner(StreamingCaptureConfig {
        dataset_id: "dataset-1".to_string(),
        source_id: "source-1".to_string(),
        source_uri_base: "https://example.org/fhir".to_string(),
        as_of_iso: "2026-06-15".to_string(),
        expected_counts: expected,
        completion_v3: false,
        plan_tiers: false,
        cell_policy: TypedCellPolicy::default(),
        max_page_bytes: 8 * 1024 * 1024,
    })
    .expect("construct capture");

    let org_net_json = format!(r#"{{"active":true,"npi":"{VALID_NPI_1}"}}"#);
    let org_inactive_json = format!(r#"{{"active":false,"npi":"{VALID_NPI_2}"}}"#);
    let prac_json = format!(r#"{{"active":true,"npi":"{VALID_NPI_2}"}}"#);
    let page = vec![
        make_row(
            "Location",
            "loc-1",
            HASH_A,
            r#"{"status":"active","first_line":"100 Main St","city_name":"Boston","state_name":"MA","postal_code":"02110","country_code":"US"}"#,
        ),
        make_row(
            "Location",
            "loc-inactive",
            HASH_B,
            r#"{"status":"inactive","first_line":"200 Oak St","city_name":"Boston","state_name":"MA","postal_code":"02110","country_code":"US"}"#,
        ),
        make_row("Organization", "org-inactive", HASH_B, &org_inactive_json),
        make_row("Organization", "org-net", HASH_A, &org_net_json),
        make_row(
            "OrganizationAffiliation",
            "aff-1",
            HASH_A,
            r#"{"active":true,"participating_organization_ref":"Organization/org-net","network_refs":["Organization/org-net","Organization/org-net"],"location_refs":["Location/loc-1"],"period_start":"2026-01-01T00:00:00Z","period_end":"2026-12-31"}"#,
        ),
        make_row("Practitioner", "prac-1", HASH_A, &prac_json),
        make_row(
            "PractitionerRole",
            "123_group_456",
            HASH_A,
            r#"{"active":true,"practitioner_ref":"https://example.org/fhir/Practitioner/prac-1","network_refs":["Organization/org-net"],"location_refs":["Location/loc-1","Location/loc-inactive"],"period_start":"2026-02-01"}"#,
        ),
        make_row(
            "PractitionerRole",
            "role-empty-nets",
            HASH_C,
            r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","network_refs":[],"location_refs":["Location/loc-1"],"period_end":"2025-01-01"}"#,
        ),
        make_row(
            "PractitionerRole",
            "role-provider-only",
            HASH_B,
            r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","network_refs":["Organization/org-net","Organization/org-net"],"location_refs":[]}"#,
        ),
    ];

    let status = cap.feed_witness_rows(&page, None).expect("feed page");
    assert_eq!(
        status,
        FeedPageStatus::Accepted {
            has_insurance_plan: false
        }
    );
    let counts = cap.finalize_inner().expect("finalize");
    assert_eq!(counts.source_rows, 9);
    assert_eq!(counts.projected_rows, 9);
    assert_eq!(counts.pair_rows, 2); // aff-1 (1x1) + role-1 (1x1)
    assert_eq!(counts.reference_rows, 3); // aff-1 (2x1) + role-1 (1x1)
    assert_eq!(counts.provider_only_roles, 1); // role-empty-nets has empty network_refs

    for (table, expected_rows) in [
        ("networks", 1),
        ("locations", 1),
        ("network_sets", 2),
        ("location_sets", 1),
        ("roles", 2),
        ("provider_only_roles", 1),
        ("period_bounds", 3),
        ("organizations", 2),
    ] {
        let (bytes, row_count) = cap.next_table_batch_bytes(table, 100).expect("emit batch");
        assert_eq!(row_count, expected_rows, "table={table}");
        assert!(!bytes.is_empty(), "table={table}");
        let (empty_bytes, zero) = cap.next_table_batch_bytes(table, 100).expect("emit eof");
        assert_eq!(zero, 0);
        assert!(empty_bytes.is_empty());
    }
}

#[test]
fn streaming_capture_plan_tier_cache_miss_is_atomic() {
    let mut expected = BTreeMap::new();
    expected.insert("Location".to_string(), 1);
    expected.insert("Practitioner".to_string(), 1);
    expected.insert("PractitionerRole".to_string(), 1);

    let mut cap = StreamingTypedHyperedgeCapture::new_inner(StreamingCaptureConfig {
        dataset_id: "dataset-1".to_string(),
        source_id: "source-1".to_string(),
        source_uri_base: "https://example.org/fhir".to_string(),
        as_of_iso: "2026-06-15".to_string(),
        expected_counts: expected,
        completion_v3: false,
        plan_tiers: true,
        cell_policy: TypedCellPolicy::default(),
        max_page_bytes: 8 * 1024 * 1024,
    })
    .expect("construct capture");

    let prac_json = format!(r#"{{"active":true,"npi":"{VALID_NPI_1}"}}"#);
    let entity_page = vec![
        make_row(
            "Location",
            "loc-1",
            HASH_A,
            r#"{"status":"active","first_line":"100 Main St","city_name":"Boston","state_name":"MA","postal_code":"02110","country_code":"US"}"#,
        ),
        make_row("Practitioner", "prac-1", HASH_A, &prac_json),
    ];
    let mut cache = PlanTierSelectorCache::default();
    assert_eq!(
        cap.feed_witness_rows(&entity_page, Some(&cache)).unwrap(),
        FeedPageStatus::Accepted {
            has_insurance_plan: false
        }
    );

    let tier_hash = "1".repeat(64);
    let role_payload = format!(
        r#"{{"active":true,"practitioner_ref":"Practitioner/prac-1","network_refs":[],"location_refs":["Location/loc-1"],"network_key_id":"{tier_hash}","plan_scope":{{"k":"v"}},"network_tier":"tier1","insurance_plan_refs":["InsurancePlan/p1"]}}"#
    );
    let role_page = vec![make_row(
        "PractitionerRole",
        "role-1",
        HASH_A,
        &role_payload,
    )];

    // Cache miss must not mutate capture state.
    assert_eq!(
        cap.feed_witness_rows(&role_page, Some(&cache)).unwrap(),
        FeedPageStatus::PlanCacheMiss
    );

    let selector = format!(
        r#"{{"insurance_plan_refs":["InsurancePlan/p1"],"network_key_id":"{tier_hash}","network_tier":"tier1","plan_scope":{{"k":"v"}}}}"#
    );
    cache.insert_entry(selector, vec![]);
    assert_eq!(
        cap.feed_witness_rows(&role_page, Some(&cache)).unwrap(),
        FeedPageStatus::Accepted {
            has_insurance_plan: false
        }
    );
    let counts = cap.finalize_inner().unwrap();
    assert_eq!(counts.pair_rows, 1);
    assert_eq!(counts.reference_rows, 1);
}

#[test]
fn period_validation_handles_bounds_and_fallbacks() {
    let as_of = (2026, 6, 15);
    assert_eq!(
        check_period_allowed(None, None, as_of),
        PeriodCheck::Allowed
    );
    assert_eq!(
        check_period_allowed(Some("2026-06-15"), Some("2026-06-15"), as_of),
        PeriodCheck::Allowed
    );
    assert_eq!(
        check_period_allowed(Some("2026-06-16"), None, as_of),
        PeriodCheck::Disallowed
    );
    assert_eq!(
        check_period_allowed(None, Some("2026-06-14"), as_of),
        PeriodCheck::Disallowed
    );
    assert_eq!(
        check_period_allowed(Some("2024-02-29T12:30:45.123-05:00"), None, as_of),
        PeriodCheck::Allowed
    );
    assert_eq!(
        check_period_allowed(Some("2025-02-29"), None, as_of),
        PeriodCheck::Disallowed
    );
    assert_eq!(
        check_period_allowed(Some("2026-01-01T24:00:00Z"), None, as_of),
        PeriodCheck::Fallback
    );
    assert_eq!(
        check_period_allowed(Some("2026-01-01T00:00:00+15:00"), None, as_of),
        PeriodCheck::Fallback
    );
}

#[test]
fn raw_address_sha256_matches_pg_jsonb_build_array() {
    let addr = [
        Some("100 Main St".to_string()),
        None,
        Some("Boston".to_string()),
        Some("MA".to_string()),
        Some("02110".to_string()),
        Some("US".to_string()),
    ];
    let digest = raw_address_sha256(&addr);
    let mut hex = [0u8; 64];
    write_hex_digest(&mut hex, &digest);
    // SHA-256 of `["100 Main St", null, "Boston", "MA", "02110", "US"]`
    use sha2::{Digest, Sha256};
    let expected = Sha256::digest(br#"["100 Main St", null, "Boston", "MA", "02110", "US"]"#);
    let mut expected_hex = [0u8; 64];
    write_hex_digest(&mut expected_hex, &expected);
    assert_eq!(hex, expected_hex);
}

#[test]
fn streaming_capture_auto_releases_tables_on_eof_and_is_idempotent() {
    let mut expected = BTreeMap::new();
    expected.insert("Location".to_string(), 1);
    expected.insert("Organization".to_string(), 1);
    expected.insert("Practitioner".to_string(), 1);
    expected.insert("PractitionerRole".to_string(), 2);

    let mut cap = StreamingTypedHyperedgeCapture::new_inner(StreamingCaptureConfig {
        dataset_id: "dataset-1".to_string(),
        source_id: "source-eof".to_string(),
        source_uri_base: "https://example.org/fhir".to_string(),
        as_of_iso: "2026-06-15".to_string(),
        expected_counts: expected,
        completion_v3: false,
        plan_tiers: false,
        cell_policy: TypedCellPolicy::default(),
        max_page_bytes: 8 * 1024 * 1024,
    })
    .expect("construct capture");

    let org_payload = format!(r#"{{"active":true,"npi":"{VALID_NPI_1}"}}"#);
    let loc_payload = r#"{"status":"active","first_line":"100 Main St","city_name":"Boston","state_name":"MA","postal_code":"02110","country_code":"US"}"#;
    let prac_payload = format!(r#"{{"active":true,"npi":"{VALID_NPI_2}"}}"#);
    let role_payload = r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","network_refs":["Organization/net-1"],"location_refs":["Location/loc-1"],"period_start":"2026-01-01","period_end":"2026-12-31"}"#;
    let po_role_payload = r#"{"active":true,"practitioner_ref":"Practitioner/prac-1","network_refs":["Organization/net-1"],"location_refs":[]}"#;

    let rows = vec![
        make_row("Location", "loc-1", HASH_B, loc_payload),
        make_row("Organization", "net-1", HASH_A, &org_payload),
        make_row("Practitioner", "prac-1", HASH_C, &prac_payload),
        make_row("PractitionerRole", "role-1", HASH_A, role_payload),
        make_row("PractitionerRole", "role-2", HASH_B, po_role_payload),
    ];
    cap.feed_witness_rows(&rows, None).unwrap();
    let counts = cap.finalize_inner().unwrap();
    assert_eq!(counts.pair_rows, 1);
    assert_eq!(cap.provider_only_roles.len(), 1);
    assert_eq!(cap.canon_period_bounds.len(), 1);

    for table in [
        "networks",
        "locations",
        "network_sets",
        "location_sets",
        "roles",
        "provider_only_roles",
        "period_bounds",
        "organizations",
    ] {
        let mut drained_rows = 0usize;
        loop {
            let (bytes, count) = cap.next_table_batch_bytes(table, 1).unwrap();
            if count == 0 {
                assert!(bytes.is_empty());
                break;
            }
            drained_rows += count;
        }
        // Repeated call after EOF auto-release must remain empty and succeed.
        assert_eq!(
            cap.next_table_batch_bytes(table, 10).unwrap(),
            (Vec::new(), 0)
        );
        assert!(drained_rows >= 1, "expected rows in {table}");
    }
    // Verify backing allocations were actually deallocated on EOF.
    assert_eq!(cap.canon_networks.capacity(), 0);
    assert_eq!(cap.canon_locations.capacity(), 0);
    assert_eq!(cap.locations.capacity(), 0);
    assert_eq!(cap.canon_net_sets.capacity(), 0);
    assert_eq!(cap.canon_loc_sets.capacity(), 0);
    assert_eq!(cap.accepted_roles.capacity(), 0);
    assert_eq!(cap.accepted_arena.capacity(), 0);
    assert_eq!(cap.provider_only_roles.capacity(), 0);
    assert_eq!(cap.provider_only_arena.capacity(), 0);
    assert_eq!(cap.canon_period_bounds.capacity(), 0);
    assert_eq!(cap.org_coverage.capacity(), 0);
}
