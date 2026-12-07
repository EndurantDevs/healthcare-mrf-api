// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Universal Provider Directory content-proof verification and proof-shard record building.

use crate::provider_directory_rows::is_sha256_hex;
use crate::retained_fhir_capture::hash::{
    has_unsupported_python_number, semantic_proof_hash_components, sha256_bytes_hex,
    subset_payload_hash, verify_payload_hash_any_legacy_or_v3, verify_payload_hash_for_contract,
    write_string, SemanticHashComponents,
};
use crate::retained_fhir_capture::python_whitespace;
use rayon::prelude::*;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// Bump whenever any verification or proof-record output could change.
pub const CONTRACT: &str = "provider_directory_proof_v1";

const PARALLEL_THRESHOLD: usize = 16;
const ADDRESS_FIELDS: [&str; 4] = ["first_line", "city_name", "state_code", "postal_code"];

pub struct ContentPageRow {
    pub resource_type: String,
    pub resource_id: String,
    pub payload_hash: String,
    pub payload_json_text: String,
    pub has_acquired_sha256: bool,
}

pub struct VerifiedContentPage {
    pub family_runs: Vec<(String, Vec<u8>, usize)>,
    pub fallback_indices: Vec<usize>,
}

pub struct ProofTextRow {
    pub resource_type: String,
    pub resource_id: String,
    pub payload_hash: String,
    pub payload_json_text: String,
}

#[derive(Clone)]
pub struct ProofMapRow {
    pub resource_type: String,
    pub resource_id: String,
    pub payload_hash: String,
    pub payload: Map<String, Value>,
}

pub struct EncodedProofRecord {
    pub index: usize,
    pub resource_type: String,
    pub resource_id: String,
    pub payload_hash: String,
    pub line: Vec<u8>,
}

pub struct CompleteProofBatch {
    pub uncompressed: Vec<u8>,
    pub input_sha256: String,
    pub resource_count: usize,
    pub resource_type: String,
    pub first_identity: [String; 3],
    pub last_identity: [String; 3],
}

pub enum ProofBatchResult {
    Complete(CompleteProofBatch),
    Partial {
        encoded: Vec<EncodedProofRecord>,
        fallback_indices: Vec<usize>,
    },
    Error(&'static str),
}

struct ContentRowResult {
    resource_type: String,
    identity_line: Vec<u8>,
    verified: bool,
}

enum RowBuildOutcome {
    Encoded(EncodedProofRecord),
    Fallback(usize),
}

fn is_valid_contract(contract: &str) -> bool {
    matches!(
        contract,
        "transport_bound_v1"
            | "transport_neutral_v2"
            | "semantic_content_v3"
            | "semantic_content_v4"
    )
}

fn is_semantic_contract(contract: &str) -> bool {
    matches!(contract, "semantic_content_v3" | "semantic_content_v4")
}

pub(crate) fn format_identity_line(
    resource_type: &str,
    resource_id: &str,
    payload_hash: &str,
) -> Vec<u8> {
    let mut out =
        Vec::with_capacity(resource_type.len() + resource_id.len() + payload_hash.len() + 10);
    out.push(b'[');
    write_string(resource_type, true, &mut out);
    out.push(b',');
    write_string(resource_id, true, &mut out);
    out.push(b',');
    write_string(payload_hash, true, &mut out);
    out.push(b']');
    out
}

fn verify_content_row(row: &ContentPageRow, contract: Option<&str>) -> ContentRowResult {
    let rt = row.resource_type.trim_matches(python_whitespace);
    let rid = row.resource_id.trim_matches(python_whitespace);
    let ph = row.payload_hash.trim_matches(python_whitespace);
    let identity_line = format_identity_line(rt, rid, ph);
    if rt.is_empty() || rid.is_empty() || !is_sha256_hex(ph) {
        return ContentRowResult {
            resource_type: rt.to_owned(),
            identity_line,
            verified: false,
        };
    }
    let verified = match serde_json::from_str::<Value>(&row.payload_json_text) {
        Ok(Value::Object(map)) if !map.values().any(has_unsupported_python_number) => {
            if row.has_acquired_sha256 {
                subset_payload_hash(&map) == ph
            } else if let Some(contract) = contract {
                verify_payload_hash_for_contract(&map, contract, rt)
                    .is_ok_and(|expected| expected == ph)
            } else {
                verify_payload_hash_any_legacy_or_v3(&map, ph).unwrap_or(false)
            }
        }
        _ => false,
    };
    ContentRowResult {
        resource_type: rt.to_owned(),
        identity_line,
        verified,
    }
}

/// Verify one ordered content-proof page across any resource family and hash contract.
/// Rows that cannot be verified natively or fail verification are returned in `fallback_indices`.
pub fn verify_content_page(rows: &[ContentPageRow], contract: Option<&str>) -> VerifiedContentPage {
    let outcomes: Vec<ContentRowResult> = if rows.len() >= PARALLEL_THRESHOLD {
        rows.par_iter()
            .map(|row| verify_content_row(row, contract))
            .collect()
    } else {
        rows.iter()
            .map(|row| verify_content_row(row, contract))
            .collect()
    };
    let mut family_runs: Vec<(String, Vec<u8>, usize)> = Vec::new();
    let mut fallback_indices = Vec::new();
    for (index, outcome) in outcomes.into_iter().enumerate() {
        if !outcome.verified {
            fallback_indices.push(index);
        }
        if let Some(last) = family_runs.last_mut()
            && last.0 == outcome.resource_type
        {
            last.1.push(b'\n');
            last.1.extend_from_slice(&outcome.identity_line);
            last.2 += 1;
        } else {
            family_runs.push((outcome.resource_type, outcome.identity_line, 1));
        }
    }
    VerifiedContentPage {
        family_runs,
        fallback_indices,
    }
}

fn clean_text_nonempty(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::String(text)) => !text.trim_matches(python_whitespace).is_empty(),
        Some(_) => true,
    }
}

fn clean_npi_text(value: Option<&Value>) -> Option<String> {
    match value {
        None | Some(Value::Null) => Some(String::new()),
        Some(Value::String(text)) => Some(text.trim_matches(python_whitespace).to_owned()),
        Some(Value::Bool(true)) => Some("True".to_owned()),
        Some(Value::Bool(false)) => Some("False".to_owned()),
        Some(Value::Number(number)) => {
            let text = number.as_str();
            Some(if text == "-0" {
                "0".to_owned()
            } else {
                text.to_owned()
            })
        }
        Some(_) => None,
    }
}

fn payload_metrics(
    resource_type: &str,
    payload: &Map<String, Value>,
) -> Option<(String, usize, u8, u8)> {
    let npi = if matches!(
        resource_type,
        "HealthcareService" | "Organization" | "Practitioner" | "PractitionerRole"
    ) {
        clean_npi_text(payload.get("npi"))?
    } else {
        String::new()
    };
    let addresses = if resource_type == "Organization" {
        payload.get("address_json")
    } else if matches!(resource_type, "Location" | "Practitioner") {
        payload.get("addresses")
    } else {
        None
    };
    let address_records = addresses.and_then(Value::as_array).map_or(0, Vec::len);
    let addressed_location = u8::from(
        resource_type == "Location"
            && (address_records > 0
                || ADDRESS_FIELDS
                    .iter()
                    .any(|field| clean_text_nonempty(payload.get(*field)))),
    );
    let geocoded_location = u8::from(
        resource_type == "Location"
            && clean_text_nonempty(payload.get("latitude"))
            && clean_text_nonempty(payload.get("longitude")),
    );
    Some((npi, address_records, addressed_location, geocoded_location))
}

fn practitioner_projection_valid(payload: &Map<String, Value>, expected_as_of: &str) -> bool {
    let is_present = |field: &str| payload.get(field).is_some_and(|value| !value.is_null());
    let age_present = [is_present("age_years"), is_present("age_as_of")];
    if age_present.iter().any(|&p| p) && age_present.iter().any(|&p| !p) {
        return false;
    }
    let practice_present = [
        is_present("years_of_practice"),
        is_present("years_of_practice_as_of"),
        is_present("years_of_practice_basis"),
        is_present("years_of_practice_start_date"),
    ];
    if practice_present.iter().any(|&p| p) && practice_present.iter().any(|&p| !p) {
        return false;
    }
    for field in ["age_as_of", "years_of_practice_as_of"] {
        match payload.get(field) {
            None | Some(Value::Null) => {}
            Some(Value::String(date)) if date == expected_as_of => {}
            _ => return false,
        }
    }
    true
}

fn write_string_array(values: &[String], out: &mut Vec<u8>) {
    out.push(b'[');
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        write_string(value, true, out);
    }
    out.push(b']');
}

fn encode_proof_record_line(
    resource_type: &str,
    resource_id: &str,
    payload_hash: &str,
    metrics: &(String, usize, u8, u8),
    semantic: Option<(&str, &SemanticHashComponents)>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    out.push(b'[');
    write_string(resource_type, true, &mut out);
    out.push(b',');
    write_string(resource_id, true, &mut out);
    out.push(b',');
    write_string(payload_hash, true, &mut out);
    out.push(b',');
    write_string(&metrics.0, true, &mut out);
    out.push(b',');
    out.extend_from_slice(metrics.1.to_string().as_bytes());
    out.push(b',');
    out.push(b'0' + metrics.2);
    out.push(b',');
    out.push(b'0' + metrics.3);
    if let Some((contract, components)) = semantic {
        out.push(b',');
        write_string(contract, true, &mut out);
        out.push(b',');
        write_string(&components.base_hash, true, &mut out);
        out.push(b',');
        write_string_array(&components.name_hashes, &mut out);
        if let Some(primary) = &components.primary_name_hashes {
            out.push(b',');
            write_string_array(primary, &mut out);
        }
    }
    out.push(b']');
    out
}

fn build_record_for_map(
    index: usize,
    rt: &str,
    rid: &str,
    ph: &str,
    map: Map<String, Value>,
    contract: &str,
    verify_non_semantic_hash: bool,
) -> RowBuildOutcome {
    if rt.is_empty()
        || rid.is_empty()
        || !is_sha256_hex(ph)
        || map.values().any(has_unsupported_python_number)
    {
        return RowBuildOutcome::Fallback(index);
    }
    let Some(metrics) = payload_metrics(rt, &map) else {
        return RowBuildOutcome::Fallback(index);
    };
    let line = if is_semantic_contract(contract) {
        let Ok(components) = semantic_proof_hash_components(map, contract, rt) else {
            return RowBuildOutcome::Fallback(index);
        };
        if components.payload_hash != ph {
            return RowBuildOutcome::Fallback(index);
        }
        encode_proof_record_line(rt, rid, ph, &metrics, Some((contract, &components)))
    } else {
        if verify_non_semantic_hash
            && !verify_payload_hash_for_contract(&map, contract, rt)
                .is_ok_and(|expected| expected == ph)
        {
            return RowBuildOutcome::Fallback(index);
        }
        encode_proof_record_line(rt, rid, ph, &metrics, None)
    };
    RowBuildOutcome::Encoded(EncodedProofRecord {
        index,
        resource_type: rt.to_owned(),
        resource_id: rid.to_owned(),
        payload_hash: ph.to_owned(),
        line,
    })
}

fn finalize_proof_records(outcomes: Vec<RowBuildOutcome>) -> ProofBatchResult {
    let mut has_fallback = false;
    for outcome in &outcomes {
        if matches!(outcome, RowBuildOutcome::Fallback(_)) {
            has_fallback = true;
            break;
        }
    }
    if has_fallback {
        let mut encoded = Vec::with_capacity(outcomes.len());
        let mut fallback_indices = Vec::new();
        for outcome in outcomes {
            match outcome {
                RowBuildOutcome::Encoded(record) => encoded.push(record),
                RowBuildOutcome::Fallback(index) => fallback_indices.push(index),
            }
        }
        return ProofBatchResult::Partial {
            encoded,
            fallback_indices,
        };
    }
    let mut by_key: BTreeMap<(String, String), (String, Vec<u8>)> = BTreeMap::new();
    let mut total_bytes = 0usize;
    for outcome in outcomes {
        let RowBuildOutcome::Encoded(record) = outcome else {
            continue;
        };
        let key = (record.resource_type, record.resource_id);
        match by_key.get(&key) {
            Some((_, existing)) if existing != &record.line => {
                return ProofBatchResult::Error(
                    "provider directory batch resource identity conflicts",
                );
            }
            Some(_) => {}
            None => {
                total_bytes += record.line.len() + 1;
                by_key.insert(key, (record.payload_hash, record.line));
            }
        }
    }
    if by_key.is_empty() {
        return ProofBatchResult::Error("provider directory proof shard is empty");
    }
    let first_entry = by_key.first_key_value().unwrap();
    let last_entry = by_key.last_key_value().unwrap();
    if first_entry.0 .0 != last_entry.0 .0 {
        return ProofBatchResult::Error("provider directory proof shard spans resource families");
    }
    let resource_type = first_entry.0 .0.clone();
    let first_identity = [
        first_entry.0 .0.clone(),
        first_entry.0 .1.clone(),
        first_entry.1 .0.clone(),
    ];
    let last_identity = [
        last_entry.0 .0.clone(),
        last_entry.0 .1.clone(),
        last_entry.1 .0.clone(),
    ];
    let resource_count = by_key.len();
    let mut uncompressed = Vec::with_capacity(total_bytes);
    for (_, (_, line)) in by_key {
        uncompressed.extend_from_slice(&line);
        uncompressed.push(b'\n');
    }
    let input_sha256 = sha256_bytes_hex(&uncompressed);
    ProofBatchResult::Complete(CompleteProofBatch {
        uncompressed,
        input_sha256,
        resource_count,
        resource_type,
        first_identity,
        last_identity,
    })
}

/// Build proof-shard records directly from raw stored JSON text rows.
pub fn build_proof_records_from_text(
    rows: &[ProofTextRow],
    contract: &str,
    semantic_projection_as_of: Option<&str>,
    strip_native_roles: bool,
    verify_non_semantic_hash: bool,
) -> ProofBatchResult {
    if !is_valid_contract(contract) {
        return ProofBatchResult::Error("provider directory proof hash contract is invalid");
    }
    if rows.is_empty() {
        return ProofBatchResult::Error("provider directory proof shard is empty");
    }
    let is_semantic = is_semantic_contract(contract);
    let build_one = |(index, row): (usize, &ProofTextRow)| {
        let rt = row.resource_type.trim_matches(python_whitespace);
        let rid = row.resource_id.trim_matches(python_whitespace);
        let ph = row.payload_hash.trim_matches(python_whitespace);
        let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(&row.payload_json_text)
        else {
            return RowBuildOutcome::Fallback(index);
        };
        if strip_native_roles {
            map.remove("native_roles");
        }
        if is_semantic
            && rt == "Practitioner"
            && let Some(expected_as_of) = semantic_projection_as_of
            && !practitioner_projection_valid(&map, expected_as_of)
        {
            return RowBuildOutcome::Fallback(index);
        }
        build_record_for_map(index, rt, rid, ph, map, contract, verify_non_semantic_hash)
    };
    let outcomes: Vec<RowBuildOutcome> = if rows.len() >= PARALLEL_THRESHOLD {
        rows.par_iter().enumerate().map(build_one).collect()
    } else {
        rows.iter().enumerate().map(build_one).collect()
    };
    finalize_proof_records(outcomes)
}

/// Build proof-shard records from pre-extracted JSON maps (e.g. from Python dicts).
pub fn build_proof_records_from_maps(
    rows: Vec<Option<ProofMapRow>>,
    contract: &str,
) -> ProofBatchResult {
    if !is_valid_contract(contract) {
        return ProofBatchResult::Error("provider directory proof hash contract is invalid");
    }
    if rows.is_empty() {
        return ProofBatchResult::Error("provider directory proof shard is empty");
    }
    let build_one = |(index, row): (usize, Option<ProofMapRow>)| {
        let Some(row) = row else {
            return RowBuildOutcome::Fallback(index);
        };
        let rt = row.resource_type.trim_matches(python_whitespace).to_owned();
        let rid = row.resource_id.trim_matches(python_whitespace).to_owned();
        let ph = row.payload_hash.trim_matches(python_whitespace).to_owned();
        build_record_for_map(index, &rt, &rid, &ph, row.payload, contract, false)
    };
    let outcomes: Vec<RowBuildOutcome> = if rows.len() >= PARALLEL_THRESHOLD {
        rows.into_par_iter().enumerate().map(build_one).collect()
    } else {
        rows.into_iter().enumerate().map(build_one).collect()
    };
    finalize_proof_records(outcomes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn loc_payload(id: &str) -> (String, String) {
        let json = format!(
            r#"{{"addresses":[],"city_name":"Boston","first_line":"1 Main St","latitude":"42.3601","longitude":"-71.0589","postal_code":"02108","resource_id":"{id}","resource_url":"https://example.test/Location/{id}","state_code":"MA"}}"#
        );
        let Value::Object(map) = serde_json::from_str(&json).unwrap() else {
            unreachable!();
        };
        let hash =
            verify_payload_hash_for_contract(&map, "semantic_content_v4", "Location").unwrap();
        (json, hash)
    }

    #[test]
    fn verify_content_page_splits_mixed_families_and_flags_bad_rows() {
        let (loc_json, loc_hash) = loc_payload("loc-1");
        let org_json = r#"{"address_json":[{}],"aliases":[],"name":"Café Health","name_variants":["Café Health"],"npi":"1234567893","resource_id":"org-1"}"#;
        let Value::Object(org_map) = serde_json::from_str(org_json).unwrap() else {
            unreachable!();
        };
        let org_hash =
            verify_payload_hash_for_contract(&org_map, "semantic_content_v4", "Organization")
                .unwrap();
        let rows = vec![
            ContentPageRow {
                resource_type: "Location".into(),
                resource_id: "loc-1".into(),
                payload_hash: loc_hash.clone(),
                payload_json_text: loc_json.clone(),
                has_acquired_sha256: false,
            },
            ContentPageRow {
                resource_type: "Organization".into(),
                resource_id: "org-1".into(),
                payload_hash: org_hash.clone(),
                payload_json_text: org_json.into(),
                has_acquired_sha256: false,
            },
            ContentPageRow {
                resource_type: "Organization".into(),
                resource_id: "org-2".into(),
                payload_hash: "0".repeat(64),
                payload_json_text: org_json.into(),
                has_acquired_sha256: false,
            },
        ];
        let verified = verify_content_page(&rows, Some("semantic_content_v4"));
        assert_eq!(verified.fallback_indices, vec![2]);
        assert_eq!(verified.family_runs.len(), 2);
        assert_eq!(verified.family_runs[0].0, "Location");
        assert_eq!(verified.family_runs[0].2, 1);
        assert_eq!(verified.family_runs[1].0, "Organization");
        assert_eq!(verified.family_runs[1].2, 2);
    }

    #[test]
    fn build_proof_records_handles_complete_partial_and_conflict() {
        let (loc_a_json, loc_a_hash) = loc_payload("loc-b");
        let (loc_b_json, loc_b_hash) = loc_payload("loc-a");
        let rows = vec![
            ProofTextRow {
                resource_type: "Location".into(),
                resource_id: "loc-b".into(),
                payload_hash: loc_a_hash.clone(),
                payload_json_text: loc_a_json.clone(),
            },
            ProofTextRow {
                resource_type: "Location".into(),
                resource_id: "loc-a".into(),
                payload_hash: loc_b_hash.clone(),
                payload_json_text: loc_b_json.clone(),
            },
        ];
        let ProofBatchResult::Complete(batch) = build_proof_records_from_text(
            &rows,
            "semantic_content_v4",
            Some("2026-11-21"),
            false,
            true,
        ) else {
            panic!("expected complete proof batch");
        };
        assert_eq!(batch.resource_count, 2);
        assert_eq!(batch.resource_type, "Location");
        assert_eq!(batch.first_identity, ["Location", "loc-a", &loc_b_hash]);
        assert_eq!(batch.last_identity, ["Location", "loc-b", &loc_a_hash]);
        let text = std::str::from_utf8(&batch.uncompressed).unwrap();
        assert!(text.ends_with('\n'));
        assert_eq!(text.lines().count(), 2);

        let conflict_rows = vec![
            ProofTextRow {
                resource_type: "Location".into(),
                resource_id: "loc-a".into(),
                payload_hash: loc_a_hash.clone(),
                payload_json_text: loc_a_json,
            },
            ProofTextRow {
                resource_type: "Location".into(),
                resource_id: "loc-a".into(),
                payload_hash: loc_b_hash,
                payload_json_text: loc_b_json,
            },
        ];
        assert!(matches!(
            build_proof_records_from_text(&conflict_rows, "semantic_content_v4", None, false, true),
            ProofBatchResult::Error("provider directory batch resource identity conflicts")
        ));
    }

    #[test]
    fn non_ascii_multi_variant_organization_falls_back_cleanly() {
        let multi = r#"{"address_json":[],"aliases":["Élan"],"name":"Café","name_variants":["Café","Élan"],"resource_id":"org-multi"}"#;
        let rows = vec![ContentPageRow {
            resource_type: "Organization".into(),
            resource_id: "org-multi".into(),
            payload_hash: "a".repeat(64),
            payload_json_text: multi.into(),
            has_acquired_sha256: false,
        }];
        let verified = verify_content_page(&rows, Some("semantic_content_v4"));
        assert_eq!(verified.fallback_indices, vec![0]);
    }

    #[test]
    fn verify_and_build_cover_all_contracts_maps_and_edge_cases() {
        let prac_json = r#"{"addresses":[{"city":"Boston"}],"age_as_of":"2026-11-21","age_years":40,"family_name":"Doe","fhir_meta":{"lastUpdated":"2026-11-21T00:00:00Z"},"full_name":"Jane Doe","given_names":["Jane"],"names":[{"family":"Doe","given":["Jane"],"text":"Jane Doe"}],"npi":"1234567893","resource_id":"prac-1","years_of_practice":10,"years_of_practice_as_of":"2026-11-21","years_of_practice_basis":"npi","years_of_practice_start_date":"2016-01-01"}"#;
        let Value::Object(prac_map) = serde_json::from_str(prac_json).unwrap() else {
            unreachable!();
        };
        let prac_v4 =
            verify_payload_hash_for_contract(&prac_map, "semantic_content_v4", "Practitioner")
                .unwrap();
        let prac_v1 =
            verify_payload_hash_for_contract(&prac_map, "transport_bound_v1", "Practitioner")
                .unwrap();
        let prac_sub = subset_payload_hash(&prac_map);
        let content_rows: Vec<ContentPageRow> = (0..18)
            .map(|idx| ContentPageRow {
                resource_type: "Practitioner".into(),
                resource_id: format!("prac-{idx:02}"),
                payload_hash: match idx {
                    0 => prac_sub.clone(),
                    1 => prac_v1.clone(),
                    _ => prac_v4.clone(),
                },
                payload_json_text: prac_json.into(),
                has_acquired_sha256: idx == 0,
            })
            .collect();
        let none_verified = verify_content_page(&content_rows, None);
        assert!(none_verified.fallback_indices.is_empty());

        let v4_text_rows: Vec<ProofTextRow> = (0..18)
            .map(|idx| ProofTextRow {
                resource_type: "Practitioner".into(),
                resource_id: format!("prac-{idx:02}"),
                payload_hash: prac_v4.clone(),
                payload_json_text: prac_json.into(),
            })
            .collect();
        assert!(matches!(
            build_proof_records_from_text(
                &v4_text_rows,
                "semantic_content_v4",
                Some("2026-11-21"),
                true,
                true,
            ),
            ProofBatchResult::Complete(_)
        ));
        assert!(matches!(
            build_proof_records_from_text(
                &v4_text_rows[..1],
                "semantic_content_v4",
                Some("2026-11-20"),
                true,
                true,
            ),
            ProofBatchResult::Partial { .. }
        ));
        assert!(matches!(
            build_proof_records_from_text(&[], "semantic_content_v4", None, false, false),
            ProofBatchResult::Error("provider directory proof shard is empty")
        ));
        assert!(matches!(
            build_proof_records_from_text(&v4_text_rows[..1], "bad_contract", None, false, false),
            ProofBatchResult::Error("provider directory proof hash contract is invalid")
        ));

        let mut map_rows: Vec<Option<ProofMapRow>> = (0..18)
            .map(|idx| {
                Some(ProofMapRow {
                    resource_type: "Practitioner".into(),
                    resource_id: format!("prac-{idx:02}"),
                    payload_hash: prac_v1.clone(),
                    payload: prac_map.clone(),
                })
            })
            .collect();
        assert!(matches!(
            build_proof_records_from_maps(map_rows.clone(), "transport_bound_v1"),
            ProofBatchResult::Complete(_)
        ));
        map_rows.push(None);
        assert!(matches!(
            build_proof_records_from_maps(map_rows, "transport_bound_v1"),
            ProofBatchResult::Partial { .. }
        ));
        assert!(matches!(
            build_proof_records_from_maps(vec![], "transport_bound_v1"),
            ProofBatchResult::Error("provider directory proof shard is empty")
        ));
        assert!(matches!(
            build_proof_records_from_maps(
                vec![
                    Some(ProofMapRow {
                        resource_type: "Location".into(),
                        resource_id: "loc-1".into(),
                        payload_hash: prac_v1.clone(),
                        payload: prac_map.clone(),
                    }),
                    Some(ProofMapRow {
                        resource_type: "Practitioner".into(),
                        resource_id: "prac-1".into(),
                        payload_hash: prac_v1,
                        payload: prac_map,
                    }),
                ],
                "transport_bound_v1",
            ),
            ProofBatchResult::Error("provider directory proof shard spans resource families")
        ));
    }
}
