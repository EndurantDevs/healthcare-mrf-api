// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use crate::python_api::ptg2_address_canon;
use crate::python_retained_fhir_capture::RetainedCaptureOutput;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde_json::Value;

fn assert_naic_copy_conflict_records(bytes: &[u8]) {
    let header = crate::network_membership_codec::COPY_HEADER;
    assert!(bytes.starts_with(header));
    let mut offset = header.len();
    for source_row in [2i32, 3] {
        assert_eq!(
            i16::from_be_bytes(bytes[offset..offset + 2].try_into().unwrap()),
            6
        );
        offset += 2;
        let mut fields = Vec::new();
        for _ in 0..6 {
            let size = i32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
            offset += 4;
            fields.push(&bytes[offset..offset + size]);
            offset += size;
        }
        assert_eq!(fields[2], source_row.to_be_bytes());
        assert_eq!(fields[3], b"unresolved");
        assert_eq!(fields[4][0], 1);
        let row: Value = serde_json::from_slice(&fields[4][1..]).unwrap();
        assert_eq!(row["normalized_naic_company"], "00456");
        assert!(row["valid_from"].is_null() && row["valid_to"].is_null());
    }
    assert_eq!(&bytes[offset..], &(-1i16).to_be_bytes());
}

fn registry_bytes_digest(input: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(input)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn python_plan_tier_binding(plan_id: &str, tier: &str, network: i32) -> Value {
    let logical = serde_json::json!({"contract":"healthporta-uhc-logical-scope-v1",
        "entry_id":"uhc-provider-files","family":"ifp","market":"individual-exchange",
        "product":"IEX","jurisdiction":"AZ"});
    let key = serde_json::json!({"logical_scope_id":registry_bytes_digest(&serde_json::to_vec(&logical).unwrap()),
        "family":"ifp","market":"individual-exchange","plan_id_type":"hios",
        "plan_id":plan_id,"plan_year":2026});
    let mut plan_key = key.clone();
    plan_key["contract"] = serde_json::json!("healthporta-uhc-plan-key-v1");
    let plan_key = registry_bytes_digest(&serde_json::to_vec(&plan_key).unwrap());
    let mut network_key = key.clone();
    network_key["contract"] = serde_json::json!("healthporta-uhc-network-key-v1");
    network_key["network_tier"] = serde_json::json!(tier);
    let network_key = registry_bytes_digest(&serde_json::to_vec(&network_key).unwrap());
    let mut plan_scope = key;
    plan_scope["product"] = serde_json::json!("IEX");
    plan_scope["jurisdiction"] = serde_json::json!("AZ");
    plan_scope["plan_key_id"] = serde_json::json!(plan_key);
    serde_json::json!({"binding_id":format!("01234567-89ab-cdef-8123-{network:012}"),
        "source_system":"fhir","source_id":"pdfhir_2754e999dd691175821ec26e",
        "dataset_schema":"synthetic_source","dataset_id":"edition-one",
        "producer_id":"registry-source-fhir-witness-v1",
        "edition_id":"01234567-89ab-cdef-8123-456789abcde0",
        "source_key":format!("UHCPlanTier/{network_key}"),
        "source_scope_json":{"kind":"uhc_plan_tier_v1","plan_scope":plan_scope,
            "network_tier":tier,"network_key_id":network_key,
            "plan_resource_id":format!("uhcplan-{}",&plan_key[..48]),"capture_sha256":"a".repeat(64)},
        "network_id":network,"evidence_id":"synthetic-evidence","evidence_sha256":"b".repeat(64),
        "operation":"bind","expected_revision":0,"expected_network_id":null})
}

#[test]
fn python_plan_tier_bridge_preserves_complete_binary_copy() {
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let encoder = module
            .getattr("encode_network_source_binding_batch")
            .unwrap();
        for rows in [
            vec![],
            vec![python_plan_tier_binding("12345AZ001", "preferred", 42)],
            vec![
                python_plan_tier_binding("12345AZ001", "preferred", 42),
                python_plan_tier_binding("Café東京", "standard", 43),
            ],
        ] {
            let input = serde_json::to_vec(&rows).unwrap();
            let expected =
                crate::network_source_binding_values::encode_network_source_binding_batch(&input)
                    .unwrap();
            let (copy, count): (Py<PyBytes>, usize) = encoder
                .call1((PyBytes::new(py, &input),))
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(count, rows.len());
            assert_eq!(copy.bind(py).as_bytes(), expected.copy_bytes);
            assert!(copy
                .bind(py)
                .as_bytes()
                .starts_with(crate::network_membership_codec::COPY_HEADER));
            assert!(copy.bind(py).as_bytes().ends_with(&[255, 255]));
        }
    });
}

#[test]
fn python_plan_tier_bridge_refuses_unprintable_identity_without_partial_output() {
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let encoder = module
            .getattr("encode_network_source_binding_batch")
            .unwrap();
        for (plan, tier) in [
            ("12345AZ001", "standard\u{200b}"),
            ("12345AZ\u{2028}001", "standard"),
        ] {
            let input = serde_json::to_vec(&[
                python_plan_tier_binding("12345AZ001", "preferred", 42),
                python_plan_tier_binding(plan, tier, 43),
            ])
            .unwrap();
            assert_eq!(
                crate::network_source_binding_values::encode_network_source_binding_batch(&input)
                    .unwrap()
                    .row_count,
                2
            );
            let error = encoder.call1((PyBytes::new(py, &input),)).unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
            assert_eq!(
                error.value(py).str().unwrap().to_str().unwrap(),
                "Source binding plan identity is not printable"
            );
        }
        let error = encoder.call1((PyBytes::new(py, b"{}"),)).unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        let error: Value =
            serde_json::from_str(error.value(py).str().unwrap().to_str().unwrap()).unwrap();
        assert_eq!(error["code"], "invalid_json");
        assert!(error["row_index"].is_null());
    });
}

fn naic_python_edition(input: &[u8]) -> Vec<u8> {
    use crate::naic_company_registry::{NaicEdition, NaicMember, PARSER_VERSION};
    let member = NaicMember::GroupCompanies;
    serde_json::to_vec(&NaicEdition {
        snapshot_id: "01234567-89ab-cdef-8123-456789abcdef".to_owned(),
        edition_id: "synthetic-2026".to_owned(),
        reporting_year: 2026,
        artifact_sha256: "a".repeat(64),
        member,
        member_sha256: registry_bytes_digest(input),
        layout: member.layout().to_owned(),
        layout_pdf_sha256: "b".repeat(64),
        header_sha256: registry_bytes_digest(&serde_json::to_vec(member.headers()).unwrap()),
        parser_version: PARSER_VERSION.to_owned(),
    })
    .unwrap()
}

#[test]
fn python_naic_encoder_retains_conflict_frames() {
    Python::initialize();
    Python::attach(|py| {
        let input = b"GROUP NAME,GROUP CODE,COMPANY CODE,FEIN NUMBER,COMPANY STATUS,STATE OF DOMICILE,COMPANY NAME\nSynthetic Group,707,456,01-2345678,1,CA,Synthetic Company\nSynthetic Group,808,00456,01-2345678,1,CA,Synthetic Company\n";
        let edition = naic_python_edition(input);
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let encoded = module
            .getattr("encode_naic_company_registry_observations")
            .unwrap()
            .call1((PyBytes::new(py, input), PyBytes::new(py, &edition)))
            .unwrap();
        let (copy, count, metadata): (Py<PyBytes>, usize, Py<PyBytes>) = encoded.extract().unwrap();
        assert_eq!(
            registry_bytes_digest(copy.bind(py).as_bytes()),
            "ab05a0fbb67935d62a340d15a6e09e3747b589242d7e145a1f6a31b3d27afdf8"
        );
        assert_eq!(
            registry_bytes_digest(metadata.bind(py).as_bytes()),
            "534bdb2f68365df8d720218df43de84eafde6b38de0ef5d42bbad70f625cc6cb"
        );
        let parsed = module
            .getattr("parse_naic_company_registry_member")
            .unwrap()
            .call1((PyBytes::new(py, input), PyBytes::new(py, &edition)))
            .unwrap();
        let parsed: Py<PyBytes> = parsed.extract().unwrap();
        assert_eq!(
            registry_bytes_digest(parsed.bind(py).as_bytes()),
            "011a37f51d9a7e59afb65820cb37284c21a79c4bd9773f785e3ead3c7faa2cf3"
        );
        let metadata: Value = serde_json::from_slice(metadata.bind(py).as_bytes()).unwrap();
        assert_eq!(count, 2);
        assert_eq!(metadata["counts"]["unresolved_rows"], 2);
        assert_eq!(metadata["conflicts"][0]["field"], "GROUP CODE");
        assert_eq!(
            metadata["conflicts"][0]["source_rows"],
            serde_json::json!([2, 3])
        );
        assert_naic_copy_conflict_records(copy.bind(py).as_bytes());
        assert_registry_output_contract(&module);
    });
}

fn assert_registry_output_contract(module: &Bound<'_, PyModule>) {
    let py = module.py();
    let empty = PyBytes::new(py, b"[]");
    let classified = module
        .getattr("classify_registry_assertions")
        .unwrap()
        .call1((&empty, "group_inclusive"))
        .unwrap();
    let classified: Py<PyBytes> = classified.extract().unwrap();
    assert_eq!(classified.bind(py).as_bytes(), br#"{"policy":"group_inclusive","assertions":[],"reviews":[],"counts":{"input_rows":0,"accepted_rows":0,"duplicate_rows":0,"review_required_rows":0}}"#);
    let catalog = module
        .getattr("validate_network_catalog_batch")
        .unwrap()
        .call1((&empty,))
        .unwrap();
    let catalog: Py<PyBytes> = catalog.extract().unwrap();
    assert_eq!(catalog.bind(py).as_bytes(), b"[]");
    let catalog = module.getattr("validate_network_catalog_batch").unwrap();
    let error = catalog
        .call1((PyBytes::new(py, b"{\"networks\":false}"),))
        .unwrap_err();
    assert!(error.is_instance_of::<PyValueError>(py));
    assert_eq!(
        error.value(py).str().unwrap().to_str().unwrap(),
        r#"{"code":"invalid_json","row_index":0,"field":null}"#
    );
    let error = catalog.call1((42,)).unwrap_err();
    assert!(error.is_instance_of::<pyo3::exceptions::PyTypeError>(py));
    let error = module
        .getattr("classify_registry_assertions")
        .unwrap()
        .call1((PyBytes::new(py, b"{}"), "group_inclusive"))
        .unwrap_err();
    assert!(error.is_instance_of::<PyValueError>(py));
    assert_eq!(
        error.value(py).str().unwrap().to_str().unwrap(),
        r#"{"code":"invalid_json","row_index":null,"field":null}"#
    );
}

#[test]
fn python_registry_wrappers_refuse_invalid_inputs() {
    Python::initialize();
    Python::attach(|py| {
        let input = b"GROUP NAME,GROUP CODE,COMPANY CODE,FEIN NUMBER,COMPANY STATUS,STATE OF DOMICILE,COMPANY NAME\nSynthetic Group,707,456,01-2345678,1,CA,Synthetic Company\n";
        let valid = naic_python_edition(input);
        let mut invalid: Value = serde_json::from_slice(&valid).unwrap();
        invalid["layout"] = serde_json::json!("unsupported");
        let wrong_scope = serde_json::to_vec(&invalid).unwrap();
        let oversized = vec![b' '; 65_537];
        let malformed = b"{\"member\":";
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        for name in [
            "encode_naic_company_registry_observations",
            "parse_naic_company_registry_member",
        ] {
            let function = module.getattr(name).unwrap();
            for (edition, message) in [
                (
                    oversized.as_slice(),
                    "Company listing edition metadata exceeds byte limit",
                ),
                (
                    malformed.as_slice(),
                    "Company listing edition metadata is invalid",
                ),
                (
                    wrong_scope.as_slice(),
                    r#"{"code":"invalid_edition","source_row_number":null}"#,
                ),
            ] {
                let error = function
                    .call1((PyBytes::new(py, input), PyBytes::new(py, edition)))
                    .unwrap_err();
                assert!(error.is_instance_of::<PyValueError>(py));
                assert_eq!(error.value(py).str().unwrap().to_str().unwrap(), message);
            }
            let broken = b"not,a,valid,header";
            let error = function
                .call1((
                    PyBytes::new(py, broken),
                    PyBytes::new(py, &naic_python_edition(broken)),
                ))
                .unwrap_err();
            assert_eq!(
                error.value(py).str().unwrap().to_str().unwrap(),
                r#"{"code":"invalid_headers","source_row_number":1}"#
            );
            let error = function.call1((7, PyBytes::new(py, &valid))).unwrap_err();
            assert!(error.is_instance_of::<pyo3::exceptions::PyTypeError>(py));
        }
    });
}

#[test]
fn python_business_ledger_bridge_preserves_snapshot_and_canonical_artifact() {
    Python::initialize();
    Python::attach(|py| {
        let snapshot = "34567890-3456-7890-8345-34567890abcd";
        let input = b"COMPANY_ALIAS,COMPANY_NAME,PLAN_NAME,PLAN_TYPE,PLAN_CARRIER,FIND_CARE_NETWORK_NAME\nExample,Example Company,Plan,PPO,Carrier,Network\n";
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let encoded = module
            .getattr("encode_registry_business_target_ledger_artifact")
            .unwrap()
            .call1((PyBytes::new(py, input), snapshot))
            .unwrap();
        let (copy, descriptor): (Py<PyBytes>, Py<PyBytes>) = encoded.extract().unwrap();
        let copy = copy.bind(py).as_bytes();
        assert!(copy.starts_with(crate::network_membership_codec::COPY_HEADER));
        assert_eq!(i16::from_be_bytes(copy[19..21].try_into().unwrap()), 6);
        let mut offset = 21;
        let mut fields = Vec::new();
        for _ in 0..6 {
            let length = i32::from_be_bytes(copy[offset..offset + 4].try_into().unwrap());
            assert!(length >= 0);
            offset += 4;
            fields.push(&copy[offset..offset + length as usize]);
            offset += length as usize;
        }
        assert_eq!(&copy[offset..], &(-1i16).to_be_bytes());
        assert_eq!(fields[1], b"ledger:v3");
        assert_eq!(fields[2], &1i32.to_be_bytes());
        assert_eq!(fields[3], b"accepted");
        assert_eq!(fields[4][0], 1);
        assert_eq!(fields[5], b"\x01[]");
        let document: Value = serde_json::from_slice(&fields[4][1..]).unwrap();
        let descriptor: Value = serde_json::from_slice(descriptor.bind(py).as_bytes()).unwrap();
        assert_eq!(descriptor["snapshot_id"], snapshot);
        assert_eq!(descriptor["parser_version"], "registry-target-ledger-v3");
        assert_eq!(descriptor["source_sha256"], registry_bytes_digest(input));
        assert_eq!(
            descriptor["artifact_sha256"],
            registry_bytes_digest(&fields[4][1..])
        );
        assert_eq!(descriptor["source_rows"], 1);
        assert_eq!(descriptor["target_count"], 1);
        let retained = serde_json::json!({"snapshot_id":snapshot,"artifact_sha256":descriptor["artifact_sha256"],"document":document});
        let validated = module
            .getattr("validate_registry_required_target_ledger_artifact")
            .unwrap()
            .call1((PyBytes::new(py, &serde_json::to_vec(&retained).unwrap()),))
            .unwrap();
        let validated: Py<PyBytes> = validated.extract().unwrap();
        let validated: Value = serde_json::from_slice(validated.bind(py).as_bytes()).unwrap();
        assert_eq!(validated["target_count"], 1);
    });
}

#[test]
fn python_business_ledger_bridge_refuses_invalid_bytes_identity_and_types() {
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let encoder = module
            .getattr("encode_registry_business_target_ledger_artifact")
            .unwrap();
        let snapshot = "34567890-3456-7890-8345-34567890abcd";
        let valid = b"COMPANY_ALIAS,COMPANY_NAME,PLAN_NAME,PLAN_TYPE,PLAN_CARRIER,FIND_CARE_NETWORK_NAME\nExample,Company,Plan,PPO,Carrier,Network\n";
        for (input, identity, code) in [
            (b"".as_slice(), snapshot, "invalid_headers"),
            (b"\xff".as_slice(), snapshot, "invalid_utf8"),
            (valid.as_slice(), "invalid", "invalid_snapshot_id"),
        ] {
            let error = encoder
                .call1((PyBytes::new(py, input), identity))
                .unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
            assert_eq!(error.value(py).str().unwrap().to_str().unwrap(), code);
        }
        let error = encoder.call1((42, snapshot)).unwrap_err();
        assert!(error.is_instance_of::<pyo3::exceptions::PyTypeError>(py));
        let error = encoder.call1((PyBytes::new(py, valid), 42)).unwrap_err();
        assert!(error.is_instance_of::<pyo3::exceptions::PyTypeError>(py));
    });
}

#[test]
fn python_graph_locator_bridge_preserves_coordinates_and_refuses_invalid_metadata() {
    Python::initialize();
    Python::attach(|py| {
        let metadata = serde_json::json!({
            "context": {"graph_identity": {"snapshot_key": 11, "layout_generation": "shared_blocks_v4",
                "layout_mapping_sha256": "01".repeat(32), "map_sha256": "02".repeat(32),
                "finalizer_map_sha256": "03".repeat(32), "source_assignments_sha256": "04".repeat(32)},
                "after_ordinal": 0, "last_ordinal": 1, "row_count": 1},
            "manifest": {"snapshot_key": 11, "relation": "group_npis_exact",
                "member_object_kind": "v4_group_npis_exact_members_v1", "locator_object_kind": "v4_group_npis_exact_locators_v1",
                "owner_base": 5, "owner_count": 1, "logical_member_count": 3, "vector_member_count": 3,
                "member_width": 4, "member_page_bytes": 12, "locator_page_bytes": 12, "locator_owner_span": 1}});
        let selected = [5u32.to_be_bytes(), 5u32.to_be_bytes()].concat();
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let locator = module
            .getattr("plan_registry_ptg_graph_locator_pages")
            .unwrap();
        let encoded: Py<PyBytes> = locator
            .call1((
                PyBytes::new(py, &serde_json::to_vec(&metadata).unwrap()),
                PyBytes::new(py, &selected),
            ))
            .unwrap()
            .extract()
            .unwrap();
        let actual: Value = serde_json::from_slice(encoded.bind(py).as_bytes()).unwrap();
        assert_eq!(
            actual,
            serde_json::json!({"owner_keys": [5], "coordinates": [["v4_group_npis_exact_locators_v1", 5, 0]]})
        );
        for invalid in [
            b"{}".to_vec(),
            vec![b' '; crate::registry_ptg_graph_python::MAX_LOCATOR_METADATA_BYTES + 1],
        ] {
            let error = locator
                .call1((PyBytes::new(py, &invalid), PyBytes::new(py, &selected)))
                .unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
        }
        let error = locator
            .call1((42, PyBytes::new(py, &selected)))
            .unwrap_err();
        assert!(error.is_instance_of::<pyo3::exceptions::PyTypeError>(py));
        let mut malformed = metadata;
        malformed["map_packs"] = serde_json::json!(true);
        malformed["blocks"] = serde_json::json!([]);
        malformed["heavy"] = serde_json::json!([]);
        let error = module
            .getattr("plan_registry_ptg_graph_member_pages")
            .unwrap()
            .call1((
                PyBytes::new(py, &serde_json::to_vec(&malformed).unwrap()),
                PyBytes::new(py, &selected),
                pyo3::types::PyTuple::empty(py),
            ))
            .unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert_eq!(
            error.value(py).str().unwrap().to_str().unwrap(),
            "registry_ptg_graph_metadata_invalid"
        );
    });
}

fn retained_python_input() -> Value {
    let rows: Vec<_> = [
        ("Location", "site-1", r#"{"resource_id": "site-1"}"#),
        ("Organization", "org-1", r#"{"name": "Network", "resource_id": "org-1"}"#),
        ("InsurancePlan", "plan-1", r#"{"network_refs": ["Organization/network-a"], "resource_id": "plan-1"}"#),
        ("Practitioner", "person-1", r#"{"ratio": 1.5, "resource_id": "person-1"}"#),
    ]
    .into_iter()
    .map(|(kind, id, payload)| serde_json::json!({
        "resource_type": kind, "resource_id": id, "payload_json": payload,
        "payload_hash": registry_bytes_digest(payload.as_bytes()),
        "acquired_resource_sha256": null,
        "site_id": if kind == "Location" { Some("01234567-89ab-cdef-8123-456789abcdef") } else { None },
    }))
    .collect();
    serde_json::json!({
        "source_id": "source-a", "release_id": "release-1", "observed_at_pg_micros": 1234,
        "hash_contract": "transport_bound_v1", "derive": true,
        "resource_types": ["Location", "Organization", "InsurancePlan", "Practitioner", "Medication"],
        "rows": rows,
    })
}

#[test]
fn python_retained_capture_preserves_copy_roots_families_and_fallback_accounting() {
    Python::initialize();
    Python::attach(|py| {
        let input = retained_python_input();
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let encoded = module
            .getattr("encode_retained_fhir_capture_batch")
            .unwrap()
            .call1((PyBytes::new(py, &serde_json::to_vec(&input).unwrap()),))
            .unwrap();
        let (bindings, evidence, plans, roots, families, count, fallback, owned):
            RetainedCaptureOutput = encoded.extract().unwrap();
        assert_eq!(count, 4);
        assert_eq!(fallback, [3]);
        let mut copy_bytes = 0;
        for (batches, columns, rows) in [(&bindings, 6i16, 1), (&evidence, 7, 2), (&plans, 11, 1)] {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].1, rows);
            let bytes = batches[0].0.bind(py).as_bytes();
            assert!(bytes.starts_with(crate::network_membership_codec::COPY_HEADER));
            assert_eq!(&bytes[19..21], &columns.to_be_bytes());
            assert_eq!(&bytes[bytes.len() - 2..], &(-1i16).to_be_bytes());
            copy_bytes += bytes.len();
        }
        let expected_roots: Vec<_> = input["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                serde_json::to_vec(&serde_json::json!([
                    row["resource_type"],
                    row["resource_id"],
                    row["payload_hash"]
                ]))
                .unwrap()
            })
            .collect();
        assert_eq!(roots.bind(py).as_bytes(), expected_roots.join(&b'\n'));
        assert_eq!(families.len(), 5);
        for (index, kind) in ["Location", "Organization", "InsurancePlan", "Practitioner"]
            .iter()
            .enumerate()
        {
            assert_eq!(families[*kind].1, 1);
            assert_eq!(families[*kind].0.bind(py).as_bytes(), expected_roots[index]);
        }
        assert_eq!(families["Medication"].1, 0);
        assert!(families["Medication"].0.bind(py).as_bytes().is_empty());
        assert_eq!(
            owned,
            copy_bytes
                + roots.bind(py).as_bytes().len()
                + families
                    .values()
                    .map(|(bytes, _)| bytes.bind(py).as_bytes().len())
                    .sum::<usize>()
                + std::mem::size_of::<usize>()
        );
    });
}

#[test]
fn python_retained_capture_errors_preserve_row_identity_without_payloads() {
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let encoder = module
            .getattr("encode_retained_fhir_capture_batch")
            .unwrap();
        let mut invalid = retained_python_input();
        invalid["rows"][1]["payload_hash"] = serde_json::json!("0".repeat(64));
        for (input, expected) in [
            (
                b"{}".to_vec(),
                serde_json::json!({"code":"invalid_input","row_index":null}),
            ),
            (
                serde_json::to_vec(&invalid).unwrap(),
                serde_json::json!({"code":"payload_hash","row_index":1}),
            ),
        ] {
            let error = encoder.call1((PyBytes::new(py, &input),)).unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
            let message = error.value(py).str().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(message.to_str().unwrap()).unwrap(),
                expected
            );
        }
        let error = encoder.call1((42,)).unwrap_err();
        assert!(error.is_instance_of::<pyo3::exceptions::PyTypeError>(py));
    });
}

#[test]
fn python_entity_rows_preserve_binary_copy_defaults_and_reject_bad_inputs() {
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let version: String = module
            .getattr("entity_address_rows_version")
            .unwrap()
            .call0()
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!(version, "entity_address_rows.v1");
        let encoder = module.getattr("prepare_entity_address_rows").unwrap();
        let mut input = crate::network_membership_codec::COPY_HEADER.to_vec();
        input.extend_from_slice(&14i16.to_be_bytes());
        input.extend_from_slice(&8i32.to_be_bytes());
        input.extend_from_slice(&7i64.to_be_bytes());
        for _ in 0..13 {
            input.extend_from_slice(&(-1i32).to_be_bytes());
        }
        input.extend_from_slice(&(-1i16).to_be_bytes());
        let encoded = encoder.call1((PyBytes::new(py, &input),)).unwrap();
        let (copy, count): (Py<PyBytes>, usize) = encoded.extract().unwrap();
        assert_eq!(count, 1);
        let mut expected = crate::network_membership_codec::COPY_HEADER.to_vec();
        expected.extend_from_slice(&27i16.to_be_bytes());
        expected.extend_from_slice(&8i32.to_be_bytes());
        expected.extend_from_slice(&7i64.to_be_bytes());
        for field in 0..24 {
            match field {
                2 => expected.extend_from_slice(b"\0\0\0\x07primary"),
                9 | 22 => expected.extend_from_slice(b"\0\0\0\x02US"),
                _ => expected.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        expected.extend_from_slice(b"\0\0\0\x01\x01\0\0\0\x01\x01\xff\xff");
        assert_eq!(copy.bind(py).as_bytes(), expected);
        let error = encoder
            .call1((PyBytes::new(py, &input[..input.len() - 1]),))
            .unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert_eq!(
            error.value(py).str().unwrap().to_str().unwrap(),
            "Address row COPY is truncated"
        );
        let error = encoder.call1((42,)).unwrap_err();
        assert!(error.is_instance_of::<pyo3::exceptions::PyTypeError>(py));
    });
}

/// Build a fully committed scope so printable rejection cannot hide a digest failure.
fn python_plan_tier_input(plan_id: &str, tier: &str) -> Vec<u8> {
    let logical = serde_json::json!({"contract":"healthporta-uhc-logical-scope-v1",
        "entry_id":"uhc-provider-files","family":"ifp","market":"individual-exchange",
        "product":"IEX","jurisdiction":"AZ"});
    let logical = registry_bytes_digest(&serde_json::to_vec(&logical).unwrap());
    let key = serde_json::json!({"logical_scope_id":logical,"family":"ifp",
        "market":"individual-exchange","plan_id_type":"hios","plan_id":plan_id,"plan_year":2026});
    let mut plan = key.clone();
    plan["contract"] = serde_json::json!("healthporta-uhc-plan-key-v1");
    let plan_key = registry_bytes_digest(&serde_json::to_vec(&plan).unwrap());
    let mut network = key.clone();
    network["contract"] = serde_json::json!("healthporta-uhc-network-key-v1");
    network["network_tier"] = serde_json::json!(tier);
    let network_key = registry_bytes_digest(&serde_json::to_vec(&network).unwrap());
    let mut scope = key;
    scope["product"] = serde_json::json!("IEX");
    scope["jurisdiction"] = serde_json::json!("AZ");
    scope["plan_key_id"] = serde_json::json!(plan_key);
    let row = serde_json::json!({
        "binding_id":"01234567-89ab-cdef-8123-456789abcdef","source_system":"fhir",
        "source_id":"pdfhir_2754e999dd691175821ec26e","dataset_schema":"synthetic_source",
        "dataset_id":"edition-one","producer_id":"registry-source-fhir-witness-v1",
        "edition_id":"01234567-89ab-cdef-8123-456789abcde0",
        "source_key":format!("UHCPlanTier/{network_key}"),
        "source_scope_json":{"kind":"uhc_plan_tier_v1","plan_scope":scope,"network_tier":tier,
            "network_key_id":network_key,"plan_resource_id":format!("uhcplan-{}",&plan_key[..48]),
            "capture_sha256":"a".repeat(64)},
        "network_id":42,"evidence_id":"synthetic-evidence","evidence_sha256":"b".repeat(64),
        "operation":"bind","expected_revision":0,"expected_network_id":null});
    serde_json::to_vec(&[row]).unwrap()
}

#[test]
fn python_plan_tier_binding_preserves_native_copy_and_count() {
    let input = python_plan_tier_input("12345AZ001", "preferred");
    let expected =
        crate::network_source_binding_values::encode_network_source_binding_batch(&input).unwrap();
    assert_eq!(expected.row_count, 1);
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let encoded = module
            .getattr("encode_network_source_binding_batch")
            .unwrap()
            .call1((PyBytes::new(py, &input),))
            .unwrap();
        let (copy, count): (Py<PyBytes>, usize) = encoded.extract().unwrap();
        assert_eq!(copy.bind(py).as_bytes(), expected.copy_bytes);
        assert_eq!(count, expected.row_count);
    });
}

#[test]
fn python_plan_tier_binding_refuses_nonprintable_text_after_native_validation() {
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        let encoder = module
            .getattr("encode_network_source_binding_batch")
            .unwrap();
        for (plan_id, tier) in [
            ("12345\u{200b}AZ001", "preferred"),
            ("12345AZ001", "pre\u{200b}ferred"),
        ] {
            let input = python_plan_tier_input(plan_id, tier);
            let core =
                crate::network_source_binding_values::encode_network_source_binding_batch(&input)
                    .unwrap();
            assert_eq!(core.row_count, 1);
            let error = encoder.call1((PyBytes::new(py, &input),)).unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
            assert_eq!(
                error.value(py).str().unwrap().to_str().unwrap(),
                "Source binding plan identity is not printable"
            );
        }
    });
}

#[test]
fn python_registry_and_network_bridges_roundtrip_and_reject_invalid_inputs() {
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();

        let membership_rows = serde_json::to_vec(&serde_json::json!([{
            "network_id": 42,
            "provider_system": "npi",
            "provider_id": "1000000491",
            "location_id": "01234567-89ab-cdef-8123-456789abcdef",
            "evidence_id": "observation-1"
        }]))
        .unwrap();
        let (copy, count): (Py<PyBytes>, usize) = module
            .getattr("encode_network_membership_batch")
            .unwrap()
            .call1((PyBytes::new(py, &membership_rows),))
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!(count, 1);
        assert!(copy
            .bind(py)
            .as_bytes()
            .starts_with(crate::network_membership_codec::COPY_HEADER));
        assert!(module
            .getattr("encode_network_membership_batch")
            .unwrap()
            .call1((PyBytes::new(py, b"{"),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let commands = serde_json::to_vec(&serde_json::json!([
            {
                "operation": "add",
                "network_id": 42,
                "provider_system": "npi",
                "provider_id": "1000000491",
                "location_id": "01234567-89ab-cdef-8123-456789abcdef",
                "evidence_id": "observation-1"
            },
            {
                "operation": "remove",
                "network_id": 42,
                "provider_system": "npi",
                "provider_id": "1000000491",
                "location_id": "01234567-89ab-cdef-8123-456789abcde0",
                "evidence_id": "observation-1"
            }
        ]))
        .unwrap();
        let (add_copy, add_count, rem_copy, rem_count): (Py<PyBytes>, usize, Py<PyBytes>, usize) =
            module
                .getattr("partition_network_membership_commands")
                .unwrap()
                .call1((PyBytes::new(py, &commands),))
                .unwrap()
                .extract()
                .unwrap();
        assert_eq!((add_count, rem_count), (1, 1));
        assert!(!add_copy.bind(py).as_bytes().is_empty());
        assert!(!rem_copy.bind(py).as_bytes().is_empty());
        assert!(module
            .getattr("partition_network_membership_commands")
            .unwrap()
            .call1((PyBytes::new(py, b"{"),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let mut mlr_writer = csv::Writer::from_writer(Vec::new());
        mlr_writer
            .write_record(crate::cms_mlr_registry::HEADERS)
            .unwrap();
        let mut mlr_row = vec![String::new(); crate::cms_mlr_registry::HEADERS.len()];
        for (field, value) in [
            ("mr_submission_template_id", "1"),
            ("business_state", "CA"),
            ("group_affiliation", "Synthetic Group"),
            ("hios_issuer_id", "00123"),
            ("company_name", "Synthetic Company"),
            ("naic_group_code", "00707"),
            ("naic_company_code", "00456"),
            ("federal_ein", "01-2345678"),
            ("created_date", "2025-09-12"),
            ("dba_marketing_name", "Synthetic Brand"),
        ] {
            let pos = crate::cms_mlr_registry::HEADERS
                .iter()
                .position(|h| *h == field)
                .unwrap();
            mlr_row[pos] = value.to_owned();
        }
        mlr_writer.write_record(&mlr_row).unwrap();
        let mlr_csv = mlr_writer.into_inner().unwrap();
        let mlr_edition = serde_json::to_vec(&crate::cms_mlr_registry::MlrEdition {
            snapshot_id: "01234567-89AB-CDEF-8123-456789ABCDEF".to_owned(),
            reporting_year: 2024,
            input_sha256: registry_bytes_digest(&mlr_csv),
        })
        .unwrap();
        let mlr_fn = module.getattr("encode_cms_mlr_observations").unwrap();
        let (_, mlr_rows, mlr_meta): (Py<PyBytes>, usize, Py<PyBytes>) = mlr_fn
            .call1((PyBytes::new(py, &mlr_csv), PyBytes::new(py, &mlr_edition)))
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!(mlr_rows, 1);
        assert!(!mlr_meta.bind(py).as_bytes().is_empty());
        assert!(mlr_fn
            .call1((
                PyBytes::new(py, &mlr_csv),
                PyBytes::new(py, &vec![b' '; 65_537]),
            ))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));
        assert!(mlr_fn
            .call1((PyBytes::new(py, &mlr_csv), PyBytes::new(py, b"{")))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));
        assert!(mlr_fn
            .call1((PyBytes::new(py, b"bad"), PyBytes::new(py, &mlr_edition)))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let mut pf_values = vec![Value::Null; crate::cms_planfinder_registry::HEADERS.len()];
        let mut pf_raw = pf_values.clone();
        let mut pf_types = pf_values.clone();
        let mut pf_styles = pf_values.clone();
        for (index, raw, normalized, kind, style) in [
            (0, "1234", "01234", "n", 0),
            (1, "Example Legal Company", "Example Legal Company", "s", 0),
            (2, "Example Brand", "Example Brand", "s", 0),
            (3, "CA", "CA", "s", 0),
            (4, "YES", "YES", "s", 0),
            (8, "12345678", "012345678", "n", 0),
            (9, "NO", "NO", "s", 0),
            (10, "46000.5", "46000.5", "n", 1),
            (12, "37.0", "37", "n", 0),
            (17, "1234", "01234", "n", 0),
        ] {
            pf_raw[index] = serde_json::json!(raw);
            pf_values[index] = serde_json::json!(normalized);
            pf_types[index] = serde_json::json!(kind);
            pf_styles[index] = serde_json::json!(style);
        }
        let pf_input = serde_json::to_vec(&serde_json::json!({
            "component": "cms_planfinder_workbook_input",
            "revision": 1,
            "layout": crate::cms_planfinder_registry::LAYOUT,
            "artifact_sha256": "a".repeat(64),
            "workbook_sha256": "b".repeat(64),
            "sheet": "ISSUER_1",
            "headers": crate::cms_planfinder_registry::HEADERS,
            "rows": [{
                "source_row": 2,
                "values": pf_values,
                "raw_values": pf_raw,
                "cell_types": pf_types,
                "style_ids": pf_styles
            }]
        }))
        .unwrap();
        let pf_edition = serde_json::to_vec(&crate::cms_planfinder_registry::PlanFinderEdition {
            snapshot_id: "01234567-89ab-cdef-8123-456789abcdef".to_owned(),
            reporting_year: 2026,
            input_sha256: "b".repeat(64),
        })
        .unwrap();
        let pf_fn = module
            .getattr("encode_cms_planfinder_observations")
            .unwrap();
        let (_, pf_rows, pf_meta): (Py<PyBytes>, usize, Py<PyBytes>) = pf_fn
            .call1((PyBytes::new(py, &pf_input), PyBytes::new(py, &pf_edition)))
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!(pf_rows, 1);
        assert!(!pf_meta.bind(py).as_bytes().is_empty());
        assert!(pf_fn
            .call1((
                PyBytes::new(py, &pf_input),
                PyBytes::new(py, &vec![b' '; 65_537]),
            ))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));
        assert!(pf_fn
            .call1((PyBytes::new(py, &pf_input), PyBytes::new(py, b"{")))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));
        assert!(pf_fn
            .call1((PyBytes::new(py, b"{}"), PyBytes::new(py, &pf_edition)))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let group_fn = module.getattr("validate_company_group_assertions").unwrap();
        let group_valid = serde_json::to_vec(&serde_json::json!([{
            "assertion_id": "00000001-0000-4000-8000-000000000001",
            "company_id": "000186a0-0000-4000-8000-000000000001",
            "group_id": "0000000a-0000-4000-8000-000000000001",
            "group_kind": "corporate_parent",
            "relationship_kind": "reported_affiliation",
            "valid_from": "2024-01-01",
            "valid_to": null,
            "provenance": {
                "kind": "manual_reference",
                "evidence_ref": "Reviewed reference",
                "snapshot_id": null,
                "source_record_key": null
            }
        }]))
        .unwrap();
        let reduced: Py<PyBytes> = group_fn
            .call1((PyBytes::new(py, &group_valid),))
            .unwrap()
            .extract()
            .unwrap();
        assert!(!reduced.bind(py).as_bytes().is_empty());
        let group_unprintable = serde_json::to_vec(&serde_json::json!([{
            "assertion_id": "00000001-0000-4000-8000-000000000001",
            "company_id": "000186a0-0000-4000-8000-000000000001",
            "group_id": "0000000a-0000-4000-8000-000000000001",
            "group_kind": "corporate_parent",
            "relationship_kind": "reported_affiliation",
            "valid_from": "2024-01-01",
            "valid_to": null,
            "provenance": {
                "kind": "manual_reference",
                "evidence_ref": "Reviewed\u{200b}ref",
                "snapshot_id": null,
                "source_record_key": null
            }
        }]))
        .unwrap();
        assert!(group_fn
            .call1((PyBytes::new(py, &group_unprintable),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));
        assert!(group_fn
            .call1((PyBytes::new(py, b"{"),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let net_fn = module
            .getattr("validate_company_network_assertions")
            .unwrap();
        let net_valid = serde_json::to_vec(&serde_json::json!([{
            "company_id": "01234567-89ab-cdef-8123-456789abcdef",
            "network_id": 42,
            "relationship_role": "uses",
            "benefit_domain": null,
            "applicability": "national",
            "states": [],
            "valid_from": null,
            "valid_to": null,
            "evidence_text": "Reviewed explicit company-network relationship"
        }]))
        .unwrap();
        let net_out: Py<PyBytes> = net_fn
            .call1((PyBytes::new(py, &net_valid),))
            .unwrap()
            .extract()
            .unwrap();
        assert!(!net_out.bind(py).as_bytes().is_empty());
        assert!(net_fn
            .call1((PyBytes::new(py, b"{"),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let mut ledger_writer = csv::Writer::from_writer(Vec::new());
        ledger_writer
            .write_record(crate::registry_target_ledger::HEADERS)
            .unwrap();
        ledger_writer
            .write_record([
                "Example", "Company", "Plan", "PPO", "Carrier", "Network", "123",
            ])
            .unwrap();
        let ledger_csv = ledger_writer.into_inner().unwrap();
        let parsed_ledger: Py<PyBytes> = module
            .getattr("parse_registry_target_ledger")
            .unwrap()
            .call1((PyBytes::new(py, &ledger_csv),))
            .unwrap()
            .extract()
            .unwrap();
        assert!(!parsed_ledger.bind(py).as_bytes().is_empty());
        assert!(module
            .getattr("parse_registry_target_ledger")
            .unwrap()
            .call1((PyBytes::new(py, b""),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let ev_input = serde_json::to_vec(&serde_json::json!({
            "network_id": 42,
            "expected_record_revision": 1,
            "pricing_refs": [],
            "benefit_refs": null
        }))
        .unwrap();
        let ev_out: Py<PyBytes> = module
            .getattr("parse_registry_network_evidence")
            .unwrap()
            .call1((PyBytes::new(py, &ev_input),))
            .unwrap()
            .extract()
            .unwrap();
        assert!(!ev_out.bind(py).as_bytes().is_empty());
        assert!(module
            .getattr("parse_registry_network_evidence")
            .unwrap()
            .call1((PyBytes::new(py, b"{}"),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let ledger_snapshot = "34567890-3456-7890-8345-34567890abcd";
        let (ledger_copy, ledger_desc): (Py<PyBytes>, Py<PyBytes>) = module
            .getattr("encode_registry_target_ledger_artifact")
            .unwrap()
            .call1((PyBytes::new(py, &ledger_csv), ledger_snapshot))
            .unwrap()
            .extract()
            .unwrap();
        assert!(!ledger_desc.bind(py).as_bytes().is_empty());
        assert!(module
            .getattr("encode_registry_target_ledger_artifact")
            .unwrap()
            .call1((PyBytes::new(py, b""), ledger_snapshot))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let copy_slice = ledger_copy.bind(py).as_bytes();
        let mut offset = 21;
        let mut fields = Vec::new();
        for _ in 0..6 {
            let length =
                i32::from_be_bytes(copy_slice[offset..offset + 4].try_into().unwrap()) as usize;
            offset += 4;
            fields.push(&copy_slice[offset..offset + length]);
            offset += length;
        }
        let ledger_doc_bytes = &fields[4][1..];
        let ledger_doc: Value = serde_json::from_slice(ledger_doc_bytes).unwrap();
        let review_snapshot = "45678901-4567-8901-8456-45678901abcd";
        let review_input = serde_json::to_vec(&serde_json::json!({
            "ledger_snapshot_id": ledger_snapshot,
            "ledger_artifact_sha256": registry_bytes_digest(ledger_doc_bytes),
            "decisions": [{
                "target_key": ledger_doc["ledger"]["targets"][0]["target_key"],
                "resolution_status": "resolved",
                "network_id": 42,
                "source_binding": {
                    "binding_id": "01234567-89ab-cdef-8123-456789abcdef",
                    "source_system": "ptg",
                    "source_id": "source-one",
                    "dataset_schema": "source_snapshot",
                    "dataset_id": "dataset-one",
                    "producer_id": "producer-one",
                    "edition_id": "edition-one",
                    "source_key": "opaque-source-key",
                    "source_scope_json": {
                        "cohort_id": "cohort-one",
                        "snapshot_id": "snapshot-one",
                        "company_key": "company-one"
                    }
                },
                "evidence_reference": "reviewer evidence",
                "evidence_sha256": "a".repeat(64),
                "reason": "Explicit source evidence"
            }]
        }))
        .unwrap();
        let (review_copy, review_desc): (Py<PyBytes>, Py<PyBytes>) = module
            .getattr("encode_registry_required_target_review_artifact")
            .unwrap()
            .call1((
                PyBytes::new(py, &review_input),
                PyBytes::new(py, ledger_doc_bytes),
                review_snapshot,
            ))
            .unwrap()
            .extract()
            .unwrap();
        assert!(!review_copy.bind(py).as_bytes().is_empty());
        assert!(!review_desc.bind(py).as_bytes().is_empty());
        assert!(module
            .getattr("encode_registry_required_target_review_artifact")
            .unwrap()
            .call1((
                PyBytes::new(py, b"{}"),
                PyBytes::new(py, ledger_doc_bytes),
                review_snapshot,
            ))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        assert!(module
            .getattr("validate_registry_required_target_review_artifacts")
            .unwrap()
            .call1((PyBytes::new(py, b"{}"),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let fhir_input = serde_json::to_vec(&serde_json::json!({
            "source_id": "source-a",
            "release_id": "release-1",
            "resource_type": "InsurancePlan",
            "resources": [{
                "resourceType": "InsurancePlan",
                "id": "plan-1",
                "name": "A plan",
                "network": [{"reference": "Organization/network-1"}],
                "ownedBy": {"reference": "Organization/insurer-1"},
                "administeredBy": {"reference": "Organization/administrator-1"}
            }]
        }))
        .unwrap();
        let fhir_extracted: Py<PyBytes> = module
            .getattr("extract_fhir_network_identity_batch")
            .unwrap()
            .call1((PyBytes::new(py, &fhir_input),))
            .unwrap()
            .extract()
            .unwrap();
        assert!(!fhir_extracted.bind(py).as_bytes().is_empty());
        assert!(module
            .getattr("extract_fhir_network_identity_batch")
            .unwrap()
            .call1((PyBytes::new(py, b"{}"),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let (_, fhir_rows, fhir_inputs, fhir_dups): (Py<PyBytes>, usize, usize, usize) = module
            .getattr("encode_fhir_network_identity_batch")
            .unwrap()
            .call1((PyBytes::new(py, &fhir_input),))
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!((fhir_rows, fhir_inputs, fhir_dups), (1, 1, 0));
        assert!(module
            .getattr("encode_fhir_network_identity_batch")
            .unwrap()
            .call1((PyBytes::new(py, b"{}"),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));

        let cov_input = serde_json::to_vec(&serde_json::json!({
            "targets": [{"target_key": "required:one"}],
            "bindings": [{"target_key": "required:one", "network_id": 1, "resolution_status": "resolved"}],
            "evidence": [{
                "network_id": 1,
                "company_link_verified": true,
                "exact_membership_count": 3,
                "pricing_evidence_count": 0,
                "source_status": "current",
                "unresolved_location_count": 0
            }]
        }))
        .unwrap();
        let cov_out: Py<PyBytes> = module
            .getattr("build_registry_network_coverage")
            .unwrap()
            .call1((PyBytes::new(py, &cov_input),))
            .unwrap()
            .extract()
            .unwrap();
        assert!(!cov_out.bind(py).as_bytes().is_empty());
        assert!(module
            .getattr("build_registry_network_coverage")
            .unwrap()
            .call1((PyBytes::new(py, b"{}"),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));
    });
}
