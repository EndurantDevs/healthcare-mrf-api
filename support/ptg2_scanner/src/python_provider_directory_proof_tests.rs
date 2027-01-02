use crate::python_api::ptg2_address_canon;
use crate::python_provider_directory_proof::{
    build_provider_directory_proof_records_from_text_v1, build_provider_directory_proof_records_v1,
    provider_directory_proof_version, verify_provider_directory_content_page_v1,
};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};

#[test]
fn python_provider_directory_proof_exports_and_fallbacks() {
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "ptg2_address_canon").unwrap();
        ptg2_address_canon(&module).unwrap();
        assert_eq!(
            provider_directory_proof_version(),
            "provider_directory_proof_v1"
        );
        assert!(module.hasattr("provider_directory_proof_version").unwrap());
        assert!(module
            .hasattr("verify_provider_directory_content_page_v1")
            .unwrap());
        assert!(module
            .hasattr("build_provider_directory_proof_records_v1")
            .unwrap());
        assert!(module
            .hasattr("build_provider_directory_proof_records_from_text_v1")
            .unwrap());

        let loc_json = r#"{"addresses":[],"city_name":"Boston","first_line":"1 Main St","latitude":"42.36","longitude":"-71.05","postal_code":"02108","resource_id":"loc-1","state_code":"MA"}"#;
        let serde_json::Value::Object(loc_map) = serde_json::from_str(loc_json).unwrap() else {
            unreachable!();
        };
        let loc_hash = crate::retained_fhir_capture::hash::verify_payload_hash_for_contract(
            &loc_map,
            "semantic_content_v4",
            "Location",
        )
        .unwrap();

        let (runs, fallbacks) = verify_provider_directory_content_page_v1(
            py,
            vec![
                (
                    "Location".into(),
                    "loc-1".into(),
                    loc_hash.clone(),
                    loc_json.into(),
                    false,
                ),
                (
                    "Location".into(),
                    "loc-bad".into(),
                    "0".repeat(64),
                    loc_json.into(),
                    false,
                ),
            ],
            Some("semantic_content_v4"),
        )
        .unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].0, "Location");
        assert_eq!(runs[0].2, 2);
        assert_eq!(fallbacks, vec![1]);

        let text_res = build_provider_directory_proof_records_from_text_v1(
            py,
            vec![(
                "Location".into(),
                "loc-1".into(),
                loc_hash.clone(),
                loc_json.into(),
            )],
            "semantic_content_v4",
            Some("2026-11-21"),
            true,
            true,
        )
        .unwrap();
        assert_eq!(
            text_res.get_item(0).unwrap().extract::<String>().unwrap(),
            "complete"
        );

        let rows = PyList::empty(py);
        let row = PyDict::new(py);
        row.set_item("resource_type", "Location").unwrap();
        row.set_item("resource_id", "loc-1").unwrap();
        row.set_item("payload_hash", &loc_hash).unwrap();
        let payload = PyDict::new(py);
        payload.set_item("resource_id", "loc-1").unwrap();
        payload.set_item("addresses", PyList::empty(py)).unwrap();
        payload.set_item("first_line", "1 Main St").unwrap();
        payload.set_item("city_name", "Boston").unwrap();
        payload.set_item("state_code", "MA").unwrap();
        payload.set_item("postal_code", "02108").unwrap();
        payload.set_item("latitude", "42.36").unwrap();
        payload.set_item("longitude", "-71.05").unwrap();
        row.set_item("payload_json", payload).unwrap();
        rows.append(&row).unwrap();
        let map_res =
            build_provider_directory_proof_records_v1(py, &rows, "semantic_content_v4").unwrap();
        assert_eq!(
            map_res.get_item(0).unwrap().extract::<String>().unwrap(),
            "complete"
        );

        let fallback_row = PyDict::new(py);
        fallback_row.set_item("resource_type", "Location").unwrap();
        fallback_row.set_item("resource_id", "loc-2").unwrap();
        fallback_row.set_item("payload_hash", &loc_hash).unwrap();
        let float_payload = PyDict::new(py);
        float_payload.set_item("score", 1.5_f64).unwrap();
        fallback_row
            .set_item("payload_json", float_payload)
            .unwrap();
        rows.append(&fallback_row).unwrap();
        let partial_res =
            build_provider_directory_proof_records_v1(py, &rows, "semantic_content_v4").unwrap();
        assert_eq!(
            partial_res
                .get_item(0)
                .unwrap()
                .extract::<String>()
                .unwrap(),
            "partial"
        );
        let err_res = build_provider_directory_proof_records_from_text_v1(
            py,
            vec![],
            "semantic_content_v4",
            None,
            false,
            false,
        )
        .unwrap();
        assert_eq!(
            err_res.get_item(0).unwrap().extract::<String>().unwrap(),
            "error"
        );
    });
}
