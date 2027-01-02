use pyo3::prelude::*;

#[pymodule]
pub(crate) fn ptg2_address_canon(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(
        crate::python_corroboration::address_corroboration_scoring_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_corroboration::v5_normalize_building_key,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_corroboration::v5_normalize_building_key_and_compat,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_corroboration::v5_normalize_payer_parent_key,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_corroboration::v11_score_npi_gls_json,
        m
    )?)?;
    m.add_class::<crate::network_slice_hasher::NetworkSliceRefHasher>()?;
    m.add_class::<crate::network_validation_sample::NetworkValidationSampler>()?;
    m.add_function(wrap_pyfunction!(
        crate::registry_ptg_graph_python::locator,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::registry_ptg_graph_python::members,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::registry_ptg_graph_python::verification,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::registry_ptg_capture_input::encode_registry_ptg_capture_batch_py,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::encode_network_membership_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::partition_network_membership_commands,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::encode_cms_mlr_observations,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::encode_cms_planfinder_observations,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::parse_naic_company_registry_member,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::encode_naic_company_registry_observations,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::classify_registry_assertions,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::validate_company_group_assertions,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::validate_company_network_assertions,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::encode_network_source_binding_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::build_registry_network_coverage,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::parse_registry_target_ledger,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::parse_registry_network_evidence,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::encode_registry_target_ledger_artifact,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::encode_registry_business_target_ledger_artifact,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::validate_registry_required_target_ledger_artifact,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::encode_registry_required_target_review_artifact,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::validate_registry_required_target_review_artifacts,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::extract_fhir_network_identity_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::encode_fhir_network_identity_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_registry::validate_network_catalog_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_canonicalization::canonicalize_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_canonicalization::canonicalize_address_keys_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_canonicalization::canonicalize_batch_json,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_address_batch::prepare_address_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_address_batch::prepare_address_batch_json,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_address_batch::format_address_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_address_site_collapse::address_site_collapse_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_address_site_collapse::parse_unit_signature_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_address_site_collapse::plan_same_site_collapse_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_address_site_collapse::office_copy_planner_version,
        m
    )?)?;
    m.add_class::<crate::python_address_site_collapse::OfficeKeyCopyPlanner>()?;
    m.add_function(wrap_pyfunction!(
        crate::python_canonicalization::canonicalize_location_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_canonicalization::canonicalize_contact_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_entity_address_rows::prepare_entity_address_rows,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_payer_evidence::prepare_payer_evidence_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_network_csv::parse_custom_network_csv,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_payer_evidence::prepare_payer_evidence_v2,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_payer_evidence::prepare_payer_evidence_v3,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_entity_address_rows::entity_address_rows_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_provider_directory_rows::prepare_provider_directory_rows_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_provider_directory_rows::prepare_provider_directory_row_lines_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_provider_directory_rows::provider_directory_rows_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_provider_directory_rows::verify_provider_directory_merged_role_page_v1,
        m
    )?)?;
    crate::python_provider_directory_proof::register_provider_directory_proof(m)?;
    m.add_function(wrap_pyfunction!(
        crate::python_retained_fhir_capture::encode_retained_fhir_capture_batch,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_retained_fhir_capture::encode_retained_fhir_capture_rows,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_retained_fhir_capture::validate_and_encode_retained_fhir_witness_page,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_fhir_witness_page::validate_fhir_witness_page,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_fhir_witness_page::prepare_typed_fhir_page,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_fhir_witness_page::prepare_typed_fhir_copy_page,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_fhir_witness_page::prepare_typed_plan_tier_copy,
        m
    )?)?;
    m.add_class::<crate::fhir_plan_tier_copy::PlanTierSelectorCache>()?;
    m.add_function(wrap_pyfunction!(
        crate::python_fhir_witness_page::fold_stored_resource_roots_page,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_fhir_witness_page::compact_json_utf8_len_fits,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_canonicalization::canon_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_canonicalization::intersect_sorted_u32_py,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_canonicalization::decode_u32_le_py,
        m
    )?)?;
    crate::python_hospital_price::register_hospital_price(m)?;
    crate::python_ptg2_serving_decode::register_ptg2_serving_decode(m)?;
    crate::python_stream_validators::register_stream_validators(m)?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import::custom_import_scalar_frames_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import::custom_import_source_documents_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import_source_columns::custom_import_source_columns_v1,
        m
    )?)?;
    m.add_class::<crate::python_custom_import_source_columns::SourceColumnsPlan>()?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import_source_columns::custom_import_source_columns_plan_v1,
        m
    )?)?;
    m.add_class::<crate::python_custom_import_direct_stage::DirectStageColumnsPlan>()?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import_direct_stage::custom_import_direct_stage_plan_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import_direct_stage::custom_import_finalize_direct_stage_copy_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import_direct_stage::custom_import_pack_hash_v1,
        m
    )?)?;
    m.add_class::<crate::python_custom_import_v2_family::V2FamilyEncoderPlan>()?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import_v2_family::custom_import_v2_family_plan_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import::custom_import_validate_source_payloads_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import_graph::custom_import_graph_children_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import_graph_projection::custom_import_graph_projection_columns_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        crate::python_custom_import::custom_import_verified_scalar_frames_v1,
        m
    )?)?;
    m.add_class::<crate::fhir_typed_mapping::TypedOfficeInputCollector>()?;
    m.add_class::<crate::fhir_typed_mapping::TypedOfficeMatchVerifier>()?;
    m.add_class::<crate::fhir_typed_mapping::TypedOfficeScanShard>()?;
    m.add_class::<crate::fhir_typed_mapping::TypedBatchGraphScanner>()?;
    m.add_class::<crate::fhir_typed_mapping::TypedBatchOfficeResolver>()?;
    m.add_class::<crate::fhir_typed_mapping::TypedPairMapper>()?;
    m.add_class::<crate::fhir_typed_mapping::TypedPairProducer>()?;
    m.add_class::<crate::fhir_typed_mapping::FactoredNetworkSetInterner>()?;
    m.add_class::<crate::fhir_typed_mapping::TypedHyperedgeMapper>()?;
    m.add_class::<crate::fhir_typed_mapping::TypedHyperedgeProducer>()?;
    m.add_class::<crate::fhir_typed_mapping::StreamingTypedHyperedgeCapture>()?;
    m.add_class::<crate::network_loo_scorer::LooScoreLookup>()?;
    m.add_class::<crate::network_loo_scorer::LooShardScorer>()?;
    m.add_class::<crate::network_stats::NetworkStatsAggregator>()?;
    m.add_class::<crate::native_provider_mapping::AcaBinaryDemuxer>()?;
    m.add_class::<crate::native_provider_mapping::AcaDemuxSlotReader>()?;
    m.add_class::<crate::native_provider_mapping::AcaSortedCapture>()?;
    m.add_class::<crate::native_provider_mapping::NativeProviderFactMapper>()?;
    m.add_class::<crate::native_provider_mapping::NativeFactWorkerMapper>()?;
    m.add_class::<crate::native_provider_mapping::ProviderOnlySortedSpool>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::python_canonicalization::{
        canon_version, canonicalize_batch, canonicalize_contact_batch, canonicalize_location_batch,
        decode_u32_le_py, intersect_sorted_u32_py, AddressRow,
    };
    use pyo3::types::PyBytes;

    #[test]
    fn python_network_validation_sampler_registration_and_bounds() {
        Python::initialize();
        Python::attach(|py| {
            let module = PyModule::new(py, "ptg2_address_canon").unwrap();
            ptg2_address_canon(&module).unwrap();
            assert!(module.hasattr("TypedOfficeScanShard").unwrap());
            assert!(module.hasattr("TypedBatchGraphScanner").unwrap());
            assert!(module.hasattr("TypedBatchOfficeResolver").unwrap());
            let class = module.getattr("NetworkValidationSampler").unwrap();
            let sampler = class
                .call1(("candidate-pair", "0".repeat(64), ("a",)))
                .unwrap();
            sampler
                .call_method1("add_candidate_batch", ((("a", "id", "1", "l", "a", "c"),),))
                .unwrap();
            let selected: Vec<Vec<String>> = sampler
                .call_method1("selected", ("a",))
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(selected, vec![vec!["a", "id", "1", "l", "a", "c"]]);
            let indices: Vec<usize> = sampler
                .call_method1(
                    "candidate_selected_indices",
                    ((
                        ("other", "id", "1", "l", "a", "c"),
                        ("a", "id", "1", "l", "a", "c"),
                    ),),
                )
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(indices, vec![1]);
            let coverage = sampler.call_method1("coverage", ("a",)).unwrap();
            assert_eq!(
                coverage
                    .get_item("provenance_rows")
                    .unwrap()
                    .extract::<u64>()
                    .unwrap(),
                1
            );
            assert!(sampler
                .call_method1(
                    "add_candidate_batch",
                    (vec![("a", "id", "1", "l", "a", "c")],)
                )
                .is_err());
            assert!(sampler
                .call_method1("add_candidate_batch", ((("a", "id", 1, "l", "a", "c"),),))
                .is_err());
            assert!(class.call1(("unknown", "0".repeat(64), ("a",))).is_err());
            let source = class
                .call1((
                    "source-role-witness",
                    "0".repeat(64),
                    ("a",),
                    "https://example.org/fhir",
                ))
                .unwrap();
            source
                .call_method1(
                    "add_source_batch",
                    ((("PractitionerRole", "p", "[\"Organization/a\"]"),),),
                )
                .unwrap();
            let selected: Vec<Vec<String>> = source
                .call_method1("selected", ("a",))
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(selected, vec![vec!["PractitionerRole", "p"]]);
            source
                .call_method1("add_source_batch", ((("PractitionerRole", "bad", "{}"),),))
                .unwrap_err();
            assert!(source.call_method1("coverage", ("a",)).is_err());
        });
    }

    #[test]
    fn python_module_exports_real_address_contact_and_version_payloads() {
        Python::initialize();
        Python::attach(|py| {
            let addresses = canonicalize_batch(
                py,
                vec![(
                    Some("123 Main Street".to_owned()),
                    Some("Suite 2".to_owned()),
                    Some("Austin".to_owned()),
                    Some("TX".to_owned()),
                    Some("78701".to_owned()),
                    Some("US".to_owned()),
                )],
            )
            .unwrap();
            assert_eq!(addresses.bind(py).len(), 1);

            let locations = canonicalize_location_batch(
                py,
                vec![(
                    Some("123 Main Street".to_owned()),
                    Some("Suite 2".to_owned()),
                    Some("Austin".to_owned()),
                    Some("TX".to_owned()),
                    Some("78701".to_owned()),
                    Some("US".to_owned()),
                )],
            )
            .unwrap();
            assert_eq!(locations.len(), 1);
            assert!(locations[0].0.is_some());
            assert!(canonicalize_location_batch(py, vec![]).unwrap().is_empty());

            let contacts = canonicalize_contact_batch(
                py,
                vec![(
                    Some("+1 (202) 555-0199 ext 4".to_owned()),
                    Some("202-555-0100".to_owned()),
                    Some("US".to_owned()),
                )],
            )
            .unwrap();
            assert_eq!(contacts.bind(py).len(), 1);

            let version = canon_version(py).unwrap();
            assert!(version.bind(py).contains("ruleset_version").unwrap());
            assert!(version.bind(py).contains("pub28_sha256").unwrap());

            let module = PyModule::new(py, "ptg2_address_canon").unwrap();
            ptg2_address_canon(&module).unwrap();
            assert!(module.hasattr("canonicalize_batch").unwrap());
            assert!(module.hasattr("canonicalize_location_batch").unwrap());
            assert!(module.hasattr("canonicalize_contact_batch").unwrap());
            assert!(module.hasattr("address_site_collapse_version").unwrap());
            assert!(module.hasattr("parse_unit_signature_v1").unwrap());
            assert!(module.hasattr("plan_same_site_collapse_v1").unwrap());
            assert!(module.hasattr("office_copy_planner_version").unwrap());
            assert!(module.hasattr("OfficeKeyCopyPlanner").unwrap());
            assert!(module.hasattr("custom_import_source_documents_v1").unwrap());
            assert!(module.hasattr("custom_import_source_columns_v1").unwrap());
            assert!(module
                .hasattr("custom_import_source_columns_plan_v1")
                .unwrap());
            assert!(module.hasattr("_SourceColumnsPlan").unwrap());
            assert!(module
                .hasattr("custom_import_direct_stage_plan_v1")
                .unwrap());
            assert!(module.hasattr("_DirectStageColumnsPlan").unwrap());
            assert!(module
                .hasattr("custom_import_finalize_direct_stage_copy_v1")
                .unwrap());
            assert!(module.hasattr("custom_import_pack_hash_v1").unwrap());
            assert!(module.hasattr("_V2FamilyEncoderPlan").unwrap());
            assert!(module.hasattr("custom_import_v2_family_plan_v1").unwrap());
            assert!(module.hasattr("custom_import_graph_children_v1").unwrap());
            assert!(module.hasattr("canon_version").unwrap());
            assert!(module.hasattr("intersect_sorted_u32").unwrap());
            assert!(module.hasattr("ptg2_decode_u32_le").unwrap());
            assert!(module.hasattr("hospital_price_selector_sha256").unwrap());
            assert!(module
                .hasattr("hospital_price_decode_selector_page")
                .unwrap());
            assert!(module
                .hasattr("hospital_price_decode_service_block")
                .unwrap());
            assert!(module.hasattr("hospital_price_decode_fact_block").unwrap());
            assert!(module.hasattr("TypedOfficeInputCollector").unwrap());
            assert!(module.hasattr("TypedOfficeMatchVerifier").unwrap());
            assert!(module.hasattr("TypedPairMapper").unwrap());
            assert!(module.hasattr("NetworkStatsAggregator").unwrap());
            assert!(module.hasattr("AcaBinaryDemuxer").unwrap());
            assert!(module.hasattr("AcaDemuxSlotReader").unwrap());
            assert!(module.hasattr("AcaSortedCapture").unwrap());
            assert!(module.hasattr("NativeProviderFactMapper").unwrap());
            assert!(module.hasattr("NativeFactWorkerMapper").unwrap());
            assert!(module.hasattr("ProviderOnlySortedSpool").unwrap());
            let empty_locations = module
                .getattr("canonicalize_location_batch")
                .unwrap()
                .call1((Vec::<AddressRow>::new(),))
                .unwrap();
            assert_eq!(empty_locations.len().unwrap(), 0);

            assert_eq!(
                intersect_sorted_u32_py(vec![1, 3, 5], vec![2, 3, 5]).unwrap(),
                vec![3, 5],
            );
            assert!(intersect_sorted_u32_py(vec![1, 1], vec![1]).is_err());

            let packed = PyBytes::new(py, &[1, 0, 0, 0, 255, 0, 0, 0]);
            assert_eq!(decode_u32_le_py(&packed).unwrap(), vec![1, 255]);
            let malformed = PyBytes::new(py, &[1, 2, 3]);
            assert!(decode_u32_le_py(&malformed).is_err());

            let expected_exports = [
                "address_corroboration_scoring_version",
                "v5_normalize_building_key",
                "v5_normalize_building_key_and_compat",
                "v5_normalize_payer_parent_key",
                "v11_score_npi_gls_json",
                "NetworkSliceRefHasher",
                "NetworkValidationSampler",
                "plan_registry_ptg_graph_locator_pages",
                "plan_registry_ptg_graph_member_pages",
                "verify_registry_ptg_graph_batch",
                "encode_registry_ptg_capture_batch",
                "encode_network_membership_batch",
                "partition_network_membership_commands",
                "encode_cms_mlr_observations",
                "encode_cms_planfinder_observations",
                "parse_naic_company_registry_member",
                "encode_naic_company_registry_observations",
                "classify_registry_assertions",
                "validate_company_group_assertions",
                "validate_company_network_assertions",
                "encode_network_source_binding_batch",
                "build_registry_network_coverage",
                "parse_registry_target_ledger",
                "parse_registry_network_evidence",
                "encode_registry_target_ledger_artifact",
                "encode_registry_business_target_ledger_artifact",
                "validate_registry_required_target_ledger_artifact",
                "encode_registry_required_target_review_artifact",
                "validate_registry_required_target_review_artifacts",
                "extract_fhir_network_identity_batch",
                "encode_fhir_network_identity_batch",
                "validate_network_catalog_batch",
                "canonicalize_batch",
                "canonicalize_address_keys_batch",
                "canonicalize_batch_json",
                "prepare_address_batch",
                "prepare_address_batch_json",
                "format_address_batch",
                "address_site_collapse_version",
                "parse_unit_signature_v1",
                "plan_same_site_collapse_v1",
                "office_copy_planner_version",
                "OfficeKeyCopyPlanner",
                "canonicalize_location_batch",
                "canonicalize_contact_batch",
                "prepare_entity_address_rows",
                "prepare_payer_evidence_v1",
                "parse_custom_network_csv",
                "prepare_payer_evidence_v2",
                "prepare_payer_evidence_v3",
                "entity_address_rows_version",
                "prepare_provider_directory_rows_v1",
                "prepare_provider_directory_row_lines_v1",
                "provider_directory_rows_version",
                "verify_provider_directory_merged_role_page_v1",
                "provider_directory_proof_version",
                "verify_provider_directory_content_page_v1",
                "build_provider_directory_proof_records_v1",
                "build_provider_directory_proof_records_from_text_v1",
                "CompactContentVerifier",
                "encode_retained_fhir_capture_batch",
                "encode_retained_fhir_capture_rows",
                "validate_and_encode_retained_fhir_witness_page",
                "validate_fhir_witness_page",
                "prepare_typed_fhir_page",
                "prepare_typed_fhir_copy_page",
                "prepare_typed_plan_tier_copy",
                "PlanTierSelectorCache",
                "fold_stored_resource_roots_page",
                "compact_json_utf8_len_fits",
                "canon_version",
                "intersect_sorted_u32",
                "ptg2_decode_u32_le",
                "hospital_price_selector_sha256",
                "hospital_price_decode_selector_page",
                "hospital_price_decode_payer_plan_keys",
                "hospital_price_decode_service_block",
                "hospital_price_decode_selected_service_block",
                "hospital_price_decode_fact_block",
                "hospital_price_decode_selected_fact_block",
                "ptg2_read_strict_uvarint",
                "ptg2_decode_dense_source_header",
                "ptg2_decode_dense_source_vector",
                "ptg2_decode_forward_occurrences",
                "ptg2_decode_forward_fragment",
                "CsvCancelFlag",
                "uhc_chunk_has_surrogate_escape",
                "uhc_count_drug_stream_items",
                "uhc_count_drug_path_items",
                "parse_provider_directory_admission_copy",
                "csv_partition_by_npi",
                "csv_scan_int_column",
                "custom_import_scalar_frames_v1",
                "custom_import_source_documents_v1",
                "custom_import_source_columns_v1",
                "_SourceColumnsPlan",
                "custom_import_source_columns_plan_v1",
                "_DirectStageColumnsPlan",
                "custom_import_direct_stage_plan_v1",
                "custom_import_finalize_direct_stage_copy_v1",
                "custom_import_pack_hash_v1",
                "_V2FamilyEncoderPlan",
                "custom_import_v2_family_plan_v1",
                "custom_import_validate_source_payloads_v1",
                "custom_import_graph_children_v1",
                "custom_import_graph_projection_columns_v1",
                "custom_import_verified_scalar_frames_v1",
                "TypedOfficeInputCollector",
                "TypedOfficeMatchVerifier",
                "TypedOfficeScanShard",
                "TypedBatchGraphScanner",
                "TypedBatchOfficeResolver",
                "TypedPairMapper",
                "TypedPairProducer",
                "FactoredNetworkSetInterner",
                "TypedHyperedgeMapper",
                "TypedHyperedgeProducer",
                "StreamingTypedHyperedgeCapture",
                "LooScoreLookup",
                "LooShardScorer",
                "NetworkStatsAggregator",
                "AcaBinaryDemuxer",
                "AcaDemuxSlotReader",
                "AcaSortedCapture",
                "NativeProviderFactMapper",
                "NativeFactWorkerMapper",
                "ProviderOnlySortedSpool",
            ];
            assert_eq!(expected_exports.len(), 127);
            let expected_set: std::collections::BTreeSet<&str> =
                expected_exports.into_iter().collect();
            assert_eq!(expected_set.len(), 127);
            let actual_names: Vec<String> = module.dir().unwrap().extract().unwrap();
            let actual_set: std::collections::BTreeSet<String> = actual_names
                .into_iter()
                .filter(|name| !(name.starts_with("__") && name.ends_with("__")))
                .collect();
            let expected_owned: std::collections::BTreeSet<String> =
                expected_set.iter().map(|name| (*name).to_owned()).collect();
            assert_eq!(actual_set, expected_owned);
            let mut class_count = 0usize;
            let mut function_count = 0usize;
            for export_name in &expected_set {
                let value = module.getattr(*export_name).unwrap();
                if value.is_instance_of::<pyo3::types::PyType>() {
                    class_count += 1;
                } else {
                    function_count += 1;
                }
            }
            assert_eq!(function_count, 98);
            assert_eq!(class_count, 29);
        });
    }
}
