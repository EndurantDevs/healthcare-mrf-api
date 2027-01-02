//! Library modules for the PTG2 scanner binaries.

pub(crate) mod address_building_key;
pub mod address_canon;
pub mod address_corroboration;
pub mod address_corroboration_parallel_io;
pub mod address_corroboration_sites;
pub mod address_corroboration_v10;
pub mod address_corroboration_v11;
pub mod address_corroboration_v14;
pub mod address_corroboration_v14_calib;
pub mod address_corroboration_v14_gls;
pub mod address_corroboration_v8;
pub mod address_corroboration_v9_suite;
pub mod address_evidence_alias;
pub mod address_office_aliases;
pub mod address_site_collapse;
pub mod admission_copy_stream;
pub mod canonical_network_values;
pub mod cms_mlr_registry;
pub(crate) mod cms_npd_typed_copy;
pub mod cms_planfinder_registry;
pub mod compact_request;
pub mod company_group_assertions;
pub mod company_network_assertions;
pub mod config;
pub mod contact_canon;
pub mod copy_format;
pub mod csv_staging;
pub mod custom_import_direct_stage;
pub mod custom_import_graph;
pub mod custom_import_graph_projection;
pub mod custom_import_scalar;
pub mod custom_import_source;
pub mod custom_import_source_columns;
pub mod custom_import_source_payload;
pub mod custom_import_v2_family;
pub mod custom_network_csv;
pub mod dedupe;
pub mod entity_address_pipeline;
pub mod entity_address_rows;
pub mod fhir_network_identity;
pub mod fhir_plan_tier_copy;
pub mod fhir_typed_copy;
pub mod fhir_typed_mapping;
pub mod fhir_witness_page;
pub mod hashing;
pub mod hospital_mrf;
pub mod hospital_price_block;
pub mod hospital_price_selector_block;
pub mod hospital_price_service_block;
pub mod input;
pub mod manifest;
pub mod naic_company_registry;
pub mod native_provider_mapping;
pub mod network_loo_scorer;
pub mod network_membership_codec;
pub mod network_slice_hasher;
pub(crate) mod network_slice_hasher_factored;
pub(crate) mod network_slice_hasher_factored_shards;
pub(crate) mod network_slice_hasher_python;
pub(crate) mod network_slice_hasher_ref_digest;
pub mod network_source_binding_values;
pub mod network_stats;
pub mod network_validation_sample;
pub mod normalize;
mod npi_identifier;
pub mod output;
pub mod progress;
pub mod provider_directory_compact_proof;
pub mod provider_directory_projection;
pub mod provider_directory_proof;
pub mod provider_directory_rows;
pub mod provider_graph_v4;
pub mod ptg2_serving_decode;
#[cfg(feature = "python")]
mod python_address_batch;
#[cfg(feature = "python")]
mod python_address_site_collapse;
#[cfg(feature = "python")]
mod python_api;
#[cfg(feature = "python")]
mod python_canonicalization;
#[cfg(feature = "python")]
mod python_corroboration;
#[cfg(feature = "python")]
mod python_custom_import;
#[cfg(feature = "python")]
mod python_custom_import_direct_stage;
#[cfg(feature = "python")]
mod python_custom_import_graph;
#[cfg(feature = "python")]
mod python_custom_import_graph_projection;
#[cfg(feature = "python")]
mod python_custom_import_source_columns;
#[cfg(feature = "python")]
mod python_custom_import_v2_family;
#[cfg(feature = "python")]
mod python_custom_network_csv;
#[cfg(feature = "python")]
mod python_entity_address_rows;
#[cfg(feature = "python")]
mod python_fhir_witness_page;
#[cfg(feature = "python")]
mod python_hospital_price;
#[cfg(all(test, feature = "python"))]
mod python_hospital_price_tests;
#[cfg(feature = "python")]
mod python_payer_evidence;
#[cfg(feature = "python")]
mod python_provider_directory_proof;
#[cfg(all(test, feature = "python"))]
mod python_provider_directory_proof_tests;
#[cfg(feature = "python")]
mod python_provider_directory_rows;
#[cfg(feature = "python")]
mod python_ptg2_serving_decode;
#[cfg(feature = "python")]
mod python_registry;
#[cfg(all(test, feature = "python"))]
mod python_registry_tests;
#[cfg(feature = "python")]
mod python_retained_fhir_capture;
#[cfg(feature = "python")]
mod python_stream_validators;
pub mod rate_schedule_observe;
pub mod registry_assertion_conflicts;
pub mod registry_business_target_ledger;
pub mod registry_network_coverage;
pub mod registry_network_evidence_values;
pub mod registry_ptg_capture_input;
pub mod registry_ptg_graph_python;
pub(crate) mod registry_ptg_graph_witness;
pub mod registry_required_target_review;
pub mod registry_target_ledger;
pub mod retained_fhir_capture;
pub mod shared_graph;
pub mod tax_identity;
pub mod tax_identity_sidecar_bundle;
pub mod tax_identity_sidecar_pair;
pub mod tax_identity_sidecar_v1;
pub mod tax_identity_sidecar_v2;
pub mod uhc_drug_stream;
pub mod v3_dense;
pub mod v3_runs;

/// Intersect two strictly increasing u32 vectors in one linear pass.
pub fn intersect_sorted_unique_u32(left: &[u32], right: &[u32]) -> Result<Vec<u32>, &'static str> {
    if left.windows(2).any(|window| window[0] >= window[1])
        || right.windows(2).any(|window| window[0] >= window[1])
    {
        return Err("PTG V4 intersection inputs must be strictly increasing");
    }
    let mut intersection = Vec::with_capacity(left.len().min(right.len()));
    let (mut left_index, mut right_index) = (0usize, 0usize);
    while left_index < left.len() && right_index < right.len() {
        match left[left_index].cmp(&right[right_index]) {
            std::cmp::Ordering::Less => left_index += 1,
            std::cmp::Ordering::Greater => right_index += 1,
            std::cmp::Ordering::Equal => {
                intersection.push(left[left_index]);
                left_index += 1;
                right_index += 1;
            }
        }
    }
    Ok(intersection)
}

/// Decode a packed little-endian u32 member page with strict framing.
pub fn decode_u32_le(bytes: &[u8]) -> Result<Vec<u32>, &'static str> {
    if !bytes.len().is_multiple_of(std::mem::size_of::<u32>()) {
        return Err("PTG V4 packed u32 page length must be divisible by four");
    }
    Ok(bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| u32::from_le_bytes(*chunk))
        .collect())
}

#[cfg(test)]
mod v4_intersection_tests {
    use super::{decode_u32_le, intersect_sorted_unique_u32};

    #[test]
    fn intersects_sorted_unique_values_exactly() {
        assert_eq!(
            intersect_sorted_unique_u32(&[1, 3, 7, 9], &[2, 3, 4, 9]).unwrap(),
            vec![3, 9]
        );
        assert!(intersect_sorted_unique_u32(&[1, 1], &[1]).is_err());
        assert!(intersect_sorted_unique_u32(&[2, 1], &[1]).is_err());
    }

    #[test]
    fn decodes_packed_u32_pages_with_strict_framing() {
        assert_eq!(
            decode_u32_le(&[1, 0, 0, 0, 255, 0, 0, 0]).unwrap(),
            vec![1, 255]
        );
        assert!(decode_u32_le(&[1, 2, 3]).is_err());
    }
}
