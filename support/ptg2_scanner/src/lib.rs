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

#[cfg(feature = "python")]
mod python_api {
    use crate::address_canon::{canon_version_json, canonicalize_address, CanonicalAddress};
    use crate::contact_canon::canonicalize_contact_pair;
    use pyo3::exceptions::{PyRuntimeError, PyValueError};
    use pyo3::prelude::*;
    use pyo3::types::{PyBytes, PyDict, PyList};
    use pyo3::BoundObject;
    use rayon::{prelude::*, ThreadPool, ThreadPoolBuilder};
    use serde_json::Value;
    use std::{convert::Infallible, sync::OnceLock};

    type AddressRow = (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    type ContactRow = (Option<String>, Option<String>, Option<String>);
    type LocationCanonicalRow = (Option<String>, Option<String>, Option<String>);
    static LOCATION_CANON_POOL: OnceLock<ThreadPool> = OnceLock::new();

    include!("python_hospital_price.rs");
    include!("python_ptg2_serving_decode.rs");
    include!("python_stream_validators.rs");
    include!("python_custom_import.rs");
    include!("python_custom_import_source_columns.rs");
    include!("python_custom_import_direct_stage.rs");
    include!("python_custom_import_v2_family.rs");
    include!("python_custom_import_graph.rs");
    include!("python_custom_import_graph_projection.rs");
    include!("python_registry.rs");
    include!("python_entity_address_rows.rs");
    include!("python_payer_evidence.rs");
    include!("python_provider_directory_rows.rs");
    include!("python_provider_directory_proof.rs");
    include!("python_address_batch.rs");
    include!("python_address_site_collapse.rs");
    include!("python_retained_fhir_capture.rs");
    include!("python_fhir_witness_page.rs");
    include!("python_custom_network_csv.rs");

    #[pyfunction]
    fn encode_network_membership_batch(
        py: Python<'_>,
        input: &[u8],
    ) -> PyResult<(Py<PyBytes>, usize)> {
        let batch = py
            .detach(|| crate::network_membership_codec::encode_network_membership_batch(input))
            .map_err(|error| {
                PyValueError::new_err(
                    serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
                )
            })?;
        Ok((
            PyBytes::new(py, &batch.copy_bytes).unbind(),
            batch.row_count,
        ))
    }

    #[pyfunction]
    fn partition_network_membership_commands(
        py: Python<'_>,
        input: &[u8],
    ) -> PyResult<(Py<PyBytes>, usize, Py<PyBytes>, usize)> {
        let batch = py
            .detach(|| {
                crate::network_membership_codec::partition_network_membership_commands(input)
            })
            .map_err(|error| {
                PyValueError::new_err(
                    serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
                )
            })?;
        Ok((
            PyBytes::new(py, &batch.additions.copy_bytes).unbind(),
            batch.additions.row_count,
            PyBytes::new(py, &batch.removals.copy_bytes).unbind(),
            batch.removals.row_count,
        ))
    }

    #[pyfunction]
    fn encode_cms_mlr_observations(
        py: Python<'_>,
        input: &[u8],
        edition_json: &[u8],
    ) -> PyResult<(Py<PyBytes>, usize, Py<PyBytes>)> {
        if edition_json.len() > 65_536 {
            return Err(PyValueError::new_err(
                "MLR edition metadata exceeds byte limit",
            ));
        }
        let (encoded, metadata) = py.detach(|| {
            let edition: crate::cms_mlr_registry::MlrEdition = serde_json::from_slice(edition_json)
                .map_err(|_| PyValueError::new_err("MLR edition metadata is invalid"))?;
            let encoded = crate::cms_mlr_registry::encode_cms_mlr_observations(input, &edition)
                .map_err(|error| {
                    PyValueError::new_err(
                        serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
                    )
                })?;
            let metadata = serde_json::to_vec(&serde_json::json!({
                "edition": &encoded.batch.edition,
                "counts": &encoded.batch.counts,
                "conflicts": &encoded.batch.conflicts,
            }))
            .map_err(|_| PyValueError::new_err("MLR metadata encoding failed"))?;
            if metadata.len() > 16 * 1024 * 1024 {
                return Err(PyValueError::new_err("MLR metadata exceeds byte limit"));
            }
            Ok::<_, PyErr>((encoded, metadata))
        })?;
        Ok((
            PyBytes::new(py, &encoded.copy_bytes).unbind(),
            encoded.row_count,
            PyBytes::new(py, &metadata).unbind(),
        ))
    }

    fn location_canon_pool() -> PyResult<&'static ThreadPool> {
        if let Some(pool) = LOCATION_CANON_POOL.get() {
            return Ok(pool);
        }
        let threads = rayon::current_num_threads().clamp(1, 64);
        let pool = match ThreadPoolBuilder::new().num_threads(threads).build() {
            Ok(pool) => pool,
            Err(error) => return Err(PyRuntimeError::new_err(error.to_string())),
        };
        let _ = LOCATION_CANON_POOL.set(pool);
        match LOCATION_CANON_POOL.get() {
            Some(pool) => Ok(pool),
            None => Err(PyRuntimeError::new_err(
                "Location canonicalizer pool unavailable",
            )),
        }
    }

    #[pyfunction]
    fn canonicalize_batch(py: Python<'_>, rows: Vec<AddressRow>) -> PyResult<Py<PyList>> {
        let results: Vec<CanonicalAddress> = py.detach(|| {
            rows.par_iter()
                .map(|row| {
                    canonicalize_address(
                        row.0.as_deref(),
                        row.1.as_deref(),
                        row.2.as_deref(),
                        row.3.as_deref(),
                        row.4.as_deref(),
                        row.5.as_deref(),
                    )
                })
                .collect()
        });
        let list = PyList::empty(py);
        for item in results {
            list.append(canonical_to_dict(py, &item)?)?;
        }
        Ok(list.into())
    }

    #[pyfunction]
    fn canonicalize_location_batch(
        py: Python<'_>,
        rows: Vec<AddressRow>,
    ) -> PyResult<Vec<LocationCanonicalRow>> {
        let pool = location_canon_pool()?;
        Ok(py.detach(|| {
            pool.install(|| {
                rows.par_iter()
                    .map(|row| {
                        let canonical = canonicalize_address(
                            row.0.as_deref(),
                            row.1.as_deref(),
                            row.2.as_deref(),
                            row.3.as_deref(),
                            row.4.as_deref(),
                            row.5.as_deref(),
                        );
                        (
                            canonical.address_key,
                            canonical.state_code,
                            canonical.city_norm,
                        )
                    })
                    .collect()
            })
        }))
    }

    #[pyfunction]
    fn canonicalize_address_keys_batch(
        py: Python<'_>,
        rows: Vec<AddressRow>,
    ) -> PyResult<Vec<(Option<String>, Option<String>)>> {
        let pool = location_canon_pool()?;
        Ok(py.detach(|| {
            pool.install(|| {
                rows.par_iter()
                    .map(|row| {
                        let canonical = canonicalize_address(
                            row.0.as_deref(),
                            row.1.as_deref(),
                            row.2.as_deref(),
                            row.3.as_deref(),
                            row.4.as_deref(),
                            row.5.as_deref(),
                        );
                        (canonical.address_key, canonical.identity_key)
                    })
                    .collect()
            })
        }))
    }

    #[pyfunction]
    fn canonicalize_batch_json(
        py: Python<'_>,
        rows: Vec<AddressRow>,
        max_bytes: usize,
    ) -> PyResult<Py<PyBytes>> {
        let pool = location_canon_pool()?;
        let encoded = py.detach(|| {
            let results: Vec<CanonicalAddress> = pool.install(|| {
                rows.par_iter()
                    .map(|row| {
                        canonicalize_address(
                            row.0.as_deref(),
                            row.1.as_deref(),
                            row.2.as_deref(),
                            row.3.as_deref(),
                            row.4.as_deref(),
                            row.5.as_deref(),
                        )
                    })
                    .collect()
            });
            let bytes = serde_json::to_vec(&results)
                .map_err(|_| PyRuntimeError::new_err("Canonical address JSON encoding failed"))?;
            if bytes.len() > max_bytes {
                return Err(PyValueError::new_err("canonical_bound_exceeded"));
            }
            Ok::<_, PyErr>(bytes)
        })?;
        Ok(PyBytes::new(py, &encoded).unbind())
    }

    #[pyfunction]
    fn canonicalize_contact_batch(py: Python<'_>, rows: Vec<ContactRow>) -> PyResult<Py<PyList>> {
        let results = py.detach(|| {
            rows.par_iter()
                .map(|row| {
                    canonicalize_contact_pair(row.0.as_deref(), row.1.as_deref(), row.2.as_deref())
                })
                .collect::<Vec<_>>()
        });
        let list = PyList::empty(py);
        for item in results {
            let dict = PyDict::new(py);
            dict.set_item("phone_number", item.phone.number.as_deref())?;
            dict.set_item("phone_extension", item.phone.extension.as_deref())?;
            dict.set_item("phone_is_international", item.phone.is_international)?;
            dict.set_item("phone_valid_for_fallback", item.phone.valid_for_fallback)?;
            dict.set_item("fax_number", item.fax.number.as_deref())?;
            dict.set_item("fax_number_digits", item.fax.number.as_deref())?;
            dict.set_item("fax_extension", item.fax.extension.as_deref())?;
            dict.set_item("fax_is_international", item.fax.is_international)?;
            dict.set_item("fax_valid_for_fallback", item.fax.valid_for_fallback)?;
            list.append(dict)?;
        }
        Ok(list.into())
    }

    #[pyfunction]
    fn canon_version(py: Python<'_>) -> PyResult<Py<PyDict>> {
        let payload: Value = serde_json::from_str(&canon_version_json())
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
        let dict = PyDict::new(py);
        if let Some(version) = payload.get("identity_version").and_then(Value::as_u64) {
            dict.set_item("identity_version", version)?;
        }
        if let Some(prefix) = payload.get("identity_prefix").and_then(Value::as_str) {
            dict.set_item("identity_prefix", prefix)?;
        }
        if let Some(version) = payload.get("ruleset_version").and_then(Value::as_u64) {
            dict.set_item("ruleset_version", version)?;
        }
        if let Some(hash) = payload.get("pub28_sha256").and_then(Value::as_str) {
            dict.set_item("pub28_sha256", hash)?;
        }
        Ok(dict.into())
    }

    #[pyfunction(name = "intersect_sorted_u32")]
    fn intersect_sorted_u32_py(left: Vec<u32>, right: Vec<u32>) -> PyResult<Vec<u32>> {
        super::intersect_sorted_unique_u32(&left, &right).map_err(PyValueError::new_err)
    }

    #[pyfunction(name = "ptg2_decode_u32_le")]
    fn decode_u32_le_py(payload: &Bound<'_, PyBytes>) -> PyResult<Vec<u32>> {
        super::decode_u32_le(payload.as_bytes()).map_err(PyValueError::new_err)
    }

    #[pyfunction]
    fn encode_cms_planfinder_observations(
        py: Python<'_>,
        input: &[u8],
        edition_json: &[u8],
    ) -> PyResult<(Py<PyBytes>, usize, Py<PyBytes>)> {
        if edition_json.len() > 65_536 {
            return Err(PyValueError::new_err(
                "Plan Finder edition metadata exceeds byte limit",
            ));
        }
        let (encoded, metadata) = py.detach(|| {
            let edition: crate::cms_planfinder_registry::PlanFinderEdition =
                serde_json::from_slice(edition_json).map_err(|_| {
                    PyValueError::new_err("Plan Finder edition metadata is invalid")
                })?;
            let encoded =
                crate::cms_planfinder_registry::encode_cms_planfinder_observations(input, &edition)
                    .map_err(|error| {
                        PyValueError::new_err(
                            serde_json::to_string(&error)
                                .unwrap_or_else(|_| error.code.to_string()),
                        )
                    })?;
            let metadata = serde_json::to_vec(&serde_json::json!({
                "edition": &encoded.batch.edition,
                "counts": &encoded.batch.counts,
                "conflicts": &encoded.batch.conflicts,
            }))
            .map_err(|_| PyValueError::new_err("Plan Finder metadata encoding failed"))?;
            Ok::<_, PyErr>((encoded, metadata))
        })?;
        Ok((
            PyBytes::new(py, &encoded.copy_bytes).unbind(),
            encoded.row_count,
            PyBytes::new(py, &metadata).unbind(),
        ))
    }

    #[pyfunction]
    fn validate_company_group_assertions(py: Python<'_>, input: &[u8]) -> PyResult<Py<PyBytes>> {
        let reduced = py
            .detach(|| crate::company_group_assertions::reduce_company_group_assertions(input))
            .map_err(|error| {
                PyValueError::new_err(
                    serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
                )
            })?;
        // Rust character categories differ from the existing Python provenance contract.
        let printable = pyo3::types::PyString::new(py, reduced.provenance_text())
            .call_method0("isprintable")?
            .extract::<bool>()?;
        if !printable {
            return Err(PyValueError::new_err(
                "Company group assertion provenance is not printable",
            ));
        }
        let encoded = py.detach(|| {
            let encoded = serde_json::to_vec(&reduced)
                .map_err(|_| PyValueError::new_err("Company group assertion encoding failed"))?;
            if encoded.len() > crate::company_group_assertions::MAX_OUTPUT_BYTES {
                return Err(PyValueError::new_err(
                    "Company group assertion output exceeds byte limit",
                ));
            }
            Ok::<_, PyErr>(encoded)
        })?;
        Ok(PyBytes::new(py, &encoded).unbind())
    }

    #[pyfunction]
    fn validate_company_network_assertions(py: Python<'_>, input: &[u8]) -> PyResult<Py<PyBytes>> {
        let encoded = py.detach(|| {
            let validated =
                crate::company_network_assertions::validate_company_network_assertions(input)
                    .map_err(|error| {
                        PyValueError::new_err(
                            serde_json::to_string(&error)
                                .unwrap_or_else(|_| error.code.to_string()),
                        )
                    })?;
            let encoded = serde_json::to_vec(&validated)
                .map_err(|_| PyValueError::new_err("Company network assertion encoding failed"))?;
            if encoded.len() > 16 * 1024 * 1024 {
                return Err(PyValueError::new_err(
                    "Company network assertion output exceeds byte limit",
                ));
            }
            Ok::<_, PyErr>(encoded)
        })?;
        Ok(PyBytes::new(py, &encoded).unbind())
    }

    #[pyfunction]
    fn encode_network_source_binding_batch(
        py: Python<'_>,
        input: &[u8],
    ) -> PyResult<(Py<PyBytes>, usize)> {
        let encoded = py.detach(|| {
            crate::network_source_binding_values::encode_network_source_binding_batch(input)
                .map_err(|error| {
                    PyValueError::new_err(
                        serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
                    )
                })
        })?;
        let text = crate::network_source_binding_values::plan_tier_text(&encoded.rows);
        if !text.is_empty()
            && !pyo3::types::PyString::new(py, &text)
                .call_method0("isprintable")?
                .extract::<bool>()?
        {
            return Err(PyValueError::new_err(
                "Source binding plan identity is not printable",
            ));
        }
        Ok((
            PyBytes::new(py, &encoded.copy_bytes).unbind(),
            encoded.row_count,
        ))
    }

    #[pyfunction]
    fn parse_registry_target_ledger(py: Python<'_>, input: &[u8]) -> PyResult<Py<PyBytes>> {
        let encoded = py.detach(|| {
            let ledger = crate::registry_target_ledger::parse_registry_target_ledger(input)
                .map_err(|error| PyValueError::new_err(error.code))?;
            serde_json::to_vec(&ledger)
                .map_err(|_| PyValueError::new_err("Registry target ledger encoding failed"))
        })?;
        Ok(PyBytes::new(py, &encoded).unbind())
    }

    #[pyfunction]
    fn parse_registry_network_evidence(py: Python<'_>, input: &[u8]) -> PyResult<Py<PyBytes>> {
        let encoded = py.detach(|| {
            let evidence =
                crate::registry_network_evidence_values::parse_registry_network_evidence(input)
                    .map_err(|error| PyValueError::new_err(error.to_string()))?;
            serde_json::to_value(&evidence)
                .and_then(|document| serde_json::to_vec(&document))
                .map_err(|_| PyValueError::new_err("registry_network_evidence_invalid"))
        })?;
        Ok(PyBytes::new(py, &encoded).unbind())
    }

    #[pyfunction]
    fn encode_registry_target_ledger_artifact(
        py: Python<'_>,
        input: &[u8],
        snapshot_id: &str,
    ) -> PyResult<(Py<PyBytes>, Py<PyBytes>)> {
        let (copy_bytes, descriptor_bytes) = py.detach(|| {
            crate::registry_target_ledger::encode_registry_target_ledger_artifact(
                input,
                snapshot_id,
            )
            .map_err(|error| PyValueError::new_err(error.code))
        })?;
        Ok((
            PyBytes::new(py, &copy_bytes).unbind(),
            PyBytes::new(py, &descriptor_bytes).unbind(),
        ))
    }

    #[pyfunction]
    fn encode_registry_business_target_ledger_artifact(
        py: Python<'_>,
        input: &[u8],
        snapshot_id: &str,
    ) -> PyResult<(Py<PyBytes>, Py<PyBytes>)> {
        let (copy, descriptor) = py.detach(|| {
            crate::registry_business_target_ledger::encode_business_target_ledger_artifact(
                input,
                snapshot_id,
            )
            .map_err(|error| PyValueError::new_err(error.code))
        })?;
        Ok((
            PyBytes::new(py, &copy).unbind(),
            PyBytes::new(py, &descriptor).unbind(),
        ))
    }

    #[pyfunction]
    fn encode_registry_required_target_review_artifact(
        py: Python<'_>,
        input: &[u8],
        ledger_document: &[u8],
        snapshot_id: &str,
    ) -> PyResult<(Py<PyBytes>, Py<PyBytes>)> {
        let (copy, descriptor) = py.detach(|| {
            crate::registry_required_target_review::encode_registry_required_target_review_artifact(
                input,
                ledger_document,
                snapshot_id,
            )
            .map_err(|error| PyValueError::new_err(error.code))
        })?;
        Ok((
            PyBytes::new(py, &copy).unbind(),
            PyBytes::new(py, &descriptor).unbind(),
        ))
    }

    #[pyfunction]
    fn validate_registry_required_target_ledger_artifact(
        py: Python<'_>,
        input: &[u8],
    ) -> PyResult<Py<PyBytes>> {
        let descriptor = py.detach(|| {
            crate::registry_required_target_review::validate_registry_required_target_ledger_artifact(input)
                .map_err(|error| PyValueError::new_err(error.code))
        })?;
        Ok(PyBytes::new(py, &descriptor).unbind())
    }

    #[pyfunction]
    fn validate_registry_required_target_review_artifacts(
        py: Python<'_>,
        input: &[u8],
    ) -> PyResult<Py<PyBytes>> {
        let descriptor = py.detach(|| {
            crate::registry_required_target_review::validate_registry_required_target_review_artifacts(input)
                .map_err(|error| PyValueError::new_err(error.code))
        })?;
        Ok(PyBytes::new(py, &descriptor).unbind())
    }

    #[pyfunction]
    fn extract_fhir_network_identity_batch(py: Python<'_>, input: &[u8]) -> PyResult<Py<PyBytes>> {
        let encoded = py.detach(|| {
            let batch = crate::fhir_network_identity::extract_fhir_network_identity_batch(input)
                .map_err(|error| {
                    PyValueError::new_err(
                        serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
                    )
                })?;
            serde_json::to_vec(&batch)
                .map_err(|_| PyValueError::new_err("FHIR network batch encoding failed"))
        })?;
        Ok(PyBytes::new(py, &encoded).unbind())
    }

    #[pyfunction]
    fn encode_fhir_network_identity_batch(
        py: Python<'_>,
        input: &[u8],
    ) -> PyResult<(Py<PyBytes>, usize, usize, usize)> {
        let encoded = py.detach(|| {
            crate::fhir_network_identity::encode_fhir_network_identity_batch(input).map_err(
                |error| {
                    PyValueError::new_err(
                        serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
                    )
                },
            )
        })?;
        Ok((
            PyBytes::new(py, &encoded.copy_bytes).unbind(),
            encoded.row_count,
            encoded.input_count,
            encoded.duplicate_count,
        ))
    }

    #[pyfunction]
    fn build_registry_network_coverage(py: Python<'_>, input: &[u8]) -> PyResult<Py<PyBytes>> {
        let encoded = py.detach(|| {
            let coverage = crate::registry_network_coverage::build_registry_network_coverage(input)
                .map_err(|error| PyValueError::new_err(error.code))?;
            let encoded = serde_json::to_vec(&coverage)
                .map_err(|_| PyValueError::new_err("Registry coverage encoding failed"))?;
            if encoded.len() > 16 * 1024 * 1024 {
                return Err(PyValueError::new_err(
                    "Registry coverage output exceeds byte limit",
                ));
            }
            Ok::<_, PyErr>(encoded)
        })?;
        Ok(PyBytes::new(py, &encoded).unbind())
    }

    fn canonical_to_dict<'py>(
        py: Python<'py>,
        item: &CanonicalAddress,
    ) -> PyResult<Bound<'py, PyDict>> {
        let dict = PyDict::new(py);
        dict.set_item("address_key", item.address_key.as_deref())?;
        dict.set_item("identity_key", item.identity_key.as_deref())?;
        dict.set_item("premise_key", item.premise_key.as_deref())?;
        dict.set_item("premise_identity_key", item.premise_identity_key.as_deref())?;
        dict.set_item("line1_norm", item.line1_norm.as_deref())?;
        dict.set_item("unit_norm", &item.unit_norm)?;
        dict.set_item("city_norm", item.city_norm.as_deref())?;
        dict.set_item("state_code", item.state_code.as_deref())?;
        dict.set_item("zip5", item.zip5.as_deref())?;
        dict.set_item("zip4", item.zip4.as_deref())?;
        dict.set_item("country_code", &item.country_code)?;
        Ok(dict)
    }

    #[pyfunction]
    #[pyo3(signature = (first_line=None, postal_code=None, fallback_key=None))]
    fn v5_normalize_building_key(
        first_line: Option<&str>,
        postal_code: Option<&str>,
        fallback_key: Option<&str>,
    ) -> Option<String> {
        crate::address_corroboration::normalize_building_key(first_line, postal_code, fallback_key)
    }

    #[pyfunction]
    #[pyo3(signature = (first_line=None, postal_code=None, fallback_key=None))]
    fn v5_normalize_building_key_and_compat(
        first_line: Option<&str>,
        postal_code: Option<&str>,
        fallback_key: Option<&str>,
    ) -> (Option<String>, String) {
        crate::address_building_key::normalize_building_key_and_compat(
            first_line,
            postal_code,
            fallback_key,
        )
    }

    #[pyfunction]
    #[pyo3(signature = (org_name=None, api_base=None, registry_group_name=None))]
    fn v5_normalize_payer_parent_key(
        org_name: Option<&str>,
        api_base: Option<&str>,
        registry_group_name: Option<&str>,
    ) -> String {
        crate::address_corroboration::normalize_payer_parent_key(
            org_name,
            api_base,
            registry_group_name,
        )
    }

    #[pyfunction]
    fn v11_score_npi_gls_json(payload_json: &str) -> PyResult<String> {
        #[derive(serde::Deserialize)]
        struct PyActivePayer {
            channel: String,
            parent_key: String,
            family_key: String,
            n_locs: u32,
            p: f64,
            q: f64,
            llr_pos: f64,
            llr_neg: f64,
            #[serde(default)]
            n_npis: u64,
            #[serde(default)]
            covered_states: Vec<String>,
            #[serde(default)]
            npi_states: Vec<String>,
        }
        #[derive(serde::Deserialize)]
        struct PyBuilding {
            has_cms_doctors: bool,
            has_pecos_ffs: bool,
            eff_has_nppes_primary: bool,
            has_recent_nppes_primary: bool,
            has_street_row: bool,
            state: Option<String>,
            distance_to_anchor_miles: Option<f64>,
            is_distance_anchor: bool,
            moved_out_of_state: bool,
            present_payer_indices: Vec<usize>,
        }
        #[derive(serde::Deserialize)]
        struct PyNpiInput {
            buildings: Vec<PyBuilding>,
            active_payers: Vec<PyActivePayer>,
            n_doc_bldgs: u32,
            n_pecos_bldgs: u32,
            eff_has_pri_any: bool,
            is_organization: bool,
        }
        #[derive(serde::Serialize)]
        struct PyBuildingOut {
            guard_logit: f64,
            pre_suite_logit: f64,
            eff_is_anchored: bool,
            complete_debits: std::collections::BTreeMap<String, f64>,
        }

        let parsed: PyNpiInput = serde_json::from_str(payload_json)
            .map_err(|err| PyValueError::new_err(format!("invalid V11 GLS input JSON: {err}")))?;
        let parse_st = |s: Option<&str>| -> [u8; 2] {
            let bytes = s.unwrap_or("").trim().as_bytes();
            if bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1].is_ascii_alphabetic()
            {
                [bytes[0].to_ascii_uppercase(), bytes[1].to_ascii_uppercase()]
            } else {
                [0, 0]
            }
        };

        let payer_ch = |ch_str: &str| -> u8 {
            if ch_str.eq_ignore_ascii_case("m") {
                b'm'
            } else {
                b'f'
            }
        };
        let mut order: Vec<usize> = (0..parsed.active_payers.len()).collect();
        order.sort_by(|&a, &b| {
            let pa = &parsed.active_payers[a];
            let pb = &parsed.active_payers[b];
            (payer_ch(&pa.channel), pa.parent_key.as_str(), a).cmp(&(
                payer_ch(&pb.channel),
                pb.parent_key.as_str(),
                b,
            ))
        });
        let mut old_to_new = vec![0usize; parsed.active_payers.len()];
        for (new_idx, &orig_idx) in order.iter().enumerate() {
            old_to_new[orig_idx] = new_idx;
        }
        let distinct_fams: std::collections::BTreeSet<&str> = parsed
            .active_payers
            .iter()
            .map(|p| p.family_key.as_str())
            .collect();
        let mut fam_ids: std::collections::HashMap<&str, u16> =
            std::collections::HashMap::with_capacity(distinct_fams.len());
        for (fam_idx, fam_name) in distinct_fams.into_iter().enumerate() {
            let fam_u16 = u16::try_from(fam_idx)
                .map_err(|_| PyValueError::new_err("too many echo families for V11 GLS helper"))?;
            fam_ids.insert(fam_name, fam_u16);
        }
        let mut active = Vec::with_capacity(parsed.active_payers.len());
        let mut parent_names = Vec::with_capacity(parsed.active_payers.len());
        let mut cov_by_idx: Vec<Vec<[u8; 2]>> = Vec::with_capacity(parsed.active_payers.len());
        let mut npi_st_by_idx: Vec<Vec<[u8; 2]>> = Vec::with_capacity(parsed.active_payers.len());
        for (new_idx, &orig_idx) in order.iter().enumerate() {
            let p = &parsed.active_payers[orig_idx];
            let pid = u16::try_from(new_idx)
                .map_err(|_| PyValueError::new_err("too many active payers for V11 GLS helper"))?;
            let fam_id = fam_ids[p.family_key.as_str()];
            let rel = crate::address_corroboration::SourceReliability {
                p: p.p,
                q: p.q,
                avg_locs_per_npi: 1.0,
                n_npis: p.n_npis,
                llr_pos: p.llr_pos,
                llr_neg: p.llr_neg,
            };
            let ch = payer_ch(&p.channel);
            active.push(crate::address_corroboration_v11::V11ActivePayer {
                channel: ch,
                parent_id: pid,
                family_id: fam_id,
                n_locs: p.n_locs.max(1),
                rel,
                is_informative: crate::address_corroboration_v11::is_informative_source(rel),
            });
            parent_names.push(p.parent_key.as_str());
            cov_by_idx.push(
                p.covered_states
                    .iter()
                    .map(|s| parse_st(Some(s)))
                    .filter(|&st| st != [0, 0])
                    .collect(),
            );
            npi_st_by_idx.push(
                p.npi_states
                    .iter()
                    .map(|s| parse_st(Some(s)))
                    .filter(|&st| st != [0, 0])
                    .collect(),
            );
        }
        let mut bldgs = Vec::with_capacity(parsed.buildings.len());
        for b in &parsed.buildings {
            let st = parse_st(b.state.as_deref());
            if let Some(d) = b.distance_to_anchor_miles
                && !d.is_finite()
            {
                return Err(PyValueError::new_err(
                    "distance_to_anchor_miles must be finite",
                ));
            }
            let mut remapped_present = Vec::with_capacity(b.present_payer_indices.len());
            for &orig_p_idx in &b.present_payer_indices {
                if orig_p_idx >= old_to_new.len() {
                    return Err(PyValueError::new_err(format!(
                        "present_payer_indices element {orig_p_idx} out of range for {} active payers",
                        active.len()
                    )));
                }
                let p_idx = old_to_new[orig_p_idx];
                remapped_present.push(p_idx);
                if st != [0, 0] && !npi_st_by_idx[p_idx].contains(&st) {
                    npi_st_by_idx[p_idx].push(st);
                }
            }
            bldgs.push(crate::address_corroboration_v11::V11BuildingInput {
                has_cms_doctors: b.has_cms_doctors,
                has_pecos_ffs: b.has_pecos_ffs,
                eff_has_nppes_primary: b.eff_has_nppes_primary,
                has_recent_nppes_primary: b.has_recent_nppes_primary,
                has_street_row: b.has_street_row,
                state: st,
                distance_to_anchor_miles: b.distance_to_anchor_miles,
                is_distance_anchor: b.is_distance_anchor,
                moved_out_of_state: b.moved_out_of_state,
                present_payer_indices: remapped_present,
            });
        }
        let scored = crate::address_corroboration_v11::score_npi_v11(
            &bldgs,
            &active,
            parsed.n_doc_bldgs,
            parsed.n_pecos_bldgs,
            parsed.eff_has_pri_any,
            parsed.is_organization,
            |_ch, pid, st| {
                let idx = pid as usize;
                crate::address_corroboration::should_skip_regional_silence(
                    st,
                    &cov_by_idx[idx],
                    active[idx].rel.n_npis,
                    &npi_st_by_idx[idx],
                )
            },
        );
        let out: Vec<PyBuildingOut> = scored
            .into_iter()
            .map(|b| {
                let mut debits = std::collections::BTreeMap::new();
                for (_ch, pid, debit) in b.complete_debits {
                    debits.insert(parent_names[pid as usize].to_owned(), debit);
                }
                PyBuildingOut {
                    guard_logit: b.guard_logit,
                    pre_suite_logit: b.pre_suite_logit,
                    eff_is_anchored: b.eff_is_anchored,
                    complete_debits: debits,
                }
            })
            .collect();
        serde_json::to_string(&out).map_err(|err| {
            PyRuntimeError::new_err(format!("failed to serialize V11 output: {err}"))
        })
    }

    #[pyfunction]
    fn address_corroboration_scoring_version() -> u32 {
        crate::address_corroboration::SCORING_VERSION
    }

    #[pymodule]
    fn ptg2_address_canon(m: &Bound<'_, PyModule>) -> PyResult<()> {
        m.add_function(wrap_pyfunction!(address_corroboration_scoring_version, m)?)?;
        m.add_function(wrap_pyfunction!(v5_normalize_building_key, m)?)?;
        m.add_function(wrap_pyfunction!(v5_normalize_building_key_and_compat, m)?)?;
        m.add_function(wrap_pyfunction!(v5_normalize_payer_parent_key, m)?)?;
        m.add_function(wrap_pyfunction!(v11_score_npi_gls_json, m)?)?;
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
        m.add_function(wrap_pyfunction!(encode_network_membership_batch, m)?)?;
        m.add_function(wrap_pyfunction!(partition_network_membership_commands, m)?)?;
        m.add_function(wrap_pyfunction!(encode_cms_mlr_observations, m)?)?;
        m.add_function(wrap_pyfunction!(encode_cms_planfinder_observations, m)?)?;
        m.add_function(wrap_pyfunction!(parse_naic_company_registry_member, m)?)?;
        m.add_function(wrap_pyfunction!(
            encode_naic_company_registry_observations,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(classify_registry_assertions, m)?)?;
        m.add_function(wrap_pyfunction!(validate_company_group_assertions, m)?)?;
        m.add_function(wrap_pyfunction!(validate_company_network_assertions, m)?)?;
        m.add_function(wrap_pyfunction!(encode_network_source_binding_batch, m)?)?;
        m.add_function(wrap_pyfunction!(build_registry_network_coverage, m)?)?;
        m.add_function(wrap_pyfunction!(parse_registry_target_ledger, m)?)?;
        m.add_function(wrap_pyfunction!(parse_registry_network_evidence, m)?)?;
        m.add_function(wrap_pyfunction!(encode_registry_target_ledger_artifact, m)?)?;
        m.add_function(wrap_pyfunction!(
            encode_registry_business_target_ledger_artifact,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(
            validate_registry_required_target_ledger_artifact,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(
            encode_registry_required_target_review_artifact,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(
            validate_registry_required_target_review_artifacts,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(extract_fhir_network_identity_batch, m)?)?;
        m.add_function(wrap_pyfunction!(encode_fhir_network_identity_batch, m)?)?;
        m.add_function(wrap_pyfunction!(validate_network_catalog_batch, m)?)?;
        m.add_function(wrap_pyfunction!(canonicalize_batch, m)?)?;
        m.add_function(wrap_pyfunction!(canonicalize_address_keys_batch, m)?)?;
        m.add_function(wrap_pyfunction!(canonicalize_batch_json, m)?)?;
        m.add_function(wrap_pyfunction!(prepare_address_batch, m)?)?;
        m.add_function(wrap_pyfunction!(prepare_address_batch_json, m)?)?;
        m.add_function(wrap_pyfunction!(format_address_batch, m)?)?;
        m.add_function(wrap_pyfunction!(address_site_collapse_version, m)?)?;
        m.add_function(wrap_pyfunction!(parse_unit_signature_v1, m)?)?;
        m.add_function(wrap_pyfunction!(plan_same_site_collapse_v1, m)?)?;
        m.add_function(wrap_pyfunction!(office_copy_planner_version, m)?)?;
        m.add_class::<OfficeKeyCopyPlanner>()?;
        m.add_function(wrap_pyfunction!(canonicalize_location_batch, m)?)?;
        m.add_function(wrap_pyfunction!(canonicalize_contact_batch, m)?)?;
        m.add_function(wrap_pyfunction!(prepare_entity_address_rows, m)?)?;
        m.add_function(wrap_pyfunction!(prepare_payer_evidence_v1, m)?)?;
        m.add_function(wrap_pyfunction!(parse_custom_network_csv, m)?)?;
        m.add_function(wrap_pyfunction!(prepare_payer_evidence_v2, m)?)?;
        m.add_function(wrap_pyfunction!(prepare_payer_evidence_v3, m)?)?;
        m.add_function(wrap_pyfunction!(entity_address_rows_version, m)?)?;
        m.add_function(wrap_pyfunction!(prepare_provider_directory_rows_v1, m)?)?;
        m.add_function(wrap_pyfunction!(
            prepare_provider_directory_row_lines_v1,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(provider_directory_rows_version, m)?)?;
        m.add_function(wrap_pyfunction!(
            verify_provider_directory_merged_role_page_v1,
            m
        )?)?;
        register_provider_directory_proof(m)?;
        m.add_function(wrap_pyfunction!(encode_retained_fhir_capture_batch, m)?)?;
        m.add_function(wrap_pyfunction!(encode_retained_fhir_capture_rows, m)?)?;
        m.add_function(wrap_pyfunction!(
            validate_and_encode_retained_fhir_witness_page,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(validate_fhir_witness_page, m)?)?;
        m.add_function(wrap_pyfunction!(prepare_typed_fhir_page, m)?)?;
        m.add_function(wrap_pyfunction!(prepare_typed_fhir_copy_page, m)?)?;
        m.add_function(wrap_pyfunction!(prepare_typed_plan_tier_copy, m)?)?;
        m.add_class::<crate::fhir_plan_tier_copy::PlanTierSelectorCache>()?;
        m.add_function(wrap_pyfunction!(fold_stored_resource_roots_page, m)?)?;
        m.add_function(wrap_pyfunction!(compact_json_utf8_len_fits, m)?)?;
        m.add_function(wrap_pyfunction!(canon_version, m)?)?;
        m.add_function(wrap_pyfunction!(intersect_sorted_u32_py, m)?)?;
        m.add_function(wrap_pyfunction!(decode_u32_le_py, m)?)?;
        register_hospital_price(m)?;
        register_ptg2_serving_decode(m)?;
        register_stream_validators(m)?;
        m.add_function(wrap_pyfunction!(custom_import_scalar_frames_v1, m)?)?;
        m.add_function(wrap_pyfunction!(custom_import_source_documents_v1, m)?)?;
        m.add_function(wrap_pyfunction!(custom_import_source_columns_v1, m)?)?;
        m.add_class::<SourceColumnsPlan>()?;
        m.add_function(wrap_pyfunction!(custom_import_source_columns_plan_v1, m)?)?;
        m.add_class::<DirectStageColumnsPlan>()?;
        m.add_function(wrap_pyfunction!(custom_import_direct_stage_plan_v1, m)?)?;
        m.add_function(wrap_pyfunction!(
            custom_import_finalize_direct_stage_copy_v1,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(custom_import_pack_hash_v1, m)?)?;
        m.add_class::<V2FamilyEncoderPlan>()?;
        m.add_function(wrap_pyfunction!(custom_import_v2_family_plan_v1, m)?)?;
        m.add_function(wrap_pyfunction!(
            custom_import_validate_source_payloads_v1,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(custom_import_graph_children_v1, m)?)?;
        m.add_function(wrap_pyfunction!(
            custom_import_graph_projection_columns_v1,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(
            custom_import_verified_scalar_frames_v1,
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

        include!("python_hospital_price_tests.rs");
        include!("python_registry_tests.rs");
        include!("python_provider_directory_proof_tests.rs");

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
            });
        }
    }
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
