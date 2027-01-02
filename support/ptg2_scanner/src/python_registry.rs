// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

#[pyfunction]
pub(crate) fn encode_network_membership_batch(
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
pub(crate) fn partition_network_membership_commands(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<(Py<PyBytes>, usize, Py<PyBytes>, usize)> {
    let batch = py
        .detach(|| crate::network_membership_codec::partition_network_membership_commands(input))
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
pub(crate) fn encode_cms_mlr_observations(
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

#[pyfunction]
pub(crate) fn encode_cms_planfinder_observations(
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
            serde_json::from_slice(edition_json)
                .map_err(|_| PyValueError::new_err("Plan Finder edition metadata is invalid"))?;
        let encoded =
            crate::cms_planfinder_registry::encode_cms_planfinder_observations(input, &edition)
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
pub(crate) fn validate_company_group_assertions(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<Py<PyBytes>> {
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
pub(crate) fn validate_company_network_assertions(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<Py<PyBytes>> {
    let encoded = py.detach(|| {
        let validated = crate::company_network_assertions::validate_company_network_assertions(
            input,
        )
        .map_err(|error| {
            PyValueError::new_err(
                serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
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
pub(crate) fn encode_network_source_binding_batch(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<(Py<PyBytes>, usize)> {
    let encoded = py.detach(|| {
        crate::network_source_binding_values::encode_network_source_binding_batch(input).map_err(
            |error| {
                PyValueError::new_err(
                    serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
                )
            },
        )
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
pub(crate) fn parse_registry_target_ledger(py: Python<'_>, input: &[u8]) -> PyResult<Py<PyBytes>> {
    let encoded = py.detach(|| {
        let ledger = crate::registry_target_ledger::parse_registry_target_ledger(input)
            .map_err(|error| PyValueError::new_err(error.code))?;
        serde_json::to_vec(&ledger)
            .map_err(|_| PyValueError::new_err("Registry target ledger encoding failed"))
    })?;
    Ok(PyBytes::new(py, &encoded).unbind())
}

#[pyfunction]
pub(crate) fn parse_registry_network_evidence(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<Py<PyBytes>> {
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
pub(crate) fn encode_registry_target_ledger_artifact(
    py: Python<'_>,
    input: &[u8],
    snapshot_id: &str,
) -> PyResult<(Py<PyBytes>, Py<PyBytes>)> {
    let (copy_bytes, descriptor_bytes) = py.detach(|| {
        crate::registry_target_ledger::encode_registry_target_ledger_artifact(input, snapshot_id)
            .map_err(|error| PyValueError::new_err(error.code))
    })?;
    Ok((
        PyBytes::new(py, &copy_bytes).unbind(),
        PyBytes::new(py, &descriptor_bytes).unbind(),
    ))
}

#[pyfunction]
pub(crate) fn encode_registry_business_target_ledger_artifact(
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
pub(crate) fn encode_registry_required_target_review_artifact(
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
pub(crate) fn validate_registry_required_target_ledger_artifact(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<Py<PyBytes>> {
    let descriptor = py.detach(|| {
        crate::registry_required_target_review::validate_registry_required_target_ledger_artifact(
            input,
        )
        .map_err(|error| PyValueError::new_err(error.code))
    })?;
    Ok(PyBytes::new(py, &descriptor).unbind())
}

#[pyfunction]
pub(crate) fn validate_registry_required_target_review_artifacts(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<Py<PyBytes>> {
    let descriptor = py.detach(|| {
        crate::registry_required_target_review::validate_registry_required_target_review_artifacts(
            input,
        )
        .map_err(|error| PyValueError::new_err(error.code))
    })?;
    Ok(PyBytes::new(py, &descriptor).unbind())
}

#[pyfunction]
pub(crate) fn extract_fhir_network_identity_batch(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<Py<PyBytes>> {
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
pub(crate) fn encode_fhir_network_identity_batch(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<(Py<PyBytes>, usize, usize, usize)> {
    let encoded = py.detach(|| {
        crate::fhir_network_identity::encode_fhir_network_identity_batch(input).map_err(|error| {
            PyValueError::new_err(
                serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
            )
        })
    })?;
    Ok((
        PyBytes::new(py, &encoded.copy_bytes).unbind(),
        encoded.row_count,
        encoded.input_count,
        encoded.duplicate_count,
    ))
}

#[pyfunction]
pub(crate) fn build_registry_network_coverage(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<Py<PyBytes>> {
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

#[pyfunction]
pub(crate) fn parse_naic_company_registry_member(
    py: Python<'_>,
    input: &[u8],
    edition_json: &[u8],
) -> PyResult<Py<PyBytes>> {
    if edition_json.len() > 65_536 {
        return Err(PyValueError::new_err(
            "Company listing edition metadata exceeds byte limit",
        ));
    }
    let encoded = py.detach(|| {
        let edition: crate::naic_company_registry::NaicEdition =
            serde_json::from_slice(edition_json).map_err(|_| {
                PyValueError::new_err("Company listing edition metadata is invalid")
            })?;
        let batch =
            crate::naic_company_registry::parse_naic_company_registry_member(input, &edition)
                .map_err(|error| {
                    PyValueError::new_err(
                        serde_json::to_string(&error).unwrap_or(error.code.to_string()),
                    )
                })?;
        let encoded = match serde_json::to_vec(&batch) {
            Ok(encoded) => encoded,
            Err(_) => return Err(PyValueError::new_err("Company listing encoding failed")),
        };
        if encoded.len() > 16 * 1024 * 1024 {
            return Err(PyValueError::new_err(
                "Company listing output exceeds byte limit",
            ));
        }
        Ok::<_, PyErr>(encoded)
    })?;
    Ok(PyBytes::new(py, &encoded).unbind())
}

#[pyfunction]
pub(crate) fn encode_naic_company_registry_observations(
    py: Python<'_>,
    input: &[u8],
    edition_json: &[u8],
) -> PyResult<(Py<PyBytes>, usize, Py<PyBytes>)> {
    if edition_json.len() > 65_536 {
        return Err(PyValueError::new_err(
            "Company listing edition metadata exceeds byte limit",
        ));
    }
    let (copy_bytes, row_count, metadata) = py.detach(|| {
        let edition: crate::naic_company_registry::NaicEdition =
            serde_json::from_slice(edition_json).map_err(|_| {
                PyValueError::new_err("Company listing edition metadata is invalid")
            })?;
        let encoded = crate::naic_company_registry::encode_naic_company_registry_observations(
            input, &edition,
        )
        .map_err(|error| {
            PyValueError::new_err(serde_json::to_string(&error).unwrap_or(error.code.to_string()))
        })?;
        let metadata = match serde_json::to_vec(&serde_json::json!({
            "edition": &encoded.batch.edition,
            "counts": &encoded.batch.counts,
            "conflicts": &encoded.batch.conflicts,
        })) {
            Ok(metadata) => metadata,
            Err(_) => return Err(PyValueError::new_err("Company listing encoding failed")),
        };
        if metadata.len() > 16 * 1024 * 1024 {
            return Err(PyValueError::new_err(
                "Company listing output exceeds byte limit",
            ));
        }
        Ok::<_, PyErr>((encoded.copy_bytes, encoded.row_count, metadata))
    })?;
    Ok((
        PyBytes::new(py, &copy_bytes).unbind(),
        row_count,
        PyBytes::new(py, &metadata).unbind(),
    ))
}

#[pyfunction]
pub(crate) fn classify_registry_assertions(
    py: Python<'_>,
    input: &[u8],
    policy: &str,
) -> PyResult<Py<PyBytes>> {
    use crate::registry_assertion_conflicts::ReviewPolicy;
    let policy = match policy {
        "group_inclusive" => ReviewPolicy::GroupInclusive,
        "network_half_open" => ReviewPolicy::NetworkHalfOpen,
        _ => return Err(PyValueError::new_err("registry_assertion_policy_invalid")),
    };
    let encoded = py.detach(|| {
        let batch =
            crate::registry_assertion_conflicts::classify_registry_assertions(input, policy)
                .map_err(|error| {
                    PyValueError::new_err(
                        serde_json::to_string(&error).unwrap_or(error.code.to_string()),
                    )
                })?;
        match serde_json::to_vec(&batch) {
            Ok(encoded) => Ok(encoded),
            Err(_) => Err(PyValueError::new_err("Assertion review encoding failed")),
        }
    })?;
    Ok(PyBytes::new(py, &encoded).unbind())
}

#[pyfunction]
pub(crate) fn validate_network_catalog_batch(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<Py<PyBytes>> {
    let encoded = py.detach(|| {
        let batch = crate::canonical_network_values::validate_network_catalog_batch(input)
            .map_err(|error| {
                PyValueError::new_err(
                    serde_json::to_string(&error).unwrap_or(error.code.to_string()),
                )
            })?;
        let encoded = match serde_json::to_vec(&batch) {
            Ok(encoded) => encoded,
            Err(_) => return Err(PyValueError::new_err("Network catalog encoding failed")),
        };
        if encoded.len() > 16 * 1024 * 1024 {
            return Err(PyValueError::new_err(
                "Network catalog output exceeds byte limit",
            ));
        }
        Ok::<_, PyErr>(encoded)
    })?;
    Ok(PyBytes::new(py, &encoded).unbind())
}
