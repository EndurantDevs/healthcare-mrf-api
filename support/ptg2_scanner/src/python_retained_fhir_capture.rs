// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use crate::python_canonicalization::location_canon_pool;
use crate::python_fhir_witness_page::{extract_witness_rows, ExtractWitnessRows};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

pub(crate) type RetainedCopyBuffers = Vec<(Py<PyBytes>, usize)>;
pub(crate) type RetainedCaptureOutput = (
    RetainedCopyBuffers,
    RetainedCopyBuffers,
    RetainedCopyBuffers,
    Py<PyBytes>,
    std::collections::BTreeMap<String, (Py<PyBytes>, usize)>,
    usize,
    Vec<usize>,
    usize,
);

fn retained_copy_buffers(
    py: Python<'_>,
    batches: Vec<crate::retained_fhir_capture::CopyBatch>,
) -> RetainedCopyBuffers {
    batches
        .into_iter()
        .map(|batch| (PyBytes::new(py, &batch.bytes).unbind(), batch.row_count))
        .collect()
}

fn finish_retained_output(
    py: Python<'_>,
    batch: crate::retained_fhir_capture::RetainedFhirCaptureBatch,
) -> RetainedCaptureOutput {
    let families = batch
        .families
        .into_iter()
        .map(|(kind, family)| {
            (
                kind,
                (PyBytes::new(py, &family.bytes).unbind(), family.row_count),
            )
        })
        .collect();
    (
        retained_copy_buffers(py, batch.binding_batches),
        retained_copy_buffers(py, batch.evidence_batches),
        retained_copy_buffers(py, batch.plan_batches),
        PyBytes::new(py, &batch.root_bytes).unbind(),
        families,
        batch.row_count,
        batch.fallback_rows,
        batch.owned_output_bytes,
    )
}

#[pyfunction]
pub(crate) fn encode_retained_fhir_capture_batch(
    py: Python<'_>,
    input: &[u8],
) -> PyResult<RetainedCaptureOutput> {
    let batch = py
        .detach(|| crate::retained_fhir_capture::encode_retained_fhir_capture_batch(input))
        .map_err(|error| {
            PyValueError::new_err(
                serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_owned()),
            )
        })?;
    Ok(finish_retained_output(py, batch))
}

pub(crate) type RetainedNativeInputRow = (
    pyo3::pybacked::PyBackedStr,
    pyo3::pybacked::PyBackedStr,
    pyo3::pybacked::PyBackedStr,
    pyo3::pybacked::PyBackedStr,
    Option<pyo3::pybacked::PyBackedStr>,
    Option<pyo3::pybacked::PyBackedStr>,
);

pub(crate) type RetainedNativeContext<'a> = (
    &'a str,
    &'a str,
    i64,
    &'a str,
    Option<u8>,
    Vec<String>,
    bool,
);

#[pyfunction]
pub(crate) fn encode_retained_fhir_capture_rows(
    py: Python<'_>,
    context: RetainedNativeContext<'_>,
    rows: Vec<RetainedNativeInputRow>,
) -> PyResult<RetainedCaptureOutput> {
    let (
        source_id,
        release_id,
        observed_at_pg_micros,
        hash_contract,
        completion_required_version,
        resource_types,
        derive,
    ) = context;
    let pool = location_canon_pool()?;
    let batch = py
        .detach(|| {
            pool.install(|| {
                let context = crate::retained_fhir_capture::NativeCaptureContext {
                    source_id,
                    release_id,
                    observed_at_pg_micros,
                    hash_contract,
                    completion_required_version,
                    resource_types: &resource_types,
                    derive,
                };
                let borrowed_rows: Vec<crate::retained_fhir_capture::NativeCaptureRow<'_>> = rows
                    .iter()
                    .map(|row| crate::retained_fhir_capture::NativeCaptureRow {
                        resource_type: &row.0,
                        resource_id: &row.1,
                        payload_hash: &row.2,
                        payload_json: &row.3,
                        acquired_resource_sha256: row.4.as_deref(),
                        site_id: row.5.as_deref(),
                    })
                    .collect();
                crate::retained_fhir_capture::encode_retained_fhir_capture_rows(
                    &context,
                    &borrowed_rows,
                )
            })
        })
        .map_err(|error| {
            PyValueError::new_err(
                serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_owned()),
            )
        })?;
    Ok(finish_retained_output(py, batch))
}

pub(crate) type FusedWitnessCaptureOutput = (String, String, RetainedCaptureOutput);

#[pyfunction]
pub(crate) fn validate_and_encode_retained_fhir_witness_page(
    py: Python<'_>,
    rows: &Bound<'_, PyAny>,
    context: RetainedNativeContext<'_>,
    dataset_id: &str,
    after: Option<(&str, &str)>,
    max_bytes: usize,
) -> PyResult<Option<FusedWitnessCaptureOutput>> {
    let extracted = match extract_witness_rows(py, rows)? {
        ExtractWitnessRows::Extracted(items) => items,
        ExtractWitnessRows::FallbackRequired => return Ok(None),
    };
    let (
        source_id,
        release_id,
        observed_at_pg_micros,
        hash_contract,
        completion_required_version,
        resource_types,
        derive,
    ) = context;
    let pool = location_canon_pool()?;
    let result = py.detach(|| {
        pool.install(|| {
            let witness_rows: Vec<crate::fhir_witness_page::WitnessPageRow<'_>> = extracted
                .iter()
                .map(|row| crate::fhir_witness_page::WitnessPageRow {
                    dataset_id: &row.0,
                    resource_type: &row.1,
                    resource_id: &row.2,
                    payload_hash: &row.3,
                    payload_json: &row.4,
                    acquired_resource_sha256: row.5.as_deref(),
                })
                .collect();
            let options = crate::fhir_witness_page::WitnessValidationOptions {
                dataset_id,
                allowed_kinds: None,
                after,
                check_marker: false,
                completion_v3: false,
                validate_ids: false,
                validate_hashes: false,
                max_bytes,
            };
            let summary = crate::fhir_witness_page::validate_witness_page(&witness_rows, &options)
                .map_err(|code| code.to_owned())?;
            let native_context = crate::retained_fhir_capture::NativeCaptureContext {
                source_id,
                release_id,
                observed_at_pg_micros,
                hash_contract,
                completion_required_version,
                resource_types: &resource_types,
                derive,
            };
            let native_rows: Vec<crate::retained_fhir_capture::NativeCaptureRow<'_>> = extracted
                .iter()
                .map(|row| crate::retained_fhir_capture::NativeCaptureRow {
                    resource_type: &row.1,
                    resource_id: &row.2,
                    payload_hash: &row.3,
                    payload_json: &row.4,
                    acquired_resource_sha256: row.5.as_deref(),
                    site_id: None,
                })
                .collect();
            let batch = crate::retained_fhir_capture::encode_retained_fhir_capture_rows(
                &native_context,
                &native_rows,
            )
            .map_err(|error| {
                serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_owned())
            })?;
            Ok::<_, String>((summary, batch))
        })
    });
    let (summary, batch) = result.map_err(PyValueError::new_err)?;
    Ok(Some((
        summary.last_type,
        summary.last_id,
        finish_retained_output(py, batch),
    )))
}
