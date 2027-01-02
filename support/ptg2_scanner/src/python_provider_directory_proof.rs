use crate::python_canonicalization::location_canon_pool;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};

const MAX_PROOF_PY_DEPTH: usize = 64;

fn py_to_proof_json_value(obj: &Bound<'_, PyAny>, depth: usize) -> Option<serde_json::Value> {
    if depth > MAX_PROOF_PY_DEPTH {
        return None;
    }
    if obj.is_none() {
        return Some(serde_json::Value::Null);
    }
    if obj.is_instance_of::<pyo3::types::PyBool>() {
        return obj.extract::<bool>().ok().map(serde_json::Value::Bool);
    }
    if obj.is_exact_instance_of::<pyo3::types::PyInt>() {
        if let Ok(signed) = obj.extract::<i64>() {
            return Some(serde_json::Value::Number(signed.into()));
        }
        if let Ok(unsigned) = obj.extract::<u64>() {
            return Some(serde_json::Value::Number(unsigned.into()));
        }
        return None;
    }
    if obj.is_exact_instance_of::<pyo3::types::PyString>() {
        return obj.extract::<String>().ok().map(serde_json::Value::String);
    }
    if obj.is_exact_instance_of::<PyList>() {
        let list = obj.cast::<PyList>().ok()?;
        let mut out = Vec::with_capacity(list.len());
        for item in list.iter() {
            out.push(py_to_proof_json_value(&item, depth + 1)?);
        }
        return Some(serde_json::Value::Array(out));
    }
    if obj.is_exact_instance_of::<PyDict>() {
        let dict = obj.cast::<PyDict>().ok()?;
        return py_dict_to_proof_map(dict, depth + 1).map(serde_json::Value::Object);
    }
    None
}

fn py_dict_to_proof_map(
    dict: &Bound<'_, PyDict>,
    depth: usize,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    if depth > MAX_PROOF_PY_DEPTH {
        return None;
    }
    let mut map = serde_json::Map::new();
    for (key, value) in dict.iter() {
        if !key.is_exact_instance_of::<pyo3::types::PyString>() {
            return None;
        }
        let key_str = key.extract::<String>().ok()?;
        let converted = py_to_proof_json_value(&value, depth + 1)?;
        map.insert(key_str, converted);
    }
    Some(map)
}

fn extract_proof_map_row(
    row: &Bound<'_, PyAny>,
) -> Option<crate::provider_directory_proof::ProofMapRow> {
    let dict = row.cast::<PyDict>().ok()?;
    let rt_obj = dict.get_item("resource_type").ok()??;
    let rid_obj = dict.get_item("resource_id").ok()??;
    let ph_obj = dict.get_item("payload_hash").ok()??;
    let payload_obj = dict.get_item("payload_json").ok()??;
    if !rt_obj.is_exact_instance_of::<pyo3::types::PyString>()
        || !rid_obj.is_exact_instance_of::<pyo3::types::PyString>()
        || !ph_obj.is_exact_instance_of::<pyo3::types::PyString>()
        || !payload_obj.is_instance_of::<PyDict>()
    {
        return None;
    }
    let payload_dict = payload_obj.cast::<PyDict>().ok()?;
    let payload = py_dict_to_proof_map(payload_dict, 0)?;
    Some(crate::provider_directory_proof::ProofMapRow {
        resource_type: rt_obj.extract::<String>().ok()?,
        resource_id: rid_obj.extract::<String>().ok()?,
        payload_hash: ph_obj.extract::<String>().ok()?,
        payload,
    })
}

fn proof_batch_result_to_py<'py>(
    py: Python<'py>,
    result: crate::provider_directory_proof::ProofBatchResult,
) -> PyResult<Bound<'py, pyo3::types::PyTuple>> {
    use crate::provider_directory_proof::ProofBatchResult;
    match result {
        ProofBatchResult::Complete(batch) => {
            let first = PyList::new(py, batch.first_identity.iter().map(String::as_str))?;
            let last = PyList::new(py, batch.last_identity.iter().map(String::as_str))?;
            pyo3::types::PyTuple::new(
                py,
                [
                    "complete".into_pyobject(py)?.into_any(),
                    PyBytes::new(py, &batch.uncompressed).into_any(),
                    batch.input_sha256.into_pyobject(py)?.into_any(),
                    batch.resource_count.into_pyobject(py)?.into_any(),
                    batch.resource_type.into_pyobject(py)?.into_any(),
                    first.into_any(),
                    last.into_any(),
                ],
            )
        }
        ProofBatchResult::Partial {
            encoded,
            fallback_indices,
        } => {
            let encoded_list = PyList::empty(py);
            for record in encoded {
                encoded_list.append((
                    record.index,
                    record.resource_type,
                    record.resource_id,
                    record.payload_hash,
                    PyBytes::new(py, &record.line),
                ))?;
            }
            pyo3::types::PyTuple::new(
                py,
                [
                    "partial".into_pyobject(py)?.into_any(),
                    encoded_list.into_any(),
                    fallback_indices.into_pyobject(py)?.into_any(),
                ],
            )
        }
        ProofBatchResult::Error(message) => pyo3::types::PyTuple::new(
            py,
            [
                "error".into_pyobject(py)?.into_any(),
                message.into_pyobject(py)?.into_any(),
            ],
        ),
    }
}

#[pyfunction]
pub(crate) fn provider_directory_proof_version() -> &'static str {
    crate::provider_directory_proof::CONTRACT
}

pub(crate) type ContentPageFamilyRun = (String, Py<PyBytes>, usize);

#[pyfunction]
pub(crate) fn verify_provider_directory_content_page_v1(
    py: Python<'_>,
    rows: Vec<(String, String, String, String, bool)>,
    resource_hash_contract: Option<&str>,
) -> PyResult<(Vec<ContentPageFamilyRun>, Vec<usize>)> {
    let pool = location_canon_pool()?;
    let verified = py.detach(|| {
        let native_rows: Vec<crate::provider_directory_proof::ContentPageRow> = rows
            .into_iter()
            .map(
                |(
                    resource_type,
                    resource_id,
                    payload_hash,
                    payload_json_text,
                    has_acquired_sha256,
                )| {
                    crate::provider_directory_proof::ContentPageRow {
                        resource_type,
                        resource_id,
                        payload_hash,
                        payload_json_text,
                        has_acquired_sha256,
                    }
                },
            )
            .collect();
        pool.install(|| {
            crate::provider_directory_proof::verify_content_page(
                &native_rows,
                resource_hash_contract,
            )
        })
    });
    let runs = verified
        .family_runs
        .into_iter()
        .map(|(rt, bytes, count)| (rt, PyBytes::new(py, &bytes).unbind(), count))
        .collect();
    Ok((runs, verified.fallback_indices))
}

#[pyfunction]
pub(crate) fn build_provider_directory_proof_records_from_text_v1<'py>(
    py: Python<'py>,
    rows: Vec<(String, String, String, String)>,
    resource_hash_contract: &str,
    semantic_projection_as_of: Option<&str>,
    strip_native_roles: bool,
    verify_non_semantic_hash: bool,
) -> PyResult<Bound<'py, pyo3::types::PyTuple>> {
    let pool = location_canon_pool()?;
    let result = py.detach(|| {
        let native_rows: Vec<crate::provider_directory_proof::ProofTextRow> = rows
            .into_iter()
            .map(
                |(resource_type, resource_id, payload_hash, payload_json_text)| {
                    crate::provider_directory_proof::ProofTextRow {
                        resource_type,
                        resource_id,
                        payload_hash,
                        payload_json_text,
                    }
                },
            )
            .collect();
        pool.install(|| {
            crate::provider_directory_proof::build_proof_records_from_text(
                &native_rows,
                resource_hash_contract,
                semantic_projection_as_of,
                strip_native_roles,
                verify_non_semantic_hash,
            )
        })
    });
    proof_batch_result_to_py(py, result)
}

#[pyfunction]
pub(crate) fn build_provider_directory_proof_records_v1<'py>(
    py: Python<'py>,
    rows: &Bound<'py, PyList>,
    resource_hash_contract: &str,
) -> PyResult<Bound<'py, pyo3::types::PyTuple>> {
    let pool = location_canon_pool()?;
    let extracted: Vec<Option<crate::provider_directory_proof::ProofMapRow>> =
        rows.iter().map(|row| extract_proof_map_row(&row)).collect();
    let result = py.detach(|| {
        pool.install(|| {
            crate::provider_directory_proof::build_proof_records_from_maps(
                extracted,
                resource_hash_contract,
            )
        })
    });
    proof_batch_result_to_py(py, result)
}

type CompactV2PyRow = (
    String,
    String,
    String,
    String,
    String,
    u16,
    Option<i32>,
    Option<i32>,
    Option<i32>,
);

type CompactV1PyRow = (
    String,
    String,
    String,
    String,
    String,
    u16,
    Option<Vec<String>>,
    Option<Vec<String>>,
    Option<Vec<Option<i32>>>,
);

#[pyclass(name = "CompactContentVerifier")]
pub(crate) struct PyCompactContentVerifier {
    inner: crate::provider_directory_compact_proof::CompactContentVerifier,
}

#[pymethods]
impl PyCompactContentVerifier {
    #[new]
    fn new() -> Self {
        Self {
            inner: crate::provider_directory_compact_proof::CompactContentVerifier::new(),
        }
    }

    fn add_tokens(&mut self, pairs: Vec<(i32, String)>) {
        self.inner.add_tokens(&pairs);
    }

    fn add_reference_sets(&mut self, pairs: Vec<(i32, Vec<Option<i32>>)>) -> usize {
        self.inner.add_reference_sets(&pairs)
    }

    fn get_set_token_ids(&self, set_id: i32) -> Option<Vec<i32>> {
        self.inner.get_set_token_ids(set_id)
    }

    fn has_sets(&self) -> bool {
        self.inner.has_sets()
    }

    fn token_count(&self) -> usize {
        self.inner.token_count()
    }

    fn set_count(&self) -> usize {
        self.inner.set_count()
    }

    fn verify_v2_page(
        &self,
        py: Python<'_>,
        entries: Vec<CompactV2PyRow>,
        resource_hash_contract: Option<&str>,
    ) -> PyResult<(Vec<ContentPageFamilyRun>, Vec<usize>)> {
        let pool = location_canon_pool()?;
        let verified = py.detach(|| {
            let native_entries: Vec<crate::provider_directory_compact_proof::CompactV2Row> =
                entries
                    .into_iter()
                    .map(|entry| {
                        let flags = entry.5;
                        crate::provider_directory_compact_proof::CompactV2Row {
                            resource_type: entry.0,
                            resource_id: entry.1,
                            payload_hash: entry.2,
                            payload_text: entry.3,
                            provenance_json: entry.4,
                            has_acquired_sha256: (flags & 1) != 0,
                            restore_resource_id: (flags & 2) != 0,
                            url_restore_mask: ((flags >> 2) & 3) as i16,
                            service_field_state: ((flags >> 4) & 3) as i16,
                            network_field_state: ((flags >> 6) & 3) as i16,
                            url_prefix_token_id: entry.6,
                            service_set_id: entry.7,
                            network_set_id: entry.8,
                        }
                    })
                    .collect();
            pool.install(|| {
                self.inner
                    .verify_v2_page(&native_entries, resource_hash_contract)
            })
        });
        let runs = verified
            .family_runs
            .into_iter()
            .map(|(rt, bytes, count)| (rt, PyBytes::new(py, &bytes).unbind(), count))
            .collect();
        Ok((runs, verified.fallback_indices))
    }

    fn verify_v1_page(
        &self,
        py: Python<'_>,
        entries: Vec<CompactV1PyRow>,
        resource_hash_contract: Option<&str>,
    ) -> PyResult<(Vec<ContentPageFamilyRun>, Vec<usize>)> {
        let pool = location_canon_pool()?;
        let verified = py.detach(|| {
            let native_entries: Vec<crate::provider_directory_compact_proof::CompactV1Row> =
                entries
                    .into_iter()
                    .map(|entry| {
                        let flags = entry.5;
                        crate::provider_directory_compact_proof::CompactV1Row {
                            resource_type: entry.0,
                            resource_id: entry.1,
                            payload_hash: entry.2,
                            payload_text: entry.3,
                            provenance_json: entry.4,
                            has_acquired_sha256: (flags & 1) != 0,
                            restore_resource_id: (flags & 2) != 0,
                            service_field_state: ((flags >> 4) & 3) as i16,
                            network_field_state: ((flags >> 6) & 3) as i16,
                            canonical_refs: entry.6,
                            fallback_refs: entry.7,
                            network_token_ids: entry.8,
                        }
                    })
                    .collect();
            pool.install(|| {
                self.inner
                    .verify_v1_page(&native_entries, resource_hash_contract)
            })
        });
        let runs = verified
            .family_runs
            .into_iter()
            .map(|(rt, bytes, count)| (rt, PyBytes::new(py, &bytes).unbind(), count))
            .collect();
        Ok((runs, verified.fallback_indices))
    }
}

pub(crate) fn register_provider_directory_proof(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(provider_directory_proof_version, m)?)?;
    m.add_function(wrap_pyfunction!(
        verify_provider_directory_content_page_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        build_provider_directory_proof_records_v1,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        build_provider_directory_proof_records_from_text_v1,
        m
    )?)?;
    m.add_class::<PyCompactContentVerifier>()?;
    Ok(())
}
