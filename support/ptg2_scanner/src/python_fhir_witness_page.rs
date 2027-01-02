// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use crate::python_canonicalization::location_canon_pool;
use pyo3::exceptions::PyValueError;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedStr as WitnessBackedStr;
use pyo3::types::{
    PyAnyMethods, PyBool, PyBytes, PyDict, PyDictMethods, PyInt, PySequence, PyString,
};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) type ExtractedWitnessRow = (
    WitnessBackedStr,
    WitnessBackedStr,
    WitnessBackedStr,
    WitnessBackedStr,
    WitnessBackedStr,
    Option<WitnessBackedStr>,
);

pub(crate) enum ExtractWitnessRows {
    Extracted(Vec<ExtractedWitnessRow>),
    FallbackRequired,
}

#[inline]
fn extract_exact_str_item(
    item: Bound<'_, PyAny>,
    err_code: &'static str,
) -> PyResult<WitnessBackedStr> {
    if !item.is_exact_instance_of::<PyString>() {
        return Err(PyValueError::new_err(err_code));
    }
    item.extract::<WitnessBackedStr>()
}

pub(crate) fn extract_witness_rows(
    py: Python<'_>,
    rows: &Bound<'_, PyAny>,
) -> PyResult<ExtractWitnessRows> {
    let sequence = rows
        .cast::<PySequence>()
        .map_err(|_| PyValueError::new_err("page_bounds"))?;
    let count = sequence.len()?;
    if count == 0 || count > crate::fhir_witness_page::MAX_WITNESS_ROWS {
        return Err(PyValueError::new_err("page_bounds"));
    }
    let key_dataset = intern!(py, "dataset_id");
    let key_type = intern!(py, "resource_type");
    let key_id = intern!(py, "resource_id");
    let key_hash = intern!(py, "payload_hash");
    let key_payload = intern!(py, "payload_json");
    let key_acquired = intern!(py, "acquired_resource_sha256");
    let mut extracted = Vec::with_capacity(count);
    for index in 0..count {
        let item = sequence.get_item(index)?;
        if !item.is_exact_instance_of::<PyDict>() {
            return Err(PyValueError::new_err("resource_shape"));
        }
        let dict = item.cast::<PyDict>()?;
        if dict.len() != 6 {
            return Err(PyValueError::new_err("resource_shape"));
        }
        let Some(dataset_item) = dict.get_item(key_dataset)? else {
            return Err(PyValueError::new_err("resource_shape"));
        };
        let Some(type_item) = dict.get_item(key_type)? else {
            return Err(PyValueError::new_err("resource_shape"));
        };
        let Some(id_item) = dict.get_item(key_id)? else {
            return Err(PyValueError::new_err("resource_shape"));
        };
        let Some(hash_item) = dict.get_item(key_hash)? else {
            return Err(PyValueError::new_err("resource_shape"));
        };
        let Some(payload_item) = dict.get_item(key_payload)? else {
            return Err(PyValueError::new_err("resource_shape"));
        };
        let Some(acquired_item) = dict.get_item(key_acquired)? else {
            return Err(PyValueError::new_err("resource_shape"));
        };
        if !payload_item.is_exact_instance_of::<PyString>() {
            return Ok(ExtractWitnessRows::FallbackRequired);
        }
        let dataset_id = extract_exact_str_item(dataset_item, "resource_scope")?;
        let acquired = if acquired_item.is_none() {
            None
        } else if acquired_item.is_exact_instance_of::<PyString>() {
            Some(acquired_item.extract::<WitnessBackedStr>()?)
        } else {
            return Err(PyValueError::new_err("resource_scope"));
        };
        let resource_type = extract_exact_str_item(type_item, "resource_identity")?;
        let resource_id = extract_exact_str_item(id_item, "resource_identity")?;
        let payload_hash = extract_exact_str_item(hash_item, "resource_hash")?;
        let payload_json = payload_item.extract::<WitnessBackedStr>()?;
        extracted.push((
            dataset_id,
            resource_type,
            resource_id,
            payload_hash,
            payload_json,
            acquired,
        ));
    }
    Ok(ExtractWitnessRows::Extracted(extracted))
}

pub(crate) type ValidatedWitnessResult = (String, String, BTreeMap<String, usize>);
pub(crate) type PreparedTypedPageResult = (String, usize, String, String, BTreeMap<String, usize>);
pub(crate) type PreparedTypedCopyResult =
    (Py<PyBytes>, usize, String, String, BTreeMap<String, usize>);

#[derive(FromPyObject)]
pub(crate) enum TypedCopyFlags {
    CompletionOnly(bool),
    WithPrimaryOrgFallback(bool, bool),
    WithRoleNpiPolicy(bool, bool, bool),
}

#[pyfunction]
pub(crate) fn validate_fhir_witness_page(
    py: Python<'_>,
    rows: &Bound<'_, PyAny>,
    dataset_id: &str,
    allowed_kinds: Option<Vec<String>>,
    after: Option<(&str, &str)>,
    flags: (bool, bool, bool, bool),
    max_bytes: usize,
) -> PyResult<Option<ValidatedWitnessResult>> {
    let extracted = match extract_witness_rows(py, rows)? {
        ExtractWitnessRows::Extracted(items) => items,
        ExtractWitnessRows::FallbackRequired => return Ok(None),
    };
    let allowed_set = allowed_kinds.map(|items| items.into_iter().collect::<BTreeSet<_>>());
    let (check_marker, completion_v3, validate_ids, validate_hashes) = flags;
    let pool = location_canon_pool()?;
    let summary = py
        .detach(|| {
            pool.install(|| {
                let borrowed: Vec<crate::fhir_witness_page::WitnessPageRow<'_>> = extracted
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
                    allowed_kinds: allowed_set.as_ref(),
                    after,
                    check_marker,
                    completion_v3,
                    validate_ids,
                    validate_hashes,
                    max_bytes,
                };
                crate::fhir_witness_page::validate_witness_page(&borrowed, &options)
            })
        })
        .map_err(PyValueError::new_err)?;
    Ok(Some((summary.last_type, summary.last_id, summary.counts)))
}

#[pyfunction]
pub(crate) fn prepare_typed_fhir_page(
    py: Python<'_>,
    rows: &Bound<'_, PyAny>,
    scope: (&str, &str),
    kinds: (Vec<String>, Vec<String>),
    after: Option<(&str, &str)>,
    completion_v3: bool,
    max_bytes: usize,
) -> PyResult<Option<PreparedTypedPageResult>> {
    let extracted = match extract_witness_rows(py, rows)? {
        ExtractWitnessRows::Extracted(items) => items,
        ExtractWitnessRows::FallbackRequired => return Ok(None),
    };
    let (dataset_id, source_id) = scope;
    let (allowed_kinds, project_kinds) = kinds;
    let allowed_set: BTreeSet<String> = allowed_kinds.into_iter().collect();
    let project_set: BTreeSet<String> = project_kinds.into_iter().collect();
    let (json_text, projected_count, summary) = py
        .detach(|| {
            let borrowed: Vec<crate::fhir_witness_page::WitnessPageRow<'_>> = extracted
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
                allowed_kinds: Some(&allowed_set),
                after,
                check_marker: true,
                completion_v3,
                validate_ids: true,
                validate_hashes: true,
                max_bytes,
            };
            crate::fhir_witness_page::prepare_typed_page_json(
                &borrowed,
                &options,
                source_id,
                &project_set,
            )
        })
        .map_err(PyValueError::new_err)?;
    Ok(Some((
        json_text,
        projected_count,
        summary.last_type,
        summary.last_id,
        summary.counts,
    )))
}

#[pyfunction]
pub(crate) fn prepare_typed_fhir_copy_page(
    py: Python<'_>,
    rows: &Bound<'_, PyAny>,
    scope: (&str, &str),
    kinds: (Vec<String>, Vec<String>),
    after: Option<(&str, &str)>,
    flags: TypedCopyFlags,
    max_bytes: usize,
) -> PyResult<Option<PreparedTypedCopyResult>> {
    let (completion_v3, affiliation_primary_org_fallback, role_npi_policy) = match flags {
        TypedCopyFlags::CompletionOnly(completion) => (completion, false, false),
        TypedCopyFlags::WithPrimaryOrgFallback(completion, fallback) => {
            (completion, fallback, false)
        }
        TypedCopyFlags::WithRoleNpiPolicy(completion, fallback, role_npi) => {
            (completion, fallback, role_npi)
        }
    };
    let extracted = match extract_witness_rows(py, rows)? {
        ExtractWitnessRows::Extracted(items) => items,
        ExtractWitnessRows::FallbackRequired => return Ok(None),
    };
    let (dataset_id, source_id) = scope;
    let (allowed_kinds, project_kinds) = kinds;
    let allowed_set: BTreeSet<String> = allowed_kinds.into_iter().collect();
    let project_set: BTreeSet<String> = project_kinds.into_iter().collect();
    let pool = location_canon_pool()?;
    let prepared = py
        .detach(|| {
            pool.install(|| {
                let borrowed: Vec<crate::fhir_witness_page::WitnessPageRow<'_>> = extracted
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
                    allowed_kinds: Some(&allowed_set),
                    after,
                    check_marker: true,
                    completion_v3,
                    validate_ids: true,
                    validate_hashes: true,
                    max_bytes,
                };
                crate::fhir_typed_copy::prepare_typed_page_copy_with_policy(
                    &borrowed,
                    &options,
                    source_id,
                    &project_set,
                    crate::fhir_typed_copy::TypedCellPolicy {
                        affiliation_primary_org_fallback,
                        role_npi_policy,
                    },
                )
            })
        })
        .map_err(PyValueError::new_err)?;
    let Some((copy_bytes, projected_count, summary)) = prepared else {
        return Ok(None);
    };
    Ok(Some((
        PyBytes::new(py, &copy_bytes).unbind(),
        projected_count,
        summary.last_type,
        summary.last_id,
        summary.counts,
    )))
}

#[pyfunction]
pub(crate) fn prepare_typed_plan_tier_copy(
    py: Python<'_>,
    rows: &Bound<'_, PyAny>,
    scope: (&str, &str),
    kinds: (Vec<String>, Vec<String>),
    after: Option<(&str, &str)>,
    limits: (bool, usize),
    selector_cache: &crate::fhir_plan_tier_copy::PlanTierSelectorCache,
) -> PyResult<Option<PreparedTypedCopyResult>> {
    let extracted = match extract_witness_rows(py, rows)? {
        ExtractWitnessRows::Extracted(items) => items,
        ExtractWitnessRows::FallbackRequired => return Ok(None),
    };
    let (dataset_id, source_id) = scope;
    let (allowed_kinds, project_kinds) = kinds;
    let (completion_v3, max_bytes) = limits;
    let allowed_set: BTreeSet<String> = allowed_kinds.into_iter().collect();
    let project_set: BTreeSet<String> = project_kinds.into_iter().collect();
    let pool = location_canon_pool()?;
    let prepared = py
        .detach(|| {
            pool.install(|| {
                let borrowed: Vec<crate::fhir_witness_page::WitnessPageRow<'_>> = extracted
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
                    allowed_kinds: Some(&allowed_set),
                    after,
                    check_marker: true,
                    completion_v3,
                    validate_ids: true,
                    validate_hashes: true,
                    max_bytes,
                };
                crate::fhir_plan_tier_copy::prepare_typed_plan_tier_page_copy(
                    &borrowed,
                    &options,
                    source_id,
                    &project_set,
                    selector_cache,
                )
            })
        })
        .map_err(PyValueError::new_err)?;
    let Some((copy_bytes, projected_count, summary)) = prepared else {
        return Ok(None);
    };
    Ok(Some((
        PyBytes::new(py, &copy_bytes).unbind(),
        projected_count,
        summary.last_type,
        summary.last_id,
        summary.counts,
    )))
}

pub(crate) type FoldedRootsOutput = (Py<PyBytes>, BTreeMap<String, (Py<PyBytes>, usize)>);

#[pyfunction]
pub(crate) fn fold_stored_resource_roots_page(
    py: Python<'_>,
    rows: &Bound<'_, PyAny>,
    allowed_kinds: Vec<String>,
) -> PyResult<FoldedRootsOutput> {
    let sequence = rows
        .cast::<PySequence>()
        .map_err(|_| PyValueError::new_err("membership_page_bounds"))?;
    let count = sequence.len()?;
    if count > crate::fhir_witness_page::MAX_WITNESS_ROWS {
        return Err(PyValueError::new_err("membership_page_bounds"));
    }
    let key_type = intern!(py, "resource_type");
    let key_id = intern!(py, "resource_id");
    let key_hash = intern!(py, "payload_hash");
    let mut extracted: Vec<(WitnessBackedStr, WitnessBackedStr, WitnessBackedStr)> =
        Vec::with_capacity(count);
    for index in 0..count {
        let item = sequence.get_item(index)?;
        let kind_obj = item
            .get_item(key_type)
            .map_err(|_| PyValueError::new_err("membership_row_changed"))?;
        let id_obj = item
            .get_item(key_id)
            .map_err(|_| PyValueError::new_err("membership_row_changed"))?;
        let hash_obj = item
            .get_item(key_hash)
            .map_err(|_| PyValueError::new_err("membership_row_changed"))?;
        if !kind_obj.is_exact_instance_of::<PyString>()
            || !id_obj.is_exact_instance_of::<PyString>()
            || !hash_obj.is_exact_instance_of::<PyString>()
        {
            return Err(PyValueError::new_err("membership_row_changed"));
        }
        extracted.push((kind_obj.extract()?, id_obj.extract()?, hash_obj.extract()?));
    }
    let allowed_set: BTreeSet<String> = allowed_kinds.into_iter().collect();
    let (root_bytes, families) = py
        .detach(|| {
            let borrowed: Vec<(&str, &str, &str)> = extracted
                .iter()
                .map(|(kind, id, hash)| (&**kind, &**id, &**hash))
                .collect();
            crate::fhir_witness_page::fold_stored_resource_roots_page(&borrowed, &allowed_set)
        })
        .map_err(PyValueError::new_err)?;
    let py_families = families
        .into_iter()
        .map(|(kind, (bytes, row_count))| (kind, (PyBytes::new(py, &bytes).unbind(), row_count)))
        .collect();
    Ok((PyBytes::new(py, &root_bytes).unbind(), py_families))
}

/// Measure exact `len(json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode()) <= max_bytes`
/// for flat scalar dicts without allocating a serialized JSON string.
/// Returns `None` when a nested or non-scalar value requires Python's JSON encoder.
#[pyfunction]
pub(crate) fn compact_json_utf8_len_fits(
    rows: &Bound<'_, PyAny>,
    max_bytes: usize,
) -> PyResult<Option<bool>> {
    let Ok(sequence) = rows.cast::<PySequence>() else {
        return Ok(None);
    };
    let count = sequence.len()?;
    let mut total: usize = 2 + count.saturating_sub(1);
    if total > max_bytes {
        return Ok(Some(false));
    }
    let mut itoa_buf = itoa::Buffer::new();
    for index in 0..count {
        let item = sequence.get_item(index)?;
        if !item.is_exact_instance_of::<PyDict>() {
            return Ok(None);
        }
        let dict = item.cast::<PyDict>()?;
        let entries = dict.len();
        total = total.saturating_add(2 + entries.saturating_sub(1) + entries);
        if total > max_bytes {
            return Ok(Some(false));
        }
        for (key, value) in dict.iter() {
            if !key.is_exact_instance_of::<PyString>() {
                return Ok(None);
            }
            let key_str = key.extract::<WitnessBackedStr>()?;
            total = total.saturating_add(crate::fhir_witness_page::json_str_utf8_len(&key_str));
            let value_len = if value.is_none() {
                4
            } else if value.is_exact_instance_of::<PyString>() {
                let text = value.extract::<WitnessBackedStr>()?;
                crate::fhir_witness_page::json_str_utf8_len(&text)
            } else if value.is_exact_instance_of::<PyBool>() {
                if value.extract::<bool>()? {
                    4
                } else {
                    5
                }
            } else if value.is_exact_instance_of::<PyInt>() {
                match value.extract::<i64>() {
                    Ok(number) => itoa_buf.format(number).len(),
                    Err(_) => return Ok(None),
                }
            } else {
                return Ok(None);
            };
            total = total.saturating_add(value_len);
            if total > max_bytes {
                return Ok(Some(false));
            }
        }
    }
    Ok(Some(true))
}

fn compact_feed_status_str(status: crate::fhir_typed_mapping::FeedPageStatus) -> &'static str {
    match status {
        crate::fhir_typed_mapping::FeedPageStatus::Accepted { .. } => "accepted",
        crate::fhir_typed_mapping::FeedPageStatus::PlanCacheMiss => "plan_cache_miss",
        crate::fhir_typed_mapping::FeedPageStatus::Fallback => "fallback",
    }
}

#[pymethods]
impl crate::fhir_typed_mapping::StreamingTypedHyperedgeCapture {
    #[new]
    #[pyo3(signature = (dataset_id, source_id, source_uri_base, as_of_iso, expected_counts, flags, max_page_bytes))]
    fn py_new(
        dataset_id: String,
        source_id: String,
        source_uri_base: String,
        as_of_iso: &str,
        expected_counts: BTreeMap<String, usize>,
        flags: (bool, bool, bool, bool),
        max_page_bytes: usize,
    ) -> PyResult<Self> {
        let (completion_v3, plan_tiers, affiliation_primary_org_fallback, role_npi_policy) = flags;
        Self::new_inner(crate::fhir_typed_mapping::StreamingCaptureConfig {
            dataset_id,
            source_id,
            source_uri_base,
            as_of_iso: as_of_iso.to_owned(),
            expected_counts,
            completion_v3,
            plan_tiers,
            cell_policy: crate::fhir_typed_copy::TypedCellPolicy {
                affiliation_primary_org_fallback,
                role_npi_policy,
            },
            max_page_bytes,
        })
        .map_err(PyValueError::new_err)
    }

    #[pyo3(signature = (rows, plan_cache=None))]
    fn feed_witness_page(
        &mut self,
        py: Python<'_>,
        rows: &Bound<'_, PyAny>,
        plan_cache: Option<&crate::fhir_plan_tier_copy::PlanTierSelectorCache>,
    ) -> PyResult<(&'static str, bool)> {
        let extracted = match extract_witness_rows(py, rows)? {
            ExtractWitnessRows::Extracted(items) => items,
            ExtractWitnessRows::FallbackRequired => return Ok(("fallback", false)),
        };
        let pool = location_canon_pool()?;
        let status = py
            .detach(|| {
                pool.install(|| {
                    let borrowed: Vec<crate::fhir_witness_page::WitnessPageRow<'_>> = extracted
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
                    self.feed_witness_rows(&borrowed, plan_cache)
                })
            })
            .map_err(PyValueError::new_err)?;
        match status {
            crate::fhir_typed_mapping::FeedPageStatus::Accepted { has_insurance_plan } => {
                Ok(("accepted", has_insurance_plan))
            }
            crate::fhir_typed_mapping::FeedPageStatus::PlanCacheMiss => {
                Ok(("plan_cache_miss", false))
            }
            crate::fhir_typed_mapping::FeedPageStatus::Fallback => Ok(("fallback", false)),
        }
    }

    fn load_compact_v2_network_refs(
        &mut self,
        py: Python<'_>,
        sets: Vec<(i32, Vec<i32>)>,
        tokens: Vec<(i32, String)>,
    ) -> PyResult<()> {
        py.detach(|| self.load_compact_v2_network_refs_inner(sets, tokens))
            .map_err(PyValueError::new_err)
    }

    fn feed_compact_v2_network_tokens_copy_chunk(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            self.feed_compact_v2_network_tokens_copy_chunk_inner(bytes)
        })
    }

    fn feed_compact_v2_network_sets_copy_chunk(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            self.feed_compact_v2_network_sets_copy_chunk_inner(bytes)
        })
    }

    fn finish_compact_v2_network_refs(&mut self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.finish_compact_v2_network_refs_inner())
            .map_err(PyValueError::new_err)
    }

    fn record_compact_v2_non_projected_counts(
        &mut self,
        counts: BTreeMap<String, usize>,
    ) -> PyResult<()> {
        self.record_compact_v2_non_projected_counts_inner(counts)
            .map_err(PyValueError::new_err)
    }

    fn feed_compact_v2_entity_copy_chunk(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<&'static str> {
        let pool = location_canon_pool()?;
        let status = crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            pool.install(|| self.feed_compact_v2_entity_copy_chunk_inner(bytes))
        })?;
        Ok(compact_feed_status_str(status))
    }

    fn finish_compact_v2_entities(&mut self, py: Python<'_>) -> PyResult<()> {
        let pool = location_canon_pool()?;
        py.detach(|| pool.install(|| self.finish_compact_v2_entities_inner()))
            .map_err(PyValueError::new_err)
    }

    fn feed_compact_v2_role_copy_chunk(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<&'static str> {
        let pool = location_canon_pool()?;
        let status = crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            pool.install(|| self.feed_compact_v2_role_copy_chunk_inner(bytes))
        })?;
        Ok(compact_feed_status_str(status))
    }

    fn finish_compact_v2_roles(&mut self, py: Python<'_>) -> PyResult<()> {
        let pool = location_canon_pool()?;
        py.detach(|| pool.install(|| self.finish_compact_v2_roles_inner()))
            .map_err(PyValueError::new_err)
    }

    fn finalize(&mut self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let pool = location_canon_pool()?;
        let counts = py
            .detach(|| pool.install(|| self.finalize_inner()))
            .map_err(PyValueError::new_err)?;
        let out = PyDict::new(py);
        out.set_item("source_rows", counts.source_rows)?;
        out.set_item("projected_rows", counts.projected_rows)?;
        out.set_item("pair_rows", counts.pair_rows)?;
        out.set_item("reference_rows", counts.reference_rows)?;
        out.set_item("provider_only_roles", counts.provider_only_roles)?;
        Ok(out.unbind())
    }

    fn next_table_batch_copy_bytes(
        &mut self,
        py: Python<'_>,
        table_kind: &str,
        max_rows: usize,
    ) -> PyResult<(Py<PyBytes>, usize)> {
        let (bytes, count) = py
            .detach(|| self.next_table_batch_bytes(table_kind, max_rows))
            .map_err(PyValueError::new_err)?;
        Ok((PyBytes::new(py, &bytes).unbind(), count))
    }
}
