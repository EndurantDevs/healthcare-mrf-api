use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyTuple};

pub(crate) type PySiteCollapseIdentityTuple =
    (usize, String, String, String, String, Vec<(String, String)>);

pub(crate) type PySiteCollapseMetricsTuple =
    (Option<i64>, bool, bool, u8, i64, i64, i64, i64, usize);

pub(crate) type PySiteCollapseRowTuple = (PySiteCollapseIdentityTuple, PySiteCollapseMetricsTuple);

pub(crate) type PySiteCollapseGroupTuple =
    (Vec<PySiteCollapseRowTuple>, Vec<PySiteCollapseRowTuple>);

fn row_from_py_tuple(
    (identity, metrics): PySiteCollapseRowTuple,
) -> PyResult<crate::address_site_collapse::SiteCollapseRowInput> {
    if metrics.3 > 2 {
        return Err(PyValueError::new_err(
            "site collapse status_rank must be 0, 1, or 2",
        ));
    }
    Ok(crate::address_site_collapse::SiteCollapseRowInput {
        row_index: identity.0,
        address_key: identity.1,
        site_key: identity.2,
        first_line: identity.3,
        second_line: identity.4,
        deduped_line_variants: identity.5,
        calibrated_score: metrics.0,
        is_calibrated: metrics.1,
        is_inferred: metrics.2,
        status_rank: metrics.3,
        distinct_variant_fhir_payers: metrics.4,
        srid_count: metrics.5,
        source_count: metrics.6,
        distinct_payer_count: metrics.7,
        formatted_address_len: metrics.8,
    })
}

#[pyfunction]
pub(crate) fn address_site_collapse_version() -> &'static str {
    crate::address_site_collapse::ADDRESS_SITE_COLLAPSE_VERSION
}

#[pyfunction]
pub(crate) fn parse_unit_signature_v1(
    py: Python<'_>,
    first_line: &str,
    second_line: &str,
) -> PyResult<Py<PyDict>> {
    let sig = py
        .detach(|| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                crate::address_site_collapse::parse_unit_signature(first_line, second_line)
            }))
        })
        .map_err(|_| PyRuntimeError::new_err("native parse_unit_signature_v1 panicked"))?;
    let dict = PyDict::new(py);
    dict.set_item("raw_unit", sig.raw_unit)?;
    dict.set_item("containers", sig.containers)?;
    dict.set_item("tenants", sig.tenants)?;
    dict.set_item("floors", sig.floors)?;
    dict.set_item("wings", sig.wings)?;
    dict.set_item("has_pmb", sig.has_pmb)?;
    dict.set_item("other_parts", sig.other_parts)?;
    dict.set_item("has_compound_sep", sig.has_compound_sep)?;
    dict.set_item("has_unparsed_multi_unit", sig.has_unparsed_multi_unit)?;
    dict.set_item("is_placeholder_unit", sig.is_placeholder_unit)?;
    dict.set_item("hygiene_penalty", sig.hygiene_penalty)?;
    dict.set_item("residue", sig.residue)?;
    dict.set_item("has_conflicting_residue", sig.has_conflicting_residue)?;
    dict.set_item("unparsed_tenants", sig.unparsed_tenants)?;
    Ok(dict.into())
}

#[pyfunction]
pub(crate) fn plan_same_site_collapse_v1(
    py: Python<'_>,
    site_groups: Vec<PySiteCollapseGroupTuple>,
    allow_specificity_fold: bool,
) -> PyResult<Vec<Vec<Vec<usize>>>> {
    let mut parsed_groups = Vec::with_capacity(site_groups.len());
    for (visible_tuples, extra_tuples) in site_groups {
        let mut visible_rows = Vec::with_capacity(visible_tuples.len());
        for tuple in visible_tuples {
            visible_rows.push(row_from_py_tuple(tuple)?);
        }
        let mut extra_ambiguity_rows = Vec::with_capacity(extra_tuples.len());
        for tuple in extra_tuples {
            extra_ambiguity_rows.push(row_from_py_tuple(tuple)?);
        }
        parsed_groups.push(crate::address_site_collapse::SiteCollapseGroupInput {
            visible_rows,
            extra_ambiguity_rows,
        });
    }
    py.detach(|| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::address_site_collapse::plan_same_site_collapse(
                &parsed_groups,
                allow_specificity_fold,
            )
        }))
    })
    .map_err(|_| PyRuntimeError::new_err("native plan_same_site_collapse_v1 panicked"))
}

#[pyfunction]
pub(crate) fn office_copy_planner_version() -> &'static str {
    crate::address_site_collapse::OFFICE_COPY_PLANNER_VERSION
}

fn fallback_row_to_py_entry(
    py: Python<'_>,
    row: &crate::address_site_collapse::SiteCollapseRowInput,
    entity_type: &str,
) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("address_key", &row.address_key)?;
    dict.set_item("premise_key", &row.site_key)?;
    dict.set_item("address_site_key", &row.site_key)?;
    dict.set_item("entity_type", entity_type)?;
    dict.set_item("first_line", &row.first_line)?;
    dict.set_item("second_line", &row.second_line)?;
    dict.set_item("formatted_address", "x".repeat(row.formatted_address_len))?;
    dict.set_item("address_score", row.calibrated_score)?;
    dict.set_item("confidence_score", row.calibrated_score)?;
    dict.set_item("_is_inferred_npi", row.is_inferred)?;
    dict.set_item("location_status", "unknown")?;
    dict.set_item(
        "distinct_fhir_payer_count",
        row.distinct_variant_fhir_payers,
    )?;
    dict.set_item("source_count", row.source_count)?;
    dict.set_item("distinct_payer_count", row.distinct_payer_count)?;
    if row.srid_count > 0 {
        let placeholders = vec![""; row.srid_count as usize];
        dict.set_item("source_record_ids", placeholders)?;
    }
    if !row.deduped_line_variants.is_empty() {
        let variants = PyTuple::new(
            py,
            row.deduped_line_variants
                .iter()
                .map(|(l1, l2)| (l1.as_str(), l2.as_str())),
        )?;
        dict.set_item("_deduped_line_variants", variants)?;
    }
    let entry = (
        row.row_index,
        dict.into_any().unbind(),
        row.address_key.as_str(),
        row.site_key.as_str(),
    )
        .into_pyobject(py)?;
    Ok(entry.into_any().unbind())
}

fn plan_fallback_sites_py(
    core: &mut crate::address_site_collapse::OfficeKeyCopyPlannerCore,
    py: Python<'_>,
    fallback_sites: Vec<crate::address_site_collapse::PreparedFallbackSite>,
    python_site_planner: Option<&Bound<'_, PyAny>>,
) -> PyResult<()> {
    if fallback_sites.is_empty() {
        return Ok(());
    }
    let Some(planner_fn) = python_site_planner else {
        core.mark_failed();
        return Err(PyValueError::new_err(
            "python_site_planner is required for fallback sites",
        ));
    };
    for site in fallback_sites {
        let mut vis_entries = Vec::with_capacity(site.group.visible_rows.len());
        for (row, entity_type) in site
            .group
            .visible_rows
            .iter()
            .zip(site.meta.visible_entity_types.iter())
        {
            match fallback_row_to_py_entry(py, row, entity_type) {
                Ok(entry) => vis_entries.push(entry),
                Err(err) => {
                    core.mark_failed();
                    return Err(err);
                }
            }
        }
        let mut amb_entries = Vec::with_capacity(site.group.extra_ambiguity_rows.len());
        for (row, entity_type) in site
            .group
            .extra_ambiguity_rows
            .iter()
            .zip(site.meta.extra_entity_types.iter())
        {
            match fallback_row_to_py_entry(py, row, entity_type) {
                Ok(entry) => amb_entries.push(entry),
                Err(err) => {
                    core.mark_failed();
                    return Err(err);
                }
            }
        }
        let kwargs = PyDict::new(py);
        if let Err(err) = kwargs
            .set_item("allow_specificity_fold", true)
            .and_then(|_| kwargs.set_item("extra_ambiguity_group", amb_entries))
        {
            core.mark_failed();
            return Err(err);
        }
        let clusters_obj = match planner_fn.call((vis_entries,), Some(&kwargs)) {
            Ok(obj) => obj,
            Err(err) => {
                core.mark_failed();
                return Err(err);
            }
        };
        let clusters: Vec<Vec<usize>> = match clusters_obj.extract() {
            Ok(val) => val,
            Err(err) => {
                core.mark_failed();
                return Err(err);
            }
        };
        core.append_planned_clusters(&site.meta, &clusters)
            .map_err(PyValueError::new_err)?;
    }
    Ok(())
}

#[pyclass]
pub(crate) struct OfficeKeyCopyPlanner {
    core: crate::address_site_collapse::OfficeKeyCopyPlannerCore,
}

#[pymethods]
impl OfficeKeyCopyPlanner {
    #[new]
    #[pyo3(signature = (backend_mode="auto", min_score=45))]
    fn new(backend_mode: &str, min_score: i32) -> PyResult<Self> {
        let mode = crate::address_site_collapse::PlannerBackendMode::parse(backend_mode)
            .map_err(PyValueError::new_err)?;
        Ok(Self {
            core: crate::address_site_collapse::OfficeKeyCopyPlannerCore::new(mode, min_score),
        })
    }

    fn feed_copy_bytes(&mut self, py: Python<'_>, chunk: &Bound<'_, PyAny>) -> PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |slice| self.core.feed_bytes(slice))
    }

    fn pending_fallback_count(&self) -> usize {
        self.core.pending_fallback_count()
    }

    fn take_output_bytes(&mut self, py: Python<'_>) -> PyResult<Py<PyBytes>> {
        let bytes = self
            .core
            .take_output_bytes()
            .map_err(PyValueError::new_err)?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    fn drain_fallback(
        &mut self,
        py: Python<'_>,
        python_site_planner: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyBytes>> {
        let fallback_sites = self
            .core
            .take_fallback_sites()
            .map_err(PyValueError::new_err)?;
        plan_fallback_sites_py(
            &mut self.core,
            py,
            fallback_sites,
            Some(python_site_planner),
        )?;
        let bytes = self
            .core
            .take_output_bytes()
            .map_err(PyValueError::new_err)?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    #[pyo3(signature = (python_site_planner=None))]
    fn finish(
        &mut self,
        py: Python<'_>,
        python_site_planner: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(Py<PyBytes>, usize, usize, usize, usize)> {
        let fallback_sites = py
            .detach(|| self.core.finalize_native_phase())
            .map_err(PyValueError::new_err)?;
        plan_fallback_sites_py(&mut self.core, py, fallback_sites, python_site_planner)?;
        let (copy_bytes, stats) = self.core.complete_output().map_err(PyValueError::new_err)?;
        Ok((
            PyBytes::new(py, &copy_bytes).unbind(),
            stats.input_rows,
            stats.candidate_site_count,
            stats.merged_cluster_count,
            stats.mapped_identity_count,
        ))
    }
}
