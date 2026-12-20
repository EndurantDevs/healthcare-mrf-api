type PySiteCollapseIdentityTuple = (
    usize,
    String,
    String,
    String,
    String,
    Vec<(String, String)>,
);

type PySiteCollapseMetricsTuple = (Option<i64>, bool, bool, u8, i64, i64, i64, i64, usize);

type PySiteCollapseRowTuple = (PySiteCollapseIdentityTuple, PySiteCollapseMetricsTuple);

type PySiteCollapseGroupTuple = (Vec<PySiteCollapseRowTuple>, Vec<PySiteCollapseRowTuple>);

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
fn address_site_collapse_version() -> &'static str {
    crate::address_site_collapse::ADDRESS_SITE_COLLAPSE_VERSION
}

#[pyfunction]
fn parse_unit_signature_v1(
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
fn plan_same_site_collapse_v1(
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
