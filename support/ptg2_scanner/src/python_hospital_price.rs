use crate::hospital_price_block::{decode_fact_block, HOSPITAL_PRICE_FACT_BLOCK_MAX_ROWS};
use crate::hospital_price_selector_block::{
    decode_selector_page, selector_key_sha256, HospitalPriceSelectorKey,
};
use crate::hospital_price_service_block::decode_service_block;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use pyo3::BoundObject;
use std::convert::Infallible;

const HOSPITAL_PRICE_PUBLIC_SELECTOR_MAX_REFS: usize = 10_001;

pub(crate) fn hospital_price_py_value<'py, T>(py: Python<'py>, value: T) -> Bound<'py, PyAny>
where
    T: IntoPyObject<'py, Error = Infallible>,
{
    match value.into_pyobject(py) {
        Ok(value) => value.into_any().into_bound(),
        Err(error) => match error {},
    }
}

pub(crate) fn hospital_price_dict<'py>(
    py: Python<'py>,
    fields: &[(&str, Bound<'py, PyAny>)],
) -> PyResult<Bound<'py, PyDict>> {
    let payload = PyDict::new(py);
    for (name, value) in fields {
        payload.set_item(name, value)?;
    }
    Ok(payload)
}

pub(crate) fn hospital_price_dict_list<'py>(
    py: Python<'py>,
    payloads: &mut dyn Iterator<Item = PyResult<Bound<'py, PyDict>>>,
) -> PyResult<Bound<'py, PyList>> {
    let payloads = payloads.collect::<PyResult<Vec<_>>>()?;
    PyList::new(py, payloads)
}

fn hospital_price_selector_key(
    kind: &str,
    first: &str,
    second: Option<&str>,
) -> PyResult<HospitalPriceSelectorKey> {
    match kind {
        "code" => Ok(HospitalPriceSelectorKey::Code {
            code_type: first.to_owned(),
            code: second
                .ok_or_else(|| PyValueError::new_err("code is required"))?
                .to_owned(),
        }),
        "payer_plan" => Ok(HospitalPriceSelectorKey::PayerPlan {
            payer_name: first.to_owned(),
            plan_name: second.map(str::to_owned),
        }),
        _ => Err(PyValueError::new_err(
            "hospital price selector kind is invalid",
        )),
    }
}

#[pyfunction]
#[pyo3(signature = (kind, first, second))]
pub(crate) fn hospital_price_selector_sha256<'py>(
    py: Python<'py>,
    kind: &str,
    first: &str,
    second: Option<&str>,
) -> PyResult<Bound<'py, PyBytes>> {
    let key = hospital_price_selector_key(kind, first, second)?;
    Ok(PyBytes::new(py, &selector_key_sha256(&key)))
}

#[pyfunction]
#[pyo3(signature = (payload, kind, first, second, ranges, max_refs))]
pub(crate) fn hospital_price_decode_selector_page<'py>(
    py: Python<'py>,
    payload: &Bound<'py, PyBytes>,
    kind: &str,
    first: &str,
    second: Option<&str>,
    ranges: Vec<(u64, u64)>,
    max_refs: usize,
) -> PyResult<Bound<'py, PyDict>> {
    let key = hospital_price_selector_key(kind, first, second)?;
    if ranges.is_empty()
        || max_refs == 0
        || max_refs > HOSPITAL_PRICE_PUBLIC_SELECTOR_MAX_REFS
        || ranges
            .iter()
            .any(|(range_start, range_end)| range_start >= range_end)
        || ranges.windows(2).any(|pair| pair[0].1 > pair[1].0)
    {
        return Err(PyValueError::new_err(
            "hospital price selector ranges are invalid",
        ));
    }
    let payload_bytes = payload.as_bytes();
    let (
        page_index,
        page_count,
        row_count,
        page_ref_count,
        found,
        ref_count,
        first_ref,
        refs,
        truncated,
    ) = py
        .detach(|| {
            let page = decode_selector_page(payload_bytes)?;
            let page_refs = page.exact_refs(&key);
            let mut selected = Vec::with_capacity(
                page_refs.map_or(0, |references| max_refs.min(references.len())),
            );
            let mut is_truncated = false;
            if let Some(page_refs) = page_refs {
                'ranges: for (range_start, range_end) in ranges {
                    let start = page_refs.partition_point(|reference| *reference < range_start);
                    let end = page_refs.partition_point(|reference| *reference < range_end);
                    for reference in &page_refs[start..end] {
                        if selected.len() == max_refs {
                            is_truncated = true;
                            break 'ranges;
                        }
                        selected.push(*reference);
                    }
                }
            }
            Ok::<_, String>((
                page.page_index,
                page.page_count,
                page.row_count(),
                page.ref_count(),
                page_refs.is_some(),
                page_refs.map_or(0, |references| references.len()),
                page_refs.and_then(|references| references.first().copied()),
                selected,
                is_truncated,
            ))
        })
        .map_err(PyValueError::new_err)?;
    let refs = PyList::new(py, refs)?;
    hospital_price_dict(
        py,
        &[
            ("page_index", hospital_price_py_value(py, page_index)),
            ("page_count", hospital_price_py_value(py, page_count)),
            ("row_count", hospital_price_py_value(py, row_count)),
            (
                "page_ref_count",
                hospital_price_py_value(py, page_ref_count),
            ),
            ("found", hospital_price_py_value(py, found)),
            ("ref_count", hospital_price_py_value(py, ref_count)),
            ("first_ref", hospital_price_py_value(py, first_ref)),
            ("refs", refs.into_any()),
            ("truncated", hospital_price_py_value(py, truncated)),
        ],
    )
}

#[pyfunction]
pub(crate) fn hospital_price_decode_payer_plan_keys<'py>(
    py: Python<'py>,
    payload: &Bound<'py, PyBytes>,
) -> PyResult<Bound<'py, PyDict>> {
    let payload_bytes = payload.as_bytes();
    let mut page = py
        .detach(|| decode_selector_page(payload_bytes))
        .map_err(PyValueError::new_err)?;
    if page.kind != crate::hospital_price_selector_block::HospitalPriceSelectorKind::PayerPlanToFact
        || page.page_index != 0
    {
        return Err(PyValueError::new_err(
            "hospital payer-plan dictionary page is invalid",
        ));
    }
    page.entries
        .sort_unstable_by_key(|entry| selector_key_sha256(&entry.key));
    let mut payloads = page.entries.iter().map(|entry| {
        let HospitalPriceSelectorKey::PayerPlan {
            payer_name,
            plan_name,
        } = &entry.key
        else {
            return Err(PyValueError::new_err(
                "hospital payer-plan dictionary key is invalid",
            ));
        };
        hospital_price_dict(
            py,
            &[
                (
                    "payer_name",
                    hospital_price_py_value(py, payer_name.as_str()),
                ),
                (
                    "plan_name",
                    hospital_price_py_value(py, plan_name.as_deref()),
                ),
                (
                    "key_sha256",
                    PyBytes::new(py, &selector_key_sha256(&entry.key)).into_any(),
                ),
            ],
        )
    });
    let items = hospital_price_dict_list(py, &mut payloads)?;
    hospital_price_dict(
        py,
        &[
            ("page_index", hospital_price_py_value(py, page.page_index)),
            ("page_count", hospital_price_py_value(py, page.page_count)),
            ("items", items.into_any()),
        ],
    )
}

fn hospital_price_code_payload<'py>(
    py: Python<'py>,
    code: &crate::hospital_price_service_block::HospitalPriceServiceCode,
) -> PyResult<Bound<'py, PyDict>> {
    hospital_price_dict(
        py,
        &[
            (
                "code_type",
                hospital_price_py_value(py, code.code_type.as_str()),
            ),
            ("code", hospital_price_py_value(py, code.code.as_str())),
        ],
    )
}

fn hospital_price_charge_payload<'py>(
    py: Python<'py>,
    charge: &crate::hospital_price_service_block::HospitalPriceChargeRow,
) -> PyResult<Bound<'py, PyDict>> {
    let modifier_codes = PyList::new(py, &charge.modifier_codes)?;
    hospital_price_dict(
        py,
        &[
            ("charge_key", hospital_price_py_value(py, charge.charge_key)),
            (
                "charge_ordinal",
                hospital_price_py_value(py, charge.charge_ordinal),
            ),
            (
                "setting",
                hospital_price_py_value(py, charge.setting.as_str()),
            ),
            (
                "billing_class",
                hospital_price_py_value(py, charge.billing_class.as_deref()),
            ),
            ("modifier_codes", modifier_codes.into_any()),
            (
                "gross_charge",
                hospital_price_py_value(py, charge.gross_charge.as_deref()),
            ),
            (
                "discounted_cash",
                hospital_price_py_value(py, charge.discounted_cash.as_deref()),
            ),
            (
                "minimum",
                hospital_price_py_value(py, charge.minimum.as_deref()),
            ),
            (
                "maximum",
                hospital_price_py_value(py, charge.maximum.as_deref()),
            ),
            (
                "additional_generic_notes",
                hospital_price_py_value(py, charge.additional_generic_notes.as_deref()),
            ),
            (
                "first_fact_ordinal",
                hospital_price_py_value(py, charge.first_fact_ordinal),
            ),
            ("fact_count", hospital_price_py_value(py, charge.fact_count)),
        ],
    )
}

fn hospital_price_service_payload<'py>(
    py: Python<'py>,
    service: &crate::hospital_price_service_block::HospitalPriceServiceRow,
) -> PyResult<Bound<'py, PyDict>> {
    let mut code_payloads = service
        .codes
        .iter()
        .map(|code| hospital_price_code_payload(py, code));
    let codes = hospital_price_dict_list(py, &mut code_payloads)?;
    let mut charge_payloads = service
        .charges
        .iter()
        .map(|charge| hospital_price_charge_payload(py, charge));
    let charges = hospital_price_dict_list(py, &mut charge_payloads)?;
    hospital_price_dict(
        py,
        &[
            (
                "service_ordinal",
                hospital_price_py_value(py, service.service_ordinal),
            ),
            (
                "description",
                hospital_price_py_value(py, service.description.as_str()),
            ),
            (
                "drug_unit",
                hospital_price_py_value(py, service.drug_unit.as_deref()),
            ),
            (
                "drug_type",
                hospital_price_py_value(py, service.drug_type.as_deref()),
            ),
            ("codes", codes.into_any()),
            ("charges", charges.into_any()),
        ],
    )
}

#[pyfunction]
pub(crate) fn hospital_price_decode_service_block<'py>(
    py: Python<'py>,
    payload: &Bound<'py, PyBytes>,
) -> PyResult<Bound<'py, PyList>> {
    let payload_bytes = payload.as_bytes();
    let services = py
        .detach(|| decode_service_block(payload_bytes))
        .map_err(PyValueError::new_err)?;
    let mut output = services
        .iter()
        .map(|service| hospital_price_service_payload(py, service));
    hospital_price_dict_list(py, &mut output)
}

fn validate_decoded_service_block_bounds(
    services: &[crate::hospital_price_service_block::HospitalPriceServiceRow],
    bounds: (u64, usize, u32, usize),
) -> Result<(), &'static str> {
    let (logical_first, logical_count, secondary_first, secondary_count) = bounds;
    if services.is_empty()
        || services.len() != logical_count
        || services[0].service_ordinal != logical_first
    {
        return Err("hospital price service block is invalid");
    }
    let total_charges: usize = services.iter().map(|service| service.charges.len()).sum();
    if total_charges != secondary_count {
        return Err("hospital price service block is invalid");
    }
    let mut expected_charge_key = u64::from(secondary_first);
    for service in services {
        for charge in &service.charges {
            if u64::from(charge.charge_key) != expected_charge_key {
                return Err("hospital price service block is invalid");
            }
            expected_charge_key += 1;
        }
    }
    Ok(())
}

#[pyfunction]
pub(crate) fn hospital_price_decode_selected_service_block<'py>(
    py: Python<'py>,
    payload: &Bound<'py, PyBytes>,
    bounds: (u64, usize, u32, usize),
    mut selected_charge_keys: Vec<u32>,
) -> PyResult<Bound<'py, PyList>> {
    let payload_bytes = payload.as_bytes();
    let services = py
        .detach(|| {
            selected_charge_keys.sort_unstable();
            selected_charge_keys.dedup();
            let decoded = decode_service_block(payload_bytes)?;
            validate_decoded_service_block_bounds(&decoded, bounds).map_err(str::to_owned)?;
            let filtered = decoded
                .into_iter()
                .filter_map(|mut service| {
                    service.charges.retain(|charge| {
                        selected_charge_keys
                            .binary_search(&charge.charge_key)
                            .is_ok()
                    });
                    (!service.charges.is_empty()).then_some(service)
                })
                .collect::<Vec<_>>();
            Ok::<_, String>(filtered)
        })
        .map_err(PyValueError::new_err)?;
    let mut output = services
        .iter()
        .map(|service| hospital_price_service_payload(py, service));
    hospital_price_dict_list(py, &mut output)
}

fn hospital_price_fact_payload<'py>(
    py: Python<'py>,
    fact: &crate::hospital_price_block::HospitalPriceFactRow,
) -> PyResult<Bound<'py, PyDict>> {
    hospital_price_dict(
        py,
        &[
            ("charge_key", hospital_price_py_value(py, fact.charge_key)),
            (
                "payer_name",
                hospital_price_py_value(py, fact.payer_name.as_str()),
            ),
            (
                "plan_name",
                hospital_price_py_value(py, fact.plan_name.as_deref()),
            ),
            (
                "negotiated_rate_term",
                hospital_price_py_value(py, fact.negotiated_rate_term.as_deref()),
            ),
            (
                "negotiated_dollar",
                hospital_price_py_value(py, fact.negotiated_dollar.as_deref()),
            ),
            (
                "negotiated_percentage",
                hospital_price_py_value(py, fact.negotiated_percentage.as_deref()),
            ),
            (
                "negotiated_algorithm",
                hospital_price_py_value(py, fact.negotiated_algorithm.as_deref()),
            ),
            (
                "estimated_amount",
                hospital_price_py_value(py, fact.estimated_amount.as_deref()),
            ),
            (
                "methodology",
                hospital_price_py_value(py, fact.methodology.as_str()),
            ),
            (
                "median_amount",
                hospital_price_py_value(py, fact.median_amount.as_deref()),
            ),
            (
                "percentile_10",
                hospital_price_py_value(py, fact.percentile_10.as_deref()),
            ),
            (
                "percentile_90",
                hospital_price_py_value(py, fact.percentile_90.as_deref()),
            ),
            (
                "allowed_count",
                hospital_price_py_value(py, fact.allowed_count.as_deref()),
            ),
            (
                "additional_payer_notes",
                hospital_price_py_value(py, fact.additional_payer_notes.as_deref()),
            ),
            (
                "comparison_amount",
                hospital_price_py_value(py, fact.comparison_amount.as_deref()),
            ),
        ],
    )
}

#[pyfunction]
pub(crate) fn hospital_price_decode_fact_block<'py>(
    py: Python<'py>,
    payload: &Bound<'py, PyBytes>,
) -> PyResult<Bound<'py, PyList>> {
    let payload_bytes = payload.as_bytes();
    let facts = py
        .detach(|| {
            decode_fact_block(
                payload_bytes,
                None,
                None,
                0,
                HOSPITAL_PRICE_FACT_BLOCK_MAX_ROWS,
            )
        })
        .map_err(PyValueError::new_err)?;
    let mut output = facts
        .iter()
        .map(|fact| hospital_price_fact_payload(py, fact));
    hospital_price_dict_list(py, &mut output)
}

#[pyfunction]
pub(crate) fn hospital_price_decode_selected_fact_block<'py>(
    py: Python<'py>,
    payload: &Bound<'py, PyBytes>,
    expected_count: usize,
    relative_offsets: Vec<usize>,
) -> PyResult<Bound<'py, PyList>> {
    let payload_bytes = payload.as_bytes();
    let selected_facts = py
        .detach(|| {
            let facts = decode_fact_block(
                payload_bytes,
                None,
                None,
                0,
                HOSPITAL_PRICE_FACT_BLOCK_MAX_ROWS,
            )?;
            if facts.len() != expected_count {
                return Err("hospital price fact block is invalid".to_owned());
            }
            let mut picked = Vec::with_capacity(relative_offsets.len());
            for offset in relative_offsets {
                let fact = facts
                    .get(offset)
                    .ok_or_else(|| "hospital price fact block is invalid".to_owned())?;
                picked.push(fact.clone());
            }
            Ok::<_, String>(picked)
        })
        .map_err(PyValueError::new_err)?;
    let mut output = selected_facts
        .iter()
        .map(|fact| hospital_price_fact_payload(py, fact));
    hospital_price_dict_list(py, &mut output)
}

pub(crate) fn register_hospital_price(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(hospital_price_selector_sha256, m)?)?;
    m.add_function(wrap_pyfunction!(hospital_price_decode_selector_page, m)?)?;
    m.add_function(wrap_pyfunction!(hospital_price_decode_payer_plan_keys, m)?)?;
    m.add_function(wrap_pyfunction!(hospital_price_decode_service_block, m)?)?;
    m.add_function(wrap_pyfunction!(
        hospital_price_decode_selected_service_block,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(hospital_price_decode_fact_block, m)?)?;
    m.add_function(wrap_pyfunction!(
        hospital_price_decode_selected_fact_block,
        m
    )?)?;
    Ok(())
}
