use crate::address_canon::{canon_version_json, canonicalize_address, CanonicalAddress};
use crate::contact_canon::canonicalize_contact_pair;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use rayon::{prelude::*, ThreadPool, ThreadPoolBuilder};
use serde_json::Value;
use std::sync::OnceLock;

pub(crate) type AddressRow = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
pub(crate) type ContactRow = (Option<String>, Option<String>, Option<String>);
pub(crate) type LocationCanonicalRow = (Option<String>, Option<String>, Option<String>);
static LOCATION_CANON_POOL: OnceLock<ThreadPool> = OnceLock::new();

pub(crate) fn location_canon_pool() -> PyResult<&'static ThreadPool> {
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
pub(crate) fn canonicalize_batch(py: Python<'_>, rows: Vec<AddressRow>) -> PyResult<Py<PyList>> {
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
pub(crate) fn canonicalize_location_batch(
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
pub(crate) fn canonicalize_address_keys_batch(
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
pub(crate) fn canonicalize_batch_json(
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
pub(crate) fn canonicalize_contact_batch(
    py: Python<'_>,
    rows: Vec<ContactRow>,
) -> PyResult<Py<PyList>> {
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
pub(crate) fn canon_version(py: Python<'_>) -> PyResult<Py<PyDict>> {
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
pub(crate) fn intersect_sorted_u32_py(left: Vec<u32>, right: Vec<u32>) -> PyResult<Vec<u32>> {
    crate::intersect_sorted_unique_u32(&left, &right).map_err(PyValueError::new_err)
}

#[pyfunction(name = "ptg2_decode_u32_le")]
pub(crate) fn decode_u32_le_py(payload: &Bound<'_, PyBytes>) -> PyResult<Vec<u32>> {
    crate::decode_u32_le(payload.as_bytes()).map_err(PyValueError::new_err)
}

pub(crate) fn canonical_to_dict<'py>(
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalize_address_keys_and_json_batches_preserve_bounds() {
        Python::initialize();
        Python::attach(|py| {
            let rows = vec![(
                Some("123 Main Street".to_owned()),
                Some("Suite 2".to_owned()),
                Some("Austin".to_owned()),
                Some("TX".to_owned()),
                Some("78701".to_owned()),
                Some("US".to_owned()),
            )];
            let keys = canonicalize_address_keys_batch(py, rows.clone()).unwrap();
            assert_eq!(keys.len(), 1);
            assert!(keys[0].0.is_some());
            assert!(keys[0].1.is_some());

            let encoded = canonicalize_batch_json(py, rows.clone(), 4096).unwrap();
            let parsed: Value = serde_json::from_slice(encoded.bind(py).as_bytes()).unwrap();
            assert_eq!(parsed.as_array().unwrap().len(), 1);

            let err = canonicalize_batch_json(py, rows, 4).unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
            assert_eq!(
                err.value(py).str().unwrap().to_str().unwrap(),
                "canonical_bound_exceeded"
            );
        });
    }
}
