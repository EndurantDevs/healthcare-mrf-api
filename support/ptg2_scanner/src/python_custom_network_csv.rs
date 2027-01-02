use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

#[pyfunction]
#[pyo3(signature = (input, max_rows=100_000))]
pub(crate) fn parse_custom_network_csv(
    py: Python<'_>,
    input: &[u8],
    max_rows: usize,
) -> PyResult<Py<PyBytes>> {
    let encoded = py.detach(|| {
        let parsed = crate::custom_network_csv::parse_custom_network_csv(input, max_rows).map_err(
            |error| {
                PyValueError::new_err(
                    serde_json::to_string(&error).unwrap_or_else(|_| error.code.to_string()),
                )
            },
        )?;
        serde_json::to_vec(&parsed)
            .map_err(|_| PyRuntimeError::new_err("Custom network CSV encoding failed"))
    })?;
    Ok(PyBytes::new(py, &encoded).unbind())
}
