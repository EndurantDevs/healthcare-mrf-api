// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
// PyO3 bindings for streaming JSON, PGCOPY, and CSV validators.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

pub(crate) type PyAdmissionCopyResult = (
    Vec<String>,
    Vec<(String, String)>,
    String,
    usize,
    String,
    String,
    u64,
    Vec<(String, u64)>,
    Option<Vec<String>>,
    Option<String>,
);

struct PyBinaryChunkReader {
    stream: Py<PyAny>,
    cancel_check: Option<Py<PyAny>>,
    pending_err: Option<PyErr>,
    buf: Vec<u8>,
    pos: usize,
    eof: bool,
}

impl PyBinaryChunkReader {
    fn new(stream: Py<PyAny>, cancel_check: Option<Py<PyAny>>) -> Self {
        Self {
            stream,
            cancel_check,
            pending_err: None,
            buf: Vec::new(),
            pos: 0,
            eof: false,
        }
    }

    fn check_cancel(&mut self) -> Result<(), ()> {
        let Some(check_obj) = &self.cancel_check else {
            return Ok(());
        };
        Python::attach(|py| match check_obj.bind(py).call0() {
            Ok(_) => Ok(()),
            Err(err) => {
                self.pending_err = Some(err);
                Err(())
            }
        })
    }
}

impl std::io::Read for PyBinaryChunkReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.pending_err.is_some() {
            return Err(std::io::Error::other("python error"));
        }
        if self.pos >= self.buf.len() {
            if self.eof {
                return Ok(0);
            }
            let fetched = Python::attach(|py| -> PyResult<Vec<u8>> {
                if let Some(check) = &self.cancel_check {
                    check.bind(py).call0()?;
                }
                let chunk_obj = self.stream.bind(py).call_method1("read", (262_144usize,))?;
                let bytes_slice = chunk_obj.cast::<pyo3::types::PyBytes>()?;
                Ok(bytes_slice.as_bytes().to_vec())
            });
            match fetched {
                Ok(chunk) => {
                    if chunk.is_empty() {
                        self.eof = true;
                        return Ok(0);
                    }
                    self.buf = chunk;
                    self.pos = 0;
                }
                Err(err) => {
                    self.pending_err = Some(err);
                    return Err(std::io::Error::other("python read error"));
                }
            }
        }
        let available = &self.buf[self.pos..];
        let to_copy = available.len().min(out.len());
        out[..to_copy].copy_from_slice(&available[..to_copy]);
        self.pos += to_copy;
        Ok(to_copy)
    }
}

#[pyfunction]
pub(crate) fn uhc_chunk_has_surrogate_escape<'py>(
    py: Python<'py>,
    overlap: &[u8],
    chunk: &[u8],
) -> PyResult<(bool, Bound<'py, pyo3::types::PyBytes>)> {
    let (found, tail) =
        py.detach(|| crate::uhc_drug_stream::chunk_has_surrogate_escape(overlap, chunk));
    Ok((found, pyo3::types::PyBytes::new(py, &tail)))
}

#[pyfunction]
pub(crate) fn uhc_count_drug_stream_items(
    py: Python<'_>,
    input_file: Py<PyAny>,
    max_nesting_depth: usize,
    max_record_bytes: usize,
    max_scalar_bytes: usize,
    cancel_check: Option<Py<PyAny>>,
) -> PyResult<usize> {
    let limits = crate::uhc_drug_stream::UhcJsonLimits {
        max_nesting_depth,
        max_record_bytes,
        max_scalar_bytes,
    };
    let cancel_for_events = cancel_check.as_ref().map(|obj| obj.clone_ref(py));
    let mut reader = PyBinaryChunkReader::new(input_file, cancel_check);
    let mut event_error: Option<PyErr> = None;
    let outcome = py.detach(|| {
        crate::uhc_drug_stream::count_uhc_drug_reader_items(&mut reader, limits, || {
            let Some(check_obj) = &cancel_for_events else {
                return Ok(());
            };
            Python::attach(|inner_py| match check_obj.bind(inner_py).call0() {
                Ok(_) => Ok(()),
                Err(err) => {
                    event_error = Some(err);
                    Err(())
                }
            })
        })
    });
    if let Some(err) = event_error.or_else(|| reader.pending_err.take()) {
        return Err(err);
    }
    if outcome.is_ok() {
        let mut drain = [0u8; 64];
        while !reader.eof {
            if std::io::Read::read(&mut reader, &mut drain).is_err() {
                if let Some(err) = reader.pending_err.take() {
                    return Err(err);
                }
                return Err(PyValueError::new_err(
                    "uhc_invalid:UHC drug JSON structure is invalid",
                ));
            }
            if drain[0] == 0 && reader.eof {
                break;
            }
        }
        if reader.check_cancel().is_err()
            && let Some(err) = reader.pending_err.take()
        {
            return Err(err);
        }
    }
    outcome.map_err(|msg| PyValueError::new_err(format!("uhc_invalid:{msg}")))
}

#[pyfunction]
pub(crate) fn uhc_count_drug_path_items(
    py: Python<'_>,
    source_path: &str,
    max_nesting_depth: usize,
    max_record_bytes: usize,
    max_scalar_bytes: usize,
) -> PyResult<usize> {
    let limits = crate::uhc_drug_stream::UhcJsonLimits {
        max_nesting_depth,
        max_record_bytes,
        max_scalar_bytes,
    };
    let count = py.detach(|| -> Result<usize, &'static str> {
        let file =
            std::fs::File::open(source_path).map_err(|_| "UHC drug JSON structure is invalid")?;
        let reader = std::io::BufReader::with_capacity(256 * 1024, file);
        crate::uhc_drug_stream::count_uhc_drug_reader_items(reader, limits, || Ok(()))
    });
    count.map_err(|msg| PyValueError::new_err(format!("uhc_invalid:{msg}")))
}

#[pyclass]
pub(crate) struct CsvCancelFlag {
    cancelled: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[pymethods]
impl CsvCancelFlag {
    #[new]
    fn new() -> Self {
        Self {
            cancelled: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    fn cancel(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

fn csv_staging_err_to_py(py: Python<'_>, err: crate::csv_staging::CsvStagingError) -> PyErr {
    match err {
        crate::csv_staging::CsvStagingError::Io(io_err) => PyErr::from(io_err),
        crate::csv_staging::CsvStagingError::Utf8(bytes, utf8_err) => {
            match pyo3::exceptions::PyUnicodeDecodeError::new_utf8(py, &bytes, utf8_err) {
                Ok(decode_err) => PyErr::from_value(decode_err.into_any()),
                Err(create_err) => create_err,
            }
        }
        crate::csv_staging::CsvStagingError::Invalid(msg) => PyValueError::new_err(msg),
        crate::csv_staging::CsvStagingError::Cancelled => {
            PyValueError::new_err("csv_partition_cancelled")
        }
    }
}

#[pyfunction]
#[pyo3(signature = (copy_path, dataset_id, endpoint_id, evidence_run_id, scratch_directory=None, skip_root_keys=None))]
pub(crate) fn parse_provider_directory_admission_copy(
    py: Python<'_>,
    copy_path: std::path::PathBuf,
    dataset_id: &str,
    endpoint_id: &str,
    evidence_run_id: &str,
    scratch_directory: Option<std::path::PathBuf>,
    skip_root_keys: Option<Vec<String>>,
) -> PyResult<PyAdmissionCopyResult> {
    let parsed = py
        .detach(|| {
            let skip_refs: Vec<&str> = skip_root_keys
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .map(String::as_str)
                .collect();
            crate::admission_copy_stream::parse_admission_copy_file_with_options(
                &copy_path,
                dataset_id,
                endpoint_id,
                evidence_run_id,
                scratch_directory.as_deref(),
                &skip_refs,
            )
        })
        .map_err(PyValueError::new_err)?;
    Ok((
        parsed.seen_root_keys,
        parsed.root_entries_json,
        parsed.proof_header_json,
        parsed.shard_count,
        parsed.shard_set_sha256,
        parsed.proof_sha256,
        parsed.resource_count,
        parsed.resource_counts,
        parsed.shard_source_ids,
        parsed.first_shard_error,
    ))
}

pub(crate) type PyCsvPartitionResult = (Vec<(usize, usize)>, usize, usize);

#[pyfunction]
#[pyo3(signature = (source_path, chunks_dir, bucket_count, npi_columns, row_limit=None, cancel_flag=None))]
pub(crate) fn csv_partition_by_npi(
    py: Python<'_>,
    source_path: std::path::PathBuf,
    chunks_dir: std::path::PathBuf,
    bucket_count: usize,
    npi_columns: Vec<String>,
    row_limit: Option<usize>,
    cancel_flag: Option<PyRef<'_, CsvCancelFlag>>,
) -> PyResult<PyCsvPartitionResult> {
    let cancel_arc = cancel_flag.map(|flag| std::sync::Arc::clone(&flag.cancelled));
    let summary = py
        .detach(|| {
            crate::csv_staging::partition_csv_by_npi(
                &source_path,
                &chunks_dir,
                bucket_count,
                &npi_columns,
                row_limit,
                cancel_arc.as_deref(),
            )
        })
        .map_err(|err| csv_staging_err_to_py(py, err))?;
    Ok((
        summary.row_counts_by_bucket,
        summary.parsed_rows,
        summary.accepted_rows,
    ))
}

#[pyfunction]
pub(crate) fn csv_scan_int_column(
    py: Python<'_>,
    source_path: std::path::PathBuf,
    column_name: &str,
) -> PyResult<Vec<i64>> {
    py.detach(|| crate::csv_staging::scan_csv_positive_int_column(&source_path, column_name))
        .map_err(|err| csv_staging_err_to_py(py, err))
}

pub(crate) fn register_stream_validators(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<CsvCancelFlag>()?;
    m.add_function(wrap_pyfunction!(uhc_chunk_has_surrogate_escape, m)?)?;
    m.add_function(wrap_pyfunction!(uhc_count_drug_stream_items, m)?)?;
    m.add_function(wrap_pyfunction!(uhc_count_drug_path_items, m)?)?;
    m.add_function(wrap_pyfunction!(
        parse_provider_directory_admission_copy,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(csv_partition_by_npi, m)?)?;
    m.add_function(wrap_pyfunction!(csv_scan_int_column, m)?)?;
    Ok(())
}
