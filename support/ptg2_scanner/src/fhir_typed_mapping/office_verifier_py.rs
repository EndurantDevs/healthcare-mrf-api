// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PyO3 bindings for `TypedOfficeMatchVerifier` and `TypedOfficeScanShard`.

use super::office_verifier::{TypedOfficeMatchVerifier, TypedOfficeScanShard};

#[pyo3::pymethods]
impl TypedOfficeScanShard {
    fn reset_scan_chunk(&mut self) -> pyo3::PyResult<()> {
        self.reset_scan_chunk_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_address_scan_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_address_scan_inner(bytes))
    }

    fn finish_scan_chunk(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
        py.detach(|| self.finish_scan_chunk_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }
}

#[pyo3::pymethods]
impl TypedOfficeMatchVerifier {
    #[new]
    fn py_new() -> Self {
        Self::new_inner()
    }

    #[staticmethod]
    fn supports_bounded_scan_flush() -> bool {
        true
    }

    #[staticmethod]
    fn supports_parallel_scan_shards() -> bool {
        true
    }

    fn reserve_requested(&mut self, py: pyo3::Python<'_>, count: usize) -> pyo3::PyResult<()> {
        py.detach(|| self.reserve_requested_inner(count))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn reset_page(&mut self) {
        self.reset_page_inner();
    }

    fn feed_page_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_page_inner(bytes))
    }

    fn finish_page_copy_bytes<'py>(
        &mut self,
        py: pyo3::Python<'py>,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize, usize)> {
        let (bytes, accepted, raw) = py
            .detach(|| self.finish_page_copy_bytes_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((
            pyo3::types::PyBytes::new(py, &bytes).unbind(),
            accepted,
            raw,
        ))
    }

    fn feed_requested_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_requested_inner(bytes))
    }

    fn finish_requested(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
        py.detach(|| self.finish_requested_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn new_scan_shard(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<TypedOfficeScanShard> {
        py.detach(|| self.new_scan_shard_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn merge_scan_shard(
        &mut self,
        py: pyo3::Python<'_>,
        shard: &mut TypedOfficeScanShard,
    ) -> pyo3::PyResult<()> {
        py.detach(|| self.merge_scan_shard_inner(shard))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn reset_scan_chunk(&mut self) -> pyo3::PyResult<()> {
        self.reset_scan_chunk_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_address_scan_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_address_scan_inner(bytes))
    }

    fn finish_scan_chunk(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
        py.detach(|| self.finish_scan_chunk_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn finish_scan(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<usize> {
        py.detach(|| self.finish_scan_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    #[pyo3(signature = (max_bytes=8 * 1024 * 1024))]
    fn take_scan_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        max_bytes: usize,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize)> {
        let (bytes, count) = py
            .detach(|| self.take_scan_copy_chunk_inner(max_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes).unbind(), count))
    }

    fn finish_scan_copy_bytes<'py>(
        &mut self,
        py: pyo3::Python<'py>,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize)> {
        let (bytes, accepted) = py
            .detach(|| self.finish_scan_copy_bytes_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes).unbind(), accepted))
    }
}
