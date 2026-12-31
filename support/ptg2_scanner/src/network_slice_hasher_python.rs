// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PyO3 bindings for `NetworkSliceRefHasher`.

#![cfg(feature = "python")]

use crate::network_slice_hasher::{NetworkSliceRefHasher, SliceRefRow};

type PyCompiledBucket<'py> = (
    Vec<pyo3::Bound<'py, pyo3::types::PyBytes>>,
    Vec<pyo3::Bound<'py, pyo3::types::PyBytes>>,
    i64,
    i64,
);

type PyCompiledBucketRaw<'py> = (
    Vec<pyo3::Bound<'py, pyo3::types::PyBytes>>,
    Vec<pyo3::Bound<'py, pyo3::types::PyBytes>>,
    i64,
    i64,
    i64,
);

#[pyo3::pymethods]
impl NetworkSliceRefHasher {
    #[new]
    fn py_new() -> Self {
        Self::new_inner()
    }

    fn feed_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        use pyo3::types::{PyByteArray, PyByteArrayMethods, PyBytes, PyBytesMethods};
        if let Ok(raw_bytes) = chunk.cast::<PyBytes>() {
            let slice = raw_bytes.as_bytes();
            return py
                .detach(|| self.feed_bytes_inner(slice))
                .map_err(pyo3::exceptions::PyValueError::new_err);
        }
        if let Ok(raw_bytearray) = chunk.cast::<PyByteArray>() {
            let owned = raw_bytearray.to_vec();
            return py
                .detach(|| self.feed_bytes_inner(&owned))
                .map_err(pyo3::exceptions::PyValueError::new_err);
        }
        Err(pyo3::exceptions::PyTypeError::new_err(
            "expected bytes or bytearray",
        ))
    }

    fn finish(&mut self, py: pyo3::Python<'_>, domain: &[u8]) -> pyo3::PyResult<Vec<SliceRefRow>> {
        py.detach(|| self.finish_inner(domain))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn finish_v2(
        &mut self,
        py: pyo3::Python<'_>,
        domain: &[u8],
        artifact_uuid: &[u8],
    ) -> pyo3::PyResult<(i64, i64)> {
        let uuid: [u8; 16] = artifact_uuid.try_into().map_err(|_| {
            pyo3::exceptions::PyValueError::new_err("artifact_uuid must be 16 bytes")
        })?;
        py.detach(|| self.finish_v2_inner(domain, uuid))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn take_v2_dict_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        max_bytes: usize,
    ) -> pyo3::PyResult<Option<pyo3::Bound<'py, pyo3::types::PyBytes>>> {
        let chunk = py
            .detach(|| self.take_v2_dict_copy_chunk_inner(max_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(chunk.map(|bytes| pyo3::types::PyBytes::new(py, &bytes)))
    }

    fn take_v2_ref_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        max_bytes: usize,
    ) -> pyo3::PyResult<Option<pyo3::Bound<'py, pyo3::types::PyBytes>>> {
        let chunk = py
            .detach(|| self.take_v2_ref_copy_chunk_inner(max_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(chunk.map(|bytes| pyo3::types::PyBytes::new(py, &bytes)))
    }

    fn feed_network_set_dict_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            self.feed_network_set_dict_bytes_inner(bytes)
        })
    }

    fn feed_factored_office_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            self.feed_factored_office_bytes_inner(bytes)
        })
    }

    fn feed_factored_office_checked_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            self.feed_factored_office_checked_bytes_inner(bytes)
        })
    }

    #[staticmethod]
    fn supports_lockfree_factored_shards() -> bool {
        true
    }

    fn init_factored_office_shards(&mut self, shard_count: usize) -> pyo3::PyResult<()> {
        self.init_factored_office_shards_inner(shard_count)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_factored_office_checked_shard_copy_bytes(
        &self,
        py: pyo3::Python<'_>,
        shard_id: usize,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        crate::fhir_typed_mapping::feed_py_chunk(py, chunk, |bytes| {
            self.feed_factored_office_checked_shard_bytes_inner(shard_id, bytes)
        })
    }

    fn finish_factored_office_shards(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
        py.detach(|| self.finish_factored_office_shards_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn factored_binding_check_totals(&self) -> (i64, i64, i64) {
        self.factored_binding_check_totals_inner()
    }

    fn prepare_v2_factored(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<(i64, i64)> {
        py.detach(|| self.prepare_v2_factored_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn v2_bucket_edge_counts(&self) -> pyo3::PyResult<Vec<i64>> {
        self.v2_bucket_edge_counts_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn compile_v2_bucket<'py>(
        &self,
        py: pyo3::Python<'py>,
        bucket_idx: usize,
        domain: &[u8],
        artifact_uuid: &[u8],
        max_chunk_bytes: usize,
    ) -> pyo3::PyResult<PyCompiledBucket<'py>> {
        let uuid: [u8; 16] = artifact_uuid.try_into().map_err(|_| {
            pyo3::exceptions::PyValueError::new_err("artifact_uuid must be 16 bytes")
        })?;
        let (dict_chunks, ref_chunks, slice_count, edge_count) = py
            .detach(|| self.compile_v2_bucket_inner(bucket_idx, domain, uuid, max_chunk_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        let py_dict = dict_chunks
            .into_iter()
            .map(|b| pyo3::types::PyBytes::new(py, &b))
            .collect();
        let py_refs = ref_chunks
            .into_iter()
            .map(|b| pyo3::types::PyBytes::new(py, &b))
            .collect();
        Ok((py_dict, py_refs, slice_count, edge_count))
    }

    fn compile_v2_bucket_raw<'py>(
        &self,
        py: pyo3::Python<'py>,
        bucket_idx: usize,
        domain: &[u8],
        artifact_uuid: &[u8],
        max_chunk_bytes: usize,
    ) -> pyo3::PyResult<PyCompiledBucketRaw<'py>> {
        let uuid: [u8; 16] = artifact_uuid.try_into().map_err(|_| {
            pyo3::exceptions::PyValueError::new_err("artifact_uuid must be 16 bytes")
        })?;
        let (dict_chunks, ref_chunks, dict_rows, slice_count, edge_count) = py
            .detach(|| self.compile_v2_bucket_raw_inner(bucket_idx, domain, uuid, max_chunk_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        let py_dict = dict_chunks
            .into_iter()
            .map(|b| pyo3::types::PyBytes::new(py, &b))
            .collect();
        let py_refs = ref_chunks
            .into_iter()
            .map(|b| pyo3::types::PyBytes::new(py, &b))
            .collect();
        Ok((py_dict, py_refs, dict_rows, slice_count, edge_count))
    }

    fn finish_v2_slice_ref_sha256(
        &self,
        py: pyo3::Python<'_>,
        artifact_uuid: &[u8],
    ) -> pyo3::PyResult<String> {
        let uuid: [u8; 16] = artifact_uuid.try_into().map_err(|_| {
            pyo3::exceptions::PyValueError::new_err("artifact_uuid must be 16 bytes")
        })?;
        py.detach(|| self.finish_v2_slice_ref_sha256_inner(uuid))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn release_v2_factored(&mut self, py: pyo3::Python<'_>) {
        py.detach(|| self.release_v2_factored_inner());
    }
}
