// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PyO3 bindings for `TypedBatchGraphScanner` and `TypedBatchOfficeResolver`.

use pyo3::types::PyDictMethods;

use super::batch_graph_scanner::TypedBatchGraphScanner;
use super::batch_office_resolver::{
    GraphResolutionSummary, TypedBatchOfficeResolver, DEFAULT_MAX_BUFFERED_BYTES,
};
use super::factored_mapper::FactoredNetworkSetInterner;
use super::office_verifier::TypedOfficeMatchVerifier;

type PyPagedRequestArrays = (
    Vec<i64>,
    Vec<String>,
    Vec<pyo3::Py<pyo3::types::PyBytes>>,
    usize,
);

fn resolution_summary_to_py<'py>(
    py: pyo3::Python<'py>,
    summary: GraphResolutionSummary,
) -> pyo3::PyResult<(pyo3::Bound<'py, pyo3::types::PyDict>, usize, usize)> {
    let dict = pyo3::types::PyDict::new(py);
    dict.set_item("mapped_pair_rows", summary.mapped_pair_rows)?;
    dict.set_item("mapped_reference_rows", summary.mapped_reference_rows)?;
    dict.set_item("unapproved_pair_rows", summary.unapproved_pair_rows)?;
    dict.set_item(
        "unapproved_reference_rows",
        summary.unapproved_reference_rows,
    )?;
    dict.set_item(
        "unmatched_office_pair_rows",
        summary.unmatched_office_pair_rows,
    )?;
    dict.set_item(
        "unmatched_office_reference_rows",
        summary.unmatched_office_reference_rows,
    )?;
    Ok((dict, summary.matched_offices, summary.missing_offices))
}

#[pyo3::pymethods]
impl TypedBatchGraphScanner {
    #[new]
    fn py_new() -> Self {
        Self::new_inner()
    }

    fn approved_count(&self) -> usize {
        self.approved_count_inner()
    }

    fn has_duplicate_approved(&self) -> bool {
        self.has_duplicate_approved_inner()
    }

    fn feed_approved_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_approved_inner(bytes))
    }

    fn finish_approved(&self) -> pyo3::PyResult<()> {
        self.finish_approved_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_dictionary_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        kind: &str,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_dictionary_inner(kind, bytes))
    }

    fn finish_dictionaries(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
        py.detach(|| self.finish_dictionaries_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_roles_compact_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_roles_compact_inner(bytes))
    }

    fn feed_roles_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_roles_full_inner(bytes))
    }

    fn finish_roles_chunk(&mut self) -> pyo3::PyResult<()> {
        self.finish_roles_chunk_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn prepare_pass1_local(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<usize> {
        py.detach(|| self.prepare_pass1_local_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }
}

#[pyo3::pymethods]
impl TypedBatchOfficeResolver {
    #[new]
    #[pyo3(signature = (graph_count, max_buffered_bytes=DEFAULT_MAX_BUFFERED_BYTES))]
    fn py_new(graph_count: usize, max_buffered_bytes: usize) -> Self {
        Self::new_inner(graph_count, max_buffered_bytes)
    }

    fn mark_empty_approved(&mut self, graph_idx: usize) -> pyo3::PyResult<()> {
        self.mark_empty_approved_inner(graph_idx)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn ingest_scanned_graph(
        &mut self,
        py: pyo3::Python<'_>,
        graph_idx: usize,
        scanner: &mut TypedBatchGraphScanner,
    ) -> pyo3::PyResult<bool> {
        py.detach(|| self.ingest_scanned_graph_inner(graph_idx, scanner))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn finish_pass1(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<(usize, usize, usize)> {
        py.detach(|| self.finish_pass1_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn requested_count(&self) -> usize {
        self.requested_count_inner()
    }

    fn is_graph_empty_approved(&self, graph_idx: usize) -> pyo3::PyResult<bool> {
        self.is_graph_empty_approved_inner(graph_idx)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn is_graph_spilled(&self, graph_idx: usize) -> pyo3::PyResult<bool> {
        self.is_graph_spilled_inner(graph_idx)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    #[pyo3(signature = (start_pos=0, ordered_by_address=false))]
    fn reset_requested_export(
        &mut self,
        py: pyo3::Python<'_>,
        start_pos: usize,
        ordered_by_address: bool,
    ) -> pyo3::PyResult<()> {
        py.detach(|| self.reset_requested_export_inner(start_pos, ordered_by_address))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    #[pyo3(signature = (start_pos, end_pos, max_bytes=8 * 1024 * 1024, with_seq=false, ordered_by_address=false))]
    fn take_requested_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        start_pos: usize,
        end_pos: usize,
        max_bytes: usize,
        with_seq: bool,
        ordered_by_address: bool,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize)> {
        let (bytes, count) = py
            .detach(|| {
                self.take_requested_copy_chunk_inner(
                    start_pos,
                    end_pos,
                    max_bytes,
                    with_seq,
                    ordered_by_address,
                )
            })
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes).unbind(), count))
    }

    fn next_paged_request_arrays<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        cursor: usize,
        limit: usize,
    ) -> pyo3::PyResult<PyPagedRequestArrays> {
        let (npis, provs, akeys, next_cursor) = py
            .detach(|| self.next_paged_request_arrays_inner(cursor, limit))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        let py_akeys = akeys
            .into_iter()
            .map(|raw| pyo3::types::PyBytes::new(py, &raw).unbind())
            .collect();
        Ok((npis, provs, py_akeys, next_cursor))
    }

    fn create_scan_verifier(
        &self,
        py: pyo3::Python<'_>,
        start_slot: usize,
        end_slot: usize,
    ) -> pyo3::PyResult<TypedOfficeMatchVerifier> {
        py.detach(|| self.create_scan_verifier_inner(start_slot, end_slot))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn ingest_scan_verifier(
        &mut self,
        py: pyo3::Python<'_>,
        verifier: &mut TypedOfficeMatchVerifier,
        start_slot: usize,
        end_slot: usize,
    ) -> pyo3::PyResult<usize> {
        py.detach(|| self.ingest_scan_verifier_inner(verifier, start_slot, end_slot))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn ingest_verified_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<usize> {
        let mut inserted = 0usize;
        super::feed_py_chunk(py, chunk, |bytes| {
            inserted = self.ingest_verified_copy_bytes_inner(bytes)?;
            Ok(())
        })?;
        Ok(inserted)
    }

    fn finish_address_lookup(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<usize> {
        py.detach(|| self.finish_address_lookup_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    #[pyo3(signature = (graph_idx, interner, group_id=None))]
    fn resolve_buffered_graph<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        graph_idx: usize,
        interner: &mut FactoredNetworkSetInterner,
        group_id: Option<u32>,
    ) -> pyo3::PyResult<(pyo3::Bound<'py, pyo3::types::PyDict>, usize, usize)> {
        let summary = py
            .detach(|| self.resolve_buffered_graph_inner(graph_idx, interner, group_id))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        resolution_summary_to_py(py, summary)
    }

    #[pyo3(signature = (graph_idx, scanner, interner, group_id=None))]
    fn resolve_spilled_graph<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        graph_idx: usize,
        scanner: &mut TypedBatchGraphScanner,
        interner: &mut FactoredNetworkSetInterner,
        group_id: Option<u32>,
    ) -> pyo3::PyResult<(pyo3::Bound<'py, pyo3::types::PyDict>, usize, usize)> {
        let summary = py
            .detach(|| self.resolve_spilled_graph_inner(graph_idx, scanner, interner, group_id))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        resolution_summary_to_py(py, summary)
    }

    fn flush_source_group(&mut self, py: pyo3::Python<'_>, group_id: u32) -> pyo3::PyResult<usize> {
        py.detach(|| self.flush_source_group_inner(group_id))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    #[pyo3(signature = (max_bytes=4 * 1024 * 1024))]
    fn take_memberships_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        max_bytes: usize,
    ) -> pyo3::PyResult<Option<(pyo3::Py<pyo3::types::PyBytes>, usize)>> {
        let chunk = py
            .detach(|| self.take_memberships_copy_chunk_inner(max_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(chunk.map(|(bytes, count)| (pyo3::types::PyBytes::new(py, &bytes).unbind(), count)))
    }

    fn finish_all_graphs(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<usize> {
        py.detach(|| self.finish_all_graphs_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    #[pyo3(signature = (max_bytes=8 * 1024 * 1024))]
    fn take_global_bindings_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        max_bytes: usize,
    ) -> pyo3::PyResult<Option<(pyo3::Py<pyo3::types::PyBytes>, usize)>> {
        let chunk = py
            .detach(|| self.take_global_bindings_copy_chunk_inner(max_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(chunk.map(|(bytes, count)| (pyo3::types::PyBytes::new(py, &bytes).unbind(), count)))
    }
}
