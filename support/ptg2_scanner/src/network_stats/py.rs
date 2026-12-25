// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PyO3 bindings for NetworkStatsAggregator.

use super::NetworkStatsAggregator;
use crate::fhir_typed_mapping::feed_py_chunk;

type StatsCopyTuple = (
    pyo3::Py<pyo3::types::PyBytes>,
    pyo3::Py<pyo3::types::PyBytes>,
    pyo3::Py<pyo3::types::PyBytes>,
    pyo3::Py<pyo3::types::PyBytes>,
);

#[pyo3::pymethods]
impl NetworkStatsAggregator {
    #[new]
    fn py_new(artifact_candidate_ids: Vec<String>) -> pyo3::PyResult<Self> {
        Self::new_inner(&artifact_candidate_ids).map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_tax_map_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_tax_map_inner(bytes))
    }

    fn feed_tax_full_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_tax_full_inner(bytes))
    }

    fn feed_npi_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_npi_inner(bytes))
    }

    fn feed_npi_entity_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_npi_entity_inner(bytes))
    }

    fn feed_npi_tax_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_npi_tax_inner(bytes))
    }

    fn feed_npi_tax_raw_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_npi_tax_raw_inner(bytes))
    }

    fn feed_npi_tax_primary_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_npi_tax_primary_inner(bytes))
    }

    fn feed_npi_tax_nonprimary_po_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| {
            self.feed_npi_tax_nonprimary_po_inner(bytes)
        })
    }

    fn distinct_npis_sorted(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<Vec<i64>> {
        py.detach(|| self.distinct_npis_sorted_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn distinct_po_npis_sorted(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<Vec<i64>> {
        py.detach(|| self.distinct_po_npis_sorted_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    #[pyo3(signature = (estimated_offices, estimated_npis, keyed=false))]
    fn reserve_capacities(
        &mut self,
        estimated_offices: i128,
        estimated_npis: i128,
        keyed: bool,
    ) -> pyo3::PyResult<()> {
        let clamped_offices = usize::try_from(estimated_offices.max(0)).unwrap_or(usize::MAX);
        let clamped_npis = usize::try_from(estimated_npis.max(0)).unwrap_or(usize::MAX);
        self.reserve_capacities_inner(clamped_offices, clamped_npis, keyed)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn reserve_network_edges(&mut self, pairs: Vec<(i32, i128)>) -> pyo3::PyResult<()> {
        let clamped: Vec<(i32, i64)> = pairs
            .into_iter()
            .map(|(net_id, cnt)| (net_id, i64::try_from(cnt.max(0)).unwrap_or(i64::MAX)))
            .collect();
        self.reserve_network_edges_inner(&clamped)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn finalize_npi_refs(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
        py.detach(|| self.finalize_npi_refs_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn distinct_npi_count(&self) -> usize {
        self.distinct_npi_count_inner()
    }

    fn feed_office_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_office_inner(bytes))
    }

    fn feed_office_raw_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_office_raw_inner(bytes))
    }

    fn feed_office_raw_v2_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_office_raw_v2_inner(bytes))
    }

    fn feed_office_indexed_v2_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_office_indexed_v2_inner(bytes))
    }

    fn missing_geo_tax_codes(&self) -> pyo3::PyResult<Vec<i32>> {
        self.missing_geo_tax_codes_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn apply_fallback_tax_specs(
        &mut self,
        py: pyo3::Python<'_>,
        pairs: Vec<(i32, i32)>,
    ) -> pyo3::PyResult<()> {
        py.detach(|| self.apply_fallback_tax_specs_inner(&pairs))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_office_dict_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_office_dict_inner(bytes))
    }

    fn feed_slice_v2_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_slice_v2_inner(bytes))
    }

    fn feed_slice_ref_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_slice_ref_inner(bytes))
    }

    fn feed_po_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_po_inner(bytes))
    }

    fn feed_po_text_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_po_text_inner(bytes))
    }

    fn finalize_po_inputs(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<Vec<(i32, i64)>> {
        py.detach(|| self.finalize_po_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn load_po_batch(
        &mut self,
        py: pyo3::Python<'_>,
        min_net_id: i32,
        max_net_id: i32,
    ) -> pyo3::PyResult<()> {
        py.detach(|| self.load_po_batch_inner(min_net_id, max_net_id))
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn remaining_po_entries(&self) -> usize {
        self.remaining_po_entries_inner()
    }

    fn begin_edge_artifact(&mut self, artifact_idx: usize) -> pyo3::PyResult<()> {
        self.begin_edge_artifact_inner(artifact_idx)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_edge_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_edge_inner(bytes))
    }

    fn finish_edge_artifact(&mut self) -> pyo3::PyResult<()> {
        self.finish_edge_artifact_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn finish_batch(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<StatsCopyTuple> {
        let outputs = py
            .detach(|| self.finish_batch_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((
            pyo3::types::PyBytes::new(py, &outputs.summary_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.state_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.specialty_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.state_specialty_copy).unbind(),
        ))
    }

    fn finish(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<StatsCopyTuple> {
        let outputs = py
            .detach(|| self.finish_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((
            pyo3::types::PyBytes::new(py, &outputs.summary_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.state_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.specialty_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.state_specialty_copy).unbind(),
        ))
    }
}
