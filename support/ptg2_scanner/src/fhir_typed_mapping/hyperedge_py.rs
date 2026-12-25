// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PyO3 method bindings for `TypedHyperedgeProducer` and `TypedHyperedgeMapper`.

use super::{
    feed_py_chunk, FactoredNetworkSetInterner, TypedHyperedgeMapper, TypedHyperedgeProducer,
};
use pyo3::{
    exceptions::PyValueError,
    pymethods,
    types::{PyBytes, PyDict, PyDictMethods},
    Bound, Py, PyAny, PyResult, Python,
};

#[pymethods]
impl TypedHyperedgeProducer {
    #[new]
    fn py_new(source_uri_base: String, plan_tiers: bool) -> Self {
        Self::new_inner(source_uri_base, plan_tiers)
    }

    fn feed_subjects_copy_bytes(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_subjects_bytes(bytes))
    }

    fn finish_subjects(&self) -> PyResult<usize> {
        self.finish_subjects_inner().map_err(PyValueError::new_err)
    }

    fn feed_networks_copy_bytes(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_networks_bytes(bytes))
    }

    fn finish_networks(&self) -> PyResult<usize> {
        self.finish_networks_inner().map_err(PyValueError::new_err)
    }

    fn feed_locations_copy_bytes(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_locations_bytes(bytes))
    }

    fn finish_locations(&self) -> PyResult<usize> {
        self.finish_locations_inner().map_err(PyValueError::new_err)
    }

    fn reset_chunk(&mut self) {
        self.reset_chunk_inner();
    }

    fn feed_roles_copy_bytes(&mut self, py: Python<'_>, chunk: &Bound<'_, PyAny>) -> PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_roles_bytes(bytes))
    }

    fn finish_role_chunk(&mut self, py: Python<'_>) -> PyResult<usize> {
        py.detach(|| self.finish_role_chunk_inner())
            .map_err(PyValueError::new_err)
    }

    fn finalize(&mut self, py: Python<'_>) -> PyResult<(i64, i64)> {
        py.detach(|| self.finalize_inner())
            .map_err(PyValueError::new_err)
    }

    fn next_table_batch_copy_bytes(
        &mut self,
        py: Python<'_>,
        table_kind: &str,
        max_rows: usize,
    ) -> PyResult<(Py<PyBytes>, usize)> {
        let (bytes, count) = py
            .detach(|| self.next_table_batch_bytes(table_kind, max_rows))
            .map_err(PyValueError::new_err)?;
        Ok((PyBytes::new(py, &bytes).unbind(), count))
    }
}

#[pymethods]
impl TypedHyperedgeMapper {
    #[new]
    fn py_new(generation: String) -> Self {
        Self::new_inner(generation)
    }

    fn feed_approved_copy_bytes(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_approved_inner(bytes))
    }

    fn finish_approved(&self) -> PyResult<()> {
        self.finish_approved_inner().map_err(PyValueError::new_err)
    }

    fn approved_count(&self) -> usize {
        self.approved_row_count
    }

    fn has_duplicate_approved(&self) -> bool {
        self.has_duplicate_approved
    }

    fn approved_keys(&self) -> PyResult<Vec<String>> {
        self.approved_keys_inner().map_err(PyValueError::new_err)
    }

    fn feed_office_bindings_copy_bytes(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_offices_inner(bytes))
    }

    fn finish_office_bindings(&self) -> PyResult<()> {
        self.finish_offices_inner().map_err(PyValueError::new_err)
    }

    fn office_binding_count(&self) -> usize {
        self.offices.len()
    }

    fn feed_dictionary_copy_bytes(
        &mut self,
        py: Python<'_>,
        kind: &str,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_dictionary_inner(kind, bytes))
    }

    fn finish_dictionaries(&mut self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.finish_dictionaries_inner())
            .map_err(PyValueError::new_err)
    }

    fn reset_chunk(&mut self) {
        self.reset_chunk_inner();
    }

    fn feed_roles_copy_bytes(&mut self, py: Python<'_>, chunk: &Bound<'_, PyAny>) -> PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_roles_inner(bytes))
    }

    fn finish_roles_chunk(&mut self) -> PyResult<()> {
        self.finish_roles_chunk_inner()
            .map_err(PyValueError::new_err)
    }

    fn next_membership_batch_copy_bytes(
        &mut self,
        py: Python<'_>,
        max_rows: usize,
    ) -> PyResult<(Py<PyBytes>, usize)> {
        let (bytes, count) = py
            .detach(|| self.next_membership_batch_bytes(max_rows))
            .map_err(PyValueError::new_err)?;
        Ok((PyBytes::new(py, &bytes).unbind(), count))
    }

    fn feed_roles_factored_copy_bytes(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_roles_factored_inner(bytes))
    }

    fn feed_roles_factored_compact_copy_bytes(
        &mut self,
        py: Python<'_>,
        chunk: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| {
            self.feed_roles_factored_compact_inner(bytes)
        })
    }

    fn finish_roles_factored_chunk(&mut self) -> PyResult<()> {
        self.finish_roles_factored_chunk_inner()
            .map_err(PyValueError::new_err)
    }

    fn prepare_factored_local(&mut self, py: Python<'_>) -> PyResult<usize> {
        py.detach(|| self.prepare_factored_local_inner())
            .map_err(PyValueError::new_err)
    }

    fn is_factored_locally_prepared(&self) -> bool {
        self.is_factored_locally_prepared_inner()
    }

    fn intern_prepared_factored(
        &mut self,
        py: Python<'_>,
        interner: &mut FactoredNetworkSetInterner,
    ) -> PyResult<usize> {
        py.detach(|| self.intern_prepared_factored_inner(interner))
            .map_err(PyValueError::new_err)
    }

    fn finish_factored(
        &mut self,
        py: Python<'_>,
        interner: &mut FactoredNetworkSetInterner,
    ) -> PyResult<usize> {
        py.detach(|| self.finish_factored_inner(interner))
            .map_err(PyValueError::new_err)
    }

    fn take_factored_office_copy_chunk<'py>(
        &mut self,
        py: Python<'py>,
        max_bytes: usize,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let chunk = py
            .detach(|| self.take_factored_office_copy_chunk_inner(max_bytes))
            .map_err(PyValueError::new_err)?;
        Ok(chunk.map(|bytes| PyBytes::new(py, &bytes)))
    }

    fn totals<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let out = PyDict::new(py);
        out.set_item("mapped_pair_rows", self.totals.mapped_pair_rows)?;
        out.set_item("mapped_reference_rows", self.totals.mapped_reference_rows)?;
        out.set_item("unapproved_pair_rows", self.totals.unapproved_pair_rows)?;
        out.set_item(
            "unapproved_reference_rows",
            self.totals.unapproved_reference_rows,
        )?;
        out.set_item(
            "unmatched_office_pair_rows",
            self.totals.unmatched_office_pair_rows,
        )?;
        out.set_item(
            "unmatched_office_reference_rows",
            self.totals.unmatched_office_reference_rows,
        )?;
        Ok(out)
    }
}
