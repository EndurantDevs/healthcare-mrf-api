use crate::ptg2_serving_decode::{
    decode_dense_source_header, decode_dense_source_vector, decode_forward_fragment,
    decode_forward_occurrences, read_strict_uvarint, DecodedOccurrences, ForwardFragmentSpec,
    ForwardOccurrencesSpec, OccurrencePair,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

pub(crate) type ForwardFragmentBounds = (Option<i64>, Option<u64>, Option<i64>, Option<i64>);
pub(crate) type ForwardFragmentCursorState = (Option<i64>, Option<OccurrencePair>);
pub(crate) type ForwardFragmentPyResult = (
    Vec<(u32, u32, u32)>,
    (u32, u32, u32),
    u32,
    OccurrencePair,
    u32,
);

fn prepare_optional_sorted_u32_filter(raw_filter: Option<Vec<u32>>) -> Option<Vec<u32>> {
    raw_filter.map(|mut keys| {
        keys.sort_unstable();
        keys.dedup();
        keys
    })
}

#[pyfunction]
pub(crate) fn ptg2_read_strict_uvarint(
    encoded_bytes: &[u8],
    offset: usize,
) -> PyResult<(u64, usize)> {
    read_strict_uvarint(encoded_bytes, offset).map_err(PyValueError::new_err)
}

#[pyfunction]
#[pyo3(signature = (encoded_bytes, offset, format_version, expected_source_count=None))]
pub(crate) fn ptg2_decode_dense_source_header(
    encoded_bytes: &[u8],
    offset: usize,
    format_version: u8,
    expected_source_count: Option<i64>,
) -> PyResult<(u32, u32, usize)> {
    decode_dense_source_header(encoded_bytes, offset, format_version, expected_source_count)
        .map_err(PyValueError::new_err)
}

#[pyfunction]
pub(crate) fn ptg2_decode_dense_source_vector(
    py: Python<'_>,
    encoded_bytes: &[u8],
    offset: usize,
    entry_count: i64,
    source_count: i64,
    source_bits: i64,
) -> PyResult<(Vec<u32>, usize)> {
    py.detach(|| {
        decode_dense_source_vector(
            encoded_bytes,
            offset,
            entry_count,
            source_count,
            source_bits,
        )
    })
    .map_err(PyValueError::new_err)
}

#[pyfunction]
#[pyo3(signature = (fragment_bytes, offset, source_shape, bounds=(None, None), collect_pairs=true))]
pub(crate) fn ptg2_decode_forward_occurrences(
    py: Python<'_>,
    fragment_bytes: &[u8],
    offset: usize,
    source_shape: (i64, i64),
    bounds: (Option<u64>, Option<OccurrencePair>),
    collect_pairs: bool,
) -> PyResult<DecodedOccurrences> {
    let spec = ForwardOccurrencesSpec {
        source_count: source_shape.0,
        source_bits: source_shape.1,
        price_item_count: bounds.0,
        previous_occurrence: bounds.1,
    };
    py.detach(|| decode_forward_occurrences(fragment_bytes, offset, &spec, collect_pairs))
        .map_err(|error| PyValueError::new_err(error.tagged_message()))
}

pub(crate) type ForwardFragmentFilters = (Option<Vec<u32>>, Option<Vec<u32>>);

#[pyfunction]
#[pyo3(signature = (fragment_bytes, entry_count, bounds, cursor_state, filters=(None, None), prefix_bound=None))]
pub(crate) fn ptg2_decode_forward_fragment(
    py: Python<'_>,
    fragment_bytes: &[u8],
    entry_count: i64,
    bounds: ForwardFragmentBounds,
    cursor_state: ForwardFragmentCursorState,
    filters: ForwardFragmentFilters,
    prefix_bound: Option<(usize, bool)>,
) -> PyResult<ForwardFragmentPyResult> {
    let sorted_providers = prepare_optional_sorted_u32_filter(filters.0);
    let sorted_sources = prepare_optional_sorted_u32_filter(filters.1);
    let decoded = py
        .detach(|| {
            let spec = ForwardFragmentSpec {
                entry_count,
                expected_source_count: bounds.0,
                price_item_count: bounds.1,
                provider_key_min: bounds.2,
                provider_key_max: bounds.3,
                previous_provider_set_key: cursor_state.0,
                previous_occurrence: cursor_state.1,
                provider_filter_sorted: sorted_providers.as_deref(),
                source_filter_sorted: sorted_sources.as_deref(),
                prefix_bound,
            };
            decode_forward_fragment(fragment_bytes, &spec)
        })
        .map_err(|error| PyValueError::new_err(error.tagged_message()))?;
    Ok((
        decoded.selected_triples,
        decoded.first_triple,
        decoded.last_provider_set_key,
        decoded.last_occurrence,
        decoded.source_count,
    ))
}

pub(crate) fn register_ptg2_serving_decode(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(ptg2_read_strict_uvarint, m)?)?;
    m.add_function(wrap_pyfunction!(ptg2_decode_dense_source_header, m)?)?;
    m.add_function(wrap_pyfunction!(ptg2_decode_dense_source_vector, m)?)?;
    m.add_function(wrap_pyfunction!(ptg2_decode_forward_occurrences, m)?)?;
    m.add_function(wrap_pyfunction!(ptg2_decode_forward_fragment, m)?)?;
    Ok(())
}
