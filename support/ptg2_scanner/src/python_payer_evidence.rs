use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

pub(crate) type PayerDescription = (Option<String>, Option<String>, Option<String>);
pub(crate) type PayerObservation = (
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
pub(crate) type PayerPage = (
    Vec<(i64, String, usize)>,
    Vec<PayerDescription>,
    usize,
    usize,
);

pub(crate) type PayerObservationV2 = (
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
pub(crate) type PayerPageV2 = (
    Vec<(i64, String, usize, Option<String>)>,
    Vec<PayerDescription>,
    usize,
    usize,
);

pub(crate) type PayerObservationV3 = (
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
pub(crate) type PayerPageV3 = (
    Vec<(i64, String, String, usize, Option<String>)>,
    Vec<PayerDescription>,
    usize,
    usize,
);

/// Normalize a bounded page, keeping the original payer fields for SQL collation
/// and exact parent resolution. The caller retains the published calibration.
#[pyfunction]
pub(crate) fn prepare_payer_evidence_v1(
    py: Python<'_>,
    rows: Vec<PayerObservation>,
) -> PyResult<PayerPage> {
    use crate::address_corroboration::normalize_building_key;
    use std::collections::{HashMap, HashSet};

    if rows.len() > 2048 {
        return Err(PyValueError::new_err(
            "payer evidence page exceeds row limit",
        ));
    }
    Ok(py.detach(move || {
        let mut descriptions = Vec::new();
        let mut ids = HashMap::new();
        let mut pairs = HashSet::with_capacity(rows.len());
        let mut filtered = 0;
        let mut duplicates = 0;
        for (npi, line, zip, fallback, org, api, group) in rows {
            let Some(building) =
                normalize_building_key(line.as_deref(), zip.as_deref(), fallback.as_deref())
            else {
                filtered += 1;
                continue;
            };
            let id = ids.entry((org, api, group)).or_insert_with_key(|fields| {
                descriptions.push(fields.clone());
                descriptions.len() - 1
            });
            if !pairs.insert((npi, building, *id)) {
                duplicates += 1;
            }
        }
        (
            pairs.into_iter().collect(),
            descriptions,
            filtered,
            duplicates,
        )
    }))
}

/// Normalize a bounded page carrying optional exact ``address_key`` for V8 exact-office support.
#[pyfunction]
pub(crate) fn prepare_payer_evidence_v2(
    py: Python<'_>,
    rows: Vec<PayerObservationV2>,
) -> PyResult<PayerPageV2> {
    use crate::address_corroboration::normalize_building_key;
    use std::collections::{HashMap, HashSet};

    if rows.len() > 2048 {
        return Err(PyValueError::new_err(
            "payer evidence page exceeds row limit",
        ));
    }
    Ok(py.detach(move || {
        let mut descriptions = Vec::new();
        let mut ids = HashMap::new();
        let mut pairs = HashSet::with_capacity(rows.len());
        let mut filtered = 0;
        let mut duplicates = 0;
        for (npi, line, zip, fallback, address_key, org, api, group) in rows {
            let Some(building) =
                normalize_building_key(line.as_deref(), zip.as_deref(), fallback.as_deref())
            else {
                filtered += 1;
                continue;
            };
            let id = ids.entry((org, api, group)).or_insert_with_key(|fields| {
                descriptions.push(fields.clone());
                descriptions.len() - 1
            });
            let normalized_key = address_key
                .map(|raw| raw.trim().to_ascii_lowercase())
                .filter(|key| !key.is_empty());
            if !pairs.insert((npi, building, *id, normalized_key)) {
                duplicates += 1;
            }
        }
        (
            pairs.into_iter().collect(),
            descriptions,
            filtered,
            duplicates,
        )
    }))
}

/// Normalize a bounded page for V9 carrying `compat_sig`, exact `address_key`, and filtering mailboxes.
#[pyfunction]
pub(crate) fn prepare_payer_evidence_v3(
    py: Python<'_>,
    rows: Vec<PayerObservationV3>,
) -> PyResult<PayerPageV3> {
    use crate::address_building_key::normalize_building_key_and_compat_with_line2;
    use crate::address_corroboration_sites::is_mailbox_lines;
    use std::collections::{HashMap, HashSet};

    if rows.len() > 2048 {
        return Err(PyValueError::new_err(
            "payer evidence page exceeds row limit",
        ));
    }
    Ok(py.detach(move || {
        let mut descriptions = Vec::new();
        let mut ids = HashMap::new();
        let mut pairs = HashSet::with_capacity(rows.len());
        let mut filtered = 0;
        let mut duplicates = 0;
        for (npi, line, line2, zip, fallback, address_key, org, api, group) in rows {
            if is_mailbox_lines(line.as_deref(), line2.as_deref()) {
                filtered += 1;
                continue;
            }
            let (Some(building), compat_sig) = normalize_building_key_and_compat_with_line2(
                line.as_deref(),
                line2.as_deref(),
                zip.as_deref(),
                fallback.as_deref(),
            ) else {
                filtered += 1;
                continue;
            };
            let id = ids.entry((org, api, group)).or_insert_with_key(|fields| {
                descriptions.push(fields.clone());
                descriptions.len() - 1
            });
            let normalized_key = address_key
                .map(|raw| raw.trim().to_ascii_lowercase())
                .filter(|key| !key.is_empty());
            if !pairs.insert((npi, building, compat_sig, *id, normalized_key)) {
                duplicates += 1;
            }
        }
        (
            pairs.into_iter().collect(),
            descriptions,
            filtered,
            duplicates,
        )
    }))
}
