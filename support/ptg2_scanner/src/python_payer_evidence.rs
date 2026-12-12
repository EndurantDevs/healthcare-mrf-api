type PayerDescription = (Option<String>, Option<String>, Option<String>);
type PayerObservation = (
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
type PayerPage = (
    Vec<(i64, String, usize)>,
    Vec<PayerDescription>,
    usize,
    usize,
);

/// Normalize a bounded page, keeping the original payer fields for SQL collation
/// and exact parent resolution. The caller retains the published calibration.
#[pyfunction]
fn prepare_payer_evidence_v1(py: Python<'_>, rows: Vec<PayerObservation>) -> PyResult<PayerPage> {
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
