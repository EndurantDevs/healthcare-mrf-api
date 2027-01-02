use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

#[pyfunction]
#[pyo3(signature = (first_line=None, postal_code=None, fallback_key=None))]
pub(crate) fn v5_normalize_building_key(
    first_line: Option<&str>,
    postal_code: Option<&str>,
    fallback_key: Option<&str>,
) -> Option<String> {
    crate::address_corroboration::normalize_building_key(first_line, postal_code, fallback_key)
}

#[pyfunction]
#[pyo3(signature = (first_line=None, postal_code=None, fallback_key=None))]
pub(crate) fn v5_normalize_building_key_and_compat(
    first_line: Option<&str>,
    postal_code: Option<&str>,
    fallback_key: Option<&str>,
) -> (Option<String>, String) {
    crate::address_building_key::normalize_building_key_and_compat(
        first_line,
        postal_code,
        fallback_key,
    )
}

#[pyfunction]
#[pyo3(signature = (org_name=None, api_base=None, registry_group_name=None))]
pub(crate) fn v5_normalize_payer_parent_key(
    org_name: Option<&str>,
    api_base: Option<&str>,
    registry_group_name: Option<&str>,
) -> String {
    crate::address_corroboration::normalize_payer_parent_key(
        org_name,
        api_base,
        registry_group_name,
    )
}

#[pyfunction]
pub(crate) fn v11_score_npi_gls_json(payload_json: &str) -> PyResult<String> {
    #[derive(serde::Deserialize)]
    struct PyActivePayer {
        channel: String,
        parent_key: String,
        family_key: String,
        n_locs: u32,
        p: f64,
        q: f64,
        llr_pos: f64,
        llr_neg: f64,
        #[serde(default)]
        n_npis: u64,
        #[serde(default)]
        covered_states: Vec<String>,
        #[serde(default)]
        npi_states: Vec<String>,
    }
    #[derive(serde::Deserialize)]
    struct PyBuilding {
        has_cms_doctors: bool,
        has_pecos_ffs: bool,
        eff_has_nppes_primary: bool,
        has_recent_nppes_primary: bool,
        has_street_row: bool,
        state: Option<String>,
        distance_to_anchor_miles: Option<f64>,
        is_distance_anchor: bool,
        moved_out_of_state: bool,
        present_payer_indices: Vec<usize>,
    }
    #[derive(serde::Deserialize)]
    struct PyNpiInput {
        buildings: Vec<PyBuilding>,
        active_payers: Vec<PyActivePayer>,
        n_doc_bldgs: u32,
        n_pecos_bldgs: u32,
        eff_has_pri_any: bool,
        is_organization: bool,
    }
    #[derive(serde::Serialize)]
    struct PyBuildingOut {
        guard_logit: f64,
        pre_suite_logit: f64,
        eff_is_anchored: bool,
        complete_debits: std::collections::BTreeMap<String, f64>,
    }

    let parsed: PyNpiInput = serde_json::from_str(payload_json)
        .map_err(|err| PyValueError::new_err(format!("invalid V11 GLS input JSON: {err}")))?;
    let parse_st = |s: Option<&str>| -> [u8; 2] {
        let bytes = s.unwrap_or("").trim().as_bytes();
        if bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1].is_ascii_alphabetic() {
            [bytes[0].to_ascii_uppercase(), bytes[1].to_ascii_uppercase()]
        } else {
            [0, 0]
        }
    };

    let payer_ch = |ch_str: &str| -> u8 {
        if ch_str.eq_ignore_ascii_case("m") {
            b'm'
        } else {
            b'f'
        }
    };
    let mut order: Vec<usize> = (0..parsed.active_payers.len()).collect();
    order.sort_by(|&a, &b| {
        let pa = &parsed.active_payers[a];
        let pb = &parsed.active_payers[b];
        (payer_ch(&pa.channel), pa.parent_key.as_str(), a).cmp(&(
            payer_ch(&pb.channel),
            pb.parent_key.as_str(),
            b,
        ))
    });
    let mut old_to_new = vec![0usize; parsed.active_payers.len()];
    for (new_idx, &orig_idx) in order.iter().enumerate() {
        old_to_new[orig_idx] = new_idx;
    }
    let distinct_fams: std::collections::BTreeSet<&str> = parsed
        .active_payers
        .iter()
        .map(|p| p.family_key.as_str())
        .collect();
    let mut fam_ids: std::collections::HashMap<&str, u16> =
        std::collections::HashMap::with_capacity(distinct_fams.len());
    for (fam_idx, fam_name) in distinct_fams.into_iter().enumerate() {
        let fam_u16 = u16::try_from(fam_idx)
            .map_err(|_| PyValueError::new_err("too many echo families for V11 GLS helper"))?;
        fam_ids.insert(fam_name, fam_u16);
    }
    let mut active = Vec::with_capacity(parsed.active_payers.len());
    let mut parent_names = Vec::with_capacity(parsed.active_payers.len());
    let mut cov_by_idx: Vec<Vec<[u8; 2]>> = Vec::with_capacity(parsed.active_payers.len());
    let mut npi_st_by_idx: Vec<Vec<[u8; 2]>> = Vec::with_capacity(parsed.active_payers.len());
    for (new_idx, &orig_idx) in order.iter().enumerate() {
        let p = &parsed.active_payers[orig_idx];
        let pid = u16::try_from(new_idx)
            .map_err(|_| PyValueError::new_err("too many active payers for V11 GLS helper"))?;
        let fam_id = fam_ids[p.family_key.as_str()];
        let rel = crate::address_corroboration::SourceReliability {
            p: p.p,
            q: p.q,
            avg_locs_per_npi: 1.0,
            n_npis: p.n_npis,
            llr_pos: p.llr_pos,
            llr_neg: p.llr_neg,
        };
        let ch = payer_ch(&p.channel);
        active.push(crate::address_corroboration_v11::V11ActivePayer {
            channel: ch,
            parent_id: pid,
            family_id: fam_id,
            n_locs: p.n_locs.max(1),
            rel,
            is_informative: crate::address_corroboration_v11::is_informative_source(rel),
        });
        parent_names.push(p.parent_key.as_str());
        cov_by_idx.push(
            p.covered_states
                .iter()
                .map(|s| parse_st(Some(s)))
                .filter(|&st| st != [0, 0])
                .collect(),
        );
        npi_st_by_idx.push(
            p.npi_states
                .iter()
                .map(|s| parse_st(Some(s)))
                .filter(|&st| st != [0, 0])
                .collect(),
        );
    }
    let mut bldgs = Vec::with_capacity(parsed.buildings.len());
    for b in &parsed.buildings {
        let st = parse_st(b.state.as_deref());
        if let Some(d) = b.distance_to_anchor_miles
            && !d.is_finite()
        {
            return Err(PyValueError::new_err(
                "distance_to_anchor_miles must be finite",
            ));
        }
        let mut remapped_present = Vec::with_capacity(b.present_payer_indices.len());
        for &orig_p_idx in &b.present_payer_indices {
            if orig_p_idx >= old_to_new.len() {
                return Err(PyValueError::new_err(format!(
                    "present_payer_indices element {orig_p_idx} out of range for {} active payers",
                    active.len()
                )));
            }
            let p_idx = old_to_new[orig_p_idx];
            remapped_present.push(p_idx);
            if st != [0, 0] && !npi_st_by_idx[p_idx].contains(&st) {
                npi_st_by_idx[p_idx].push(st);
            }
        }
        bldgs.push(crate::address_corroboration_v11::V11BuildingInput {
            has_cms_doctors: b.has_cms_doctors,
            has_pecos_ffs: b.has_pecos_ffs,
            eff_has_nppes_primary: b.eff_has_nppes_primary,
            has_recent_nppes_primary: b.has_recent_nppes_primary,
            has_street_row: b.has_street_row,
            state: st,
            distance_to_anchor_miles: b.distance_to_anchor_miles,
            is_distance_anchor: b.is_distance_anchor,
            moved_out_of_state: b.moved_out_of_state,
            present_payer_indices: remapped_present,
        });
    }
    let scored = crate::address_corroboration_v11::score_npi_v11(
        &bldgs,
        &active,
        parsed.n_doc_bldgs,
        parsed.n_pecos_bldgs,
        parsed.eff_has_pri_any,
        parsed.is_organization,
        |_ch, pid, st| {
            let idx = pid as usize;
            crate::address_corroboration::should_skip_regional_silence(
                st,
                &cov_by_idx[idx],
                active[idx].rel.n_npis,
                &npi_st_by_idx[idx],
            )
        },
    );
    let out: Vec<PyBuildingOut> = scored
        .into_iter()
        .map(|b| {
            let mut debits = std::collections::BTreeMap::new();
            for (_ch, pid, debit) in b.complete_debits {
                debits.insert(parent_names[pid as usize].to_owned(), debit);
            }
            PyBuildingOut {
                guard_logit: b.guard_logit,
                pre_suite_logit: b.pre_suite_logit,
                eff_is_anchored: b.eff_is_anchored,
                complete_debits: debits,
            }
        })
        .collect();
    serde_json::to_string(&out)
        .map_err(|err| PyRuntimeError::new_err(format!("failed to serialize V11 output: {err}")))
}

#[pyfunction]
pub(crate) fn address_corroboration_scoring_version() -> u32 {
    crate::address_corroboration::SCORING_VERSION
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corroboration_helpers_and_v11_gls_bridge_roundtrip_and_validate() {
        assert_eq!(
            address_corroboration_scoring_version(),
            crate::address_corroboration::SCORING_VERSION
        );
        let key = v5_normalize_building_key(Some("123 Main St Ste 100"), Some("78701"), None);
        assert!(key.is_some());
        let (key_compat, compat) =
            v5_normalize_building_key_and_compat(Some("123 Main St Ste 100"), Some("78701"), None);
        assert_eq!(key_compat, key);
        assert!(!compat.is_empty());
        assert!(!v5_normalize_payer_parent_key(
            Some("Example Health Plan"),
            Some("https://fhir.example.org/r4"),
            None,
        )
        .is_empty());

        Python::initialize();
        Python::attach(|py| {
            let payload = serde_json::json!({
                "buildings": [
                    {
                        "has_cms_doctors": true,
                        "has_pecos_ffs": true,
                        "eff_has_nppes_primary": true,
                        "has_recent_nppes_primary": true,
                        "has_street_row": true,
                        "state": "tx",
                        "distance_to_anchor_miles": 0.0,
                        "is_distance_anchor": true,
                        "moved_out_of_state": false,
                        "present_payer_indices": [0, 1]
                    },
                    {
                        "has_cms_doctors": false,
                        "has_pecos_ffs": false,
                        "eff_has_nppes_primary": false,
                        "has_recent_nppes_primary": false,
                        "has_street_row": true,
                        "state": null,
                        "distance_to_anchor_miles": 12.5,
                        "is_distance_anchor": false,
                        "moved_out_of_state": false,
                        "present_payer_indices": [1]
                    }
                ],
                "active_payers": [
                    {
                        "channel": "m",
                        "parent_key": "payer_b",
                        "family_key": "fam_b",
                        "n_locs": 2,
                        "p": 0.85,
                        "q": 0.05,
                        "llr_pos": 2.0,
                        "llr_neg": -1.5,
                        "n_npis": 500,
                        "covered_states": ["TX", "bad"],
                        "npi_states": ["TX"]
                    },
                    {
                        "channel": "f",
                        "parent_key": "payer_a",
                        "family_key": "fam_a",
                        "n_locs": 0,
                        "p": 0.80,
                        "q": 0.10,
                        "llr_pos": 1.8,
                        "llr_neg": -1.0,
                        "n_npis": 500,
                        "covered_states": ["TX"],
                        "npi_states": []
                    }
                ],
                "n_doc_bldgs": 1,
                "n_pecos_bldgs": 1,
                "eff_has_pri_any": true,
                "is_organization": false
            });
            let out_json = v11_score_npi_gls_json(&payload.to_string()).unwrap();
            let scored: serde_json::Value = serde_json::from_str(&out_json).unwrap();
            assert_eq!(scored.as_array().unwrap().len(), 2);

            let bad_json = v11_score_npi_gls_json("{").unwrap_err();
            assert!(bad_json.is_instance_of::<PyValueError>(py));

            let mut out_of_range = payload.clone();
            out_of_range["buildings"][0]["present_payer_indices"] = serde_json::json!([99]);
            let bad_idx = v11_score_npi_gls_json(&out_of_range.to_string()).unwrap_err();
            assert!(bad_idx.is_instance_of::<PyValueError>(py));
        });
    }
}
