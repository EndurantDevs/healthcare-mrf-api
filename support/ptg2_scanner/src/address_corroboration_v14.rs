// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Scoring Version 14 (`V14`): captive-network & first-party operator corroboration.
//!
//! Implements Route A (first-party operator exclusivity) and Route B (unsupervised
//! captive-building) filtering, captivity selection, extended stale-doc revocation,
//! license-backed captive relocation anchors, and operator-scoped campus anchors.

use crate::address_corroboration::{haversine_miles, STALE_DOC_REVOKE_MIN_MILES};
use crate::address_corroboration_v10::quantize_f32_for_storage;
use crate::address_corroboration_v11::{
    evaluate_stale_doc_revocation_v13, V13RevokeStaleDocInput, V13StaleDocBuildingMeta,
};

pub use crate::address_corroboration_v14_gls::{
    merge_office_v13_v14, score_npi_v14, OfficeMergeInput, OfficeMergeOutcome, V14ActivePayer,
    V14BuildingInput, V14BuildingOutput,
};

pub const SMALL_SOURCE_MAX_NPIS: u64 = 2_500;
pub const ROUTE_B_MIN_SENSITIVITY_P: f64 = 0.50;
pub const FIRST_PARTY_MIN_SENSITIVITY_P: f64 = 0.45;
pub const FIRST_PARTY_EXCL_LO: f64 = 0.35;
pub const FIRST_PARTY_EXCL_HI: f64 = 1.10;
pub const FIRST_PARTY_ALPHA_OPEN: f64 = 0.85;
pub const CAPTIVE_FANOUT_FULL_MAX: u32 = 6;
pub const CAPTIVE_FANOUT_TAPER_MAX: u32 = 10;
pub const CAPTIVE_FANOUT_EXP: f64 = 0.50;
pub const CAPTIVE_RELOC_MIN_ALPHA: f64 = 0.80;
pub const CAMPUS_ANCHOR_MIN_KAPPA: f64 = 0.50;
pub const CAMPUS_ANCHOR_MAX_MILES: f64 = 0.5;
pub const W_CAMPUS: f64 = 0.65;
pub const W_STRUCT_CAPTIVE: f64 = 1.20;
pub const STRUCT_ANCHORED_SCALE: f64 = 0.35;
pub const ZERO_EV_SUPPRESS_MIN_ALPHA: f64 = 0.50;
pub const CAP_ASSIGN_ONLY_LOGIT: f64 = 0.363965;

const ROUTE_B_MIN_NPIS: u32 = 10;
const ROUTE_B_LARGE_MIN_NPIS: u32 = 25;
const ROUTE_B_MAX_AVG_OTHER: f64 = 0.45;
const ROUTE_B_FULL_KAPPA_AVG_OTHER: f64 = 0.25;
const ROUTE_B_LARGE_MIN_ELB: f64 = 0.75;
const ROUTE_B_SMALL_MIN_ELB: f64 = 0.70;
const ROUTE_B_LARGE_MIN_ANCHORED: u32 = 3;
const ROUTE_B_SMALL_MIN_ANCHORED: u32 = 2;
const ROUTE_B_LARGE_MIN_ANC_RATE: f64 = 0.05;
const ROUTE_B_SMALL_MIN_ANC_RATE: f64 = 0.10;
const ROUTE_B_MULTI_CLINIC_MIN_ENRICH: f64 = 3.0;
const ROUTE_B_FEW_CLINIC_MIN_RECALL: f64 = 0.70;
const ROUTE_B_FEW_CLINIC_LARGE_MIN_ANC_RATE: f64 = 0.10;
const ROUTE_B_FEW_CLINIC_SMALL_MIN_ANC_RATE: f64 = 0.15;
const ROUTE_B_FEW_CLINIC_LARGE_N: u32 = 100;

const LANCZOS_COEFFS: [f64; 9] = [
    0.9999999999998099,
    676.5203681218851,
    -1259.1392167224028,
    771.3234287776531,
    -176.6150291621406,
    12.507343278686905,
    -0.13857109526572012,
    9.984369578019572e-6,
    1.5056327351493116e-7,
];

/// Lanczos log-gamma accurate to IEEE-754 binary64 precision for positive `x`.
pub fn ln_gamma(x: f64) -> f64 {
    let shifted = x - 1.0;
    let mut series = LANCZOS_COEFFS[0];
    for (idx, &coeff) in LANCZOS_COEFFS.iter().enumerate().skip(1) {
        series += coeff / (shifted + idx as f64);
    }
    let shift_term = shifted + 7.5;
    0.5 * (2.0 * std::f64::consts::PI).ln() + (shifted + 0.5) * shift_term.ln() - shift_term
        + series.ln()
}

/// Modified Lentz continued fraction for the regularized incomplete beta function.
fn betacf(alpha_param: f64, beta_param: f64, x: f64) -> f64 {
    const MAX_ITERS: usize = 200;
    const EPS: f64 = 3.0e-14;
    const FPMIN: f64 = 1.0e-30;
    let qab = alpha_param + beta_param;
    let qap = alpha_param + 1.0;
    let qam = alpha_param - 1.0;
    let mut cf_c = 1.0;
    let mut cf_d = 1.0 - qab * x / qap;
    if cf_d.abs() < FPMIN {
        cf_d = FPMIN;
    }
    cf_d = 1.0 / cf_d;
    let mut cf_h = cf_d;
    for step in 1..=MAX_ITERS {
        let mf = step as f64;
        let m2 = 2.0 * mf;
        let aa_even = mf * (beta_param - mf) * x / ((qam + m2) * (alpha_param + m2));
        cf_d = 1.0 + aa_even * cf_d;
        if cf_d.abs() < FPMIN {
            cf_d = FPMIN;
        }
        cf_c = 1.0 + aa_even / cf_c;
        if cf_c.abs() < FPMIN {
            cf_c = FPMIN;
        }
        cf_d = 1.0 / cf_d;
        cf_h *= cf_d * cf_c;
        let aa_odd = -(alpha_param + mf) * (qab + mf) * x / ((alpha_param + m2) * (qap + m2));
        cf_d = 1.0 + aa_odd * cf_d;
        if cf_d.abs() < FPMIN {
            cf_d = FPMIN;
        }
        cf_c = 1.0 + aa_odd / cf_c;
        if cf_c.abs() < FPMIN {
            cf_c = FPMIN;
        }
        cf_d = 1.0 / cf_d;
        let delta = cf_d * cf_c;
        cf_h *= delta;
        if (delta - 1.0).abs() < EPS {
            break;
        }
    }
    cf_h
}

/// Regularized incomplete beta function `I_x(alpha_param, beta_param)`.
pub fn betainc(alpha_param: f64, beta_param: f64, x: f64) -> f64 {
    if x <= 0.0 {
        return 0.0;
    }
    if x >= 1.0 {
        return 1.0;
    }
    let ln_bt = ln_gamma(alpha_param + beta_param) - ln_gamma(alpha_param) - ln_gamma(beta_param)
        + alpha_param * x.ln()
        + beta_param * (1.0 - x).ln();
    let bt = ln_bt.exp();
    if x < (alpha_param + 1.0) / (alpha_param + beta_param + 2.0) {
        (bt * betacf(alpha_param, beta_param, x) / alpha_param).clamp(0.0, 1.0)
    } else {
        (1.0 - bt * betacf(beta_param, alpha_param, 1.0 - x) / beta_param).clamp(0.0, 1.0)
    }
}

/// Exact 54-step IEEE-754 bisection for the 5th-percentile lower bound of `Beta(n_solo - 1, n - n_solo + 1)`.
pub fn beta_05_lower(n_solo: u32, n_total: u32) -> f64 {
    if n_solo <= 1 || n_total <= 1 {
        return 0.0;
    }
    if n_solo >= n_total {
        return 0.05_f64.powf(1.0 / f64::from(n_total - 1));
    }
    let alpha_param = f64::from(n_solo - 1);
    let beta_param = f64::from(n_total - n_solo + 1);
    let mut lo = 0.0_f64;
    let mut hi = 1.0_f64;
    for _ in 0..54 {
        let mid = 0.5 * (lo + hi);
        if betainc(alpha_param, beta_param, mid) < 0.05 {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    0.5 * (lo + hi)
}

/// Evaluated Route B captive-building metrics after filtering.
#[derive(Debug, Clone, PartialEq)]
pub struct CaptiveBuildingDecision {
    pub avg_other_families: f64,
    pub enrichment_ratio: f64,
    pub kappa_bldg: f64,
}

fn is_route_b_enrichment_valid(
    n_family_npis: u32,
    n_anchored: u32,
    anc_rate: f64,
    a_pool_eff: u64,
    u_eff: u64,
    enrichment_ratio: f64,
) -> bool {
    if u64::from(n_family_npis) * 4 <= u_eff {
        return enrichment_ratio >= ROUTE_B_MULTI_CLINIC_MIN_ENRICH;
    }
    let recall = f64::from(n_anchored) / (a_pool_eff as f64);
    let min_rate = if n_family_npis >= ROUTE_B_FEW_CLINIC_LARGE_N {
        ROUTE_B_FEW_CLINIC_LARGE_MIN_ANC_RATE
    } else {
        ROUTE_B_FEW_CLINIC_SMALL_MIN_ANC_RATE
    };
    recall >= ROUTE_B_FEW_CLINIC_MIN_RECALL && anc_rate >= min_rate
}

/// Evaluate whether a `(base_building_key, family_key)` candidate qualifies under Route B.
pub fn evaluate_route_b_candidate(
    n_family_npis: u32,
    n_solo_npis: u32,
    sum_other_families: u64,
    n_anchored: u32,
    a_pool_count: u64,
    u_fs_count: u64,
) -> Option<CaptiveBuildingDecision> {
    if n_family_npis < ROUTE_B_MIN_NPIS {
        return None;
    }
    let n_f = f64::from(n_family_npis);
    let avg_other = (sum_other_families as f64) / n_f;
    if avg_other >= ROUTE_B_MAX_AVG_OTHER {
        return None;
    }
    let anc_rate = f64::from(n_anchored) / n_f;
    let e_lb = beta_05_lower(n_solo_npis, n_family_npis);
    let is_size_valid = if n_family_npis >= ROUTE_B_LARGE_MIN_NPIS {
        e_lb >= ROUTE_B_LARGE_MIN_ELB
            && n_anchored >= ROUTE_B_LARGE_MIN_ANCHORED
            && anc_rate >= ROUTE_B_LARGE_MIN_ANC_RATE
    } else {
        e_lb >= ROUTE_B_SMALL_MIN_ELB
            && n_anchored >= ROUTE_B_SMALL_MIN_ANCHORED
            && anc_rate >= ROUTE_B_SMALL_MIN_ANC_RATE
    };
    if !is_size_valid {
        return None;
    }
    let a_pool_eff = a_pool_count.max(u64::from(n_anchored));
    let u_eff = u_fs_count.max(u64::from(n_family_npis));
    let enrichment_ratio = (f64::from(n_anchored) * (u_eff as f64)) / ((a_pool_eff as f64) * n_f);
    if !is_route_b_enrichment_valid(
        n_family_npis,
        n_anchored,
        anc_rate,
        a_pool_eff,
        u_eff,
        enrichment_ratio,
    ) {
        return None;
    }
    let raw_kappa = ((ROUTE_B_MAX_AVG_OTHER - avg_other)
        / (ROUTE_B_MAX_AVG_OTHER - ROUTE_B_FULL_KAPPA_AVG_OTHER))
        .clamp(0.0, 1.0);
    let kappa_bldg = quantize_f32_for_storage(raw_kappa);
    (kappa_bldg > 0.0).then(|| CaptiveBuildingDecision {
        avg_other_families: quantize_f32_for_storage(avg_other),
        enrichment_ratio: quantize_f32_for_storage(enrichment_ratio),
        kappa_bldg,
    })
}

/// Inputs for computing per-(building, parent) captivity `(kappa_p, alpha_p)`.
#[derive(Debug, Clone, Copy)]
pub struct PayerCaptivityInput {
    pub has_street_row: bool,
    pub is_informative: bool,
    pub n_locs: u32,
    pub n_npis: u64,
    pub sensitivity_p: f64,
    pub captive_kappa_bldg: f64,
    pub is_first_party_obs: bool,
    pub source_avg_other_families: Option<f64>,
}

/// Compute per-(building, parent) `(kappa_p, alpha_p)` with fanout taper and source exclusivity.
pub fn compute_payer_captivity(input: &PayerCaptivityInput) -> (f64, f64) {
    if !input.has_street_row || !input.is_informative {
        return (0.0, 0.0);
    }
    let phi = if input.n_locs <= CAPTIVE_FANOUT_FULL_MAX {
        1.0
    } else if input.n_locs <= CAPTIVE_FANOUT_TAPER_MAX {
        (f64::from(CAPTIVE_FANOUT_FULL_MAX) / f64::from(input.n_locs)).powf(CAPTIVE_FANOUT_EXP)
    } else {
        0.0
    };
    if phi <= 0.0 {
        return (0.0, 0.0);
    }
    let k_bldg = if input.n_npis > 0 && input.sensitivity_p >= ROUTE_B_MIN_SENSITIVITY_P {
        input.captive_kappa_bldg.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let (k_fp, a_fp) = if input.is_first_party_obs
        && input.n_npis > 0
        && input.sensitivity_p >= FIRST_PARTY_MIN_SENSITIVITY_P
    {
        let avg_other = input.source_avg_other_families.unwrap_or(0.0);
        let w_excl = ((FIRST_PARTY_EXCL_HI - avg_other)
            / (FIRST_PARTY_EXCL_HI - FIRST_PARTY_EXCL_LO))
            .clamp(0.0, 1.0);
        let alpha_fp = if w_excl >= 0.50 {
            1.0
        } else {
            FIRST_PARTY_ALPHA_OPEN
        };
        (w_excl, alpha_fp)
    } else {
        (0.0, 0.0)
    };
    (phi * k_bldg.max(k_fp), phi * k_bldg.max(a_fp))
}

/// Selected per-building captivity summary.
#[derive(Debug, Clone, Copy, Default)]
pub struct BuildingCaptivity {
    pub kappa_b: f64,
    pub alpha_b: f64,
    pub capt_parent_id: Option<u16>,
}

/// Select the winning `(kappa_b, alpha_b, capt_parent_id)` maximizing `(alpha_p, kappa_p)`
/// with deterministic tie-break on lexicographically smallest `parent_key`.
pub fn select_building_captivity(candidates: &[(u16, &str, f64, f64)]) -> BuildingCaptivity {
    let mut best: Option<(u16, &str, f64, f64)> = None;
    for &(pid, pname, kappa_p, alpha_p) in candidates {
        if alpha_p <= 0.0 {
            continue;
        }
        let is_better = match best {
            None => true,
            Some((_, best_name, best_k, best_a)) => {
                alpha_p > best_a
                    || (alpha_p == best_a
                        && (kappa_p > best_k || (kappa_p == best_k && pname < best_name)))
            }
        };
        if is_better {
            best = Some((pid, pname, kappa_p, alpha_p));
        }
    }
    match best {
        Some((pid, _, kappa_b, alpha_b)) => BuildingCaptivity {
            kappa_b,
            alpha_b,
            capt_parent_id: Some(pid),
        },
        None => BuildingCaptivity::default(),
    }
}

/// Per-building metadata for V14 extended stale-`cms_doctors` revocation.
#[derive(Debug, Clone)]
pub struct V14StaleDocBuildingMeta {
    pub has_pri: bool,
    pub has_doc: bool,
    pub geo: Option<(f64, f64)>,
    pub state: [u8; 2],
    pub positive_family_count: u32,
    pub alpha_b: f64,
}

/// NPI-level inputs for V14 extended stale-`cms_doctors` revocation.
pub struct V14RevokeStaleDocInput<'a> {
    pub buildings: &'a [V14StaleDocBuildingMeta],
    pub is_organization: bool,
    pub should_revoke_stale_pri: bool,
    pub is_telehealth_specialty: bool,
    pub has_recent_registry_6m: bool,
    pub has_recent_registry_12m: bool,
    pub primary_license_states: &'a [[u8; 2]],
}

fn apply_captive_stale_doc_revocation(input: &V14RevokeStaleDocInput<'_>, revoked: &mut [bool]) {
    let pri_geos: Vec<(f64, f64)> = input
        .buildings
        .iter()
        .filter(|bm| bm.has_pri)
        .filter_map(|bm| bm.geo)
        .collect();
    if pri_geos.is_empty() {
        return;
    }
    let pri_states: Vec<[u8; 2]> = input
        .buildings
        .iter()
        .filter(|bm| bm.has_pri && bm.state != [0, 0])
        .map(|bm| bm.state)
        .collect();
    for (idx, bm) in input.buildings.iter().enumerate() {
        if revoked[idx] || !bm.has_doc || bm.has_pri {
            continue;
        }
        let Some((lat, lon)) = bm.geo else {
            continue;
        };
        if bm.state != [0, 0]
            && (pri_states.contains(&bm.state) || input.primary_license_states.contains(&bm.state))
        {
            continue;
        }
        let min_dist = pri_geos
            .iter()
            .map(|&(pla, plo)| haversine_miles(lat, lon, pla, plo))
            .fold(f64::INFINITY, f64::min);
        if min_dist >= STALE_DOC_REVOKE_MIN_MILES {
            revoked[idx] = true;
        }
    }
}

/// Evaluate V14 stale-`cms_doctors` revocation: V13 rules plus single-primary captive gate.
pub fn evaluate_stale_doc_revocation_v14(input: &V14RevokeStaleDocInput<'_>) -> Vec<bool> {
    let v13_bldgs: Vec<V13StaleDocBuildingMeta> = input
        .buildings
        .iter()
        .map(|bm| V13StaleDocBuildingMeta {
            has_pri: bm.has_pri,
            has_doc: bm.has_doc,
            geo: bm.geo,
            state: bm.state,
            positive_family_count: bm.positive_family_count,
        })
        .collect();
    let mut revoked = evaluate_stale_doc_revocation_v13(&V13RevokeStaleDocInput {
        buildings: &v13_bldgs,
        is_organization: input.is_organization,
        revoke_stale_pri: input.should_revoke_stale_pri,
        is_telehealth_specialty: input.is_telehealth_specialty,
        has_recent_registry_6m: input.has_recent_registry_6m,
        has_recent_registry_12m: input.has_recent_registry_12m,
        primary_license_states: input.primary_license_states,
    });
    if input.is_organization
        || input.should_revoke_stale_pri
        || input.is_telehealth_specialty
        || !input.has_recent_registry_12m
        || input.primary_license_states.is_empty()
    {
        return revoked;
    }
    let has_captive_pri_gate = input.buildings.iter().any(|bm| {
        bm.has_pri
            && bm.state != [0, 0]
            && input.primary_license_states.contains(&bm.state)
            && bm.alpha_b >= CAPTIVE_RELOC_MIN_ALPHA
            && bm.positive_family_count >= 1
    });
    if has_captive_pri_gate {
        apply_captive_stale_doc_revocation(input, &mut revoked);
    }
    revoked
}

/// Building metadata for license-backed captive relocation anchors.
#[derive(Debug, Clone, Copy)]
pub struct V14RelocBuilding {
    pub alpha_b: f64,
    pub state: [u8; 2],
    pub geo: Option<(f64, f64)>,
}

/// NPI flags gating V14 license-backed captive relocation anchor extension.
pub struct V14RelocContext<'a> {
    pub is_organization: bool,
    pub has_recent_registry: bool,
    pub has_any_recent_pri: bool,
    pub primary_license_states: &'a [[u8; 2]],
}

/// Select V14 pre-relocation distance anchors, treating 1-payer `cms_doctors`/`pecos_ffs`
/// buildings with `alpha_b >= CAPTIVE_RELOC_MIN_ALPHA` as corroborated medical anchors.
pub fn select_distance_anchors_v14(
    candidates: &[crate::address_corroboration::DistanceAnchorCandidate],
    alphas: &[f64],
    drop_stale_pri: bool,
) -> (Vec<(f64, f64)>, Vec<bool>, bool) {
    let min_payers = crate::address_corroboration::ANCHOR_CORROBORATION_MIN_PAYERS;
    let is_corr = |idx: usize, pos_cnt: u32| -> bool {
        pos_cnt >= min_payers || alphas.get(idx).copied().unwrap_or(0.0) >= CAPTIVE_RELOC_MIN_ALPHA
    };
    let has_pri_geo = candidates.iter().any(|c| c.has_pri && c.geo.is_some());
    let has_doc_geo = candidates.iter().any(|c| c.has_doc && c.geo.is_some());
    let has_corr_doc_geo = candidates
        .iter()
        .enumerate()
        .any(|(i, c)| c.has_doc && c.geo.is_some() && is_corr(i, c.positive_payer_count));
    let has_corr_pecos_geo = candidates
        .iter()
        .enumerate()
        .any(|(i, c)| c.has_pecos && c.geo.is_some() && is_corr(i, c.positive_payer_count));

    let mut anchor_geos = Vec::new();
    let mut is_anchor = Vec::with_capacity(candidates.len());
    for (idx, cand) in candidates.iter().enumerate() {
        let alpha_b = alphas.get(idx).copied().unwrap_or(0.0);
        let is_captive_pecos =
            cand.has_pecos && cand.geo.is_some() && alpha_b >= CAPTIVE_RELOC_MIN_ALPHA;
        let anchored = if is_captive_pecos {
            true
        } else if drop_stale_pri && has_corr_doc_geo {
            cand.has_doc && cand.geo.is_some() && is_corr(idx, cand.positive_payer_count)
        } else if drop_stale_pri && has_corr_pecos_geo {
            cand.has_pecos && cand.geo.is_some() && is_corr(idx, cand.positive_payer_count)
        } else if drop_stale_pri {
            false
        } else if has_pri_geo {
            cand.has_pri
                || (cand.geo.is_some() && cand.has_doc && is_corr(idx, cand.positive_payer_count))
        } else if has_doc_geo {
            cand.has_doc && cand.geo.is_some()
        } else {
            cand.has_pecos && cand.geo.is_some()
        };
        is_anchor.push(anchored);
        if anchored && let Some(point) = cand.geo {
            anchor_geos.push(point);
        }
    }
    (anchor_geos, is_anchor, drop_stale_pri)
}

/// Extend V14 distance anchors with license-backed captive buildings when registry is not recent.
pub fn extend_anchor_geos_v14(
    buildings: &[V14RelocBuilding],
    ctx: &V14RelocContext<'_>,
    anchor_geos: &mut Vec<(f64, f64)>,
    is_anchor_flags: &mut [bool],
    anchor_states: &mut Vec<[u8; 2]>,
) {
    if ctx.is_organization
        || ctx.has_recent_registry
        || ctx.has_any_recent_pri
        || ctx.primary_license_states.is_empty()
    {
        return;
    }
    for (idx, bm) in buildings.iter().enumerate() {
        if bm.alpha_b < CAPTIVE_RELOC_MIN_ALPHA
            || bm.state == [0, 0]
            || !ctx.primary_license_states.contains(&bm.state)
        {
            continue;
        }
        if !anchor_states.contains(&bm.state) {
            anchor_states.push(bm.state);
        }
        if let Some(point) = bm.geo {
            anchor_geos.push(point);
            is_anchor_flags[idx] = true;
        }
    }
}

/// Building metadata for operator-scoped campus anchor detection (`<= 0.5 mi`).
#[derive(Debug, Clone)]
pub struct V14CampusBuilding {
    pub eff_is_anchored: bool,
    pub has_street_row: bool,
    pub kappa_b: f64,
    pub state: [u8; 2],
    pub geo: Option<(f64, f64)>,
    pub pos_families: Vec<u16>,
}

/// Identify non-anchored street buildings within 0.5 miles (same state) of an operator-scoped anchor.
pub fn detect_campus_anchors_v14(buildings: &[V14CampusBuilding]) -> Vec<bool> {
    let mut flags = vec![false; buildings.len()];
    for (idx, bldg) in buildings.iter().enumerate() {
        if bldg.eff_is_anchored
            || !bldg.has_street_row
            || bldg.kappa_b < CAMPUS_ANCHOR_MIN_KAPPA
            || bldg.pos_families.is_empty()
            || bldg.state == [0, 0]
        {
            continue;
        }
        let Some((lat, lon)) = bldg.geo else {
            continue;
        };
        let has_campus_anchor = buildings.iter().any(|anc| {
            anc.eff_is_anchored
                && anc.state == bldg.state
                && !anc.pos_families.is_empty()
                && anc.geo.is_some_and(|(alat, alon)| {
                    haversine_miles(lat, lon, alat, alon) <= CAMPUS_ANCHOR_MAX_MILES
                })
                && anc
                    .pos_families
                    .iter()
                    .all(|fam| bldg.pos_families.contains(fam))
        });
        flags[idx] = has_campus_anchor;
    }
    flags
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::address_corroboration::DistanceAnchorCandidate;

    #[test]
    fn captive_pecos_anchor_independent_of_doc() {
        let cands = vec![
            DistanceAnchorCandidate {
                has_pri: false,
                has_recent_pri: false,
                has_doc: true,
                has_pecos: false,
                positive_payer_count: 1,
                geo: Some((35.46, -97.51)),
            },
            DistanceAnchorCandidate {
                has_pri: false,
                has_recent_pri: false,
                has_doc: false,
                has_pecos: true,
                positive_payer_count: 1,
                geo: Some((36.75, -95.95)),
            },
        ];
        let (geos_cap, flags_cap, _) = select_distance_anchors_v14(&cands, &[0.0, 0.80], false);
        assert_eq!(flags_cap, vec![true, true]);
        assert_eq!(geos_cap.len(), 2);
        let (geos_open, flags_open, _) = select_distance_anchors_v14(&cands, &[0.0, 0.79], false);
        assert_eq!(flags_open, vec![true, false]);
        assert_eq!(geos_open.len(), 1);
    }
}
