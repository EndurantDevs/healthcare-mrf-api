//! Scoring Version 11 (`V11`, Two-Level GLS `GLS-B`): scale-invariant
//! two-level correlated-evidence scoring (`1' R^{-1} e`), family-based
//! hardened stale-primary revocation, continuous soft competition gap, and
//! exact O(1) Sherman-Morrison monotonic leave-one-payer-out (LOO) debits.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::address_corroboration::{
    best_street_office_logit, extreme_fanout_multiplier, geo_distance_logit, haversine_miles,
    saturate_negative_llr, SourceReliability, ANCHOR_CORROBORATION_MIN_PAYERS, COMPETITION_GAMMA,
    COMPETITION_M0, DOC_FANOUT_EXP, EXTREME_FANOUT_FREE_LOCS, GEO_NEAR_MILES, GLS_RHO0, GLS_RHO1,
    LOGIT_CLAMP, PECOS_FANOUT_EXP, STALE_DOC_REVOKE_ESTABLISHED_MAX_EXCESS_FAMILIES,
    STALE_DOC_REVOKE_MIN_MILES, V5_LOGIT_BIAS, W_CMS_DOCTORS, W_CMS_DOCTORS_ABSENT,
    W_NPPES_PRIMARY, W_NPPES_PRIMARY_ABSENT, W_PECOS_FFS, W_PECOS_FFS_CO_BONUS,
    W_RECENT_PRIMARY_HERE, ZERO_EVIDENCE_PENALTY, ZERO_WINNER_LOGIT_THRESHOLD,
    ZERO_WINNER_MIN_ANCHORED_POS_FAMILIES, ZERO_WINNER_MIN_POS_FAMILIES, ZERO_WINNER_PN_DAMP,
};
use crate::address_corroboration_v10::{
    STALE_PRIMARY_REVOKE_FAR_MILES, STALE_PRIMARY_REVOKE_LOCAL_ZERO_MIN_CONTRADICTING,
    STALE_PRIMARY_REVOKE_MAX_PAYERS, STALE_PRIMARY_REVOKE_MIN_CONTRADICTING,
    STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS,
};

/// Closed-form Two-Level GLS intra-family denominator `d_c = (1 - rho1) + (rho1 - rho0) * n_c`.
#[inline]
pub fn gls_family_denom(n_c: u32) -> f64 {
    (1.0 - GLS_RHO1) + (GLS_RHO1 - GLS_RHO0) * f64::from(n_c)
}

/// True when a source carries positive discriminative information (`llr_pos > 0`).
/// Sources with `p <= q` have `llr_pos == 0` and `llr_neg == 0` and are excluded
/// from `A_i(b)` in both listing and silent states so they never dilute informative sources.
#[inline]
pub fn is_informative_source(rel: SourceReliability) -> bool {
    rel.llr_pos > 0.0
}

/// Canonical active payer entry for one NPI (post clone-collapse and FHIR-overrides-MRF dedup).
#[derive(Debug, Clone, Copy)]
pub struct V11ActivePayer {
    pub channel: u8,
    pub parent_id: u16,
    pub family_id: u16,
    pub n_locs: u32,
    pub rel: SourceReliability,
    pub is_informative: bool,
}

/// Per-building metadata used by V11 family-based hardened stale-primary revocation.
#[derive(Debug, Clone)]
pub struct V11RevokeBuildingMeta {
    pub has_pri: bool,
    pub has_recent_pri: bool,
    pub has_doc: bool,
    pub has_pecos: bool,
    pub geo: Option<(f64, f64)>,
    pub state: [u8; 2],
    /// Distinct echo families among positive informative payers at this building.
    pub positive_family_count: u32,
    /// `(channel, parent_id, family_id)` of all payers present at this building.
    pub present_payers: Vec<(u8, u16, u16)>,
    /// `(channel, parent_id, family_id)` of positive informative payers at this building.
    pub positive_payers: Vec<(u8, u16, u16)>,
}

/// NPI-level inputs for V11 family-based hardened stale-primary revocation.
pub struct V11RevokeStalePrimaryInput<'a> {
    pub buildings: &'a [V11RevokeBuildingMeta],
    pub is_organization: bool,
    pub has_recent_registry_activity: bool,
    pub is_stale_60m_registry: bool,
}

fn min_pair_distance(
    left: &[usize],
    right: &[usize],
    buildings: &[V11RevokeBuildingMeta],
) -> Option<f64> {
    let mut best: Option<f64> = None;
    for &li in left {
        let Some((la, lo)) = buildings[li].geo else {
            continue;
        };
        for &ri in right {
            let Some((ma, mo)) = buildings[ri].geo else {
                continue;
            };
            let dist = haversine_miles(la, lo, ma, mo);
            best = Some(best.map_or(dist, |cur| cur.min(dist)));
        }
    }
    best
}

fn has_nearby_medical_anchor(pri_indices: &[usize], buildings: &[V11RevokeBuildingMeta]) -> bool {
    for &pi in pri_indices {
        let Some((pa, po)) = buildings[pi].geo else {
            continue;
        };
        for b in buildings {
            if !(b.has_doc || b.has_pecos) {
                continue;
            }
            if let Some((ma, mo)) = b.geo
                && haversine_miles(pa, po, ma, mo) <= GEO_NEAR_MILES
            {
                return true;
            }
        }
    }
    false
}

fn has_disjoint_known_states(
    pri_states: &[[u8; 2]],
    med_indices: &[usize],
    buildings: &[V11RevokeBuildingMeta],
) -> bool {
    if pri_states.is_empty() {
        return false;
    }
    let mut has_med_state = false;
    for &mi in med_indices {
        let st = buildings[mi].state;
        if st != [0, 0] {
            has_med_state = true;
            if pri_states.contains(&st) {
                return false;
            }
        }
    }
    has_med_state
}

/// Count distinct echo families contradicting all primary buildings.
///
/// A family contradicts only when NONE of its members is present on any primary
/// building AND at least one positive informative member at a qualifying medical
/// hub covers at least one primary building state.
fn count_contradicting_families<F>(
    pri_indices: &[usize],
    med_indices: &[usize],
    buildings: &[V11RevokeBuildingMeta],
    pri_present_families: &HashSet<u16>,
    is_regionally_skipped: &F,
) -> usize
where
    F: Fn(u8, u16, [u8; 2]) -> bool,
{
    let mut contradicting: HashSet<u16> = HashSet::new();
    for &mi in med_indices {
        for &(ch, pid, fam) in &buildings[mi].positive_payers {
            if pri_present_families.contains(&fam) {
                continue;
            }
            let covers_any_primary = pri_indices
                .iter()
                .any(|&pi| !is_regionally_skipped(ch, pid, buildings[pi].state));
            if covers_any_primary {
                contradicting.insert(fam);
            }
        }
    }
    contradicting.len()
}

/// Evaluate V11 family-based hardened stale-primary revocation for one NPI.
///
/// Replaces all raw payer counts with distinct echo-family counts so an
/// arbitrarily large echo family counts as strictly 1 corroborating or
/// contradicting family.
pub fn evaluate_stale_primary_revocation_v11<F>(
    input: &V11RevokeStalePrimaryInput<'_>,
    is_regionally_skipped: F,
) -> bool
where
    F: Fn(u8, u16, [u8; 2]) -> bool,
{
    if input.is_organization || input.has_recent_registry_activity {
        return false;
    }
    let buildings = input.buildings;
    let pri_indices: Vec<usize> = buildings
        .iter()
        .enumerate()
        .filter_map(|(i, b)| b.has_pri.then_some(i))
        .collect();
    if pri_indices.is_empty() {
        return false;
    }
    if pri_indices
        .iter()
        .any(|&i| buildings[i].has_recent_pri || buildings[i].has_doc || buildings[i].has_pecos)
    {
        return false;
    }
    if has_nearby_medical_anchor(&pri_indices, buildings) {
        return false;
    }

    let best_pri_families = pri_indices
        .iter()
        .map(|&i| buildings[i].positive_family_count)
        .max()
        .unwrap_or(0);
    if best_pri_families > STALE_PRIMARY_REVOKE_MAX_PAYERS {
        return false;
    }
    let has_pri_geo = pri_indices.iter().any(|&i| buildings[i].geo.is_some());
    let mut pri_states: Vec<[u8; 2]> = Vec::new();
    let mut pri_present_families: HashSet<u16> = HashSet::new();
    let mut pri_positive_families: HashSet<u16> = HashSet::new();
    for &pi in &pri_indices {
        let st = buildings[pi].state;
        if st != [0, 0] && !pri_states.contains(&st) {
            pri_states.push(st);
        }
        for &(_, _, fam) in &buildings[pi].present_payers {
            pri_present_families.insert(fam);
        }
        for &(_, _, fam) in &buildings[pi].positive_payers {
            pri_positive_families.insert(fam);
        }
    }

    let med_all: Vec<usize> = buildings
        .iter()
        .enumerate()
        .filter_map(|(i, b)| {
            ((b.has_doc || b.has_pecos)
                && b.positive_family_count >= ANCHOR_CORROBORATION_MIN_PAYERS
                && (b.geo.is_some() || !has_pri_geo))
                .then_some(i)
        })
        .collect();

    if best_pri_families == 0 {
        if med_all.is_empty() {
            return false;
        }
        let u_pri = count_contradicting_families(
            &pri_indices,
            &med_all,
            buildings,
            &pri_present_families,
            &is_regionally_skipped,
        );
        if u_pri >= STALE_PRIMARY_REVOKE_LOCAL_ZERO_MIN_CONTRADICTING as usize {
            return true;
        }
        if u_pri < STALE_PRIMARY_REVOKE_MIN_CONTRADICTING as usize {
            return false;
        }
        let min_d = min_pair_distance(&pri_indices, &med_all, buildings);
        let relocated_oos = has_disjoint_known_states(&pri_states, &med_all, buildings)
            && min_d.is_none_or(|d| d > GEO_NEAR_MILES);
        return relocated_oos || min_d.is_some_and(|d| d > GEO_NEAR_MILES);
    }

    // 1-lagging-family branch requires stale (>= 60m) registry activity and CMS Doctors hub.
    if !input.is_stale_60m_registry {
        return false;
    }
    let med_doc: Vec<usize> = med_all
        .into_iter()
        .filter(|&i| buildings[i].has_doc)
        .collect();
    let max_med_doc_families = med_doc
        .iter()
        .map(|&i| buildings[i].positive_family_count)
        .max()
        .unwrap_or(0);
    if max_med_doc_families < STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS {
        return false;
    }
    let u_pri_doc = count_contradicting_families(
        &pri_indices,
        &med_doc,
        buildings,
        &pri_present_families,
        &is_regionally_skipped,
    );
    if u_pri_doc < STALE_PRIMARY_REVOKE_MIN_CONTRADICTING as usize {
        return false;
    }
    let min_d = min_pair_distance(&pri_indices, &med_doc, buildings);
    let relocated_far = min_d.is_some_and(|d| d > STALE_PRIMARY_REVOKE_FAR_MILES);
    if relocated_far {
        return true;
    }
    let relocated_oos = has_disjoint_known_states(&pri_states, &med_doc, buildings)
        && min_d.is_none_or(|d| d > GEO_NEAR_MILES);
    if !relocated_oos || pri_positive_families.is_empty() {
        return false;
    }
    let mut med_doc_positive_families: HashSet<u16> = HashSet::new();
    for &mi in &med_doc {
        for &(_, _, fam) in &buildings[mi].positive_payers {
            med_doc_positive_families.insert(fam);
        }
    }
    pri_positive_families
        .iter()
        .all(|fam| med_doc_positive_families.contains(fam))
}

/// Per-building metadata used by V13 symmetric distant stale-`cms_doctors` revocation.
#[derive(Debug, Clone)]
pub struct V13StaleDocBuildingMeta {
    pub has_pri: bool,
    pub has_doc: bool,
    pub geo: Option<(f64, f64)>,
    pub state: [u8; 2],
    pub positive_family_count: u32,
}

/// NPI-level inputs for V13 symmetric distant stale-`cms_doctors` revocation.
pub struct V13RevokeStaleDocInput<'a> {
    pub buildings: &'a [V13StaleDocBuildingMeta],
    pub is_organization: bool,
    pub revoke_stale_pri: bool,
    pub is_telehealth_specialty: bool,
    pub has_recent_registry_6m: bool,
    pub has_recent_registry_12m: bool,
    pub primary_license_states: &'a [[u8; 2]],
}

/// Evaluate per-building V13 stale-`cms_doctors` revocation (`C1_pl_6m_OR_12m_exc1`).
///
/// Returns a vector parallel to `input.buildings` where `true` means that building's
/// `cms_doctors` anchor is revoked as a stale prior practice site because the clinician's
/// NPPES primary was recently updated, matches their primary-taxonomy state license,
/// is corroborated by at least two distinct payer families, and the distant `cms_doctors`
/// site sits at least 150 miles away in a non-primary, non-licensed state.
pub fn evaluate_stale_doc_revocation_v13(input: &V13RevokeStaleDocInput<'_>) -> Vec<bool> {
    let mut revoked = vec![false; input.buildings.len()];
    if input.is_organization
        || input.revoke_stale_pri
        || input.is_telehealth_specialty
        || !input.has_recent_registry_12m
        || input.primary_license_states.is_empty()
    {
        return revoked;
    }

    let mut pri_geos: Vec<(f64, f64)> = Vec::new();
    let mut pri_states: Vec<[u8; 2]> = Vec::new();
    let mut best_pri_families = 0u32;
    for b in input.buildings {
        if !b.has_pri {
            continue;
        }
        if let Some(g) = b.geo {
            pri_geos.push(g);
        }
        if b.state != [0, 0] && !pri_states.contains(&b.state) {
            pri_states.push(b.state);
        }
        best_pri_families = best_pri_families.max(b.positive_family_count);
    }
    if pri_geos.is_empty() || best_pri_families < ANCHOR_CORROBORATION_MIN_PAYERS {
        return revoked;
    }
    let pri_matches_license = pri_states
        .iter()
        .any(|st| input.primary_license_states.contains(st));
    if !pri_matches_license {
        return revoked;
    }

    let max_established_families =
        best_pri_families.saturating_add(STALE_DOC_REVOKE_ESTABLISHED_MAX_EXCESS_FAMILIES);
    for (idx, b) in input.buildings.iter().enumerate() {
        if !b.has_doc || b.has_pri {
            continue;
        }
        let Some((lat, lon)) = b.geo else {
            continue;
        };
        if b.state != [0, 0]
            && (pri_states.contains(&b.state) || input.primary_license_states.contains(&b.state))
        {
            continue;
        }
        let min_dist = pri_geos
            .iter()
            .map(|&(pla, plo)| haversine_miles(lat, lon, pla, plo))
            .fold(f64::INFINITY, f64::min);
        if min_dist < STALE_DOC_REVOKE_MIN_MILES {
            continue;
        }
        if input.has_recent_registry_6m || b.positive_family_count <= max_established_families {
            revoked[idx] = true;
        }
    }
    revoked
}

/// Per-building inputs for V11 Two-Level GLS scoring and O(1) Sherman-Morrison LOO.
#[derive(Debug, Clone)]
pub struct V11BuildingInput {
    pub has_cms_doctors: bool,
    pub has_pecos_ffs: bool,
    pub eff_has_nppes_primary: bool,
    pub has_recent_nppes_primary: bool,
    pub has_street_row: bool,
    pub state: [u8; 2],
    pub distance_to_anchor_miles: Option<f64>,
    pub is_distance_anchor: bool,
    pub moved_out_of_state: bool,
    /// Indices into `active_payers` for payers present at this building (including zero-info).
    pub present_payer_indices: Vec<usize>,
}

/// V11 building-level output: pre-suite logit, guard logit, and complete monotonic LOO debits.
#[derive(Debug, Clone)]
pub struct V11BuildingOutput {
    pub guard_logit: f64,
    pub pre_suite_logit: f64,
    pub eff_is_anchored: bool,
    /// Complete monotonic LOO debits keyed by `(channel, parent_id)` for every present payer.
    pub complete_debits: Vec<(u8, u16, f64)>,
}

/// Per-state eligible Two-Level GLS denominator cache shared by all buildings in `state`.
struct StateGlsSummary {
    eligible_indices: Vec<usize>,
    eligible_mask: Vec<bool>,
    family_counts: BTreeMap<u16, u32>,
    h_sum: f64,
    denom: f64,
}

struct BldgGlsState {
    base_no_zero_ev: f64,
    waived_abs_anchor: f64,
    has_street_row: bool,
    eff_is_anchored: bool,
    n_present_informative_elig: u32,
    pos_family_count: u32,
    state_idx: usize,
    guard_logit: f64,
    pp: f64,
    pn_eff: f64,
    num_pos: f64,
    num_neg: f64,
    family_s_pos: HashMap<u16, f64>,
    family_s_neg: HashMap<u16, f64>,
    family_present_count: HashMap<u16, u32>,
    /// Per active payer index present-flag (for O(1) counterfactual lookup).
    present_mask: Vec<bool>,
    /// Evidence term `e_j` per active payer index in `A_i(b)` (0.0 if ineligible).
    e_by_payer: Vec<f64>,
}

#[inline]
fn zero_winner_relief(
    npi_zero_winner_eligible: bool,
    has_street_row: bool,
    eff_is_anchored: bool,
    pos_family_count: u32,
    pp: f64,
    pn_eff: f64,
    waived_abs_anchor: f64,
) -> f64 {
    if !npi_zero_winner_eligible || !has_street_row {
        return 0.0;
    }
    let qualifies = (pos_family_count >= ZERO_WINNER_MIN_POS_FAMILIES && (pp + pn_eff) > 0.0)
        || (eff_is_anchored && pos_family_count >= ZERO_WINNER_MIN_ANCHORED_POS_FAMILIES);
    if qualifies {
        waived_abs_anchor + (-ZERO_WINNER_PN_DAMP * pn_eff).max(0.0)
    } else {
        0.0
    }
}

fn compute_base_no_zero_ev(
    b: &V11BuildingInput,
    n_doc_bldgs: u32,
    n_pecos_bldgs: u32,
    eff_has_pri_any: bool,
    is_organization: bool,
) -> f64 {
    let doc_term = if b.has_cms_doctors {
        let co_bonus = if b.has_pecos_ffs {
            W_PECOS_FFS_CO_BONUS
        } else {
            0.0
        };
        W_CMS_DOCTORS / f64::from(n_doc_bldgs.max(1)).powf(DOC_FANOUT_EXP) + co_bonus
    } else if b.has_pecos_ffs {
        W_PECOS_FFS / f64::from(n_pecos_bldgs.max(1)).powf(PECOS_FANOUT_EXP)
    } else if n_doc_bldgs > 0 {
        W_CMS_DOCTORS_ABSENT
    } else {
        0.0
    };
    let pri_term = if b.eff_has_nppes_primary {
        let rec_bonus = if b.has_recent_nppes_primary {
            W_RECENT_PRIMARY_HERE
        } else {
            0.0
        };
        W_NPPES_PRIMARY + rec_bonus
    } else if eff_has_pri_any {
        W_NPPES_PRIMARY_ABSENT
    } else {
        0.0
    };
    let geo_term = if is_organization {
        0.0
    } else {
        geo_distance_logit(
            b.distance_to_anchor_miles,
            b.is_distance_anchor,
            b.moved_out_of_state,
        )
    };
    V5_LOGIT_BIAS + doc_term + pri_term + geo_term
}

#[inline]
fn guard_without_payer(
    b_state: &BldgGlsState,
    state_gls: &StateGlsSummary,
    p_idx: usize,
    payer: &V11ActivePayer,
    npi_zero_winner_eligible: bool,
) -> f64 {
    if !state_gls.eligible_mask[p_idx] {
        return b_state.guard_logit;
    }
    let fam = payer.family_id;
    let n_c = state_gls.family_counts.get(&fam).copied().unwrap_or(0);
    if n_c == 0 {
        return b_state.guard_logit;
    }
    let d_c = gls_family_denom(n_c);
    let s_pos_c = b_state.family_s_pos.get(&fam).copied().unwrap_or(0.0);
    let s_neg_c = b_state.family_s_neg.get(&fam).copied().unwrap_or(0.0);
    let is_pres = b_state.present_mask[p_idx];
    let e_p = b_state.e_by_payer[p_idx];
    // Explicit singleton branch guarantees zero floating-point residue when removing a lone family member.
    let (h_wo, num_pos_wo, num_neg_wo) = if n_c <= 1 {
        (
            (state_gls.h_sum - 1.0 / d_c).max(0.0),
            b_state.num_pos - s_pos_c / d_c,
            b_state.num_neg - s_neg_c / d_c,
        )
    } else {
        let d_c_wo = gls_family_denom(n_c - 1);
        let h = (state_gls.h_sum - f64::from(n_c) / d_c + f64::from(n_c - 1) / d_c_wo).max(0.0);
        let e_pos_p = if is_pres { e_p } else { 0.0 };
        let e_neg_p = if is_pres { 0.0 } else { e_p };
        let n_pos = b_state.num_pos - s_pos_c / d_c + (s_pos_c - e_pos_p) / d_c_wo;
        let n_neg = b_state.num_neg - s_neg_c / d_c + (s_neg_c - e_neg_p) / d_c_wo;
        (h, n_pos, n_neg)
    };
    let (pp_wo, pn_wo) = if h_wo > 0.0 {
        let denom_wo = 1.0 + GLS_RHO0 * h_wo;
        (num_pos_wo / denom_wo, num_neg_wo / denom_wo)
    } else {
        (0.0, 0.0)
    };
    let pn_eff_wo = saturate_negative_llr(pn_wo);
    let rem_pres = b_state
        .n_present_informative_elig
        .saturating_sub(u32::from(is_pres));
    let zero_ev = if rem_pres == 0 && !b_state.eff_is_anchored {
        ZERO_EVIDENCE_PENALTY
    } else {
        0.0
    };
    let pos_fams_wo =
        if is_pres && b_state.family_present_count.get(&fam).copied().unwrap_or(0) <= 1 {
            b_state.pos_family_count.saturating_sub(1)
        } else {
            b_state.pos_family_count
        };
    let relief_wo = zero_winner_relief(
        npi_zero_winner_eligible,
        b_state.has_street_row,
        b_state.eff_is_anchored,
        pos_fams_wo,
        pp_wo,
        pn_eff_wo,
        b_state.waived_abs_anchor,
    );
    b_state.base_no_zero_ev + zero_ev + pp_wo + pn_eff_wo + relief_wo
}

/// Score all non-mail stage buildings for one NPI using V13 Two-Level GLS (`GLS-B`)
/// with negative-LLR saturation (`M1`), zero-winner fragmented-consensus relief (`M3`),
/// continuous soft competition gap, and exact O(1) Sherman-Morrison monotonic LOO debits.
pub fn score_npi_v11<F>(
    buildings: &[V11BuildingInput],
    active_payers: &[V11ActivePayer],
    n_doc_bldgs: u32,
    n_pecos_bldgs: u32,
    eff_has_pri_any: bool,
    is_organization: bool,
    is_regionally_skipped: F,
) -> Vec<V11BuildingOutput>
where
    F: Fn(u8, u16, [u8; 2]) -> bool,
{
    if buildings.is_empty() {
        return Vec::new();
    }
    let n_payers = active_payers.len();

    // 1. Build per-state Two-Level GLS denominator summaries (over informative non-skipped payers).
    let mut state_to_idx: HashMap<[u8; 2], usize> = HashMap::new();
    let mut state_summaries: Vec<StateGlsSummary> = Vec::new();
    for b in buildings {
        if state_to_idx.contains_key(&b.state) {
            continue;
        }
        let mut eligible_indices = Vec::with_capacity(n_payers);
        let mut eligible_mask = vec![false; n_payers];
        let mut family_counts: BTreeMap<u16, u32> = BTreeMap::new();
        for (p_idx, p) in active_payers.iter().enumerate() {
            if !p.is_informative || is_regionally_skipped(p.channel, p.parent_id, b.state) {
                continue;
            }
            eligible_indices.push(p_idx);
            eligible_mask[p_idx] = true;
            *family_counts.entry(p.family_id).or_insert(0) += 1;
        }
        let h_sum: f64 = family_counts
            .values()
            .map(|&nc| f64::from(nc) / gls_family_denom(nc))
            .sum();
        let denom = 1.0 + GLS_RHO0 * h_sum;
        let idx = state_summaries.len();
        state_to_idx.insert(b.state, idx);
        state_summaries.push(StateGlsSummary {
            eligible_indices,
            eligible_mask,
            family_counts,
            h_sum,
            denom,
        });
    }

    // 2. Compute per-building guard_logit = base_b + pp + saturate_negative_llr(pn) via exact 1' R^{-1} e.
    let mut b_states: Vec<BldgGlsState> = Vec::with_capacity(buildings.len());
    for b in buildings {
        let state_idx = state_to_idx[&b.state];
        let state_gls = &state_summaries[state_idx];
        let mut present_mask = vec![false; n_payers];
        for &p_idx in &b.present_payer_indices {
            if p_idx < n_payers {
                present_mask[p_idx] = true;
            }
        }
        let mut e_by_payer = vec![0.0_f64; n_payers];
        let fam_cap = state_gls.family_counts.len();
        let mut family_s_pos: HashMap<u16, f64> = HashMap::with_capacity(fam_cap);
        let mut family_s_neg: HashMap<u16, f64> = HashMap::with_capacity(fam_cap);
        let mut family_present_count: HashMap<u16, u32> = HashMap::with_capacity(fam_cap);
        let mut n_present_informative_elig = 0u32;
        for &p_idx in &state_gls.eligible_indices {
            let p = &active_payers[p_idx];
            if present_mask[p_idx] {
                n_present_informative_elig += 1;
                let ej = p.rel.llr_pos * extreme_fanout_multiplier(p.n_locs, is_organization);
                e_by_payer[p_idx] = ej;
                *family_s_pos.entry(p.family_id).or_insert(0.0) += ej;
                *family_present_count.entry(p.family_id).or_insert(0) += 1;
            } else {
                let ej = p.rel.llr_neg;
                e_by_payer[p_idx] = ej;
                *family_s_neg.entry(p.family_id).or_insert(0.0) += ej;
            }
        }
        let pos_family_count = family_present_count.len() as u32;
        let num_pos: f64 = state_gls
            .family_counts
            .iter()
            .map(|(&fam, &nc)| {
                family_s_pos.get(&fam).copied().unwrap_or(0.0) / gls_family_denom(nc)
            })
            .sum();
        let num_neg: f64 = state_gls
            .family_counts
            .iter()
            .map(|(&fam, &nc)| {
                family_s_neg.get(&fam).copied().unwrap_or(0.0) / gls_family_denom(nc)
            })
            .sum();
        let (pp, pn) = if state_gls.h_sum > 0.0 {
            (num_pos / state_gls.denom, num_neg / state_gls.denom)
        } else {
            (0.0, 0.0)
        };
        let pn_eff = saturate_negative_llr(pn);
        let base_no_zero_ev = compute_base_no_zero_ev(
            b,
            n_doc_bldgs,
            n_pecos_bldgs,
            eff_has_pri_any,
            is_organization,
        );
        let waived_abs_anchor = (if !b.eff_has_nppes_primary && eff_has_pri_any {
            -W_NPPES_PRIMARY_ABSENT
        } else {
            0.0
        }) + (if !b.has_cms_doctors && !b.has_pecos_ffs && n_doc_bldgs > 0 {
            -W_CMS_DOCTORS_ABSENT
        } else {
            0.0
        });
        let eff_is_anchored = b.has_cms_doctors || b.has_pecos_ffs || b.eff_has_nppes_primary;
        let zero_ev = if n_present_informative_elig == 0 && !eff_is_anchored {
            ZERO_EVIDENCE_PENALTY
        } else {
            0.0
        };
        let guard_logit = base_no_zero_ev + zero_ev + pp + pn_eff;
        b_states.push(BldgGlsState {
            base_no_zero_ev,
            waived_abs_anchor,
            has_street_row: b.has_street_row,
            eff_is_anchored,
            n_present_informative_elig,
            pos_family_count,
            state_idx,
            guard_logit,
            pp,
            pn_eff,
            num_pos,
            num_neg,
            family_s_pos,
            family_s_neg,
            family_present_count,
            present_mask,
            e_by_payer,
        });
    }

    // 2b. V13 M3 zero-winner fragmented-consensus relief (strictly non-high-fanout NPIs where no
    //     street building clears score 45 prior to relief).
    let initial_best = best_street_office_logit(
        b_states
            .iter()
            .map(|s| s.guard_logit)
            .zip(buildings.iter().map(|b| b.has_street_row)),
    );
    let non_high_fanout_npi = is_organization
        || active_payers
            .iter()
            .all(|p| !p.is_informative || p.n_locs <= EXTREME_FANOUT_FREE_LOCS);
    let npi_zero_winner_eligible = initial_best.is_finite()
        && initial_best < ZERO_WINNER_LOGIT_THRESHOLD
        && non_high_fanout_npi;
    if npi_zero_winner_eligible {
        for s in &mut b_states {
            s.guard_logit += zero_winner_relief(
                true,
                s.has_street_row,
                s.eff_is_anchored,
                s.pos_family_count,
                s.pp,
                s.pn_eff,
                s.waived_abs_anchor,
            );
        }
    }

    // 3. Apply continuous soft competition gap across street buildings for non-org multi-site NPIs.
    let best_guard = best_street_office_logit(
        b_states
            .iter()
            .map(|s| s.guard_logit)
            .zip(buildings.iter().map(|b| b.has_street_row)),
    );
    let apply_gap = !is_organization && buildings.len() >= 2 && best_guard.is_finite();
    let mut pre_suite_logits: Vec<f64> = Vec::with_capacity(buildings.len());
    for s in &b_states {
        let gap = if apply_gap {
            COMPETITION_GAMMA * (best_guard - s.guard_logit - COMPETITION_M0).max(0.0)
        } else {
            0.0
        };
        pre_suite_logits.push((s.guard_logit - gap).clamp(-LOGIT_CLAMP, LOGIT_CLAMP));
    }

    // 4. Exact O(1) Sherman-Morrison LOO with cached counterfactual best_guard_without_payer.
    let mut best_wo_cache: Vec<Option<f64>> = vec![None; n_payers];
    let mut outputs: Vec<V11BuildingOutput> = Vec::with_capacity(buildings.len());
    for (bidx, b) in buildings.iter().enumerate() {
        let s = &b_states[bidx];
        let state_gls = &state_summaries[s.state_idx];
        let pre_suite_z = pre_suite_logits[bidx];
        let mut complete_debits = Vec::with_capacity(b.present_payer_indices.len());
        for &p_idx in &b.present_payer_indices {
            if p_idx >= n_payers {
                continue;
            }
            let payer = &active_payers[p_idx];
            let debit = if !payer.is_informative {
                0.0
            } else {
                let g_wo =
                    guard_without_payer(s, state_gls, p_idx, payer, npi_zero_winner_eligible);
                let best_wo = if apply_gap {
                    if let Some(cached) = best_wo_cache[p_idx] {
                        cached
                    } else {
                        let computed = best_street_office_logit(
                            b_states
                                .iter()
                                .map(|bs| {
                                    guard_without_payer(
                                        bs,
                                        &state_summaries[bs.state_idx],
                                        p_idx,
                                        payer,
                                        npi_zero_winner_eligible,
                                    )
                                })
                                .zip(buildings.iter().map(|ob| ob.has_street_row)),
                        );
                        best_wo_cache[p_idx] = Some(computed);
                        computed
                    }
                } else {
                    f64::NEG_INFINITY
                };
                let gap_wo = if apply_gap && best_wo.is_finite() {
                    COMPETITION_GAMMA * (best_wo - g_wo - COMPETITION_M0).max(0.0)
                } else {
                    0.0
                };
                let z_wo = (g_wo - gap_wo).clamp(-LOGIT_CLAMP, LOGIT_CLAMP);
                (pre_suite_z - z_wo).max(0.0)
            };
            complete_debits.push((payer.channel, payer.parent_id, debit));
        }
        outputs.push(V11BuildingOutput {
            guard_logit: s.guard_logit,
            pre_suite_logit: pre_suite_z,
            eff_is_anchored: s.eff_is_anchored,
            complete_debits,
        });
    }
    outputs
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::address_corroboration::{cluster_clone_sources_v11, score_from_logit};
    use crate::address_corroboration_v10::quantize_reliability_for_storage;

    fn mk_rel(p: f64, q: f64) -> SourceReliability {
        quantize_reliability_for_storage(SourceReliability::from_pq(p, q, 2.0, 500))
    }

    /// Solve dense `A x = b` via Gaussian elimination with partial pivoting (test oracle only).
    fn solve_linear(mut a: Vec<Vec<f64>>, mut b: Vec<f64>) -> Vec<f64> {
        let n = b.len();
        for col in 0..n {
            let mut piv = col;
            for r in (col + 1)..n {
                if a[r][col].abs() > a[piv][col].abs() {
                    piv = r;
                }
            }
            a.swap(col, piv);
            b.swap(col, piv);
            let diag = a[col][col];
            let piv_row: Vec<f64> = a[col][col..n].to_vec();
            for r in (col + 1)..n {
                let f = a[r][col] / diag;
                for (dst, &src) in a[r][col..n].iter_mut().zip(&piv_row) {
                    *dst -= f * src;
                }
                b[r] -= f * b[col];
            }
        }
        let mut x = vec![0.0; n];
        for r in (0..n).rev() {
            let mut sum = b[r];
            for c in (r + 1)..n {
                sum -= a[r][c] * x[c];
            }
            x[r] = sum / a[r][r];
        }
        x
    }

    #[test]
    fn two_level_gls_matches_exact_dense_matrix_inverse() {
        // 7 payers across 3 families: fam 0 (3 members), fam 1 (2 members), fam 2 & 3 (singletons).
        let fams = [0u16, 0, 0, 1, 1, 2, 3];
        let rels = [
            mk_rel(0.86, 0.14),
            mk_rel(0.82, 0.18),
            mk_rel(0.78, 0.22),
            mk_rel(0.85, 0.16),
            mk_rel(0.80, 0.20),
            mk_rel(0.75, 0.25),
            mk_rel(0.88, 0.12),
        ];
        let present = [true, false, true, true, true, false, true];
        let active: Vec<V11ActivePayer> = (0..7)
            .map(|i| V11ActivePayer {
                channel: b'f',
                parent_id: i as u16,
                family_id: fams[i],
                n_locs: 1,
                rel: rels[i],
                is_informative: true,
            })
            .collect();
        let e: Vec<f64> = (0..7)
            .map(|i| {
                if present[i] {
                    rels[i].llr_pos
                } else {
                    rels[i].llr_neg
                }
            })
            .collect();
        let mut r_mat = vec![vec![0.0; 7]; 7];
        for i in 0..7 {
            for j in 0..7 {
                r_mat[i][j] = if i == j {
                    1.0
                } else if fams[i] == fams[j] {
                    GLS_RHO1
                } else {
                    GLS_RHO0
                };
            }
        }
        let r_inv_e = solve_linear(r_mat, e);
        let expected_z_pay: f64 = r_inv_e.iter().sum();

        let bldg = V11BuildingInput {
            has_cms_doctors: false,
            has_pecos_ffs: false,
            eff_has_nppes_primary: false,
            has_recent_nppes_primary: false,
            has_street_row: true,
            state: *b"CT",
            distance_to_anchor_miles: None,
            is_distance_anchor: false,
            moved_out_of_state: false,
            present_payer_indices: (0..7).filter(|&i| present[i]).collect(),
        };
        let out = score_npi_v11(&[bldg], &active, 0, 0, false, false, |_, _, _| false);
        let got_z_pay = out[0].guard_logit - V5_LOGIT_BIAS;
        assert!(
            (got_z_pay - expected_z_pay).abs() < 1e-12,
            "got={got_z_pay}, expected={expected_z_pay}"
        );
    }

    #[test]
    fn scale_invariance_k_1_to_1000_and_1000_clone_echo_family_cap() {
        let rel = mk_rel(0.85, 0.16);
        for k in [1usize, 2, 4, 16, 100, 1000] {
            let active: Vec<V11ActivePayer> = (0..k)
                .map(|i| V11ActivePayer {
                    channel: b'f',
                    parent_id: i as u16,
                    family_id: i as u16,
                    n_locs: 2,
                    rel,
                    is_informative: true,
                })
                .collect();
            let mk_bldg = |frac: f64, doc: bool, pri: bool, dist: Option<f64>| {
                let cnt = ((k as f64) * frac).round() as usize;
                V11BuildingInput {
                    has_cms_doctors: doc,
                    has_pecos_ffs: false,
                    eff_has_nppes_primary: pri,
                    has_recent_nppes_primary: false,
                    has_street_row: true,
                    state: *b"CT",
                    distance_to_anchor_miles: dist,
                    is_distance_anchor: doc || pri,
                    moved_out_of_state: false,
                    present_payer_indices: (0..cnt.min(k)).collect(),
                }
            };
            let bldgs = vec![
                mk_bldg(0.90, true, true, Some(0.0)),
                mk_bldg(0.75, false, false, Some(5.0)),
                mk_bldg(0.30, false, false, Some(5.0)),
            ];
            let out = score_npi_v11(&bldgs, &active, 1, 0, true, false, |_, _, _| false);
            let sc_hub = score_from_logit(out[0].pre_suite_logit);
            let sc_sec = score_from_logit(out[1].pre_suite_logit);
            let sc_stale = score_from_logit(out[2].pre_suite_logit);
            assert!(sc_hub >= 90, "k={k} hub={sc_hub}");
            if k >= 16 {
                assert!((50..=90).contains(&sc_sec), "k={k} sec={sc_sec}");
            }
            if k >= 4 {
                assert!(sc_stale < 45, "k={k} stale={sc_stale}");
            }
        }
        // Verify asymptotic K-invariance between K=100 and K=1000 (scores converge within <= 3 pts).
        let run_k = |k: usize| {
            let active: Vec<V11ActivePayer> = (0..k)
                .map(|i| V11ActivePayer {
                    channel: b'f',
                    parent_id: i as u16,
                    family_id: i as u16,
                    n_locs: 2,
                    rel,
                    is_informative: true,
                })
                .collect();
            let mk = |frac: f64, doc: bool, pri: bool| V11BuildingInput {
                has_cms_doctors: doc,
                has_pecos_ffs: false,
                eff_has_nppes_primary: pri,
                has_recent_nppes_primary: false,
                has_street_row: true,
                state: *b"CT",
                distance_to_anchor_miles: Some(if doc || pri { 0.0 } else { 5.0 }),
                is_distance_anchor: doc || pri,
                moved_out_of_state: false,
                present_payer_indices: (0..((k as f64) * frac).round() as usize).collect(),
            };
            let out = score_npi_v11(
                &[
                    mk(0.90, true, true),
                    mk(0.75, false, false),
                    mk(0.30, false, false),
                ],
                &active,
                1,
                0,
                true,
                false,
                |_, _, _| false,
            );
            (
                score_from_logit(out[0].pre_suite_logit),
                score_from_logit(out[1].pre_suite_logit),
                score_from_logit(out[2].pre_suite_logit),
            )
        };
        let s100 = run_k(100);
        let s1000 = run_k(1000);
        assert!((s100.0 - s1000.0).abs() <= 2, "{s100:?} vs {s1000:?}");
        assert!((s100.1 - s1000.1).abs() <= 3, "{s100:?} vs {s1000:?}");
        assert!((s100.2 - s1000.2).abs() <= 2, "{s100:?} vs {s1000:?}");

        // 1,000-member echo-family attack on stale building cannot beat 9 independent hub payers.
        for c_size in [1usize, 10, 100, 1000] {
            let mut active = Vec::with_capacity(9 + c_size);
            for i in 0..9 {
                active.push(V11ActivePayer {
                    channel: b'f',
                    parent_id: i as u16,
                    family_id: i as u16,
                    n_locs: 1,
                    rel,
                    is_informative: true,
                });
            }
            for j in 0..c_size {
                active.push(V11ActivePayer {
                    channel: b'f',
                    parent_id: (9 + j) as u16,
                    family_id: 9,
                    n_locs: 1,
                    rel,
                    is_informative: true,
                });
            }
            let hub = V11BuildingInput {
                has_cms_doctors: true,
                has_pecos_ffs: false,
                eff_has_nppes_primary: true,
                has_recent_nppes_primary: false,
                has_street_row: true,
                state: *b"CT",
                distance_to_anchor_miles: Some(0.0),
                is_distance_anchor: true,
                moved_out_of_state: false,
                present_payer_indices: (0..9).collect(),
            };
            let mut stale_pres: Vec<usize> = vec![0, 1];
            stale_pres.extend(9..(9 + c_size));
            let stale = V11BuildingInput {
                has_cms_doctors: false,
                has_pecos_ffs: false,
                eff_has_nppes_primary: false,
                has_recent_nppes_primary: false,
                has_street_row: true,
                state: *b"CT",
                distance_to_anchor_miles: Some(5.0),
                is_distance_anchor: false,
                moved_out_of_state: false,
                present_payer_indices: stale_pres,
            };
            let out = score_npi_v11(&[hub, stale], &active, 1, 0, true, false, |_, _, _| false);
            assert!(
                score_from_logit(out[0].pre_suite_logit) >= 90,
                "c={c_size} hub dropped"
            );
            assert!(
                score_from_logit(out[1].pre_suite_logit) <= 10,
                "c={c_size} stale escaped: {}",
                score_from_logit(out[1].pre_suite_logit)
            );
        }
    }

    #[test]
    fn weak_feed_long_tail_and_zero_info_exclusion() {
        let strong = mk_rel(0.86, 0.14);
        let weak = mk_rel(0.45, 0.38);
        let zero_info = mk_rel(0.20, 0.25); // p <= q => llr_pos == 0, llr_neg == 0
        assert!(!is_informative_source(zero_info));

        // 5 strong feeds + 100 zero-info feeds must yield IDENTICAL guard_logit to 5 strong feeds alone.
        let mut active_5: Vec<V11ActivePayer> = (0..5)
            .map(|i| V11ActivePayer {
                channel: b'f',
                parent_id: i,
                family_id: i,
                n_locs: 1,
                rel: strong,
                is_informative: true,
            })
            .collect();
        let b5 = V11BuildingInput {
            has_cms_doctors: false,
            has_pecos_ffs: false,
            eff_has_nppes_primary: false,
            has_recent_nppes_primary: false,
            has_street_row: true,
            state: *b"CT",
            distance_to_anchor_miles: None,
            is_distance_anchor: false,
            moved_out_of_state: false,
            present_payer_indices: vec![0, 1, 2],
        };
        let base_out = score_npi_v11(
            std::slice::from_ref(&b5),
            &active_5,
            0,
            0,
            false,
            false,
            |_, _, _| false,
        );

        for i in 5..105u16 {
            active_5.push(V11ActivePayer {
                channel: b'f',
                parent_id: i,
                family_id: i,
                n_locs: 1,
                rel: zero_info,
                is_informative: false,
            });
        }
        let mut b_with_zero = b5.clone();
        b_with_zero.present_payer_indices.push(5); // one listing + 99 silent zero-info feeds
        let zero_out = score_npi_v11(&[b_with_zero], &active_5, 0, 0, false, false, |_, _, _| {
            false
        });
        assert!((base_out[0].guard_logit - zero_out[0].guard_logit).abs() < 1e-12);
        let zero_debit = zero_out[0]
            .complete_debits
            .iter()
            .find(|x| x.1 == 5)
            .expect("zero-info lister debit present");
        assert_eq!(zero_debit.2, 0.0);

        // 5 strong + 200 weak agreeing feeds still stay strongly above 45.
        let mut active_weak: Vec<V11ActivePayer> = (0..5)
            .map(|i| V11ActivePayer {
                channel: b'f',
                parent_id: i,
                family_id: i,
                n_locs: 1,
                rel: strong,
                is_informative: true,
            })
            .collect();
        for i in 5..205u16 {
            active_weak.push(V11ActivePayer {
                channel: b'f',
                parent_id: i,
                family_id: i,
                n_locs: 1,
                rel: weak,
                is_informative: true,
            });
        }
        let b_agree = V11BuildingInput {
            present_payer_indices: (0..205).collect(),
            ..b5
        };
        let weak_out = score_npi_v11(&[b_agree], &active_weak, 0, 0, false, false, |_, _, _| {
            false
        });
        assert!(score_from_logit(weak_out[0].pre_suite_logit) >= 50);
    }

    #[test]
    fn sherman_morrison_loo_matches_naive_recomputation_and_is_monotonic() {
        let rel_a = mk_rel(0.86, 0.14);
        let rel_b = mk_rel(0.74, 0.24);
        let rel_zero = mk_rel(0.18, 0.25);
        // Mix: family 0 has 3 members, family 1 has 1 singleton, family 2 has 1 regionally skipped on NY, family 3 is zero-info.
        let active = vec![
            V11ActivePayer {
                channel: b'f',
                parent_id: 0,
                family_id: 0,
                n_locs: 2,
                rel: rel_a,
                is_informative: true,
            },
            V11ActivePayer {
                channel: b'f',
                parent_id: 1,
                family_id: 0,
                n_locs: 1,
                rel: rel_b,
                is_informative: true,
            },
            V11ActivePayer {
                channel: b'm',
                parent_id: 2,
                family_id: 0,
                n_locs: 1,
                rel: rel_b,
                is_informative: true,
            },
            V11ActivePayer {
                channel: b'f',
                parent_id: 3,
                family_id: 3,
                n_locs: 20,
                rel: rel_a,
                is_informative: true,
            },
            V11ActivePayer {
                channel: b'f',
                parent_id: 4,
                family_id: 4,
                n_locs: 1,
                rel: rel_a,
                is_informative: true,
            },
            V11ActivePayer {
                channel: b'f',
                parent_id: 5,
                family_id: 5,
                n_locs: 1,
                rel: rel_zero,
                is_informative: false,
            },
        ];
        let skip = |_ch: u8, pid: u16, st: [u8; 2]| pid == 4 && st == *b"NY";
        let bldgs = vec![
            // Hub in CT with 4 payers
            V11BuildingInput {
                has_cms_doctors: true,
                has_pecos_ffs: false,
                eff_has_nppes_primary: true,
                has_recent_nppes_primary: false,
                has_street_row: true,
                state: *b"CT",
                distance_to_anchor_miles: Some(0.0),
                is_distance_anchor: true,
                moved_out_of_state: false,
                present_payer_indices: vec![0, 1, 3, 4],
            },
            // Unanchored sole-payer office in CT (tests zero-ev step on LOO!)
            V11BuildingInput {
                has_cms_doctors: false,
                has_pecos_ffs: false,
                eff_has_nppes_primary: false,
                has_recent_nppes_primary: false,
                has_street_row: true,
                state: *b"CT",
                distance_to_anchor_miles: Some(8.0),
                is_distance_anchor: false,
                moved_out_of_state: false,
                present_payer_indices: vec![2, 5],
            },
            // Out-of-state NY office where payer 4 is regionally skipped
            V11BuildingInput {
                has_cms_doctors: false,
                has_pecos_ffs: false,
                eff_has_nppes_primary: false,
                has_recent_nppes_primary: false,
                has_street_row: true,
                state: *b"NY",
                distance_to_anchor_miles: Some(90.0),
                is_distance_anchor: false,
                moved_out_of_state: true,
                present_payer_indices: vec![0, 3],
            },
        ];

        let full = score_npi_v11(&bldgs, &active, 1, 0, true, false, skip);
        for (bi, out_b) in full.iter().enumerate() {
            for &(ch, pid, debit) in &out_b.complete_debits {
                assert!(debit >= 0.0, "non-monotonic debit {debit}");
                let p_idx = active
                    .iter()
                    .position(|p| p.channel == ch && p.parent_id == pid)
                    .unwrap();
                // Naive recomputation with p_idx removed from active_payers entirely!
                let mut sub_active = Vec::new();
                let mut idx_remap: HashMap<usize, usize> = HashMap::new();
                for (i, &ap) in active.iter().enumerate() {
                    if i == p_idx {
                        continue;
                    }
                    idx_remap.insert(i, sub_active.len());
                    sub_active.push(ap);
                }
                let sub_bldgs: Vec<V11BuildingInput> = bldgs
                    .iter()
                    .map(|b| V11BuildingInput {
                        present_payer_indices: b
                            .present_payer_indices
                            .iter()
                            .filter_map(|i| idx_remap.get(i).copied())
                            .collect(),
                        ..b.clone()
                    })
                    .collect();
                let naive = score_npi_v11(&sub_bldgs, &sub_active, 1, 0, true, false, skip);
                let expected_debit = (out_b.pre_suite_logit - naive[bi].pre_suite_logit).max(0.0);
                assert!(
                    (debit - expected_debit).abs() < 1e-11,
                    "bidx={bi} pid={pid}: got={debit}, expected={expected_debit}"
                );
            }
        }
    }

    #[test]
    fn family_based_revocation_blocks_100_clone_echo_family_and_allows_two_distinct_families() {
        // 100 members of family 10 on CMS Doctors hub count as ONLY 1 family -> must NOT revoke primary!
        let mut hundred_clones: Vec<(u8, u16, u16)> = Vec::new();
        for pid in 10..110u16 {
            hundred_clones.push((b'f', pid, 10));
        }
        let pri = V11RevokeBuildingMeta {
            has_pri: true,
            has_recent_pri: false,
            has_doc: false,
            has_pecos: false,
            geo: Some((40.78, -73.95)),
            state: *b"NY",
            positive_family_count: 0,
            present_payers: vec![],
            positive_payers: vec![],
        };
        let med_one_fam = V11RevokeBuildingMeta {
            has_pri: false,
            has_recent_pri: false,
            has_doc: true,
            has_pecos: false,
            geo: Some((41.05, -73.54)),
            state: *b"CT",
            positive_family_count: 1,
            present_payers: hundred_clones.clone(),
            positive_payers: hundred_clones.clone(),
        };
        assert!(!evaluate_stale_primary_revocation_v11(
            &V11RevokeStalePrimaryInput {
                buildings: &[pri.clone(), med_one_fam],
                is_organization: false,
                has_recent_registry_activity: false,
                is_stale_60m_registry: true,
            },
            |_, _, _| false,
        ));

        // Adding a 2nd distinct family (family 20) triggers relocation revocation cleanly.
        let mut two_fams = hundred_clones;
        two_fams.push((b'f', 200, 20));
        let med_two_fams = V11RevokeBuildingMeta {
            has_pri: false,
            has_recent_pri: false,
            has_doc: true,
            has_pecos: false,
            geo: Some((41.05, -73.54)),
            state: *b"CT",
            positive_family_count: 2,
            present_payers: two_fams.clone(),
            positive_payers: two_fams,
        };
        assert!(evaluate_stale_primary_revocation_v11(
            &V11RevokeStalePrimaryInput {
                buildings: &[pri.clone(), med_two_fams.clone()],
                is_organization: false,
                has_recent_registry_activity: false,
                is_stale_60m_registry: true,
            },
            |_, _, _| false,
        ));

        // If ANY member of family 10 is present on primary (even a zero-info sibling),
        // family 10 cannot contradict primary -> only 1 contradicting family (20) -> no revocation.
        let mut pri_with_fam10 = pri;
        pri_with_fam10.present_payers.push((b'f', 999, 10));
        assert!(!evaluate_stale_primary_revocation_v11(
            &V11RevokeStalePrimaryInput {
                buildings: &[pri_with_fam10, med_two_fams],
                is_organization: false,
                has_recent_registry_activity: false,
                is_stale_60m_registry: true,
            },
            |_, _, _| false,
        ));
    }

    #[test]
    fn subset_clone_collapse_flattens_and_enforces_big_side_agreement() {
        let mut rare: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
        // Big parent 0: 100 NPIs x 1 bldg each.
        let big: Vec<(u64, u64)> = (0..100).map(|n| (n, 1000 + n)).collect();
        // Subset clone 1: first 25 NPIs (25/25 = 100% global & shared, 25/25 = 100% big_shared).
        let sub: Vec<(u64, u64)> = (0..25).map(|n| (n, 1000 + n)).collect();
        // Mega-aggregator 2: lists 5 buildings per NPI across 100 NPIs (500 pairs), so on 25 shared NPIs
        // sub has 25/125 = 20% < 50% big-side agreement -> must NOT absorb sub!
        let mut mega: Vec<(u64, u64)> = Vec::new();
        for n in 0..100u64 {
            for k in 0..5u64 {
                mega.push((n, 1000 + n + k * 10_000));
            }
        }
        rare.insert(0, big);
        rare.insert(1, sub);
        rare.insert(2, mega);
        // Even with production min_pairs=50, Pass 2 subset floor (20) collapses the 25-pair subset!
        let merged = cluster_clone_sources_v11(&rare, 50, 15);
        assert_eq!(merged.get(&1), Some(&0));
        assert!(!merged.contains_key(&0));
        assert!(!merged.contains_key(&2));
    }

    #[test]
    fn subset_clone_absorption_never_bridges_unrelated_large_directories() {
        let mut rare: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
        // A (0) and B (1) each cover 200 NPIs: agree on NPIs 0..50, disagree on 50..200.
        // S (2) contains only the 50 shared pairs. S passes subset checks against both A and B,
        // so S attaches to A (larger/alphabetically first), and B MUST stay distinct from A!
        let mut feed_a = Vec::new();
        let mut feed_b = Vec::new();
        let mut feed_s = Vec::new();
        for n in 0..50u64 {
            feed_a.push((n, 1000 + n));
            feed_b.push((n, 1000 + n));
            feed_s.push((n, 1000 + n));
        }
        for n in 50..200u64 {
            feed_a.push((n, 2000 + n));
            feed_b.push((n, 9000 + n));
        }
        rare.insert(0, feed_a);
        rare.insert(1, feed_b);
        rare.insert(2, feed_s);
        let merged = cluster_clone_sources_v11(&rare, 50, 15);
        assert_eq!(merged.get(&2), Some(&0));
        assert!(!merged.contains_key(&0));
        assert!(!merged.contains_key(&1));

        // Transitive hop prevention: A (1000) absorbs B (500: 480 shared + 20 disagreements),
        // while C (20) matches ONLY B's 20 disagreements (zero direct overlap with A).
        // Because B is already absorbed, B MUST NOT absorb C into A!
        let mut hop: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
        let a_pairs: Vec<(u64, u64)> = (0..1000u64).map(|n| (n, 10_000 + n)).collect();
        let mut b_pairs: Vec<(u64, u64)> = (0..480u64).map(|n| (n, 10_000 + n)).collect();
        let c_pairs: Vec<(u64, u64)> = (480..500u64).map(|n| (n, 90_000 + n)).collect();
        b_pairs.extend_from_slice(&c_pairs);
        hop.insert(0, a_pairs);
        hop.insert(1, b_pairs);
        hop.insert(2, c_pairs);
        let merged_hop = cluster_clone_sources_v11(&hop, 50, 15);
        assert_eq!(merged_hop.get(&1), Some(&0));
        assert!(!merged_hop.contains_key(&2));
    }

    #[test]
    fn zero_info_sources_do_not_dilute_em_calibration_weights() {
        use crate::address_corroboration::{fit_dawid_skene_em_v11, EmBuildingSample, EmNpiSample};
        let mut samples_clean = Vec::new();
        let mut samples_noisy = Vec::new();
        let mut global_clean: HashMap<u16, (f64, u64)> = HashMap::new();
        let mut global_noisy: HashMap<u16, (f64, u64)> = HashMap::new();
        global_clean.insert(0, (1.0, 200));
        global_noisy.insert(0, (1.0, 200));
        for z_id in 1..=50u16 {
            global_noisy.insert(z_id, (2.0, 200));
        }
        for i in 0..200u64 {
            // Informative source 0 lists true site (bldg 0) on 90% of NPIs, false site (bldg 1) on 5%.
            let s0_true = i % 10 != 0;
            let s0_false = i % 20 == 0;
            let mut f0 = Vec::new();
            let mut f1 = Vec::new();
            let mut c_clean = Vec::new();
            let mut c_noisy = Vec::new();
            let s0_cnt = u32::from(s0_true) + u32::from(s0_false);
            if s0_true {
                f0.push(0);
            }
            if s0_false {
                f1.push(0);
            }
            if s0_cnt > 0 {
                c_clean.push((0, s0_cnt));
                c_noisy.push((0, s0_cnt));
            }
            samples_clean.push(EmNpiSample {
                is_org: false,
                has_doc_any: true,
                has_pri_any: true,
                fhir_counts: c_clean,
                mrf_only_counts: vec![],
                buildings: vec![
                    EmBuildingSample {
                        has_doc: true,
                        has_pri: true,
                        state: *b"BB",
                        fhir_parents: f0.clone(),
                        mrf_only_parents: vec![],
                    },
                    EmBuildingSample {
                        has_doc: false,
                        has_pri: false,
                        state: *b"BB",
                        fhir_parents: f1.clone(),
                        mrf_only_parents: vec![],
                    },
                ],
            });
            // Add 50 pure-noise zero-info sources (list false site 40%, true site 20% -> p < q).
            let mut nf0 = f0;
            let mut nf1 = f1;
            for z_id in 1..=50u16 {
                let z_true = (i + u64::from(z_id)) % 5 == 0;
                let z_false = (i + u64::from(z_id)) % 5 < 2;
                let z_cnt = u32::from(z_true) + u32::from(z_false);
                if z_true {
                    nf0.push(z_id);
                }
                if z_false {
                    nf1.push(z_id);
                }
                if z_cnt > 0 {
                    c_noisy.push((z_id, z_cnt));
                }
            }
            samples_noisy.push(EmNpiSample {
                is_org: false,
                has_doc_any: true,
                has_pri_any: true,
                fhir_counts: c_noisy,
                mrf_only_counts: vec![],
                buildings: vec![
                    EmBuildingSample {
                        has_doc: true,
                        has_pri: true,
                        state: *b"BB",
                        fhir_parents: nf0,
                        mrf_only_parents: vec![],
                    },
                    EmBuildingSample {
                        has_doc: false,
                        has_pri: false,
                        state: *b"BB",
                        fhir_parents: nf1,
                        mrf_only_parents: vec![],
                    },
                ],
            });
        }
        let fam_empty = HashMap::new();
        let m_clean = fit_dawid_skene_em_v11(
            &samples_clean,
            &global_clean,
            &HashMap::new(),
            &fam_empty,
            10,
        );
        let m_noisy = fit_dawid_skene_em_v11(
            &samples_noisy,
            &global_noisy,
            &HashMap::new(),
            &fam_empty,
            10,
        );
        let r_clean = m_clean.fhir[&0];
        let r_noisy = m_noisy.fhir[&0];
        assert!(
            (r_clean.llr_pos - r_noisy.llr_pos).abs() < 1e-6,
            "50 zero-info sources diluted informative source 0 during EM: {} vs {}",
            r_clean.llr_pos,
            r_noisy.llr_pos
        );
    }

    #[test]
    fn v12_em_avoids_double_attenuation_and_applies_eb_q_prior_and_regional_coverage() {
        use crate::address_corroboration::{fit_dawid_skene_em_v12, EmBuildingSample, EmNpiSample};
        // 1. Multi-payer unanchored + anchored sample: fitted sensitivities remain calibrated
        //    instead of collapsing under double-attenuation.
        let mut samples = Vec::new();
        let mut global_f: HashMap<u16, (f64, u64)> = HashMap::new();
        for pid in 0..5u16 {
            global_f.insert(pid, (1.5, 400));
        }
        // pid 5: accurate high-avg-locs multi-clinic feed (avg_locs=6.0 -> legacy hard q_floor=0.44).
        global_f.insert(5, (6.0, 400));
        // pid 6: noisy high-avg-locs feed (lists noise buildings more often than true buildings).
        global_f.insert(6, (6.0, 400));
        // pid 7: regional AA-only payer (n_npis=500) observed on AA+BB two-state providers.
        global_f.insert(7, (1.2, 500));

        for i in 0..200u64 {
            let anchored = i < 40;
            let mut b0_f = Vec::new();
            let mut b1_f = Vec::new();
            let mut b2_f = Vec::new();
            let mut f_cnt: Vec<(u16, u32)> = Vec::new();
            for pid in 0..5u16 {
                let on_true = (i + u64::from(pid)) % 10 != 0; // 90% sensitivity
                let on_noise = (i + u64::from(pid)) % 20 == 0; // 5% false positive
                let on_other = (i + u64::from(pid)) % 5 != 0; // 80% on second active state
                let mut c = 0u32;
                if on_true {
                    b0_f.push(pid);
                    c += 1;
                }
                if on_noise {
                    b1_f.push(pid);
                    c += 1;
                }
                if on_other {
                    b2_f.push(pid);
                    c += 1;
                }
                if c > 0 {
                    f_cnt.push((pid, c));
                }
            }
            // pid 5 accurately lists both active sites (b0, b2) and rarely lists noise (b1).
            b0_f.push(5);
            b2_f.push(5);
            let mut c5 = 2u32;
            if i % 10 == 0 {
                b1_f.push(5);
                c5 += 1;
            }
            f_cnt.push((5, c5));
            // pid 6 mostly lists noise (b1) and rarely lists true sites.
            let mut c6 = 0u32;
            if i % 5 == 0 {
                b0_f.push(6);
                c6 += 1;
            }
            if i % 5 < 3 {
                b1_f.push(6);
                c6 += 1;
            }
            if c6 > 0 {
                f_cnt.push((6, c6));
            }
            // pid 7 is regional AA-only: lists AA true site b0 on 90% of NPIs, never lists BB site b2.
            let mut c7 = 0u32;
            if i % 10 != 0 {
                b0_f.push(7);
                c7 += 1;
            }
            if i % 20 == 0 {
                b1_f.push(7);
                c7 += 1;
            }
            if c7 > 0 {
                f_cnt.push((7, c7));
            }

            samples.push(EmNpiSample {
                is_org: false,
                has_doc_any: anchored,
                has_pri_any: anchored,
                fhir_counts: f_cnt,
                mrf_only_counts: vec![],
                buildings: vec![
                    EmBuildingSample {
                        has_doc: anchored,
                        has_pri: anchored,
                        state: *b"AA",
                        fhir_parents: b0_f,
                        mrf_only_parents: vec![],
                    },
                    EmBuildingSample {
                        has_doc: false,
                        has_pri: false,
                        state: *b"AA",
                        fhir_parents: b1_f,
                        mrf_only_parents: vec![],
                    },
                    EmBuildingSample {
                        has_doc: false,
                        has_pri: false,
                        state: *b"BB",
                        fhir_parents: b2_f,
                        mrf_only_parents: vec![],
                    },
                ],
            });
        }
        let mut cov_states: HashMap<(u8, u16), Vec<[u8; 2]>> = HashMap::new();
        cov_states.insert((b'f', 7), vec![*b"AA"]);
        let fam_empty = HashMap::new();

        let m_cov = fit_dawid_skene_em_v12(
            &samples,
            &global_f,
            &HashMap::new(),
            &fam_empty,
            &cov_states,
            10,
        );
        let m_nocov = fit_dawid_skene_em_v12(
            &samples,
            &global_f,
            &HashMap::new(),
            &fam_empty,
            &HashMap::new(),
            10,
        );
        // Core payers keep high calibrated sensitivity and meaningful absence LLR.
        for pid in 0..5u16 {
            let r = m_cov.fhir[&pid];
            assert!(r.p >= 0.75, "pid {pid} collapsed p={}", r.p);
            assert!(r.llr_neg <= -0.50, "pid {pid} weak llr_neg={}", r.llr_neg);
        }
        // The 30-observation EB prior rescues accurate high-avg-locs feed (pid 5) well below the
        // legacy hard floor 0.44, while genuinely noisy high-avg-locs feed (pid 6) stays zero-info.
        let r_multi = m_cov.fhir[&5];
        assert!(
            r_multi.q < 0.25 && r_multi.llr_pos > 1.0,
            "accurate multi-clinic feed pinned: p={}, q={}, lp={}",
            r_multi.p,
            r_multi.q,
            r_multi.llr_pos
        );
        let r_noisy = m_cov.fhir[&6];
        assert_eq!(
            r_noisy.llr_pos, 0.0,
            "noisy multi-clinic feed leaked positive weight: p={}, q={}",
            r_noisy.p, r_noisy.q
        );
        // Regional AA-only payer (pid 7) is NOT penalized for silence on BB buildings when
        // covered_states is supplied, so its fitted sensitivity is markedly higher than without cov.
        let r_reg_cov = m_cov.fhir[&7];
        let r_reg_nocov = m_nocov.fhir[&7];
        assert!(
            r_reg_cov.p > r_reg_nocov.p + 0.20 && r_reg_cov.p >= 0.75,
            "regional coverage alignment did not protect AA-only payer: cov p={} vs nocov p={}",
            r_reg_cov.p,
            r_reg_nocov.p
        );
    }

    #[test]
    fn v12_em_respects_is_org_fanout_exemption() {
        use crate::address_corroboration::{fit_dawid_skene_em_v12, EmBuildingSample, EmNpiSample};
        let mut global_f: HashMap<u16, (f64, u64)> = HashMap::new();
        for pid in 0..3u16 {
            global_f.insert(pid, (2.0, 200));
        }
        global_f.insert(3, (2.0, 200));
        let build_samples = |is_org: bool| {
            let mut out = Vec::new();
            // 150 anchored 2-building NPIs establish clean baseline p > q for sources 0, 1, 2.
            for n in 0..150usize {
                let mut f_true = Vec::new();
                let mut f_cnt = Vec::new();
                for pid in 0..3u16 {
                    if (n + usize::from(pid)) % 10 != 0 {
                        f_true.push(pid);
                        f_cnt.push((pid, 1));
                    }
                }
                f_cnt.push((3, 1));
                out.push(EmNpiSample {
                    is_org: false,
                    has_doc_any: true,
                    has_pri_any: true,
                    fhir_counts: f_cnt,
                    mrf_only_counts: vec![],
                    buildings: vec![
                        EmBuildingSample {
                            has_doc: true,
                            has_pri: true,
                            state: *b"AA",
                            fhir_parents: f_true,
                            mrf_only_parents: vec![],
                        },
                        EmBuildingSample {
                            has_doc: false,
                            has_pri: false,
                            state: *b"AA",
                            fhir_parents: vec![3],
                            mrf_only_parents: vec![],
                        },
                    ],
                });
            }
            // 10 unanchored 60-building high-fanout entities: org exemption keeps full 1.0 credit
            // vs individual 25/60 bounded tail on non-clone coverage + 6 retained decoy buildings.
            for n in 0..10usize {
                let mut bldgs = Vec::new();
                let mut counts = [0u32; 4];
                for j in 0..60usize {
                    let mut fp = Vec::new();
                    for pid in 0..3u16 {
                        if (j + n + usize::from(pid) * 3) % 10 != 0 {
                            fp.push(pid);
                            counts[usize::from(pid)] += 1;
                        }
                    }
                    if fp.is_empty() {
                        fp.push(0);
                        counts[0] += 1;
                    }
                    bldgs.push(EmBuildingSample {
                        has_doc: false,
                        has_pri: false,
                        state: *b"AA",
                        fhir_parents: fp,
                        mrf_only_parents: vec![],
                    });
                }
                for _ in 0..6 {
                    counts[3] += 1;
                    bldgs.push(EmBuildingSample {
                        has_doc: false,
                        has_pri: false,
                        state: *b"AA",
                        fhir_parents: vec![3],
                        mrf_only_parents: vec![],
                    });
                }
                let f_cnt: Vec<(u16, u32)> = counts
                    .iter()
                    .enumerate()
                    .filter_map(|(pid, &c)| (c > 0).then_some((pid as u16, c)))
                    .collect();
                out.push(EmNpiSample {
                    is_org,
                    has_doc_any: false,
                    has_pri_any: false,
                    fhir_counts: f_cnt,
                    mrf_only_counts: vec![],
                    buildings: bldgs,
                });
            }
            out
        };
        let m_org = fit_dawid_skene_em_v12(
            &build_samples(true),
            &global_f,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            10,
        );
        let m_ind = fit_dawid_skene_em_v12(
            &build_samples(false),
            &global_f,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            10,
        );
        assert!(
            m_org.fhir[&0].llr_pos > m_ind.fhir[&0].llr_pos + 0.08
                && m_org.fhir[&0].q < m_ind.fhir[&0].q - 0.05,
            "expected is_org exemption to preserve markedly stronger EM calibration on 60-site orgs: org=(p={},q={},lp={}) vs ind=(p={},q={},lp={})",
            m_org.fhir[&0].p,
            m_org.fhir[&0].q,
            m_org.fhir[&0].llr_pos,
            m_ind.fhir[&0].p,
            m_ind.fhir[&0].q,
            m_ind.fhir[&0].llr_pos
        );
    }

    #[test]
    fn v12_bounded_fanout_tail_blocks_200_office_single_payer_dump_and_exempts_orgs() {
        let rel_high = mk_rel(0.90, 0.05);
        let rel_mid = mk_rel(0.80, 0.10);
        for rel in [rel_mid, rel_high] {
            let active = vec![V11ActivePayer {
                channel: b'f',
                parent_id: 0,
                family_id: 0,
                n_locs: 200,
                rel,
                is_informative: true,
            }];
            let bldgs: Vec<V11BuildingInput> = (0..200)
                .map(|_| V11BuildingInput {
                    has_cms_doctors: false,
                    has_pecos_ffs: false,
                    eff_has_nppes_primary: false,
                    has_recent_nppes_primary: false,
                    has_street_row: true,
                    state: *b"AA",
                    distance_to_anchor_miles: None,
                    is_distance_anchor: false,
                    moved_out_of_state: false,
                    present_payer_indices: vec![0],
                })
                .collect();
            let ind_out = score_npi_v11(&bldgs, &active, 0, 0, false, false, |_, _, _| false);
            let org_out = score_npi_v11(&bldgs, &active, 0, 0, false, true, |_, _, _| false);
            assert!(
                ind_out
                    .iter()
                    .all(|o| score_from_logit(o.pre_suite_logit) < 45),
                "200-office single-payer dump leaked >=45 for individual: {}",
                score_from_logit(ind_out[0].pre_suite_logit)
            );
            assert!(
                score_from_logit(org_out[0].pre_suite_logit) >= 45,
                "organization exemption failed on 200-office roster: {}",
                score_from_logit(org_out[0].pre_suite_logit)
            );
        }
    }

    #[test]
    fn complete_link_echo_families_block_missing_cross_pairs() {
        let mut non_anc: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
        // Hub A (0): covers NPIs 0..40 (west) and 100..140 (east) => 80 pairs.
        let mut hub = Vec::new();
        let mut west = Vec::new();
        let mut east = Vec::new();
        for n in 0..40u64 {
            hub.push((n, 500 + n));
            west.push((n, 500 + n));
        }
        for n in 100..140u64 {
            hub.push((n, 500 + n));
            east.push((n, 500 + n));
        }
        non_anc.insert(0, hub);
        non_anc.insert(1, west);
        non_anc.insert(2, east);
        // West and East share 0 NPIs (< 15): West merges with Hub first (id 1 < 2),
        // then East MUST be blocked from chaining into {Hub, West} because (West, East) is unmeasured.
        let (fam, edges, blocked) =
            crate::address_corroboration::build_complete_link_echo_families_with_stats(
                &non_anc, 40, 15,
            );
        assert_eq!(edges.len(), 2);
        assert_eq!(blocked, 1);
        assert_eq!(fam[&0], fam[&1]);
        assert_ne!(fam[&2], fam[&0]);
    }

    #[test]
    fn v13_stale_doc_revocation_enforces_distance_license_telehealth_and_6m_vs_12m_gates() {
        let pri_new = V13StaleDocBuildingMeta {
            has_pri: true,
            has_doc: false,
            geo: Some((30.2672, -97.7431)), // Austin, TX
            state: *b"TX",
            positive_family_count: 3,
        };
        let doc_old_far = V13StaleDocBuildingMeta {
            has_pri: false,
            has_doc: true,
            geo: Some((40.7128, -74.0060)), // New York, NY (> 1500 miles)
            state: *b"NY",
            positive_family_count: 6, // exceeds pri by 3 (> 1): only revocable in <= 6m window
        };
        let doc_old_near = V13StaleDocBuildingMeta {
            has_pri: false,
            has_doc: true,
            geo: Some((29.4241, -98.4936)), // San Antonio, TX (~75 miles, same state)
            state: *b"TX",
            positive_family_count: 2,
        };
        let doc_border_near = V13StaleDocBuildingMeta {
            has_pri: false,
            has_doc: true,
            geo: Some((30.9, -96.5)), // ~80 miles (< 150 miles), different state
            state: *b"LA",
            positive_family_count: 2,
        };

        // 1. Fresh <= 6m update + TX primary license revokes distant NY cms_doctors even with 6 families.
        let res_6m = evaluate_stale_doc_revocation_v13(&V13RevokeStaleDocInput {
            buildings: &[
                pri_new.clone(),
                doc_old_far.clone(),
                doc_old_near.clone(),
                doc_border_near.clone(),
            ],
            is_organization: false,
            revoke_stale_pri: false,
            is_telehealth_specialty: false,
            has_recent_registry_6m: true,
            has_recent_registry_12m: true,
            primary_license_states: &[*b"TX"],
        });
        assert_eq!(res_6m, vec![false, true, false, false]);

        // 2. 6-12m window blocks revocation when distant doc has 6 families vs pri 3 (excess 3 > 1).
        let res_12m_blocked = evaluate_stale_doc_revocation_v13(&V13RevokeStaleDocInput {
            buildings: &[pri_new.clone(), doc_old_far.clone()],
            is_organization: false,
            revoke_stale_pri: false,
            is_telehealth_specialty: false,
            has_recent_registry_6m: false,
            has_recent_registry_12m: true,
            primary_license_states: &[*b"TX"],
        });
        assert_eq!(res_12m_blocked, vec![false, false]);

        // 3. 6-12m window allows revocation when distant doc has <= pri + 1 families (4 <= 3 + 1).
        let doc_old_4f = V13StaleDocBuildingMeta {
            positive_family_count: 4,
            ..doc_old_far.clone()
        };
        let res_12m_ok = evaluate_stale_doc_revocation_v13(&V13RevokeStaleDocInput {
            buildings: &[pri_new.clone(), doc_old_4f.clone()],
            is_organization: false,
            revoke_stale_pri: false,
            is_telehealth_specialty: false,
            has_recent_registry_6m: false,
            has_recent_registry_12m: true,
            primary_license_states: &[*b"TX"],
        });
        assert_eq!(res_12m_ok, vec![false, true]);

        // 4. Telehealth specialty (psychiatry/radiology), org, missing license, or NY license all guard against revocation.
        for (is_org, is_tele, lics) in [
            (true, false, &[*b"TX"][..]),
            (false, true, &[*b"TX"][..]),
            (false, false, &[][..]),
            (false, false, &[*b"TX", *b"NY"][..]),
        ] {
            let res = evaluate_stale_doc_revocation_v13(&V13RevokeStaleDocInput {
                buildings: &[pri_new.clone(), doc_old_4f.clone()],
                is_organization: is_org,
                revoke_stale_pri: false,
                is_telehealth_specialty: is_tele,
                has_recent_registry_6m: true,
                has_recent_registry_12m: true,
                primary_license_states: lics,
            });
            assert_eq!(res, vec![false, false]);
        }
    }

    #[test]
    fn v13_m1_negative_llr_saturation_and_m3_zero_winner_relief_with_exact_loo() {
        let rel = mk_rel(0.78, 0.17);
        // Verify M1 saturation activates cleanly when pn < -2.2.
        assert!((saturate_negative_llr(-1.5) - (-1.5)).abs() < 1e-12);
        assert!((saturate_negative_llr(-3.2) - (-2.55)).abs() < 1e-12);

        // 9 independent informative payers fragmented across 3 buildings so no building clears 45 pre-relief
        // (and removing any single payer keeps initial_best < -0.20 so naive recomputation matches O(1) LOO):
        // b0 (4 families unanchored), b1 (2 families anchored by recent pri, pn < -2.2 saturates),
        // b2 (1 family unanchored, stays < 20).
        let active: Vec<V11ActivePayer> = (0..9u16)
            .map(|i| V11ActivePayer {
                channel: b'f',
                parent_id: i,
                family_id: i,
                n_locs: 1,
                rel,
                is_informative: true,
            })
            .collect();

        let bldgs = vec![
            // b0: 4 positive families, unanchored, 5 absent payers -> fragmented consensus (recovers >=45 post M3)
            V11BuildingInput {
                has_cms_doctors: false,
                has_pecos_ffs: false,
                eff_has_nppes_primary: false,
                has_recent_nppes_primary: false,
                has_street_row: true,
                state: *b"CA",
                distance_to_anchor_miles: Some(5.0),
                is_distance_anchor: false,
                moved_out_of_state: false,
                present_payer_indices: vec![0, 1, 2, 3],
            },
            // b1: 2 positive families, anchored by recent NPPES primary, 7 absent payers (pn < -2.2 -> M1 + M3) -> recovers >=45
            V11BuildingInput {
                has_cms_doctors: false,
                has_pecos_ffs: false,
                eff_has_nppes_primary: true,
                has_recent_nppes_primary: true,
                has_street_row: true,
                state: *b"CA",
                distance_to_anchor_miles: Some(0.0),
                is_distance_anchor: true,
                moved_out_of_state: false,
                present_payer_indices: vec![4, 5],
            },
            // b2: 1 positive family, unanchored -> must NOT qualify for M3 relief!
            V11BuildingInput {
                has_cms_doctors: false,
                has_pecos_ffs: false,
                eff_has_nppes_primary: false,
                has_recent_nppes_primary: false,
                has_street_row: true,
                state: *b"CA",
                distance_to_anchor_miles: Some(10.0),
                is_distance_anchor: false,
                moved_out_of_state: false,
                present_payer_indices: vec![6],
            },
        ];

        let out = score_npi_v11(&bldgs, &active, 0, 0, true, false, |_, _, _| false);
        assert!(
            score_from_logit(out[0].pre_suite_logit) >= 45,
            "4-family fragmented-consensus office should recover >=45: {}",
            score_from_logit(out[0].pre_suite_logit)
        );
        assert!(
            score_from_logit(out[1].pre_suite_logit) >= 45,
            "anchored 2-family fragmented-consensus office should recover >=45: {}",
            score_from_logit(out[1].pre_suite_logit)
        );
        assert!(
            score_from_logit(out[2].pre_suite_logit) < 20,
            "1-family unanchored office must not be lifted: {}",
            score_from_logit(out[2].pre_suite_logit)
        );

        // Every LOO debit must be non-negative and match removing the payer when NPI stays zero-winner.
        for (bi, out_b) in out.iter().enumerate() {
            for &(ch, pid, debit) in &out_b.complete_debits {
                assert!(debit >= 0.0, "negative debit b={bi} pid={pid}: {debit}");
                let p_idx = active
                    .iter()
                    .position(|p| p.channel == ch && p.parent_id == pid)
                    .unwrap();
                let mut sub_active = Vec::new();
                let mut remap = HashMap::new();
                for (i, &ap) in active.iter().enumerate() {
                    if i == p_idx {
                        continue;
                    }
                    remap.insert(i, sub_active.len());
                    sub_active.push(ap);
                }
                let sub_bldgs: Vec<V11BuildingInput> = bldgs
                    .iter()
                    .map(|b| V11BuildingInput {
                        present_payer_indices: b
                            .present_payer_indices
                            .iter()
                            .filter_map(|i| remap.get(i).copied())
                            .collect(),
                        ..b.clone()
                    })
                    .collect();
                let naive =
                    score_npi_v11(&sub_bldgs, &sub_active, 0, 0, true, false, |_, _, _| false);
                let expected = (out_b.pre_suite_logit - naive[bi].pre_suite_logit).max(0.0);
                assert!(
                    (debit - expected).abs() < 1e-11,
                    "M1+M3 LOO mismatch b={bi} pid={pid}: got={debit} expected={expected}"
                );
            }
        }

        // High-fanout individual NPI (n_locs=20 > 15) must NEVER trigger M3 relief!
        let mut active_hf = active.clone();
        active_hf[4].n_locs = 20;
        let out_hf = score_npi_v11(&bldgs, &active_hf, 0, 0, true, false, |_, _, _| false);
        assert!(
            out_hf[1].guard_logit < out[1].guard_logit - 0.1,
            "high-fanout guard did not suppress M3 relief"
        );
    }

    #[test]
    fn v13_float_grouping_matches_sql_left_associative_zero_winner_threshold() {
        // 6 singleton informative families: 3 present [0.25, 0.25, 1.390625], 3 absent [-0.046875 x 3].
        // Under SQL left-associative grouping ((base + zero_ev) + pp) + pn_eff, initial_guard_logit == -0.2
        // exactly, so `< -0.20` is false and zero-winner relief must NOT fire.
        let active: Vec<V11ActivePayer> = [
            (0u16, 0.25_f64, -0.046875_f64),
            (1, 0.25, -0.046875),
            (2, 1.390625, -0.046875),
            (3, 0.25, -0.046875),
            (4, 0.25, -0.046875),
            (5, 0.25, -0.046875),
        ]
        .into_iter()
        .map(|(id, pos, neg)| V11ActivePayer {
            channel: b'f',
            parent_id: id,
            family_id: id,
            n_locs: 1,
            rel: SourceReliability {
                p: 0.70,
                q: 0.22,
                avg_locs_per_npi: 1.0,
                n_npis: 1000,
                llr_pos: pos,
                llr_neg: neg,
            },
            is_informative: true,
        })
        .collect();
        let bldgs = vec![V11BuildingInput {
            has_cms_doctors: false,
            has_pecos_ffs: false,
            eff_has_nppes_primary: false,
            has_recent_nppes_primary: false,
            has_street_row: true,
            state: *b"CA",
            distance_to_anchor_miles: None,
            is_distance_anchor: false,
            moved_out_of_state: false,
            present_payer_indices: vec![0, 1, 2],
        }];
        let out = score_npi_v11(&bldgs, &active, 0, 0, false, false, |_, _, _| false);
        assert_eq!(out[0].guard_logit, -0.2_f64);

        // Second boundary: CMS Doctors + PECOS co-bonus grouped inside CASE matches SQL
        // base = -1.20 + (1.35 + 0.20) = 0.3500000000000001, so initial_guard_logit < -0.20
        // triggers M3 zero-winner relief (score 49 instead of 45).
        let active_doc: Vec<V11ActivePayer> = [
            (0u16, 0.015625_f64, -0.1875_f64),
            (1, 0.28125, -0.1875),
            (2, 0.25, -0.1875),
            (3, 0.25, -0.1875),
            (4, 0.25, -0.1875),
            (5, 0.25, -0.1875),
            (6, 0.25, -0.1875),
            (7, 0.25, -0.1875),
            (8, 0.25, -0.1875),
            (9, 0.25, -0.1875),
            (10, 0.25, -0.171875),
        ]
        .into_iter()
        .map(|(id, pos, neg)| V11ActivePayer {
            channel: b'f',
            parent_id: id,
            family_id: id,
            n_locs: 1,
            rel: SourceReliability {
                p: 0.70,
                q: 0.22,
                avg_locs_per_npi: 1.0,
                n_npis: 1000,
                llr_pos: pos,
                llr_neg: neg,
            },
            is_informative: true,
        })
        .collect();
        let bldgs_doc = vec![V11BuildingInput {
            has_cms_doctors: true,
            has_pecos_ffs: true,
            eff_has_nppes_primary: false,
            has_recent_nppes_primary: false,
            has_street_row: true,
            state: *b"CA",
            distance_to_anchor_miles: None,
            is_distance_anchor: false,
            moved_out_of_state: false,
            present_payer_indices: vec![0, 1],
        }];
        let out_doc = score_npi_v11(&bldgs_doc, &active_doc, 1, 1, false, false, |_, _, _| false);
        assert_eq!(
            crate::address_corroboration::score_from_logit(out_doc[0].pre_suite_logit),
            49
        );

        // Third boundary: 6 singleton families under canonical alphabetical family_id order yield score 45.
        let active_perm: Vec<V11ActivePayer> = [
            (0u16, 88.0 / 128.0, -60.0 / 128.0),
            (1, 224.0 / 128.0, -48.0 / 128.0),
            (2, 26.0 / 128.0, -6.0 / 128.0),
            (3, 88.0 / 128.0, -60.0 / 128.0),
            (4, 224.0 / 128.0, -48.0 / 128.0),
            (5, 26.0 / 128.0, -6.0 / 128.0),
        ]
        .into_iter()
        .map(|(id, pos, neg)| V11ActivePayer {
            channel: b'f',
            parent_id: id,
            family_id: id,
            n_locs: 1,
            rel: SourceReliability {
                p: 0.70,
                q: 0.22,
                avg_locs_per_npi: 1.0,
                n_npis: 1000,
                llr_pos: pos,
                llr_neg: neg,
            },
            is_informative: true,
        })
        .collect();
        let out_perm = score_npi_v11(&bldgs, &active_perm, 0, 0, false, false, |_, _, _| false);
        assert_eq!(
            crate::address_corroboration::score_from_logit(out_perm[0].pre_suite_logit),
            45
        );
    }
}
