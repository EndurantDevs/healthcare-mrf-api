// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! V14 observability-conditional Two-Level GLS scoring and one-way office merge.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::address_corroboration::{
    best_street_office_logit, extreme_fanout_multiplier, finalize_row_score, geo_distance_logit,
    saturate_negative_llr, SourceReliability, BELOW_DEFAULT_LOGIT, COMPETITION_GAMMA,
    COMPETITION_M0, DOC_FANOUT_EXP, EXTREME_FANOUT_FREE_LOCS, GLS_RHO0, LOGIT_CLAMP,
    OFFICE_MARGIN_TOLERANCE, PECOS_FANOUT_EXP, V5_LOGIT_BIAS, W_CMS_DOCTORS, W_CMS_DOCTORS_ABSENT,
    W_NPPES_PRIMARY, W_NPPES_PRIMARY_ABSENT, W_PECOS_FFS, W_PECOS_FFS_CO_BONUS,
    W_RECENT_PRIMARY_HERE, ZERO_EVIDENCE_PENALTY, ZERO_WINNER_LOGIT_THRESHOLD,
    ZERO_WINNER_MIN_ANCHORED_POS_FAMILIES, ZERO_WINNER_MIN_POS_FAMILIES, ZERO_WINNER_PN_DAMP,
};
use crate::address_corroboration_v11::gls_family_denom;
use crate::address_corroboration_v14::{
    BuildingCaptivity, CAP_ASSIGN_ONLY_LOGIT, STRUCT_ANCHORED_SCALE, W_CAMPUS, W_STRUCT_CAPTIVE,
    ZERO_EV_SUPPRESS_MIN_ALPHA,
};
use crate::address_corroboration_v8::ceil_conservative_debit_6;

/// Canonical active payer input for V14 observability-conditional GLS scoring.
#[derive(Debug, Clone, Copy)]
pub struct V14ActivePayer {
    pub channel: u8,
    pub parent_id: u16,
    pub family_id: u16,
    pub n_locs: u32,
    pub rel: SourceReliability,
    pub is_informative: bool,
}

/// Per-building input for V14 observability-conditional GLS scoring.
#[derive(Debug, Clone)]
pub struct V14BuildingInput {
    pub has_cms_doctors: bool,
    pub has_pecos_ffs: bool,
    pub eff_has_nppes_primary: bool,
    pub has_recent_nppes_primary: bool,
    pub has_street_row: bool,
    pub is_campus_anchor: bool,
    pub state: [u8; 2],
    pub distance_to_anchor_miles: Option<f64>,
    pub is_distance_anchor: bool,
    pub moved_out_of_state: bool,
    pub kappa_b: f64,
    pub alpha_b: f64,
    pub present_payer_indices: Vec<usize>,
}

/// V14 building-level output: pre-suite logit, guard logit, and exact counterfactual LOO logits.
#[derive(Debug, Clone)]
pub struct V14BuildingOutput {
    pub guard_logit: f64,
    pub pre_suite_logit: f64,
    pub eff_is_anchored: bool,
    pub is_campus_anchor: bool,
    pub loo_logits: Vec<(u8, u16, f64)>,
}

struct V14StateEligible {
    eligible_indices: Vec<usize>,
    eligible_mask: Vec<bool>,
    family_counts: BTreeMap<u16, u32>,
}

struct V14NpiContext {
    n_doc_bldgs: u32,
    n_pecos_bldgs: u32,
    has_eff_pri_any: bool,
    is_organization: bool,
}

struct V14BldgGlsState {
    base_no_zero_ev: f64,
    waived_abs_anchor: f64,
    geo_term: f64,
    has_street_row: bool,
    eff_is_anchored: bool,
    is_campus_anchor: bool,
    kappa_b: f64,
    alpha_b: f64,
    n_present_informative_elig: u32,
    pos_family_count: u32,
    state_idx: usize,
    guard_logit: f64,
    pp: f64,
    pn_eff: f64,
    h_pres: f64,
    h_abs: f64,
    num_pos: f64,
    num_neg: f64,
    family_s_pos: HashMap<u16, f64>,
    family_s_neg: HashMap<u16, f64>,
    family_present_count: HashMap<u16, u32>,
    present_mask: Vec<bool>,
    e_by_payer: Vec<f64>,
}

fn zero_winner_relief_v14(
    is_npi_zero_winner: bool,
    b_state: &V14BldgGlsState,
    pos_fams: u32,
    pp: f64,
    pn_eff: f64,
) -> f64 {
    if !is_npi_zero_winner || !b_state.has_street_row {
        return 0.0;
    }
    let is_qualified = (pos_fams >= ZERO_WINNER_MIN_POS_FAMILIES && (pp + pn_eff) > 0.0)
        || (b_state.eff_is_anchored && pos_fams >= ZERO_WINNER_MIN_ANCHORED_POS_FAMILIES);
    if is_qualified {
        b_state.waived_abs_anchor + (-ZERO_WINNER_PN_DAMP * pn_eff).max(0.0)
    } else {
        0.0
    }
}

fn compute_v14_anchor_terms(
    bldg: &V14BuildingInput,
    ctx: &V14NpiContext,
    abs_scale: f64,
) -> (f64, f64) {
    let doc_term = if bldg.has_cms_doctors {
        let co_bonus = if bldg.has_pecos_ffs {
            W_PECOS_FFS_CO_BONUS
        } else {
            0.0
        };
        W_CMS_DOCTORS / f64::from(ctx.n_doc_bldgs.max(1)).powf(DOC_FANOUT_EXP) + co_bonus
    } else if bldg.has_pecos_ffs {
        W_PECOS_FFS / f64::from(ctx.n_pecos_bldgs.max(1)).powf(PECOS_FANOUT_EXP)
    } else if ctx.n_doc_bldgs > 0 {
        W_CMS_DOCTORS_ABSENT * abs_scale
    } else {
        0.0
    };
    let pri_term = if bldg.eff_has_nppes_primary {
        let rec_bonus = if bldg.has_recent_nppes_primary {
            W_RECENT_PRIMARY_HERE
        } else {
            0.0
        };
        W_NPPES_PRIMARY + rec_bonus
    } else if ctx.has_eff_pri_any {
        W_NPPES_PRIMARY_ABSENT * abs_scale
    } else {
        0.0
    };
    (doc_term, pri_term)
}

fn compute_v14_base_terms(bldg: &V14BuildingInput, ctx: &V14NpiContext) -> (f64, f64, f64) {
    let geo_term = if ctx.is_organization {
        0.0
    } else {
        geo_distance_logit(
            bldg.distance_to_anchor_miles,
            bldg.is_distance_anchor,
            bldg.moved_out_of_state,
        )
    };
    let abs_scale = if bldg.is_campus_anchor {
        0.0
    } else if geo_term >= 0.0 {
        1.0 - bldg.kappa_b
    } else {
        1.0
    };
    let (doc_term, pri_term) = compute_v14_anchor_terms(bldg, ctx, abs_scale);
    let is_eff_anc = bldg.has_cms_doctors || bldg.has_pecos_ffs || bldg.eff_has_nppes_primary;
    let campus_term = if bldg.is_campus_anchor { W_CAMPUS } else { 0.0 };
    let struct_scale = if is_eff_anc || bldg.is_campus_anchor {
        STRUCT_ANCHORED_SCALE
    } else {
        1.0
    };
    let struct_term = W_STRUCT_CAPTIVE * bldg.alpha_b * struct_scale;
    let base_no_zev = V5_LOGIT_BIAS + doc_term + pri_term + geo_term + campus_term + struct_term;
    let waived_abs = (-pri_term).max(0.0) + (-doc_term).max(0.0);
    (base_no_zev, waived_abs, geo_term)
}

fn build_v14_state_eligible<F>(
    buildings: &[V14BuildingInput],
    active_payers: &[V14ActivePayer],
    is_regionally_skipped: &F,
) -> (HashMap<[u8; 2], usize>, Vec<V14StateEligible>)
where
    F: Fn(u8, u16, [u8; 2]) -> bool,
{
    let n_payers = active_payers.len();
    let mut state_to_idx: HashMap<[u8; 2], usize> = HashMap::new();
    let mut summaries: Vec<V14StateEligible> = Vec::new();
    for bldg in buildings {
        if state_to_idx.contains_key(&bldg.state) {
            continue;
        }
        let mut eligible_indices = Vec::with_capacity(n_payers);
        let mut eligible_mask = vec![false; n_payers];
        let mut family_counts: BTreeMap<u16, u32> = BTreeMap::new();
        for (p_idx, payer) in active_payers.iter().enumerate() {
            if !payer.is_informative
                || is_regionally_skipped(payer.channel, payer.parent_id, bldg.state)
            {
                continue;
            }
            eligible_indices.push(p_idx);
            eligible_mask[p_idx] = true;
            *family_counts.entry(payer.family_id).or_insert(0) += 1;
        }
        state_to_idx.insert(bldg.state, summaries.len());
        summaries.push(V14StateEligible {
            eligible_indices,
            eligible_mask,
            family_counts,
        });
    }
    (state_to_idx, summaries)
}

struct V14EvidenceMaps {
    present_mask: Vec<bool>,
    e_by_payer: Vec<f64>,
    family_s_pos: HashMap<u16, f64>,
    family_s_neg: HashMap<u16, f64>,
    family_present_count: HashMap<u16, u32>,
    n_pres_inf: u32,
}

fn collect_v14_bldg_evidence(
    bldg: &V14BuildingInput,
    state_elig: &V14StateEligible,
    active_payers: &[V14ActivePayer],
    is_organization: bool,
) -> V14EvidenceMaps {
    let n_payers = active_payers.len();
    let mut present_mask = vec![false; n_payers];
    for &p_idx in &bldg.present_payer_indices {
        if p_idx < n_payers {
            present_mask[p_idx] = true;
        }
    }
    let mut e_by_payer = vec![0.0_f64; n_payers];
    let fam_cap = state_elig.family_counts.len();
    let mut family_s_pos: HashMap<u16, f64> = HashMap::with_capacity(fam_cap);
    let mut family_s_neg: HashMap<u16, f64> = HashMap::with_capacity(fam_cap);
    let mut family_present_count: HashMap<u16, u32> = HashMap::with_capacity(fam_cap);
    let mut n_pres_inf = 0u32;
    for &p_idx in &state_elig.eligible_indices {
        let payer = &active_payers[p_idx];
        if present_mask[p_idx] {
            n_pres_inf += 1;
            let ej = payer.rel.llr_pos * extreme_fanout_multiplier(payer.n_locs, is_organization);
            e_by_payer[p_idx] = ej;
            *family_s_pos.entry(payer.family_id).or_insert(0.0) += ej;
            *family_present_count.entry(payer.family_id).or_insert(0) += 1;
        } else {
            let ej = payer.rel.llr_neg;
            e_by_payer[p_idx] = ej;
            *family_s_neg.entry(payer.family_id).or_insert(0.0) += ej;
        }
    }
    V14EvidenceMaps {
        present_mask,
        e_by_payer,
        family_s_pos,
        family_s_neg,
        family_present_count,
        n_pres_inf,
    }
}

fn eval_v14_bldg_state(
    bldg: &V14BuildingInput,
    state_idx: usize,
    state_elig: &V14StateEligible,
    active_payers: &[V14ActivePayer],
    ctx: &V14NpiContext,
) -> V14BldgGlsState {
    let ev = collect_v14_bldg_evidence(bldg, state_elig, active_payers, ctx.is_organization);
    let (mut h_pres, mut h_abs, mut num_pos, mut num_neg) = (0.0, 0.0, 0.0, 0.0);
    for (&fam, &nc) in &state_elig.family_counts {
        let n_pres_c = ev.family_present_count.get(&fam).copied().unwrap_or(0);
        let d_c = gls_family_denom(nc);
        h_pres += f64::from(n_pres_c) / d_c;
        h_abs += f64::from(nc - n_pres_c) / d_c;
        num_pos += ev.family_s_pos.get(&fam).copied().unwrap_or(0.0) / d_c;
        num_neg += ev.family_s_neg.get(&fam).copied().unwrap_or(0.0) / d_c;
    }
    let pi_b = 1.0 - bldg.kappa_b;
    let h_sum = h_pres + pi_b * h_abs;
    let (pp, pn) = if h_sum > 0.0 {
        let denom = 1.0 + GLS_RHO0 * h_sum;
        (num_pos / denom, (pi_b * num_neg) / denom)
    } else {
        (0.0, 0.0)
    };
    let pn_eff = saturate_negative_llr(pn);
    let (base_no_zero_ev, waived_abs_anchor, geo_term) = compute_v14_base_terms(bldg, ctx);
    let eff_is_anchored = bldg.has_cms_doctors || bldg.has_pecos_ffs || bldg.eff_has_nppes_primary;
    let zero_ev =
        if ev.n_pres_inf == 0 && !eff_is_anchored && bldg.alpha_b < ZERO_EV_SUPPRESS_MIN_ALPHA {
            ZERO_EVIDENCE_PENALTY
        } else {
            0.0
        };
    V14BldgGlsState {
        base_no_zero_ev,
        waived_abs_anchor,
        geo_term,
        has_street_row: bldg.has_street_row,
        eff_is_anchored,
        is_campus_anchor: bldg.is_campus_anchor,
        kappa_b: bldg.kappa_b,
        alpha_b: bldg.alpha_b,
        n_present_informative_elig: ev.n_pres_inf,
        pos_family_count: ev.family_present_count.len() as u32,
        state_idx,
        guard_logit: base_no_zero_ev + zero_ev + pp + pn_eff,
        pp,
        pn_eff,
        h_pres,
        h_abs,
        num_pos,
        num_neg,
        family_s_pos: ev.family_s_pos,
        family_s_neg: ev.family_s_neg,
        family_present_count: ev.family_present_count,
        present_mask: ev.present_mask,
        e_by_payer: ev.e_by_payer,
    }
}

fn v14_family_loo_totals(
    b_state: &V14BldgGlsState,
    nc: u32,
    n_pres_c: u32,
    fam: u16,
    is_pres: bool,
    e_p: f64,
) -> (f64, f64, f64, f64) {
    let d_c = gls_family_denom(nc);
    let s_pos_c = b_state.family_s_pos.get(&fam).copied().unwrap_or(0.0);
    let s_neg_c = b_state.family_s_neg.get(&fam).copied().unwrap_or(0.0);
    if nc <= 1 {
        return (
            (b_state.h_pres - f64::from(n_pres_c) / d_c).max(0.0),
            (b_state.h_abs - f64::from(nc - n_pres_c) / d_c).max(0.0),
            b_state.num_pos - s_pos_c / d_c,
            b_state.num_neg - s_neg_c / d_c,
        );
    }
    let d_c_wo = gls_family_denom(nc - 1);
    let n_pres_wo = n_pres_c.saturating_sub(u32::from(is_pres));
    let n_abs_wo = (nc - 1) - n_pres_wo;
    let e_pos_p = if is_pres { e_p } else { 0.0 };
    let e_neg_p = if is_pres { 0.0 } else { e_p };
    (
        (b_state.h_pres - f64::from(n_pres_c) / d_c + f64::from(n_pres_wo) / d_c_wo).max(0.0),
        (b_state.h_abs - f64::from(nc - n_pres_c) / d_c + f64::from(n_abs_wo) / d_c_wo).max(0.0),
        b_state.num_pos - s_pos_c / d_c + (s_pos_c - e_pos_p) / d_c_wo,
        b_state.num_neg - s_neg_c / d_c + (s_neg_c - e_neg_p) / d_c_wo,
    )
}

fn v14_guard_without_payer(
    b_state: &V14BldgGlsState,
    state_elig: &V14StateEligible,
    p_idx: usize,
    payer: &V14ActivePayer,
    is_npi_zero_winner: bool,
) -> (f64, u32) {
    if !state_elig.eligible_mask[p_idx] {
        return (b_state.guard_logit, b_state.pos_family_count);
    }
    let fam = payer.family_id;
    let nc = state_elig.family_counts.get(&fam).copied().unwrap_or(0);
    if nc == 0 {
        return (b_state.guard_logit, b_state.pos_family_count);
    }
    let n_pres_c = b_state.family_present_count.get(&fam).copied().unwrap_or(0);
    let is_pres = b_state.present_mask[p_idx];
    let (h_pres_wo, h_abs_wo, num_pos_wo, num_neg_wo) = v14_family_loo_totals(
        b_state,
        nc,
        n_pres_c,
        fam,
        is_pres,
        b_state.e_by_payer[p_idx],
    );
    let pi_b = 1.0 - b_state.kappa_b;
    let h_sum_wo = h_pres_wo + pi_b * h_abs_wo;
    let (pp_wo, pn_wo) = if h_sum_wo > 0.0 {
        let denom_wo = 1.0 + GLS_RHO0 * h_sum_wo;
        (num_pos_wo / denom_wo, (pi_b * num_neg_wo) / denom_wo)
    } else {
        (0.0, 0.0)
    };
    let pn_eff_wo = saturate_negative_llr(pn_wo);
    let rem_pres = b_state
        .n_present_informative_elig
        .saturating_sub(u32::from(is_pres));
    let zero_ev = if rem_pres == 0
        && !b_state.eff_is_anchored
        && b_state.alpha_b < ZERO_EV_SUPPRESS_MIN_ALPHA
    {
        ZERO_EVIDENCE_PENALTY
    } else {
        0.0
    };
    let pos_fams_wo = if is_pres && n_pres_c <= 1 {
        b_state.pos_family_count.saturating_sub(1)
    } else {
        b_state.pos_family_count
    };
    let relief_wo =
        zero_winner_relief_v14(is_npi_zero_winner, b_state, pos_fams_wo, pp_wo, pn_eff_wo);
    (
        b_state.base_no_zero_ev + zero_ev + pp_wo + pn_eff_wo + relief_wo,
        pos_fams_wo,
    )
}

fn compute_v14_gap_scales(b_states: &[V14BldgGlsState], best_guard: f64) -> Vec<f64> {
    let mut winner_families: HashSet<u16> = HashSet::new();
    if best_guard.is_finite() {
        for bs in b_states {
            if bs.has_street_row && bs.guard_logit >= best_guard - OFFICE_MARGIN_TOLERANCE {
                for &fam in bs.family_present_count.keys() {
                    winner_families.insert(fam);
                }
            }
        }
    }
    b_states
        .iter()
        .map(|bs| {
            let has_winner_overlap = bs
                .family_present_count
                .keys()
                .any(|fam| winner_families.contains(fam));
            if bs.kappa_b > 0.0 && (has_winner_overlap || bs.geo_term >= 0.0) {
                1.0 - bs.kappa_b
            } else {
                1.0
            }
        })
        .collect()
}

fn cap_assign_only(logit: f64, pos_fams: u32, is_eff_anc: bool, is_camp: bool) -> f64 {
    if pos_fams <= 1 && !is_eff_anc && !is_camp {
        logit.min(CAP_ASSIGN_ONLY_LOGIT)
    } else {
        logit
    }
}

struct V14LooEvalContext<'a> {
    buildings: &'a [V14BuildingInput],
    b_states: &'a [V14BldgGlsState],
    state_summaries: &'a [V14StateEligible],
    active_payers: &'a [V14ActivePayer],
    gap_scales: &'a [f64],
    should_apply_gap: bool,
    is_npi_zero_winner: bool,
}

fn compute_v14_payer_loo_logit(
    eval_ctx: &V14LooEvalContext<'_>,
    bidx: usize,
    p_idx: usize,
    pre_suite_z: f64,
    best_wo_cache: &mut [Option<f64>],
) -> f64 {
    let payer = &eval_ctx.active_payers[p_idx];
    if !payer.is_informative {
        return pre_suite_z;
    }
    let bs = &eval_ctx.b_states[bidx];
    let state_elig = &eval_ctx.state_summaries[bs.state_idx];
    let (g_wo, pos_fams_wo) =
        v14_guard_without_payer(bs, state_elig, p_idx, payer, eval_ctx.is_npi_zero_winner);
    let best_wo = if eval_ctx.should_apply_gap {
        if let Some(cached) = best_wo_cache[p_idx] {
            cached
        } else {
            let computed = best_street_office_logit(
                eval_ctx
                    .b_states
                    .iter()
                    .map(|other| {
                        v14_guard_without_payer(
                            other,
                            &eval_ctx.state_summaries[other.state_idx],
                            p_idx,
                            payer,
                            eval_ctx.is_npi_zero_winner,
                        )
                        .0
                    })
                    .zip(eval_ctx.buildings.iter().map(|ob| ob.has_street_row)),
            );
            best_wo_cache[p_idx] = Some(computed);
            computed
        }
    } else {
        f64::NEG_INFINITY
    };
    let gap_wo = if eval_ctx.should_apply_gap && best_wo.is_finite() {
        eval_ctx.gap_scales[bidx] * COMPETITION_GAMMA * (best_wo - g_wo - COMPETITION_M0).max(0.0)
    } else {
        0.0
    };
    let clamped = (g_wo - gap_wo).clamp(-LOGIT_CLAMP, LOGIT_CLAMP);
    cap_assign_only(
        clamped,
        pos_fams_wo,
        bs.eff_is_anchored,
        bs.is_campus_anchor,
    )
}

fn build_v14_outputs(
    eval_ctx: &V14LooEvalContext<'_>,
    pre_suite_logits: &[f64],
) -> Vec<V14BuildingOutput> {
    let n_payers = eval_ctx.active_payers.len();
    let mut best_wo_cache: Vec<Option<f64>> = vec![None; n_payers];
    let mut outputs = Vec::with_capacity(eval_ctx.buildings.len());
    for (bidx, bldg) in eval_ctx.buildings.iter().enumerate() {
        let bs = &eval_ctx.b_states[bidx];
        let pre_suite_z = pre_suite_logits[bidx];
        let mut loo_logits = Vec::with_capacity(bldg.present_payer_indices.len());
        for &p_idx in &bldg.present_payer_indices {
            if p_idx >= n_payers {
                continue;
            }
            let payer = &eval_ctx.active_payers[p_idx];
            let z_wo =
                compute_v14_payer_loo_logit(eval_ctx, bidx, p_idx, pre_suite_z, &mut best_wo_cache);
            loo_logits.push((payer.channel, payer.parent_id, z_wo));
        }
        outputs.push(V14BuildingOutput {
            guard_logit: bs.guard_logit,
            pre_suite_logit: pre_suite_z,
            eff_is_anchored: bs.eff_is_anchored,
            is_campus_anchor: bs.is_campus_anchor,
            loo_logits,
        });
    }
    outputs
}

/// Score all non-mail stage buildings for one V14 candidate NPI with observability-conditional GLS.
pub fn score_npi_v14<F>(
    buildings: &[V14BuildingInput],
    active_payers: &[V14ActivePayer],
    n_doc_bldgs: u32,
    n_pecos_bldgs: u32,
    has_eff_pri_any: bool,
    is_organization: bool,
    is_regionally_skipped: F,
) -> Vec<V14BuildingOutput>
where
    F: Fn(u8, u16, [u8; 2]) -> bool,
{
    if buildings.is_empty() {
        return Vec::new();
    }
    let ctx = V14NpiContext {
        n_doc_bldgs,
        n_pecos_bldgs,
        has_eff_pri_any,
        is_organization,
    };
    let (state_to_idx, state_summaries) =
        build_v14_state_eligible(buildings, active_payers, &is_regionally_skipped);
    let mut b_states: Vec<V14BldgGlsState> = buildings
        .iter()
        .map(|bldg| {
            let state_idx = state_to_idx[&bldg.state];
            eval_v14_bldg_state(
                bldg,
                state_idx,
                &state_summaries[state_idx],
                active_payers,
                &ctx,
            )
        })
        .collect();
    let initial_best = best_street_office_logit(
        b_states
            .iter()
            .map(|bs| bs.guard_logit)
            .zip(buildings.iter().map(|bldg| bldg.has_street_row)),
    );
    let is_non_high_fanout = is_organization
        || active_payers
            .iter()
            .all(|payer| !payer.is_informative || payer.n_locs <= EXTREME_FANOUT_FREE_LOCS);
    let is_npi_zero_winner = initial_best.is_finite()
        && initial_best < ZERO_WINNER_LOGIT_THRESHOLD
        && is_non_high_fanout;
    if is_npi_zero_winner {
        for bs in &mut b_states {
            bs.guard_logit +=
                zero_winner_relief_v14(true, bs, bs.pos_family_count, bs.pp, bs.pn_eff);
        }
    }
    let best_guard = best_street_office_logit(
        b_states
            .iter()
            .map(|bs| bs.guard_logit)
            .zip(buildings.iter().map(|bldg| bldg.has_street_row)),
    );
    let should_apply_gap = !is_organization && buildings.len() >= 2 && best_guard.is_finite();
    let gap_scales = compute_v14_gap_scales(&b_states, best_guard);
    let pre_suite_logits: Vec<f64> = b_states
        .iter()
        .enumerate()
        .map(|(bidx, bs)| {
            let gap = if should_apply_gap {
                gap_scales[bidx]
                    * COMPETITION_GAMMA
                    * (best_guard - bs.guard_logit - COMPETITION_M0).max(0.0)
            } else {
                0.0
            };
            let clamped = (bs.guard_logit - gap).clamp(-LOGIT_CLAMP, LOGIT_CLAMP);
            cap_assign_only(
                clamped,
                bs.pos_family_count,
                bs.eff_is_anchored,
                bs.is_campus_anchor,
            )
        })
        .collect();
    let eval_ctx = V14LooEvalContext {
        buildings,
        b_states: &b_states,
        state_summaries: &state_summaries,
        active_payers,
        gap_scales: &gap_scales,
        should_apply_gap,
        is_npi_zero_winner,
    };
    build_v14_outputs(&eval_ctx, &pre_suite_logits)
}

/// Inputs for one-way post-cap office merge of independent V13 and V14 decisions.
pub struct OfficeMergeInput<'a> {
    pub v13_pre_suite: f64,
    pub v13_row_logit: f64,
    pub v13_pivotal: Option<u16>,
    pub v13_eff_anchored: bool,
    pub v13_complete_debits: &'a [(u8, u16, f64)],
    pub v14_pre_suite: f64,
    pub v14_row_logit: f64,
    pub v14_pivotal: Option<u16>,
    pub v14_eff_anchored: bool,
    pub v14_is_camp: bool,
    pub v14_loo_logits: &'a [(u8, u16, f64)],
    pub captivity: BuildingCaptivity,
    pub is_prec_unknown: bool,
    pub is_prec_city_zip: bool,
}

/// Merged office-level V14 outcome with parent-scoped debits and `_unmatched_score`.
pub struct OfficeMergeOutcome {
    pub is_v14_adopted: bool,
    pub final_pre_suite: f64,
    pub final_row_logit: f64,
    pub final_gl: f64,
    pub final_score: i16,
    pub final_tier: i16,
    pub final_pivotal: Option<u16>,
    pub final_is_anchored: bool,
    pub unmatched_score: Option<i16>,
    pub parent_debits: Vec<(u8, u16, f64)>,
}

fn build_v13_only_merge_outcome(input: &OfficeMergeInput<'_>) -> OfficeMergeOutcome {
    let (gl, sc, tier) = finalize_row_score(
        input.v13_row_logit,
        false,
        input.is_prec_unknown,
        input.is_prec_city_zip,
    );
    let parent_debits = input
        .v13_complete_debits
        .iter()
        .map(|&(ch, pid, debit)| {
            (
                ch,
                pid,
                ceil_conservative_debit_6(input.v13_pre_suite, debit),
            )
        })
        .collect();
    OfficeMergeOutcome {
        is_v14_adopted: false,
        final_pre_suite: input.v13_pre_suite,
        final_row_logit: input.v13_row_logit,
        final_gl: gl,
        final_score: sc,
        final_tier: tier,
        final_pivotal: input.v13_pivotal,
        final_is_anchored: input.v13_eff_anchored,
        unmatched_score: None,
        parent_debits,
    }
}

fn compute_v14_merged_debits(
    input: &OfficeMergeInput<'_>,
    final_pre_suite: f64,
) -> Vec<(u8, u16, f64)> {
    let can_credit_all_parents =
        input.captivity.alpha_b > 0.0 && (input.v14_eff_anchored || input.v14_is_camp);
    let mut v14_loo_by_key: HashMap<(u8, u16), f64> =
        HashMap::with_capacity(input.v14_loo_logits.len());
    for &(ch, pid, z_wo) in input.v14_loo_logits {
        v14_loo_by_key.insert((ch, pid), z_wo);
    }
    let mut parent_debits = Vec::with_capacity(input.v13_complete_debits.len());
    for &(ch, pid, v13_debit) in input.v13_complete_debits {
        let v13_loo_pre = input.v13_pre_suite - v13_debit;
        let mut v13_loo_eff = input.v13_row_logit.min(v13_loo_pre);
        if input.v13_pivotal == Some(pid) {
            v13_loo_eff = v13_loo_eff.min(BELOW_DEFAULT_LOGIT);
        }
        let target_loo = if input.captivity.capt_parent_id == Some(pid) || can_credit_all_parents {
            let v14_loo_p = v14_loo_by_key
                .get(&(ch, pid))
                .copied()
                .unwrap_or(input.v14_pre_suite);
            final_pre_suite.min(v13_loo_eff.max(v14_loo_p))
        } else {
            final_pre_suite.min(v13_loo_eff)
        };
        let exact_debit = (final_pre_suite - target_loo).max(0.0);
        let stored_debit = ceil_conservative_debit_6(final_pre_suite, exact_debit);
        parent_debits.push((ch, pid, stored_debit));
    }
    parent_debits
}

/// Merge independent V13 and V14 office decisions one-way with strict parent-scoped LOO debits.
pub fn merge_office_v13_v14(input: &OfficeMergeInput<'_>) -> OfficeMergeOutcome {
    if input.v14_row_logit <= input.v13_row_logit {
        return build_v13_only_merge_outcome(input);
    }
    let (_, v13_score, _) = finalize_row_score(
        input.v13_row_logit,
        false,
        input.is_prec_unknown,
        input.is_prec_city_zip,
    );
    let final_row_logit = input.v14_row_logit;
    let final_pre_suite = input.v14_pre_suite.max(input.v13_pre_suite);
    let (gl, final_score, tier) = finalize_row_score(
        final_row_logit,
        false,
        input.is_prec_unknown,
        input.is_prec_city_zip,
    );
    let unmatched_score = (final_score > v13_score).then_some(v13_score);
    let parent_debits = compute_v14_merged_debits(input, final_pre_suite);
    OfficeMergeOutcome {
        is_v14_adopted: true,
        final_pre_suite,
        final_row_logit,
        final_gl: gl,
        final_score,
        final_tier: tier,
        final_pivotal: input.v14_pivotal,
        final_is_anchored: input.v14_eff_anchored,
        unmatched_score,
        parent_debits,
    }
}
