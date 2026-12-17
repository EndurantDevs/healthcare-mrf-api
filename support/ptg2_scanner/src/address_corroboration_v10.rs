//! Scoring Version 10 (`V10-C`) helpers: continuous pairwise co-contracting
//! silence (`PPCC-Cont`), hardened stale-primary revocation, conditional local
//! secondary relief, `FullMargin` dual-logit capping, and monotonic fixed-anchor
//! O(1) LOO debits.

use std::collections::{HashMap, HashSet};

use crate::address_corroboration::{
    geo_distance_logit, haversine_miles, independently_supported, independently_supported_exact,
    independently_supported_secondary, SourceReliability, ABSENCE_LLR_TEMPER,
    ABSENCE_SENSITIVITY_CAP, ANCHOR_CORROBORATION_MIN_PAYERS, BELOW_DEFAULT_LOGIT,
    BEST_OFFICE_MARGIN, DOC_FANOUT_EXP, GEO_MID_MILES, GEO_NEAR_MILES, LOGIT_CLAMP,
    OFFICE_MARGIN_TOLERANCE, PECOS_FANOUT_EXP, V5_LOGIT_BIAS, W_CMS_DOCTORS, W_CMS_DOCTORS_ABSENT,
    W_NPPES_PRIMARY, W_NPPES_PRIMARY_ABSENT, W_PECOS_FFS, W_PECOS_FFS_CO_BONUS,
    W_RECENT_PRIMARY_HERE, ZERO_EVIDENCE_PENALTY,
};

/// Beta-Binomial shrinkage prior centered at unified contracting (`pi = 1`).
pub const SILENCE_COCONTRACT_PRIOR: f64 = 0.75;
/// Lookback window (months) required before 1-lagging-payer primary revocation.
pub const STALE_PRIMARY_LOOKBACK_MONTHS: u32 = 60;
/// Maximum positive payers on primary eligible for stale-primary revocation.
pub const STALE_PRIMARY_REVOKE_MAX_PAYERS: u32 = 1;
/// Minimum positive payers on a CMS Doctors hub for 1-lagging-payer revocation.
pub const STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS: u32 = 3;
/// Minimum coverage-aware contradicting payers for distance/OOS revocation.
pub const STALE_PRIMARY_REVOKE_MIN_CONTRADICTING: u32 = 2;
/// Minimum coverage-aware contradicting payers for local 0-payer revocation.
pub const STALE_PRIMARY_REVOKE_LOCAL_ZERO_MIN_CONTRADICTING: u32 = 3;
/// Distance threshold (miles) establishing a non-commuter relocation.
pub const STALE_PRIMARY_REVOKE_FAR_MILES: f64 = GEO_MID_MILES;

const MAX_SAFE_Q: f64 = 0.999_999;

/// Quantize a reliability parameter to PostgreSQL `real` (`f32`) precision so
/// Rust full-build scoring and SQL partial refreshes share identical inputs.
#[inline]
pub fn quantize_f32_for_storage(value: f64) -> f64 {
    ((value * 1_000_000.0).round() / 1_000_000.0) as f32 as f64
}

/// Normalize fitted reliability values to PostgreSQL `real`-compatible values
/// before scoring and calibration export.
#[inline]
pub fn quantize_reliability_for_storage(rel: SourceReliability) -> SourceReliability {
    let p = quantize_f32_for_storage(rel.p).clamp(0.0, 1.0);
    let q = quantize_f32_for_storage(rel.q).clamp(1e-6, MAX_SAFE_Q);
    let llr_pos = quantize_f32_for_storage(rel.llr_pos).max(0.0);
    let llr_neg = quantize_f32_for_storage(rel.llr_neg).min(0.0);
    SourceReliability {
        p,
        q,
        avg_locs_per_npi: (rel.avg_locs_per_npi * 1000.0).round() / 1000.0,
        n_npis: rel.n_npis,
        llr_pos,
        llr_neg,
    }
}

/// Random-exposure Dawid-Skene negative LLR at contracting probability `pi`.
#[inline]
pub fn llr_neg_at_pi(rel: SourceReliability, pi: f64) -> f64 {
    if pi >= 1.0 - 1e-12 {
        return rel.llr_neg;
    }
    if pi <= 0.0 {
        return 0.0;
    }
    let pi_clamped = pi.clamp(0.0, 1.0);
    let p_neg = rel.p.clamp(0.0, ABSENCE_SENSITIVITY_CAP);
    let q_safe = rel.q.clamp(0.0, MAX_SAFE_Q);
    let num = (1.0 - pi_clamped * p_neg).max(1e-12);
    let den = (1.0 - pi_clamped * q_safe).max(1e-12);
    (ABSENCE_LLR_TEMPER * (num / den).ln()).min(0.0)
}

/// Compact per-NPI stage building bitset (`u64` inline fast path up to 64 sites).
#[derive(Debug, Clone)]
pub enum BldgBitset {
    Inline(u64),
    Wide(Vec<u64>),
}

impl BldgBitset {
    #[inline]
    pub fn new(n_buildings: usize) -> Self {
        if n_buildings <= 64 {
            Self::Inline(0)
        } else {
            Self::Wide(vec![0u64; n_buildings.div_ceil(64)])
        }
    }

    #[inline]
    pub fn set(&mut self, idx: usize) {
        match self {
            Self::Inline(bits) => *bits |= 1u64 << idx,
            Self::Wide(words) => words[idx >> 6] |= 1u64 << (idx & 63),
        }
    }

    #[inline]
    pub fn contains(&self, idx: usize) -> bool {
        match self {
            Self::Inline(bits) => (*bits & (1u64 << idx)) != 0,
            Self::Wide(words) => (words[idx >> 6] & (1u64 << (idx & 63))) != 0,
        }
    }

    #[inline]
    pub fn count_ones(&self) -> u32 {
        match self {
            Self::Inline(bits) => bits.count_ones(),
            Self::Wide(words) => words.iter().map(|w| w.count_ones()).sum(),
        }
    }

    #[inline]
    pub fn intersection_count(&self, other: &Self) -> u32 {
        match (self, other) {
            (Self::Inline(a), Self::Inline(b)) => (a & b).count_ones(),
            (Self::Wide(a), Self::Wide(b)) => a
                .iter()
                .zip(b.iter())
                .map(|(x, y)| (x & y).count_ones())
                .sum(),
            _ => 0,
        }
    }
}

/// Canonical active payer entry for one NPI (post FHIR-overrides-MRF dedup).
#[derive(Debug, Clone)]
pub struct ActivePayerInfo {
    pub channel: u8,
    pub parent_id: u16,
    pub rel: SourceReliability,
    pub present_mask: BldgBitset,
    pub positive_mask: BldgBitset,
    pub positive_count: u32,
}

/// Pairwise conditional co-contracting weight `|B^+(j) ∩ B(k)| / |B^+(j)|`.
#[inline]
pub fn co_contract_weight(supporter: &ActivePayerInfo, target: &ActivePayerInfo) -> f64 {
    if supporter.positive_count == 0 {
        return 0.0;
    }
    f64::from(
        supporter
            .positive_mask
            .intersection_count(&target.present_mask),
    ) / f64::from(supporter.positive_count)
}

const DENSE_PAIR_CACHE_MAX_PAYERS: usize = 256;

#[derive(Debug, Clone)]
enum PairCacheStorage {
    Empty,
    Dense(Vec<f64>),
    Sparse(HashMap<(u32, u32), f64>),
}

/// Per-NPI lazy cache for pairwise `co_contract_weight(j, k)` so single-building
/// NPIs allocate nothing and wide payer sets scale with evaluated pairs only.
#[derive(Debug, Clone)]
pub struct CoContractWeightCache {
    n_payers: usize,
    storage: PairCacheStorage,
}

impl CoContractWeightCache {
    pub fn new(n_payers: usize) -> Self {
        Self {
            n_payers,
            storage: PairCacheStorage::Empty,
        }
    }

    #[inline]
    pub fn get_or_compute(
        &mut self,
        sup_idx: usize,
        tgt_idx: usize,
        active_payers: &[ActivePayerInfo],
    ) -> f64 {
        if matches!(self.storage, PairCacheStorage::Empty) {
            self.storage = if self.n_payers <= DENSE_PAIR_CACHE_MAX_PAYERS {
                PairCacheStorage::Dense(vec![f64::NAN; self.n_payers * self.n_payers])
            } else {
                PairCacheStorage::Sparse(HashMap::new())
            };
        }
        match &mut self.storage {
            PairCacheStorage::Dense(entries) => {
                let slot = sup_idx * self.n_payers + tgt_idx;
                let cached = entries[slot];
                if !cached.is_nan() {
                    return cached;
                }
                let val = co_contract_weight(&active_payers[sup_idx], &active_payers[tgt_idx]);
                entries[slot] = val;
                val
            }
            PairCacheStorage::Sparse(entries) => {
                let key = (sup_idx as u32, tgt_idx as u32);
                if let Some(&cached) = entries.get(&key) {
                    return cached;
                }
                let val = co_contract_weight(&active_payers[sup_idx], &active_payers[tgt_idx]);
                entries.insert(key, val);
                val
            }
            PairCacheStorage::Empty => unreachable!("storage initialized above"),
        }
    }
}

/// Per-building metadata used by V10 stale-primary revocation.
#[derive(Debug, Clone)]
pub struct RevokeBuildingMeta {
    pub has_pri: bool,
    pub has_recent_pri: bool,
    pub has_doc: bool,
    pub has_pecos: bool,
    pub geo: Option<(f64, f64)>,
    pub state: [u8; 2],
    pub positive_payer_count: u32,
    pub present_payers: Vec<(u8, u16)>,
    pub positive_payers: Vec<(u8, u16)>,
}

/// NPI-level inputs for hardened stale-primary revocation.
pub struct RevokeStalePrimaryInput<'a> {
    pub buildings: &'a [RevokeBuildingMeta],
    pub is_organization: bool,
    pub has_recent_registry_activity: bool,
    pub is_stale_60m_registry: bool,
}

fn min_pair_distance(
    left: &[usize],
    right: &[usize],
    buildings: &[RevokeBuildingMeta],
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

fn has_nearby_medical_anchor(pri_indices: &[usize], buildings: &[RevokeBuildingMeta]) -> bool {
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
    buildings: &[RevokeBuildingMeta],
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

fn count_contradicting_payers<F>(
    pri_indices: &[usize],
    med_indices: &[usize],
    buildings: &[RevokeBuildingMeta],
    pri_present_payers: &HashSet<(u8, u16)>,
    is_regionally_skipped: &F,
) -> usize
where
    F: Fn(u8, u16, [u8; 2]) -> bool,
{
    let mut contradicting: HashSet<(u8, u16)> = HashSet::new();
    for &mi in med_indices {
        for &(ch, pid) in &buildings[mi].positive_payers {
            if pri_present_payers.contains(&(ch, pid)) {
                continue;
            }
            let covers_any_primary = pri_indices
                .iter()
                .any(|&pi| !is_regionally_skipped(ch, pid, buildings[pi].state));
            if covers_any_primary {
                contradicting.insert((ch, pid));
            }
        }
    }
    contradicting.len()
}

/// Evaluate hardened V10 stale-primary revocation for one NPI.
pub fn evaluate_stale_primary_revocation<F>(
    input: &RevokeStalePrimaryInput<'_>,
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

    let best_pri_payers = pri_indices
        .iter()
        .map(|&i| buildings[i].positive_payer_count)
        .max()
        .unwrap_or(0);
    if best_pri_payers > STALE_PRIMARY_REVOKE_MAX_PAYERS {
        return false;
    }
    let has_pri_geo = pri_indices.iter().any(|&i| buildings[i].geo.is_some());
    let mut pri_states: Vec<[u8; 2]> = Vec::new();
    let mut pri_present: HashSet<(u8, u16)> = HashSet::new();
    let mut pri_positive: HashSet<(u8, u16)> = HashSet::new();
    for &pi in &pri_indices {
        let st = buildings[pi].state;
        if st != [0, 0] && !pri_states.contains(&st) {
            pri_states.push(st);
        }
        for &k in &buildings[pi].present_payers {
            pri_present.insert(k);
        }
        for &k in &buildings[pi].positive_payers {
            pri_positive.insert(k);
        }
    }

    let med_all: Vec<usize> = buildings
        .iter()
        .enumerate()
        .filter_map(|(i, b)| {
            ((b.has_doc || b.has_pecos)
                && b.positive_payer_count >= ANCHOR_CORROBORATION_MIN_PAYERS
                && (b.geo.is_some() || !has_pri_geo))
                .then_some(i)
        })
        .collect();

    if best_pri_payers == 0 {
        if med_all.is_empty() {
            return false;
        }
        let u_pri = count_contradicting_payers(
            &pri_indices,
            &med_all,
            buildings,
            &pri_present,
            &is_regionally_skipped,
        );
        // Geocoded nearby primaries (<= 20 mi) were already vetoed by
        // `has_nearby_medical_anchor`, and geocoded > 20 mi revoke at `u_pri >= 2`.
        // The stricter `u_pri >= 3` bar therefore governs un-geocoded same-state
        // zero-payer primaries that cannot be distance-verified.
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

    // 1-lagging-payer branch requires known stale (>= 60m) registry activity and CMS Doctors hub.
    if !input.is_stale_60m_registry {
        return false;
    }
    let med_doc: Vec<usize> = med_all
        .into_iter()
        .filter(|&i| buildings[i].has_doc)
        .collect();
    let max_med_doc_payers = med_doc
        .iter()
        .map(|&i| buildings[i].positive_payer_count)
        .max()
        .unwrap_or(0);
    if max_med_doc_payers < STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS {
        return false;
    }
    let u_pri_doc = count_contradicting_payers(
        &pri_indices,
        &med_doc,
        buildings,
        &pri_present,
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
    if !relocated_oos || pri_positive.is_empty() {
        return false;
    }
    let mut med_doc_positive: HashSet<(u8, u16)> = HashSet::new();
    for &mi in &med_doc {
        for &k in &buildings[mi].positive_payers {
            med_doc_positive.insert(k);
        }
    }
    pri_positive.iter().all(|k| med_doc_positive.contains(k))
}

/// Inputs for computing V10 guard & adjusted logits for one stage building.
#[derive(Debug, Clone, Copy)]
pub struct BuildingV10ScoreInput {
    pub has_cms_doctors: bool,
    pub has_pecos_ffs: bool,
    pub eff_has_nppes_primary: bool,
    pub has_recent_nppes_primary: bool,
    pub n_cms_doctors_buildings: u32,
    pub n_pecos_ffs_buildings: u32,
    pub eff_npi_has_primary_anywhere: bool,
    pub is_organization: bool,
    pub has_street_row: bool,
    pub distance_to_anchor_miles: Option<f64>,
    pub is_distance_anchor: bool,
    pub moved_out_of_state: bool,
    pub present_pos_sum: f64,
    pub distinct_payer_count: u32,
    pub positive_payer_count: u32,
    pub full_silence_logit: f64,
    pub ppcc_silence_logit: f64,
}

/// Dual-logit V10 score output for one stage building.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BuildingV10Score {
    pub unclipped_guard_logit: f64,
    pub guard_logit: f64,
    pub adj_logit: f64,
    pub pri_relief: f64,
    pub doc_relief: f64,
}

/// Compute V10 `guard_logit` (full V9 silence, no relief) and `adj_logit`
/// (`PPCC-Cont` silence + conditional local secondary relief) from shared base.
pub fn compute_building_v10_logits(input: &BuildingV10ScoreInput) -> BuildingV10Score {
    let mut base = V5_LOGIT_BIAS + input.present_pos_sum;
    if input.has_cms_doctors {
        let scale = 1.0 / f64::from(input.n_cms_doctors_buildings.max(1)).powf(DOC_FANOUT_EXP);
        base += W_CMS_DOCTORS * scale;
        if input.has_pecos_ffs {
            base += W_PECOS_FFS_CO_BONUS;
        }
    } else if input.has_pecos_ffs {
        let scale = 1.0 / f64::from(input.n_pecos_ffs_buildings.max(1)).powf(PECOS_FANOUT_EXP);
        base += W_PECOS_FFS * scale;
    } else if input.n_cms_doctors_buildings > 0 {
        base += W_CMS_DOCTORS_ABSENT;
    }

    if input.eff_has_nppes_primary {
        base += W_NPPES_PRIMARY;
        if input.has_recent_nppes_primary {
            base += W_RECENT_PRIMARY_HERE;
        }
    } else if input.eff_npi_has_primary_anywhere {
        base += W_NPPES_PRIMARY_ABSENT;
    }

    if !input.is_organization {
        base += geo_distance_logit(
            input.distance_to_anchor_miles,
            input.is_distance_anchor,
            input.moved_out_of_state,
        );
    }

    if input.distinct_payer_count == 0
        && !input.has_cms_doctors
        && !input.has_pecos_ffs
        && !input.eff_has_nppes_primary
    {
        base += ZERO_EVIDENCE_PENALTY;
    }

    let local_sec_eligible = !input.is_organization
        && input.has_street_row
        && !input.moved_out_of_state
        && input.positive_payer_count >= 2
        && input
            .distance_to_anchor_miles
            .is_some_and(|d| d.is_finite() && d <= GEO_NEAR_MILES);
    let pri_relief =
        if local_sec_eligible && !input.eff_has_nppes_primary && input.eff_npi_has_primary_anywhere
        {
            -W_NPPES_PRIMARY_ABSENT
        } else {
            0.0
        };
    let doc_relief = if local_sec_eligible
        && !input.has_cms_doctors
        && !input.has_pecos_ffs
        && input.n_cms_doctors_buildings > 0
    {
        -W_CMS_DOCTORS_ABSENT
    } else {
        0.0
    };

    let unclipped_guard_logit = base + input.full_silence_logit;
    BuildingV10Score {
        unclipped_guard_logit,
        guard_logit: unclipped_guard_logit.clamp(-LOGIT_CLAMP, LOGIT_CLAMP),
        adj_logit: (base + input.ppcc_silence_logit + pri_relief + doc_relief)
            .clamp(-LOGIT_CLAMP, LOGIT_CLAMP),
        pri_relief,
        doc_relief,
    }
}

/// Compute `PPCC-Cont` silence, full V9 silence, and exact signed per-payer
/// silence LOO debits `S_b - S_b^{-p}` for one stage building.
///
/// `PPCC-Cont` applies when `!is_org || m_b >= 2` (blocking single-payer org
/// silence attenuation where no margin cap exists).
pub fn compute_building_ppcc_silence(
    bidx: usize,
    bldg_state: [u8; 2],
    is_org: bool,
    active_payers: &[ActivePayerInfo],
    pair_cache: &mut CoContractWeightCache,
    is_regionally_skipped: impl Fn(u8, u16, [u8; 2]) -> bool,
) -> (f64, f64, HashMap<(u8, u16), f64>) {
    let mut supporters: Vec<usize> = Vec::new();
    let mut silent: Vec<usize> = Vec::new();
    for (idx, payer) in active_payers.iter().enumerate() {
        if payer.present_mask.contains(bidx) {
            if payer.positive_mask.contains(bidx) {
                supporters.push(idx);
            }
        } else if !is_regionally_skipped(payer.channel, payer.parent_id, bldg_state) {
            silent.push(idx);
        }
    }

    let m_b = supporters.len();
    let ppcc_active = m_b > 0 && (!is_org || m_b >= 2);
    let mut full_sil = 0.0_f64;
    let mut ppcc_sil = 0.0_f64;
    let mut sil_debits: HashMap<(u8, u16), f64> = HashMap::with_capacity(supporters.len());

    let mut sum_w_by_silent: Vec<f64> = Vec::with_capacity(silent.len());
    let mut cur_neg_by_silent: Vec<f64> = Vec::with_capacity(silent.len());
    for &k_idx in &silent {
        let target = &active_payers[k_idx];
        let full_k = target.rel.llr_neg;
        full_sil += full_k;
        if ppcc_active {
            let sum_w: f64 = supporters
                .iter()
                .map(|&j_idx| pair_cache.get_or_compute(j_idx, k_idx, active_payers))
                .sum();
            let pi = ((SILENCE_COCONTRACT_PRIOR + sum_w) / (SILENCE_COCONTRACT_PRIOR + m_b as f64))
                .clamp(0.0, 1.0);
            let cur_k = llr_neg_at_pi(target.rel, pi);
            ppcc_sil += cur_k;
            sum_w_by_silent.push(sum_w);
            cur_neg_by_silent.push(cur_k);
        } else {
            ppcc_sil += full_k;
        }
    }

    if ppcc_active && !silent.is_empty() {
        let post_ppcc_active = m_b > 1 && (!is_org || m_b > 2);
        for &p_idx in &supporters {
            let p_info = &active_payers[p_idx];
            let mut delta = 0.0_f64;
            for (s_pos, &k_idx) in silent.iter().enumerate() {
                let target = &active_payers[k_idx];
                let wo_k = if !post_ppcc_active {
                    target.rel.llr_neg
                } else {
                    let w_pk = pair_cache.get_or_compute(p_idx, k_idx, active_payers);
                    let rem_w = (sum_w_by_silent[s_pos] - w_pk).max(0.0);
                    let pi_wo = ((SILENCE_COCONTRACT_PRIOR + rem_w)
                        / (SILENCE_COCONTRACT_PRIOR + (m_b - 1) as f64))
                        .clamp(0.0, 1.0);
                    llr_neg_at_pi(target.rel, pi_wo)
                };
                delta += cur_neg_by_silent[s_pos] - wo_k;
            }
            sil_debits.insert((p_info.channel, p_info.parent_id), delta);
        }
    }

    (full_sil, ppcc_sil, sil_debits)
}

/// Inputs for V10 `FullMargin` (`z_guard` only) cap and escape evaluation.
#[derive(Debug, Clone, Copy)]
pub struct FullMarginInput {
    pub guard_logit: f64,
    pub adj_logit: f64,
    pub best_guard_logit: f64,
    pub is_organization: bool,
    pub is_confirmed: bool,
    pub is_secondary: bool,
    pub distinct_payer_count: u32,
    pub exact_payer_count: u32,
    pub strongest_vote: f64,
}

/// Evaluate V10 `FullMargin` (`z_guard` only) cap and escape for one row.
pub fn apply_v10_full_margin(input: &FullMarginInput) -> (f64, bool) {
    let fails_margin = !input.is_organization
        && input.best_guard_logit.is_finite()
        && input.guard_logit
            < input.best_guard_logit - BEST_OFFICE_MARGIN - OFFICE_MARGIN_TOLERANCE;
    if !fails_margin {
        return (input.adj_logit, false);
    }
    let escape = (input.is_confirmed
        && independently_supported(
            input.guard_logit,
            input.distinct_payer_count,
            input.strongest_vote,
        ))
        || (input.is_secondary
            && independently_supported_secondary(
                input.guard_logit,
                input.exact_payer_count,
                input.strongest_vote,
            ))
        || independently_supported_exact(
            input.guard_logit,
            input.exact_payer_count,
            input.strongest_vote,
        );
    if escape {
        (input.adj_logit, false)
    } else {
        (input.adj_logit.min(BELOW_DEFAULT_LOGIT), true)
    }
}

/// Counterfactual `best_guard` across street buildings if payer `(ch, pid)` is
/// removed from the NPI (holding anchor/revocation mode fixed and applying
/// vote removal and silent-building lift on unclipped guard sums before clamping).
pub struct StreetGuardBuilding<'a> {
    pub has_street_row: bool,
    pub unclipped_guard_logit: f64,
    pub distinct_payer_count: u32,
    pub eff_is_anchored: bool,
    pub state: [u8; 2],
    pub present_pos_by_payer: &'a HashMap<(u8, u16), f64>,
}

pub fn best_guard_without_payer<F>(
    buildings: &[StreetGuardBuilding<'_>],
    removed_ch: u8,
    removed_pid: u16,
    removed_llr_neg: f64,
    is_regionally_skipped: F,
) -> f64
where
    F: Fn(u8, u16, [u8; 2]) -> bool,
{
    let mut best = f64::NEG_INFINITY;
    for b in buildings {
        if !b.has_street_row {
            continue;
        }
        let z_wo = if let Some(&pos) = b.present_pos_by_payer.get(&(removed_ch, removed_pid)) {
            let zero_ev = if b.distinct_payer_count <= 1 && !b.eff_is_anchored {
                ZERO_EVIDENCE_PENALTY
            } else {
                0.0
            };
            (b.unclipped_guard_logit - pos + zero_ev).clamp(-LOGIT_CLAMP, LOGIT_CLAMP)
        } else if !is_regionally_skipped(removed_ch, removed_pid, b.state) {
            (b.unclipped_guard_logit - removed_llr_neg).clamp(-LOGIT_CLAMP, LOGIT_CLAMP)
        } else {
            b.unclipped_guard_logit.clamp(-LOGIT_CLAMP, LOGIT_CLAMP)
        };
        best = best.max(z_wo);
    }
    best
}

/// Inputs for computing the row-level margin-cap transition LOO debit floor.
#[derive(Debug, Clone, Copy)]
pub struct MarginTransitionInput {
    pub base_debit: f64,
    pub unclipped_guard_logit: f64,
    pub adj_logit: f64,
    pub best_guard_wo_p: f64,
    pub removed_pos: f64,
    pub remaining_strongest_vote: f64,
    pub distinct_payer_count: u32,
    pub eff_is_anchored: bool,
    pub is_confirmed: bool,
    pub is_secondary: bool,
    pub exact_payers_wo_p: u32,
}

/// Compute row-level margin-cap transition LOO debit floor when removing payer
/// `p` causes an uncapped non-org row to fail post-removal `FullMargin` + escape.
pub fn margin_transition_loo_debit(input: &MarginTransitionInput) -> f64 {
    if input.adj_logit <= BELOW_DEFAULT_LOGIT || !input.best_guard_wo_p.is_finite() {
        return input.base_debit;
    }
    let becomes_zero_ev = input.distinct_payer_count <= 1 && !input.eff_is_anchored;
    let zero_ev_delta = if becomes_zero_ev {
        ZERO_EVIDENCE_PENALTY
    } else {
        0.0
    };
    let zg_loo = (input.unclipped_guard_logit - input.removed_pos + zero_ev_delta)
        .clamp(-LOGIT_CLAMP, LOGIT_CLAMP);
    if zg_loo >= input.best_guard_wo_p - BEST_OFFICE_MARGIN - OFFICE_MARGIN_TOLERANCE {
        return input.base_debit;
    }
    let rem_payers = input.distinct_payer_count.saturating_sub(1);
    let escape_loo = (input.is_confirmed
        && independently_supported(zg_loo, rem_payers, input.remaining_strongest_vote))
        || (input.is_secondary
            && independently_supported_secondary(
                zg_loo,
                input.exact_payers_wo_p,
                input.remaining_strongest_vote,
            ))
        || independently_supported_exact(
            zg_loo,
            input.exact_payers_wo_p,
            input.remaining_strongest_vote,
        );
    if escape_loo {
        return input.base_debit;
    }
    let consumer_zero_ev = if becomes_zero_ev {
        -ZERO_EVIDENCE_PENALTY
    } else {
        0.0
    };
    let floor_debit = (input.adj_logit - BELOW_DEFAULT_LOGIT - consumer_zero_ev).max(0.0);
    input.base_debit.max(floor_debit)
}

/// Compute one V10 payer's monotonic base LOO debit (`>= 0.0`) from its positive vote,
/// signed PPCC silence delta, and optional 2-payer anchor-relief clawback.
#[inline]
pub fn clamped_v10_base_debit(pos_logit: f64, ppcc_sil_delta: f64, relief_debit: f64) -> f64 {
    if pos_logit > 0.0 {
        (pos_logit + ppcc_sil_delta + relief_debit).max(0.0)
    } else {
        0.0
    }
}

/// Helper to return `(max1, max2)` across an iterator of non-negative votes.
#[inline]
pub fn top_two_votes(votes: impl Iterator<Item = f64>) -> (f64, f64) {
    let (mut max1, mut max2) = (0.0_f64, 0.0_f64);
    for v in votes {
        if v > max1 {
            max2 = max1;
            max1 = v;
        } else if v > max2 {
            max2 = v;
        }
    }
    (max1, max2)
}

#[inline]
pub fn remaining_strongest(removed_vote: f64, max1: f64, max2: f64) -> f64 {
    if (removed_vote - max1).abs() <= 1e-12 {
        max2
    } else {
        max1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_rel(p: f64, q: f64) -> SourceReliability {
        quantize_reliability_for_storage(SourceReliability::from_pq(p, q, 2.0, 500))
    }

    #[test]
    fn llr_neg_at_pi_matches_endpoints_and_concavity() {
        let rel = mk_rel(0.70, 0.22);
        assert_eq!(llr_neg_at_pi(rel, 1.0), rel.llr_neg);
        assert_eq!(llr_neg_at_pi(rel, 0.0), 0.0);
        let mid = llr_neg_at_pi(rel, 0.5);
        assert!(mid < 0.0 && mid > 0.5 * rel.llr_neg);
    }

    #[test]
    fn bitset_handles_inline_and_wide_boundaries() {
        for n in [63usize, 64, 65, 127, 128, 129] {
            let mut a = BldgBitset::new(n);
            let mut b = BldgBitset::new(n);
            a.set(0);
            a.set(n - 1);
            b.set(n - 1);
            assert!(a.contains(0) && a.contains(n - 1));
            assert_eq!(a.count_ones(), 2);
            assert_eq!(a.intersection_count(&b), 1);
        }
    }

    #[test]
    fn ppcc_signed_loo_matches_exact_recomputation_on_bridge_payer() {
        let rel = mk_rel(0.70, 0.22);
        // 10 buildings: supporter j0 shares 9/10 with silent k; j1 shares 0/1 with k.
        let mut p0_mask = BldgBitset::new(11);
        let mut k_mask = BldgBitset::new(11);
        for i in 0..10 {
            p0_mask.set(i);
            if i >= 1 {
                k_mask.set(i);
            }
        }
        let mut p1_mask = BldgBitset::new(11);
        p1_mask.set(0);
        let payers = vec![
            ActivePayerInfo {
                channel: b'f',
                parent_id: 0,
                rel,
                present_mask: p0_mask.clone(),
                positive_mask: p0_mask,
                positive_count: 10,
            },
            ActivePayerInfo {
                channel: b'f',
                parent_id: 1,
                rel,
                present_mask: p1_mask.clone(),
                positive_mask: p1_mask,
                positive_count: 1,
            },
            ActivePayerInfo {
                channel: b'f',
                parent_id: 2,
                rel,
                present_mask: k_mask.clone(),
                positive_mask: k_mask,
                positive_count: 9,
            },
        ];
        let mut cache = CoContractWeightCache::new(payers.len());
        let (_full, ppcc, debits) =
            compute_building_ppcc_silence(0, *b"AA", false, &payers, &mut cache, |_, _, _| false);
        // Removing bridge payer 0 leaves only disjoint payer 1 -> pi drops 0.6 -> 3/7 -> silence weakens!
        let d_sil_p0 = debits[&(b'f', 0)];
        assert!(d_sil_p0 < 0.0);
        let pi_after = 0.75 / 1.75;
        let expected_after = llr_neg_at_pi(rel, pi_after);
        assert!((ppcc - d_sil_p0 - expected_after).abs() < 1e-12);
    }

    #[test]
    fn org_ppcc_requires_at_least_two_positive_payers_and_claws_back_in_loo() {
        let rel = mk_rel(0.70, 0.22);
        let mut b0 = BldgBitset::new(2);
        b0.set(0);
        let mut b1 = BldgBitset::new(2);
        b1.set(1);
        let one_payer_org = vec![
            ActivePayerInfo {
                channel: b'f',
                parent_id: 0,
                rel,
                present_mask: b0.clone(),
                positive_mask: b0.clone(),
                positive_count: 1,
            },
            ActivePayerInfo {
                channel: b'f',
                parent_id: 1,
                rel,
                present_mask: b1.clone(),
                positive_mask: b1.clone(),
                positive_count: 1,
            },
        ];
        let mut cache1 = CoContractWeightCache::new(one_payer_org.len());
        let (full1, ppcc1, debits1) = compute_building_ppcc_silence(
            0,
            *b"AA",
            true,
            &one_payer_org,
            &mut cache1,
            |_, _, _| false,
        );
        assert_eq!(ppcc1, full1);
        assert!(debits1.is_empty());

        let mut two_payer_org = one_payer_org;
        two_payer_org.push(ActivePayerInfo {
            channel: b'f',
            parent_id: 2,
            rel,
            present_mask: b0.clone(),
            positive_mask: b0,
            positive_count: 1,
        });
        let mut cache2 = CoContractWeightCache::new(two_payer_org.len());
        let (full2, ppcc2, debits2) = compute_building_ppcc_silence(
            0,
            *b"AA",
            true,
            &two_payer_org,
            &mut cache2,
            |_, _, _| false,
        );
        assert!(ppcc2 > full2);
        // Removing either of the 2 payers drops org m_b 2->1 -> reverts to full silence.
        assert!(((ppcc2 - debits2[&(b'f', 0)]) - full2).abs() < 1e-12);
    }

    #[test]
    fn revoke_stale_primary_guards_active_commuters_and_catches_cross_state_move() {
        let mk_bldg = |has_pri, has_doc, geo, state, pos_parents: Vec<(u8, u16)>| {
            let cnt = pos_parents.len() as u32;
            RevokeBuildingMeta {
                has_pri,
                has_recent_pri: false,
                has_doc,
                has_pecos: false,
                geo: Some(geo),
                state,
                positive_payer_count: cnt,
                present_payers: pos_parents.clone(),
                positive_payers: pos_parents,
            }
        };
        // Synthetic cross-state relocation (~38 mi): primary (Payer 1) vs CMS Doctors hub (Payers 1, 2, 3).
        let relocated = vec![
            mk_bldg(true, false, (40.000, -74.000), *b"AA", vec![(b'f', 1)]),
            mk_bldg(
                false,
                true,
                (40.400, -73.500),
                *b"BB",
                vec![(b'f', 1), (b'f', 2), (b'f', 3)],
            ),
        ];
        assert!(evaluate_stale_primary_revocation(
            &RevokeStalePrimaryInput {
                buildings: &relocated,
                is_organization: false,
                has_recent_registry_activity: false,
                is_stale_60m_registry: true,
            },
            |_, _, _| false,
        ));
        // Recent registry certification vetoes revocation.
        assert!(!evaluate_stale_primary_revocation(
            &RevokeStalePrimaryInput {
                buildings: &relocated,
                is_organization: false,
                has_recent_registry_activity: true,
                is_stale_60m_registry: false,
            },
            |_, _, _| false,
        ));
        // Unknown/non-stale (<60m) registry activity vetoes 1-lagging-payer revocation.
        assert!(!evaluate_stale_primary_revocation(
            &RevokeStalePrimaryInput {
                buildings: &relocated,
                is_organization: false,
                has_recent_registry_activity: false,
                is_stale_60m_registry: false,
            },
            |_, _, _| false,
        ));
        // True bi-state specialist (primary payer 4 does NOT list hub) is protected.
        let bistate = vec![
            mk_bldg(true, false, (40.000, -74.000), *b"AA", vec![(b'f', 4)]),
            mk_bldg(
                false,
                true,
                (40.400, -73.500),
                *b"BB",
                vec![(b'f', 1), (b'f', 2), (b'f', 3)],
            ),
        ];
        assert!(!evaluate_stale_primary_revocation(
            &RevokeStalePrimaryInput {
                buildings: &bistate,
                is_organization: false,
                has_recent_registry_activity: false,
                is_stale_60m_registry: true,
            },
            |_, _, _| false,
        ));
        // Close border commuter (< 10 mi) is protected by nearby medical veto.
        let commuter = vec![
            mk_bldg(true, false, (40.000, -74.000), *b"AA", vec![(b'f', 1)]),
            mk_bldg(
                false,
                true,
                (40.020, -74.050),
                *b"BB",
                vec![(b'f', 1), (b'f', 2), (b'f', 3)],
            ),
        ];
        assert!(!evaluate_stale_primary_revocation(
            &RevokeStalePrimaryInput {
                buildings: &commuter,
                is_organization: false,
                has_recent_registry_activity: false,
                is_stale_60m_registry: true,
            },
            |_, _, _| false,
        ));
    }

    #[test]
    fn saturated_unclipped_guard_avoids_false_margin_transition() {
        // Two unanchored street sites with unclipped guards 18.8 (site A) and 16.0 (site B).
        // Removing a +2.0 payer present at A and silent (-0.8) at B leaves 16.8 -> 15.0 at A
        // and 16.8 -> 15.0 at B (NO false margin failure).
        let mut pos_a = HashMap::new();
        pos_a.insert((b'f', 10), 2.0);
        let pos_b = HashMap::new();
        let street_bldgs = vec![
            StreetGuardBuilding {
                has_street_row: true,
                unclipped_guard_logit: 18.8,
                distinct_payer_count: 10,
                eff_is_anchored: false,
                state: *b"AA",
                present_pos_by_payer: &pos_a,
            },
            StreetGuardBuilding {
                has_street_row: true,
                unclipped_guard_logit: 16.0,
                distinct_payer_count: 9,
                eff_is_anchored: false,
                state: *b"AA",
                present_pos_by_payer: &pos_b,
            },
        ];
        let best_wo = best_guard_without_payer(&street_bldgs, b'f', 10, -0.8, |_, _, _| false);
        assert_eq!(best_wo, LOGIT_CLAMP);
        let debit = margin_transition_loo_debit(&MarginTransitionInput {
            base_debit: 2.0,
            unclipped_guard_logit: 18.8,
            adj_logit: LOGIT_CLAMP,
            best_guard_wo_p: best_wo,
            removed_pos: 2.0,
            remaining_strongest_vote: 2.0,
            distinct_payer_count: 10,
            eff_is_anchored: false,
            is_confirmed: false,
            is_secondary: false,
            exact_payers_wo_p: 0,
        });
        assert_eq!(debit, 2.0);
    }

    #[test]
    fn cocontract_cache_matches_direct_weight_across_wide_bitsets() {
        let rel = mk_rel(0.75, 0.15);
        let mut m0 = BldgBitset::new(130);
        let mut m1 = BldgBitset::new(130);
        for idx in [0usize, 63, 64, 127, 129] {
            m0.set(idx);
        }
        for idx in [63usize, 64, 129] {
            m1.set(idx);
        }
        let payers = vec![
            ActivePayerInfo {
                channel: b'f',
                parent_id: 0,
                rel,
                present_mask: m0.clone(),
                positive_mask: m0,
                positive_count: 5,
            },
            ActivePayerInfo {
                channel: b'f',
                parent_id: 1,
                rel,
                present_mask: m1.clone(),
                positive_mask: m1,
                positive_count: 3,
            },
        ];
        let mut cache = CoContractWeightCache::new(payers.len());
        let first = cache.get_or_compute(0, 1, &payers);
        let second = cache.get_or_compute(0, 1, &payers);
        assert_eq!(first, second);
        assert!((first - 0.6).abs() < 1e-12);
        assert_eq!(first, co_contract_weight(&payers[0], &payers[1]));
    }

    #[test]
    fn co_contract_weight_cache_is_lazy_and_sparse_for_large_payer_sets() {
        let rel = mk_rel(0.80, 0.15);
        // Huge parent count must not allocate eagerly.
        let huge_empty = CoContractWeightCache::new(65_536);
        assert!(matches!(huge_empty.storage, PairCacheStorage::Empty));

        // Build > DENSE_PAIR_CACHE_MAX_PAYERS active payers and verify sparse caching
        // preserves both exact 0.0 (disjoint) and non-zero weights without O(n^2) allocation.
        let n = DENSE_PAIR_CACHE_MAX_PAYERS + 5;
        let mut b0 = BldgBitset::new(2);
        b0.set(0);
        let mut b1 = BldgBitset::new(2);
        b1.set(1);
        let mut b01 = BldgBitset::new(2);
        b01.set(0);
        b01.set(1);
        let mut payers = Vec::with_capacity(n);
        for i in 0..n {
            let (mask, cnt) = if i == 0 {
                (b0.clone(), 1)
            } else if i == 1 {
                (b1.clone(), 1)
            } else {
                (b01.clone(), 2)
            };
            payers.push(ActivePayerInfo {
                channel: b'f',
                parent_id: i as u16,
                rel,
                present_mask: mask.clone(),
                positive_mask: mask,
                positive_count: cnt,
            });
        }
        let mut sparse = CoContractWeightCache::new(payers.len());
        assert!(matches!(sparse.storage, PairCacheStorage::Empty));
        // Disjoint pair (0, 1) -> exact 0.0 cached cleanly in sparse map.
        assert_eq!(sparse.get_or_compute(0, 1, &payers), 0.0);
        assert_eq!(sparse.get_or_compute(0, 1, &payers), 0.0);
        // Asymmetric overlapping pairs: (0, 2) -> 1/1 = 1.0, (2, 0) -> 1/2 = 0.5.
        assert!((sparse.get_or_compute(0, 2, &payers) - 1.0).abs() < 1e-12);
        assert!((sparse.get_or_compute(2, 0, &payers) - 0.5).abs() < 1e-12);
        assert_eq!(
            sparse.get_or_compute(2, 0, &payers),
            co_contract_weight(&payers[2], &payers[0])
        );
        match &sparse.storage {
            PairCacheStorage::Sparse(map) => assert_eq!(map.len(), 3),
            other => panic!("expected Sparse storage for n={n}, got {other:?}"),
        }
    }

    #[test]
    fn weak_bridge_payer_base_debit_clamps_to_zero() {
        let rel = mk_rel(0.70, 0.22);
        let mut b01 = BldgBitset::new(2);
        b01.set(0);
        b01.set(1);
        let mut b0 = BldgBitset::new(2);
        b0.set(0);
        let mut b1 = BldgBitset::new(2);
        b1.set(1);
        let payers = vec![
            ActivePayerInfo {
                channel: b'f',
                parent_id: 1,
                rel,
                present_mask: b01.clone(),
                positive_mask: b01,
                positive_count: 2,
            },
            ActivePayerInfo {
                channel: b'f',
                parent_id: 2,
                rel,
                present_mask: b0.clone(),
                positive_mask: b0,
                positive_count: 1,
            },
            ActivePayerInfo {
                channel: b'f',
                parent_id: 3,
                rel,
                present_mask: b1.clone(),
                positive_mask: b1,
                positive_count: 1,
            },
        ];
        let mut cache = CoContractWeightCache::new(payers.len());
        let (_full, _ppcc, debits) =
            compute_building_ppcc_silence(0, *b"AA", false, &payers, &mut cache, |_, _, _| false);
        let sil_delta = debits[&(b'f', 1)];
        assert!(sil_delta < -0.005);
        // Production monotonic base-debit clamp floors weak bridge debits at 0.0.
        assert_eq!(clamped_v10_base_debit(0.005, sil_delta, 0.0), 0.0);
        assert_eq!(clamped_v10_base_debit(0.0, 1.0, 0.5), 0.0);
        assert!((clamped_v10_base_debit(1.5, sil_delta, 0.0) - (1.5 + sil_delta)).abs() < 1e-12);
    }
}
