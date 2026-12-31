// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! V14 calibration helpers: frozen-base small-source EM, Route B captive-building
//! accumulation/serialization, and pinned `--captive-buildings-in` validation.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufReader};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::address_corroboration::{
    em_eb_false_positive_q, extreme_fanout_multiplier, should_skip_regional_silence, EmModel,
    EmNpiSample, SourceReliability, GLS_RHO0, GLS_RHO1, SCORING_VERSION, V5_LOGIT_BIAS,
};
use crate::address_corroboration_v10::quantize_reliability_for_storage;
use crate::address_corroboration_v14::evaluate_route_b_candidate;

/// Serialized Route B captive building entry emitted in `--stats-out`.
#[derive(Debug, Clone, Serialize)]
pub struct CaptiveBuildingOut {
    pub scoring_version: u32,
    pub building_key: String,
    pub family_key: String,
    pub state_code: String,
    pub n_family_npis: u32,
    pub n_solo_npis: u32,
    pub avg_other_families: f64,
    pub n_anchored: u32,
    pub enrichment_ratio: f64,
    pub kappa_bldg: f64,
}

/// Raw JSON entry accepted by `--captive-buildings-in` for pinned partial runs.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PinnedCaptiveBuildingRaw {
    scoring_version: Option<i64>,
    building_key: String,
    family_key: String,
    #[serde(default)]
    state_code: Option<String>,
    #[serde(default)]
    n_family_npis: Option<i64>,
    #[serde(default)]
    n_solo_npis: Option<i64>,
    #[serde(default)]
    avg_other_families: Option<f64>,
    #[serde(default)]
    n_anchored: Option<i64>,
    #[serde(default)]
    enrichment_ratio: Option<f64>,
    kappa_bldg: Option<f64>,
}

/// Validated pinned captive building keyed by `(building_key, family_key)`.
#[derive(Debug, Clone)]
pub struct ValidatedPinnedCaptive {
    pub building_key: String,
    pub family_key: String,
    pub kappa_bldg: f64,
}

fn validate_one_pinned_captive(
    entry: PinnedCaptiveBuildingRaw,
    seen: &mut HashSet<(String, String)>,
) -> io::Result<Option<ValidatedPinnedCaptive>> {
    if entry.scoring_version != Some(i64::from(SCORING_VERSION)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "invalid scoring_version {:?} for captive building {:?} (expected {SCORING_VERSION})",
                entry.scoring_version, entry.building_key
            ),
        ));
    }
    let bkey = entry.building_key.trim();
    let fkey = entry.family_key.trim();
    if bkey.is_empty() || bkey.chars().count() > 128 || bkey.starts_with("uuid:") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "invalid building_key {:?} in --captive-buildings-in",
                entry.building_key
            ),
        ));
    }
    if fkey.is_empty() || fkey.chars().count() > 128 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "invalid family_key {:?} in --captive-buildings-in",
                entry.family_key
            ),
        ));
    }
    if !seen.insert((entry.building_key.clone(), entry.family_key.clone())) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "duplicate captive building ({:?}, {:?}) in --captive-buildings-in",
                entry.building_key, entry.family_key
            ),
        ));
    }
    let Some(raw_kappa) = entry.kappa_bldg else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "missing kappa_bldg for {:?} in --captive-buildings-in",
                entry.building_key
            ),
        ));
    };
    if !raw_kappa.is_finite() || raw_kappa <= 0.0 || raw_kappa > 1.0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "out-of-range kappa_bldg {raw_kappa} for {:?} in --captive-buildings-in",
                entry.building_key
            ),
        ));
    }
    let _unused = (
        entry.state_code,
        entry.n_family_npis,
        entry.n_solo_npis,
        entry.avg_other_families,
        entry.n_anchored,
        entry.enrichment_ratio,
    );
    let kappa_f64 = f64::from(raw_kappa as f32);
    Ok((kappa_f64 > 0.0).then_some(ValidatedPinnedCaptive {
        building_key: entry.building_key,
        family_key: entry.family_key,
        kappa_bldg: kappa_f64,
    }))
}

/// Load and strictly validate `--captive-buildings-in` JSON array.
pub fn load_pinned_captive_buildings(path: &Path) -> io::Result<Vec<ValidatedPinnedCaptive>> {
    let reader = BufReader::new(File::open(path)?);
    let raw_entries: Vec<PinnedCaptiveBuildingRaw> =
        serde_json::from_reader(reader).map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "failed to parse --captive-buildings-in {}: {err}",
                    path.display()
                ),
            )
        })?;
    let mut validated = Vec::with_capacity(raw_entries.len());
    let mut seen: HashSet<(String, String)> = HashSet::with_capacity(raw_entries.len());
    for entry in raw_entries {
        if let Some(valid) = validate_one_pinned_captive(entry, &mut seen)? {
            validated.push(valid);
        }
    }
    Ok(validated)
}

/// Per-`(base_building_key, family_id)` Route B shard accumulator.
#[derive(Default, Clone)]
pub struct CaptiveBldgAcc {
    pub n_family_npis: u32,
    pub n_solo_npis: u32,
    pub sum_other_families: u64,
    pub n_anchored: u32,
    pub state_counts: HashMap<[u8; 2], u32>,
}

impl CaptiveBldgAcc {
    /// Merge another shard's counts into this accumulator.
    pub fn merge_from(&mut self, other: CaptiveBldgAcc) {
        self.n_family_npis = self.n_family_npis.saturating_add(other.n_family_npis);
        self.n_solo_npis = self.n_solo_npis.saturating_add(other.n_solo_npis);
        self.sum_other_families = self
            .sum_other_families
            .saturating_add(other.sum_other_families);
        self.n_anchored = self.n_anchored.saturating_add(other.n_anchored);
        for (st, cnt) in other.state_counts {
            *self.state_counts.entry(st).or_insert(0) += cnt;
        }
    }

    /// Deterministic mode state code (lexicographically smallest on ties).
    pub fn mode_state(&self) -> [u8; 2] {
        let mut best_st = [0u8; 2];
        let mut best_cnt = 0u32;
        for (&st, &cnt) in &self.state_counts {
            if st == [0, 0] {
                continue;
            }
            if cnt > best_cnt || (cnt == best_cnt && (best_cnt == 0 || st < best_st)) {
                best_st = st;
                best_cnt = cnt;
            }
        }
        best_st
    }
}

/// Finalize merged Route B accumulators into sorted `CaptiveBuildingOut` entries and lookup map.
pub fn finalize_captive_buildings(
    bldg_accs: HashMap<(String, u16), CaptiveBldgAcc>,
    a_pool: &HashMap<(String, u16, [u8; 2]), u64>,
    u_fs: &HashMap<(u16, [u8; 2]), u64>,
    parent_names: &[String],
) -> (Vec<CaptiveBuildingOut>, HashMap<(String, u16), f64>) {
    let mut entries = Vec::new();
    let mut lookup = HashMap::new();
    for ((bkey, fam_id), acc) in bldg_accs {
        let mode_st = acc.mode_state();
        let a_pool_cnt = a_pool
            .get(&(bkey.clone(), fam_id, mode_st))
            .copied()
            .unwrap_or(0);
        let u_fs_cnt = u_fs.get(&(fam_id, mode_st)).copied().unwrap_or(0);
        let Some(decision) = evaluate_route_b_candidate(
            acc.n_family_npis,
            acc.n_solo_npis,
            acc.sum_other_families,
            acc.n_anchored,
            a_pool_cnt,
            u_fs_cnt,
        ) else {
            continue;
        };
        let state_str = if mode_st == [0, 0] {
            String::new()
        } else {
            std::str::from_utf8(&mode_st).unwrap_or("").to_owned()
        };
        let fam_name = parent_names
            .get(fam_id as usize)
            .cloned()
            .unwrap_or_else(|| "ORG:UNKNOWN".to_owned());
        lookup.insert((bkey.clone(), fam_id), decision.kappa_bldg);
        entries.push(CaptiveBuildingOut {
            scoring_version: SCORING_VERSION,
            building_key: bkey,
            family_key: fam_name,
            state_code: state_str,
            n_family_npis: acc.n_family_npis,
            n_solo_npis: acc.n_solo_npis,
            avg_other_families: (decision.avg_other_families * 1_000_000.0).round() / 1_000_000.0,
            n_anchored: acc.n_anchored,
            enrichment_ratio: (decision.enrichment_ratio * 1_000_000.0).round() / 1_000_000.0,
            kappa_bldg: (decision.kappa_bldg * 1_000_000.0).round() / 1_000_000.0,
        });
    }
    entries.sort_by(|left, right| {
        left.building_key
            .cmp(&right.building_key)
            .then_with(|| left.family_key.cmp(&right.family_key))
    });
    (entries, lookup)
}

struct FrozenBaseContext<'a> {
    frozen_em: &'a EmModel,
    small_sources: &'a HashSet<(u8, u16)>,
    small_rels: &'a HashMap<(u8, u16), SourceReliability>,
    small_covered: &'a HashMap<(u8, u16), Vec<[u8; 2]>>,
    family_of: &'a HashMap<u16, u16>,
    covered_states: &'a HashMap<(u8, u16), Vec<[u8; 2]>>,
    f_states: HashMap<u16, Vec<[u8; 2]>>,
    m_states: HashMap<u16, Vec<[u8; 2]>>,
    f_locs: HashMap<u16, u32>,
    m_locs: HashMap<u16, u32>,
}

impl<'a> FrozenBaseContext<'a> {
    fn from_npi(
        npi: &EmNpiSample,
        frozen_em: &'a EmModel,
        small_sources: &'a HashSet<(u8, u16)>,
        small_rels: &'a HashMap<(u8, u16), SourceReliability>,
        small_covered: &'a HashMap<(u8, u16), Vec<[u8; 2]>>,
        family_of: &'a HashMap<u16, u16>,
        covered_states: &'a HashMap<(u8, u16), Vec<[u8; 2]>>,
    ) -> Self {
        let mut f_states: HashMap<u16, Vec<[u8; 2]>> = HashMap::new();
        let mut m_states: HashMap<u16, Vec<[u8; 2]>> = HashMap::new();
        for bldg in &npi.buildings {
            if bldg.state == [0, 0] {
                continue;
            }
            for &pid in &bldg.fhir_parents {
                let st_list = f_states.entry(pid).or_default();
                if !st_list.contains(&bldg.state) {
                    st_list.push(bldg.state);
                }
            }
            for &pid in &bldg.mrf_only_parents {
                let st_list = m_states.entry(pid).or_default();
                if !st_list.contains(&bldg.state) {
                    st_list.push(bldg.state);
                }
            }
        }
        Self {
            frozen_em,
            small_sources,
            small_rels,
            small_covered,
            family_of,
            covered_states,
            f_states,
            m_states,
            f_locs: npi.fhir_counts.iter().copied().collect(),
            m_locs: npi.mrf_only_counts.iter().copied().collect(),
        }
    }

    fn active_rel(&self, ch: u8, pid: u16, st: [u8; 2]) -> Option<SourceReliability> {
        let (rel, cov_opt) = if self.small_sources.contains(&(ch, pid)) {
            (
                self.small_rels.get(&(ch, pid)).copied()?,
                self.small_covered.get(&(ch, pid)),
            )
        } else {
            let base = if ch == b'f' {
                self.frozen_em.fhir.get(&pid).copied()?
            } else {
                self.frozen_em.mrf.get(&pid).copied()?
            };
            (base, self.covered_states.get(&(ch, pid)))
        };
        if rel.p <= rel.q {
            return None;
        }
        if st != [0, 0]
            && let Some(cov) = cov_opt
        {
            let obs = if ch == b'f' {
                self.f_states.get(&pid).map_or(&[][..], Vec::as_slice)
            } else {
                self.m_states.get(&pid).map_or(&[][..], Vec::as_slice)
            };
            if should_skip_regional_silence(st, cov, rel.n_npis, obs) {
                return None;
            }
        }
        Some(rel)
    }
}

fn score_frozen_base_building(
    npi: &EmNpiSample,
    bldg: &crate::address_corroboration::EmBuildingSample,
    ctx: &FrozenBaseContext<'_>,
    anchor_llrs: (f64, f64, f64, f64),
) -> f64 {
    let (doc_pos, doc_neg, pri_pos, pri_neg) = anchor_llrs;
    let mut fam_counts: BTreeMap<u16, u32> = BTreeMap::new();
    for &(ch, counts) in &[
        (b'f', npi.fhir_counts.as_slice()),
        (b'm', npi.mrf_only_counts.as_slice()),
    ] {
        for &(pid, _) in counts {
            if ctx.active_rel(ch, pid, bldg.state).is_some() {
                let fam = ctx.family_of.get(&pid).copied().unwrap_or(pid);
                *fam_counts.entry(fam).or_insert(0) += 1;
            }
        }
    }
    let h_sum: f64 = fam_counts
        .values()
        .map(|&nc| {
            let dc = (1.0 - GLS_RHO1) + (GLS_RHO1 - GLS_RHO0) * f64::from(nc);
            f64::from(nc) / dc
        })
        .sum();
    let gls_denom = 1.0 + GLS_RHO0 * h_sum;
    let gls_wt = |pid: u16| -> f64 {
        let fam = ctx.family_of.get(&pid).copied().unwrap_or(pid);
        let nc = fam_counts.get(&fam).copied().unwrap_or(1);
        let dc = (1.0 - GLS_RHO1) + (GLS_RHO1 - GLS_RHO0) * f64::from(nc);
        1.0 / (dc * gls_denom)
    };
    let mut ll = V5_LOGIT_BIAS;
    if npi.has_doc_any {
        ll += if bldg.has_doc { doc_pos } else { doc_neg };
    }
    if npi.has_pri_any {
        ll += if bldg.has_pri { pri_pos } else { pri_neg };
    }
    for &(ch, counts) in &[
        (b'f', npi.fhir_counts.as_slice()),
        (b'm', npi.mrf_only_counts.as_slice()),
    ] {
        for &(pid, _) in counts {
            if let Some(rel) = ctx.active_rel(ch, pid, bldg.state) {
                ll += gls_wt(pid) * rel.llr_neg;
            }
        }
    }
    for &(ch, parents) in &[
        (b'f', bldg.fhir_parents.as_slice()),
        (b'm', bldg.mrf_only_parents.as_slice()),
    ] {
        let locs = if ch == b'f' { &ctx.f_locs } else { &ctx.m_locs };
        for &pid in parents {
            if let Some(rel) = ctx.active_rel(ch, pid, bldg.state) {
                let nl = locs.get(&pid).copied().unwrap_or(1);
                let pos = rel.llr_pos * extreme_fanout_multiplier(nl, npi.is_org);
                ll += gls_wt(pid) * (pos - rel.llr_neg);
            }
        }
    }
    1.0 / (1.0 + (-ll.clamp(-10.0, 10.0)).exp())
}

/// Maximum converged frozen-base EM iterations for small (`< 2,500`-NPI) sources.
pub const SMALL_SOURCE_EM_MAX_ITERS: usize = 120;
/// Convergence tolerance across `(p, q, llr_pos, llr_neg)` for small-source EM.
pub const SMALL_SOURCE_EM_TOL: f64 = 1e-6;

/// Inputs for converged frozen-base EM over small (`< 2,500`-NPI) sources.
pub struct SmallEmFitInput<'a> {
    pub frozen_em: &'a EmModel,
    pub small_sources: &'a HashSet<(u8, u16)>,
    pub family_of: &'a HashMap<u16, u16>,
    pub covered_states: &'a HashMap<(u8, u16), Vec<[u8; 2]>>,
    pub small_covered: &'a HashMap<(u8, u16), Vec<[u8; 2]>>,
    pub exact_n_npis: &'a HashMap<(u8, u16), u64>,
    pub exact_total_pairs: &'a HashMap<(u8, u16), u64>,
}

fn rel_max_delta(prev: Option<SourceReliability>, next: SourceReliability) -> f64 {
    let Some(old) = prev else {
        return f64::INFINITY;
    };
    (next.p - old.p)
        .abs()
        .max((next.q - old.q).abs())
        .max((next.llr_pos - old.llr_pos).abs())
        .max((next.llr_neg - old.llr_neg).abs())
}

/// Fit small sources via converged EM while keeping anchors and all large sources strictly frozen.
pub fn fit_small_sources_frozen_em(
    samples: &[EmNpiSample],
    input: &SmallEmFitInput<'_>,
    iterations: usize,
) -> HashMap<(u8, u16), SourceReliability> {
    let anchor_llrs = (
        0.65 * (input.frozen_em.p_doc / input.frozen_em.q_doc).ln(),
        0.65 * ((1.0 - input.frozen_em.p_doc) / (1.0 - input.frozen_em.q_doc)).ln(),
        0.65 * (input.frozen_em.p_pri / input.frozen_em.q_pri).ln(),
        0.65 * ((1.0 - input.frozen_em.p_pri) / (1.0 - input.frozen_em.q_pri)).ln(),
    );
    let mut small_rels: HashMap<(u8, u16), SourceReliability> =
        HashMap::with_capacity(input.small_sources.len());
    let max_iters = iterations.max(1);
    for iter in 0..max_iters {
        let mut accs: HashMap<(u8, u16), SmallSourceMstepAcc> =
            HashMap::with_capacity(input.small_sources.len());
        for npi in samples {
            let ctx = FrozenBaseContext::from_npi(
                npi,
                input.frozen_em,
                input.small_sources,
                &small_rels,
                input.small_covered,
                input.family_of,
                input.covered_states,
            );
            let gammas: Vec<f64> = npi
                .buildings
                .iter()
                .map(|bldg| score_frozen_base_building(npi, bldg, &ctx, anchor_llrs))
                .collect();
            accumulate_small_sources_for_npi(
                npi,
                &gammas,
                input.small_sources,
                input.small_covered,
                input.exact_n_npis,
                &mut accs,
            );
        }
        let mut max_delta = 0.0_f64;
        for &sk in input.small_sources {
            let exact_npis = input.exact_n_npis.get(&sk).copied().unwrap_or(0);
            if exact_npis == 0 {
                continue;
            }
            let exact_pairs = input.exact_total_pairs.get(&sk).copied().unwrap_or(0);
            let next_rel = accs
                .get(&sk)
                .copied()
                .unwrap_or_default()
                .finalize_reliability(sk.0, exact_npis, exact_pairs);
            let prev = small_rels.insert(sk, next_rel);
            max_delta = max_delta.max(rel_max_delta(prev, next_rel));
        }
        if iter >= 1 && max_delta < SMALL_SOURCE_EM_TOL {
            break;
        }
    }
    small_rels
}

/// Accumulated exact M-step sufficient statistics for one small source.
#[derive(Default, Clone, Copy)]
pub struct SmallSourceMstepAcc {
    pub ph: f64,
    pub pt: f64,
    pub nh: f64,
    pub nt: f64,
}

impl SmallSourceMstepAcc {
    /// Merge sufficient statistics across shards.
    pub fn merge_from(&mut self, other: SmallSourceMstepAcc) {
        self.ph += other.ph;
        self.pt += other.pt;
        self.nh += other.nh;
        self.nt += other.nt;
    }

    /// Compute quantized `SourceReliability` via damped Empirical-Bayes M-step using exact census totals.
    pub fn finalize_reliability(
        &self,
        channel: u8,
        exact_n_npis: u64,
        exact_total_pairs: u64,
    ) -> SourceReliability {
        let avg_locs = if exact_n_npis > 0 && exact_total_pairs > 0 {
            (exact_total_pairs as f64) / (exact_n_npis as f64)
        } else {
            2.0
        };
        let (p_val, q_val) = if channel == b'f' {
            (
                ((self.ph + 21.0) / (self.pt + 30.0)).clamp(0.18, 0.92),
                em_eb_false_positive_q(self.nh, self.nt, avg_locs, 0.08, 0.55),
            )
        } else {
            (
                ((self.ph + 15.0) / (self.pt + 30.0)).clamp(0.18, 0.90),
                em_eb_false_positive_q(self.nh, self.nt, avg_locs, 0.09, 0.60),
            )
        };
        quantize_reliability_for_storage(SourceReliability::from_pq(
            p_val,
            q_val,
            avg_locs,
            exact_n_npis,
        ))
    }
}

/// Accumulate exact small-source covered-state counts from per-state distinct NPIs.
pub fn compute_small_covered_states(
    state_npis: &HashMap<(u8, u16), HashMap<[u8; 2], u64>>,
    exact_n_npis: &HashMap<(u8, u16), u64>,
    global_by_state: &HashMap<[u8; 2], u64>,
) -> HashMap<(u8, u16), Vec<[u8; 2]>> {
    use crate::address_corroboration::REGIONAL_SILENCE_MIN_REL_PENETRATION;
    let global_total: u64 = global_by_state.values().sum();
    let mut covered_map = HashMap::with_capacity(state_npis.len());
    for (sk, st_map) in state_npis {
        let total = exact_n_npis.get(sk).copied().unwrap_or(0);
        let state_total: u64 = st_map.values().sum();
        if total == 0 || state_total == 0 {
            continue;
        }
        let mut states: Vec<[u8; 2]> = st_map
            .iter()
            .filter(|&(&st, &cnt)| {
                if total < 20 {
                    return true;
                }
                if cnt < 2 {
                    return false;
                }
                let src_share = (cnt as f64) / (state_total as f64);
                if global_total > 0 {
                    let g_cnt = global_by_state.get(&st).copied().unwrap_or(0);
                    let g_share = (g_cnt as f64) / (global_total as f64);
                    g_share > 0.0 && (src_share / g_share) >= REGIONAL_SILENCE_MIN_REL_PENETRATION
                } else {
                    src_share >= 0.01
                }
            })
            .map(|(&st, _)| st)
            .collect();
        states.sort_unstable();
        if !states.is_empty() {
            covered_map.insert(*sk, states);
        }
    }
    covered_map
}

struct SmallSourceNpiHits {
    sum_z_by_state: HashMap<[u8; 2], f64>,
    sum_oz_by_state: HashMap<[u8; 2], f64>,
    obs_states: HashMap<(u8, u16), Vec<[u8; 2]>>,
}

fn collect_small_source_hits(
    npi: &EmNpiSample,
    gammas: &[f64],
    small_sources: &HashSet<(u8, u16)>,
    accs: &mut HashMap<(u8, u16), SmallSourceMstepAcc>,
) -> SmallSourceNpiHits {
    let mut sum_z_by_state: HashMap<[u8; 2], f64> = HashMap::new();
    let mut sum_oz_by_state: HashMap<[u8; 2], f64> = HashMap::new();
    let mut obs_states: HashMap<(u8, u16), Vec<[u8; 2]>> = HashMap::new();
    for (bldg, &gamma) in npi.buildings.iter().zip(gammas.iter()) {
        *sum_z_by_state.entry(bldg.state).or_insert(0.0) += gamma;
        *sum_oz_by_state.entry(bldg.state).or_insert(0.0) += 1.0 - gamma;
        for &(ch, parents) in &[
            (b'f', bldg.fhir_parents.as_slice()),
            (b'm', bldg.mrf_only_parents.as_slice()),
        ] {
            for &pid in parents {
                if !small_sources.contains(&(ch, pid)) {
                    continue;
                }
                if bldg.state != [0, 0] {
                    let st_list = obs_states.entry((ch, pid)).or_default();
                    if !st_list.contains(&bldg.state) {
                        st_list.push(bldg.state);
                    }
                }
                let entry = accs.entry((ch, pid)).or_default();
                entry.ph += gamma;
                entry.nh += 1.0 - gamma;
            }
        }
    }
    SmallSourceNpiHits {
        sum_z_by_state,
        sum_oz_by_state,
        obs_states,
    }
}

/// Accumulate frozen-base M-step statistics for all small sources present on one NPI.
pub fn accumulate_small_sources_for_npi(
    npi: &EmNpiSample,
    gammas: &[f64],
    small_sources: &HashSet<(u8, u16)>,
    small_covered_states: &HashMap<(u8, u16), Vec<[u8; 2]>>,
    exact_n_npis_map: &HashMap<(u8, u16), u64>,
    accs: &mut HashMap<(u8, u16), SmallSourceMstepAcc>,
) {
    let SmallSourceNpiHits {
        sum_z_by_state,
        sum_oz_by_state,
        obs_states,
    } = collect_small_source_hits(npi, gammas, small_sources, accs);
    for &(ch, counts) in &[
        (b'f', npi.fhir_counts.as_slice()),
        (b'm', npi.mrf_only_counts.as_slice()),
    ] {
        for &(pid, _) in counts {
            if !small_sources.contains(&(ch, pid)) {
                continue;
            }
            let entry = accs.entry((ch, pid)).or_default();
            let cov = small_covered_states
                .get(&(ch, pid))
                .map_or(&[][..], Vec::as_slice);
            let n_npis = exact_n_npis_map.get(&(ch, pid)).copied().unwrap_or(0);
            let obs = obs_states.get(&(ch, pid)).map_or(&[][..], Vec::as_slice);
            for (&st, &sz) in &sum_z_by_state {
                if st != [0, 0]
                    && !cov.is_empty()
                    && should_skip_regional_silence(st, cov, n_npis, obs)
                {
                    continue;
                }
                entry.pt += sz;
                entry.nt += sum_oz_by_state.get(&st).copied().unwrap_or(0.0);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::address_corroboration::EmBuildingSample;

    #[test]
    fn small_em_converges_cleanly() {
        let samples: Vec<EmNpiSample> = (0..500)
            .map(|_| EmNpiSample {
                is_org: false,
                has_doc_any: true,
                has_pri_any: true,
                fhir_counts: vec![(1, 1)],
                mrf_only_counts: Vec::new(),
                buildings: vec![
                    EmBuildingSample {
                        has_doc: false,
                        has_pri: true,
                        state: *b"OK",
                        fhir_parents: vec![1],
                        mrf_only_parents: Vec::new(),
                    },
                    EmBuildingSample {
                        has_doc: true,
                        has_pri: false,
                        state: *b"OK",
                        fhir_parents: Vec::new(),
                        mrf_only_parents: Vec::new(),
                    },
                ],
            })
            .collect();
        let frozen_em = EmModel {
            fhir: HashMap::new(),
            mrf: HashMap::new(),
            p_doc: 0.70,
            q_doc: 0.09,
            p_pri: 0.65,
            q_pri: 0.06,
        };
        let small_sources: HashSet<(u8, u16)> = [(b'f', 1)].into_iter().collect();
        let family_of: HashMap<u16, u16> = [(1, 1)].into_iter().collect();
        let covered_states: HashMap<(u8, u16), Vec<[u8; 2]>> = HashMap::new();
        let small_covered: HashMap<(u8, u16), Vec<[u8; 2]>> =
            [((b'f', 1), vec![*b"OK"])].into_iter().collect();
        let exact_n_npis: HashMap<(u8, u16), u64> = [((b'f', 1), 500)].into_iter().collect();
        let exact_total_pairs: HashMap<(u8, u16), u64> = [((b'f', 1), 500)].into_iter().collect();
        let input = SmallEmFitInput {
            frozen_em: &frozen_em,
            small_sources: &small_sources,
            family_of: &family_of,
            covered_states: &covered_states,
            small_covered: &small_covered,
            exact_n_npis: &exact_n_npis,
            exact_total_pairs: &exact_total_pairs,
        };
        let at_cap = fit_small_sources_frozen_em(&samples, &input, SMALL_SOURCE_EM_MAX_ITERS);
        let at_more = fit_small_sources_frozen_em(&samples, &input, SMALL_SOURCE_EM_MAX_ITERS + 10);
        let rel_cap = at_cap[&(b'f', 1)];
        let rel_more = at_more[&(b'f', 1)];
        assert!(
            rel_max_delta(Some(rel_cap), rel_more) < SMALL_SOURCE_EM_TOL,
            "expected convergence within {SMALL_SOURCE_EM_MAX_ITERS} iters: {rel_cap:?} vs {rel_more:?}"
        );
    }
}
