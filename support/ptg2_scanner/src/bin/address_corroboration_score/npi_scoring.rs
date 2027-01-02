// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Per-NPI building aggregation, payer evidence assembly, revocation, and V11/V14 scoring.

use std::collections::{HashMap, HashSet};
use std::io;

use ptg2_scanner::address_corroboration::{
    haversine_miles, per_npi_fanout_credit, select_distance_anchors_v10,
    should_skip_regional_silence, DistanceAnchorCandidate, ANCHOR_CORROBORATION_MIN_PAYERS,
};
use ptg2_scanner::address_corroboration_v11::{
    evaluate_stale_doc_revocation_v13, evaluate_stale_primary_revocation_v11,
    is_informative_source, score_npi_v11, V11ActivePayer, V11BuildingInput, V11RevokeBuildingMeta,
    V11RevokeStalePrimaryInput, V13RevokeStaleDocInput, V13StaleDocBuildingMeta,
};

use super::cli_and_cutoffs::{
    sum_credits_ascending, FLAG_HAS_GEO, FLAG_IS_CMS_DOC, FLAG_IS_MAIL, FLAG_IS_ORG,
    FLAG_IS_PECOS_FFS, FLAG_IS_PRIMARY, FLAG_IS_RECENT_PRI, FLAG_PREC_CITY_ZIP, FLAG_PREC_UNKNOWN,
    FLAG_RECENT_REGISTRY, FLAG_RECENT_REGISTRY_12M, FLAG_RECENT_REGISTRY_6M,
    FLAG_STALE_60M_REGISTRY,
};
use super::pinned_stats::BldgMeta;
use super::reference_inputs::resolve_npi_sites;
use super::row_output::{emit_npi_rows_and_credits, NpiEmitBuffers, NpiRowEmitInput};
use super::shard_records::{PayerRec, StageRec};
use super::shard_scoring::{ShardAgg, ShardScoringContext};
use super::v14_scoring::{
    compute_npi_bldg_captivities, score_npi_v14_pass, V14PassInputs, V14PassNpiFlags,
};

pub(super) struct NpiShardSlice<'a> {
    pub npi: u64,
    pub stage: &'a mut [StageRec],
    pub payer: &'a mut [PayerRec],
    pub is_telehealth_spec: bool,
    pub pri_lic_states: &'a [[u8; 2]],
}

#[derive(Default, Clone, Copy)]
pub(super) struct BldgPayerAgg {
    pub f_cnt: u32,
    pub m_cnt: u32,
    pub positive_family_count: u32,
    pub f_cred: f64,
    pub m_cred: f64,
    pub min_nlocs: u32,
}

struct NpiStageFlags {
    is_org: bool,
    has_recent_registry: bool,
    is_stale_60m_registry: bool,
    has_recent_registry_12m: bool,
    has_recent_registry_6m: bool,
}

struct NpiBuildingSummary<'a> {
    bmetas: Vec<BldgMeta<'a>>,
    primary_states: Vec<[u8; 2]>,
    n_pecos_bldgs: u32,
    has_pri_any: bool,
}

struct NpiPayerEvidence {
    fhir_nlocs: HashMap<u16, u32>,
    mrf_nlocs: HashMap<u16, u32>,
    exact_office_payers: HashMap<(u64, [u8; 16]), HashSet<u16>>,
    bldg_f_parents: Vec<Vec<u16>>,
    bldg_m_parents: Vec<Vec<u16>>,
    bldg_fp_obs: HashSet<(usize, u16)>,
    npi_payer_states: HashMap<(u8, u16), Vec<[u8; 2]>>,
}

struct BldgPayerAggregation {
    baggs: Vec<BldgPayerAgg>,
    bldg_positive_parents: Vec<HashSet<u16>>,
    bldg_present_indices: Vec<Vec<usize>>,
    bldg_present_tuples: Vec<Vec<(u8, u16, u16)>>,
    bldg_positive_tuples: Vec<Vec<(u8, u16, u16)>>,
}

struct RevocationOutcome {
    revoke_stale_pri: bool,
    eff_has_doc: Vec<bool>,
    eff_n_doc_bldgs: u32,
    eff_has_pri_any: bool,
}

fn extract_npi_stage_flags(npi_stage: &[StageRec]) -> NpiStageFlags {
    NpiStageFlags {
        is_org: npi_stage
            .iter()
            .any(|r| (r.flags & FLAG_IS_MAIL) == 0 && (r.flags & FLAG_IS_ORG) != 0),
        has_recent_registry: npi_stage
            .iter()
            .any(|r| (r.flags & FLAG_RECENT_REGISTRY) != 0),
        is_stale_60m_registry: npi_stage
            .iter()
            .any(|r| (r.flags & FLAG_STALE_60M_REGISTRY) != 0),
        has_recent_registry_12m: npi_stage
            .iter()
            .any(|r| (r.flags & FLAG_RECENT_REGISTRY_12M) != 0),
        has_recent_registry_6m: npi_stage
            .iter()
            .any(|r| (r.flags & FLAG_RECENT_REGISTRY_6M) != 0),
    }
}

fn build_npi_building_summary<'a>(
    npi_stage: &'a [StageRec],
    confirmed_offices: &mut HashSet<(u64, [u8; 16])>,
) -> NpiBuildingSummary<'a> {
    let mut bmetas: Vec<BldgMeta<'a>> = Vec::new();
    let mut primary_states: Vec<[u8; 2]> = Vec::new();
    let mut n_pecos_bldgs = 0u32;
    let mut has_pri_any = false;

    let mut bi = 0usize;
    while bi < npi_stage.len() {
        let stage_start = bi;
        let bh = npi_stage[bi].bldg_hash;
        let mut has_doc = false;
        let mut has_pecos = false;
        let mut has_pri = false;
        let mut has_recent_pri = false;
        let mut has_street_row = false;
        let mut state = [0u8; 2];
        let mut geo = None;
        let mut any_non_mail = false;
        let mut bk = "";
        let mut base_bk = "";
        while bi < npi_stage.len() && npi_stage[bi].bldg_hash == bh {
            let r = &npi_stage[bi];
            if (r.flags & FLAG_IS_MAIL) == 0 {
                if !any_non_mail {
                    bk = r.building_key.as_str();
                    base_bk = r.base_building_key();
                }
                any_non_mail = true;
                if (r.flags & FLAG_IS_PECOS_FFS) != 0
                    && let Some(key) = r.office_key
                {
                    confirmed_offices.insert((bh, key));
                }
                if (r.flags & FLAG_IS_CMS_DOC) != 0 {
                    has_doc = true;
                }
                if (r.flags & FLAG_IS_PECOS_FFS) != 0 {
                    has_pecos = true;
                }
                if (r.flags & FLAG_IS_PRIMARY) != 0 {
                    has_pri = true;
                }
                if (r.flags & FLAG_IS_RECENT_PRI) != 0 {
                    has_recent_pri = true;
                }
                if (r.flags & (FLAG_PREC_UNKNOWN | FLAG_PREC_CITY_ZIP)) == 0 {
                    has_street_row = true;
                }
                state = state.max(r.state);
                if (r.flags & FLAG_HAS_GEO) != 0 {
                    let point = (r.lat as f64, r.lon as f64);
                    if geo.is_none_or(|current| point < current) {
                        geo = Some(point);
                    }
                }
            }
            bi += 1;
        }
        if any_non_mail {
            if has_pecos {
                n_pecos_bldgs += 1;
            }
            if has_pri {
                has_pri_any = true;
                if state != [0, 0] && !primary_states.contains(&state) {
                    primary_states.push(state);
                }
            }
            bmetas.push(BldgMeta {
                bh,
                bk,
                base_bk,
                stage_start,
                stage_end: bi,
                has_doc,
                has_pecos,
                has_pri,
                has_recent_pri,
                has_street_row,
                state,
                geo,
            });
        }
    }
    NpiBuildingSummary {
        bmetas,
        primary_states,
        n_pecos_bldgs,
        has_pri_any,
    }
}

fn collect_npi_payer_evidence(npi_payer: &[PayerRec], bmetas: &[BldgMeta<'_>]) -> NpiPayerEvidence {
    let mut fhir_nlocs: HashMap<u16, u32> = HashMap::new();
    let mut mrf_nlocs: HashMap<u16, u32> = HashMap::new();
    let mut prev_f: Option<(u16, u64)> = None;
    for p in npi_payer.iter() {
        if p.channel == b'f' {
            let key = (p.parent_id, p.bldg_hash);
            if prev_f != Some(key) {
                *fhir_nlocs.entry(p.parent_id).or_insert(0) += 1;
                prev_f = Some(key);
            }
        }
    }
    let mut prev_m: Option<(u16, u64)> = None;
    for p in npi_payer.iter() {
        if p.channel == b'm' && !fhir_nlocs.contains_key(&p.parent_id) {
            let key = (p.parent_id, p.bldg_hash);
            if prev_m != Some(key) {
                *mrf_nlocs.entry(p.parent_id).or_insert(0) += 1;
                prev_m = Some(key);
            }
        }
    }

    let mut exact_office_payers: HashMap<(u64, [u8; 16]), HashSet<u16>> = HashMap::new();
    let mut bldg_f_parents: Vec<Vec<u16>> = vec![Vec::new(); bmetas.len()];
    let mut bldg_m_parents: Vec<Vec<u16>> = vec![Vec::new(); bmetas.len()];
    let mut bldg_fp_obs: HashSet<(usize, u16)> = HashSet::new();
    let mut npi_payer_states: HashMap<(u8, u16), Vec<[u8; 2]>> = HashMap::new();
    let mut prev_pair: Option<(u8, u16, u64)> = None;
    for p in npi_payer.iter() {
        if p.channel == b'm' && fhir_nlocs.contains_key(&p.parent_id) {
            continue;
        }
        if let Some(ok) = p.office_key {
            exact_office_payers
                .entry((p.bldg_hash, ok))
                .or_default()
                .insert(p.parent_id);
        }
        let pair = (p.channel, p.parent_id, p.bldg_hash);
        let Ok(bidx) = bmetas.binary_search_by_key(&p.bldg_hash, |m| m.bh) else {
            prev_pair = Some(pair);
            continue;
        };
        if p.channel == b'f' && p.is_first_party_operator {
            bldg_fp_obs.insert((bidx, p.parent_id));
        }
        if prev_pair == Some(pair) {
            continue;
        }
        prev_pair = Some(pair);
        if p.channel == b'f' {
            bldg_f_parents[bidx].push(p.parent_id);
        } else {
            bldg_m_parents[bidx].push(p.parent_id);
        }
        let st = bmetas[bidx].state;
        if st != [0, 0] {
            let states = npi_payer_states
                .entry((p.channel, p.parent_id))
                .or_default();
            if !states.contains(&st) {
                states.push(st);
            }
        }
    }

    NpiPayerEvidence {
        fhir_nlocs,
        mrf_nlocs,
        exact_office_payers,
        bldg_f_parents,
        bldg_m_parents,
        bldg_fp_obs,
        npi_payer_states,
    }
}

fn build_active_payers(
    fhir_nlocs: &HashMap<u16, u32>,
    mrf_nlocs: &HashMap<u16, u32>,
    ctx: &ShardScoringContext<'_>,
) -> (HashMap<(u8, u16), usize>, Vec<V11ActivePayer>) {
    let mut active_payer_idx: HashMap<(u8, u16), usize> =
        HashMap::with_capacity(fhir_nlocs.len() + mrf_nlocs.len());
    let mut active_payers: Vec<V11ActivePayer> =
        Vec::with_capacity(fhir_nlocs.len() + mrf_nlocs.len());
    let mut sorted_fhir_pids: Vec<u16> = fhir_nlocs.keys().copied().collect();
    sorted_fhir_pids.sort_unstable();
    for pid in sorted_fhir_pids {
        let rel = ctx
            .calib
            .em
            .fhir
            .get(&pid)
            .copied()
            .unwrap_or(ctx.default_fhir_rel);
        let fam = ctx.calib.family_of.get(&pid).copied().unwrap_or(pid);
        let idx = active_payers.len();
        active_payer_idx.insert((b'f', pid), idx);
        active_payers.push(V11ActivePayer {
            channel: b'f',
            parent_id: pid,
            family_id: fam,
            n_locs: fhir_nlocs[&pid],
            rel,
            is_informative: is_informative_source(rel),
        });
    }
    let mut sorted_mrf_pids: Vec<u16> = mrf_nlocs.keys().copied().collect();
    sorted_mrf_pids.sort_unstable();
    for pid in sorted_mrf_pids {
        let rel = ctx
            .calib
            .em
            .mrf
            .get(&pid)
            .copied()
            .unwrap_or(ctx.default_mrf_rel);
        let fam = ctx.calib.family_of.get(&pid).copied().unwrap_or(pid);
        let idx = active_payers.len();
        active_payer_idx.insert((b'm', pid), idx);
        active_payers.push(V11ActivePayer {
            channel: b'm',
            parent_id: pid,
            family_id: fam,
            n_locs: mrf_nlocs[&pid],
            rel,
            is_informative: is_informative_source(rel),
        });
    }
    (active_payer_idx, active_payers)
}

fn aggregate_building_payers(
    bldg_count: usize,
    evidence: &NpiPayerEvidence,
    active_payer_idx: &HashMap<(u8, u16), usize>,
    active_payers: &[V11ActivePayer],
    parent_names: &[String],
) -> BldgPayerAggregation {
    let mut baggs = vec![BldgPayerAgg::default(); bldg_count];
    let mut bldg_positive_parents: Vec<HashSet<u16>> = vec![HashSet::new(); bldg_count];
    let mut bldg_present_indices: Vec<Vec<usize>> = vec![Vec::new(); bldg_count];
    let mut bldg_present_tuples: Vec<Vec<(u8, u16, u16)>> = vec![Vec::new(); bldg_count];
    let mut bldg_positive_tuples: Vec<Vec<(u8, u16, u16)>> = vec![Vec::new(); bldg_count];

    let mut f_credit_terms: Vec<(f64, &str)> = Vec::new();
    let mut m_credit_terms: Vec<(f64, &str)> = Vec::new();
    let mut bldg_pos_fams: HashSet<u16> = HashSet::new();
    for bidx in 0..bldg_count {
        let agg = &mut baggs[bidx];
        f_credit_terms.clear();
        m_credit_terms.clear();
        bldg_pos_fams.clear();
        for &(ch, present_ids) in &[
            (b'f', &evidence.bldg_f_parents[bidx]),
            (b'm', &evidence.bldg_m_parents[bidx]),
        ] {
            for &pid in present_ids.iter() {
                let Some(&ap_idx) = active_payer_idx.get(&(ch, pid)) else {
                    continue;
                };
                let ap = active_payers[ap_idx];
                bldg_present_indices[bidx].push(ap_idx);
                bldg_present_tuples[bidx].push((ch, pid, ap.family_id));
                if ap.is_informative {
                    bldg_positive_parents[bidx].insert(pid);
                    bldg_positive_tuples[bidx].push((ch, pid, ap.family_id));
                    bldg_pos_fams.insert(ap.family_id);
                }
                if ch == b'f' {
                    agg.f_cnt += 1;
                    f_credit_terms.push((
                        per_npi_fanout_credit(ap.n_locs),
                        parent_names[pid as usize].as_str(),
                    ));
                } else {
                    agg.m_cnt += 1;
                    m_credit_terms.push((
                        per_npi_fanout_credit(ap.n_locs),
                        parent_names[pid as usize].as_str(),
                    ));
                }
                agg.min_nlocs = if agg.min_nlocs == 0 {
                    ap.n_locs
                } else {
                    agg.min_nlocs.min(ap.n_locs)
                };
            }
        }
        agg.positive_family_count = bldg_pos_fams.len() as u32;
        agg.f_cred = sum_credits_ascending(&mut f_credit_terms);
        agg.m_cred = sum_credits_ascending(&mut m_credit_terms);
    }

    BldgPayerAggregation {
        baggs,
        bldg_positive_parents,
        bldg_present_indices,
        bldg_present_tuples,
        bldg_positive_tuples,
    }
}

fn evaluate_revocations_and_confirm_offices<F>(
    npi_slice: &NpiShardSlice<'_>,
    summary: &NpiBuildingSummary<'_>,
    stage_flags: &NpiStageFlags,
    payer_agg: &mut BldgPayerAggregation,
    confirmed_offices: &mut HashSet<(u64, [u8; 16])>,
    is_regionally_skipped: F,
) -> RevocationOutcome
where
    F: Fn(u8, u16, [u8; 2]) -> bool,
{
    let bmetas = &summary.bmetas;
    let revoke_stale_pri =
        if stage_flags.is_org || !summary.has_pri_any || stage_flags.has_recent_registry {
            false
        } else {
            let revoke_metas: Vec<V11RevokeBuildingMeta> = bmetas
                .iter()
                .enumerate()
                .map(|(i, bm)| V11RevokeBuildingMeta {
                    has_pri: bm.has_pri,
                    has_recent_pri: bm.has_recent_pri,
                    has_doc: bm.has_doc,
                    has_pecos: bm.has_pecos,
                    geo: bm.geo,
                    state: bm.state,
                    positive_family_count: payer_agg.baggs[i].positive_family_count,
                    present_payers: std::mem::take(&mut payer_agg.bldg_present_tuples[i]),
                    positive_payers: std::mem::take(&mut payer_agg.bldg_positive_tuples[i]),
                })
                .collect();
            evaluate_stale_primary_revocation_v11(
                &V11RevokeStalePrimaryInput {
                    buildings: &revoke_metas,
                    is_organization: stage_flags.is_org,
                    has_recent_registry_activity: stage_flags.has_recent_registry,
                    is_stale_60m_registry: stage_flags.is_stale_60m_registry,
                },
                is_regionally_skipped,
            )
        };

    let stale_doc_flags = if stage_flags.is_org
        || revoke_stale_pri
        || npi_slice.is_telehealth_spec
        || !stage_flags.has_recent_registry_12m
        || npi_slice.pri_lic_states.is_empty()
        || !summary.has_pri_any
    {
        vec![false; bmetas.len()]
    } else {
        let doc_metas: Vec<V13StaleDocBuildingMeta> = bmetas
            .iter()
            .enumerate()
            .map(|(i, bm)| V13StaleDocBuildingMeta {
                has_pri: bm.has_pri,
                has_doc: bm.has_doc,
                geo: bm.geo,
                state: bm.state,
                positive_family_count: payer_agg.baggs[i].positive_family_count,
            })
            .collect();
        evaluate_stale_doc_revocation_v13(&V13RevokeStaleDocInput {
            buildings: &doc_metas,
            is_organization: stage_flags.is_org,
            revoke_stale_pri,
            is_telehealth_specialty: npi_slice.is_telehealth_spec,
            has_recent_registry_6m: stage_flags.has_recent_registry_6m,
            has_recent_registry_12m: stage_flags.has_recent_registry_12m,
            primary_license_states: npi_slice.pri_lic_states,
        })
    };

    let eff_has_doc: Vec<bool> = bmetas
        .iter()
        .enumerate()
        .map(|(i, bm)| bm.has_doc && !stale_doc_flags[i])
        .collect();
    let eff_n_doc_bldgs: u32 = eff_has_doc.iter().filter(|&&x| x).count() as u32;

    for (i, bm) in bmetas.iter().enumerate() {
        let allow_doc = eff_has_doc[i];
        let allow_pri = !revoke_stale_pri;
        if !allow_doc && !allow_pri {
            continue;
        }
        for r in &npi_slice.stage[bm.stage_start..bm.stage_end] {
            if (r.flags & FLAG_IS_MAIL) != 0 {
                continue;
            }
            let is_confirmed = (allow_pri && (r.flags & FLAG_IS_PRIMARY) != 0)
                || (allow_doc && (r.flags & FLAG_IS_CMS_DOC) != 0);
            if is_confirmed && let Some(key) = r.office_key {
                confirmed_offices.insert((bm.bh, key));
            }
        }
    }

    RevocationOutcome {
        revoke_stale_pri,
        eff_has_doc,
        eff_n_doc_bldgs,
        eff_has_pri_any: summary.has_pri_any && !revoke_stale_pri,
    }
}

fn build_v11_building_inputs(
    summary: &NpiBuildingSummary<'_>,
    baggs: &[BldgPayerAgg],
    revocation: &RevocationOutcome,
    bldg_present_indices: &mut [Vec<usize>],
) -> Vec<V11BuildingInput> {
    let bmetas = &summary.bmetas;
    let anchor_candidates: Vec<DistanceAnchorCandidate> = bmetas
        .iter()
        .enumerate()
        .map(|(i, bm)| DistanceAnchorCandidate {
            has_pri: bm.has_pri,
            has_recent_pri: bm.has_recent_pri,
            has_doc: revocation.eff_has_doc[i],
            has_pecos: bm.has_pecos,
            positive_payer_count: baggs[i].positive_family_count,
            geo: bm.geo,
        })
        .collect();
    let (anchor_geos, is_anchor_flags, drop_stale_pri) =
        select_distance_anchors_v10(&anchor_candidates, revocation.revoke_stale_pri);
    let active_anchor_states: Vec<[u8; 2]> = if drop_stale_pri {
        let mut states = Vec::new();
        for (i, bm) in bmetas.iter().enumerate() {
            if is_anchor_flags[i] && bm.state != [0, 0] && !states.contains(&bm.state) {
                states.push(bm.state);
            }
        }
        if states.is_empty() {
            let has_corr_doc = bmetas.iter().enumerate().any(|(i, _)| {
                revocation.eff_has_doc[i]
                    && baggs[i].positive_family_count >= ANCHOR_CORROBORATION_MIN_PAYERS
            });
            for (i, bm) in bmetas.iter().enumerate() {
                let qual = baggs[i].positive_family_count >= ANCHOR_CORROBORATION_MIN_PAYERS
                    && if has_corr_doc {
                        revocation.eff_has_doc[i]
                    } else {
                        bm.has_pecos
                    };
                if qual && bm.state != [0, 0] && !states.contains(&bm.state) {
                    states.push(bm.state);
                }
            }
        }
        states
    } else {
        summary.primary_states.clone()
    };

    bmetas
        .iter()
        .enumerate()
        .map(|(i, bm)| {
            let is_anchor = is_anchor_flags[i];
            let dist = if is_anchor && bm.geo.is_some() {
                Some(0.0)
            } else if let Some((lat, lon)) = bm.geo
                && !anchor_geos.is_empty()
            {
                anchor_geos
                    .iter()
                    .map(|&(al, ao)| haversine_miles(al, ao, lat, lon))
                    .fold(None, |acc: Option<f64>, d| {
                        Some(acc.map_or(d, |cur| cur.min(d)))
                    })
            } else {
                None
            };
            let moved_oos = bm.state != [0, 0]
                && !active_anchor_states.is_empty()
                && !active_anchor_states.contains(&bm.state);
            V11BuildingInput {
                has_cms_doctors: revocation.eff_has_doc[i],
                has_pecos_ffs: bm.has_pecos,
                eff_has_nppes_primary: bm.has_pri && !revocation.revoke_stale_pri,
                has_recent_nppes_primary: bm.has_recent_pri,
                has_street_row: bm.has_street_row,
                state: bm.state,
                distance_to_anchor_miles: dist,
                is_distance_anchor: is_anchor,
                moved_out_of_state: moved_oos,
                present_payer_indices: std::mem::take(&mut bldg_present_indices[i]),
            }
        })
        .collect()
}

pub(super) fn score_and_emit_npi(
    npi_slice: &mut NpiShardSlice<'_>,
    ctx: &ShardScoringContext<'_>,
    confirmed_offices: &mut HashSet<(u64, [u8; 16])>,
    emit_bufs: &mut NpiEmitBuffers<'_>,
    agg: &mut ShardAgg,
) -> io::Result<()> {
    // Resolve site-compatibility splits before grouping, fanout, and exact-office support.
    resolve_npi_sites(npi_slice.stage, npi_slice.payer, ctx.compat_interner);
    npi_slice.stage.sort_unstable_by(|a, b| {
        a.bldg_hash
            .cmp(&b.bldg_hash)
            .then_with(|| a.location_key.cmp(&b.location_key))
    });
    npi_slice.payer.sort_unstable_by(|a, b| {
        a.channel
            .cmp(&b.channel)
            .then_with(|| a.parent_id.cmp(&b.parent_id))
            .then_with(|| a.bldg_hash.cmp(&b.bldg_hash))
            .then_with(|| a.office_key.cmp(&b.office_key))
    });

    // Exact office anchors are strictly scoped to (resolved_site_hash, office_key).
    // Primary and CMS Doctors office anchors are added only after revocation evaluation.
    confirmed_offices.clear();
    let stage_flags = extract_npi_stage_flags(npi_slice.stage);
    let summary = build_npi_building_summary(npi_slice.stage, confirmed_offices);
    let evidence = collect_npi_payer_evidence(npi_slice.payer, &summary.bmetas);
    let (active_payer_idx, active_payers) =
        build_active_payers(&evidence.fhir_nlocs, &evidence.mrf_nlocs, ctx);
    let mut payer_agg = aggregate_building_payers(
        summary.bmetas.len(),
        &evidence,
        &active_payer_idx,
        &active_payers,
        ctx.parent_names,
    );

    let bldg_captivities = compute_npi_bldg_captivities(
        &summary.bmetas,
        &payer_agg.bldg_present_indices,
        &active_payers,
        &evidence.bldg_fp_obs,
        &ctx.calib.captive_lookup,
        &ctx.calib.source_avg_other_map,
        ctx.parent_names,
    );
    let has_any_captive = bldg_captivities.iter().any(|c| c.alpha_b > 0.0);
    let v14_present_indices = if has_any_captive {
        payer_agg.bldg_present_indices.clone()
    } else {
        Vec::new()
    };

    let is_regionally_skipped = |ch: u8, pid: u16, st: [u8; 2]| -> bool {
        if st == [0, 0] {
            return false;
        }
        let Some(cov) = ctx.calib.covered_states_map.get(&(ch, pid)) else {
            return false;
        };
        let rel = if ch == b'f' {
            ctx.calib
                .em
                .fhir
                .get(&pid)
                .copied()
                .unwrap_or(ctx.default_fhir_rel)
        } else {
            ctx.calib
                .em
                .mrf
                .get(&pid)
                .copied()
                .unwrap_or(ctx.default_mrf_rel)
        };
        let npi_st = evidence
            .npi_payer_states
            .get(&(ch, pid))
            .map_or(&[][..], Vec::as_slice);
        should_skip_regional_silence(st, cov, rel.n_npis, npi_st)
    };

    let revocation = evaluate_revocations_and_confirm_offices(
        npi_slice,
        &summary,
        &stage_flags,
        &mut payer_agg,
        confirmed_offices,
        is_regionally_skipped,
    );

    let v11_inputs = build_v11_building_inputs(
        &summary,
        &payer_agg.baggs,
        &revocation,
        &mut payer_agg.bldg_present_indices,
    );
    let b_scores = score_npi_v11(
        &v11_inputs,
        &active_payers,
        revocation.eff_n_doc_bldgs,
        summary.n_pecos_bldgs,
        revocation.eff_has_pri_any,
        stage_flags.is_org,
        is_regionally_skipped,
    );

    let v14_candidate = if has_any_captive {
        let v14_flags = V14PassNpiFlags {
            is_org: stage_flags.is_org,
            should_revoke_stale_pri: revocation.revoke_stale_pri,
            is_telehealth_spec: npi_slice.is_telehealth_spec,
            has_recent_registry: stage_flags.has_recent_registry,
            has_recent_registry_6m: stage_flags.has_recent_registry_6m,
            has_recent_registry_12m: stage_flags.has_recent_registry_12m,
            has_pri_any: summary.has_pri_any,
            n_pecos_bldgs: summary.n_pecos_bldgs,
            pri_lic_states: npi_slice.pri_lic_states,
            primary_states: &summary.primary_states,
        };
        Some(score_npi_v14_pass(
            &V14PassInputs {
                bmetas: &summary.bmetas,
                npi_stage: npi_slice.stage,
                bldg_captivities: &bldg_captivities,
                bldg_present_indices: &v14_present_indices,
                bldg_positive_parents: &payer_agg.bldg_positive_parents,
                exact_office_payers: &evidence.exact_office_payers,
                active_payers: &active_payers,
                flags: &v14_flags,
            },
            is_regionally_skipped,
        ))
    } else {
        None
    };

    emit_npi_rows_and_credits(
        ctx,
        &NpiRowEmitInput {
            npi: npi_slice.npi,
            npi_stage: npi_slice.stage,
            bmetas: &summary.bmetas,
            baggs: &payer_agg.baggs,
            b_scores: &b_scores,
            v14_candidate: v14_candidate.as_ref(),
            bldg_captivities: &bldg_captivities,
            confirmed_offices,
            exact_office_payers: &evidence.exact_office_payers,
            bldg_positive_parents: &payer_agg.bldg_positive_parents,
        },
        emit_bufs,
        agg,
    )
}
