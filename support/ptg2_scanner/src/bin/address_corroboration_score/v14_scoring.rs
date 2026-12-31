// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! V14 NPI candidate pass: captivity selection, V14 distance/relocation/campus anchors, and one-way merge.

use super::*;

pub(super) fn compute_npi_bldg_captivities(
    bmetas: &[BldgMeta<'_>],
    bldg_present_indices: &[Vec<usize>],
    active_payers: &[V11ActivePayer],
    bldg_fp_obs: &HashSet<(usize, u16)>,
    captive_lookup: &HashMap<(String, u16), f64>,
    source_avg_other_map: &HashMap<(u8, u16), f64>,
    parent_names: &[String],
) -> Vec<BuildingCaptivity> {
    let mut captivities = Vec::with_capacity(bmetas.len());
    let mut cands: Vec<(u16, &str, f64, f64)> = Vec::new();
    for (bidx, bm) in bmetas.iter().enumerate() {
        cands.clear();
        for &ap_idx in &bldg_present_indices[bidx] {
            let ap = active_payers[ap_idx];
            let captive_kappa_bldg = if !captive_lookup.is_empty() && !bm.base_bk.is_empty() {
                captive_lookup
                    .get(&(bm.base_bk.to_owned(), ap.family_id))
                    .copied()
                    .unwrap_or(0.0)
            } else {
                0.0
            };
            let is_first_party_obs =
                ap.channel == b'f' && bldg_fp_obs.contains(&(bidx, ap.parent_id));
            let source_avg_other_families = source_avg_other_map
                .get(&(ap.channel, ap.parent_id))
                .copied();
            let (kappa_p, alpha_p) = compute_payer_captivity(&PayerCaptivityInput {
                has_street_row: bm.has_street_row,
                is_informative: ap.is_informative,
                n_locs: ap.n_locs,
                n_npis: ap.rel.n_npis,
                sensitivity_p: ap.rel.p,
                captive_kappa_bldg,
                is_first_party_obs,
                source_avg_other_families,
            });
            if alpha_p > 0.0 {
                cands.push((
                    ap.parent_id,
                    parent_names[ap.parent_id as usize].as_str(),
                    kappa_p,
                    alpha_p,
                ));
            }
        }
        captivities.push(select_building_captivity(&cands));
    }
    captivities
}

pub(super) struct V14PassNpiFlags<'a> {
    pub is_org: bool,
    pub should_revoke_stale_pri: bool,
    pub is_telehealth_spec: bool,
    pub has_recent_registry: bool,
    pub has_recent_registry_6m: bool,
    pub has_recent_registry_12m: bool,
    pub has_pri_any: bool,
    pub n_pecos_bldgs: u32,
    pub pri_lic_states: &'a [[u8; 2]],
    pub primary_states: &'a [[u8; 2]],
}

pub(super) struct V14PassInputs<'a> {
    pub bmetas: &'a [BldgMeta<'a>],
    pub npi_stage: &'a [StageRec],
    pub bldg_captivities: &'a [BuildingCaptivity],
    pub bldg_present_indices: &'a [Vec<usize>],
    pub bldg_positive_parents: &'a [HashSet<u16>],
    pub exact_office_payers: &'a HashMap<(u64, [u8; 16]), HashSet<u16>>,
    pub active_payers: &'a [V11ActivePayer],
    pub flags: &'a V14PassNpiFlags<'a>,
}

fn build_v14_confirmed_offices(
    bmetas: &[BldgMeta<'_>],
    npi_stage: &[StageRec],
    v14_eff_has_doc: &[bool],
    should_revoke_stale_pri: bool,
) -> HashSet<(u64, [u8; 16])> {
    let mut confirmed = HashSet::new();
    for (idx, bm) in bmetas.iter().enumerate() {
        let allow_doc = v14_eff_has_doc[idx];
        let allow_pri = !should_revoke_stale_pri;
        for rec in &npi_stage[bm.stage_start..bm.stage_end] {
            if (rec.flags & FLAG_IS_MAIL) != 0 {
                continue;
            }
            let is_conf = (rec.flags & FLAG_IS_PECOS_FFS) != 0
                || (allow_pri && (rec.flags & FLAG_IS_PRIMARY) != 0)
                || (allow_doc && (rec.flags & FLAG_IS_CMS_DOC) != 0);
            if is_conf && let Some(key) = rec.office_key {
                confirmed.insert((bm.bh, key));
            }
        }
    }
    confirmed
}

fn resolve_v14_anchor_states(
    bmetas: &[BldgMeta<'_>],
    bldg_captivities: &[BuildingCaptivity],
    v14_eff_has_doc: &[bool],
    pos_fam_counts: &[u32],
    is_anchor_flags: &[bool],
    is_drop_stale_pri: bool,
    primary_states: &[[u8; 2]],
) -> Vec<[u8; 2]> {
    if !is_drop_stale_pri {
        return primary_states.to_vec();
    }
    let mut states = Vec::new();
    for (idx, bm) in bmetas.iter().enumerate() {
        if is_anchor_flags[idx] && bm.state != [0, 0] && !states.contains(&bm.state) {
            states.push(bm.state);
        }
    }
    if !states.is_empty() {
        return states;
    }
    let is_med_corr = |idx: usize| -> bool {
        pos_fam_counts[idx] >= ANCHOR_CORROBORATION_MIN_PAYERS
            || bldg_captivities[idx].alpha_b >= CAPTIVE_RELOC_MIN_ALPHA
    };
    let has_corr_doc = bmetas
        .iter()
        .enumerate()
        .any(|(idx, _)| v14_eff_has_doc[idx] && is_med_corr(idx));
    for (idx, bm) in bmetas.iter().enumerate() {
        let is_qual = is_med_corr(idx)
            && if has_corr_doc {
                v14_eff_has_doc[idx]
            } else {
                bm.has_pecos
            };
        if is_qual && bm.state != [0, 0] && !states.contains(&bm.state) {
            states.push(bm.state);
        }
    }
    states
}

fn collect_v14_pos_families(
    bldg_present_indices: &[Vec<usize>],
    active_payers: &[V11ActivePayer],
) -> (Vec<Vec<u16>>, Vec<u32>) {
    let pos_fams_by_bldg: Vec<Vec<u16>> = bldg_present_indices
        .iter()
        .map(|indices| {
            let mut fams = Vec::new();
            for &ap_idx in indices {
                let ap = active_payers[ap_idx];
                if ap.is_informative && !fams.contains(&ap.family_id) {
                    fams.push(ap.family_id);
                }
            }
            fams
        })
        .collect();
    let pos_fam_counts = pos_fams_by_bldg.iter().map(|f| f.len() as u32).collect();
    (pos_fams_by_bldg, pos_fam_counts)
}

fn evaluate_v14_eff_docs(
    bmetas: &[BldgMeta<'_>],
    bldg_captivities: &[BuildingCaptivity],
    pos_fam_counts: &[u32],
    flags: &V14PassNpiFlags<'_>,
) -> Vec<bool> {
    let doc_metas: Vec<V14StaleDocBuildingMeta> = bmetas
        .iter()
        .enumerate()
        .map(|(idx, bm)| V14StaleDocBuildingMeta {
            has_pri: bm.has_pri,
            has_doc: bm.has_doc,
            geo: bm.geo,
            state: bm.state,
            positive_family_count: pos_fam_counts[idx],
            alpha_b: bldg_captivities[idx].alpha_b,
        })
        .collect();
    let v14_stale_doc = evaluate_stale_doc_revocation_v14(&V14RevokeStaleDocInput {
        buildings: &doc_metas,
        is_organization: flags.is_org,
        should_revoke_stale_pri: flags.should_revoke_stale_pri,
        is_telehealth_specialty: flags.is_telehealth_spec,
        has_recent_registry_6m: flags.has_recent_registry_6m,
        has_recent_registry_12m: flags.has_recent_registry_12m,
        primary_license_states: flags.pri_lic_states,
    });
    bmetas
        .iter()
        .enumerate()
        .map(|(idx, bm)| bm.has_doc && !v14_stale_doc[idx])
        .collect()
}

struct V14AnchorGeometry {
    anchor_geos: Vec<(f64, f64)>,
    is_anchor_flags: Vec<bool>,
    anchor_states: Vec<[u8; 2]>,
}

fn resolve_v14_anchor_geometry(
    bmetas: &[BldgMeta<'_>],
    bldg_captivities: &[BuildingCaptivity],
    v14_eff_has_doc: &[bool],
    pos_fam_counts: &[u32],
    flags: &V14PassNpiFlags<'_>,
) -> V14AnchorGeometry {
    let anchor_cands: Vec<DistanceAnchorCandidate> = bmetas
        .iter()
        .enumerate()
        .map(|(idx, bm)| DistanceAnchorCandidate {
            has_pri: bm.has_pri,
            has_recent_pri: bm.has_recent_pri,
            has_doc: v14_eff_has_doc[idx],
            has_pecos: bm.has_pecos,
            positive_payer_count: pos_fam_counts[idx],
            geo: bm.geo,
        })
        .collect();
    let alphas: Vec<f64> = bldg_captivities.iter().map(|cap| cap.alpha_b).collect();
    let (mut anchor_geos, mut is_anchor_flags, is_drop_stale_pri) =
        select_distance_anchors_v14(&anchor_cands, &alphas, flags.should_revoke_stale_pri);
    let mut anchor_states = resolve_v14_anchor_states(
        bmetas,
        bldg_captivities,
        v14_eff_has_doc,
        pos_fam_counts,
        &is_anchor_flags,
        is_drop_stale_pri,
        flags.primary_states,
    );
    let reloc_bldgs: Vec<V14RelocBuilding> = bmetas
        .iter()
        .enumerate()
        .map(|(idx, bm)| V14RelocBuilding {
            alpha_b: bldg_captivities[idx].alpha_b,
            state: bm.state,
            geo: bm.geo,
        })
        .collect();
    extend_anchor_geos_v14(
        &reloc_bldgs,
        &V14RelocContext {
            is_organization: flags.is_org,
            has_recent_registry: flags.has_recent_registry,
            has_any_recent_pri: bmetas.iter().any(|bm| bm.has_recent_pri),
            primary_license_states: flags.pri_lic_states,
        },
        &mut anchor_geos,
        &mut is_anchor_flags,
        &mut anchor_states,
    );
    V14AnchorGeometry {
        anchor_geos,
        is_anchor_flags,
        anchor_states,
    }
}

fn compute_building_dist_miles(
    bm: &BldgMeta<'_>,
    is_anc: bool,
    anchor_geos: &[(f64, f64)],
) -> Option<f64> {
    if is_anc && bm.geo.is_some() {
        return Some(0.0);
    }
    let (lat, lon) = bm.geo?;
    if anchor_geos.is_empty() {
        return None;
    }
    anchor_geos
        .iter()
        .map(|&(al, ao)| haversine_miles(al, ao, lat, lon))
        .fold(None, |acc: Option<f64>, dist_val| {
            Some(acc.map_or(dist_val, |cur| cur.min(dist_val)))
        })
}

fn build_v14_scoring_inputs(
    inputs: &V14PassInputs<'_>,
    v14_eff_has_doc: &[bool],
    pos_fams_by_bldg: &[Vec<u16>],
    anchor_geos: &[(f64, f64)],
    is_anchor_flags: &[bool],
    anchor_states: &[[u8; 2]],
) -> Vec<V14BuildingInput> {
    let campus_inputs: Vec<V14CampusBuilding> = inputs
        .bmetas
        .iter()
        .enumerate()
        .map(|(idx, bm)| V14CampusBuilding {
            eff_is_anchored: v14_eff_has_doc[idx]
                || bm.has_pecos
                || (bm.has_pri && !inputs.flags.should_revoke_stale_pri),
            has_street_row: bm.has_street_row,
            kappa_b: inputs.bldg_captivities[idx].kappa_b,
            state: bm.state,
            geo: bm.geo,
            pos_families: pos_fams_by_bldg[idx].clone(),
        })
        .collect();
    let campus_flags = detect_campus_anchors_v14(&campus_inputs);
    inputs
        .bmetas
        .iter()
        .enumerate()
        .map(|(idx, bm)| {
            let is_anc = is_anchor_flags[idx];
            let moved_oos = bm.state != [0, 0]
                && !anchor_states.is_empty()
                && !anchor_states.contains(&bm.state);
            V14BuildingInput {
                has_cms_doctors: v14_eff_has_doc[idx],
                has_pecos_ffs: bm.has_pecos,
                eff_has_nppes_primary: bm.has_pri && !inputs.flags.should_revoke_stale_pri,
                has_recent_nppes_primary: bm.has_recent_pri,
                has_street_row: bm.has_street_row,
                is_campus_anchor: campus_flags[idx],
                state: bm.state,
                distance_to_anchor_miles: compute_building_dist_miles(bm, is_anc, anchor_geos),
                is_distance_anchor: is_anc,
                moved_out_of_state: moved_oos,
                kappa_b: inputs.bldg_captivities[idx].kappa_b,
                alpha_b: inputs.bldg_captivities[idx].alpha_b,
                present_payer_indices: inputs.bldg_present_indices[idx].clone(),
            }
        })
        .collect()
}

fn build_v14_pass_suites(
    inputs: &V14PassInputs<'_>,
    v14_eff_has_doc: &[bool],
) -> Vec<HashMap<[u8; 16], SuiteConflictDecision>> {
    let v14_confirmed = build_v14_confirmed_offices(
        inputs.bmetas,
        inputs.npi_stage,
        v14_eff_has_doc,
        inputs.flags.should_revoke_stale_pri,
    );
    inputs
        .bmetas
        .iter()
        .enumerate()
        .map(|(idx, bm)| {
            build_site_suite_decisions(
                &inputs.npi_stage[bm.stage_start..bm.stage_end],
                bm.bh,
                &v14_confirmed,
                inputs.exact_office_payers,
                &inputs.bldg_positive_parents[idx],
            )
        })
        .collect()
}

pub(super) fn score_npi_v14_pass<F>(
    inputs: &V14PassInputs<'_>,
    is_regionally_skipped: F,
) -> (
    Vec<V14BuildingOutput>,
    Vec<HashMap<[u8; 16], SuiteConflictDecision>>,
)
where
    F: Fn(u8, u16, [u8; 2]) -> bool,
{
    let (pos_fams_by_bldg, pos_fam_counts) =
        collect_v14_pos_families(inputs.bldg_present_indices, inputs.active_payers);
    let v14_eff_has_doc = evaluate_v14_eff_docs(
        inputs.bmetas,
        inputs.bldg_captivities,
        &pos_fam_counts,
        inputs.flags,
    );
    let v14_eff_n_doc = v14_eff_has_doc.iter().filter(|&&is_eff| is_eff).count() as u32;
    let v14_suites = build_v14_pass_suites(inputs, &v14_eff_has_doc);
    let V14AnchorGeometry {
        anchor_geos,
        is_anchor_flags,
        anchor_states,
    } = resolve_v14_anchor_geometry(
        inputs.bmetas,
        inputs.bldg_captivities,
        &v14_eff_has_doc,
        &pos_fam_counts,
        inputs.flags,
    );
    let v14_inputs = build_v14_scoring_inputs(
        inputs,
        &v14_eff_has_doc,
        &pos_fams_by_bldg,
        &anchor_geos,
        &is_anchor_flags,
        &anchor_states,
    );
    let v14_payers: Vec<V14ActivePayer> = inputs
        .active_payers
        .iter()
        .map(|ap| V14ActivePayer {
            channel: ap.channel,
            parent_id: ap.parent_id,
            family_id: ap.family_id,
            n_locs: ap.n_locs,
            rel: ap.rel,
            is_informative: ap.is_informative,
        })
        .collect();
    let v14_scores = score_npi_v14(
        &v14_inputs,
        &v14_payers,
        v14_eff_n_doc,
        inputs.flags.n_pecos_bldgs,
        inputs.flags.has_pri_any && !inputs.flags.should_revoke_stale_pri,
        inputs.flags.is_org,
        is_regionally_skipped,
    );
    (v14_scores, v14_suites)
}

pub(super) fn emit_v14_diagnostic_credits(
    npi: u64,
    bmetas: &[BldgMeta<'_>],
    b_scores: &[V11BuildingOutput],
    v14_scores: &[V14BuildingOutput],
    bldg_captivities: &[BuildingCaptivity],
    parent_names: &[String],
    out_credits: &mut Vec<u8>,
) -> io::Result<u64> {
    let mut emitted = 0u64;
    for (idx, bm) in bmetas.iter().enumerate() {
        let diag = merge_office_v13_v14(&OfficeMergeInput {
            v13_pre_suite: b_scores[idx].pre_suite_logit,
            v13_row_logit: b_scores[idx].pre_suite_logit,
            v13_pivotal: None,
            v13_eff_anchored: b_scores[idx].eff_is_anchored,
            v13_complete_debits: &b_scores[idx].complete_debits,
            v14_pre_suite: v14_scores[idx].pre_suite_logit,
            v14_row_logit: v14_scores[idx].pre_suite_logit,
            v14_pivotal: None,
            v14_eff_anchored: v14_scores[idx].eff_is_anchored,
            v14_is_camp: v14_scores[idx].is_campus_anchor,
            v14_loo_logits: &v14_scores[idx].loo_logits,
            captivity: bldg_captivities[idx],
            is_prec_unknown: false,
            is_prec_city_zip: false,
        });
        for &(ch, pid, credit) in &diag.parent_debits {
            let pname = &parent_names[pid as usize];
            write!(out_credits, "{npi}\t")?;
            write_pg_escaped(out_credits, bm.bk)?;
            out_credits.write_all(b"\t")?;
            write_pg_escaped(out_credits, pname)?;
            writeln!(out_credits, "\t{}\t{credit:.6}", char::from(ch))?;
            emitted += 1;
        }
    }
    Ok(emitted)
}

pub(super) struct V14RowMergeContext<'a> {
    pub rec: &'a StageRec,
    pub bm: &'a BldgMeta<'a>,
    pub v13_score: &'a V11BuildingOutput,
    pub v13_suite: SuiteConflictDecision,
    pub v14_score: &'a V14BuildingOutput,
    pub v14_suite: SuiteConflictDecision,
    pub captivity: BuildingCaptivity,
    pub parent_names: &'a [String],
}

pub(super) fn serialize_v14_merged_row(
    ctx: &V14RowMergeContext<'_>,
) -> io::Result<(f64, i16, i16, String)> {
    let V14RowMergeContext {
        rec,
        bm,
        v13_score,
        v13_suite,
        v14_score,
        v14_suite,
        captivity,
        parent_names,
    } = *ctx;
    let v13_row_logit = if v13_suite.should_dampen {
        v13_score.pre_suite_logit.min(BELOW_DEFAULT_LOGIT)
    } else {
        v13_score.pre_suite_logit
    };
    let v14_row_logit = if v14_suite.should_dampen {
        v14_score.pre_suite_logit.min(BELOW_DEFAULT_LOGIT)
    } else {
        v14_score.pre_suite_logit
    };
    let outcome = merge_office_v13_v14(&OfficeMergeInput {
        v13_pre_suite: v13_score.pre_suite_logit,
        v13_row_logit,
        v13_pivotal: v13_suite.pivotal_parent_id,
        v13_eff_anchored: v13_score.eff_is_anchored,
        v13_complete_debits: &v13_score.complete_debits,
        v14_pre_suite: v14_score.pre_suite_logit,
        v14_row_logit,
        v14_pivotal: v14_suite.pivotal_parent_id,
        v14_eff_anchored: v14_score.eff_is_anchored,
        v14_is_camp: v14_score.is_campus_anchor,
        v14_loo_logits: &v14_score.loo_logits,
        captivity,
        is_prec_unknown: (rec.flags & FLAG_PREC_UNKNOWN) != 0,
        is_prec_city_zip: (rec.flags & FLAG_PREC_CITY_ZIP) != 0,
    });
    let mut row_credits: BTreeMap<&str, f64> = BTreeMap::new();
    for &(_ch, pid, credit) in &outcome.parent_debits {
        row_credits.insert(parent_names[pid as usize].as_str(), credit);
    }
    let capped_raw =
        (outcome.final_row_logit < outcome.final_pre_suite).then_some(outcome.final_pre_suite);
    let emit_unanchored_zero = !outcome.final_is_anchored && (bm.has_pri || bm.has_doc);
    let pivotal_str = outcome
        .final_pivotal
        .map(|pid| parent_names[pid as usize].as_str());
    let logits_json = serialize_row_payer_logits_v14(
        &row_credits,
        outcome.final_is_anchored,
        emit_unanchored_zero,
        capped_raw,
        pivotal_str,
        true,
        outcome.unmatched_score,
    )
    .map_err(io::Error::other)?;
    Ok((
        outcome.final_gl,
        outcome.final_score,
        outcome.final_tier,
        logits_json,
    ))
}
