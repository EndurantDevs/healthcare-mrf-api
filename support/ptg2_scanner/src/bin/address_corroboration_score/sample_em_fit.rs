// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Phase 2b–3 sample site resolution, clone clustering, echo-family construction, and EM fitting.

use std::collections::{HashMap, HashSet};
use std::io;
use std::time::Instant;

use ptg2_scanner::address_corroboration::{
    build_complete_link_echo_families_with_stats, cluster_clone_sources, fit_dawid_skene_em_v12,
    EmBuildingSample, EmModel, EmNpiSample, SourceReliability, ECHO_FAMILY_MIN_PAIRS,
    ECHO_FAMILY_MIN_SHARED_NPIS,
};
use ptg2_scanner::address_corroboration_v10::quantize_reliability_for_storage;
use ptg2_scanner::address_corroboration_v14::SMALL_SOURCE_MAX_NPIS;
use ptg2_scanner::address_corroboration_v14_calib::ValidatedPinnedCaptive;
use ptg2_scanner::address_corroboration_v8::{compute_covered_states, SampleAnchorMeta};
use ptg2_scanner::address_corroboration_v9_suite::CompatSigInterner;

use super::cli_and_cutoffs::{quantize_em_model, Args};
use super::ingest_partition::SampleIngestRaw;
use super::pinned_stats::ValidatedPinnedStat;
use super::reference_inputs::resolve_sample_sites;
use super::shard_records::ParentInterner;
use super::stats_output::{build_pinned_calibration, CalibrationState};
use super::v14_calibration::{
    run_small_source_calibration_pass, run_v14_exclusivity_and_route_b_pass,
};

pub(super) struct CalibrationInputs<'a> {
    pub args: &'a Args,
    pub pinned_stats: Option<&'a [ValidatedPinnedStat]>,
    pub pinned_captive: Option<&'a [ValidatedPinnedCaptive]>,
    pub compat_interner: &'a CompatSigInterner,
    pub t0: Instant,
}

pub(super) struct PreparedCalibration {
    pub interner: ParentInterner,
    pub parent_remap: Vec<u16>,
    pub default_fhir_rel: SourceReliability,
    pub default_mrf_rel: SourceReliability,
    pub calib: CalibrationState,
}

fn collect_non_anchor_pairs(
    sample_pairs: &[(u64, u64, u16)],
    sample_anchors: &HashMap<u64, HashMap<u64, SampleAnchorMeta>>,
    dst: &mut HashMap<u16, Vec<(u64, u64)>>,
) {
    for &(npi, bh, pid) in sample_pairs {
        let Some(bmap) = sample_anchors.get(&npi) else {
            continue;
        };
        if !bmap.get(&bh).is_some_and(|m| m.is_any_anchor()) {
            dst.entry(pid).or_default().push((npi, bh));
        }
    }
}

struct ChannelSampleIndex {
    by_npi: HashMap<u64, Vec<(u64, u16)>>,
    avg_locs: HashMap<u16, (f64, u64)>,
}

fn build_channel_sample_index(
    sample_pairs: &[(u64, u64, u16)],
    sample_mod: u64,
) -> ChannelSampleIndex {
    let mut by_npi: HashMap<u64, Vec<(u64, u16)>> = HashMap::new();
    let mut pair_counts: HashMap<u16, (u64, HashSet<u64>)> = HashMap::new();
    for &(npi, bh, pid) in sample_pairs {
        by_npi.entry(npi).or_default().push((bh, pid));
        let e = pair_counts.entry(pid).or_insert((0, HashSet::new()));
        e.0 += 1;
        e.1.insert(npi);
    }
    let avg_locs: HashMap<u16, (f64, u64)> = pair_counts
        .into_iter()
        .map(|(k, (tot, ns))| {
            let n = ns.len().max(1) as u64;
            (k, (tot as f64 / n as f64, n * sample_mod))
        })
        .collect();
    ChannelSampleIndex { by_npi, avg_locs }
}

fn build_em_samples(
    sample_anchors: &HashMap<u64, HashMap<u64, SampleAnchorMeta>>,
    sf_by_npi: &HashMap<u64, Vec<(u64, u16)>>,
    sm_by_npi: &HashMap<u64, Vec<(u64, u16)>>,
) -> Vec<EmNpiSample> {
    let mut anchor_npis: Vec<u64> = sample_anchors.keys().copied().collect();
    anchor_npis.sort_unstable();
    let mut em_samples: Vec<EmNpiSample> = Vec::with_capacity(anchor_npis.len());
    for npi in anchor_npis {
        let bmap = &sample_anchors[&npi];
        let mut f_cnt: HashMap<u16, u32> = HashMap::new();
        let mut f_by_b: HashMap<u64, Vec<u16>> = HashMap::new();
        if let Some(fps) = sf_by_npi.get(&npi) {
            for &(bh, pid) in fps {
                *f_cnt.entry(pid).or_insert(0) += 1;
                f_by_b.entry(bh).or_default().push(pid);
            }
        }
        let mut m_cnt: HashMap<u16, u32> = HashMap::new();
        let mut m_by_b: HashMap<u64, Vec<u16>> = HashMap::new();
        if let Some(mps) = sm_by_npi.get(&npi) {
            for &(bh, pid) in mps {
                if f_cnt.contains_key(&pid) {
                    continue; // NPI-level FHIR-overrides-MRF dedup
                }
                *m_cnt.entry(pid).or_insert(0) += 1;
                m_by_b.entry(bh).or_default().push(pid);
            }
        }
        let is_org = bmap.values().any(|m| m.is_org);
        let has_doc_any = bmap.values().any(|m| m.has_doc);
        let has_pri_any = bmap.values().any(|m| m.has_pri);
        let mut bldg_hashes: Vec<u64> = bmap.keys().copied().collect();
        bldg_hashes.sort_unstable();
        let mut bldgs = Vec::new();
        for bh in bldg_hashes {
            let meta = bmap[&bh];
            let mut fp = f_by_b.remove(&bh).unwrap_or_default();
            let mut mp = m_by_b.remove(&bh).unwrap_or_default();
            if !meta.has_doc && !meta.has_pri && fp.is_empty() && mp.is_empty() {
                continue;
            }
            fp.sort_unstable();
            mp.sort_unstable();
            bldgs.push(EmBuildingSample {
                has_doc: meta.has_doc,
                has_pri: meta.has_pri,
                state: meta.state,
                fhir_parents: fp,
                mrf_only_parents: mp,
            });
        }
        if !bldgs.is_empty() {
            let mut fhir_counts: Vec<(u16, u32)> = f_cnt.into_iter().collect();
            fhir_counts.sort_unstable();
            let mut mrf_only_counts: Vec<(u16, u32)> = m_cnt.into_iter().collect();
            mrf_only_counts.sort_unstable();
            em_samples.push(EmNpiSample {
                is_org,
                has_doc_any,
                has_pri_any,
                fhir_counts,
                mrf_only_counts,
                buildings: bldgs,
            });
        }
    }
    em_samples
}

fn fit_sample_calibration(
    args: &Args,
    parent_remap: &[u16],
    compat_interner: &CompatSigInterner,
    mut sample_raw: SampleIngestRaw,
    t0: Instant,
) -> CalibrationState {
    for rows in sample_raw.fhir_raw.values_mut() {
        for r in rows.iter_mut() {
            r.2 = parent_remap[r.2 as usize];
        }
    }
    for rows in sample_raw.mrf_raw.values_mut() {
        for r in rows.iter_mut() {
            r.2 = parent_remap[r.2 as usize];
        }
    }

    // 2b. Resolve site-compatibility splits on the calibration sample before clone/EM fitting.
    let (sample_anchors, mut sample_fhir, mut sample_mrf) = resolve_sample_sites(
        sample_raw.stage_raw,
        sample_raw.fhir_raw,
        sample_raw.mrf_raw,
        &sample_raw.bldg_keys,
        compat_interner,
    );
    drop(sample_raw.bldg_keys);

    // 3. Unsupervised clone clustering on non-anchor sample pairs (within channel).
    sample_fhir.sort_unstable();
    sample_fhir.dedup();
    sample_mrf.sort_unstable();
    sample_mrf.dedup();

    let mut rare_f: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
    collect_non_anchor_pairs(&sample_fhir, &sample_anchors, &mut rare_f);
    let mut rare_m: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
    collect_non_anchor_pairs(&sample_mrf, &sample_anchors, &mut rare_m);
    let clone_map_f = cluster_clone_sources(&rare_f, args.clone_min_pairs);
    let clone_map_m = cluster_clone_sources(&rare_m, args.clone_min_pairs);

    // Apply clone remapping to sample pairs.
    for r in &mut sample_fhir {
        if let Some(&canon) = clone_map_f.get(&r.2) {
            r.2 = canon;
        }
    }
    sample_fhir.sort_unstable();
    sample_fhir.dedup();
    for r in &mut sample_mrf {
        if let Some(&canon) = clone_map_m.get(&r.2) {
            r.2 = canon;
        }
    }
    sample_mrf.sort_unstable();
    sample_mrf.dedup();

    let covered_states_map = compute_covered_states(&sample_fhir, &sample_mrf, &sample_anchors);

    // Build strict complete-linkage cross-channel echo families post-clone-collapse.
    let mut non_anchor_by_parent: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
    collect_non_anchor_pairs(&sample_fhir, &sample_anchors, &mut non_anchor_by_parent);
    collect_non_anchor_pairs(&sample_mrf, &sample_anchors, &mut non_anchor_by_parent);
    let (family_of, echo_edges, blocked_echo_family_merges) =
        build_complete_link_echo_families_with_stats(
            &non_anchor_by_parent,
            ECHO_FAMILY_MIN_PAIRS,
            ECHO_FAMILY_MIN_SHARED_NPIS,
        );
    drop(rare_f);
    drop(rare_m);
    drop(non_anchor_by_parent);

    // Compute per-source avg_locs_per_npi from deduplicated sample & build EM inputs.
    let ChannelSampleIndex {
        by_npi: sf_by_npi,
        avg_locs: sample_f_avg,
    } = build_channel_sample_index(&sample_fhir, args.sample_mod);
    let ChannelSampleIndex {
        by_npi: sm_by_npi,
        avg_locs: sample_m_avg,
    } = build_channel_sample_index(&sample_mrf, args.sample_mod);
    let em_samples = build_em_samples(&sample_anchors, &sf_by_npi, &sm_by_npi);
    let em: EmModel = quantize_em_model(fit_dawid_skene_em_v12(
        &em_samples,
        &sample_f_avg,
        &sample_m_avg,
        &family_of,
        &covered_states_map,
        args.em_iters,
    ));
    eprintln!(
        "[{:.1}s] fit V12 GLS-tempered EM ({} iters, {} sample NPIs, {} clone merges, {} echo edges)",
        t0.elapsed().as_secs_f64(),
        args.em_iters,
        em_samples.len(),
        clone_map_f.len() + clone_map_m.len(),
        echo_edges.len()
    );
    drop(sample_anchors);
    drop(sample_fhir);
    drop(sample_mrf);
    drop(sf_by_npi);
    drop(sm_by_npi);
    drop(em_samples);

    CalibrationState {
        em,
        clone_map_f,
        clone_map_m,
        covered_states_map,
        family_of,
        echo_edges,
        blocked_echo_family_merges,
        source_avg_other_map: HashMap::new(),
        captive_lookup: HashMap::new(),
        captive_buildings_out: Vec::new(),
    }
}

pub(super) fn build_or_fit_calibration(
    inputs: CalibrationInputs<'_>,
    mut interner: ParentInterner,
    sample_raw: SampleIngestRaw,
) -> io::Result<PreparedCalibration> {
    if let Some(entries) = inputs.pinned_stats {
        for entry in entries {
            interner.intern(entry.parent_key.clone())?;
            if let Some(ref canon) = entry.canonical_parent_key {
                interner.intern(canon.clone())?;
            }
            interner.intern(entry.family_key.clone())?;
        }
    }
    if let Some(captive_entries) = inputs.pinned_captive {
        for entry in captive_entries {
            interner.intern(entry.family_key.clone())?;
        }
    }
    let parent_remap = interner.canonicalize_alphabetical();
    let default_fhir_rel = quantize_reliability_for_storage(SourceReliability::default_fhir());
    let default_mrf_rel = quantize_reliability_for_storage(SourceReliability::default_mrf());
    let is_pinned = inputs.pinned_stats.is_some();

    let mut calib = if let Some(entries) = inputs.pinned_stats {
        drop(sample_raw);
        let state = build_pinned_calibration(
            entries,
            inputs.pinned_captive,
            &interner,
            default_fhir_rel,
            default_mrf_rel,
        );
        eprintln!(
            "[{:.1}s] loaded pinned calibration ({} entries, {} clone merges, {} echo mappings, {} captive buildings)",
            inputs.t0.elapsed().as_secs_f64(),
            entries.len(),
            state.clone_map_f.len() + state.clone_map_m.len(),
            state.family_of.len(),
            state.captive_lookup.len()
        );
        state
    } else {
        fit_sample_calibration(
            inputs.args,
            &parent_remap,
            inputs.compat_interner,
            sample_raw,
            inputs.t0,
        )
    };

    if !is_pinned {
        let small_fitted = run_small_source_calibration_pass(
            inputs.args,
            &parent_remap,
            inputs.compat_interner,
            &mut calib,
        )?;
        eprintln!(
            "[{:.1}s] Pass 1B fitted {} small sources (< {} NPIs) against frozen base posteriors",
            inputs.t0.elapsed().as_secs_f64(),
            small_fitted,
            SMALL_SOURCE_MAX_NPIS
        );
        run_v14_exclusivity_and_route_b_pass(
            inputs.args,
            &parent_remap,
            inputs.compat_interner,
            &interner.names,
            (default_fhir_rel, default_mrf_rel),
            &mut calib,
        )?;
        eprintln!(
            "[{:.1}s] Pass 1C computed exclusivity for {} sources and discovered {} Route B captive buildings",
            inputs.t0.elapsed().as_secs_f64(),
            calib.source_avg_other_map.len(),
            calib.captive_buildings_out.len()
        );
    }

    Ok(PreparedCalibration {
        interner,
        parent_remap,
        default_fhir_rel,
        default_mrf_rel,
        calib,
    })
}
