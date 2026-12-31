// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Pinned calibration hydration and `--stats-out` JSON report serialization.

use super::*;

#[derive(Serialize)]
struct SourceStatOut {
    channel: String,
    parent_key: String,
    n_npis: u64,
    avg_locs_per_npi: f64,
    p: f64,
    q: f64,
    llr_pos: f64,
    llr_neg: f64,
    covered_states: Vec<String>,
    high_rho_peers: Option<BTreeMap<String, serde_json::Value>>,
    source_avg_other_families: Option<f64>,
}

#[derive(Serialize)]
struct CloneMergeOut {
    channel: String,
    source_parent: String,
    merged_into: String,
}

#[derive(Serialize)]
struct HighRhoOut {
    left_channel: String,
    left_parent: String,
    right_channel: String,
    right_parent: String,
    rho: f64,
    shared_npis: usize,
}

#[derive(Serialize)]
struct StatsReport {
    calibration_mode: &'static str,
    canon_ruleset_version: u32,
    scoring_version: u32,
    building_identity_version: u32,
    total_stage_rows_in: u64,
    total_stage_rows: u64,
    stage_rows_skipped: u64,
    stage_rows_mailbox: u64,
    total_credit_rows: u64,
    total_fhir_rows_in: u64,
    fhir_rows_accepted: u64,
    fhir_rows_excluded_mailbox: u64,
    fhir_rows_excluded_stale_source: u64,
    fhir_rows_skipped: u64,
    total_mrf_rows_in: u64,
    mrf_rows_accepted: u64,
    mrf_rows_excluded_mailbox: u64,
    mrf_rows_skipped: u64,
    dropped_stale_fhir_sources: Vec<String>,
    score_ge_45_rows: u64,
    tier_counts: [u64; 5],
    p_doc: f64,
    q_doc: f64,
    p_pri: f64,
    q_pri: f64,
    elapsed_seconds: f64,
    clone_merges: Vec<CloneMergeOut>,
    echo_families: Vec<Vec<String>>,
    blocked_echo_family_merges: usize,
    high_rho_pairs: Vec<HighRhoOut>,
    sources: Vec<SourceStatOut>,
    captive_buildings: Vec<CaptiveBuildingOut>,
}

pub(super) struct CalibrationState {
    pub em: EmModel,
    pub clone_map_f: HashMap<u16, u16>,
    pub clone_map_m: HashMap<u16, u16>,
    pub covered_states_map: HashMap<(u8, u16), Vec<[u8; 2]>>,
    pub family_of: HashMap<u16, u16>,
    pub echo_edges: Vec<ptg2_scanner::address_corroboration::EchoFamilyEdge>,
    pub blocked_echo_family_merges: usize,
    pub source_avg_other_map: HashMap<(u8, u16), f64>,
    pub captive_lookup: HashMap<(String, u16), f64>,
    pub captive_buildings_out: Vec<CaptiveBuildingOut>,
}

fn hydrate_pinned_stat_entry(
    entry: &ValidatedPinnedStat,
    interner: &ParentInterner,
    defaults: (SourceReliability, SourceReliability),
    calib: &mut CalibrationState,
) {
    let pid = interner
        .lookup(&entry.parent_key)
        .expect("pinned parent_key pre-interned");
    if let Some(ref canon) = entry.canonical_parent_key {
        let cid = interner
            .lookup(canon)
            .expect("pinned canonical_parent_key pre-interned");
        if entry.channel == b'f' {
            calib.clone_map_f.insert(pid, cid);
        } else {
            calib.clone_map_m.insert(pid, cid);
        }
        return;
    }
    let def_rel = if entry.channel == b'f' {
        defaults.0
    } else {
        defaults.1
    };
    let rel = SourceReliability {
        p: entry.sensitivity_p.map_or(def_rel.p, f64::from),
        q: entry.false_positive_q.map_or(def_rel.q, f64::from),
        avg_locs_per_npi: 2.0,
        n_npis: entry.n_npis,
        llr_pos: entry.llr_pos.map_or(def_rel.llr_pos, f64::from),
        llr_neg: entry.llr_neg.map_or(def_rel.llr_neg, f64::from),
    };
    if entry.channel == b'f' {
        calib.em.fhir.insert(pid, rel);
    } else {
        calib.em.mrf.insert(pid, rel);
    }
    if !entry.covered_states.is_empty() {
        calib
            .covered_states_map
            .insert((entry.channel, pid), entry.covered_states.clone());
    }
    let fam_id = interner
        .lookup(&entry.family_key)
        .expect("pinned _family pre-interned");
    calib.family_of.insert(pid, fam_id);
    if let Some(avg_other) = entry.source_avg_other_families {
        calib
            .source_avg_other_map
            .insert((entry.channel, pid), f64::from(avg_other));
    }
}

pub(super) fn build_pinned_calibration(
    entries: &[ValidatedPinnedStat],
    pinned_captive: Option<&[ValidatedPinnedCaptive]>,
    interner: &ParentInterner,
    default_fhir_rel: SourceReliability,
    default_mrf_rel: SourceReliability,
) -> CalibrationState {
    let mut calib = CalibrationState {
        em: EmModel {
            fhir: HashMap::new(),
            mrf: HashMap::new(),
            p_doc: 0.70,
            q_doc: 0.09,
            p_pri: 0.65,
            q_pri: 0.06,
        },
        clone_map_f: HashMap::new(),
        clone_map_m: HashMap::new(),
        covered_states_map: HashMap::new(),
        family_of: HashMap::new(),
        echo_edges: Vec::new(),
        blocked_echo_family_merges: 0,
        source_avg_other_map: HashMap::new(),
        captive_lookup: HashMap::new(),
        captive_buildings_out: Vec::new(),
    };
    for entry in entries {
        hydrate_pinned_stat_entry(
            entry,
            interner,
            (default_fhir_rel, default_mrf_rel),
            &mut calib,
        );
    }
    if let Some(captive_entries) = pinned_captive {
        for item in captive_entries {
            if let Some(fam_id) = interner.lookup(&item.family_key) {
                calib
                    .captive_lookup
                    .insert((item.building_key.clone(), fam_id), item.kappa_bldg);
            }
        }
    }
    calib
}

fn build_source_stat_entries(
    em: &EmModel,
    covered_states_map: &HashMap<(u8, u16), Vec<[u8; 2]>>,
    family_of: &HashMap<u16, u16>,
    source_avg_other_map: &HashMap<(u8, u16), f64>,
    interner: &ParentInterner,
) -> Vec<SourceStatOut> {
    let mut sources = Vec::new();
    for (ch_byte, ch_str, map) in [(b'f', "f", &em.fhir), (b'm', "m", &em.mrf)] {
        for (&pid, &sr) in map {
            let cov = covered_states_map
                .get(&(ch_byte, pid))
                .map_or(&[][..], Vec::as_slice);
            let fam_root = interner.name(family_of.get(&pid).copied().unwrap_or(pid));
            sources.push(SourceStatOut {
                channel: ch_str.to_owned(),
                parent_key: interner.name(pid).to_owned(),
                n_npis: sr.n_npis,
                avg_locs_per_npi: (sr.avg_locs_per_npi * 1000.0).round() / 1000.0,
                p: (sr.p * 1_000_000.0).round() / 1_000_000.0,
                q: (sr.q * 1_000_000.0).round() / 1_000_000.0,
                llr_pos: (sr.llr_pos * 1_000_000.0).round() / 1_000_000.0,
                llr_neg: (sr.llr_neg * 1_000_000.0).round() / 1_000_000.0,
                covered_states: format_covered_states(cov),
                high_rho_peers: Some(format_echo_family_meta(fam_root)),
                source_avg_other_families: source_avg_other_map
                    .get(&(ch_byte, pid))
                    .map(|&v| (v * 1_000_000.0).round() / 1_000_000.0),
            });
        }
    }
    sources.sort_by(|a, b| {
        b.n_npis
            .cmp(&a.n_npis)
            .then_with(|| a.parent_key.cmp(&b.parent_key))
    });
    sources
}

fn build_clone_and_echo_entries(
    clone_map_f: &HashMap<u16, u16>,
    clone_map_m: &HashMap<u16, u16>,
    family_of: &HashMap<u16, u16>,
    echo_edges: Vec<ptg2_scanner::address_corroboration::EchoFamilyEdge>,
    interner: &ParentInterner,
) -> (Vec<CloneMergeOut>, Vec<Vec<String>>, Vec<HighRhoOut>) {
    let mut clone_merges = Vec::new();
    for (ch_str, map) in [("f", clone_map_f), ("m", clone_map_m)] {
        for (&src_id, &dst_id) in map {
            clone_merges.push(CloneMergeOut {
                channel: ch_str.to_owned(),
                source_parent: interner.name(src_id).to_owned(),
                merged_into: interner.name(dst_id).to_owned(),
            });
        }
    }
    clone_merges.sort_by(|a, b| {
        a.channel
            .cmp(&b.channel)
            .then_with(|| a.source_parent.cmp(&b.source_parent))
    });
    let mut fam_groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (&pid, &root) in family_of {
        fam_groups
            .entry(interner.name(root).to_owned())
            .or_default()
            .push(interner.name(pid).to_owned());
    }
    let mut echo_families: Vec<Vec<String>> = fam_groups
        .into_values()
        .filter(|members| members.len() > 1)
        .map(|mut members| {
            members.sort();
            members.dedup();
            members
        })
        .collect();
    echo_families.sort();
    let high_rho_pairs = echo_edges
        .into_iter()
        .take(HIGH_RHO_DIAGNOSTIC_MAX_PAIRS)
        .map(|edge| HighRhoOut {
            left_channel: "cross".to_owned(),
            left_parent: interner.name(edge.left_parent).to_owned(),
            right_channel: "cross".to_owned(),
            right_parent: interner.name(edge.right_parent).to_owned(),
            rho: (edge.similarity * 10000.0).round() / 10000.0,
            shared_npis: edge.shared_npis,
        })
        .collect();
    (clone_merges, echo_families, high_rho_pairs)
}

pub(super) struct StatsReportCounters {
    pub is_pinned: bool,
    pub total_stage_rows_in: u64,
    pub total_stage_rows: u64,
    pub stage_rows_skipped: u64,
    pub stage_rows_mailbox: u64,
    pub credit_rows: u64,
    pub total_fhir_rows_in: u64,
    pub fhir_rows_accepted: u64,
    pub fhir_rows_excluded_mailbox: u64,
    pub fhir_rows_excluded_stale_source: u64,
    pub fhir_rows_skipped: u64,
    pub total_mrf_rows_in: u64,
    pub mrf_rows_accepted: u64,
    pub mrf_rows_excluded_mailbox: u64,
    pub mrf_rows_skipped: u64,
    pub ge_45: u64,
    pub tier_counts: [u64; 5],
    pub elapsed_seconds: f64,
}

fn assemble_stats_report(
    counters: &StatsReportCounters,
    calib: CalibrationState,
    dropped_fhir_sources: HashSet<String>,
    interner: &ParentInterner,
) -> StatsReport {
    let (sources, clone_merges, echo_families, high_rho_pairs) = if counters.is_pinned {
        (Vec::new(), Vec::new(), Vec::new(), Vec::new())
    } else {
        let sources = build_source_stat_entries(
            &calib.em,
            &calib.covered_states_map,
            &calib.family_of,
            &calib.source_avg_other_map,
            interner,
        );
        let (clone_merges, echo_families, high_rho_pairs) = build_clone_and_echo_entries(
            &calib.clone_map_f,
            &calib.clone_map_m,
            &calib.family_of,
            calib.echo_edges,
            interner,
        );
        (sources, clone_merges, echo_families, high_rho_pairs)
    };
    let mut dropped: Vec<String> = dropped_fhir_sources.into_iter().collect();
    dropped.sort();
    StatsReport {
        calibration_mode: if counters.is_pinned {
            "pinned"
        } else {
            "fitted"
        },
        canon_ruleset_version: u32::from(ADDRESS_CANON_RULESET_VERSION),
        scoring_version: SCORING_VERSION,
        building_identity_version: BUILDING_IDENTITY_VERSION,
        total_stage_rows_in: counters.total_stage_rows_in,
        total_stage_rows: counters.total_stage_rows,
        stage_rows_skipped: counters.stage_rows_skipped,
        stage_rows_mailbox: counters.stage_rows_mailbox,
        total_credit_rows: counters.credit_rows,
        total_fhir_rows_in: counters.total_fhir_rows_in,
        fhir_rows_accepted: counters.fhir_rows_accepted,
        fhir_rows_excluded_mailbox: counters.fhir_rows_excluded_mailbox,
        fhir_rows_excluded_stale_source: counters.fhir_rows_excluded_stale_source,
        fhir_rows_skipped: counters.fhir_rows_skipped,
        total_mrf_rows_in: counters.total_mrf_rows_in,
        mrf_rows_accepted: counters.mrf_rows_accepted,
        mrf_rows_excluded_mailbox: counters.mrf_rows_excluded_mailbox,
        mrf_rows_skipped: counters.mrf_rows_skipped,
        dropped_stale_fhir_sources: dropped,
        score_ge_45_rows: counters.ge_45,
        tier_counts: counters.tier_counts,
        p_doc: (calib.em.p_doc * 10000.0).round() / 10000.0,
        q_doc: (calib.em.q_doc * 10000.0).round() / 10000.0,
        p_pri: (calib.em.p_pri * 10000.0).round() / 10000.0,
        q_pri: (calib.em.q_pri * 10000.0).round() / 10000.0,
        elapsed_seconds: (counters.elapsed_seconds * 1000.0).round() / 1000.0,
        clone_merges,
        echo_families,
        blocked_echo_family_merges: calib.blocked_echo_family_merges,
        high_rho_pairs,
        sources,
        captive_buildings: if counters.is_pinned {
            Vec::new()
        } else {
            calib.captive_buildings_out
        },
    }
}

pub(super) fn write_stats_report(
    path: &Path,
    counters: &StatsReportCounters,
    calib: CalibrationState,
    dropped_fhir_sources: HashSet<String>,
    interner: &ParentInterner,
) -> io::Result<()> {
    let report = assemble_stats_report(counters, calib, dropped_fhir_sources, interner);
    let mut stats_writer = BufWriter::new(File::create(path)?);
    serde_json::to_writer_pretty(&mut stats_writer, &report)?;
    stats_writer.flush()
}
