// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! V14 parallel shard calibration passes: small-source exact EM, source exclusivity, and Route B discovery.

use super::*;

pub(super) fn remap_payer_shard(
    prows: &mut [PayerRec],
    parent_remap: &[u16],
    clone_map_f: &HashMap<u16, u16>,
    clone_map_m: &HashMap<u16, u16>,
) {
    for p in prows.iter_mut() {
        p.parent_id = parent_remap[p.parent_id as usize];
        if p.channel == b'f' {
            if let Some(&c) = clone_map_f.get(&p.parent_id) {
                p.parent_id = c;
            }
        } else if let Some(&c) = clone_map_m.get(&p.parent_id) {
            p.parent_id = c;
        }
    }
}

pub(super) fn sort_stage_and_payer_for_npi(srows: &mut [StageRec], prows: &mut [PayerRec]) {
    srows.sort_unstable_by(|left, right| {
        left.npi
            .cmp(&right.npi)
            .then_with(|| left.base_bldg_hash.cmp(&right.base_bldg_hash))
            .then_with(|| left.location_key.cmp(&right.location_key))
            .then_with(|| left.compat_sig_id.cmp(&right.compat_sig_id))
            .then_with(|| left.flags.cmp(&right.flags))
    });
    prows.sort_unstable_by(|left, right| {
        left.npi
            .cmp(&right.npi)
            .then_with(|| left.base_bldg_hash.cmp(&right.base_bldg_hash))
            .then_with(|| left.channel.cmp(&right.channel))
            .then_with(|| left.parent_id.cmp(&right.parent_id))
            .then_with(|| left.compat_sig_id.cmp(&right.compat_sig_id))
            .then_with(|| left.office_key.cmp(&right.office_key))
    });
}

fn dedup_npi_payers_fhir_over_mrf(
    npi_payer: &[PayerRec],
) -> (HashMap<u16, Vec<u64>>, HashMap<u16, Vec<u64>>) {
    let mut f_by_pid: HashMap<u16, Vec<u64>> = HashMap::new();
    for p in npi_payer {
        if p.channel == b'f' {
            let bhs = f_by_pid.entry(p.parent_id).or_default();
            if !bhs.contains(&p.bldg_hash) {
                bhs.push(p.bldg_hash);
            }
        }
    }
    let mut m_by_pid: HashMap<u16, Vec<u64>> = HashMap::new();
    for p in npi_payer {
        if p.channel == b'm' && !f_by_pid.contains_key(&p.parent_id) {
            let bhs = m_by_pid.entry(p.parent_id).or_default();
            if !bhs.contains(&p.bldg_hash) {
                bhs.push(p.bldg_hash);
            }
        }
    }
    (f_by_pid, m_by_pid)
}

#[derive(Default)]
struct SmallCountShardAcc {
    exact_n_npis: HashMap<(u8, u16), u64>,
    exact_total_pairs: HashMap<(u8, u16), u64>,
    state_npis: HashMap<(u8, u16), HashMap<[u8; 2], u64>>,
    global_by_state: HashMap<[u8; 2], u64>,
}

fn for_each_shard_npi<F>(srows: &mut [StageRec], prows: &mut [PayerRec], mut handle_npi: F)
where
    F: FnMut(&mut [StageRec], &mut [PayerRec]),
{
    let (mut si, mut pi) = (0usize, 0usize);
    while si < srows.len() {
        let npi = srows[si].npi;
        let s_start = si;
        while si < srows.len() && srows[si].npi == npi {
            si += 1;
        }
        while pi < prows.len() && prows[pi].npi < npi {
            pi += 1;
        }
        let p_start = pi;
        while pi < prows.len() && prows[pi].npi == npi {
            pi += 1;
        }
        handle_npi(&mut srows[s_start..si], &mut prows[p_start..pi]);
    }
}

fn for_each_shard_npi_with_payers<F>(
    srows: &mut [StageRec],
    prows: &mut [PayerRec],
    mut handle_npi: F,
) where
    F: FnMut(&mut [StageRec], &mut [PayerRec]),
{
    for_each_shard_npi(srows, prows, |npi_stage, npi_payer| {
        if !npi_payer.is_empty() {
            handle_npi(npi_stage, npi_payer);
        }
    });
}

fn count_small_sources_for_npi(
    npi_stage: &mut [StageRec],
    npi_payer: &mut [PayerRec],
    compat_interner: &CompatSigInterner,
    acc: &mut SmallCountShardAcc,
) {
    let mut has_non_mail = false;
    let mut npi_states: Vec<[u8; 2]> = Vec::new();
    for rec in npi_stage.iter() {
        if (rec.flags & FLAG_IS_MAIL) != 0 {
            continue;
        }
        has_non_mail = true;
        if rec.state != [0, 0] && !npi_states.contains(&rec.state) {
            npi_states.push(rec.state);
        }
    }
    if !has_non_mail {
        return;
    }
    for st in npi_states {
        *acc.global_by_state.entry(st).or_insert(0) += 1;
    }
    if npi_payer.is_empty() {
        return;
    }
    resolve_npi_sites(npi_stage, npi_payer, compat_interner);
    let mut site_state: HashMap<u64, [u8; 2]> = HashMap::new();
    for rec in npi_stage.iter() {
        if (rec.flags & FLAG_IS_MAIL) == 0 {
            let st_ref = site_state.entry(rec.bldg_hash).or_insert([0, 0]);
            *st_ref = (*st_ref).max(rec.state);
        }
    }
    let (f_by_pid, m_by_pid) = dedup_npi_payers_fhir_over_mrf(npi_payer);
    for (ch, by_pid) in [(b'f', &f_by_pid), (b'm', &m_by_pid)] {
        for (&pid, bhs) in by_pid {
            *acc.exact_n_npis.entry((ch, pid)).or_insert(0) += 1;
            *acc.exact_total_pairs.entry((ch, pid)).or_insert(0) += bhs.len() as u64;
            let mut src_states: Vec<[u8; 2]> = Vec::new();
            for &bh in bhs {
                if let Some(&st) = site_state.get(&bh)
                    && st != [0, 0]
                    && !src_states.contains(&st)
                {
                    src_states.push(st);
                }
            }
            let st_map = acc.state_npis.entry((ch, pid)).or_default();
            for st in src_states {
                *st_map.entry(st).or_insert(0) += 1;
            }
        }
    }
}

struct EmPayerMaps {
    fhir_counts: Vec<(u16, u32)>,
    mrf_only_counts: Vec<(u16, u32)>,
    fhir_by_building: HashMap<u64, Vec<u16>>,
    mrf_by_building: HashMap<u64, Vec<u16>>,
}

fn collect_em_payer_maps(npi_payer: &[PayerRec]) -> EmPayerMaps {
    let (f_by_pid, m_by_pid) = dedup_npi_payers_fhir_over_mrf(npi_payer);
    let mut f_by_b: HashMap<u64, Vec<u16>> = HashMap::new();
    let mut fhir_counts: Vec<(u16, u32)> = Vec::with_capacity(f_by_pid.len());
    for (&pid, bhs) in &f_by_pid {
        fhir_counts.push((pid, bhs.len() as u32));
        for &bh in bhs {
            f_by_b.entry(bh).or_default().push(pid);
        }
    }
    let mut m_by_b: HashMap<u64, Vec<u16>> = HashMap::new();
    let mut mrf_only_counts: Vec<(u16, u32)> = Vec::with_capacity(m_by_pid.len());
    for (&pid, bhs) in &m_by_pid {
        mrf_only_counts.push((pid, bhs.len() as u32));
        for &bh in bhs {
            m_by_b.entry(bh).or_default().push(pid);
        }
    }
    fhir_counts.sort_unstable();
    mrf_only_counts.sort_unstable();
    EmPayerMaps {
        fhir_counts,
        mrf_only_counts,
        fhir_by_building: f_by_b,
        mrf_by_building: m_by_b,
    }
}

fn build_em_sample_for_npi(npi_stage: &[StageRec], npi_payer: &[PayerRec]) -> Option<EmNpiSample> {
    let mut bmap: HashMap<u64, SampleAnchorMeta> = HashMap::new();
    for rec in npi_stage {
        if (rec.flags & FLAG_IS_MAIL) != 0 {
            continue;
        }
        let meta = bmap.entry(rec.bldg_hash).or_default();
        meta.has_doc |= (rec.flags & FLAG_IS_CMS_DOC) != 0;
        meta.has_pri |= (rec.flags & FLAG_IS_PRIMARY) != 0;
        meta.is_org |= (rec.flags & FLAG_IS_ORG) != 0;
        meta.state = meta.state.max(rec.state);
    }
    if bmap.is_empty() {
        return None;
    }
    let EmPayerMaps {
        fhir_counts,
        mrf_only_counts,
        fhir_by_building: mut f_by_b,
        mrf_by_building: mut m_by_b,
    } = collect_em_payer_maps(npi_payer);
    let is_org = bmap.values().any(|meta| meta.is_org);
    let has_doc_any = bmap.values().any(|meta| meta.has_doc);
    let has_pri_any = bmap.values().any(|meta| meta.has_pri);
    let mut bldg_hashes: Vec<u64> = bmap.keys().copied().collect();
    bldg_hashes.sort_unstable();
    let mut buildings = Vec::new();
    for bh in bldg_hashes {
        let meta = bmap[&bh];
        let mut fp = f_by_b.remove(&bh).unwrap_or_default();
        let mut mp = m_by_b.remove(&bh).unwrap_or_default();
        if !meta.has_doc && !meta.has_pri && fp.is_empty() && mp.is_empty() {
            continue;
        }
        fp.sort_unstable();
        mp.sort_unstable();
        buildings.push(EmBuildingSample {
            has_doc: meta.has_doc,
            has_pri: meta.has_pri,
            state: meta.state,
            fhir_parents: fp,
            mrf_only_parents: mp,
        });
    }
    if buildings.is_empty() {
        return None;
    }
    Some(EmNpiSample {
        is_org,
        has_doc_any,
        has_pri_any,
        fhir_counts,
        mrf_only_counts,
        buildings,
    })
}

fn merge_small_count_shards(shard_accs: Vec<SmallCountShardAcc>) -> SmallCountShardAcc {
    let mut merged = SmallCountShardAcc::default();
    for shard_acc in shard_accs {
        for (sk, cnt) in shard_acc.exact_n_npis {
            *merged.exact_n_npis.entry(sk).or_insert(0) += cnt;
        }
        for (sk, cnt) in shard_acc.exact_total_pairs {
            *merged.exact_total_pairs.entry(sk).or_insert(0) += cnt;
        }
        for (st, cnt) in shard_acc.global_by_state {
            *merged.global_by_state.entry(st).or_insert(0) += cnt;
        }
        for (sk, st_map) in shard_acc.state_npis {
            let dst = merged.state_npis.entry(sk).or_default();
            for (st, cnt) in st_map {
                *dst.entry(st).or_insert(0) += cnt;
            }
        }
    }
    merged
}

fn count_exact_small_sources_across_shards(
    args: &Args,
    parent_remap: &[u16],
    clone_map_f: &HashMap<u16, u16>,
    clone_map_m: &HashMap<u16, u16>,
    compat_interner: &CompatSigInterner,
) -> io::Result<SmallCountShardAcc> {
    let shard_accs: Result<Vec<SmallCountShardAcc>, io::Error> = (0..args.shards)
        .into_par_iter()
        .map(|sh| {
            let mut srows = read_stage_shard(&shard_path(&args.work_dir, "stage", sh))?;
            if srows.is_empty() {
                return Ok(SmallCountShardAcc::default());
            }
            let mut prows = read_payer_shard(&shard_path(&args.work_dir, "payer", sh))?;
            if !prows.is_empty() {
                remap_payer_shard(&mut prows, parent_remap, clone_map_f, clone_map_m);
            }
            sort_stage_and_payer_for_npi(&mut srows, &mut prows);
            let mut acc = SmallCountShardAcc::default();
            for_each_shard_npi(&mut srows, &mut prows, |npi_stage, npi_payer| {
                count_small_sources_for_npi(npi_stage, npi_payer, compat_interner, &mut acc);
            });
            Ok(acc)
        })
        .collect();
    Ok(merge_small_count_shards(shard_accs?))
}

fn collect_small_source_samples_across_shards(
    args: &Args,
    parent_remap: &[u16],
    compat_interner: &CompatSigInterner,
    calib: &CalibrationState,
    small_sources: &HashSet<(u8, u16)>,
) -> io::Result<Vec<EmNpiSample>> {
    let shard_samples: Result<Vec<Vec<(u64, EmNpiSample)>>, io::Error> = (0..args.shards)
        .into_par_iter()
        .map(|sh| {
            let mut srows = read_stage_shard(&shard_path(&args.work_dir, "stage", sh))?;
            let mut prows = read_payer_shard(&shard_path(&args.work_dir, "payer", sh))?;
            if srows.is_empty() || prows.is_empty() {
                return Ok(Vec::new());
            }
            remap_payer_shard(
                &mut prows,
                parent_remap,
                &calib.clone_map_f,
                &calib.clone_map_m,
            );
            sort_stage_and_payer_for_npi(&mut srows, &mut prows);
            let mut local_samples: Vec<(u64, EmNpiSample)> = Vec::new();
            for_each_shard_npi_with_payers(&mut srows, &mut prows, |npi_stage, npi_payer| {
                if !npi_payer
                    .iter()
                    .any(|p| small_sources.contains(&(p.channel, p.parent_id)))
                {
                    return;
                }
                let npi_id = npi_stage[0].npi;
                resolve_npi_sites(npi_stage, npi_payer, compat_interner);
                if let Some(em_npi) = build_em_sample_for_npi(npi_stage, npi_payer) {
                    local_samples.push((npi_id, em_npi));
                }
            });
            Ok(local_samples)
        })
        .collect();
    let mut merged: Vec<(u64, EmNpiSample)> = Vec::new();
    for mut part in shard_samples? {
        merged.append(&mut part);
    }
    merged.sort_unstable_by_key(|(npi_id, _)| *npi_id);
    Ok(merged.into_iter().map(|(_, sample)| sample).collect())
}

pub(super) fn run_small_source_calibration_pass(
    args: &Args,
    parent_remap: &[u16],
    compat_interner: &CompatSigInterner,
    calib: &mut CalibrationState,
) -> io::Result<usize> {
    let counts = count_exact_small_sources_across_shards(
        args,
        parent_remap,
        &calib.clone_map_f,
        &calib.clone_map_m,
        compat_interner,
    )?;
    let small_sources: HashSet<(u8, u16)> = counts
        .exact_n_npis
        .iter()
        .filter(|&(_, &cnt)| cnt > 0 && cnt < SMALL_SOURCE_MAX_NPIS)
        .map(|(&sk, _)| sk)
        .collect();
    if small_sources.is_empty() {
        return Ok(0);
    }
    let small_state_npis: HashMap<(u8, u16), HashMap<[u8; 2], u64>> = counts
        .state_npis
        .into_iter()
        .filter(|(sk, _)| small_sources.contains(sk))
        .collect();
    let small_covered = compute_small_covered_states(
        &small_state_npis,
        &counts.exact_n_npis,
        &counts.global_by_state,
    );
    let samples = collect_small_source_samples_across_shards(
        args,
        parent_remap,
        compat_interner,
        calib,
        &small_sources,
    )?;
    let fit_input = SmallEmFitInput {
        frozen_em: &calib.em,
        small_sources: &small_sources,
        family_of: &calib.family_of,
        covered_states: &calib.covered_states_map,
        small_covered: &small_covered,
        exact_n_npis: &counts.exact_n_npis,
        exact_total_pairs: &counts.exact_total_pairs,
    };
    let fitted_rels = fit_small_sources_frozen_em(&samples, &fit_input, SMALL_SOURCE_EM_MAX_ITERS);
    let mut fitted_count = 0usize;
    for (sk, rel) in fitted_rels {
        if sk.0 == b'f' {
            calib.em.fhir.insert(sk.1, rel);
        } else {
            calib.em.mrf.insert(sk.1, rel);
        }
        if let Some(states) = small_covered.get(&sk) {
            calib.covered_states_map.insert(sk, states.clone());
        } else {
            calib.covered_states_map.remove(&sk);
        }
        fitted_count += 1;
    }
    Ok(fitted_count)
}

#[derive(Default)]
struct Pass1cShardAcc {
    src_other: HashMap<(u8, u16), (u64, u64)>,
    bldg_accs: HashMap<(String, u16), CaptiveBldgAcc>,
    a_pool: HashMap<(String, u16, [u8; 2]), u64>,
    u_fs: HashMap<(u16, [u8; 2]), u64>,
}

struct Pass1cSiteInfo<'a> {
    base_bk: &'a str,
    is_indep_anc: bool,
    state: [u8; 2],
}

fn collect_pass1c_site_info<'a>(npi_stage: &'a [StageRec]) -> HashMap<u64, Pass1cSiteInfo<'a>> {
    let mut site_map: HashMap<u64, Pass1cSiteInfo<'a>> = HashMap::new();
    for rec in npi_stage {
        if (rec.flags & (FLAG_IS_MAIL | FLAG_PREC_UNKNOWN | FLAG_PREC_CITY_ZIP)) != 0 {
            continue;
        }
        let is_anc = (rec.flags & (FLAG_IS_PRIMARY | FLAG_IS_CMS_DOC | FLAG_IS_PECOS_FFS)) != 0;
        let entry = site_map.entry(rec.bldg_hash).or_insert(Pass1cSiteInfo {
            base_bk: rec.base_building_key(),
            is_indep_anc: false,
            state: [0, 0],
        });
        entry.is_indep_anc |= is_anc;
        entry.state = entry.state.max(rec.state);
    }
    site_map
}

fn accumulate_pass1c_for_npi(
    npi_stage: &mut [StageRec],
    npi_payer: &mut [PayerRec],
    compat_interner: &CompatSigInterner,
    calib: &CalibrationState,
    defaults: (SourceReliability, SourceReliability),
    acc: &mut Pass1cShardAcc,
) {
    resolve_npi_sites(npi_stage, npi_payer, compat_interner);
    let site_info = collect_pass1c_site_info(npi_stage);
    if site_info.is_empty() {
        return;
    }
    let (f_by_pid, m_by_pid) = dedup_npi_payers_fhir_over_mrf(npi_payer);
    let mut site_payers: HashMap<u64, Vec<(u8, u16, u16, SourceReliability)>> = HashMap::new();
    for (ch, by_pid, def_rel) in [(b'f', &f_by_pid, defaults.0), (b'm', &m_by_pid, defaults.1)] {
        for (&pid, bhs) in by_pid {
            let rel = if ch == b'f' {
                calib.em.fhir.get(&pid).copied().unwrap_or(def_rel)
            } else {
                calib.em.mrf.get(&pid).copied().unwrap_or(def_rel)
            };
            let fam = calib.family_of.get(&pid).copied().unwrap_or(pid);
            for &bh in bhs {
                if site_info.contains_key(&bh) {
                    site_payers.entry(bh).or_default().push((ch, pid, fam, rel));
                }
            }
        }
    }
    for payers in site_payers.values() {
        let mut inf_fams: Vec<u16> = Vec::new();
        for &(_, _, fam, rel) in payers {
            if is_informative_source(rel) && !inf_fams.contains(&fam) {
                inf_fams.push(fam);
            }
        }
        for &(ch, pid, fam, _) in payers {
            let n_other = inf_fams.iter().filter(|&&f| f != fam).count() as u64;
            let entry = acc.src_other.entry((ch, pid)).or_insert((0, 0));
            entry.0 += n_other;
            entry.1 += 1;
        }
    }
    accumulate_route_b_for_npi(&site_info, &site_payers, acc);
}

struct RouteBBaseAgg {
    is_indep_anc: bool,
    state: [u8; 2],
    present_fams: Vec<u16>,
    qual_fams: Vec<u16>,
}

fn build_route_b_base_map<'a>(
    site_info: &HashMap<u64, Pass1cSiteInfo<'a>>,
    site_payers: &HashMap<u64, Vec<(u8, u16, u16, SourceReliability)>>,
) -> HashMap<&'a str, RouteBBaseAgg> {
    let mut by_base: HashMap<&'a str, RouteBBaseAgg> = HashMap::new();
    for (&bh, info) in site_info {
        if info.base_bk.is_empty() || info.base_bk.starts_with("uuid:") {
            continue;
        }
        let b_entry = by_base.entry(info.base_bk).or_insert(RouteBBaseAgg {
            is_indep_anc: false,
            state: [0, 0],
            present_fams: Vec::new(),
            qual_fams: Vec::new(),
        });
        b_entry.is_indep_anc |= info.is_indep_anc;
        b_entry.state = b_entry.state.max(info.state);
        if let Some(payers) = site_payers.get(&bh) {
            for &(_, _, fam, rel) in payers {
                if !is_informative_source(rel) {
                    continue;
                }
                if !b_entry.present_fams.contains(&fam) {
                    b_entry.present_fams.push(fam);
                }
                if rel.n_npis > 0
                    && rel.p >= ROUTE_B_MIN_SENSITIVITY_P
                    && !b_entry.qual_fams.contains(&fam)
                {
                    b_entry.qual_fams.push(fam);
                }
            }
        }
    }
    by_base
}

fn accumulate_route_b_for_npi(
    site_info: &HashMap<u64, Pass1cSiteInfo<'_>>,
    site_payers: &HashMap<u64, Vec<(u8, u16, u16, SourceReliability)>>,
    acc: &mut Pass1cShardAcc,
) {
    let by_base = build_route_b_base_map(site_info, site_payers);
    let mut qual_f_states: HashSet<(u16, [u8; 2])> = HashSet::new();
    let mut anc_by_state: HashMap<[u8; 2], Vec<&str>> = HashMap::new();
    for (base_bk, b_agg) in by_base {
        if b_agg.is_indep_anc {
            anc_by_state.entry(b_agg.state).or_default().push(base_bk);
        }
        for fam in b_agg.qual_fams {
            let n_other = b_agg.present_fams.len().saturating_sub(1) as u64;
            let entry = acc.bldg_accs.entry((base_bk.to_owned(), fam)).or_default();
            entry.n_family_npis = entry.n_family_npis.saturating_add(1);
            entry.n_solo_npis = entry.n_solo_npis.saturating_add(u32::from(n_other == 0));
            entry.sum_other_families = entry.sum_other_families.saturating_add(n_other);
            entry.n_anchored = entry
                .n_anchored
                .saturating_add(u32::from(b_agg.is_indep_anc));
            if b_agg.state != [0, 0] {
                *entry.state_counts.entry(b_agg.state).or_insert(0) += 1;
            }
            qual_f_states.insert((fam, b_agg.state));
        }
    }
    for (fam, st) in qual_f_states {
        *acc.u_fs.entry((fam, st)).or_insert(0) += 1;
        if let Some(anc_bks) = anc_by_state.get(&st) {
            for &anc_bk in anc_bks {
                *acc.a_pool.entry((anc_bk.to_owned(), fam, st)).or_insert(0) += 1;
            }
        }
    }
}

fn merge_pass1c_shards(shard_accs: Vec<Pass1cShardAcc>) -> Pass1cShardAcc {
    let mut merged = Pass1cShardAcc::default();
    for shard_acc in shard_accs {
        for (sk, (so, oc)) in shard_acc.src_other {
            let entry = merged.src_other.entry(sk).or_insert((0, 0));
            entry.0 += so;
            entry.1 += oc;
        }
        for (bk_fam, b_acc) in shard_acc.bldg_accs {
            merged
                .bldg_accs
                .entry(bk_fam)
                .or_default()
                .merge_from(b_acc);
        }
        for (key, cnt) in shard_acc.a_pool {
            *merged.a_pool.entry(key).or_insert(0) += cnt;
        }
        for (key, cnt) in shard_acc.u_fs {
            *merged.u_fs.entry(key).or_insert(0) += cnt;
        }
    }
    merged
}

pub(super) fn run_v14_exclusivity_and_route_b_pass(
    args: &Args,
    parent_remap: &[u16],
    compat_interner: &CompatSigInterner,
    parent_names: &[String],
    defaults: (SourceReliability, SourceReliability),
    calib: &mut CalibrationState,
) -> io::Result<()> {
    let shard_accs: Result<Vec<Pass1cShardAcc>, io::Error> = (0..args.shards)
        .into_par_iter()
        .map(|sh| {
            let mut srows = read_stage_shard(&shard_path(&args.work_dir, "stage", sh))?;
            let mut prows = read_payer_shard(&shard_path(&args.work_dir, "payer", sh))?;
            if srows.is_empty() || prows.is_empty() {
                return Ok(Pass1cShardAcc::default());
            }
            remap_payer_shard(
                &mut prows,
                parent_remap,
                &calib.clone_map_f,
                &calib.clone_map_m,
            );
            sort_stage_and_payer_for_npi(&mut srows, &mut prows);
            let mut acc = Pass1cShardAcc::default();
            for_each_shard_npi_with_payers(&mut srows, &mut prows, |npi_stage, npi_payer| {
                accumulate_pass1c_for_npi(
                    npi_stage,
                    npi_payer,
                    compat_interner,
                    calib,
                    defaults,
                    &mut acc,
                );
            });
            Ok(acc)
        })
        .collect();
    let merged = merge_pass1c_shards(shard_accs?);
    for (sk, (sum_other, obs_cnt)) in merged.src_other {
        if obs_cnt > 0 {
            let avg = quantize_f32_for_storage((sum_other as f64) / (obs_cnt as f64));
            calib.source_avg_other_map.insert(sk, avg);
        }
    }
    let (captive_out, captive_lookup) =
        finalize_captive_buildings(merged.bldg_accs, &merged.a_pool, &merged.u_fs, parent_names);
    calib.captive_buildings_out = captive_out;
    calib.captive_lookup = captive_lookup;
    Ok(())
}
