// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Reference TSV loaders, office alias maps, site-compatibility resolution, and suite conflict setup.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::Path;

use xxhash_rust::xxh3::{xxh3_64, Xxh3};

use ptg2_scanner::address_corroboration::{
    alias_normalize_compat_sig, normalize_building_key_and_compat_with_line2,
    normalize_payer_parent_key, parse_subpremise_parts,
};
use ptg2_scanner::address_corroboration_v8::SampleAnchorMeta;
use ptg2_scanner::address_corroboration_v9_suite::{
    evaluate_site_suite_conflicts, filter_exact_positive_parents, resolve_base_building_group,
    CompatSigInterner, SiteOfficeSupport, SuiteConflictDecision,
};

use super::cli_and_cutoffs::{Args, FLAG_IS_MAIL};
use super::shard_records::{pg_field_fast, pg_unescape, ParentInterner, PayerRec, StageRec};

pub(super) type LoadedFhirSources = (HashMap<String, (u16, bool)>, HashSet<String>);

/// Load `fhir_sources.tsv`: `source_id \t org_name \t api_base \t published_at \t corroboration_eligible [\t is_first_party_operator]`
/// Keeps only the latest `published_at` source per normalized non-empty `api_base` so stale
/// duplicate endpoint rows (e.g. an archived duplicate `source_id`) are ignored.
pub(super) fn load_fhir_sources(
    path: &Path,
    interner: &mut ParentInterner,
) -> io::Result<LoadedFhirSources> {
    struct RawSrc {
        source_id: String,
        org_name: String,
        api_base: String,
        published_at: String,
        eligible: bool,
        is_first_party_operator: bool,
    }
    let mut rows = Vec::new();
    let f = BufReader::new(File::open(path)?);
    for line_res in f.lines() {
        let line = line_res?;
        if line.is_empty() {
            continue;
        }
        let cols: Vec<&str> = line.split('\t').collect();
        if cols.is_empty() {
            continue;
        }
        let source_id = pg_unescape(cols[0]).unwrap_or_default();
        if source_id.is_empty() {
            continue;
        }
        let org_name = cols.get(1).and_then(|v| pg_unescape(v)).unwrap_or_default();
        let api_base = cols.get(2).and_then(|v| pg_unescape(v)).unwrap_or_default();
        let published_at = cols.get(3).and_then(|v| pg_unescape(v)).unwrap_or_default();
        let eligible = cols
            .get(4)
            .and_then(|v| pg_field_fast(v))
            .map(|v| !matches!(v, "f" | "false" | "FALSE" | "0"))
            .unwrap_or(true);
        let is_first_party_operator = cols
            .get(5)
            .and_then(|v| pg_field_fast(v))
            .is_some_and(|v| matches!(v, "t" | "true" | "TRUE" | "1"));
        rows.push(RawSrc {
            source_id,
            org_name,
            api_base,
            published_at,
            eligible,
            is_first_party_operator,
        });
    }

    // Track max published_at per normalized non-empty api_base among eligible sources.
    let mut best_pub: HashMap<String, String> = HashMap::new();
    for r in &rows {
        if !r.eligible {
            continue;
        }
        let norm_api = r.api_base.trim().trim_end_matches('/').to_ascii_lowercase();
        if norm_api.is_empty() || r.published_at.is_empty() {
            continue;
        }
        let cur = best_pub.entry(norm_api).or_default();
        if r.published_at > *cur {
            *cur = r.published_at.clone();
        }
    }

    let mut active_map = HashMap::new();
    let mut dropped_ids = HashSet::new();
    for r in rows {
        if !r.eligible {
            dropped_ids.insert(r.source_id);
            continue;
        }
        let norm_api = r.api_base.trim().trim_end_matches('/').to_ascii_lowercase();
        if !norm_api.is_empty()
            && !r.published_at.is_empty()
            && let Some(max_p) = best_pub.get(&norm_api)
            && r.published_at < *max_p
        {
            dropped_ids.insert(r.source_id);
            continue;
        }
        let parent = normalize_payer_parent_key(
            if r.org_name.trim().is_empty() {
                Some(&r.source_id)
            } else {
                Some(&r.org_name)
            },
            Some(&r.api_base),
            None,
        );
        let pid = interner.intern(parent)?;
        active_map.insert(r.source_id, (pid, r.is_first_party_operator));
    }
    Ok((active_map, dropped_ids))
}

/// Load `issuer_parents.tsv`: `hios_issuer_id \t company_name \t group_name`
pub(super) fn load_issuer_parents(path: &Path) -> io::Result<HashMap<String, (String, String)>> {
    let mut map = HashMap::new();
    let f = BufReader::new(File::open(path)?);
    for line_res in f.lines() {
        let line = line_res?;
        if line.is_empty() {
            continue;
        }
        let cols: Vec<&str> = line.split('\t').collect();
        if let Some(hios) = cols.first().and_then(|v| pg_unescape(v)) {
            let company = cols.get(1).and_then(|v| pg_unescape(v)).unwrap_or_default();
            let group = cols.get(2).and_then(|v| pg_unescape(v)).unwrap_or_default();
            map.insert(hios, (company, group));
        }
    }
    Ok(map)
}

pub(super) type HospitalBuildingIndex = (HashMap<u64, Vec<String>>, HashSet<u64>);

/// Load `hospitals.tsv`: `address_line_1 \t zip_code` or `address_line_1 \t address_line_2 \t zip_code`
pub(super) fn load_hospitals(path: &Path) -> io::Result<HospitalBuildingIndex> {
    let mut by_hash: HashMap<u64, Vec<String>> = HashMap::new();
    let mut hashes = HashSet::new();
    let f = BufReader::new(File::open(path)?);
    for line_res in f.lines() {
        let line = line_res?;
        let mut it = line.split('\t');
        let line1 = it.next().and_then(pg_unescape);
        let col2 = it.next().and_then(pg_unescape);
        let (line2, zip) = match it.next() {
            Some(col3) => (col2, pg_unescape(col3)),
            None => (None, col2),
        };
        if let (Some(bk), compat_sig) = normalize_building_key_and_compat_with_line2(
            line1.as_deref(),
            line2.as_deref(),
            zip.as_deref(),
            None,
        ) {
            let h = xxh3_64(bk.as_bytes());
            hashes.insert(h);
            let entry = by_hash.entry(h).or_default();
            if !entry.contains(&compat_sig) {
                entry.push(compat_sig);
            }
        }
    }
    Ok((by_hash, hashes))
}

#[derive(Default)]
pub(super) struct OfficeAliases {
    by_npi: HashMap<u64, HashMap<String, String>>,
    pub hospital_sigs: HashMap<(u64, u64), Vec<String>>,
}

impl OfficeAliases {
    pub(super) fn load(path: &Path, hospital_sigs: &HashMap<u64, Vec<String>>) -> io::Result<Self> {
        let mut aliases = Self::default();
        for row in BufReader::new(File::open(path)?).lines() {
            let row = row?;
            let mut columns = row.split('\t');
            let npi = columns.next().and_then(|value| value.parse::<u64>().ok());
            let legacy = columns.next().and_then(pg_unescape);
            let representative = columns.next().and_then(pg_unescape);
            let (Some(npi), Some(legacy), Some(representative)) = (npi, legacy, representative)
            else {
                return Err(io::Error::other("invalid office alias fields"));
            };
            if columns.next().is_some() || legacy <= representative {
                return Err(io::Error::other("invalid office alias representative"));
            }
            if let Some(legacy_sigs) = hospital_sigs.get(&xxh3_64(legacy.as_bytes())) {
                let rep_hash = xxh3_64(representative.as_bytes());
                let entry = aliases.hospital_sigs.entry((npi, rep_hash)).or_default();
                for hsig in legacy_sigs {
                    let norm_sig = alias_normalize_compat_sig(hsig, &legacy, &representative);
                    if !entry.contains(&norm_sig) {
                        entry.push(norm_sig);
                    }
                }
            }
            if aliases
                .by_npi
                .entry(npi)
                .or_default()
                .insert(legacy, representative)
                .is_some()
            {
                return Err(io::Error::other("duplicate office alias"));
            }
        }
        Ok(aliases)
    }

    pub(super) fn key<'a>(&'a self, npi: u64, legacy: &'a str) -> &'a str {
        self.by_npi
            .get(&npi)
            .and_then(|aliases| aliases.get(legacy))
            .map(String::as_str)
            .unwrap_or(legacy)
    }
}

pub(super) struct ReferenceInputs {
    pub fhir_src_map: HashMap<String, (u16, bool)>,
    pub dropped_fhir_sources: HashSet<String>,
    pub issuer_parents: HashMap<String, (String, String)>,
    pub hospital_sigs: HashMap<u64, Vec<String>>,
    pub aliases: OfficeAliases,
}

pub(super) fn load_reference_inputs(
    args: &Args,
    interner: &mut ParentInterner,
) -> io::Result<ReferenceInputs> {
    let (fhir_src_map, dropped_fhir_sources) = if let Some(ref p) = args.fhir_sources {
        load_fhir_sources(p, interner)?
    } else {
        (HashMap::new(), HashSet::new())
    };
    let issuer_parents = if let Some(ref p) = args.issuer_parents {
        load_issuer_parents(p)?
    } else {
        HashMap::new()
    };
    let (hospital_sigs, _hospital_hashes) = if let Some(ref p) = args.hospitals {
        load_hospitals(p)?
    } else {
        (HashMap::new(), HashSet::new())
    };
    let aliases = match &args.office_aliases {
        Some(path) => OfficeAliases::load(path, &hospital_sigs)?,
        None => OfficeAliases::default(),
    };
    Ok(ReferenceInputs {
        fhir_src_map,
        dropped_fhir_sources,
        issuer_parents,
        hospital_sigs,
        aliases,
    })
}

pub(super) fn hash_mrf_raw_key(issuer_id: &str, issuer_name: &str, source_url: &str) -> u64 {
    let mut hasher = Xxh3::new();
    hasher.update(issuer_id.as_bytes());
    hasher.update(&[0x1f]);
    hasher.update(issuer_name.as_bytes());
    hasher.update(&[0x1f]);
    hasher.update(source_url.as_bytes());
    hasher.digest()
}

pub(super) type ResolvedSampleData = (
    HashMap<u64, HashMap<u64, SampleAnchorMeta>>,
    Vec<(u64, u64, u16)>,
    Vec<(u64, u64, u16)>,
);

pub(super) fn resolve_sample_sites(
    sample_stage_raw: HashMap<u64, Vec<(u64, u32, SampleAnchorMeta)>>,
    sample_fhir_raw: HashMap<u64, Vec<(u64, u32, u16)>>,
    sample_mrf_raw: HashMap<u64, Vec<(u64, u32, u16)>>,
    sample_bldg_keys: &HashMap<u64, String>,
    compat_interner: &CompatSigInterner,
) -> ResolvedSampleData {
    let mut npis: Vec<u64> = Vec::with_capacity(
        sample_stage_raw
            .len()
            .max(sample_fhir_raw.len())
            .max(sample_mrf_raw.len()),
    );
    npis.extend(sample_stage_raw.keys().copied());
    npis.extend(sample_fhir_raw.keys().copied());
    npis.extend(sample_mrf_raw.keys().copied());
    npis.sort_unstable();
    npis.dedup();

    let mut sample_anchors: HashMap<u64, HashMap<u64, SampleAnchorMeta>> =
        HashMap::with_capacity(sample_stage_raw.len());
    let mut sample_fhir: Vec<(u64, u64, u16)> = Vec::new();
    let mut sample_mrf: Vec<(u64, u64, u16)> = Vec::new();
    let mut sigs_by_base: HashMap<u64, Vec<u32>> = HashMap::new();
    let mut split_hash_map: HashMap<(u64, u32), u64> = HashMap::new();

    for npi in npis {
        sigs_by_base.clear();
        split_hash_map.clear();
        let stage_rows = sample_stage_raw.get(&npi);
        let fhir_rows = sample_fhir_raw.get(&npi);
        let mrf_rows = sample_mrf_raw.get(&npi);

        if let Some(rows) = stage_rows {
            for &(base_bh, sig_id, _) in rows {
                sigs_by_base.entry(base_bh).or_default().push(sig_id);
            }
        }
        if let Some(rows) = fhir_rows {
            for &(base_bh, sig_id, _) in rows {
                sigs_by_base.entry(base_bh).or_default().push(sig_id);
            }
        }
        if let Some(rows) = mrf_rows {
            for &(base_bh, sig_id, _) in rows {
                sigs_by_base.entry(base_bh).or_default().push(sig_id);
            }
        }

        for (&base_bh, sig_ids) in &sigs_by_base {
            let fallback_key;
            let base_bk = if let Some(k) = sample_bldg_keys.get(&base_bh) {
                k.as_str()
            } else {
                fallback_key = format!("p:{base_bh:016x}");
                fallback_key.as_str()
            };
            if let Some(by_sig) = resolve_base_building_group(base_bk, sig_ids, compat_interner) {
                for (sig_id, resolved) in by_sig {
                    split_hash_map.insert((base_bh, sig_id), resolved.site_hash);
                }
            }
        }

        if let Some(rows) = stage_rows {
            let npi_map = sample_anchors.entry(npi).or_default();
            for &(base_bh, sig_id, meta) in rows {
                let site_bh = split_hash_map
                    .get(&(base_bh, sig_id))
                    .copied()
                    .unwrap_or(base_bh);
                let entry = npi_map.entry(site_bh).or_default();
                entry.has_doc |= meta.has_doc;
                entry.has_pri |= meta.has_pri;
                entry.has_pecos |= meta.has_pecos;
                entry.is_org |= meta.is_org;
                entry.state = entry.state.max(meta.state);
            }
        }
        if let Some(rows) = fhir_rows {
            for &(base_bh, sig_id, pid) in rows {
                let site_bh = split_hash_map
                    .get(&(base_bh, sig_id))
                    .copied()
                    .unwrap_or(base_bh);
                sample_fhir.push((npi, site_bh, pid));
            }
        }
        if let Some(rows) = mrf_rows {
            for &(base_bh, sig_id, pid) in rows {
                let site_bh = split_hash_map
                    .get(&(base_bh, sig_id))
                    .copied()
                    .unwrap_or(base_bh);
                sample_mrf.push((npi, site_bh, pid));
            }
        }
    }

    (sample_anchors, sample_fhir, sample_mrf)
}

pub(super) fn resolve_npi_sites(
    npi_stage: &mut [StageRec],
    npi_payer: &mut [PayerRec],
    compat_interner: &CompatSigInterner,
) {
    let mut sigs_by_base: HashMap<u64, Vec<u32>> = HashMap::new();
    let mut stage_base_keys: HashMap<u64, String> = HashMap::new();
    for r in npi_stage.iter() {
        if (r.flags & FLAG_IS_MAIL) != 0 {
            continue;
        }
        sigs_by_base
            .entry(r.base_bldg_hash)
            .or_default()
            .push(r.compat_sig_id);
        stage_base_keys
            .entry(r.base_bldg_hash)
            .or_insert_with(|| r.building_key.clone());
    }
    for p in npi_payer.iter() {
        sigs_by_base
            .entry(p.base_bldg_hash)
            .or_default()
            .push(p.compat_sig_id);
    }

    let mut resolved_groups = HashMap::new();
    for (base_bh, sig_ids) in &sigs_by_base {
        let placeholder_key;
        let base_bk = if let Some(k) = stage_base_keys.get(base_bh) {
            k.as_str()
        } else {
            placeholder_key = format!("p:{base_bh:016x}");
            placeholder_key.as_str()
        };
        if let Some(by_sig) = resolve_base_building_group(base_bk, sig_ids, compat_interner) {
            resolved_groups.insert(*base_bh, by_sig);
        }
    }
    if resolved_groups.is_empty() {
        return;
    }

    for r in npi_stage.iter_mut() {
        if (r.flags & FLAG_IS_MAIL) != 0 {
            continue;
        }
        if let Some(by_sig) = resolved_groups.get(&r.base_bldg_hash)
            && let Some(resolved) = by_sig.get(&r.compat_sig_id)
        {
            r.bldg_hash = resolved.site_hash;
            if r.base_building_key.is_none() && r.building_key != resolved.site_key {
                r.base_building_key = Some(std::mem::replace(
                    &mut r.building_key,
                    resolved.site_key.clone(),
                ));
            } else {
                r.building_key = resolved.site_key.clone();
            }
            r.resolved_sig = resolved.resolved_sig.clone();
        }
    }
    for p in npi_payer.iter_mut() {
        if let Some(by_sig) = resolved_groups.get(&p.base_bldg_hash)
            && let Some(resolved) = by_sig.get(&p.compat_sig_id)
        {
            p.bldg_hash = resolved.site_hash;
        }
    }
}

pub(super) fn build_site_suite_decisions(
    site_rows: &[StageRec],
    site_bh: u64,
    confirmed_offices: &HashSet<(u64, [u8; 16])>,
    exact_office_payers: &HashMap<(u64, [u8; 16]), HashSet<u16>>,
    site_positive_parents: &HashSet<u16>,
) -> HashMap<[u8; 16], SuiteConflictDecision> {
    if site_rows.len() < 2 {
        return HashMap::new();
    }
    let mut office_idx_by_key: HashMap<[u8; 16], usize> = HashMap::new();
    let mut offices: Vec<SiteOfficeSupport> = Vec::new();
    for r in site_rows {
        if (r.flags & FLAG_IS_MAIL) != 0 {
            continue;
        }
        let Some(ok) = r.office_key else {
            continue;
        };
        let subpremise = parse_subpremise_parts(&r.unit_norm);
        if let Some(&existing_idx) = office_idx_by_key.get(&ok) {
            ptg2_scanner::address_corroboration_sites::merge_subpremise_parts(
                &mut offices[existing_idx].subpremise,
                &subpremise,
            );
            continue;
        }
        office_idx_by_key.insert(ok, offices.len());
        offices.push(SiteOfficeSupport {
            office_key: ok,
            subpremise,
            has_exact_anchor: confirmed_offices.contains(&(site_bh, ok)),
            exact_positive_parents: filter_exact_positive_parents(
                exact_office_payers.get(&(site_bh, ok)),
                site_positive_parents,
            ),
        });
    }
    evaluate_site_suite_conflicts(&offices)
}

pub(super) fn merge_sample_bldg_keys(dst: &mut HashMap<u64, String>, src: HashMap<u64, String>) {
    for (bh, bk) in src {
        match dst.entry(bh) {
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert(bk);
            }
            std::collections::hash_map::Entry::Occupied(mut o) => {
                if bk < *o.get() {
                    *o.get_mut() = bk;
                }
            }
        }
    }
}
