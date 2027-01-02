// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Pinned calibration input validation, output path-aliasing guards, and building metadata.

use std::collections::{HashMap, HashSet};
use std::env;
use std::fs::{self, File};
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};

use serde::Deserialize;

use ptg2_scanner::address_corroboration::SCORING_VERSION;

use super::cli_and_cutoffs::Args;
use super::shard_records::shard_path;

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum CoveredStatesField {
    PgText(String),
    List(Vec<Option<String>>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PinnedStatEntryRaw {
    pub channel: String,
    pub parent_key: String,
    #[serde(default)]
    pub n_npis: Option<i64>,
    #[serde(default)]
    pub llr_pos: Option<f64>,
    #[serde(default)]
    pub llr_neg: Option<f64>,
    #[serde(default, alias = "p")]
    pub sensitivity_p: Option<f64>,
    #[serde(default, alias = "q")]
    pub false_positive_q: Option<f64>,
    pub scoring_version: Option<i64>,
    #[serde(default)]
    pub canonical_parent_key: Option<String>,
    #[serde(default)]
    pub covered_states: Option<CoveredStatesField>,
    pub high_rho_peers: Option<serde_json::Value>,
    #[serde(default)]
    pub source_avg_other_families: Option<f64>,
}

pub(super) struct ValidatedPinnedStat {
    pub channel: u8,
    pub parent_key: String,
    pub n_npis: u64,
    pub llr_pos: Option<f32>,
    pub llr_neg: Option<f32>,
    pub sensitivity_p: Option<f32>,
    pub false_positive_q: Option<f32>,
    pub canonical_parent_key: Option<String>,
    pub covered_states: Vec<[u8; 2]>,
    pub family_key: String,
    pub source_avg_other_families: Option<f32>,
}

fn parse_valid_state_code(raw: &str) -> io::Result<[u8; 2]> {
    let bytes = raw.as_bytes();
    if bytes.len() == 2 && bytes[0].is_ascii_uppercase() && bytes[1].is_ascii_uppercase() {
        Ok([bytes[0], bytes[1]])
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid covered_states element in --stats-in: {raw:?}"),
        ))
    }
}

fn parse_pg_array_states(raw: &str) -> io::Result<Vec<[u8; 2]>> {
    let Some(inner) = raw.strip_prefix('{').and_then(|s| s.strip_suffix('}')) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("malformed PostgreSQL covered_states array literal: {raw:?}"),
        ));
    };
    if inner.is_empty() {
        return Ok(Vec::new());
    }
    let mut states = Vec::new();
    for part in inner.split(',') {
        let token = if part.len() >= 2 && part.starts_with('"') && part.ends_with('"') {
            &part[1..part.len() - 1]
        } else {
            part
        };
        let code = parse_valid_state_code(token)?;
        if !states.contains(&code) {
            states.push(code);
        }
    }
    states.sort_unstable();
    Ok(states)
}

fn parse_covered_states_field(field: Option<CoveredStatesField>) -> io::Result<Vec<[u8; 2]>> {
    match field {
        None => Ok(Vec::new()),
        Some(CoveredStatesField::PgText(raw)) => parse_pg_array_states(&raw),
        Some(CoveredStatesField::List(items)) => {
            let mut states = Vec::with_capacity(items.len());
            for item in items {
                let raw = item.ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "NULL element in covered_states array in --stats-in",
                    )
                })?;
                let code = parse_valid_state_code(&raw)?;
                if !states.contains(&code) {
                    states.push(code);
                }
            }
            states.sort_unstable();
            Ok(states)
        }
    }
}

fn parse_finite_f32_bounded(
    val: Option<f64>,
    field: &str,
    parent: &str,
    min_val: Option<f64>,
    max_val: Option<f64>,
) -> io::Result<Option<f32>> {
    let Some(v) = val else {
        return Ok(None);
    };
    if !v.is_finite() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("non-finite {field} for {parent:?} in --stats-in"),
        ));
    }
    if min_val.is_some_and(|lo| v < lo) || max_val.is_some_and(|hi| v > hi) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("out-of-range {field} {v} for {parent:?} in --stats-in"),
        ));
    }
    let narrowed = v as f32;
    if !narrowed.is_finite() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("overflowing f32 {field} for {parent:?} in --stats-in"),
        ));
    }
    Ok(Some(narrowed))
}

fn same_existing_file(a: &Path, b: &Path) -> io::Result<bool> {
    if !(a.exists() && b.exists()) {
        return Ok(false);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let ma = fs::metadata(a)?;
        let mb = fs::metadata(b)?;
        Ok(ma.dev() == mb.dev() && ma.ino() == mb.ino())
    }
    #[cfg(not(unix))]
    {
        Ok(fs::canonicalize(a)? == fs::canonicalize(b)?)
    }
}

fn resolve_normalized_path(p: &Path) -> io::Result<PathBuf> {
    use std::path::Component;
    if p.exists() {
        return fs::canonicalize(p);
    }
    let mut cur = if p.is_absolute() {
        PathBuf::new()
    } else {
        fs::canonicalize(env::current_dir()?)?
    };
    for comp in p.components() {
        match comp {
            Component::Prefix(prefix) => cur.push(prefix.as_os_str()),
            Component::RootDir => cur.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if cur.exists() {
                    cur = fs::canonicalize(&cur)?;
                }
                cur.pop();
            }
            Component::Normal(seg) => {
                cur.push(seg);
                if cur.exists() {
                    cur = fs::canonicalize(&cur)?;
                }
            }
        }
    }
    Ok(cur)
}

fn paths_alias_same_target(a: &Path, b: &Path) -> io::Result<bool> {
    if a == b || same_existing_file(a, b)? {
        return Ok(true);
    }
    let ra = resolve_normalized_path(a)?;
    let rb = resolve_normalized_path(b)?;
    Ok(ra == rb || same_existing_file(&ra, &rb)?)
}

fn ensure_outputs_do_not_alias_input(
    args: &Args,
    input_flag: &'static str,
    input_path: &Path,
) -> io::Result<()> {
    let mut candidates: Vec<(&'static str, PathBuf)> = Vec::new();
    if let Some(ref p) = args.stats_out {
        candidates.push(("--stats-out", p.clone()));
    }
    if let Some(ref p) = args.scores_out {
        candidates.push(("--scores-out", p.clone()));
    }
    if let Some(ref p) = args.credits_out {
        candidates.push(("--credits-out", p.clone()));
    }
    if let Some(ref dir) = args.scores_shards_dir {
        candidates.push(("--scores-shards-dir", dir.clone()));
        for sh in 0..args.shards {
            candidates.push((
                "--scores-shards-dir",
                dir.join(format!("scores_{sh:03}.tsv")),
            ));
        }
    }
    candidates.push(("--work-dir", args.work_dir.clone()));
    for sh in 0..args.shards {
        for prefix in ["stage", "payer", "tax"] {
            candidates.push(("--work-dir", shard_path(&args.work_dir, prefix, sh)));
        }
    }
    for (flag, out_path) in candidates {
        if paths_alias_same_target(input_path, &out_path)? {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{flag} ({}) must not alias {input_flag} ({})",
                    out_path.display(),
                    input_path.display()
                ),
            ));
        }
    }
    Ok(())
}

pub(super) fn ensure_outputs_do_not_alias_stats_in(args: &Args) -> io::Result<()> {
    if let Some(ref stats_in) = args.stats_in {
        ensure_outputs_do_not_alias_input(args, "--stats-in", stats_in)?;
    }
    if let Some(ref captive_in) = args.captive_buildings_in {
        ensure_outputs_do_not_alias_input(args, "--captive-buildings-in", captive_in)?;
    }
    Ok(())
}

pub(super) fn validate_pinned_stats_raw(
    raw_entries: Vec<PinnedStatEntryRaw>,
) -> io::Result<Vec<ValidatedPinnedStat>> {
    let mut validated = Vec::with_capacity(raw_entries.len());
    let mut seen: HashSet<(u8, String)> = HashSet::with_capacity(raw_entries.len());
    let mut root_keys: HashSet<(u8, String)> = HashSet::new();
    let mut root_family_by_parent: HashMap<String, String> = HashMap::new();

    for entry in raw_entries {
        let ch = match entry.channel.as_str() {
            "f" => b'f',
            "m" => b'm',
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid channel {other:?} in --stats-in"),
                ));
            }
        };
        if entry.parent_key.trim().is_empty() || entry.parent_key.chars().count() > 128 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid parent_key {:?} in --stats-in", entry.parent_key),
            ));
        }
        if !seen.insert((ch, entry.parent_key.clone())) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "duplicate ({}, {:?}) entry in --stats-in",
                    char::from(ch),
                    entry.parent_key
                ),
            ));
        }
        if entry.scoring_version != Some(i64::from(SCORING_VERSION)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "invalid scoring_version {:?} for {:?} in --stats-in (expected {})",
                    entry.scoring_version, entry.parent_key, SCORING_VERSION
                ),
            ));
        }
        let family_key = entry
            .high_rho_peers
            .as_ref()
            .and_then(|v| v.as_object())
            .and_then(|obj| obj.get("_family"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty() && s.chars().count() <= 128)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "missing, blank, or over-length high_rho_peers._family for {:?} in --stats-in",
                        entry.parent_key
                    ),
                )
            })?
            .to_owned();
        let is_root = entry.canonical_parent_key.is_none();
        let n_npis_raw = match entry.n_npis {
            Some(v) => v,
            None if is_root => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "missing n_npis for root {:?} in --stats-in",
                        entry.parent_key
                    ),
                ));
            }
            None => 0,
        };
        if n_npis_raw < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "negative n_npis {n_npis_raw} for {:?} in --stats-in",
                    entry.parent_key
                ),
            ));
        }
        let llr_pos =
            parse_finite_f32_bounded(entry.llr_pos, "llr_pos", &entry.parent_key, Some(0.0), None)?;
        if is_root && llr_pos.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "missing llr_pos for root {:?} in --stats-in",
                    entry.parent_key
                ),
            ));
        }
        let llr_neg =
            parse_finite_f32_bounded(entry.llr_neg, "llr_neg", &entry.parent_key, None, Some(0.0))?;
        if is_root && llr_neg.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "missing llr_neg for root {:?} in --stats-in",
                    entry.parent_key
                ),
            ));
        }
        let sensitivity_p = parse_finite_f32_bounded(
            entry.sensitivity_p,
            "sensitivity_p",
            &entry.parent_key,
            Some(0.0),
            Some(1.0),
        )?;
        let false_positive_q = parse_finite_f32_bounded(
            entry.false_positive_q,
            "false_positive_q",
            &entry.parent_key,
            Some(0.0),
            Some(1.0),
        )?;
        if let Some(ref canon) = entry.canonical_parent_key {
            if canon.trim().is_empty() || canon.chars().count() > 128 || canon == &entry.parent_key
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "invalid canonical_parent_key {canon:?} for {:?} in --stats-in",
                        entry.parent_key
                    ),
                ));
            }
        } else {
            root_keys.insert((ch, entry.parent_key.clone()));
            if let Some(existing_fam) = root_family_by_parent.get(&entry.parent_key) {
                if existing_fam != &family_key {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "cross-channel _family disagreement for {:?}: {:?} vs {:?}",
                            entry.parent_key, existing_fam, family_key
                        ),
                    ));
                }
            } else {
                root_family_by_parent.insert(entry.parent_key.clone(), family_key.clone());
            }
        }
        let covered_states = parse_covered_states_field(entry.covered_states)?;
        let source_avg_other_families = parse_finite_f32_bounded(
            entry.source_avg_other_families,
            "source_avg_other_families",
            &entry.parent_key,
            Some(0.0),
            None,
        )?;
        validated.push(ValidatedPinnedStat {
            channel: ch,
            parent_key: entry.parent_key,
            n_npis: n_npis_raw as u64,
            llr_pos,
            llr_neg,
            sensitivity_p,
            false_positive_q,
            canonical_parent_key: entry.canonical_parent_key,
            covered_states,
            family_key,
            source_avg_other_families,
        });
    }

    for entry in &validated {
        if let Some(ref canon) = entry.canonical_parent_key
            && !root_keys.contains(&(entry.channel, canon.clone()))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "clone target ({}, {:?}) for {:?} is missing or not a root row in --stats-in",
                    char::from(entry.channel),
                    canon,
                    entry.parent_key
                ),
            ));
        }
    }
    Ok(validated)
}

pub(super) fn load_pinned_stats(path: &Path) -> io::Result<Vec<ValidatedPinnedStat>> {
    let f = BufReader::new(File::open(path)?);
    let raw_entries: Vec<PinnedStatEntryRaw> = serde_json::from_reader(f).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("failed to parse --stats-in {}: {err}", path.display()),
        )
    })?;
    validate_pinned_stats_raw(raw_entries)
}

pub(super) struct BldgMeta<'a> {
    pub bh: u64,
    pub bk: &'a str,
    pub base_bk: &'a str,
    pub stage_start: usize,
    pub stage_end: usize,
    pub has_doc: bool,
    pub has_pecos: bool,
    pub has_pri: bool,
    pub has_recent_pri: bool,
    pub has_street_row: bool,
    pub state: [u8; 2],
    pub geo: Option<(f64, f64)>,
}
