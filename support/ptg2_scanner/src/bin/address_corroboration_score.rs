//! Bounded-memory, Rayon-parallel streaming address corroboration scorer.
//!
//! Consumes PostgreSQL `COPY TO STDOUT` TSV exports (or named FIFOs), radix-shards
//! rows by `npi % shards` into compact binary temp files, runs unsupervised clone
//! clustering, complete-linkage echo-family clustering, and 10-iteration GLS-tempered
//! Dawid-Skene EM on a deterministic NPI sample (`npi % sample_mod == 0`), and writes
//! PostgreSQL `COPY FROM STDIN` TSV files for unified address scores. Optional
//! `--credits-out` is a diagnostic export of V11 complete LOO debits (the zero-evidence
//! step is already folded into each debit, matching inline `_complete_debit: 1` JSONB).

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, RwLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::{xxh3_64, Xxh3};

use ptg2_scanner::address_canon::{parse_street_and_unit_norm, ADDRESS_CANON_RULESET_VERSION};
use ptg2_scanner::address_corroboration::{
    alias_normalize_compat_sig, build_complete_link_echo_families_with_stats,
    cluster_clone_sources, compat_signatures_compatible, finalize_row_score,
    fit_dawid_skene_em_v12, haversine_miles, is_mailbox_canonical, is_mailbox_lines,
    is_organization_subtype, normalize_building_key_and_compat_with_line2,
    normalize_payer_parent_key, parse_subpremise_parts, per_npi_fanout_credit,
    select_distance_anchors_v10, should_skip_regional_silence, street_office_key,
    subtract_calendar_months, DistanceAnchorCandidate, EmBuildingSample, EmModel, EmNpiSample,
    SourceReliability, ANCHOR_CORROBORATION_MIN_PAYERS, BELOW_DEFAULT_LOGIT,
    BUILDING_IDENTITY_VERSION, DEFAULT_EM_ITERS, ECHO_FAMILY_MIN_PAIRS,
    ECHO_FAMILY_MIN_SHARED_NPIS, HIGH_RHO_DIAGNOSTIC_MAX_PAIRS, SCORING_VERSION,
};
use ptg2_scanner::address_corroboration_parallel_io::{
    for_each_tsv_line, plan_tsv_chunks, LocalCompatSigCache, LocalShardBuffers, ShardFilePool,
};
use ptg2_scanner::address_corroboration_v10::{
    quantize_f32_for_storage, quantize_reliability_for_storage,
};
use ptg2_scanner::address_corroboration_v11::{
    evaluate_stale_doc_revocation_v13, evaluate_stale_primary_revocation_v11,
    is_informative_source, score_npi_v11, V11ActivePayer, V11BuildingInput, V11BuildingOutput,
    V11RevokeBuildingMeta, V11RevokeStalePrimaryInput, V13RevokeStaleDocInput,
    V13StaleDocBuildingMeta,
};
use ptg2_scanner::address_corroboration_v14::{
    compute_payer_captivity, detect_campus_anchors_v14, evaluate_stale_doc_revocation_v14,
    extend_anchor_geos_v14, merge_office_v13_v14, score_npi_v14, select_building_captivity,
    select_distance_anchors_v14, BuildingCaptivity, OfficeMergeInput, PayerCaptivityInput,
    V14ActivePayer, V14BuildingInput, V14BuildingOutput, V14CampusBuilding, V14RelocBuilding,
    V14RelocContext, V14RevokeStaleDocInput, V14StaleDocBuildingMeta, CAPTIVE_RELOC_MIN_ALPHA,
    ROUTE_B_MIN_SENSITIVITY_P, SMALL_SOURCE_MAX_NPIS,
};
use ptg2_scanner::address_corroboration_v14_calib::{
    compute_small_covered_states, finalize_captive_buildings, fit_small_sources_frozen_em,
    load_pinned_captive_buildings, CaptiveBldgAcc, CaptiveBuildingOut, SmallEmFitInput,
    ValidatedPinnedCaptive, SMALL_SOURCE_EM_MAX_ITERS,
};
use ptg2_scanner::address_corroboration_v8::{
    ceil_conservative_debit_6, compute_covered_states, format_covered_states,
    format_echo_family_meta, serialize_row_payer_logits_v14, serialize_row_payer_logits_with_flags,
    SampleAnchorMeta,
};
use ptg2_scanner::address_corroboration_v9_suite::{
    evaluate_site_suite_conflicts, filter_exact_positive_parents, resolve_base_building_group,
    CompatSigInterner, SiteOfficeSupport, SuiteConflictDecision,
};

const COPY_PROTOCOL: &str = "address-corroboration/10";
const MIN_PARALLEL_INGEST_CHUNK_BYTES: u64 = 4 * 1024 * 1024;
const LOCAL_SHARD_FLUSH_BYTES: usize = 128 * 1024;

#[path = "address_corroboration_score/stats_output.rs"]
mod stats_output;
#[path = "address_corroboration_score/v14_calibration.rs"]
mod v14_calibration;
#[path = "address_corroboration_score/v14_scoring.rs"]
mod v14_scoring;

use stats_output::{
    build_pinned_calibration, write_stats_report, CalibrationState, StatsReportCounters,
};
use v14_calibration::{run_small_source_calibration_pass, run_v14_exclusivity_and_route_b_pass};
use v14_scoring::{
    compute_npi_bldg_captivities, emit_v14_diagnostic_credits, score_npi_v14_pass,
    serialize_v14_merged_row, V14PassInputs, V14PassNpiFlags, V14RowMergeContext,
};

const FLAG_IS_MAIL: u16 = 1 << 0;
const FLAG_IS_PRIMARY: u16 = 1 << 1;
const FLAG_IS_RECENT_PRI: u16 = 1 << 2;
const FLAG_IS_CMS_DOC: u16 = 1 << 3;
const FLAG_PREC_UNKNOWN: u16 = 1 << 4;
const FLAG_PREC_CITY_ZIP: u16 = 1 << 5;
const FLAG_HAS_GEO: u16 = 1 << 6;
const FLAG_IS_NPPES_SECONDARY: u16 = 1 << 7;
const FLAG_IS_PECOS_FFS: u16 = 1 << 8;
const FLAG_IS_ORG: u16 = 1 << 9;
const FLAG_RECENT_REGISTRY: u16 = 1 << 10;
const FLAG_STALE_60M_REGISTRY: u16 = 1 << 11;
const FLAG_RECENT_REGISTRY_6M: u16 = 1 << 12;
const FLAG_RECENT_REGISTRY_12M: u16 = 1 << 13;

const NPPES_SOURCE_BIT: i64 = 1;
const CMS_DOCTORS_SOURCE_BIT: i64 = 4;
const PECOS_FFS_ADDRESS_SOURCE_BIT: i64 = 16;

struct Args {
    stage: Vec<PathBuf>,
    fhir: Vec<PathBuf>,
    fhir_sources: Option<PathBuf>,
    mrf: Vec<PathBuf>,
    issuer_parents: Option<PathBuf>,
    hospitals: Option<PathBuf>,
    office_aliases: Option<PathBuf>,
    npi_taxonomy: Option<PathBuf>,
    work_dir: PathBuf,
    scores_out: Option<PathBuf>,
    scores_shards_dir: Option<PathBuf>,
    credits_out: Option<PathBuf>,
    stats_out: Option<PathBuf>,
    stats_in: Option<PathBuf>,
    captive_buildings_in: Option<PathBuf>,
    recent_cutoff: String,        // YYYY-MM-DD (reference - 24 months)
    stale_primary_cutoff: String, // YYYY-MM-DD (reference - 60 months)
    recent_12m_cutoff: String,    // YYYY-MM-DD (reference - 12 months)
    recent_6m_cutoff: String,     // YYYY-MM-DD (reference - 6 months)
    shards: usize,
    sample_mod: u64,
    clone_min_pairs: usize,
    em_iters: usize,
    threads: usize,
    keep_work: bool,
}

fn default_recent_cutoff_iso() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let days = secs.div_euclid(86_400);
    // Civil UTC date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = (y + i64::from(m <= 2)) as i32;
    let (cy, cm, cd) = subtract_calendar_months(year, m, d, 24);
    format!("{cy:04}-{cm:02}-{cd:02}")
}

fn days_in_calendar_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

fn parse_iso_ymd(iso: &str) -> Option<(i32, u32, u32)> {
    let bytes = iso.as_bytes();
    if bytes.len() != 10
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !bytes[0..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let y = iso[0..4].parse::<i32>().ok()?;
    let m = iso[5..7].parse::<u32>().ok()?;
    let d = iso[8..10].parse::<u32>().ok()?;
    let max_day = days_in_calendar_month(y, m);
    if max_day == 0 || d < 1 || d > max_day {
        return None;
    }
    Some((y, m, d))
}

fn add_calendar_months(year: i32, month: u32, day: u32, months: u32) -> (i32, u32, u32) {
    let total_months = i64::from(year) * 12 + i64::from(month - 1) + i64::from(months);
    let target_year = total_months.div_euclid(12) as i32;
    let target_month = (total_months.rem_euclid(12) + 1) as u32;
    let max_day = days_in_calendar_month(target_year, target_month);
    (target_year, target_month, day.min(max_day))
}

fn derive_added_months_cutoff(base_iso: &str, months: u32) -> Result<String, String> {
    let (y, m, d) = parse_iso_ymd(base_iso)
        .ok_or_else(|| format!("invalid --recent-cutoff ISO date: {base_iso}"))?;
    let (ty, tm, td) = add_calendar_months(y, m, d, months);
    Ok(format!("{ty:04}-{tm:02}-{td:02}"))
}

fn resolve_cutoff_dates(
    recent_cutoff: String,
    stale_primary_cutoff: Option<String>,
    recent_12m_cutoff: Option<String>,
    recent_6m_cutoff: Option<String>,
) -> Result<(String, String, String, String), String> {
    if parse_iso_ymd(&recent_cutoff).is_none() {
        return Err(format!("invalid --recent-cutoff ISO date: {recent_cutoff}"));
    }
    let resolved_stale_cutoff = match stale_primary_cutoff {
        Some(raw) => {
            parse_iso_ymd(&raw)
                .ok_or_else(|| format!("invalid --stale-primary-cutoff ISO date: {raw}"))?;
            raw
        }
        None => derive_stale_primary_cutoff(&recent_cutoff)?,
    };
    let resolved_12m_cutoff = match recent_12m_cutoff {
        Some(raw) => {
            parse_iso_ymd(&raw)
                .ok_or_else(|| format!("invalid --recent-12m-cutoff ISO date: {raw}"))?;
            raw
        }
        None => derive_added_months_cutoff(&recent_cutoff, 12)?,
    };
    let resolved_6m_cutoff = match recent_6m_cutoff {
        Some(raw) => {
            parse_iso_ymd(&raw)
                .ok_or_else(|| format!("invalid --recent-6m-cutoff ISO date: {raw}"))?;
            raw
        }
        None => derive_added_months_cutoff(&recent_cutoff, 18)?,
    };
    if resolved_stale_cutoff >= recent_cutoff {
        return Err(format!(
            "--stale-primary-cutoff ({resolved_stale_cutoff}) must be earlier than --recent-cutoff ({recent_cutoff})"
        ));
    }
    if recent_cutoff >= resolved_12m_cutoff {
        return Err(format!(
            "--recent-cutoff ({recent_cutoff}) must be earlier than --recent-12m-cutoff ({resolved_12m_cutoff})"
        ));
    }
    if resolved_12m_cutoff >= resolved_6m_cutoff {
        return Err(format!(
            "--recent-12m-cutoff ({resolved_12m_cutoff}) must be earlier than --recent-6m-cutoff ({resolved_6m_cutoff})"
        ));
    }
    Ok((
        recent_cutoff,
        resolved_stale_cutoff,
        resolved_12m_cutoff,
        resolved_6m_cutoff,
    ))
}

/// Accumulate per-payer inverse-fanout credits in deterministic ascending `(credit, parent_key)`
/// order matching PostgreSQL `SUM(unit_credit ORDER BY unit_credit ASC, parent_key COLLATE "C" ASC)`.
fn sum_credits_ascending(terms: &mut [(f64, &str)]) -> f64 {
    terms.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(b.1)));
    terms.iter().fold(0.0, |acc, &(c, _)| acc + c)
}

/// Format a non-negative credit sum matching PostgreSQL 18 `LEAST(9999.99, ROUND(val::numeric, 2))::numeric(6, 2)`.
/// PostgreSQL `float8_numeric` formats `f64` to 15 significant decimal digits (`DBL_DIG`) before decimal rounding.
fn format_credit_2_pg(v: f64) -> String {
    if !v.is_finite() || v <= 0.0 {
        return "0.00".to_owned();
    }
    if v >= 9999.99 {
        return "9999.99".to_owned();
    }
    let sci = format!("{v:.14e}");
    let (mantissa, exp_str) = sci.split_once('e').expect("scientific format");
    let exp: i32 = exp_str.parse().expect("exponent");
    let digits: Vec<u8> = mantissa
        .bytes()
        .filter(u8::is_ascii_digit)
        .map(|b| b - b'0')
        .collect();
    let k = exp + 2;
    if k < -1 {
        return "0.00".to_owned();
    }
    let mut cents: u64 = 0;
    if k == -1 {
        if digits[0] >= 5 {
            cents = 1;
        }
    } else {
        let ku = k as usize;
        for i in 0..=ku {
            cents = cents * 10 + u64::from(digits.get(i).copied().unwrap_or(0));
        }
        if digits.get(ku + 1).copied().unwrap_or(0) >= 5 {
            cents += 1;
        }
    }
    let clamped = cents.min(999_999);
    format!("{}.{:02}", clamped / 100, clamped % 100)
}

fn derive_stale_primary_cutoff(recent_cutoff: &str) -> Result<String, String> {
    let (y, m, d) = parse_iso_ymd(recent_cutoff)
        .ok_or_else(|| format!("invalid --recent-cutoff ISO date: {recent_cutoff}"))?;
    let (sy, sm, sd) = subtract_calendar_months(y, m, d, 36);
    Ok(format!("{sy:04}-{sm:02}-{sd:02}"))
}

fn quantize_em_model(mut em: EmModel) -> EmModel {
    for rel in em.fhir.values_mut() {
        *rel = quantize_reliability_for_storage(*rel);
    }
    for rel in em.mrf.values_mut() {
        *rel = quantize_reliability_for_storage(*rel);
    }
    em
}

fn parse_args() -> Result<Args, String> {
    let mut stage = Vec::new();
    let mut fhir = Vec::new();
    let mut fhir_sources = None;
    let mut mrf = Vec::new();
    let mut issuer_parents = None;
    let mut hospitals = None;
    let mut office_aliases = None;
    let mut npi_taxonomy = None;
    let mut work_dir = None;
    let mut scores_out = None;
    let mut scores_shards_dir = None;
    let mut credits_out = None;
    let mut stats_out = None;
    let mut stats_in = None;
    let mut captive_buildings_in = None;
    let mut recent_cutoff = default_recent_cutoff_iso();
    let mut stale_primary_cutoff: Option<String> = None;
    let mut recent_12m_cutoff: Option<String> = None;
    let mut recent_6m_cutoff: Option<String> = None;
    let mut shards = 64usize;
    let mut sample_mod = 100u64;
    let mut clone_min_pairs = 50usize;
    let mut em_iters = DEFAULT_EM_ITERS;
    let mut threads = 8usize;
    let mut keep_work = false;

    let mut it = env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut next_val = || it.next().ok_or_else(|| format!("missing value for {flag}"));
        match flag.as_str() {
            "--stage" => stage.push(PathBuf::from(next_val()?)),
            "--fhir" => fhir.push(PathBuf::from(next_val()?)),
            "--fhir-sources" => fhir_sources = Some(PathBuf::from(next_val()?)),
            "--mrf" => mrf.push(PathBuf::from(next_val()?)),
            "--issuer-parents" => issuer_parents = Some(PathBuf::from(next_val()?)),
            "--hospitals" => hospitals = Some(PathBuf::from(next_val()?)),
            "--office-aliases" => office_aliases = Some(PathBuf::from(next_val()?)),
            "--npi-taxonomy" => npi_taxonomy = Some(PathBuf::from(next_val()?)),
            "--work-dir" => work_dir = Some(PathBuf::from(next_val()?)),
            "--scores-out" => scores_out = Some(PathBuf::from(next_val()?)),
            "--scores-shards-dir" => scores_shards_dir = Some(PathBuf::from(next_val()?)),
            "--credits-out" => credits_out = Some(PathBuf::from(next_val()?)),
            "--stats-out" => stats_out = Some(PathBuf::from(next_val()?)),
            "--stats-in" => stats_in = Some(PathBuf::from(next_val()?)),
            "--captive-buildings-in" => captive_buildings_in = Some(PathBuf::from(next_val()?)),
            "--recent-cutoff" => recent_cutoff = next_val()?,
            "--stale-primary-cutoff" => stale_primary_cutoff = Some(next_val()?),
            "--recent-12m-cutoff" => recent_12m_cutoff = Some(next_val()?),
            "--recent-6m-cutoff" => recent_6m_cutoff = Some(next_val()?),
            "--shards" => {
                shards = next_val()?
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --shards: {e}"))?
                    .clamp(1, 512)
            }
            "--sample-mod" => {
                sample_mod = next_val()?
                    .parse::<u64>()
                    .map_err(|e| format!("invalid --sample-mod: {e}"))?
                    .max(1)
            }
            "--clone-min-pairs" => {
                clone_min_pairs = next_val()?
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --clone-min-pairs: {e}"))?
            }
            "--em-iters" => {
                em_iters = next_val()?
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --em-iters: {e}"))?
                    .clamp(1, 20)
            }
            "--threads" => {
                threads = next_val()?
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --threads: {e}"))?
                    .clamp(1, 128)
            }
            "--keep-work" => keep_work = true,
            "--help" | "-h" => {
                return Err("Usage: address_corroboration_score --protocol-version | --stage PATH [--stage PATH ...] --work-dir DIR (--scores-out PATH | --scores-shards-dir DIR) [--fhir PATH ...] [--fhir-sources PATH] [--mrf PATH ...] [--issuer-parents PATH] [--hospitals PATH] [--office-aliases PATH] [--npi-taxonomy PATH] [--credits-out PATH] [--stats-out PATH] [--stats-in PATH] [--captive-buildings-in PATH] [--recent-cutoff YYYY-MM-DD] [--stale-primary-cutoff YYYY-MM-DD] [--recent-12m-cutoff YYYY-MM-DD] [--recent-6m-cutoff YYYY-MM-DD] [--shards 64] [--sample-mod 100] [--clone-min-pairs 50] [--em-iters 10] [--threads 8]".to_owned());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    let (recent_cutoff, resolved_stale_cutoff, resolved_12m_cutoff, resolved_6m_cutoff) =
        resolve_cutoff_dates(
            recent_cutoff,
            stale_primary_cutoff,
            recent_12m_cutoff,
            recent_6m_cutoff,
        )?;
    if stage.is_empty() {
        return Err("--stage is required".to_owned());
    }
    if scores_out.is_some() == scores_shards_dir.is_some() {
        return Err("exactly one of --scores-out or --scores-shards-dir is required".to_owned());
    }

    Ok(Args {
        stage,
        fhir,
        fhir_sources,
        mrf,
        issuer_parents,
        hospitals,
        office_aliases,
        npi_taxonomy,
        work_dir: work_dir.ok_or("--work-dir is required")?,
        scores_out,
        scores_shards_dir,
        credits_out,
        stats_out,
        stats_in,
        captive_buildings_in,
        recent_cutoff,
        stale_primary_cutoff: resolved_stale_cutoff,
        recent_12m_cutoff: resolved_12m_cutoff,
        recent_6m_cutoff: resolved_6m_cutoff,
        shards,
        sample_mod,
        clone_min_pairs,
        em_iters,
        threads,
        keep_work,
    })
}

#[inline]
fn pg_unescape(field: &str) -> Option<String> {
    if field == r"\N" || field.is_empty() {
        return None;
    }
    if !field.as_bytes().contains(&b'\\') {
        return Some(field.to_owned());
    }
    ptg2_scanner::address_canon::decode_copy_field(field).filter(|decoded| !decoded.is_empty())
}

#[inline]
fn pg_unescape_cow(field: &str) -> Option<Cow<'_, str>> {
    if field == r"\N" || field.is_empty() {
        return None;
    }
    if !field.as_bytes().contains(&b'\\') {
        return Some(Cow::Borrowed(field));
    }
    pg_unescape(field).map(Cow::Owned)
}

#[inline]
fn split_tsv_fixed<const N: usize>(line: &str) -> ([&str; N], usize) {
    let mut out = [""; N];
    let mut count = 0usize;
    for part in line.split('\t') {
        if count < N {
            out[count] = part;
        }
        count += 1;
    }
    (out, count)
}

#[inline]
fn pg_field_fast(raw: &str) -> Option<&str> {
    if raw.is_empty() || raw == r"\N" {
        None
    } else {
        Some(raw)
    }
}

fn write_pg_escaped<W: Write>(w: &mut W, s: &str) -> io::Result<()> {
    if !s
        .bytes()
        .any(|b| matches!(b, b'\\' | b'\t' | b'\n' | b'\r' | 0x08 | 0x0b | 0x0c))
    {
        return w.write_all(s.as_bytes());
    }
    for b in s.bytes() {
        match b {
            b'\\' => w.write_all(b"\\\\")?,
            0x08 => w.write_all(b"\\b")?,
            0x0c => w.write_all(b"\\f")?,
            b'\t' => w.write_all(b"\\t")?,
            b'\n' => w.write_all(b"\\n")?,
            b'\r' => w.write_all(b"\\r")?,
            0x0b => w.write_all(b"\\v")?,
            _ => w.write_all(&[b])?,
        }
    }
    Ok(())
}

struct ParentInterner {
    to_id: HashMap<String, u16>,
    names: Vec<String>,
}

impl ParentInterner {
    fn new() -> Self {
        Self {
            to_id: HashMap::new(),
            names: Vec::new(),
        }
    }

    fn lookup(&self, name: &str) -> Option<u16> {
        self.to_id.get(name).copied()
    }

    fn intern(&mut self, name: String) -> io::Result<u16> {
        if let Some(&id) = self.to_id.get(&name) {
            return Ok(id);
        }
        let id = u16::try_from(self.names.len()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("parent interner exceeded u16 capacity ({})", u16::MAX),
            )
        })?;
        self.names.push(name.clone());
        self.to_id.insert(name, id);
        Ok(id)
    }

    /// Reassign numeric IDs in deterministic alphabetical order and return `old_id -> new_id`.
    fn canonicalize_alphabetical(&mut self) -> Vec<u16> {
        let mut order: Vec<usize> = (0..self.names.len()).collect();
        order.sort_by(|&a, &b| self.names[a].cmp(&self.names[b]));
        let mut old_to_new = vec![0u16; self.names.len()];
        let mut new_names = Vec::with_capacity(self.names.len());
        let mut new_to_id = HashMap::with_capacity(self.names.len());
        for (new_idx, &old_idx) in order.iter().enumerate() {
            let new_id = new_idx as u16;
            old_to_new[old_idx] = new_id;
            let name = self.names[old_idx].clone();
            new_to_id.insert(name.clone(), new_id);
            new_names.push(name);
        }
        self.names = new_names;
        self.to_id = new_to_id;
        old_to_new
    }

    fn name(&self, id: u16) -> &str {
        self.names
            .get(id as usize)
            .map(String::as_str)
            .unwrap_or("ORG:UNKNOWN")
    }
}

// The private shard carries base_bldg_hash, interned compat_sig_id, full office UUID,
// and variable location_key, building_key, and unit_norm.
const STAGE_HEADER_LEN: usize = 54;

/// Binary packed stage row: fixed header + variable location_key + building_key + unit_norm.
#[derive(Clone)]
struct StageRec {
    npi: u64,
    base_bldg_hash: u64,
    bldg_hash: u64,
    compat_sig_id: u32,
    office_key: Option<[u8; 16]>,
    flags: u16,
    state: [u8; 2],
    lat: f32,
    lon: f32,
    location_key: String,
    building_key: String,
    base_building_key: Option<String>,
    unit_norm: String,
    resolved_sig: String,
}

impl StageRec {
    #[inline]
    fn base_building_key(&self) -> &str {
        self.base_building_key
            .as_deref()
            .unwrap_or(self.building_key.as_str())
    }
}

struct StageRecRef<'a> {
    npi: u64,
    base_bldg_hash: u64,
    compat_sig_id: u32,
    office_key: Option<[u8; 16]>,
    flags: u16,
    state: [u8; 2],
    lat: f32,
    lon: f32,
    location_key: &'a str,
    building_key: &'a str,
    unit_norm: &'a str,
}

fn write_stage_rec<W: Write>(w: &mut W, rec: &StageRecRef<'_>) -> io::Result<()> {
    let lk = rec.location_key.as_bytes();
    let bk = rec.building_key.as_bytes();
    let un = rec.unit_norm.as_bytes();
    let lk_len = lk.len().min(u16::MAX as usize);
    let bk_len = bk.len().min(u8::MAX as usize);
    let un_len = u16::try_from(un.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("normalized unit_norm exceeds u16::MAX ({} bytes)", un.len()),
        )
    })?;
    let mut hdr = [0u8; STAGE_HEADER_LEN];
    hdr[0..8].copy_from_slice(&rec.npi.to_le_bytes());
    hdr[8..16].copy_from_slice(&rec.base_bldg_hash.to_le_bytes());
    hdr[16..20].copy_from_slice(&rec.compat_sig_id.to_le_bytes());
    hdr[20..22].copy_from_slice(&rec.flags.to_le_bytes());
    hdr[22] = rec.state[0];
    hdr[23] = rec.state[1];
    hdr[24..28].copy_from_slice(&rec.lat.to_le_bytes());
    hdr[28..32].copy_from_slice(&rec.lon.to_le_bytes());
    hdr[32..34].copy_from_slice(&(lk_len as u16).to_le_bytes());
    hdr[34] = bk_len as u8;
    hdr[35..37].copy_from_slice(&un_len.to_le_bytes());
    if let Some(key) = rec.office_key {
        hdr[37] = 1;
        hdr[38..54].copy_from_slice(&key);
    }
    w.write_all(&hdr)?;
    w.write_all(&lk[..lk_len])?;
    w.write_all(&bk[..bk_len])?;
    w.write_all(un)
}

fn read_stage_shard(path: &Path) -> io::Result<Vec<StageRec>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len() as usize;
    let mut r = BufReader::with_capacity(256 * 1024, file);
    let mut out = Vec::with_capacity(len / (STAGE_HEADER_LEN + 64));
    let mut hdr = [0u8; STAGE_HEADER_LEN];
    loop {
        match r.read_exact(&mut hdr) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        let npi = u64::from_le_bytes(hdr[0..8].try_into().unwrap());
        let base_bldg_hash = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
        let compat_sig_id = u32::from_le_bytes(hdr[16..20].try_into().unwrap());
        let flags = u16::from_le_bytes(hdr[20..22].try_into().unwrap());
        let state = [hdr[22], hdr[23]];
        let lat = f32::from_le_bytes(hdr[24..28].try_into().unwrap());
        let lon = f32::from_le_bytes(hdr[28..32].try_into().unwrap());
        let lk_len = u16::from_le_bytes(hdr[32..34].try_into().unwrap()) as usize;
        let bk_len = hdr[34] as usize;
        let un_len = u16::from_le_bytes(hdr[35..37].try_into().unwrap()) as usize;
        let mut lk = vec![0u8; lk_len];
        let mut bk = vec![0u8; bk_len];
        let mut un = vec![0u8; un_len];
        r.read_exact(&mut lk)?;
        r.read_exact(&mut bk)?;
        if un_len > 0 {
            r.read_exact(&mut un)?;
        }
        out.push(StageRec {
            npi,
            base_bldg_hash,
            bldg_hash: base_bldg_hash,
            compat_sig_id,
            office_key: (hdr[37] != 0).then(|| hdr[38..54].try_into().unwrap()),
            flags,
            state,
            lat,
            lon,
            location_key: String::from_utf8_lossy(&lk).into_owned(),
            building_key: String::from_utf8_lossy(&bk).into_owned(),
            base_building_key: None,
            unit_norm: String::from_utf8_lossy(&un).into_owned(),
            resolved_sig: String::new(),
        });
    }
    Ok(out)
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct PayerRec {
    npi: u64,
    channel: u8,
    parent_id: u16,
    base_bldg_hash: u64,
    bldg_hash: u64,
    compat_sig_id: u32,
    office_key: Option<[u8; 16]>,
    is_first_party_operator: bool,
}

const PAYER_REC_LEN: usize = 40;

fn write_payer_rec<W: Write>(w: &mut W, rec: PayerRec) -> io::Result<()> {
    let mut buf = [0u8; PAYER_REC_LEN];
    buf[0..8].copy_from_slice(&rec.npi.to_le_bytes());
    buf[8..16].copy_from_slice(&rec.base_bldg_hash.to_le_bytes());
    buf[16..20].copy_from_slice(&rec.compat_sig_id.to_le_bytes());
    buf[20..22].copy_from_slice(&rec.parent_id.to_le_bytes());
    buf[22] = rec.channel;
    let mut flag_byte = 0u8;
    if let Some(key) = rec.office_key {
        flag_byte |= 1;
        buf[24..40].copy_from_slice(&key);
    }
    if rec.channel == b'f' && rec.is_first_party_operator {
        flag_byte |= 2;
    }
    buf[23] = flag_byte;
    w.write_all(&buf)
}

fn read_payer_shard(path: &Path) -> io::Result<Vec<PayerRec>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len() as usize;
    if !len.is_multiple_of(PAYER_REC_LEN) {
        return Err(io::Error::other("truncated payer shard file"));
    }
    let mut r = BufReader::with_capacity(256 * 1024, file);
    let mut out = Vec::with_capacity(len / PAYER_REC_LEN);
    let mut buf = [0u8; PAYER_REC_LEN];
    loop {
        match r.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        let base_bldg_hash = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        let flag_byte = buf[23];
        out.push(PayerRec {
            npi: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            base_bldg_hash,
            bldg_hash: base_bldg_hash,
            compat_sig_id: u32::from_le_bytes(buf[16..20].try_into().unwrap()),
            parent_id: u16::from_le_bytes(buf[20..22].try_into().unwrap()),
            channel: buf[22],
            office_key: ((flag_byte & 1) != 0).then(|| buf[24..40].try_into().unwrap()),
            is_first_party_operator: buf[22] == b'f' && (flag_byte & 2) != 0,
        });
    }
    Ok(out)
}

const TAX_HEADER_LEN: usize = 10;

/// Compact per-NPI taxonomy/primary-license shard record for V13 stale-`cms_doctors` revocation.
struct TaxRec {
    npi: u64,
    is_telehealth: bool,
    pri_lic_states: Vec<[u8; 2]>,
}

fn write_tax_rec<W: Write>(
    w: &mut W,
    npi: u64,
    is_telehealth: bool,
    pri_lic_states: &[[u8; 2]],
) -> io::Result<()> {
    let n_lic = pri_lic_states.len().min(u8::MAX as usize);
    let mut hdr = [0u8; TAX_HEADER_LEN];
    hdr[0..8].copy_from_slice(&npi.to_le_bytes());
    hdr[8] = u8::from(is_telehealth);
    hdr[9] = n_lic as u8;
    w.write_all(&hdr)?;
    for st in &pri_lic_states[..n_lic] {
        w.write_all(st)?;
    }
    Ok(())
}

fn read_tax_shard(path: &Path) -> io::Result<Vec<TaxRec>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len() as usize;
    let mut r = BufReader::with_capacity(256 * 1024, file);
    let mut out = Vec::with_capacity(len / (TAX_HEADER_LEN + 2));
    let mut hdr = [0u8; TAX_HEADER_LEN];
    loop {
        match r.read_exact(&mut hdr) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        let npi = u64::from_le_bytes(hdr[0..8].try_into().unwrap());
        let is_telehealth = hdr[8] != 0;
        let n_lic = hdr[9] as usize;
        let mut pri_lic_states = Vec::with_capacity(n_lic);
        for _ in 0..n_lic {
            let mut st = [0u8; 2];
            r.read_exact(&mut st)?;
            pri_lic_states.push(st);
        }
        out.push(TaxRec {
            npi,
            is_telehealth,
            pri_lic_states,
        });
    }
    Ok(out)
}

fn parse_pri_lic_states_csv(raw: &str, out: &mut Vec<[u8; 2]>) {
    out.clear();
    for tok in raw.split(',') {
        let sb = tok.trim().as_bytes();
        if sb.len() == 2 && sb[0].is_ascii_alphabetic() && sb[1].is_ascii_alphabetic() {
            let st = [sb[0].to_ascii_uppercase(), sb[1].to_ascii_uppercase()];
            if !out.contains(&st) {
                out.push(st);
            }
        }
    }
}

type LoadedFhirSources = (HashMap<String, (u16, bool)>, HashSet<String>);

/// Load `fhir_sources.tsv`: `source_id \t org_name \t api_base \t published_at \t corroboration_eligible [\t is_first_party_operator]`
/// Keeps only the latest `published_at` source per normalized non-empty `api_base` so stale
/// duplicate endpoint rows (e.g. an archived duplicate `source_id`) are ignored.
fn load_fhir_sources(path: &Path, interner: &mut ParentInterner) -> io::Result<LoadedFhirSources> {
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
fn load_issuer_parents(path: &Path) -> io::Result<HashMap<String, (String, String)>> {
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

type HospitalBuildingIndex = (HashMap<u64, Vec<String>>, HashSet<u64>);

/// Load `hospitals.tsv`: `address_line_1 \t zip_code` or `address_line_1 \t address_line_2 \t zip_code`
fn load_hospitals(path: &Path) -> io::Result<HospitalBuildingIndex> {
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
struct OfficeAliases {
    by_npi: HashMap<u64, HashMap<String, String>>,
    hospital_sigs: HashMap<(u64, u64), Vec<String>>,
}

impl OfficeAliases {
    fn load(path: &Path, hospital_sigs: &HashMap<u64, Vec<String>>) -> io::Result<Self> {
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

    fn key<'a>(&'a self, npi: u64, legacy: &'a str) -> &'a str {
        self.by_npi
            .get(&npi)
            .and_then(|aliases| aliases.get(legacy))
            .map(String::as_str)
            .unwrap_or(legacy)
    }
}

fn hash_mrf_raw_key(issuer_id: &str, issuer_name: &str, source_url: &str) -> u64 {
    let mut hasher = Xxh3::new();
    hasher.update(issuer_id.as_bytes());
    hasher.update(&[0x1f]);
    hasher.update(issuer_name.as_bytes());
    hasher.update(&[0x1f]);
    hasher.update(source_url.as_bytes());
    hasher.digest()
}

type ResolvedSampleData = (
    HashMap<u64, HashMap<u64, SampleAnchorMeta>>,
    Vec<(u64, u64, u16)>,
    Vec<(u64, u64, u16)>,
);

fn resolve_sample_sites(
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

fn resolve_npi_sites(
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

fn build_site_suite_decisions(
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

fn shard_path(work_dir: &Path, prefix: &str, shard: usize) -> PathBuf {
    work_dir.join(format!("{prefix}_{shard:03}.bin"))
}

fn merge_sample_bldg_keys(dst: &mut HashMap<u64, String>, src: HashMap<u64, String>) {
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

#[derive(Deserialize)]
#[serde(untagged)]
enum CoveredStatesField {
    PgText(String),
    List(Vec<Option<String>>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PinnedStatEntryRaw {
    channel: String,
    parent_key: String,
    #[serde(default)]
    n_npis: Option<i64>,
    #[serde(default)]
    llr_pos: Option<f64>,
    #[serde(default)]
    llr_neg: Option<f64>,
    #[serde(default, alias = "p")]
    sensitivity_p: Option<f64>,
    #[serde(default, alias = "q")]
    false_positive_q: Option<f64>,
    scoring_version: Option<i64>,
    #[serde(default)]
    canonical_parent_key: Option<String>,
    #[serde(default)]
    covered_states: Option<CoveredStatesField>,
    high_rho_peers: Option<serde_json::Value>,
    #[serde(default)]
    source_avg_other_families: Option<f64>,
}

struct ValidatedPinnedStat {
    channel: u8,
    parent_key: String,
    n_npis: u64,
    llr_pos: Option<f32>,
    llr_neg: Option<f32>,
    sensitivity_p: Option<f32>,
    false_positive_q: Option<f32>,
    canonical_parent_key: Option<String>,
    covered_states: Vec<[u8; 2]>,
    family_key: String,
    source_avg_other_families: Option<f32>,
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

fn ensure_outputs_do_not_alias_stats_in(args: &Args) -> io::Result<()> {
    if let Some(ref stats_in) = args.stats_in {
        ensure_outputs_do_not_alias_input(args, "--stats-in", stats_in)?;
    }
    if let Some(ref captive_in) = args.captive_buildings_in {
        ensure_outputs_do_not_alias_input(args, "--captive-buildings-in", captive_in)?;
    }
    Ok(())
}

fn validate_pinned_stats_raw(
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

fn load_pinned_stats(path: &Path) -> io::Result<Vec<ValidatedPinnedStat>> {
    let f = BufReader::new(File::open(path)?);
    let raw_entries: Vec<PinnedStatEntryRaw> = serde_json::from_reader(f).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("failed to parse --stats-in {}: {err}", path.display()),
        )
    })?;
    validate_pinned_stats_raw(raw_entries)
}

struct BldgMeta<'a> {
    bh: u64,
    bk: &'a str,
    base_bk: &'a str,
    stage_start: usize,
    stage_end: usize,
    has_doc: bool,
    has_pecos: bool,
    has_pri: bool,
    has_recent_pri: bool,
    has_street_row: bool,
    state: [u8; 2],
    geo: Option<(f64, f64)>,
}

fn intern_parent_shared(lock: &RwLock<ParentInterner>, name: String) -> io::Result<u16> {
    if let Some(id) = lock.read().unwrap().lookup(&name) {
        return Ok(id);
    }
    lock.write().unwrap().intern(name)
}

fn main() {
    let raw_args: Vec<String> = env::args().skip(1).collect();
    if raw_args.len() == 1 && raw_args[0] == "--protocol-version" {
        println!("{COPY_PROTOCOL}");
        return;
    }
    if raw_args.len() == 1 && raw_args[0] == "--capabilities" {
        println!("resolve-aliases,unify,unify-v2,unify-v3");
        return;
    }
    if raw_args.first().map(String::as_str) == Some("resolve-aliases") {
        if let Err(err) =
            ptg2_scanner::address_office_aliases::run_resolve_aliases_cli(&raw_args[1..])
        {
            eprintln!("address_corroboration_score resolve-aliases error: {err}");
            std::process::exit(1);
        }
        return;
    }
    if raw_args.first().map(String::as_str) == Some("unify") {
        match ptg2_scanner::entity_address_pipeline::run_unify_cli(&raw_args[1..]) {
            Ok(0) => return,
            Ok(code) => std::process::exit(code),
            Err(err) => {
                eprintln!("address_corroboration_score unify error: {err}");
                std::process::exit(1);
            }
        }
    }
    if let Err(err) = run() {
        eprintln!("address_corroboration_score error: {err}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let t0 = Instant::now();
    let args = parse_args().map_err(io::Error::other)?;
    rayon::ThreadPoolBuilder::new()
        .num_threads(args.threads)
        .build_global()
        .ok();
    if args.captive_buildings_in.is_some() && args.stats_in.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--captive-buildings-in requires --stats-in",
        )
        .into());
    }
    if args.stats_in.is_some() || args.captive_buildings_in.is_some() {
        ensure_outputs_do_not_alias_stats_in(&args)?;
    }
    fs::create_dir_all(&args.work_dir)?;
    if let Some(ref dir) = args.scores_shards_dir {
        fs::create_dir_all(dir)?;
    }
    let pinned_stats = match &args.stats_in {
        Some(path) => {
            ensure_outputs_do_not_alias_stats_in(&args)?;
            Some(load_pinned_stats(path)?)
        }
        None => None,
    };
    let pinned_captive = match &args.captive_buildings_in {
        Some(path) => Some(load_pinned_captive_buildings(path)?),
        None => None,
    };
    let should_sample = pinned_stats.is_none();

    let mut interner = ParentInterner::new();
    let (fhir_src_map, dropped_fhir_sources) = if let Some(ref p) = args.fhir_sources {
        load_fhir_sources(p, &mut interner)?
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

    let compat_interner_lock = RwLock::new(CompatSigInterner::new());
    let mut sample_bldg_keys: HashMap<u64, String> = HashMap::new();
    let target_ingest_chunks = (args.threads * 4).max(8);

    // 1. Partition stage rows into K binary shards & capture raw sample observations in parallel.
    // Expected TSV columns (16; cols 14 and 15 optional):
    // 0:location_key, 1:npi, 2:first_line, 3:second_line, 4:postal_code,
    // 5:premise_key, 6:address_key, 7:type, 8:address_source_mask, 9:date_added,
    // 10:state_code, 11:lat, 12:long, 13:address_precision, 14:entity_subtype,
    // 15:registry_activity_date
    let stage_paths: Vec<PathBuf> = (0..args.shards)
        .map(|s| shard_path(&args.work_dir, "stage", s))
        .collect();
    let stage_pool = ShardFilePool::create(&stage_paths)?;
    let stage_chunks = plan_tsv_chunks(
        &args.stage,
        target_ingest_chunks,
        MIN_PARALLEL_INGEST_CHUNK_BYTES,
    )?;

    struct StageChunkAcc {
        total_in: u64,
        total_rows: u64,
        skipped: u64,
        mailbox: u64,
        sample_stage: HashMap<u64, Vec<(u64, u32, SampleAnchorMeta)>>,
        sample_bldg: HashMap<u64, String>,
    }

    let cutoff = args.recent_cutoff.as_str();
    let stale_cutoff = args.stale_primary_cutoff.as_str();
    let cutoff_12m = args.recent_12m_cutoff.as_str();
    let cutoff_6m = args.recent_6m_cutoff.as_str();
    let stage_accs: Result<Vec<StageChunkAcc>, io::Error> = stage_chunks
        .par_iter()
        .map(|chunk| {
            let mut local_bufs = LocalShardBuffers::new(args.shards, LOCAL_SHARD_FLUSH_BYTES);
            let mut sig_cache = LocalCompatSigCache::new(&compat_interner_lock);
            let mut acc = StageChunkAcc {
                total_in: 0,
                total_rows: 0,
                skipped: 0,
                mailbox: 0,
                sample_stage: HashMap::new(),
                sample_bldg: HashMap::new(),
            };
            for_each_tsv_line(chunk, |line| {
                acc.total_in += 1;
                let (cols, col_count) = split_tsv_fixed::<16>(line);
                if col_count < 14 {
                    acc.skipped += 1;
                    return Ok(());
                }
                let Some(npi) = pg_field_fast(cols[1]).and_then(|s| s.parse::<u64>().ok()) else {
                    acc.skipped += 1;
                    return Ok(());
                };
                let Some(location_key) = pg_unescape_cow(cols[0]) else {
                    acc.skipped += 1;
                    return Ok(());
                };
                let first_line = pg_unescape_cow(cols[2]);
                let second_line = pg_unescape_cow(cols[3]);
                let postal_code = pg_unescape_cow(cols[4]);
                let fallback = pg_field_fast(cols[5]).or_else(|| pg_field_fast(cols[6]));
                let (street_norm_opt, unit_norm) =
                    parse_street_and_unit_norm(first_line.as_deref(), second_line.as_deref());
                let typ = pg_field_fast(cols[7]).unwrap_or("");
                let is_mailbox_row =
                    is_mailbox_canonical(street_norm_opt.as_deref().unwrap_or(""), &unit_norm);
                let is_mail = typ.eq_ignore_ascii_case("mail") || is_mailbox_row;
                let (raw_bk, raw_compat_sig) = match normalize_building_key_and_compat_with_line2(
                    first_line.as_deref(),
                    second_line.as_deref(),
                    postal_code.as_deref(),
                    fallback,
                ) {
                    (Some(bk_val), sig_val) => (bk_val, sig_val),
                    (None, _) if is_mail => (String::new(), String::new()),
                    (None, _) => {
                        acc.skipped += 1;
                        return Ok(());
                    }
                };
                if is_mailbox_row {
                    acc.mailbox += 1;
                }
                let bk = if is_mail {
                    raw_bk.as_str()
                } else {
                    aliases.key(npi, &raw_bk)
                };
                let effective_compat_sig = if !is_mail && bk != raw_bk.as_str() {
                    alias_normalize_compat_sig(&raw_compat_sig, &raw_bk, bk)
                } else {
                    raw_compat_sig
                };
                let base_bldg_hash = if bk.is_empty() {
                    0
                } else {
                    xxh3_64(bk.as_bytes())
                };
                let compat_sig_id = if is_mail {
                    0
                } else {
                    sig_cache.intern(&effective_compat_sig)
                };
                let mask = pg_field_fast(cols[8])
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                let date_added = pg_field_fast(cols[9]).unwrap_or("");
                let state_raw = pg_field_fast(cols[10]).unwrap_or("").trim();
                let mut state = [0u8; 2];
                let sb = state_raw.as_bytes();
                if sb.len() >= 2 && sb[0].is_ascii_alphabetic() && sb[1].is_ascii_alphabetic() {
                    state[0] = sb[0].to_ascii_uppercase();
                    state[1] = sb[1].to_ascii_uppercase();
                }
                let lat_opt = pg_field_fast(cols[11]).and_then(|s| s.parse::<f64>().ok());
                let lon_opt = pg_field_fast(cols[12]).and_then(|s| s.parse::<f64>().ok());
                let (lat, lon, has_geo) = match (lat_opt, lon_opt) {
                    (Some(la), Some(lo))
                        if la.abs() <= 90.0 && lo.abs() <= 180.0 && (la != 0.0 || lo != 0.0) =>
                    {
                        (la as f32, lo as f32, true)
                    }
                    _ => (0.0, 0.0, false),
                };
                let prec = pg_field_fast(cols[13]).unwrap_or("");
                let is_org = is_organization_subtype(
                    (col_count >= 15).then(|| pg_field_fast(cols[14])).flatten(),
                );
                let reg_date = (col_count >= 16)
                    .then(|| pg_field_fast(cols[15]))
                    .flatten()
                    .unwrap_or("");
                let (is_recent_reg, is_stale_60m_reg, is_recent_12m_reg, is_recent_6m_reg) =
                    if !reg_date.is_empty() {
                        if parse_iso_ymd(reg_date).is_none() {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("invalid registry_activity_date in stage TSV: {reg_date}"),
                            ));
                        }
                        (
                            reg_date >= cutoff,
                            reg_date <= stale_cutoff,
                            reg_date >= cutoff_12m,
                            reg_date >= cutoff_6m,
                        )
                    } else {
                        (false, false, false, false)
                    };

                let is_nppes = (mask & NPPES_SOURCE_BIT) != 0;
                let is_primary = !is_mail && typ.eq_ignore_ascii_case("primary") && is_nppes;
                let is_secondary = !is_mail && typ.eq_ignore_ascii_case("secondary") && is_nppes;
                let is_recent_pri = is_primary && !date_added.is_empty() && date_added >= cutoff;
                let is_cms_doc = !is_mail && (mask & CMS_DOCTORS_SOURCE_BIT) != 0;
                let is_pecos_ffs = !is_mail && (mask & PECOS_FFS_ADDRESS_SOURCE_BIT) != 0;

                let mut flags = 0u16;
                if is_mail {
                    flags |= FLAG_IS_MAIL;
                }
                if is_primary {
                    flags |= FLAG_IS_PRIMARY;
                }
                if is_secondary {
                    flags |= FLAG_IS_NPPES_SECONDARY;
                }
                if is_recent_pri {
                    flags |= FLAG_IS_RECENT_PRI;
                }
                if is_cms_doc {
                    flags |= FLAG_IS_CMS_DOC;
                }
                if is_pecos_ffs {
                    flags |= FLAG_IS_PECOS_FFS;
                }
                if is_org {
                    flags |= FLAG_IS_ORG;
                }
                if is_recent_reg {
                    flags |= FLAG_RECENT_REGISTRY;
                }
                if is_stale_60m_reg {
                    flags |= FLAG_STALE_60M_REGISTRY;
                }
                if is_recent_12m_reg {
                    flags |= FLAG_RECENT_REGISTRY_12M;
                }
                if is_recent_6m_reg {
                    flags |= FLAG_RECENT_REGISTRY_6M;
                }
                if prec.eq_ignore_ascii_case("unknown") {
                    flags |= FLAG_PREC_UNKNOWN;
                } else if prec.eq_ignore_ascii_case("city_zip") {
                    flags |= FLAG_PREC_CITY_ZIP;
                }
                if has_geo {
                    flags |= FLAG_HAS_GEO;
                }

                let sh = (npi as usize) % args.shards;
                write_stage_rec(
                    local_bufs.buffer_mut(sh),
                    &StageRecRef {
                        npi,
                        base_bldg_hash,
                        compat_sig_id,
                        office_key: street_office_key(cols[6], prec, is_mail),
                        flags,
                        state,
                        lat,
                        lon,
                        location_key: location_key.as_ref(),
                        building_key: bk,
                        unit_norm: if is_mail { "" } else { unit_norm.as_str() },
                    },
                )?;
                local_bufs.maybe_flush(sh, &stage_pool)?;
                acc.total_rows += 1;

                if should_sample && !is_mail && npi % args.sample_mod == 0 {
                    acc.sample_bldg
                        .entry(base_bldg_hash)
                        .or_insert_with(|| bk.to_owned());
                    acc.sample_stage.entry(npi).or_default().push((
                        base_bldg_hash,
                        compat_sig_id,
                        SampleAnchorMeta {
                            has_doc: is_cms_doc,
                            has_pri: is_primary,
                            has_pecos: is_pecos_ffs,
                            is_org,
                            state,
                        },
                    ));
                }
                Ok(())
            })?;
            local_bufs.flush_all(&stage_pool)?;
            Ok(acc)
        })
        .collect();

    stage_pool.flush_all()?;
    let mut sample_stage_raw: HashMap<u64, Vec<(u64, u32, SampleAnchorMeta)>> = HashMap::new();
    let mut total_stage_rows_in = 0u64;
    let mut total_stage_rows = 0u64;
    let mut stage_rows_skipped = 0u64;
    let mut stage_rows_mailbox = 0u64;
    for acc in stage_accs? {
        total_stage_rows_in += acc.total_in;
        total_stage_rows += acc.total_rows;
        stage_rows_skipped += acc.skipped;
        stage_rows_mailbox += acc.mailbox;
        merge_sample_bldg_keys(&mut sample_bldg_keys, acc.sample_bldg);
        for (npi, rows) in acc.sample_stage {
            sample_stage_raw.entry(npi).or_default().extend(rows);
        }
    }
    eprintln!(
        "[{:.1}s] partitioned {} stage rows ({} skipped, {} mailbox, {} sampled NPIs)",
        t0.elapsed().as_secs_f64(),
        total_stage_rows,
        stage_rows_skipped,
        stage_rows_mailbox,
        sample_stage_raw.len()
    );

    // 1b. Optionally partition NPI taxonomy & primary-license TSV into K binary shards for V13 C1.
    // Expected TSV (3 cols): 0:npi, 1:is_telehealth_spec ('t'/'f'), 2:pri_lic_states_csv
    if let Some(ref tax_path) = args.npi_taxonomy {
        let tax_paths: Vec<PathBuf> = (0..args.shards)
            .map(|s| shard_path(&args.work_dir, "tax", s))
            .collect();
        let tax_pool = ShardFilePool::create(&tax_paths)?;
        let tax_chunks = plan_tsv_chunks(
            std::slice::from_ref(tax_path),
            target_ingest_chunks,
            MIN_PARALLEL_INGEST_CHUNK_BYTES,
        )?;
        let tax_counts: Result<Vec<u64>, io::Error> = tax_chunks
            .par_iter()
            .map(|chunk| {
                let mut local_bufs = LocalShardBuffers::new(args.shards, LOCAL_SHARD_FLUSH_BYTES);
                let mut parsed_states: Vec<[u8; 2]> = Vec::new();
                let mut accepted = 0u64;
                for_each_tsv_line(chunk, |line| {
                    let (cols, col_count) = split_tsv_fixed::<3>(line);
                    if col_count < 2 {
                        return Ok(());
                    }
                    let Some(npi) = pg_field_fast(cols[0]).and_then(|s| s.parse::<u64>().ok())
                    else {
                        return Ok(());
                    };
                    let is_telehealth = pg_field_fast(cols[1])
                        .is_some_and(|v| matches!(v, "t" | "true" | "TRUE" | "1"));
                    parsed_states.clear();
                    if col_count >= 3
                        && let Some(raw_states) = pg_unescape_cow(cols[2])
                    {
                        parse_pri_lic_states_csv(raw_states.as_ref(), &mut parsed_states);
                    }
                    if !is_telehealth && parsed_states.is_empty() {
                        return Ok(());
                    }
                    let sh = (npi as usize) % args.shards;
                    write_tax_rec(
                        local_bufs.buffer_mut(sh),
                        npi,
                        is_telehealth,
                        &parsed_states,
                    )?;
                    local_bufs.maybe_flush(sh, &tax_pool)?;
                    accepted += 1;
                    Ok(())
                })?;
                local_bufs.flush_all(&tax_pool)?;
                Ok(accepted)
            })
            .collect();
        tax_pool.flush_all()?;
        let tax_total: u64 = tax_counts?.into_iter().sum();
        eprintln!(
            "[{:.1}s] partitioned {} npi_taxonomy rows",
            t0.elapsed().as_secs_f64(),
            tax_total
        );
    }

    // 2. Partition FHIR & MRF payer pairs into K binary shards & gather raw sample pairs in parallel.
    let payer_paths: Vec<PathBuf> = (0..args.shards)
        .map(|s| shard_path(&args.work_dir, "payer", s))
        .collect();
    let payer_pool = ShardFilePool::create(&payer_paths)?;
    let interner_lock = RwLock::new(interner);
    let mut sample_fhir_raw: HashMap<u64, Vec<(u64, u32, u16)>> = HashMap::new();
    let mut sample_mrf_raw: HashMap<u64, Vec<(u64, u32, u16)>> = HashMap::new();
    let mut total_fhir_rows_in = 0u64;
    let mut fhir_rows_accepted = 0u64;
    let mut fhir_rows_excluded_mailbox = 0u64;
    let mut fhir_rows_excluded_stale_source = 0u64;
    let mut fhir_rows_skipped = 0u64;
    let mut total_mrf_rows_in = 0u64;
    let mut mrf_rows_accepted = 0u64;
    let mut mrf_rows_excluded_mailbox = 0u64;
    let mut mrf_rows_skipped = 0u64;

    // Expected FHIR TSV (7 cols):
    // 0:npi, 1:first_line, 2:second_line, 3:postal_code, 4:premise_key, 5:address_key, 6:source_id
    if !args.fhir.is_empty() {
        let fhir_chunks = plan_tsv_chunks(
            &args.fhir,
            target_ingest_chunks,
            MIN_PARALLEL_INGEST_CHUNK_BYTES,
        )?;

        struct FhirChunkAcc {
            total_in: u64,
            accepted: u64,
            mailbox: u64,
            stale: u64,
            skipped: u64,
            sample_fhir: HashMap<u64, Vec<(u64, u32, u16)>>,
            sample_bldg: HashMap<u64, String>,
        }

        let fhir_accs: Result<Vec<FhirChunkAcc>, io::Error> = fhir_chunks
            .par_iter()
            .map(|chunk| {
                let mut local_bufs = LocalShardBuffers::new(args.shards, LOCAL_SHARD_FLUSH_BYTES);
                let mut sig_cache = LocalCompatSigCache::new(&compat_interner_lock);
                let mut fallback_src_cache: HashMap<String, u16> = HashMap::new();
                let mut acc = FhirChunkAcc {
                    total_in: 0,
                    accepted: 0,
                    mailbox: 0,
                    stale: 0,
                    skipped: 0,
                    sample_fhir: HashMap::new(),
                    sample_bldg: HashMap::new(),
                };
                for_each_tsv_line(chunk, |line| {
                    acc.total_in += 1;
                    let (cols, col_count) = split_tsv_fixed::<7>(line);
                    if col_count < 7 {
                        acc.skipped += 1;
                        return Ok(());
                    }
                    let Some(npi) = pg_field_fast(cols[0]).and_then(|s| s.parse::<u64>().ok())
                    else {
                        acc.skipped += 1;
                        return Ok(());
                    };
                    let Some(source_id_cow) = pg_unescape_cow(cols[6]) else {
                        acc.skipped += 1;
                        return Ok(());
                    };
                    let source_id = source_id_cow.as_ref();
                    if dropped_fhir_sources.contains(source_id) {
                        acc.stale += 1;
                        return Ok(());
                    }
                    let first_line = pg_unescape_cow(cols[1]);
                    let second_line = pg_unescape_cow(cols[2]);
                    if is_mailbox_lines(first_line.as_deref(), second_line.as_deref()) {
                        acc.mailbox += 1;
                        return Ok(());
                    }
                    let postal_code = pg_unescape_cow(cols[3]);
                    let fallback = pg_field_fast(cols[4]).or_else(|| pg_field_fast(cols[5]));
                    let (Some(raw_bk), raw_compat_sig) =
                        normalize_building_key_and_compat_with_line2(
                            first_line.as_deref(),
                            second_line.as_deref(),
                            postal_code.as_deref(),
                            fallback,
                        )
                    else {
                        acc.skipped += 1;
                        return Ok(());
                    };
                    let bk = aliases.key(npi, &raw_bk);
                    let effective_compat_sig = if bk != raw_bk.as_str() {
                        alias_normalize_compat_sig(&raw_compat_sig, &raw_bk, bk)
                    } else {
                        raw_compat_sig
                    };
                    let (pid, is_first_party_operator) =
                        if let Some(&(id, is_fp)) = fhir_src_map.get(source_id) {
                            (id, is_fp)
                        } else if let Some(&id) = fallback_src_cache.get(source_id) {
                            (id, false)
                        } else {
                            let p = normalize_payer_parent_key(Some(source_id), None, None);
                            let id = intern_parent_shared(&interner_lock, p)?;
                            fallback_src_cache.insert(source_id.to_owned(), id);
                            (id, false)
                        };
                    let base_bldg_hash = xxh3_64(bk.as_bytes());
                    let compat_sig_id = sig_cache.intern(&effective_compat_sig);
                    let office_key = street_office_key(cols[5], "street", false);
                    let sh = (npi as usize) % args.shards;
                    write_payer_rec(
                        local_bufs.buffer_mut(sh),
                        PayerRec {
                            npi,
                            channel: b'f',
                            parent_id: pid,
                            base_bldg_hash,
                            bldg_hash: base_bldg_hash,
                            compat_sig_id,
                            office_key,
                            is_first_party_operator,
                        },
                    )?;
                    local_bufs.maybe_flush(sh, &payer_pool)?;
                    acc.accepted += 1;
                    if should_sample && npi % args.sample_mod == 0 {
                        acc.sample_bldg
                            .entry(base_bldg_hash)
                            .or_insert_with(|| bk.to_owned());
                        acc.sample_fhir.entry(npi).or_default().push((
                            base_bldg_hash,
                            compat_sig_id,
                            pid,
                        ));
                    }
                    Ok(())
                })?;
                local_bufs.flush_all(&payer_pool)?;
                Ok(acc)
            })
            .collect();

        for acc in fhir_accs? {
            total_fhir_rows_in += acc.total_in;
            fhir_rows_accepted += acc.accepted;
            fhir_rows_excluded_mailbox += acc.mailbox;
            fhir_rows_excluded_stale_source += acc.stale;
            fhir_rows_skipped += acc.skipped;
            merge_sample_bldg_keys(&mut sample_bldg_keys, acc.sample_bldg);
            for (npi, rows) in acc.sample_fhir {
                sample_fhir_raw.entry(npi).or_default().extend(rows);
            }
        }
        eprintln!(
            "[{:.1}s] partitioned {} FHIR rows ({} accepted, {} mailbox, {} stale, {} skipped)",
            t0.elapsed().as_secs_f64(),
            total_fhir_rows_in,
            fhir_rows_accepted,
            fhir_rows_excluded_mailbox,
            fhir_rows_excluded_stale_source,
            fhir_rows_skipped
        );
    }

    // Expected MRF TSV (8 or 9 cols):
    // 0:npi, 1:first_line, 2:second_line, 3:postal_code, 4:address_key,
    // 5:issuer_id, 6:issuer_name, 7:source_url, 8:premise_key (optional)
    if !args.mrf.is_empty() {
        let mrf_chunks = plan_tsv_chunks(
            &args.mrf,
            target_ingest_chunks,
            MIN_PARALLEL_INGEST_CHUNK_BYTES,
        )?;

        struct MrfChunkAcc {
            total_in: u64,
            accepted: u64,
            mailbox: u64,
            skipped: u64,
            sample_mrf: HashMap<u64, Vec<(u64, u32, u16)>>,
            sample_bldg: HashMap<u64, String>,
        }

        let mrf_accs: Result<Vec<MrfChunkAcc>, io::Error> = mrf_chunks
            .par_iter()
            .map(|chunk| {
                let mut local_bufs = LocalShardBuffers::new(args.shards, LOCAL_SHARD_FLUSH_BYTES);
                let mut sig_cache = LocalCompatSigCache::new(&compat_interner_lock);
                let mut mrf_key_cache: HashMap<u64, (String, String, String, u16)> = HashMap::new();
                let mut acc = MrfChunkAcc {
                    total_in: 0,
                    accepted: 0,
                    mailbox: 0,
                    skipped: 0,
                    sample_mrf: HashMap::new(),
                    sample_bldg: HashMap::new(),
                };
                for_each_tsv_line(chunk, |line| {
                    acc.total_in += 1;
                    let (cols, col_count) = split_tsv_fixed::<9>(line);
                    if col_count < 8 {
                        acc.skipped += 1;
                        return Ok(());
                    }
                    let Some(npi) = pg_field_fast(cols[0]).and_then(|s| s.parse::<u64>().ok())
                    else {
                        acc.skipped += 1;
                        return Ok(());
                    };
                    let first_line = pg_unescape_cow(cols[1]);
                    let second_line = pg_unescape_cow(cols[2]);
                    if is_mailbox_lines(first_line.as_deref(), second_line.as_deref()) {
                        acc.mailbox += 1;
                        return Ok(());
                    }
                    let postal_code = pg_unescape_cow(cols[3]);
                    let fallback = (col_count >= 9)
                        .then(|| pg_field_fast(cols[8]))
                        .flatten()
                        .or_else(|| pg_field_fast(cols[4]));
                    let (Some(raw_bk), raw_compat_sig) =
                        normalize_building_key_and_compat_with_line2(
                            first_line.as_deref(),
                            second_line.as_deref(),
                            postal_code.as_deref(),
                            fallback,
                        )
                    else {
                        acc.skipped += 1;
                        return Ok(());
                    };
                    let bk = aliases.key(npi, &raw_bk);
                    let effective_compat_sig = if bk != raw_bk.as_str() {
                        alias_normalize_compat_sig(&raw_compat_sig, &raw_bk, bk)
                    } else {
                        raw_compat_sig
                    };
                    let raw_issuer_id = cols[5];
                    let raw_issuer_name = cols[6];
                    let raw_source_url = cols[7];
                    let raw_hash = hash_mrf_raw_key(raw_issuer_id, raw_issuer_name, raw_source_url);
                    let pid = if let Some((k0, k1, k2, id)) = mrf_key_cache.get(&raw_hash)
                        && k0 == raw_issuer_id
                        && k1 == raw_issuer_name
                        && k2 == raw_source_url
                    {
                        *id
                    } else {
                        let issuer_id_cow = pg_unescape_cow(raw_issuer_id);
                        let issuer_id = issuer_id_cow.as_deref().unwrap_or("");
                        let issuer_name = pg_unescape_cow(raw_issuer_name);
                        let issuer_name_str =
                            issuer_name.as_deref().unwrap_or("").trim_matches(' ');
                        let source_url = pg_unescape_cow(raw_source_url);
                        let source_url_str = source_url.as_deref().unwrap_or("");
                        let (reg_company, reg_group) = issuer_parents
                            .get(issuer_id)
                            .map(|(c, g)| (c.trim_matches(' '), g.trim_matches(' ')))
                            .unwrap_or(("", ""));
                        let effective_org = if !issuer_name_str.is_empty()
                            && !issuer_name_str.bytes().all(|b| b.is_ascii_digit())
                        {
                            issuer_name_str
                        } else if !reg_company.is_empty() {
                            reg_company
                        } else if !issuer_name_str.is_empty() {
                            issuer_name_str
                        } else {
                            issuer_id
                        };
                        let effective_group = if !reg_group.is_empty() {
                            Some(reg_group)
                        } else if !reg_company.is_empty() {
                            Some(reg_company)
                        } else {
                            None
                        };
                        let p = normalize_payer_parent_key(
                            Some(effective_org),
                            Some(source_url_str),
                            effective_group,
                        );
                        let id = intern_parent_shared(&interner_lock, p)?;
                        if mrf_key_cache.len() < 65_536 {
                            mrf_key_cache.insert(
                                raw_hash,
                                (
                                    raw_issuer_id.to_owned(),
                                    raw_issuer_name.to_owned(),
                                    raw_source_url.to_owned(),
                                    id,
                                ),
                            );
                        }
                        id
                    };
                    let base_bldg_hash = xxh3_64(bk.as_bytes());
                    let compat_sig_id = sig_cache.intern(&effective_compat_sig);
                    let office_key = street_office_key(cols[4], "street", false);
                    let sh = (npi as usize) % args.shards;
                    write_payer_rec(
                        local_bufs.buffer_mut(sh),
                        PayerRec {
                            npi,
                            channel: b'm',
                            parent_id: pid,
                            base_bldg_hash,
                            bldg_hash: base_bldg_hash,
                            compat_sig_id,
                            office_key,
                            is_first_party_operator: false,
                        },
                    )?;
                    local_bufs.maybe_flush(sh, &payer_pool)?;
                    acc.accepted += 1;
                    if should_sample && npi % args.sample_mod == 0 {
                        acc.sample_bldg
                            .entry(base_bldg_hash)
                            .or_insert_with(|| bk.to_owned());
                        acc.sample_mrf.entry(npi).or_default().push((
                            base_bldg_hash,
                            compat_sig_id,
                            pid,
                        ));
                    }
                    Ok(())
                })?;
                local_bufs.flush_all(&payer_pool)?;
                Ok(acc)
            })
            .collect();

        for acc in mrf_accs? {
            total_mrf_rows_in += acc.total_in;
            mrf_rows_accepted += acc.accepted;
            mrf_rows_excluded_mailbox += acc.mailbox;
            mrf_rows_skipped += acc.skipped;
            merge_sample_bldg_keys(&mut sample_bldg_keys, acc.sample_bldg);
            for (npi, rows) in acc.sample_mrf {
                sample_mrf_raw.entry(npi).or_default().extend(rows);
            }
        }
        eprintln!(
            "[{:.1}s] partitioned {} MRF rows ({} accepted, {} mailbox, {} skipped, {} distinct parent keys)",
            t0.elapsed().as_secs_f64(),
            total_mrf_rows_in,
            mrf_rows_accepted,
            mrf_rows_excluded_mailbox,
            mrf_rows_skipped,
            interner_lock.read().unwrap().names.len()
        );
    }
    payer_pool.flush_all()?;
    let compat_interner = compat_interner_lock.into_inner().unwrap();
    let mut interner = interner_lock.into_inner().unwrap();
    if let Some(ref entries) = pinned_stats {
        for entry in entries {
            interner.intern(entry.parent_key.clone())?;
            if let Some(ref canon) = entry.canonical_parent_key {
                interner.intern(canon.clone())?;
            }
            interner.intern(entry.family_key.clone())?;
        }
    }
    if let Some(ref captive_entries) = pinned_captive {
        for entry in captive_entries {
            interner.intern(entry.family_key.clone())?;
        }
    }
    let parent_remap = interner.canonicalize_alphabetical();
    let default_fhir_rel = quantize_reliability_for_storage(SourceReliability::default_fhir());
    let default_mrf_rel = quantize_reliability_for_storage(SourceReliability::default_mrf());
    let is_pinned = pinned_stats.is_some();
    let mut calib = if let Some(ref entries) = pinned_stats {
        drop(sample_stage_raw);
        drop(sample_fhir_raw);
        drop(sample_mrf_raw);
        drop(sample_bldg_keys);
        let state = build_pinned_calibration(
            entries,
            pinned_captive.as_deref(),
            &interner,
            default_fhir_rel,
            default_mrf_rel,
        );
        eprintln!(
            "[{:.1}s] loaded pinned calibration ({} entries, {} clone merges, {} echo mappings, {} captive buildings)",
            t0.elapsed().as_secs_f64(),
            entries.len(),
            state.clone_map_f.len() + state.clone_map_m.len(),
            state.family_of.len(),
            state.captive_lookup.len()
        );
        state
    } else {
        for rows in sample_fhir_raw.values_mut() {
            for r in rows.iter_mut() {
                r.2 = parent_remap[r.2 as usize];
            }
        }
        for rows in sample_mrf_raw.values_mut() {
            for r in rows.iter_mut() {
                r.2 = parent_remap[r.2 as usize];
            }
        }

        // 2b. Resolve site-compatibility splits on the calibration sample before clone/EM fitting.
        let (sample_anchors, mut sample_fhir, mut sample_mrf) = resolve_sample_sites(
            sample_stage_raw,
            sample_fhir_raw,
            sample_mrf_raw,
            &sample_bldg_keys,
            &compat_interner,
        );
        drop(sample_bldg_keys);

        // 3. Unsupervised clone clustering on non-anchor sample pairs (within channel).
        sample_fhir.sort_unstable();
        sample_fhir.dedup();
        sample_mrf.sort_unstable();
        sample_mrf.dedup();

        let mut rare_f: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
        for &(npi, bh, pid) in &sample_fhir {
            let Some(bmap) = sample_anchors.get(&npi) else {
                continue;
            };
            if !bmap.get(&bh).is_some_and(|m| m.is_any_anchor()) {
                rare_f.entry(pid).or_default().push((npi, bh));
            }
        }
        let mut rare_m: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
        for &(npi, bh, pid) in &sample_mrf {
            let Some(bmap) = sample_anchors.get(&npi) else {
                continue;
            };
            if !bmap.get(&bh).is_some_and(|m| m.is_any_anchor()) {
                rare_m.entry(pid).or_default().push((npi, bh));
            }
        }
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
        for &(npi, bh, pid) in &sample_fhir {
            let Some(bmap) = sample_anchors.get(&npi) else {
                continue;
            };
            if !bmap.get(&bh).is_some_and(|m| m.is_any_anchor()) {
                non_anchor_by_parent.entry(pid).or_default().push((npi, bh));
            }
        }
        for &(npi, bh, pid) in &sample_mrf {
            let Some(bmap) = sample_anchors.get(&npi) else {
                continue;
            };
            if !bmap.get(&bh).is_some_and(|m| m.is_any_anchor()) {
                non_anchor_by_parent.entry(pid).or_default().push((npi, bh));
            }
        }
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
        let mut sf_by_npi: HashMap<u64, Vec<(u64, u16)>> = HashMap::new();
        let mut sf_pair_counts: HashMap<u16, (u64, HashSet<u64>)> = HashMap::new();
        for &(npi, bh, pid) in &sample_fhir {
            sf_by_npi.entry(npi).or_default().push((bh, pid));
            let e = sf_pair_counts.entry(pid).or_insert((0, HashSet::new()));
            e.0 += 1;
            e.1.insert(npi);
        }
        let mut sm_by_npi: HashMap<u64, Vec<(u64, u16)>> = HashMap::new();
        let mut sm_pair_counts: HashMap<u16, (u64, HashSet<u64>)> = HashMap::new();
        for &(npi, bh, pid) in &sample_mrf {
            sm_by_npi.entry(npi).or_default().push((bh, pid));
            let e = sm_pair_counts.entry(pid).or_insert((0, HashSet::new()));
            e.0 += 1;
            e.1.insert(npi);
        }
        let sample_f_avg: HashMap<u16, (f64, u64)> = sf_pair_counts
            .into_iter()
            .map(|(k, (tot, ns))| {
                let n = ns.len().max(1) as u64;
                (k, (tot as f64 / n as f64, n * args.sample_mod))
            })
            .collect();
        let sample_m_avg: HashMap<u16, (f64, u64)> = sm_pair_counts
            .into_iter()
            .map(|(k, (tot, ns))| {
                let n = ns.len().max(1) as u64;
                (k, (tot as f64 / n as f64, n * args.sample_mod))
            })
            .collect();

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
    };
    if !is_pinned {
        let small_fitted =
            run_small_source_calibration_pass(&args, &parent_remap, &compat_interner, &mut calib)?;
        eprintln!(
            "[{:.1}s] Pass 1B fitted {} small sources (< {} NPIs) against frozen base posteriors",
            t0.elapsed().as_secs_f64(),
            small_fitted,
            SMALL_SOURCE_MAX_NPIS
        );
        run_v14_exclusivity_and_route_b_pass(
            &args,
            &parent_remap,
            &compat_interner,
            &interner.names,
            (default_fhir_rel, default_mrf_rel),
            &mut calib,
        )?;
        eprintln!(
            "[{:.1}s] Pass 1C computed exclusivity for {} sources and discovered {} Route B captive buildings",
            t0.elapsed().as_secs_f64(),
            calib.source_avg_other_map.len(),
            calib.captive_buildings_out.len()
        );
    }
    let CalibrationState {
        em,
        clone_map_f,
        clone_map_m,
        covered_states_map,
        family_of,
        echo_edges,
        blocked_echo_family_merges,
        source_avg_other_map,
        captive_lookup,
        captive_buildings_out,
    } = calib;

    // 4. Score all K shards in parallel via Rayon and stream outputs safely.
    let scores_file = match args.scores_out {
        Some(ref p) => Some(Mutex::new(BufWriter::with_capacity(
            2 * 1024 * 1024,
            File::create(p)?,
        ))),
        None => None,
    };
    if let Some(ref dir) = args.scores_shards_dir {
        fs::create_dir_all(dir)?;
    }
    let credits_file = match args.credits_out {
        Some(ref p) => Some(Mutex::new(BufWriter::with_capacity(
            2 * 1024 * 1024,
            File::create(p)?,
        ))),
        None => None,
    };
    let parent_names = &interner.names;

    struct ShardAgg {
        tier_counts: [u64; 5],
        ge_45: u64,
        credit_rows: u64,
    }

    let shard_results: Result<Vec<ShardAgg>, io::Error> = (0..args.shards)
        .into_par_iter()
        .map(|sh| {
            let mut srows = read_stage_shard(&shard_path(&args.work_dir, "stage", sh))?;
            if srows.is_empty() {
                return Ok(ShardAgg {
                    tier_counts: [0; 5],
                    ge_45: 0,
                    credit_rows: 0,
                });
            }
            let mut shard_scores_writer = match args.scores_shards_dir {
                Some(ref dir) => Some(BufWriter::with_capacity(
                    1024 * 1024,
                    File::create(dir.join(format!("scores_{sh:03}.tsv")))?,
                )),
                None => None,
            };
            let mut prows = read_payer_shard(&shard_path(&args.work_dir, "payer", sh))?;
            let mut trows = if args.npi_taxonomy.is_some() {
                read_tax_shard(&shard_path(&args.work_dir, "tax", sh))?
            } else {
                Vec::new()
            };
            for p in &mut prows {
                p.parent_id = parent_remap[p.parent_id as usize];
                if p.channel == b'f' {
                    if let Some(&c) = clone_map_f.get(&p.parent_id) {
                        p.parent_id = c;
                    }
                } else if let Some(&c) = clone_map_m.get(&p.parent_id) {
                    p.parent_id = c;
                }
            }
            srows.sort_unstable_by(|a, b| {
                a.npi
                    .cmp(&b.npi)
                    .then_with(|| a.base_bldg_hash.cmp(&b.base_bldg_hash))
                    .then_with(|| a.location_key.cmp(&b.location_key))
                    .then_with(|| a.compat_sig_id.cmp(&b.compat_sig_id))
                    .then_with(|| a.flags.cmp(&b.flags))
            });
            prows.sort_unstable_by(|a, b| {
                a.npi
                    .cmp(&b.npi)
                    .then_with(|| a.base_bldg_hash.cmp(&b.base_bldg_hash))
                    .then_with(|| a.channel.cmp(&b.channel))
                    .then_with(|| a.parent_id.cmp(&b.parent_id))
                    .then_with(|| a.compat_sig_id.cmp(&b.compat_sig_id))
                    .then_with(|| a.office_key.cmp(&b.office_key))
            });
            trows.sort_unstable_by_key(|t| t.npi);

            let mut out_scores = Vec::<u8>::with_capacity(1024 * 1024);
            let mut out_credits = Vec::<u8>::with_capacity(512 * 1024);
            let mut tier_counts = [0u64; 5];
            let mut ge_45 = 0u64;
            let mut credit_rows = 0u64;

            let mut confirmed_offices: HashSet<(u64, [u8; 16])> = HashSet::new();
            let mut npi_pri_lic_states: Vec<[u8; 2]> = Vec::new();
            let mut si = 0usize;
            let mut pi = 0usize;
            let mut ti = 0usize;
            while si < srows.len() {
                let npi = srows[si].npi;
                let s_start = si;
                while si < srows.len() && srows[si].npi == npi {
                    si += 1;
                }
                let npi_stage = &mut srows[s_start..si];
                while pi < prows.len() && prows[pi].npi < npi {
                    pi += 1;
                }
                let p_start = pi;
                while pi < prows.len() && prows[pi].npi == npi {
                    pi += 1;
                }
                let npi_payer = &mut prows[p_start..pi];
                while ti < trows.len() && trows[ti].npi < npi {
                    ti += 1;
                }
                let mut is_telehealth_spec = false;
                npi_pri_lic_states.clear();
                while ti < trows.len() && trows[ti].npi == npi {
                    is_telehealth_spec |= trows[ti].is_telehealth;
                    for &st in &trows[ti].pri_lic_states {
                        if !npi_pri_lic_states.contains(&st) {
                            npi_pri_lic_states.push(st);
                        }
                    }
                    ti += 1;
                }

                // Resolve site-compatibility splits before grouping, fanout, and exact-office support.
                resolve_npi_sites(npi_stage, npi_payer, &compat_interner);
                npi_stage.sort_unstable_by(|a, b| {
                    a.bldg_hash
                        .cmp(&b.bldg_hash)
                        .then_with(|| a.location_key.cmp(&b.location_key))
                });
                npi_payer.sort_unstable_by(|a, b| {
                    a.channel
                        .cmp(&b.channel)
                        .then_with(|| a.parent_id.cmp(&b.parent_id))
                        .then_with(|| a.bldg_hash.cmp(&b.bldg_hash))
                        .then_with(|| a.office_key.cmp(&b.office_key))
                });

                // Exact office anchors are strictly scoped to (resolved_site_hash, office_key).
                // Primary and CMS Doctors office anchors are added only after revocation evaluation.
                confirmed_offices.clear();
                let is_org = npi_stage
                    .iter()
                    .any(|r| (r.flags & FLAG_IS_MAIL) == 0 && (r.flags & FLAG_IS_ORG) != 0);
                let has_recent_registry = npi_stage
                    .iter()
                    .any(|r| (r.flags & FLAG_RECENT_REGISTRY) != 0);
                let is_stale_60m_registry = npi_stage
                    .iter()
                    .any(|r| (r.flags & FLAG_STALE_60M_REGISTRY) != 0);
                let has_recent_registry_12m = npi_stage
                    .iter()
                    .any(|r| (r.flags & FLAG_RECENT_REGISTRY_12M) != 0);
                let has_recent_registry_6m = npi_stage
                    .iter()
                    .any(|r| (r.flags & FLAG_RECENT_REGISTRY_6M) != 0);
                // Build per-site summary for non-mail stage rows.
                let mut bmetas: Vec<BldgMeta<'_>> = Vec::new();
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

                // Deduplicate (channel, parent_id, bldg_hash) for site counts while
                // tracking site-scoped exact-office payer sets separately.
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

                let mut exact_office_payers: HashMap<(u64, [u8; 16]), HashSet<u16>> =
                    HashMap::new();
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
                        let states = npi_payer_states.entry((p.channel, p.parent_id)).or_default();
                        if !states.contains(&st) {
                            states.push(st);
                        }
                    }
                }

                let mut active_payer_idx: HashMap<(u8, u16), usize> =
                    HashMap::with_capacity(fhir_nlocs.len() + mrf_nlocs.len());
                let mut active_payers: Vec<V11ActivePayer> =
                    Vec::with_capacity(fhir_nlocs.len() + mrf_nlocs.len());
                let mut sorted_fhir_pids: Vec<u16> = fhir_nlocs.keys().copied().collect();
                sorted_fhir_pids.sort_unstable();
                for pid in sorted_fhir_pids {
                    let rel = em.fhir.get(&pid).copied().unwrap_or(default_fhir_rel);
                    let fam = family_of.get(&pid).copied().unwrap_or(pid);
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
                    let rel = em.mrf.get(&pid).copied().unwrap_or(default_mrf_rel);
                    let fam = family_of.get(&pid).copied().unwrap_or(pid);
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

                #[derive(Default, Clone, Copy)]
                struct BldgPayerAgg {
                    f_cnt: u32,
                    m_cnt: u32,
                    positive_family_count: u32,
                    f_cred: f64,
                    m_cred: f64,
                    min_nlocs: u32,
                }
                let mut baggs = vec![BldgPayerAgg::default(); bmetas.len()];
                let mut bldg_positive_parents: Vec<HashSet<u16>> =
                    vec![HashSet::new(); bmetas.len()];
                let mut bldg_present_indices: Vec<Vec<usize>> = vec![Vec::new(); bmetas.len()];
                let mut bldg_present_tuples: Vec<Vec<(u8, u16, u16)>> =
                    vec![Vec::new(); bmetas.len()];
                let mut bldg_positive_tuples: Vec<Vec<(u8, u16, u16)>> =
                    vec![Vec::new(); bmetas.len()];

                let mut f_credit_terms: Vec<(f64, &str)> = Vec::new();
                let mut m_credit_terms: Vec<(f64, &str)> = Vec::new();
                let mut bldg_pos_fams: HashSet<u16> = HashSet::new();
                for bidx in 0..bmetas.len() {
                    let agg = &mut baggs[bidx];
                    f_credit_terms.clear();
                    m_credit_terms.clear();
                    bldg_pos_fams.clear();
                    for &(ch, present_ids) in &[
                        (b'f', &bldg_f_parents[bidx]),
                        (b'm', &bldg_m_parents[bidx]),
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

                let bldg_captivities = compute_npi_bldg_captivities(
                    &bmetas,
                    &bldg_present_indices,
                    &active_payers,
                    &bldg_fp_obs,
                    &captive_lookup,
                    &source_avg_other_map,
                    parent_names,
                );
                let has_any_captive = bldg_captivities.iter().any(|c| c.alpha_b > 0.0);
                let v14_present_indices = if has_any_captive {
                    bldg_present_indices.clone()
                } else {
                    Vec::new()
                };

                let is_regionally_skipped = |ch: u8, pid: u16, st: [u8; 2]| -> bool {
                    if st == [0, 0] {
                        return false;
                    }
                    let Some(cov) = covered_states_map.get(&(ch, pid)) else {
                        return false;
                    };
                    let rel = if ch == b'f' {
                        em.fhir.get(&pid).copied().unwrap_or(default_fhir_rel)
                    } else {
                        em.mrf.get(&pid).copied().unwrap_or(default_mrf_rel)
                    };
                    let npi_st = npi_payer_states
                        .get(&(ch, pid))
                        .map_or(&[][..], Vec::as_slice);
                    should_skip_regional_silence(st, cov, rel.n_npis, npi_st)
                };

                let revoke_stale_pri = if is_org || !has_pri_any || has_recent_registry {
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
                            positive_family_count: baggs[i].positive_family_count,
                            present_payers: std::mem::take(&mut bldg_present_tuples[i]),
                            positive_payers: std::mem::take(&mut bldg_positive_tuples[i]),
                        })
                        .collect();
                    evaluate_stale_primary_revocation_v11(
                        &V11RevokeStalePrimaryInput {
                            buildings: &revoke_metas,
                            is_organization: is_org,
                            has_recent_registry_activity: has_recent_registry,
                            is_stale_60m_registry,
                        },
                        is_regionally_skipped,
                    )
                };
                let stale_doc_flags = if is_org
                    || revoke_stale_pri
                    || is_telehealth_spec
                    || !has_recent_registry_12m
                    || npi_pri_lic_states.is_empty()
                    || !has_pri_any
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
                            positive_family_count: baggs[i].positive_family_count,
                        })
                        .collect();
                    evaluate_stale_doc_revocation_v13(&V13RevokeStaleDocInput {
                        buildings: &doc_metas,
                        is_organization: is_org,
                        revoke_stale_pri,
                        is_telehealth_specialty: is_telehealth_spec,
                        has_recent_registry_6m,
                        has_recent_registry_12m,
                        primary_license_states: &npi_pri_lic_states,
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
                    for r in &npi_stage[bm.stage_start..bm.stage_end] {
                        if (r.flags & FLAG_IS_MAIL) != 0 {
                            continue;
                        }
                        let is_confirmed = (allow_pri && (r.flags & FLAG_IS_PRIMARY) != 0)
                            || (allow_doc && (r.flags & FLAG_IS_CMS_DOC) != 0);
                        if is_confirmed
                            && let Some(key) = r.office_key
                        {
                            confirmed_offices.insert((bm.bh, key));
                        }
                    }
                }
                let eff_has_pri_any = has_pri_any && !revoke_stale_pri;

                let anchor_candidates: Vec<DistanceAnchorCandidate> = bmetas
                    .iter()
                    .enumerate()
                    .map(|(i, bm)| DistanceAnchorCandidate {
                        has_pri: bm.has_pri,
                        has_recent_pri: bm.has_recent_pri,
                        has_doc: eff_has_doc[i],
                        has_pecos: bm.has_pecos,
                        positive_payer_count: baggs[i].positive_family_count,
                        geo: bm.geo,
                    })
                    .collect();
                let (anchor_geos, is_anchor_flags, drop_stale_pri) =
                    select_distance_anchors_v10(&anchor_candidates, revoke_stale_pri);
                let active_anchor_states: Vec<[u8; 2]> = if drop_stale_pri {
                    let mut states = Vec::new();
                    for (i, bm) in bmetas.iter().enumerate() {
                        if is_anchor_flags[i] && bm.state != [0, 0] && !states.contains(&bm.state) {
                            states.push(bm.state);
                        }
                    }
                    if states.is_empty() {
                        let has_corr_doc = bmetas.iter().enumerate().any(|(i, _)| {
                            eff_has_doc[i]
                                && baggs[i].positive_family_count
                                    >= ANCHOR_CORROBORATION_MIN_PAYERS
                        });
                        for (i, bm) in bmetas.iter().enumerate() {
                            let qual = baggs[i].positive_family_count
                                >= ANCHOR_CORROBORATION_MIN_PAYERS
                                && if has_corr_doc {
                                    eff_has_doc[i]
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
                    primary_states.clone()
                };

                let v11_inputs: Vec<V11BuildingInput> = bmetas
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
                            has_cms_doctors: eff_has_doc[i],
                            has_pecos_ffs: bm.has_pecos,
                            eff_has_nppes_primary: bm.has_pri && !revoke_stale_pri,
                            has_recent_nppes_primary: bm.has_recent_pri,
                            has_street_row: bm.has_street_row,
                            state: bm.state,
                            distance_to_anchor_miles: dist,
                            is_distance_anchor: is_anchor,
                            moved_out_of_state: moved_oos,
                            present_payer_indices: std::mem::take(&mut bldg_present_indices[i]),
                        }
                    })
                    .collect();

                let b_scores = score_npi_v11(
                    &v11_inputs,
                    &active_payers,
                    eff_n_doc_bldgs,
                    n_pecos_bldgs,
                    eff_has_pri_any,
                    is_org,
                    is_regionally_skipped,
                );

                let v14_candidate = if has_any_captive {
                    let v14_flags = V14PassNpiFlags {
                        is_org,
                        should_revoke_stale_pri: revoke_stale_pri,
                        is_telehealth_spec,
                        has_recent_registry,
                        has_recent_registry_6m,
                        has_recent_registry_12m,
                        has_pri_any,
                        n_pecos_bldgs,
                        pri_lic_states: &npi_pri_lic_states,
                        primary_states: &primary_states,
                    };
                    Some(score_npi_v14_pass(
                        &V14PassInputs {
                            bmetas: &bmetas,
                            npi_stage,
                            bldg_captivities: &bldg_captivities,
                            bldg_present_indices: &v14_present_indices,
                            bldg_positive_parents: &bldg_positive_parents,
                            exact_office_payers: &exact_office_payers,
                            active_payers: &active_payers,
                            flags: &v14_flags,
                        },
                        is_regionally_skipped,
                    ))
                } else {
                    None
                };

                let mut payer_logits: Vec<BTreeMap<&str, f64>> =
                    vec![BTreeMap::new(); bmetas.len()];
                if let Some((ref v14_scores, _)) = v14_candidate {
                    if credits_file.is_some() {
                        credit_rows += emit_v14_diagnostic_credits(
                            npi,
                            &bmetas,
                            &b_scores,
                            v14_scores,
                            &bldg_captivities,
                            parent_names,
                            &mut out_credits,
                        )?;
                    }
                } else {
                    for (i, bm) in bmetas.iter().enumerate() {
                        let pre_suite_z = b_scores[i].pre_suite_logit;
                        for &(ch, pid, debit) in &b_scores[i].complete_debits {
                            let pname = &parent_names[pid as usize];
                            let credit = ceil_conservative_debit_6(pre_suite_z, debit);
                            payer_logits[i].insert(pname.as_str(), credit);
                            if credits_file.is_some() {
                                write!(&mut out_credits, "{npi}\t")?;
                                write_pg_escaped(&mut out_credits, bm.bk)?;
                                out_credits.write_all(b"\t")?;
                                write_pg_escaped(&mut out_credits, pname)?;
                                writeln!(&mut out_credits, "\t{}\t{credit:.6}", char::from(ch))?;
                                credit_rows += 1;
                            }
                        }
                    }
                }

                // Evaluate per-site typed subpremise conflicts and sole LOO pivotal parents.
                let suite_decisions: Vec<HashMap<[u8; 16], SuiteConflictDecision>> = bmetas
                    .iter()
                    .enumerate()
                    .map(|(bidx, bm)| {
                        build_site_suite_decisions(
                            &npi_stage[bm.stage_start..bm.stage_end],
                            bm.bh,
                            &confirmed_offices,
                            &exact_office_payers,
                            &bldg_positive_parents[bidx],
                        )
                    })
                    .collect();

                // Emit one COPY TSV line per stage row (including explicit reset on type='mail'/mailbox).
                for r in npi_stage.iter() {
                    let is_mail = (r.flags & FLAG_IS_MAIL) != 0;
                    let row_sig = if !r.resolved_sig.is_empty() {
                        r.resolved_sig.as_str()
                    } else {
                        compat_interner.get(r.compat_sig_id)
                    };
                    let is_hosp = !is_mail
                        && (aliases
                            .hospital_sigs
                            .get(&(npi, r.base_bldg_hash))
                            .is_some_and(|sigs| {
                                sigs.is_empty()
                                    || row_sig.is_empty()
                                    || sigs
                                        .iter()
                                        .any(|hsig| compat_signatures_compatible(hsig, row_sig))
                            })
                            || hospital_sigs.get(&r.base_bldg_hash).is_some_and(|sigs| {
                                sigs.is_empty()
                                    || row_sig.is_empty()
                                    || sigs
                                        .iter()
                                        .any(|hsig| compat_signatures_compatible(hsig, row_sig))
                            }));
                    let (d_tot, d_f, d_m, fc, mc, min_nl, logit_val, score, tier, logits) =
                        if is_mail {
                            (
                                0u32,
                                0u32,
                                0u32,
                                0.0,
                                0.0,
                                0u32,
                                -15.0_f64,
                                0i16,
                                1i16,
                                "{}".to_owned(),
                            )
                        } else {
                            let bidx = bmetas
                                .binary_search_by_key(&r.bldg_hash, |m| m.bh)
                                .unwrap();
                            let agg = baggs[bidx];
                            let bm = &bmetas[bidx];
                            let bscore = &b_scores[bidx];
                            let d_count = agg.f_cnt + agg.m_cnt;
                            let suite_decision = r
                                .office_key
                                .and_then(|key| suite_decisions[bidx].get(&key))
                                .copied()
                                .unwrap_or_default();
                            let (gl, sc, tr, logits_json) =
                                if let Some((ref v14_scores, ref v14_suites)) = v14_candidate {
                                    let v14_suite = r
                                        .office_key
                                        .and_then(|key| v14_suites[bidx].get(&key))
                                        .copied()
                                        .unwrap_or_default();
                                    serialize_v14_merged_row(&V14RowMergeContext {
                                        rec: r,
                                        bm,
                                        v13_score: bscore,
                                        v13_suite: suite_decision,
                                        v14_score: &v14_scores[bidx],
                                        v14_suite,
                                        captivity: bldg_captivities[bidx],
                                        parent_names,
                                    })?
                                } else {
                                    let mut logit = bscore.pre_suite_logit;
                                    if suite_decision.should_dampen {
                                        logit = logit.min(BELOW_DEFAULT_LOGIT);
                                    }
                                    let suite_pivotal_parent = suite_decision
                                        .pivotal_parent_id
                                        .map(|pid| parent_names[pid as usize].as_str());
                                    let (gl, sc, tr) = finalize_row_score(
                                        logit,
                                        false,
                                        (r.flags & FLAG_PREC_UNKNOWN) != 0,
                                        (r.flags & FLAG_PREC_CITY_ZIP) != 0,
                                    );
                                    let is_anchored = bscore.eff_is_anchored;
                                    let emit_unanchored_zero =
                                        !is_anchored && (bm.has_pri || bm.has_doc);
                                    let capped_raw = (logit < bscore.pre_suite_logit)
                                        .then_some(bscore.pre_suite_logit);
                                    let logits_json = serialize_row_payer_logits_with_flags(
                                        &payer_logits[bidx],
                                        is_anchored,
                                        emit_unanchored_zero,
                                        capped_raw,
                                        suite_pivotal_parent,
                                        true,
                                    )?;
                                    (gl, sc, tr, logits_json)
                                };
                            (
                                d_count,
                                agg.f_cnt,
                                agg.m_cnt,
                                agg.f_cred.min(9999.99),
                                agg.m_cred.min(9999.99),
                                agg.min_nlocs,
                                gl,
                                sc,
                                tr,
                                logits_json,
                            )
                        };
                    if !is_mail {
                        let ti = ((tier - 1) as usize).min(4);
                        tier_counts[ti] += 1;
                        if score >= 45 {
                            ge_45 += 1;
                        }
                    }
                    write_pg_escaped(&mut out_scores, &r.location_key)?;
                    out_scores.write_all(b"\t")?;
                    if r.building_key.is_empty() {
                        out_scores.write_all(b"\\N")?;
                    } else {
                        write_pg_escaped(&mut out_scores, &r.building_key)?;
                    }
                    let hosp_s = if is_hosp { "t" } else { "f" };
                    let logit_f32 = logit_val as f32;
                    let fc_out = format_credit_2_pg(fc);
                    let mc_out = format_credit_2_pg(mc);
                    if min_nl > 0 {
                        write!(
                            &mut out_scores,
                            "\t{d_tot}\t{d_f}\t{d_m}\t{fc_out}\t{mc_out}\t{hosp_s}\t{min_nl}\t{logit_f32}\t{score}\t{tier}\t"
                        )?;
                    } else {
                        write!(
                            &mut out_scores,
                            "\t{d_tot}\t{d_f}\t{d_m}\t{fc_out}\t{mc_out}\t{hosp_s}\t\\N\t{logit_f32}\t{score}\t{tier}\t"
                        )?;
                    }
                    write_pg_escaped(&mut out_scores, &logits)?;
                    out_scores.write_all(b"\n")?;
                }

                if out_scores.len() >= 1024 * 1024 {
                    if let Some(ref mut w) = shard_scores_writer {
                        w.write_all(&out_scores)?;
                    } else if let Some(ref sf) = scores_file {
                        let mut guard = sf.lock().unwrap();
                        guard.write_all(&out_scores)?;
                    }
                    out_scores.clear();
                }
                if let Some(ref cf) = credits_file
                    && out_credits.len() >= 1024 * 1024
                {
                    let mut guard = cf.lock().unwrap();
                    guard.write_all(&out_credits)?;
                    out_credits.clear();
                }
            }

            if !out_scores.is_empty() {
                if let Some(ref mut w) = shard_scores_writer {
                    w.write_all(&out_scores)?;
                } else if let Some(ref sf) = scores_file {
                    let mut guard = sf.lock().unwrap();
                    guard.write_all(&out_scores)?;
                }
            }
            if let Some(mut w) = shard_scores_writer {
                w.flush()?;
            }
            if let Some(ref cf) = credits_file
                && !out_credits.is_empty()
            {
                let mut guard = cf.lock().unwrap();
                guard.write_all(&out_credits)?;
            }
            Ok(ShardAgg {
                tier_counts,
                ge_45,
                credit_rows,
            })
        })
        .collect();

    let aggs = shard_results?;
    if let Some(sf) = scores_file {
        sf.into_inner().unwrap().flush()?;
    }
    if let Some(cf) = credits_file {
        cf.into_inner().unwrap().flush()?;
    }

    let mut tier_counts = [0u64; 5];
    let mut ge_45 = 0u64;
    let mut credit_rows = 0u64;
    for a in aggs {
        for (total, delta) in tier_counts.iter_mut().zip(a.tier_counts) {
            *total += delta;
        }
        ge_45 += a.ge_45;
        credit_rows += a.credit_rows;
    }

    if let Some(ref sp) = args.stats_out {
        let counters = StatsReportCounters {
            is_pinned,
            total_stage_rows_in,
            total_stage_rows,
            stage_rows_skipped,
            stage_rows_mailbox,
            credit_rows,
            total_fhir_rows_in,
            fhir_rows_accepted,
            fhir_rows_excluded_mailbox,
            fhir_rows_excluded_stale_source,
            fhir_rows_skipped,
            total_mrf_rows_in,
            mrf_rows_accepted,
            mrf_rows_excluded_mailbox,
            mrf_rows_skipped,
            ge_45,
            tier_counts,
            elapsed_seconds: t0.elapsed().as_secs_f64(),
        };
        let report_calib = CalibrationState {
            em,
            clone_map_f,
            clone_map_m,
            covered_states_map,
            family_of,
            echo_edges,
            blocked_echo_family_merges,
            source_avg_other_map,
            captive_lookup,
            captive_buildings_out,
        };
        write_stats_report(sp, &counters, report_calib, dropped_fhir_sources, &interner)?;
    }

    if !args.keep_work {
        for sh in 0..args.shards {
            let _ = fs::remove_file(shard_path(&args.work_dir, "stage", sh));
            let _ = fs::remove_file(shard_path(&args.work_dir, "payer", sh));
            let _ = fs::remove_file(shard_path(&args.work_dir, "tax", sh));
        }
    }

    eprintln!(
        "[{:.1}s] done: {} stage rows, {} credits, {} rows >= 45, tiers={:?}",
        t0.elapsed().as_secs_f64(),
        total_stage_rows,
        credit_rows,
        ge_45,
        tier_counts
    );
    Ok(())
}

#[cfg(test)]
mod copy_escape_tests {
    use super::*;

    #[test]
    fn pg_copy_decode_preserves_control_characters_for_canon_parity() {
        let decoded_room = pg_unescape_cow(r"Room\v405").expect("room");
        assert_eq!(decoded_room.as_ref(), "Room\u{000b}405");
        let (_, unit_room) =
            parse_street_and_unit_norm(Some("100 Main St"), Some(decoded_room.as_ref()));
        assert_eq!(unit_room, "rm405");

        let decoded_pmb = pg_unescape_cow(r"PMB\v18").expect("pmb");
        assert_eq!(decoded_pmb.as_ref(), "PMB\u{000b}18");
        assert!(is_mailbox_lines(
            Some("100 Main St"),
            Some(decoded_pmb.as_ref())
        ));

        let decoded_ctrl = pg_unescape(r"A\bB\fC\vD\tE\nF\rG\\H").expect("ctrl");
        assert_eq!(decoded_ctrl, "A\u{0008}B\u{000c}C\u{000b}D\tE\nF\rG\\H");

        let mut buf = Vec::new();
        write_pg_escaped(&mut buf, &decoded_ctrl).expect("write");
        assert_eq!(
            String::from_utf8(buf).expect("utf8"),
            r"A\bB\fC\vD\tE\nF\rG\\H"
        );
    }

    #[test]
    fn load_hospitals_supports_two_and_three_column_tsv_with_line2() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("hospitals.tsv");
        std::fs::write(&path, "100 Main St\t75001\n100\tRM 620\t75001\n").expect("write");
        let (by_hash, hashes) = load_hospitals(&path).expect("load_hospitals");
        let (bk1, _) = normalize_building_key_and_compat_with_line2(
            Some("100 Main St"),
            None,
            Some("75001"),
            None,
        );
        let (bk2, _) = normalize_building_key_and_compat_with_line2(
            Some("100"),
            Some("RM 620"),
            Some("75001"),
            None,
        );
        assert_eq!(bk2.as_deref(), Some("100|RM_620|75001"));
        let h1 = xxh3_64(bk1.expect("bk1").as_bytes());
        let h2 = xxh3_64(bk2.expect("bk2").as_bytes());
        assert!(hashes.contains(&h1) && by_hash.contains_key(&h1));
        assert!(hashes.contains(&h2) && by_hash.contains_key(&h2));
    }

    #[test]
    fn parse_iso_ymd_validates_calendar_days_and_credit_rounding_matches_pg() {
        assert_eq!(parse_iso_ymd("2024-02-29"), Some((2024, 2, 29)));
        assert_eq!(parse_iso_ymd("2025-02-29"), None);
        assert_eq!(parse_iso_ymd("2025-02-31"), None);
        assert_eq!(parse_iso_ymd("2025-04-31"), None);
        assert_eq!(parse_iso_ymd("2025-13-01"), None);
        assert_eq!(format_credit_2_pg(0.0), "0.00");
        assert_eq!(format_credit_2_pg(0.004999), "0.00");
        assert_eq!(format_credit_2_pg(0.005), "0.01");
        assert_eq!(format_credit_2_pg(0.125), "0.13");
        assert_eq!(format_credit_2_pg(1.0 / 64.0_f64.sqrt()), "0.13");
        let terms = [
            1.0 / 16.0_f64.sqrt(),
            1.0 / 25.0_f64.sqrt(),
            1.0 / 64.0_f64.sqrt(),
        ];
        for [a, b, c] in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            assert_eq!(format_credit_2_pg(terms[a] + terms[b] + terms[c]), "0.58");
        }
        assert_eq!(format_credit_2_pg(9999.985), "9999.99");
        assert_eq!(format_credit_2_pg(12_345.67), "9999.99");
        // 17-payer tie (8x1, 8x25, 1x64 = 9.725): ascending order gives exact 9.73 regardless of input order.
        let mut forward: Vec<(f64, &str)> = Vec::new();
        for _ in 0..8 {
            forward.push((per_npi_fanout_credit(1), "A"));
        }
        for _ in 0..8 {
            forward.push((per_npi_fanout_credit(25), "B"));
        }
        forward.push((per_npi_fanout_credit(64), "C"));
        let mut reverse = forward.clone();
        reverse.reverse();
        assert_eq!(
            format_credit_2_pg(sum_credits_ascending(&mut forward)),
            "9.73"
        );
        assert_eq!(
            format_credit_2_pg(sum_credits_ascending(&mut reverse)),
            "9.73"
        );
        // Cutoff ordering guard rejects stale >= recent or inverted 12m/6m cutoffs.
        assert_eq!(
            resolve_cutoff_dates("2024-12-17".to_owned(), None, None, None).expect("derived"),
            (
                "2024-12-17".to_owned(),
                "2021-12-17".to_owned(),
                "2025-12-17".to_owned(),
                "2026-06-17".to_owned(),
            )
        );
        assert_eq!(
            resolve_cutoff_dates(
                "2024-12-17".to_owned(),
                Some("2021-12-17".to_owned()),
                Some("2025-12-17".to_owned()),
                Some("2026-06-17".to_owned()),
            )
            .expect("explicit valid"),
            (
                "2024-12-17".to_owned(),
                "2021-12-17".to_owned(),
                "2025-12-17".to_owned(),
                "2026-06-17".to_owned(),
            )
        );
        assert!(resolve_cutoff_dates(
            "2024-12-17".to_owned(),
            Some("2024-12-17".to_owned()),
            None,
            None,
        )
        .is_err());
        assert!(resolve_cutoff_dates(
            "2024-12-17".to_owned(),
            Some("2025-01-01".to_owned()),
            None,
            None,
        )
        .is_err());
        assert!(resolve_cutoff_dates(
            "2024-12-17".to_owned(),
            None,
            Some("2026-06-17".to_owned()),
            Some("2025-12-17".to_owned()),
        )
        .is_err());
    }

    #[test]
    fn pinned_stats_validation_and_interner_capacity_fail_closed() {
        let valid_json = format!(
            r#"[
              {{"channel":"f","parent_key":"ORG:ROOT","n_npis":500,"llr_pos":1.23456789,"llr_neg":-0.375,
                "sensitivity_p":null,"false_positive_q":null,"scoring_version":{SCORING_VERSION},
                "canonical_parent_key":null,"covered_states":"{{CA,TX}}","high_rho_peers":{{"_family":"ORG:FAM"}}}},
              {{"channel":"m","parent_key":"ORG:ROOT","n_npis":0,"llr_pos":0.0,"llr_neg":0.0,
                "scoring_version":{SCORING_VERSION},"canonical_parent_key":null,"covered_states":["NY"],
                "high_rho_peers":{{"_family":"ORG:FAM"}}}},
              {{"channel":"f","parent_key":"ORG:CLONE","n_npis":0,"llr_pos":1.23456789,"llr_neg":-0.375,
                "scoring_version":{SCORING_VERSION},"canonical_parent_key":"ORG:ROOT","covered_states":"{{}}",
                "high_rho_peers":{{"_family":"ORG:FAM"}}}}
            ]"#
        );
        let raw: Vec<PinnedStatEntryRaw> = serde_json::from_str(&valid_json).expect("valid");
        let validated = validate_pinned_stats_raw(raw).expect("validated");
        assert_eq!(validated.len(), 3);
        assert_eq!(validated[0].covered_states, vec![*b"CA", *b"TX"]);
        assert_eq!(validated[0].llr_pos, Some(1.23456789_f64 as f32));
        assert_eq!(validated[1].covered_states, vec![*b"NY"]);
        assert!(validated[2].covered_states.is_empty());
        assert!(validate_pinned_stats_raw(Vec::new())
            .expect("empty")
            .is_empty());

        // Multibyte UTF-8 key (>128 bytes but <=128 chars) must be accepted to match PostgreSQL varchar(128).
        let mb_key = format!("HOST:{}", "é".repeat(120));
        assert!(mb_key.len() > 128 && mb_key.chars().count() == 125);
        let mb_json = format!(
            r#"[{{"channel":"f","parent_key":"{mb_key}","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,
                 "sensitivity_p":0.8,"false_positive_q":0.1,"scoring_version":{SCORING_VERSION},
                 "canonical_parent_key":null,"covered_states":null,"high_rho_peers":{{"_family":"{mb_key}"}}}}]"#
        );
        let mb_raw: Vec<PinnedStatEntryRaw> = serde_json::from_str(&mb_json).expect("mb valid");
        assert_eq!(validate_pinned_stats_raw(mb_raw).expect("mb ok").len(), 1);

        let over_128 = "X".repeat(129);
        let invalid_cases = [
            // Unknown field rejected by deny_unknown_fields
            format!(
                r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}},"extra":1}}]"#
            ),
            // Wrong version
            r#"[{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":12,"high_rho_peers":{"_family":"A"}}]"#.to_owned(),
            // Bad channel
            format!(r#"[{{"channel":"x","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Duplicate (channel, parent_key)
            format!(
                r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}},
                   {{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#
            ),
            // Blank or >128-char _family
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"  "}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"{over_128}"}}}}]"#),
            // Missing required numeric fields on populated root
            format!(r#"[{{"channel":"f","parent_key":"A","llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Out-of-range probabilities (including sub-f32-precision violations validated on f64)
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"sensitivity_p":1.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"sensitivity_p":1.00000001,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"false_positive_q":-0.01,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"false_positive_q":-1e-50,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Negative llr_pos (including sub-f32 underflow)
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":-0.1,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":-1e-50,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Positive llr_neg (including sub-f32 underflow)
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":0.1,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":1e-50,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Self-clone
            format!(r#"[{{"channel":"f","parent_key":"A","canonical_parent_key":"A","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            // Dangling clone target
            format!(r#"[{{"channel":"f","parent_key":"A","canonical_parent_key":"B","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"B"}}}}]"#),
            // 2-hop clone chain
            format!(
                r#"[{{"channel":"f","parent_key":"R","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"R"}}}},
                   {{"channel":"f","parent_key":"C1","canonical_parent_key":"R","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"R"}}}},
                   {{"channel":"f","parent_key":"C2","canonical_parent_key":"C1","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"R"}}}}]"#
            ),
            // Cross-channel _family disagreement
            format!(
                r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"F1"}}}},
                   {{"channel":"m","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"F2"}}}}]"#
            ),
            // Malformed covered_states
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"covered_states":"{{ca}}","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"covered_states":"CA","scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
            format!(r#"[{{"channel":"f","parent_key":"A","n_npis":10,"llr_pos":1.0,"llr_neg":-0.5,"covered_states":["CA",null],"scoring_version":{SCORING_VERSION},"high_rho_peers":{{"_family":"A"}}}}]"#),
        ];
        for bad in invalid_cases {
            let parsed: Result<Vec<PinnedStatEntryRaw>, _> = serde_json::from_str(&bad);
            let res = parsed
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
                .and_then(validate_pinned_stats_raw);
            assert!(res.is_err(), "expected validation failure for {bad}");
        }

        // Verify ParentInterner refuses silent u16 wrap at capacity.
        let mut interner = ParentInterner::new();
        for idx in 0..=usize::from(u16::MAX) {
            interner.intern(format!("P{idx}")).expect("within u16");
        }
        assert!(interner.intern("OVERFLOW".to_owned()).is_err());
    }
}
