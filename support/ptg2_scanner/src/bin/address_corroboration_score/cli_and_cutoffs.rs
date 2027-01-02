// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! CLI argument parsing, stage row bitflags, calendar cutoffs, and credit rounding helpers.

use std::env;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use ptg2_scanner::address_corroboration::{subtract_calendar_months, EmModel, DEFAULT_EM_ITERS};
use ptg2_scanner::address_corroboration_v10::quantize_reliability_for_storage;

pub(super) const FLAG_IS_MAIL: u16 = 1 << 0;
pub(super) const FLAG_IS_PRIMARY: u16 = 1 << 1;
pub(super) const FLAG_IS_RECENT_PRI: u16 = 1 << 2;
pub(super) const FLAG_IS_CMS_DOC: u16 = 1 << 3;
pub(super) const FLAG_PREC_UNKNOWN: u16 = 1 << 4;
pub(super) const FLAG_PREC_CITY_ZIP: u16 = 1 << 5;
pub(super) const FLAG_HAS_GEO: u16 = 1 << 6;
pub(super) const FLAG_IS_NPPES_SECONDARY: u16 = 1 << 7;
pub(super) const FLAG_IS_PECOS_FFS: u16 = 1 << 8;
pub(super) const FLAG_IS_ORG: u16 = 1 << 9;
pub(super) const FLAG_RECENT_REGISTRY: u16 = 1 << 10;
pub(super) const FLAG_STALE_60M_REGISTRY: u16 = 1 << 11;
pub(super) const FLAG_RECENT_REGISTRY_6M: u16 = 1 << 12;
pub(super) const FLAG_RECENT_REGISTRY_12M: u16 = 1 << 13;

pub(super) const NPPES_SOURCE_BIT: i64 = 1;
pub(super) const CMS_DOCTORS_SOURCE_BIT: i64 = 4;
pub(super) const PECOS_FFS_ADDRESS_SOURCE_BIT: i64 = 16;

pub(super) struct Args {
    pub stage: Vec<PathBuf>,
    pub fhir: Vec<PathBuf>,
    pub fhir_sources: Option<PathBuf>,
    pub mrf: Vec<PathBuf>,
    pub issuer_parents: Option<PathBuf>,
    pub hospitals: Option<PathBuf>,
    pub office_aliases: Option<PathBuf>,
    pub npi_taxonomy: Option<PathBuf>,
    pub work_dir: PathBuf,
    pub scores_out: Option<PathBuf>,
    pub scores_shards_dir: Option<PathBuf>,
    pub credits_out: Option<PathBuf>,
    pub stats_out: Option<PathBuf>,
    pub stats_in: Option<PathBuf>,
    pub captive_buildings_in: Option<PathBuf>,
    pub recent_cutoff: String,        // YYYY-MM-DD (reference - 24 months)
    pub stale_primary_cutoff: String, // YYYY-MM-DD (reference - 60 months)
    pub recent_12m_cutoff: String,    // YYYY-MM-DD (reference - 12 months)
    pub recent_6m_cutoff: String,     // YYYY-MM-DD (reference - 6 months)
    pub shards: usize,
    pub sample_mod: u64,
    pub clone_min_pairs: usize,
    pub em_iters: usize,
    pub threads: usize,
    pub keep_work: bool,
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

pub(super) fn parse_iso_ymd(iso: &str) -> Option<(i32, u32, u32)> {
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

fn derive_stale_primary_cutoff(recent_cutoff: &str) -> Result<String, String> {
    let (y, m, d) = parse_iso_ymd(recent_cutoff)
        .ok_or_else(|| format!("invalid --recent-cutoff ISO date: {recent_cutoff}"))?;
    let (sy, sm, sd) = subtract_calendar_months(y, m, d, 36);
    Ok(format!("{sy:04}-{sm:02}-{sd:02}"))
}

pub(super) fn resolve_cutoff_dates(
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
pub(super) fn sum_credits_ascending(terms: &mut [(f64, &str)]) -> f64 {
    terms.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(b.1)));
    terms.iter().fold(0.0, |acc, &(c, _)| acc + c)
}

/// Format a non-negative credit sum matching PostgreSQL 18 `LEAST(9999.99, ROUND(val::numeric, 2))::numeric(6, 2)`.
/// PostgreSQL `float8_numeric` formats `f64` to 15 significant decimal digits (`DBL_DIG`) before decimal rounding.
pub(super) fn format_credit_2_pg(v: f64) -> String {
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

pub(super) fn quantize_em_model(mut em: EmModel) -> EmModel {
    for rel in em.fhir.values_mut() {
        *rel = quantize_reliability_for_storage(*rel);
    }
    for rel in em.mrf.values_mut() {
        *rel = quantize_reliability_for_storage(*rel);
    }
    em
}

pub(super) fn parse_args() -> Result<Args, String> {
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
