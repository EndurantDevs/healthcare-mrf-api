//! Bounded-memory, Rayon-parallel streaming address corroboration scorer.
//!
//! Consumes PostgreSQL `COPY TO STDOUT` TSV exports (or named FIFOs), radix-shards
//! rows by `npi % shards` into compact binary temp files, runs unsupervised clone
//! clustering and 4-iteration echo-guarded Dawid-Skene EM on a deterministic NPI
//! sample (`npi % sample_mod == 0`), and writes PostgreSQL `COPY FROM STDIN` TSV
//! files for unified address scores and compact `(npi, building_key, parent_key)`
//! LOO credits.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rayon::prelude::*;
use serde::Serialize;
use xxhash_rust::xxh3::xxh3_64;

use ptg2_scanner::address_corroboration::{
    best_street_office_logit, cap_below_best_office, cluster_clone_sources,
    compute_building_global_logit, detect_high_rho_pairs, extreme_fanout_multiplier,
    finalize_row_score, fit_dawid_skene_em, haversine_miles, high_rho_multiplier,
    independently_supported, independently_supported_exact, is_organization_subtype,
    normalize_building_key, normalize_payer_parent_key, per_npi_fanout_credit,
    select_distance_anchors, should_skip_regional_silence, street_office_key, BuildingScoreInput,
    DistanceAnchorCandidate, EmBuildingSample, EmModel, EmNpiSample, SourceReliability,
    BEST_OFFICE_MARGIN, BUILDING_IDENTITY_VERSION, OFFICE_MARGIN_TOLERANCE, SCORING_VERSION,
};
use ptg2_scanner::address_corroboration_v8::{
    build_same_channel_rho_peers, compute_covered_states, format_covered_states,
    format_high_rho_peers, round5, serialize_row_payer_logits, SampleAnchorMeta,
};

const COPY_PROTOCOL: &str = "address-corroboration/4";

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

const NPPES_SOURCE_BIT: i64 = 1;
const CMS_DOCTORS_SOURCE_BIT: i64 = 4;
const PECOS_FFS_ADDRESS_SOURCE_BIT: i64 = 16;

struct Args {
    stage: PathBuf,
    fhir: Option<PathBuf>,
    fhir_sources: Option<PathBuf>,
    mrf: Option<PathBuf>,
    issuer_parents: Option<PathBuf>,
    hospitals: Option<PathBuf>,
    office_aliases: Option<PathBuf>,
    work_dir: PathBuf,
    scores_out: PathBuf,
    credits_out: Option<PathBuf>,
    stats_out: Option<PathBuf>,
    recent_cutoff: String, // YYYY-MM-DD (CURRENT_DATE - 24 months)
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
    // 24-month lookback (730 days) matching Python RECENT_PRIMARY_LOOKBACK_MONTHS.
    let days = secs.div_euclid(86_400) - 730;
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}")
}

fn parse_args() -> Result<Args, String> {
    let mut stage = None;
    let mut fhir = None;
    let mut fhir_sources = None;
    let mut mrf = None;
    let mut issuer_parents = None;
    let mut hospitals = None;
    let mut office_aliases = None;
    let mut work_dir = None;
    let mut scores_out = None;
    let mut credits_out = None;
    let mut stats_out = None;
    let mut recent_cutoff = default_recent_cutoff_iso();
    let mut shards = 64usize;
    let mut sample_mod = 100u64;
    let mut clone_min_pairs = 50usize;
    let mut em_iters = 4usize;
    let mut threads = 8usize;
    let mut keep_work = false;

    let mut it = env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut next_val = || it.next().ok_or_else(|| format!("missing value for {flag}"));
        match flag.as_str() {
            "--stage" => stage = Some(PathBuf::from(next_val()?)),
            "--fhir" => fhir = Some(PathBuf::from(next_val()?)),
            "--fhir-sources" => fhir_sources = Some(PathBuf::from(next_val()?)),
            "--mrf" => mrf = Some(PathBuf::from(next_val()?)),
            "--issuer-parents" => issuer_parents = Some(PathBuf::from(next_val()?)),
            "--hospitals" => hospitals = Some(PathBuf::from(next_val()?)),
            "--office-aliases" => office_aliases = Some(PathBuf::from(next_val()?)),
            "--work-dir" => work_dir = Some(PathBuf::from(next_val()?)),
            "--scores-out" => scores_out = Some(PathBuf::from(next_val()?)),
            "--credits-out" => credits_out = Some(PathBuf::from(next_val()?)),
            "--stats-out" => stats_out = Some(PathBuf::from(next_val()?)),
            "--recent-cutoff" => recent_cutoff = next_val()?,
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
                return Err("Usage: address_corroboration_score --protocol-version | --stage PATH --work-dir DIR --scores-out PATH [--fhir PATH] [--fhir-sources PATH] [--mrf PATH] [--issuer-parents PATH] [--hospitals PATH] [--office-aliases PATH] [--credits-out PATH] [--stats-out PATH] [--recent-cutoff YYYY-MM-DD] [--shards 64] [--sample-mod 100] [--clone-min-pairs 50] [--em-iters 4] [--threads 8]".to_owned());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    Ok(Args {
        stage: stage.ok_or("--stage is required")?,
        fhir,
        fhir_sources,
        mrf,
        issuer_parents,
        hospitals,
        office_aliases,
        work_dir: work_dir.ok_or("--work-dir is required")?,
        scores_out: scores_out.ok_or("--scores-out is required")?,
        credits_out,
        stats_out,
        recent_cutoff,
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
    let mut out = String::with_capacity(field.len());
    let mut chars = field.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('t') => out.push('\t'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('\\') => out.push('\\'),
                Some(other) => out.push(other),
                None => break,
            }
        } else {
            out.push(ch);
        }
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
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
        .any(|b| b == b'\\' || b == b'\t' || b == b'\n' || b == b'\r')
    {
        return w.write_all(s.as_bytes());
    }
    for b in s.bytes() {
        match b {
            b'\\' => w.write_all(b"\\\\")?,
            b'\t' => w.write_all(b"\\t")?,
            b'\n' => w.write_all(b"\\n")?,
            b'\r' => w.write_all(b"\\r")?,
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

    fn intern(&mut self, name: String) -> u16 {
        if let Some(&id) = self.to_id.get(&name) {
            return id;
        }
        let id = self.names.len() as u16;
        self.names.push(name.clone());
        self.to_id.insert(name, id);
        id
    }

    fn name(&self, id: u16) -> &str {
        self.names
            .get(id as usize)
            .map(String::as_str)
            .unwrap_or("ORG:UNKNOWN")
    }
}

// The private shard carries the full UUID separately from the coarser building hash.
// A presence byte distinguishes a missing key from a valid all-zero UUID.
const STAGE_HEADER_LEN: usize = 48;

/// Binary packed stage row: fixed header + variable location_key + building_key.
#[derive(Clone)]
struct StageRec {
    npi: u64,
    bldg_hash: u64,
    office_key: Option<[u8; 16]>,
    flags: u16,
    state: [u8; 2],
    lat: f32,
    lon: f32,
    location_key: String,
    building_key: String,
}

struct StageRecRef<'a> {
    npi: u64,
    bldg_hash: u64,
    office_key: Option<[u8; 16]>,
    flags: u16,
    state: [u8; 2],
    lat: f32,
    lon: f32,
    location_key: &'a str,
    building_key: &'a str,
}

fn write_stage_rec<W: Write>(w: &mut W, rec: &StageRecRef<'_>) -> io::Result<()> {
    let lk = rec.location_key.as_bytes();
    let bk = rec.building_key.as_bytes();
    let mut hdr = [0u8; STAGE_HEADER_LEN];
    hdr[0..8].copy_from_slice(&rec.npi.to_le_bytes());
    hdr[8..16].copy_from_slice(&rec.bldg_hash.to_le_bytes());
    hdr[16..18].copy_from_slice(&rec.flags.to_le_bytes());
    hdr[18] = rec.state[0];
    hdr[19] = rec.state[1];
    hdr[20..24].copy_from_slice(&rec.lat.to_le_bytes());
    hdr[24..28].copy_from_slice(&rec.lon.to_le_bytes());
    hdr[28..30].copy_from_slice(&(lk.len().min(u16::MAX as usize) as u16).to_le_bytes());
    hdr[30] = bk.len().min(u8::MAX as usize) as u8;
    if let Some(key) = rec.office_key {
        hdr[31] = 1;
        hdr[32..48].copy_from_slice(&key);
    }
    w.write_all(&hdr)?;
    w.write_all(&lk[..lk.len().min(u16::MAX as usize)])?;
    w.write_all(&bk[..bk.len().min(u8::MAX as usize)])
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
        let bldg_hash = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
        let flags = u16::from_le_bytes(hdr[16..18].try_into().unwrap());
        let state = [hdr[18], hdr[19]];
        let lat = f32::from_le_bytes(hdr[20..24].try_into().unwrap());
        let lon = f32::from_le_bytes(hdr[24..28].try_into().unwrap());
        let lk_len = u16::from_le_bytes(hdr[28..30].try_into().unwrap()) as usize;
        let bk_len = hdr[30] as usize;
        let mut lk = vec![0u8; lk_len];
        let mut bk = vec![0u8; bk_len];
        r.read_exact(&mut lk)?;
        r.read_exact(&mut bk)?;
        out.push(StageRec {
            npi,
            bldg_hash,
            office_key: (hdr[31] != 0).then(|| hdr[32..48].try_into().unwrap()),
            flags,
            state,
            lat,
            lon,
            location_key: String::from_utf8_lossy(&lk).into_owned(),
            building_key: String::from_utf8_lossy(&bk).into_owned(),
        });
    }
    Ok(out)
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct PayerRec {
    npi: u64,
    channel: u8,
    parent_id: u16,
    bldg_hash: u64,
    office_key: Option<[u8; 16]>,
}

const PAYER_REC_LEN: usize = 36;

fn write_payer_rec<W: Write>(w: &mut W, rec: PayerRec) -> io::Result<()> {
    let mut buf = [0u8; PAYER_REC_LEN];
    buf[0..8].copy_from_slice(&rec.npi.to_le_bytes());
    buf[8..16].copy_from_slice(&rec.bldg_hash.to_le_bytes());
    buf[16..18].copy_from_slice(&rec.parent_id.to_le_bytes());
    buf[18] = rec.channel;
    if let Some(key) = rec.office_key {
        buf[19] = 1;
        buf[20..36].copy_from_slice(&key);
    }
    w.write_all(&buf)
}

fn read_payer_shard(path: &Path) -> io::Result<Vec<PayerRec>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len() as usize;
    let mut r = BufReader::with_capacity(256 * 1024, file);
    let mut out = Vec::with_capacity(len / PAYER_REC_LEN);
    let mut buf = [0u8; PAYER_REC_LEN];
    loop {
        match r.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        out.push(PayerRec {
            npi: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            bldg_hash: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            parent_id: u16::from_le_bytes(buf[16..18].try_into().unwrap()),
            channel: buf[18],
            office_key: (buf[19] != 0).then(|| buf[20..36].try_into().unwrap()),
        });
    }
    Ok(out)
}

/// Load `fhir_sources.tsv`: `source_id \t org_name \t api_base \t published_at \t corroboration_eligible`
/// Keeps only the latest `published_at` source per normalized non-empty `api_base` so stale
/// duplicate endpoint rows (e.g. an archived duplicate `source_id`) are ignored.
fn load_fhir_sources(
    path: &Path,
    interner: &mut ParentInterner,
) -> io::Result<(HashMap<String, u16>, HashSet<String>)> {
    struct RawSrc {
        source_id: String,
        org_name: String,
        api_base: String,
        published_at: String,
        eligible: bool,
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
        rows.push(RawSrc {
            source_id,
            org_name,
            api_base,
            published_at,
            eligible,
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
            if r.org_name.is_empty() {
                Some(&r.source_id)
            } else {
                Some(&r.org_name)
            },
            Some(&r.api_base),
            None,
        );
        let pid = interner.intern(parent);
        active_map.insert(r.source_id, pid);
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

/// Load `hospitals.tsv`: `address_line_1 \t zip_code`
fn load_hospitals(path: &Path) -> io::Result<HashSet<u64>> {
    let mut set = HashSet::new();
    let f = BufReader::new(File::open(path)?);
    for line_res in f.lines() {
        let line = line_res?;
        let mut it = line.split('\t');
        let line1 = it.next().and_then(pg_unescape);
        let zip = it.next().and_then(pg_unescape);
        if let Some(bk) = normalize_building_key(line1.as_deref(), zip.as_deref(), None) {
            set.insert(xxh3_64(bk.as_bytes()));
        }
    }
    Ok(set)
}

#[derive(Default)]
struct OfficeAliases {
    by_npi: HashMap<u64, HashMap<String, String>>,
    hospital_buildings: HashSet<(u64, u64)>,
}

impl OfficeAliases {
    fn load(path: &Path, hospital_hashes: &HashSet<u64>) -> io::Result<Self> {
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
            if hospital_hashes.contains(&xxh3_64(legacy.as_bytes())) {
                aliases
                    .hospital_buildings
                    .insert((npi, xxh3_64(representative.as_bytes())));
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
    high_rho_peers: Option<BTreeMap<String, f64>>,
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
    scoring_version: u32,
    building_identity_version: u32,
    total_stage_rows: u64,
    total_credit_rows: u64,
    total_fhir_rows_in: u64,
    total_mrf_rows_in: u64,
    dropped_stale_fhir_sources: Vec<String>,
    score_ge_45_rows: u64,
    tier_counts: [u64; 5],
    p_doc: f64,
    q_doc: f64,
    p_pri: f64,
    q_pri: f64,
    elapsed_seconds: f64,
    clone_merges: Vec<CloneMergeOut>,
    high_rho_pairs: Vec<HighRhoOut>,
    sources: Vec<SourceStatOut>,
}

fn shard_path(work_dir: &Path, prefix: &str, shard: usize) -> PathBuf {
    work_dir.join(format!("{prefix}_{shard:03}.bin"))
}

fn main() {
    if env::args_os().skip(1).eq(["--protocol-version"]) {
        println!("{COPY_PROTOCOL}");
        return;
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
    fs::create_dir_all(&args.work_dir)?;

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
    let hospital_hashes = if let Some(ref p) = args.hospitals {
        load_hospitals(p)?
    } else {
        HashSet::new()
    };

    let aliases = match &args.office_aliases {
        Some(path) => OfficeAliases::load(path, &hospital_hashes)?,
        None => OfficeAliases::default(),
    };

    // 1. Partition stage rows into K binary shards & capture anchor flags for the NPI sample.
    // Expected TSV columns (13):
    // location_key, npi, first_line, postal_code, premise_key, address_key, type,
    // address_source_mask, date_added, state_code, lat, long, address_precision
    let mut stage_writers: Vec<BufWriter<File>> = (0..args.shards)
        .map(|s| {
            BufWriter::with_capacity(
                64 * 1024,
                File::create(shard_path(&args.work_dir, "stage", s)).unwrap(),
            )
        })
        .collect();
    let mut sample_anchors: HashMap<u64, HashMap<u64, SampleAnchorMeta>> = HashMap::new();
    let mut total_stage_rows = 0u64;
    {
        let mut r = BufReader::with_capacity(1024 * 1024, File::open(&args.stage)?);
        let mut line = String::with_capacity(256);
        let cutoff = args.recent_cutoff.as_str();
        loop {
            line.clear();
            if r.read_line(&mut line)? == 0 {
                break;
            }
            if line.ends_with('\n') {
                line.pop();
            }
            if line.ends_with('\r') {
                line.pop();
            }
            if line.is_empty() {
                continue;
            }
            let cols: Vec<&str> = line.split('\t').collect();
            if cols.len() < 13 {
                continue;
            }
            let Some(npi) = pg_field_fast(cols[1]).and_then(|s| s.parse::<u64>().ok()) else {
                continue;
            };
            let Some(location_key) = pg_unescape(cols[0]) else {
                continue;
            };
            let first_line = pg_unescape(cols[2]);
            let postal_code = pg_unescape(cols[3]);
            let fallback = pg_field_fast(cols[4]).or_else(|| pg_field_fast(cols[5]));
            let Some(bk) =
                normalize_building_key(first_line.as_deref(), postal_code.as_deref(), fallback)
            else {
                continue;
            };
            let typ = pg_field_fast(cols[6]).unwrap_or("");
            let is_mail = typ.eq_ignore_ascii_case("mail");
            let bk = if is_mail {
                bk.as_str()
            } else {
                aliases.key(npi, &bk)
            };
            let bldg_hash = xxh3_64(bk.as_bytes());
            let mask = pg_field_fast(cols[7])
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            let date_added = pg_field_fast(cols[8]).unwrap_or("");
            let state_raw = pg_field_fast(cols[9]).unwrap_or("").trim();
            let mut state = [0u8; 2];
            let sb = state_raw.as_bytes();
            if sb.len() >= 2 && sb[0].is_ascii_alphabetic() && sb[1].is_ascii_alphabetic() {
                state[0] = sb[0].to_ascii_uppercase();
                state[1] = sb[1].to_ascii_uppercase();
            }
            let lat_opt = pg_field_fast(cols[10]).and_then(|s| s.parse::<f64>().ok());
            let lon_opt = pg_field_fast(cols[11]).and_then(|s| s.parse::<f64>().ok());
            let (lat, lon, has_geo) = match (lat_opt, lon_opt) {
                (Some(la), Some(lo)) if la.abs() <= 90.0 && lo.abs() <= 180.0 => {
                    (la as f32, lo as f32, true)
                }
                _ => (0.0, 0.0, false),
            };
            let prec = pg_field_fast(cols[12]).unwrap_or("");
            let is_org = is_organization_subtype(cols.get(13).and_then(|v| pg_field_fast(v)));

            let is_nppes = (mask & NPPES_SOURCE_BIT) != 0;
            let is_primary = !is_mail && typ.eq_ignore_ascii_case("primary") && is_nppes;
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
            if is_nppes && typ.eq_ignore_ascii_case("secondary") {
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
                &mut stage_writers[sh],
                &StageRecRef {
                    npi,
                    bldg_hash,
                    office_key: street_office_key(cols[5], prec, is_mail),
                    flags,
                    state,
                    lat,
                    lon,
                    location_key: &location_key,
                    building_key: bk,
                },
            )?;
            total_stage_rows += 1;

            if !is_mail && npi % args.sample_mod == 0 {
                let entry = sample_anchors
                    .entry(npi)
                    .or_default()
                    .entry(bldg_hash)
                    .or_default();
                entry.has_doc |= is_cms_doc;
                entry.has_pri |= is_primary;
                entry.has_pecos |= is_pecos_ffs;
                entry.state = entry.state.max(state);
            }
        }
    }
    for w in &mut stage_writers {
        w.flush()?;
    }
    drop(stage_writers);
    eprintln!(
        "[{:.1}s] partitioned {} stage rows ({} sampled NPIs)",
        t0.elapsed().as_secs_f64(),
        total_stage_rows,
        sample_anchors.len()
    );

    // 2. Partition FHIR & MRF payer pairs into K binary shards & gather sample pairs.
    let mut payer_writers: Vec<BufWriter<File>> = (0..args.shards)
        .map(|s| {
            BufWriter::with_capacity(
                64 * 1024,
                File::create(shard_path(&args.work_dir, "payer", s)).unwrap(),
            )
        })
        .collect();
    let mut sample_fhir: Vec<(u64, u64, u16)> = Vec::new();
    let mut sample_mrf: Vec<(u64, u64, u16)> = Vec::new();
    let mut total_fhir_rows_in = 0u64;
    let mut total_mrf_rows_in = 0u64;

    // Expected FHIR TSV: npi, first_line, postal_code, premise_key, address_key, source_id
    if let Some(ref fhir_path) = args.fhir {
        let mut r = BufReader::with_capacity(1024 * 1024, File::open(fhir_path)?);
        let mut line = String::with_capacity(256);
        let mut fallback_src_cache: HashMap<String, u16> = HashMap::new();
        loop {
            line.clear();
            if r.read_line(&mut line)? == 0 {
                break;
            }
            if line.ends_with('\n') {
                line.pop();
            }
            if line.ends_with('\r') {
                line.pop();
            }
            let cols: Vec<&str> = line.split('\t').collect();
            if cols.len() < 6 {
                continue;
            }
            let Some(npi) = pg_field_fast(cols[0]).and_then(|s| s.parse::<u64>().ok()) else {
                continue;
            };
            let Some(source_id) = pg_field_fast(cols[5]) else {
                continue;
            };
            if dropped_fhir_sources.contains(source_id) {
                continue;
            }
            let first_line = pg_unescape(cols[1]);
            let postal_code = pg_unescape(cols[2]);
            let fallback = pg_field_fast(cols[3]).or_else(|| pg_field_fast(cols[4]));
            let Some(bk) =
                normalize_building_key(first_line.as_deref(), postal_code.as_deref(), fallback)
            else {
                continue;
            };
            let bk = aliases.key(npi, &bk);
            let pid = if let Some(&id) = fhir_src_map.get(source_id) {
                id
            } else if let Some(&id) = fallback_src_cache.get(source_id) {
                id
            } else {
                let p = normalize_payer_parent_key(Some(source_id), None, None);
                let id = interner.intern(p);
                fallback_src_cache.insert(source_id.to_owned(), id);
                id
            };
            let bldg_hash = xxh3_64(bk.as_bytes());
            let office_key = street_office_key(cols[4], "street", false);
            let sh = (npi as usize) % args.shards;
            write_payer_rec(
                &mut payer_writers[sh],
                PayerRec {
                    npi,
                    channel: b'f',
                    parent_id: pid,
                    bldg_hash,
                    office_key,
                },
            )?;
            total_fhir_rows_in += 1;
            if npi % args.sample_mod == 0 {
                sample_fhir.push((npi, bldg_hash, pid));
            }
        }
        eprintln!(
            "[{:.1}s] partitioned {} FHIR rows",
            t0.elapsed().as_secs_f64(),
            total_fhir_rows_in
        );
    }

    // Expected MRF TSV: npi, line 1, ZIP, address key, issuer ID, name, URL.
    // (Caller filters to latest active plan year per issuer and type <> 'mail' in COPY SELECT.)
    if let Some(ref mrf_path) = args.mrf {
        let mut r = BufReader::with_capacity(1024 * 1024, File::open(mrf_path)?);
        let mut line = String::with_capacity(256);
        let mut mrf_key_cache: HashMap<(String, String, String), u16> = HashMap::new();
        loop {
            line.clear();
            if r.read_line(&mut line)? == 0 {
                break;
            }
            if line.ends_with('\n') {
                line.pop();
            }
            if line.ends_with('\r') {
                line.pop();
            }
            let cols: Vec<&str> = line.split('\t').collect();
            if cols.len() < 7 {
                continue;
            }
            let Some(npi) = pg_field_fast(cols[0]).and_then(|s| s.parse::<u64>().ok()) else {
                continue;
            };
            let first_line = pg_unescape(cols[1]);
            let postal_code = pg_unescape(cols[2]);
            let fallback = cols
                .get(7)
                .and_then(|v| pg_field_fast(v))
                .or_else(|| pg_field_fast(cols[3]));
            let Some(bk) =
                normalize_building_key(first_line.as_deref(), postal_code.as_deref(), fallback)
            else {
                continue;
            };
            let bk = aliases.key(npi, &bk);
            let issuer_id = pg_field_fast(cols[4]).unwrap_or("");
            let issuer_name = pg_unescape(cols[5]).unwrap_or_default();
            let source_url = pg_unescape(cols[6]).unwrap_or_default();
            // Cache by full (issuer_id, issuer_name, source_url) so payer tokens in URL paths
            // (e.g. multi-tenant CDN hosts) never collide while keeping cache memory bounded.
            let cache_k = (
                issuer_id.to_owned(),
                issuer_name.clone(),
                source_url.clone(),
            );
            let pid = if let Some(&id) = mrf_key_cache.get(&cache_k) {
                id
            } else {
                let (reg_company, reg_group) = issuer_parents
                    .get(issuer_id)
                    .map(|(c, g)| (c.as_str(), g.as_str()))
                    .unwrap_or(("", ""));
                let effective_org = if !issuer_name.is_empty()
                    && !issuer_name.bytes().all(|b| b.is_ascii_digit())
                {
                    issuer_name.as_str()
                } else if !reg_company.is_empty() {
                    reg_company
                } else if !issuer_name.is_empty() {
                    issuer_name.as_str()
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
                    Some(&source_url),
                    effective_group,
                );
                let id = interner.intern(p);
                if mrf_key_cache.len() < 65_536 {
                    mrf_key_cache.insert(cache_k, id);
                }
                id
            };
            let bldg_hash = xxh3_64(bk.as_bytes());
            let office_key = street_office_key(cols[3], "street", false);
            let sh = (npi as usize) % args.shards;
            write_payer_rec(
                &mut payer_writers[sh],
                PayerRec {
                    npi,
                    channel: b'm',
                    parent_id: pid,
                    bldg_hash,
                    office_key,
                },
            )?;
            total_mrf_rows_in += 1;
            if npi % args.sample_mod == 0 {
                sample_mrf.push((npi, bldg_hash, pid));
            }
        }
        eprintln!(
            "[{:.1}s] partitioned {} MRF rows ({} distinct parent keys)",
            t0.elapsed().as_secs_f64(),
            total_mrf_rows_in,
            interner.names.len()
        );
    }
    for w in &mut payer_writers {
        w.flush()?;
    }
    drop(payer_writers);

    // 3. Unsupervised clone clustering on non-anchor sample pairs (within channel).
    sample_fhir.sort_unstable();
    sample_fhir.dedup();
    sample_mrf.sort_unstable();
    sample_mrf.dedup();

    let mut rare_f: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
    for &(npi, bh, pid) in &sample_fhir {
        let is_anc = sample_anchors
            .get(&npi)
            .and_then(|m| m.get(&bh))
            .is_some_and(|m| m.is_any_anchor());
        if !is_anc {
            rare_f.entry(pid).or_default().push((npi, bh));
        }
    }
    let mut rare_m: HashMap<u16, Vec<(u64, u64)>> = HashMap::new();
    for &(npi, bh, pid) in &sample_mrf {
        let is_anc = sample_anchors
            .get(&npi)
            .and_then(|m| m.get(&bh))
            .is_some_and(|m| m.is_any_anchor());
        if !is_anc {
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

    // Detect high-rho JV pairs post-clone-merge.
    let mut rare_all: HashMap<(u8, u16), Vec<(u64, u64)>> = HashMap::new();
    for &(npi, bh, pid) in &sample_fhir {
        let is_anc = sample_anchors
            .get(&npi)
            .and_then(|m| m.get(&bh))
            .is_some_and(|m| m.is_any_anchor());
        if !is_anc {
            rare_all.entry((b'f', pid)).or_default().push((npi, bh));
        }
    }
    for &(npi, bh, pid) in &sample_mrf {
        let is_anc = sample_anchors
            .get(&npi)
            .and_then(|m| m.get(&bh))
            .is_some_and(|m| m.is_any_anchor());
        if !is_anc {
            rare_all.entry((b'm', pid)).or_default().push((npi, bh));
        }
    }
    let high_rho = detect_high_rho_pairs(&rare_all, 15);
    let rho_peers = build_same_channel_rho_peers(&high_rho);
    drop(rare_f);
    drop(rare_m);
    drop(rare_all);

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

    let mut em_samples: Vec<EmNpiSample> = Vec::with_capacity(sample_anchors.len());
    for (npi, bmap) in &sample_anchors {
        let mut f_cnt: HashMap<u16, u32> = HashMap::new();
        let mut f_by_b: HashMap<u64, Vec<u16>> = HashMap::new();
        if let Some(fps) = sf_by_npi.get(npi) {
            for &(bh, pid) in fps {
                *f_cnt.entry(pid).or_insert(0) += 1;
                f_by_b.entry(bh).or_default().push(pid);
            }
        }
        let mut m_cnt: HashMap<u16, u32> = HashMap::new();
        let mut m_by_b: HashMap<u64, Vec<u16>> = HashMap::new();
        if let Some(mps) = sm_by_npi.get(npi) {
            for &(bh, pid) in mps {
                if f_cnt.contains_key(&pid) {
                    continue; // NPI-level FHIR-overrides-MRF dedup
                }
                *m_cnt.entry(pid).or_insert(0) += 1;
                m_by_b.entry(bh).or_default().push(pid);
            }
        }
        let has_doc_any = bmap.values().any(|m| m.has_doc);
        let has_pri_any = bmap.values().any(|m| m.has_pri);
        let mut bldgs = Vec::new();
        for (&bh, meta) in bmap {
            let fp = f_by_b.remove(&bh).unwrap_or_default();
            let mp = m_by_b.remove(&bh).unwrap_or_default();
            if !meta.has_doc && !meta.has_pri && fp.is_empty() && mp.is_empty() {
                continue;
            }
            bldgs.push(EmBuildingSample {
                has_doc: meta.has_doc,
                has_pri: meta.has_pri,
                fhir_parents: fp,
                mrf_only_parents: mp,
            });
        }
        if !bldgs.is_empty() {
            em_samples.push(EmNpiSample {
                has_doc_any,
                has_pri_any,
                fhir_counts: f_cnt.into_iter().collect(),
                mrf_only_counts: m_cnt.into_iter().collect(),
                buildings: bldgs,
            });
        }
    }
    let em: EmModel = fit_dawid_skene_em(&em_samples, &sample_f_avg, &sample_m_avg, args.em_iters);
    eprintln!(
        "[{:.1}s] fit Dawid-Skene EM ({} iters, {} sample NPIs, {} clone merges, {} high-rho pairs)",
        t0.elapsed().as_secs_f64(),
        args.em_iters,
        em_samples.len(),
        clone_map_f.len() + clone_map_m.len(),
        high_rho.len()
    );
    drop(sample_anchors);
    drop(sample_fhir);
    drop(sample_mrf);
    drop(sf_by_npi);
    drop(sm_by_npi);
    drop(em_samples);

    // 4. Score all K shards in parallel via Rayon and stream merged outputs safely.
    let scores_file = Mutex::new(BufWriter::with_capacity(
        2 * 1024 * 1024,
        File::create(&args.scores_out)?,
    ));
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
            let mut prows = read_payer_shard(&shard_path(&args.work_dir, "payer", sh))?;
            for p in &mut prows {
                if p.channel == b'f' {
                    if let Some(&c) = clone_map_f.get(&p.parent_id) {
                        p.parent_id = c;
                    }
                } else if let Some(&c) = clone_map_m.get(&p.parent_id) {
                    p.parent_id = c;
                }
            }
            srows.sort_unstable_by(|a, b| a.npi.cmp(&b.npi).then_with(|| a.bldg_hash.cmp(&b.bldg_hash)));
            prows.sort_unstable();
            prows.dedup();

            let mut out_scores = Vec::<u8>::with_capacity(1024 * 1024);
            let mut out_credits = Vec::<u8>::with_capacity(512 * 1024);
            let mut tier_counts = [0u64; 5];
            let mut ge_45 = 0u64;
            let mut credit_rows = 0u64;

            let mut confirmed_offices = HashSet::new();
            let mut si = 0usize;
            let mut pi = 0usize;
            while si < srows.len() {
                let npi = srows[si].npi;
                let s_start = si;
                while si < srows.len() && srows[si].npi == npi {
                    si += 1;
                }
                let npi_stage = &srows[s_start..si];
                while pi < prows.len() && prows[pi].npi < npi {
                    pi += 1;
                }
                let p_start = pi;
                while pi < prows.len() && prows[pi].npi == npi {
                    pi += 1;
                }
                let npi_payer = &prows[p_start..pi];

                // Exact office keys can span multiple spellings within this NPI.
                confirmed_offices.clear();
                let is_org = npi_stage.iter().any(|r| (r.flags & FLAG_IS_ORG) != 0);
                // Build per-building summary for non-mail stage rows.
                struct BldgMeta<'a> {
                    bh: u64,
                    bk: &'a str,
                    has_doc: bool,
                    has_pecos: bool,
                    has_pri: bool,
                    has_recent_pri: bool,
                    has_street_row: bool,
                    state: [u8; 2],
                    geo: Option<(f64, f64)>,
                }
                let mut bmetas: Vec<BldgMeta<'_>> = Vec::new();
                let mut primary_states: Vec<[u8; 2]> = Vec::new();
                let mut n_doc_bldgs = 0u32;
                let mut n_pecos_bldgs = 0u32;
                let mut has_pri_any = false;

                let mut bi = 0usize;
                while bi < npi_stage.len() {
                    let bh = npi_stage[bi].bldg_hash;
                    let mut has_doc = false;
                    let mut has_pecos = false;
                    let mut has_pri = false;
                    let mut has_recent_pri = false;
                    let mut has_street_row = false;
                    let mut state = [0u8; 2];
                    let mut geo = None;
                    let mut any_non_mail = false;
                    let bk = npi_stage[bi].building_key.as_str();
                    while bi < npi_stage.len() && npi_stage[bi].bldg_hash == bh {
                        let r = &npi_stage[bi];
                        if (r.flags & FLAG_IS_MAIL) == 0 {
                            any_non_mail = true;
                            if r.flags
                                & (FLAG_IS_CMS_DOC
                                    | FLAG_IS_PECOS_FFS
                                    | FLAG_IS_PRIMARY
                                    | FLAG_IS_NPPES_SECONDARY)
                                != 0
                                && let Some(key) = r.office_key
                            {
                                confirmed_offices.insert(key);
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
                        if has_doc {
                            n_doc_bldgs += 1;
                        }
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

                // Deduplicate (channel, parent_id, bldg_hash) for building counts while
                // tracking exact-office payer counts per UUID address_key separately.
                let mut fhir_nlocs: HashMap<u16, u32> = HashMap::new();
                let mut mrf_nlocs: HashMap<u16, u32> = HashMap::new();
                let mut prev_f: Option<(u16, u64)> = None;
                for p in npi_payer {
                    if p.channel == b'f' {
                        let key = (p.parent_id, p.bldg_hash);
                        if prev_f != Some(key) {
                            *fhir_nlocs.entry(p.parent_id).or_insert(0) += 1;
                            prev_f = Some(key);
                        }
                    }
                }
                let mut prev_m: Option<(u16, u64)> = None;
                for p in npi_payer {
                    if p.channel == b'm' && !fhir_nlocs.contains_key(&p.parent_id) {
                        let key = (p.parent_id, p.bldg_hash);
                        if prev_m != Some(key) {
                            *mrf_nlocs.entry(p.parent_id).or_insert(0) += 1;
                            prev_m = Some(key);
                        }
                    }
                }

                let mut exact_office_payers: HashMap<[u8; 16], HashSet<u16>> = HashMap::new();
                let mut bldg_f_parents: Vec<Vec<u16>> = vec![Vec::new(); bmetas.len()];
                let mut bldg_m_parents: Vec<Vec<u16>> = vec![Vec::new(); bmetas.len()];
                let mut npi_payer_states: HashMap<(u8, u16), Vec<[u8; 2]>> = HashMap::new();
                let mut prev_pair: Option<(u8, u16, u64)> = None;
                for p in npi_payer {
                    if p.channel == b'm' && fhir_nlocs.contains_key(&p.parent_id) {
                        continue;
                    }
                    if let Some(ok) = p.office_key {
                        exact_office_payers
                            .entry(ok)
                            .or_default()
                            .insert(p.parent_id);
                    }
                    let pair = (p.channel, p.parent_id, p.bldg_hash);
                    if prev_pair == Some(pair) {
                        continue;
                    }
                    prev_pair = Some(pair);
                    let Ok(bidx) = bmetas.binary_search_by_key(&p.bldg_hash, |m| m.bh) else {
                        continue;
                    };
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

                let mut total_absence = 0.0_f64;
                for &pid in fhir_nlocs.keys() {
                    let rel = em
                        .fhir
                        .get(&pid)
                        .copied()
                        .unwrap_or_else(SourceReliability::default_fhir);
                    total_absence += rel.llr_neg;
                }
                for &pid in mrf_nlocs.keys() {
                    let rel = em
                        .mrf
                        .get(&pid)
                        .copied()
                        .unwrap_or_else(SourceReliability::default_mrf);
                    total_absence += rel.llr_neg;
                }

                #[derive(Default, Clone, Copy)]
                struct BldgPayerAgg {
                    f_cnt: u32,
                    m_cnt: u32,
                    f_pos_cnt: u32,
                    m_pos_cnt: u32,
                    f_cred: f64,
                    m_cred: f64,
                    f_pos: f64,
                    f_neg: f64,
                    m_pos: f64,
                    m_neg: f64,
                    min_nlocs: u32,
                    strongest_vote: f64,
                }
                let mut baggs = vec![BldgPayerAgg::default(); bmetas.len()];
                let mut payer_logits: Vec<BTreeMap<&str, f64>> = vec![BTreeMap::new(); bmetas.len()];

                for bidx in 0..bmetas.len() {
                    let agg = &mut baggs[bidx];
                    for &(ch, present_ids) in &[
                        (b'f', &bldg_f_parents[bidx]),
                        (b'm', &bldg_m_parents[bidx]),
                    ] {
                        for &pid in present_ids.iter() {
                            let (nl, rel) = if ch == b'f' {
                                (
                                    fhir_nlocs[&pid],
                                    em.fhir
                                        .get(&pid)
                                        .copied()
                                        .unwrap_or_else(SourceReliability::default_fhir),
                                )
                            } else {
                                (
                                    mrf_nlocs[&pid],
                                    em.mrf
                                        .get(&pid)
                                        .copied()
                                        .unwrap_or_else(SourceReliability::default_mrf),
                                )
                            };
                            let n_co = rho_peers.get(&(ch, pid)).map_or(0, |peers| {
                                present_ids
                                    .iter()
                                    .filter(|&&other| other != pid && peers.contains_key(&other))
                                    .count()
                            });
                            let pos = rel.llr_pos
                                * extreme_fanout_multiplier(nl, is_org)
                                * high_rho_multiplier(n_co);
                            if ch == b'f' {
                                agg.f_cnt += 1;
                                if pos > 0.0 {
                                    agg.f_pos_cnt += 1;
                                }
                                agg.f_cred += per_npi_fanout_credit(nl);
                                agg.f_pos += pos;
                                agg.f_neg += rel.llr_neg;
                            } else {
                                agg.m_cnt += 1;
                                if pos > 0.0 {
                                    agg.m_pos_cnt += 1;
                                }
                                agg.m_cred += per_npi_fanout_credit(nl);
                                agg.m_pos += pos;
                                agg.m_neg += rel.llr_neg;
                            }
                            agg.strongest_vote = agg.strongest_vote.max(pos);
                            agg.min_nlocs = if agg.min_nlocs == 0 {
                                nl
                            } else {
                                agg.min_nlocs.min(nl)
                            };
                            let pname = &parent_names[pid as usize];
                            let credit = round5(pos);
                            payer_logits[bidx].insert(pname.as_str(), credit);
                            if credits_file.is_some() {
                                write!(&mut out_credits, "{npi}\t")?;
                                write_pg_escaped(&mut out_credits, bmetas[bidx].bk)?;
                                out_credits.write_all(b"\t")?;
                                write_pg_escaped(&mut out_credits, pname)?;
                                writeln!(&mut out_credits, "\t{}\t{credit:.5}", char::from(ch))?;
                                credit_rows += 1;
                            }
                        }
                    }
                }

                let anchor_candidates: Vec<DistanceAnchorCandidate> = bmetas
                    .iter()
                    .enumerate()
                    .map(|(i, bm)| DistanceAnchorCandidate {
                        has_pri: bm.has_pri,
                        has_recent_pri: bm.has_recent_pri,
                        has_doc: bm.has_doc,
                        has_pecos: bm.has_pecos,
                        positive_payer_count: baggs[i].f_pos_cnt + baggs[i].m_pos_cnt,
                        geo: bm.geo,
                    })
                    .collect();
                let (anchor_geos, is_anchor_flags, drop_stale_pri) =
                    select_distance_anchors(&anchor_candidates);
                let active_anchor_states: Vec<[u8; 2]> = if drop_stale_pri {
                    let mut states = Vec::new();
                    for (i, bm) in bmetas.iter().enumerate() {
                        if is_anchor_flags[i] && bm.state != [0, 0] && !states.contains(&bm.state) {
                            states.push(bm.state);
                        }
                    }
                    states
                } else {
                    primary_states
                };

                let mut b_logits = vec![0.0_f64; bmetas.len()];
                for (i, bm) in bmetas.iter().enumerate() {
                    let is_anchor = is_anchor_flags[i];
                    let dist = if is_anchor {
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
                    let mut bldg_absence = total_absence;
                    if bm.state != [0, 0] {
                        for &pid in fhir_nlocs.keys() {
                            if let Some(cov) = covered_states_map.get(&(b'f', pid)) {
                                let rel = em
                                    .fhir
                                    .get(&pid)
                                    .copied()
                                    .unwrap_or_else(SourceReliability::default_fhir);
                                let npi_st =
                                    npi_payer_states.get(&(b'f', pid)).map_or(&[][..], Vec::as_slice);
                                if should_skip_regional_silence(bm.state, cov, rel.n_npis, npi_st) {
                                    bldg_absence -= rel.llr_neg;
                                }
                            }
                        }
                        for &pid in mrf_nlocs.keys() {
                            if let Some(cov) = covered_states_map.get(&(b'm', pid)) {
                                let rel = em
                                    .mrf
                                    .get(&pid)
                                    .copied()
                                    .unwrap_or_else(SourceReliability::default_mrf);
                                let npi_st =
                                    npi_payer_states.get(&(b'm', pid)).map_or(&[][..], Vec::as_slice);
                                if should_skip_regional_silence(bm.state, cov, rel.n_npis, npi_st) {
                                    bldg_absence -= rel.llr_neg;
                                }
                            }
                        }
                    }
                    let agg = baggs[i];
                    b_logits[i] = compute_building_global_logit(&BuildingScoreInput {
                        has_cms_doctors: bm.has_doc,
                        has_pecos_ffs: bm.has_pecos,
                        has_nppes_primary: bm.has_pri,
                        has_recent_nppes_primary: bm.has_recent_pri,
                        n_cms_doctors_buildings: n_doc_bldgs,
                        n_pecos_ffs_buildings: n_pecos_bldgs,
                        npi_has_primary_anywhere: has_pri_any,
                        is_organization: is_org,
                        distance_to_anchor_miles: dist,
                        is_distance_anchor: is_anchor,
                        moved_out_of_state: moved_oos,
                        npi_total_absence_logit: bldg_absence,
                        present_fhir_pos_sum: agg.f_pos,
                        present_fhir_neg_sum: agg.f_neg,
                        present_mrf_pos_sum: agg.m_pos,
                        present_mrf_neg_sum: agg.m_neg,
                        distinct_fhir_count: agg.f_cnt,
                        distinct_mrf_only_count: agg.m_cnt,
                    });
                }
                let best_logit = best_street_office_logit(
                    b_logits.iter().copied().zip(bmetas.iter().map(|bm| bm.has_street_row)),
                );

                // Emit one COPY TSV line per stage row (including explicit reset on type='mail').
                for r in npi_stage {
                    let is_mail = (r.flags & FLAG_IS_MAIL) != 0;
                    let is_hosp = !is_mail
                        && (hospital_hashes.contains(&r.bldg_hash)
                            || aliases.hospital_buildings.contains(&(npi, r.bldg_hash)));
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
                            let raw = b_logits[bidx];
                            let logit = if is_org
                                || raw >= best_logit - BEST_OFFICE_MARGIN - OFFICE_MARGIN_TOLERANCE
                            {
                                raw
                            } else {
                                let is_confirmed = r
                                    .office_key
                                    .is_some_and(|key| confirmed_offices.contains(&key));
                                let exact_payers = r
                                    .office_key
                                    .and_then(|key| exact_office_payers.get(&key))
                                    .map_or(0, HashSet::len)
                                    as u32;
                                let escape = (is_confirmed
                                    && independently_supported(
                                        raw,
                                        agg.f_cnt + agg.m_cnt,
                                        agg.strongest_vote,
                                    ))
                                    || independently_supported_exact(
                                        raw,
                                        exact_payers,
                                        agg.strongest_vote,
                                    );
                                if escape {
                                    raw
                                } else {
                                    cap_below_best_office(raw, best_logit)
                                }
                            };
                            let (gl, sc, tr) = finalize_row_score(
                                logit,
                                false,
                                (r.flags & FLAG_PREC_UNKNOWN) != 0,
                                (r.flags & FLAG_PREC_CITY_ZIP) != 0,
                            );
                            let is_anchored = bm.has_doc || bm.has_pri || bm.has_pecos;
                            let capped_raw = (logit < raw).then_some(raw);
                            let logits_json = serialize_row_payer_logits(
                                &payer_logits[bidx],
                                is_anchored,
                                capped_raw,
                            )?;
                            (
                                agg.f_cnt + agg.m_cnt,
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
                    write_pg_escaped(&mut out_scores, &r.building_key)?;
                    let hosp_s = if is_hosp { "t" } else { "f" };
                    if min_nl > 0 {
                        write!(
                            &mut out_scores,
                            "\t{d_tot}\t{d_f}\t{d_m}\t{fc:.2}\t{mc:.2}\t{hosp_s}\t{min_nl}\t{logit_val:.5}\t{score}\t{tier}\t"
                        )?;
                    } else {
                        write!(
                            &mut out_scores,
                            "\t{d_tot}\t{d_f}\t{d_m}\t{fc:.2}\t{mc:.2}\t{hosp_s}\t\\N\t{logit_val:.5}\t{score}\t{tier}\t"
                        )?;
                    }
                    write_pg_escaped(&mut out_scores, &logits)?;
                    out_scores.write_all(b"\n")?;
                }

                if out_scores.len() >= 1024 * 1024 {
                    let mut guard = scores_file.lock().unwrap();
                    guard.write_all(&out_scores)?;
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
                let mut guard = scores_file.lock().unwrap();
                guard.write_all(&out_scores)?;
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
    scores_file.into_inner().unwrap().flush()?;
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
        let mut sources = Vec::new();
        for (&pid, &sr) in &em.fhir {
            let cov = covered_states_map
                .get(&(b'f', pid))
                .map_or(&[][..], Vec::as_slice);
            sources.push(SourceStatOut {
                channel: "f".to_owned(),
                parent_key: interner.name(pid).to_owned(),
                n_npis: sr.n_npis,
                avg_locs_per_npi: (sr.avg_locs_per_npi * 1000.0).round() / 1000.0,
                p: (sr.p * 10000.0).round() / 10000.0,
                q: (sr.q * 10000.0).round() / 10000.0,
                llr_pos: (sr.llr_pos * 10000.0).round() / 10000.0,
                llr_neg: (sr.llr_neg * 10000.0).round() / 10000.0,
                covered_states: format_covered_states(cov),
                high_rho_peers: format_high_rho_peers(rho_peers.get(&(b'f', pid)), parent_names),
            });
        }
        for (&pid, &sr) in &em.mrf {
            let cov = covered_states_map
                .get(&(b'm', pid))
                .map_or(&[][..], Vec::as_slice);
            sources.push(SourceStatOut {
                channel: "m".to_owned(),
                parent_key: interner.name(pid).to_owned(),
                n_npis: sr.n_npis,
                avg_locs_per_npi: (sr.avg_locs_per_npi * 1000.0).round() / 1000.0,
                p: (sr.p * 10000.0).round() / 10000.0,
                q: (sr.q * 10000.0).round() / 10000.0,
                llr_pos: (sr.llr_pos * 10000.0).round() / 10000.0,
                llr_neg: (sr.llr_neg * 10000.0).round() / 10000.0,
                covered_states: format_covered_states(cov),
                high_rho_peers: format_high_rho_peers(rho_peers.get(&(b'm', pid)), parent_names),
            });
        }
        sources.sort_by(|a, b| {
            b.n_npis
                .cmp(&a.n_npis)
                .then_with(|| a.parent_key.cmp(&b.parent_key))
        });

        let mut clone_merges = Vec::new();
        for (&src_id, &dst_id) in &clone_map_f {
            clone_merges.push(CloneMergeOut {
                channel: "f".to_owned(),
                source_parent: interner.name(src_id).to_owned(),
                merged_into: interner.name(dst_id).to_owned(),
            });
        }
        for (&src_id, &dst_id) in &clone_map_m {
            clone_merges.push(CloneMergeOut {
                channel: "m".to_owned(),
                source_parent: interner.name(src_id).to_owned(),
                merged_into: interner.name(dst_id).to_owned(),
            });
        }
        clone_merges.sort_by(|a, b| {
            a.channel
                .cmp(&b.channel)
                .then_with(|| a.source_parent.cmp(&b.source_parent))
        });

        let high_rho_pairs = high_rho
            .into_iter()
            .map(|(l, r, rho, shared)| HighRhoOut {
                left_channel: (l.0 as char).to_string(),
                left_parent: interner.name(l.1).to_owned(),
                right_channel: (r.0 as char).to_string(),
                right_parent: interner.name(r.1).to_owned(),
                rho: (rho * 10000.0).round() / 10000.0,
                shared_npis: shared,
            })
            .collect();

        let mut dropped: Vec<String> = dropped_fhir_sources.into_iter().collect();
        dropped.sort();

        let report = StatsReport {
            scoring_version: SCORING_VERSION,
            building_identity_version: BUILDING_IDENTITY_VERSION,
            total_stage_rows,
            total_credit_rows: credit_rows,
            total_fhir_rows_in,
            total_mrf_rows_in,
            dropped_stale_fhir_sources: dropped,
            score_ge_45_rows: ge_45,
            tier_counts,
            p_doc: (em.p_doc * 10000.0).round() / 10000.0,
            q_doc: (em.q_doc * 10000.0).round() / 10000.0,
            p_pri: (em.p_pri * 10000.0).round() / 10000.0,
            q_pri: (em.q_pri * 10000.0).round() / 10000.0,
            elapsed_seconds: (t0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
            clone_merges,
            high_rho_pairs,
            sources,
        };
        let mut stats_writer = BufWriter::new(File::create(sp)?);
        serde_json::to_writer_pretty(&mut stats_writer, &report)?;
        stats_writer.flush()?;
    }

    if !args.keep_work {
        for sh in 0..args.shards {
            let _ = fs::remove_file(shard_path(&args.work_dir, "stage", sh));
            let _ = fs::remove_file(shard_path(&args.work_dir, "payer", sh));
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
