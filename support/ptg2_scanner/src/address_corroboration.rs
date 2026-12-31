//! Cross-payer building-level address corroboration and echo-guarded
//! Empirical-Bayes (Dawid-Skene) log-odds scoring engine.
//!
//! Shared between the streaming `address_corroboration_score` CLI binary and
//! the optional PyO3 Python extension so Rust, Python, and PostgreSQL SQL stay
//! strictly aligned with zero hardcoded payer brand quality weights.

use std::collections::{BTreeMap, HashMap, HashSet};

pub use crate::address_building_key::{
    alias_normalize_compat_sig, normalize_building_key, normalize_building_key_and_compat,
    normalize_building_key_and_compat_with_line2, BUILDING_IDENTITY_VERSION,
};
pub use crate::address_corroboration_sites::{
    compat_signatures_compatible, has_compat_conflict, has_mailbox_hint, is_mailbox_canonical,
    is_mailbox_lines, is_po_box_street_norm, parse_subpremise_parts, resolve_site_signatures,
    site_key_for_resolved_sig, subpremise_conflicts, subtract_calendar_months, SubpremiseParts,
};

pub const SCORING_VERSION: u32 = 14;

pub const DEFAULT_MIN_ADDRESS_SCORE: i16 = 45;
pub const DEFAULT_HYBRID_FALLBACK_SCORE: i16 = 20;
pub const DEFAULT_HIGH_RECALL_THRESHOLD: i16 = 10;
pub const DEFAULT_STRICT_THRESHOLD: i16 = 85;
pub const SECONDARY_EXACT_ESCAPE_MIN_PAYERS: u32 = 2;
pub const EXACT_OFFICE_ESCAPE_MIN_PAYERS: u32 = 3;
pub const EXACT_OFFICE_ESCAPE_SCORE_THRESHOLD: i16 = 95;
pub const EXTREME_FANOUT_FREE_LOCS: u32 = 15;
pub const EXTREME_FANOUT_EXP: f64 = 0.25;
pub const EXTREME_FANOUT_TAIL_CAP_LOCS: u32 = 25;
pub const ABSENCE_SENSITIVITY_CAP: f64 = 0.80;
pub const ABSENCE_LLR_TEMPER: f64 = 0.85;
pub const EM_Q_PRIOR_MIN: f64 = 0.20;
pub const EM_Q_PRIOR_STRENGTH: f64 = 30.0;
pub const REGIONAL_SILENCE_MIN_REL_PENETRATION: f64 = 0.20;
pub const REGIONAL_SILENCE_MIN_NPIS: u64 = 100;

// V11 Two-Level GLS (GLS-B) & continuous soft competition gap constants.
pub const GLS_RHO0: f64 = 0.15;
pub const GLS_RHO1: f64 = 0.50;
pub const COMPETITION_GAMMA: f64 = 0.50;
pub const COMPETITION_M0: f64 = 1.25;
pub const DEFAULT_EM_ITERS: usize = 10;

// V13 symmetric distant stale-cms_doctors revocation, negative-LLR saturation,
// and zero-winner fragmented-consensus relief constants.
pub const STALE_DOC_REVOKE_MIN_MILES: f64 = 150.0;
pub const STALE_DOC_REVOKE_FRESH_MONTHS: u32 = 6;
pub const STALE_DOC_REVOKE_ESTABLISHED_MONTHS: u32 = 12;
pub const STALE_DOC_REVOKE_ESTABLISHED_MAX_EXCESS_FAMILIES: u32 = 1;
pub const PN_SATURATION_THRESHOLD: f64 = -2.2;
pub const PN_SATURATION_SLOPE: f64 = 0.35;
pub const ZERO_WINNER_LOGIT_THRESHOLD: f64 = -0.20;
pub const ZERO_WINNER_MIN_POS_FAMILIES: u32 = 3;
pub const ZERO_WINNER_MIN_ANCHORED_POS_FAMILIES: u32 = 2;
pub const ZERO_WINNER_PN_DAMP: f64 = 0.25;

/// Smoothly saturate extreme absent-payer negative LLR (`pn < -2.2`) so fragmented
/// multi-office payer disagreement cannot overwhelm strong positive evidence.
#[inline]
pub fn saturate_negative_llr(pn: f64) -> f64 {
    if pn < PN_SATURATION_THRESHOLD {
        PN_SATURATION_THRESHOLD + PN_SATURATION_SLOPE * (pn - PN_SATURATION_THRESHOLD)
    } else {
        pn
    }
}

/// True when an NUCC taxonomy code belongs to a high-telehealth multi-state specialty
/// (Psychiatry `2084P*` or Radiology `2085*`) exempt from distant stale-`cms_doctors` revocation.
#[inline]
pub fn is_telehealth_taxonomy_code(code: &str) -> bool {
    let trimmed = code.trim();
    trimmed.starts_with("2084P") || trimmed.starts_with("2085")
}

// A source's fitted evidence counts in full, for a listing and for silence, so
// this bias puts address_score = 45 at one unit of net evidence.
pub const V5_LOGIT_BIAS: f64 = -1.20;
pub const FANOUT_EXP: f64 = 0.50;
// Beyond this margin an office needs independent confirmation to escape the cap.
pub const BEST_OFFICE_MARGIN: f64 = 1.5;
// Equal evidence gaps can differ by a few floating-point steps after summing votes.
pub const OFFICE_MARGIN_TOLERANCE: f64 = 1e-12;
// Highest logit that still rounds to address_score = 44.
pub const BELOW_DEFAULT_LOGIT: f64 = -0.2412;

pub const W_CMS_DOCTORS: f64 = 1.35;
pub const W_CMS_DOCTORS_ABSENT: f64 = -0.30;
pub const DOC_FANOUT_EXP: f64 = 0.25;
pub const W_PECOS_FFS: f64 = 0.90;
pub const W_PECOS_FFS_CO_BONUS: f64 = 0.20;
pub const PECOS_FANOUT_EXP: f64 = 0.25;
pub const W_NPPES_PRIMARY: f64 = 1.55;
pub const W_NPPES_PRIMARY_ABSENT: f64 = -0.25;
pub const W_RECENT_PRIMARY_HERE: f64 = 0.50;
pub const ZERO_EVIDENCE_PENALTY: f64 = -1.50;

pub const GEO_NEAR_MILES: f64 = 20.0;
pub const GEO_NEAR_BONUS: f64 = 0.15;
pub const GEO_MID_MILES: f64 = 60.0;
pub const GEO_FAR_MILES: f64 = 150.0;
pub const GEO_MID_PENALTY: f64 = -0.60;
pub const GEO_FAR_PENALTY: f64 = -1.05;
pub const MOVED_OOS_FALLBACK_PENALTY: f64 = -0.95;
pub const ANCHOR_CORROBORATION_MIN_PAYERS: u32 = 2;

pub const LOGIT_CLAMP: f64 = 15.0;

// Optional role-local modifiers applied during per-network LOO scoring.
pub const SELF_HOURS_BONUS: f64 = 0.20;
pub const SELF_ROLE_FANOUT_MEDIUM_MIN: usize = 6;
pub const SELF_ROLE_FANOUT_MEDIUM_PENALTY: f64 = -0.15;
pub const SELF_ROLE_FANOUT_HIGH_MIN: usize = 11;
pub const SELF_ROLE_FANOUT_HIGH_PENALTY: f64 = -0.35;
pub const SELF_ROLE_STALE_DAYS_MEDIUM: i32 = 30;
pub const SELF_ROLE_STALE_DAYS_MEDIUM_PENALTY: f64 = -1.40;
pub const SELF_ROLE_STALE_DAYS_HIGH: i32 = 90;
pub const SELF_ROLE_STALE_DAYS_HIGH_PENALTY: f64 = -2.20;
pub const SELF_HCS_MISMATCH_PENALTY: f64 = -1.50;

// Unsupervised clone, asymmetric subset-clone, and complete-linkage echo-family thresholds.
pub const CLONE_MIN_SIZE_RATIO: f64 = 0.45;
pub const CLONE_MIN_CONTAINMENT: f64 = 0.85;
pub const CLONE_MIN_JACCARD: f64 = 0.60;
pub const CLONE_SUBSET_MIN_PAIRS: usize = 20;
pub const CLONE_SUBSET_MIN_GLOBAL_CONT_PCT: u128 = 94;
pub const CLONE_SUBSET_MIN_SHARED_CONT_PCT: u128 = 96;
pub const CLONE_SUBSET_MIN_BIG_CONT_PCT: u128 = 50;
pub const CLONE_SUBSET_MIN_SHARED_NPIS: usize = 15;
pub const ECHO_FAMILY_MIN_PAIRS: usize = 40;
pub const ECHO_FAMILY_MIN_SHARED_NPIS: usize = 15;
pub const ECHO_FAMILY_LINK_SIM_SQ_NUM: u128 = 7_225; // 0.85^2 * 10_000
pub const ECHO_FAMILY_MIN_PAIR_SIM_SQ_NUM: u128 = 4_225; // 0.65^2 * 10_000
pub const ECHO_FAMILY_SIM_SQ_DEN: u128 = 10_000;
pub const HIGH_RHO_DIAGNOSTIC_MAX_PAIRS: usize = 2_000;
pub const HIGH_RHO_THRESHOLD: f64 = 0.78;

const SHARED_FHIR_HOST_SUBSTRINGS: &[&str] = &[
    "1up.health",
    "availity.com",
    "onyxhealth.io",
    "interopx.com",
    "edifecs.com",
    "healthsparq.com",
    "sapphire-digital.com",
    "safhir.io",
    "mulesoft.com",
    "azure-api.net",
    "amazonaws.com",
];

// Deterministic corporate-parent deduplication rules (never confer quality weights).
const CORPORATE_PARENT_RULES: &[(&str, &[&str])] = &[
    (
        "HAP",
        &[
            "hap.org",
            "health alliance plan",
            "hap midwest",
            "hap empowered",
        ],
    ),
    ("CARESOURCE", &["caresource", "common ground"]),
    (
        "UNITEDHEALTH_GROUP",
        &[
            "unitedhealth",
            "uhc.com",
            "optum",
            "all savers",
            "oxford health",
        ],
    ),
    ("COFINITY", &["cofinity"]),
    (
        "CVS_AETNA",
        &["aetna", "cvs health", "cvshealth", "meritain"],
    ),
    ("HUMANA", &["humana"]),
    ("CIGNA_GROUP", &["cigna", "evernorth"]),
    (
        "ELEVANCE_HEALTH",
        &[
            "anthem",
            "elevance",
            "wellpoint",
            "empire blue",
            "amerigroup",
            "community insurance company",
            "healthy alliance life",
            "compcare health services",
            "blue cross blue shield of wisconsin",
        ],
    ),
    (
        "CENTENE",
        &[
            "centene",
            "ambetter",
            "meridian health plan",
            "buckeye community",
            "coordinated care",
            "celtic insurance",
            "wellcare",
            "sunshine state",
            "peach state",
            "superior healthplan",
            "superior health plan",
            "absolute total care",
            "allwell",
            "magnolia health",
            "home state health",
            "health net",
            "silver summit",
            "western sky",
            "trillium",
            "fidelis",
            "arkansas health",
            "pa health",
            "qca health plan",
            "qualchoice",
            "arizona complete health",
            "iowa total care",
        ],
    ),
    (
        "BCBS_MICHIGAN",
        &[
            "blue cross blue shield of michigan",
            "blue cross and blue shield of michigan",
            "blue care network",
            "bcbsm",
        ],
    ),
    ("PRIORITY_HEALTH", &["priority health", "priorityhealth"]),
    ("MCLAREN", &["mclaren"]),
    ("MOLINA_HEALTHCARE", &["molina"]),
    (
        "OSCAR_HEALTH",
        &[
            "oscar health",
            "oscar insurance",
            "oscar buckeye",
            "oscar garden state",
            "hioscar",
        ],
    ),
    ("KAISER_PERMANENTE", &["kaiser"]),
    ("NOMI_HEALTH", &["nomi health", "nomihealth"]),
    ("SELECTHEALTH", &["selecthealth", "select health"]),
    (
        "HIGHMARK_HEALTH",
        &["highmark", "api.hmhs.com", "united concordia"],
    ),
    ("HEALTHPARTNERS", &["healthpartners", "health partners"]),
    (
        "IBX_AMERIHEALTH",
        &["amerihealth", "independence blue", "ibx.com"],
    ),
    (
        "HCSC",
        &[
            "hcsc",
            "health care service corporation",
            "cmsinterop.tmhp.com",
            "blue cross and blue shield of texas",
            "blue cross blue shield of texas",
            "blue cross and blue shield of illinois",
            "blue cross blue shield of illinois",
            "blue cross and blue shield of new mexico",
            "blue cross blue shield of new mexico",
            "blue cross and blue shield of oklahoma",
            "blue cross blue shield of oklahoma",
            "blue cross and blue shield of montana",
            "blue cross blue shield of montana",
            "bcbstx",
            "bcbsil",
            "bcbsnm",
            "bcbsok",
            "bcbsmt",
        ],
    ),
    ("CAMBIA_REGENCE", &["regence", "cambia", "bridgespan"]),
    (
        "FLORIDA_BLUE",
        &[
            "florida blue",
            "guidewell",
            "blue cross blue shield of florida",
            "blue cross and blue shield of florida",
            "health options, inc",
            "health options inc",
        ],
    ),
    (
        "COMMUNITY_HEALTH_CHOICE",
        &["community health choice", "communityhealthchoice.org"],
    ),
    ("BLUE_SHIELD_CA", &["blue shield of california"]),
    (
        "BCBS_LOUISIANA",
        &[
            "lablue.com",
            "louisiana health service",
            "hmo louisiana",
            "blue cross and blue shield of louisiana",
            "blue cross blue shield of louisiana",
        ],
    ),
    ("PARAMOUNT", &["paramount"]),
    (
        "MEDICAL_MUTUAL",
        &["medical mutual", "medical health insuring"],
    ),
    ("PHP_MI", &["physicians health plan", "u of m health plan"]),
];

#[inline]
fn truncate_ascii_or_char(s: &str, max_chars: usize) -> String {
    if s.len() <= max_chars {
        return s.to_owned();
    }
    s.chars().take(max_chars).collect()
}

fn clean_token(value: &str, max_len: usize) -> String {
    let mut out = String::with_capacity(value.len().min(max_len));
    let mut pending_sep = false;
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() {
            if pending_sep && !out.is_empty() && out.len() < max_len {
                out.push('_');
            }
            pending_sep = false;
            if out.len() < max_len {
                out.push((b as char).to_ascii_uppercase());
            }
            if out.len() >= max_len {
                break;
            }
        } else if !out.is_empty() {
            pending_sep = true;
        }
    }
    out
}

pub fn extract_host(api_base: &str) -> String {
    let trimmed = api_base.trim().to_ascii_lowercase();
    let without_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or(&trimmed);
    let host_port = without_scheme.split('/').next().unwrap_or("");
    host_port.split(':').next().unwrap_or("").trim().to_owned()
}

fn is_excluded_corporate_parent(parent_key: &str, combined: &str) -> bool {
    parent_key == "HEALTHPARTNERS"
        && (combined.contains("primary health partners")
            || combined.contains("primary-healthpartners")
            || combined.contains("primaryhealthpartners"))
}

/// Resolve one payer source or marketplace issuer into a canonical corporate-parent key.
pub fn normalize_payer_parent_key(
    org_name: Option<&str>,
    api_base: Option<&str>,
    registry_group_name: Option<&str>,
) -> String {
    let org_text = org_name.unwrap_or("").trim();
    let api_text = api_base.unwrap_or("").trim();
    let group_text = registry_group_name.unwrap_or("").trim();

    if org_text.eq_ignore_ascii_case("HAP") {
        return "HAP".to_owned();
    }

    let mut combined =
        String::with_capacity(group_text.len() + org_text.len() + api_text.len() + 2);
    for ch in group_text.chars() {
        combined.extend(ch.to_lowercase());
    }
    combined.push(' ');
    for ch in org_text.chars() {
        combined.extend(ch.to_lowercase());
    }
    combined.push(' ');
    for ch in api_text.chars() {
        combined.extend(ch.to_lowercase());
    }

    for &(parent_key, tokens) in CORPORATE_PARENT_RULES {
        if !is_excluded_corporate_parent(parent_key, &combined)
            && tokens.iter().any(|tok| combined.contains(tok))
        {
            return parent_key.to_owned();
        }
    }

    if !group_text.is_empty() {
        let g = clean_token(group_text, 64);
        if !g.is_empty() {
            return format!("GROUP:{g}");
        }
    }

    let host = extract_host(api_text);
    if !host.is_empty()
        && !SHARED_FHIR_HOST_SUBSTRINGS
            .iter()
            .any(|shared| host.contains(shared))
    {
        return format!("HOST:{}", truncate_ascii_or_char(&host, 80));
    }

    let o = clean_token(org_text, 64);
    if !o.is_empty() {
        return format!("ORG:{o}");
    }

    if !api_text.is_empty() {
        return format!("API:{}", clean_token(api_text, 80));
    }

    "ORG:UNKNOWN".to_owned()
}

#[inline]
pub fn confidence_tier_for_score(score: i16) -> i16 {
    if score >= 75 {
        5
    } else if score >= 60 {
        4
    } else if score >= 45 {
        3
    } else if score >= 20 {
        2
    } else {
        1
    }
}

#[inline]
pub fn score_from_logit(logit: f64) -> i16 {
    let z = logit.clamp(-LOGIT_CLAMP, LOGIT_CLAMP);
    let p = 100.0 / (1.0 + (-z).exp());
    (p.round() as i16).clamp(0, 100)
}

#[inline]
pub fn per_npi_fanout_credit(n_locs: u32) -> f64 {
    1.0 / (n_locs.max(1) as f64).powf(FANOUT_EXP)
}

#[inline]
pub fn extreme_fanout_multiplier(n_locs: u32, is_organization: bool) -> f64 {
    if is_organization || n_locs <= EXTREME_FANOUT_FREE_LOCS {
        1.0
    } else {
        let nl = n_locs as f64;
        (EXTREME_FANOUT_FREE_LOCS as f64 / nl)
            .powf(EXTREME_FANOUT_EXP)
            .min(EXTREME_FANOUT_TAIL_CAP_LOCS as f64 / nl)
    }
}

#[inline]
pub fn high_rho_multiplier(n_co_peers: usize) -> f64 {
    if n_co_peers == 0 {
        1.0
    } else {
        1.0 / ((1 + n_co_peers) as f64).sqrt()
    }
}

#[inline]
pub fn is_organization_subtype(subtype: Option<&str>) -> bool {
    matches!(
        subtype.map(str::trim),
        Some(s) if s.eq_ignore_ascii_case("organization")
            || s.eq_ignore_ascii_case("provider_directory_organization")
    )
}

#[inline]
pub fn should_skip_regional_silence(
    bldg_state: [u8; 2],
    covered_states: &[[u8; 2]],
    source_n_npis: u64,
    npi_payer_states: &[[u8; 2]],
) -> bool {
    bldg_state != [0, 0]
        && source_n_npis >= REGIONAL_SILENCE_MIN_NPIS
        && !covered_states.is_empty()
        && !covered_states.contains(&bldg_state)
        && !npi_payer_states.contains(&bldg_state)
}

#[inline]
pub fn haversine_miles(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    const EARTH_RADIUS_MILES: f64 = 3958.7613;
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();
    let rlat1 = lat1.to_radians();
    let rlat2 = lat2.to_radians();
    let a = (dlat * 0.5).sin().powi(2) + rlat1.cos() * rlat2.cos() * (dlon * 0.5).sin().powi(2);
    2.0 * EARTH_RADIUS_MILES * a.clamp(0.0, 1.0).sqrt().asin()
}

#[inline]
pub fn geo_distance_logit(distance_miles: Option<f64>, is_anchor: bool, moved_oos: bool) -> f64 {
    if is_anchor {
        return 0.0;
    }
    match distance_miles {
        None => {
            if moved_oos {
                MOVED_OOS_FALLBACK_PENALTY
            } else {
                0.0
            }
        }
        Some(d) if d <= GEO_NEAR_MILES => GEO_NEAR_BONUS,
        Some(d) if d <= GEO_MID_MILES => 0.0,
        Some(d) if d <= GEO_FAR_MILES => GEO_MID_PENALTY,
        Some(_) => GEO_FAR_PENALTY,
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SourceReliability {
    pub p: f64,
    pub q: f64,
    pub avg_locs_per_npi: f64,
    pub n_npis: u64,
    pub llr_pos: f64,
    pub llr_neg: f64,
}

impl SourceReliability {
    pub fn default_fhir() -> Self {
        Self::from_pq(0.70, 0.22, 2.0, 0)
    }

    pub fn default_mrf() -> Self {
        Self::from_pq(0.50, 0.22, 2.0, 0)
    }

    pub fn from_pq(p: f64, q: f64, avg_locs_per_npi: f64, n_npis: u64) -> Self {
        let llr_pos = (p / q).ln().max(0.0);
        let p_neg = p.min(ABSENCE_SENSITIVITY_CAP);
        let llr_neg = (ABSENCE_LLR_TEMPER * ((1.0 - p_neg) / (1.0 - q)).ln()).min(0.0);
        Self {
            p,
            q,
            avg_locs_per_npi,
            n_npis,
            llr_pos,
            llr_neg,
        }
    }
}

#[derive(Debug, Clone)]
pub struct EmNpiSample {
    pub is_org: bool,
    pub has_doc_any: bool,
    pub has_pri_any: bool,
    pub fhir_counts: Vec<(u16, u32)>,     // (parent_id, n_locs)
    pub mrf_only_counts: Vec<(u16, u32)>, // (parent_id, n_locs) excluding fhir parents
    pub buildings: Vec<EmBuildingSample>,
}

#[derive(Debug, Clone)]
pub struct EmBuildingSample {
    pub has_doc: bool,
    pub has_pri: bool,
    pub state: [u8; 2],
    pub fhir_parents: Vec<u16>,
    pub mrf_only_parents: Vec<u16>,
}

#[derive(Debug, Clone)]
pub struct EmModel {
    pub fhir: HashMap<u16, SourceReliability>,
    pub mrf: HashMap<u16, SourceReliability>,
    pub p_doc: f64,
    pub q_doc: f64,
    pub p_pri: f64,
    pub q_pri: f64,
}

/// Run echo-chamber-guarded unsupervised Dawid-Skene EM over sampled NPIs.
pub fn fit_dawid_skene_em(
    samples: &[EmNpiSample],
    global_fhir_avg: &HashMap<u16, (f64, u64)>,
    global_mrf_avg: &HashMap<u16, (f64, u64)>,
    iterations: usize,
) -> EmModel {
    fit_dawid_skene_em_v11(
        samples,
        global_fhir_avg,
        global_mrf_avg,
        &HashMap::new(),
        iterations,
    )
}

/// Convenience wrapper around [`fit_dawid_skene_em_v12`] with an empty regional coverage map.
pub fn fit_dawid_skene_em_v11(
    samples: &[EmNpiSample],
    global_fhir_avg: &HashMap<u16, (f64, u64)>,
    global_mrf_avg: &HashMap<u16, (f64, u64)>,
    family_of: &HashMap<u16, u16>,
    iterations: usize,
) -> EmModel {
    fit_dawid_skene_em_v12(
        samples,
        global_fhir_avg,
        global_mrf_avg,
        family_of,
        &HashMap::new(),
        iterations,
    )
}

struct EmNpiCovSchedule {
    states: Vec<[u8; 2]>,
    bldg_state_idx: Vec<usize>,
    fhir_skip: Vec<bool>,
    mrf_skip: Vec<bool>,
    bldg_fhir_mult: Vec<f64>,
    bldg_fhir_offsets: Vec<usize>,
    bldg_mrf_mult: Vec<f64>,
    bldg_mrf_offsets: Vec<usize>,
}

#[inline]
pub fn em_eb_false_positive_q(nh: f64, nt: f64, avg_locs: f64, slope: f64, max_prior: f64) -> f64 {
    let q0 = if avg_locs.is_finite() {
        (slope * (avg_locs - 0.5)).clamp(EM_Q_PRIOR_MIN, max_prior)
    } else {
        EM_Q_PRIOR_MIN
    };
    ((nh + EM_Q_PRIOR_STRENGTH * q0) / (nt + EM_Q_PRIOR_STRENGTH)).clamp(0.05, 0.80)
}

struct EmScheduleScratch {
    fhir_states: HashMap<u16, Vec<[u8; 2]>>,
    mrf_states: HashMap<u16, Vec<[u8; 2]>>,
    fhir_cnt: HashMap<u16, u32>,
    mrf_cnt: HashMap<u16, u32>,
}

fn build_em_npi_cov_schedule(
    npi: &EmNpiSample,
    global_fhir_avg: &HashMap<u16, (f64, u64)>,
    global_mrf_avg: &HashMap<u16, (f64, u64)>,
    covered_states: &HashMap<(u8, u16), Vec<[u8; 2]>>,
    scratch: &mut EmScheduleScratch,
) -> EmNpiCovSchedule {
    let mut states: Vec<[u8; 2]> = Vec::new();
    let mut bldg_state_idx: Vec<usize> = Vec::with_capacity(npi.buildings.len());
    let has_cov = !covered_states.is_empty();
    scratch.fhir_states.clear();
    scratch.mrf_states.clear();
    scratch.fhir_cnt.clear();
    scratch.mrf_cnt.clear();
    for &(pid, nl) in &npi.fhir_counts {
        scratch.fhir_cnt.insert(pid, nl);
    }
    for &(pid, nl) in &npi.mrf_only_counts {
        scratch.mrf_cnt.insert(pid, nl);
    }
    let mut bldg_fhir_mult: Vec<f64> = Vec::new();
    let mut bldg_fhir_offsets: Vec<usize> = Vec::with_capacity(npi.buildings.len() + 1);
    let mut bldg_mrf_mult: Vec<f64> = Vec::new();
    let mut bldg_mrf_offsets: Vec<usize> = Vec::with_capacity(npi.buildings.len() + 1);
    bldg_fhir_offsets.push(0);
    bldg_mrf_offsets.push(0);

    for b in &npi.buildings {
        let idx = if let Some(pos) = states.iter().position(|&s| s == b.state) {
            pos
        } else {
            states.push(b.state);
            states.len() - 1
        };
        bldg_state_idx.push(idx);
        for &pid in &b.fhir_parents {
            let nl = scratch.fhir_cnt.get(&pid).copied().unwrap_or(1);
            bldg_fhir_mult.push(extreme_fanout_multiplier(nl, npi.is_org));
            if has_cov && b.state != [0, 0] {
                let entry = scratch.fhir_states.entry(pid).or_default();
                if !entry.contains(&b.state) {
                    entry.push(b.state);
                }
            }
        }
        bldg_fhir_offsets.push(bldg_fhir_mult.len());
        for &pid in &b.mrf_only_parents {
            let nl = scratch.mrf_cnt.get(&pid).copied().unwrap_or(1);
            bldg_mrf_mult.push(extreme_fanout_multiplier(nl, npi.is_org));
            if has_cov && b.state != [0, 0] {
                let entry = scratch.mrf_states.entry(pid).or_default();
                if !entry.contains(&b.state) {
                    entry.push(b.state);
                }
            }
        }
        bldg_mrf_offsets.push(bldg_mrf_mult.len());
    }
    let n_st = states.len();
    let mut fhir_skip = vec![false; npi.fhir_counts.len() * n_st];
    let mut mrf_skip = vec![false; npi.mrf_only_counts.len() * n_st];
    if has_cov && n_st > 0 {
        for (fi, &(pid, _)) in npi.fhir_counts.iter().enumerate() {
            let Some(cov) = covered_states.get(&(b'f', pid)) else {
                continue;
            };
            let n_npis = global_fhir_avg.get(&pid).map_or(0, |x| x.1);
            if n_npis < REGIONAL_SILENCE_MIN_NPIS || cov.is_empty() {
                continue;
            }
            let payer_states = scratch
                .fhir_states
                .get(&pid)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let base = fi * n_st;
            for (si, &st) in states.iter().enumerate() {
                fhir_skip[base + si] = should_skip_regional_silence(st, cov, n_npis, payer_states);
            }
        }
        for (mi, &(pid, _)) in npi.mrf_only_counts.iter().enumerate() {
            let Some(cov) = covered_states.get(&(b'm', pid)) else {
                continue;
            };
            let n_npis = global_mrf_avg.get(&pid).map_or(0, |x| x.1);
            if n_npis < REGIONAL_SILENCE_MIN_NPIS || cov.is_empty() {
                continue;
            }
            let payer_states = scratch
                .mrf_states
                .get(&pid)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let base = mi * n_st;
            for (si, &st) in states.iter().enumerate() {
                mrf_skip[base + si] = should_skip_regional_silence(st, cov, n_npis, payer_states);
            }
        }
    }
    EmNpiCovSchedule {
        states,
        bldg_state_idx,
        fhir_skip,
        mrf_skip,
        bldg_fhir_mult,
        bldg_fhir_offsets,
        bldg_mrf_mult,
        bldg_mrf_offsets,
    }
}

/// V12 Two-Level GLS-tempered Dawid-Skene EM with payer likelihoods aligned to the live scorer.
///
/// Aligns E-step payer LLR terms via [`SourceReliability::from_pq`], scoring prior
/// (`V5_LOGIT_BIAS`), organization-exempt bounded fan-out damping, regional state-coverage
/// skipping across both M-step and per-state GLS E-step, and an Empirical-Bayes 30-observation
/// Beta prior on `q`. Anchor terms (`cms_doctors`, `nppes` primary) remain 0.65-tempered fitted
/// log-likelihood ratios.
pub fn fit_dawid_skene_em_v12(
    samples: &[EmNpiSample],
    global_fhir_avg: &HashMap<u16, (f64, u64)>,
    global_mrf_avg: &HashMap<u16, (f64, u64)>,
    family_of: &HashMap<u16, u16>,
    covered_states: &HashMap<(u8, u16), Vec<[u8; 2]>>,
    iterations: usize,
) -> EmModel {
    let mut z_by_npi: Vec<Vec<f64>> = Vec::with_capacity(samples.len());
    let mut schedules: Vec<EmNpiCovSchedule> = Vec::with_capacity(samples.len());
    let mut sched_scratch = EmScheduleScratch {
        fhir_states: HashMap::new(),
        mrf_states: HashMap::new(),
        fhir_cnt: HashMap::new(),
        mrf_cnt: HashMap::new(),
    };
    let mut all_fhir_ids: HashSet<u16> = global_fhir_avg.keys().copied().collect();
    let mut all_mrf_ids: HashSet<u16> = global_mrf_avg.keys().copied().collect();

    for npi in samples {
        for &(pid, _) in &npi.fhir_counts {
            all_fhir_ids.insert(pid);
        }
        for &(pid, _) in &npi.mrf_only_counts {
            all_mrf_ids.insert(pid);
        }
        let mut zs = Vec::with_capacity(npi.buildings.len());
        for b in &npi.buildings {
            let z0 = if b.has_doc && b.has_pri {
                0.90
            } else if b.has_doc || b.has_pri {
                0.72
            } else {
                0.15
            };
            zs.push(z0);
        }
        z_by_npi.push(zs);
        schedules.push(build_em_npi_cov_schedule(
            npi,
            global_fhir_avg,
            global_mrf_avg,
            covered_states,
            &mut sched_scratch,
        ));
    }

    let max_f = all_fhir_ids.iter().copied().max().unwrap_or(0) as usize + 1;
    let max_m = all_mrf_ids.iter().copied().max().unwrap_or(0) as usize + 1;

    let mut p_f = vec![0.70_f64; max_f];
    let mut q_f = vec![0.22_f64; max_f];
    let mut llr_pos_f = vec![0.0_f64; max_f];
    let mut llr_neg_f = vec![0.0_f64; max_f];
    let mut p_m = vec![0.50_f64; max_m];
    let mut q_m = vec![0.22_f64; max_m];
    let mut llr_pos_m = vec![0.0_f64; max_m];
    let mut llr_neg_m = vec![0.0_f64; max_m];
    let mut p_doc = 0.70_f64;
    let mut q_doc = 0.09_f64;
    let mut p_pri = 0.65_f64;
    let mut q_pri = 0.06_f64;

    let iters = iterations.max(1);
    let mut fam_counts: BTreeMap<u16, u32> = BTreeMap::new();
    let mut sum_z_by_state: Vec<f64> = Vec::new();
    let mut sum_oz_by_state: Vec<f64> = Vec::new();
    for _ in 0..iters {
        let mut ph_f = vec![0.0_f64; max_f];
        let mut pt_f = vec![0.0_f64; max_f];
        let mut nh_f = vec![0.0_f64; max_f];
        let mut nt_f = vec![0.0_f64; max_f];
        let mut ph_m = vec![0.0_f64; max_m];
        let mut pt_m = vec![0.0_f64; max_m];
        let mut nh_m = vec![0.0_f64; max_m];
        let mut nt_m = vec![0.0_f64; max_m];
        let (mut pd_h, mut pd_t, mut qd_h, mut qd_t) = (0.0, 0.0, 0.0, 0.0);
        let (mut pp_h, mut pp_t, mut qp_h, mut qp_t) = (0.0, 0.0, 0.0, 0.0);

        for ((npi, zs), sched) in samples.iter().zip(z_by_npi.iter()).zip(schedules.iter()) {
            let n_st = sched.states.len();
            sum_z_by_state.clear();
            sum_z_by_state.resize(n_st, 0.0);
            sum_oz_by_state.clear();
            sum_oz_by_state.resize(n_st, 0.0);
            for ((b, &zi), &si) in npi
                .buildings
                .iter()
                .zip(zs.iter())
                .zip(sched.bldg_state_idx.iter())
            {
                let ozi = 1.0 - zi;
                sum_z_by_state[si] += zi;
                sum_oz_by_state[si] += ozi;
                if npi.has_doc_any && b.has_doc {
                    pd_h += zi;
                    qd_h += ozi;
                }
                if npi.has_pri_any && b.has_pri {
                    pp_h += zi;
                    qp_h += ozi;
                }
                for &pid in &b.fhir_parents {
                    let idx = pid as usize;
                    ph_f[idx] += zi;
                    nh_f[idx] += ozi;
                }
                for &pid in &b.mrf_only_parents {
                    let idx = pid as usize;
                    ph_m[idx] += zi;
                    nh_m[idx] += ozi;
                }
            }
            let sum_z: f64 = sum_z_by_state.iter().sum();
            let sum_oz: f64 = sum_oz_by_state.iter().sum();
            if npi.has_doc_any {
                pd_t += sum_z;
                qd_t += sum_oz;
            }
            if npi.has_pri_any {
                pp_t += sum_z;
                qp_t += sum_oz;
            }
            for (fi, &(pid, _)) in npi.fhir_counts.iter().enumerate() {
                let idx = pid as usize;
                let base = fi * n_st;
                for si in 0..n_st {
                    if !sched.fhir_skip[base + si] {
                        pt_f[idx] += sum_z_by_state[si];
                        nt_f[idx] += sum_oz_by_state[si];
                    }
                }
            }
            for (mi, &(pid, _)) in npi.mrf_only_counts.iter().enumerate() {
                let idx = pid as usize;
                let base = mi * n_st;
                for si in 0..n_st {
                    if !sched.mrf_skip[base + si] {
                        pt_m[idx] += sum_z_by_state[si];
                        nt_m[idx] += sum_oz_by_state[si];
                    }
                }
            }
        }

        p_doc = ((pd_h + 14.0) / (pd_t + 20.0)).clamp(0.25, 0.92);
        q_doc = ((qd_h + 2.0) / (qd_t + 20.0)).clamp(0.03, 0.50);
        p_pri = ((pp_h + 14.0) / (pp_t + 20.0)).clamp(0.25, 0.92);
        q_pri = ((qp_h + 1.5) / (qp_t + 20.0)).clamp(0.03, 0.50);

        for &pid in &all_fhir_ids {
            let idx = pid as usize;
            let (avg_l, n_npis) = global_fhir_avg.get(&pid).copied().unwrap_or((2.0, 0));
            p_f[idx] = ((ph_f[idx] + 21.0) / (pt_f[idx] + 30.0)).clamp(0.18, 0.92);
            q_f[idx] = em_eb_false_positive_q(nh_f[idx], nt_f[idx], avg_l, 0.08, 0.55);
            let rel = SourceReliability::from_pq(p_f[idx], q_f[idx], avg_l, n_npis);
            llr_pos_f[idx] = rel.llr_pos;
            llr_neg_f[idx] = rel.llr_neg;
        }
        for &pid in &all_mrf_ids {
            let idx = pid as usize;
            let (avg_l, n_npis) = global_mrf_avg.get(&pid).copied().unwrap_or((2.0, 0));
            p_m[idx] = ((ph_m[idx] + 15.0) / (pt_m[idx] + 30.0)).clamp(0.18, 0.90);
            q_m[idx] = em_eb_false_positive_q(nh_m[idx], nt_m[idx], avg_l, 0.09, 0.60);
            let rel = SourceReliability::from_pq(p_m[idx], q_m[idx], avg_l, n_npis);
            llr_pos_m[idx] = rel.llr_pos;
            llr_neg_m[idx] = rel.llr_neg;
        }

        // Per-state GLS-tempered E-step aligned with live scoring weights and regional coverage.
        let doc_pos = 0.65 * (p_doc / q_doc).ln();
        let doc_neg = 0.65 * ((1.0 - p_doc) / (1.0 - q_doc)).ln();
        let pri_pos = 0.65 * (p_pri / q_pri).ln();
        let pri_neg = 0.65 * ((1.0 - p_pri) / (1.0 - q_pri)).ln();

        for ((npi, zs), sched) in samples
            .iter()
            .zip(z_by_npi.iter_mut())
            .zip(schedules.iter())
        {
            let n_st = sched.states.len();
            for si in 0..n_st {
                // Exclude zero-information (p <= q) and regionally skipped sources from GLS
                // denominators and E-step contributions for state `si`.
                fam_counts.clear();
                for (fi, &(pid, _)) in npi.fhir_counts.iter().enumerate() {
                    let idx = pid as usize;
                    if p_f[idx] <= q_f[idx] || sched.fhir_skip[fi * n_st + si] {
                        continue;
                    }
                    let fam = family_of.get(&pid).copied().unwrap_or(pid);
                    *fam_counts.entry(fam).or_insert(0) += 1;
                }
                for (mi, &(pid, _)) in npi.mrf_only_counts.iter().enumerate() {
                    let idx = pid as usize;
                    if p_m[idx] <= q_m[idx] || sched.mrf_skip[mi * n_st + si] {
                        continue;
                    }
                    let fam = family_of.get(&pid).copied().unwrap_or(pid);
                    *fam_counts.entry(fam).or_insert(0) += 1;
                }
                let h_sum: f64 = fam_counts
                    .values()
                    .map(|&nc| {
                        let dc = (1.0 - GLS_RHO1) + (GLS_RHO1 - GLS_RHO0) * f64::from(nc);
                        f64::from(nc) / dc
                    })
                    .sum();
                let gls_denom = 1.0 + GLS_RHO0 * h_sum;
                let gls_weight = |pid: u16| -> f64 {
                    let fam = family_of.get(&pid).copied().unwrap_or(pid);
                    let nc = fam_counts.get(&fam).copied().unwrap_or(1);
                    let dc = (1.0 - GLS_RHO1) + (GLS_RHO1 - GLS_RHO0) * f64::from(nc);
                    1.0 / (dc * gls_denom)
                };

                let mut base_ll = V5_LOGIT_BIAS;
                if npi.has_doc_any {
                    base_ll += doc_neg;
                }
                if npi.has_pri_any {
                    base_ll += pri_neg;
                }
                for (fi, &(pid, _)) in npi.fhir_counts.iter().enumerate() {
                    let idx = pid as usize;
                    if p_f[idx] <= q_f[idx] || sched.fhir_skip[fi * n_st + si] {
                        continue;
                    }
                    base_ll += gls_weight(pid) * llr_neg_f[idx];
                }
                for (mi, &(pid, _)) in npi.mrf_only_counts.iter().enumerate() {
                    let idx = pid as usize;
                    if p_m[idx] <= q_m[idx] || sched.mrf_skip[mi * n_st + si] {
                        continue;
                    }
                    base_ll += gls_weight(pid) * llr_neg_m[idx];
                }
                for (bi, ((b, zi), &b_si)) in npi
                    .buildings
                    .iter()
                    .zip(zs.iter_mut())
                    .zip(sched.bldg_state_idx.iter())
                    .enumerate()
                {
                    if b_si != si {
                        continue;
                    }
                    let mut ll = base_ll;
                    if npi.has_doc_any && b.has_doc {
                        ll += doc_pos - doc_neg;
                    }
                    if npi.has_pri_any && b.has_pri {
                        ll += pri_pos - pri_neg;
                    }
                    // Present payers are never regionally skipped for their building's state.
                    let f_mults = &sched.bldg_fhir_mult
                        [sched.bldg_fhir_offsets[bi]..sched.bldg_fhir_offsets[bi + 1]];
                    for (&pid, &fan_mult) in b.fhir_parents.iter().zip(f_mults.iter()) {
                        let idx = pid as usize;
                        if p_f[idx] <= q_f[idx] {
                            continue;
                        }
                        let pos = llr_pos_f[idx] * fan_mult;
                        ll += gls_weight(pid) * (pos - llr_neg_f[idx]);
                    }
                    let m_mults = &sched.bldg_mrf_mult
                        [sched.bldg_mrf_offsets[bi]..sched.bldg_mrf_offsets[bi + 1]];
                    for (&pid, &fan_mult) in b.mrf_only_parents.iter().zip(m_mults.iter()) {
                        let idx = pid as usize;
                        if p_m[idx] <= q_m[idx] {
                            continue;
                        }
                        let pos = llr_pos_m[idx] * fan_mult;
                        ll += gls_weight(pid) * (pos - llr_neg_m[idx]);
                    }
                    let clamped = ll.clamp(-10.0, 10.0);
                    *zi = 1.0 / (1.0 + (-clamped).exp());
                }
            }
        }
    }

    let mut fhir = HashMap::with_capacity(all_fhir_ids.len());
    for pid in all_fhir_ids {
        let idx = pid as usize;
        let (avg_l, n_npis) = global_fhir_avg.get(&pid).copied().unwrap_or((2.0, 0));
        fhir.insert(
            pid,
            SourceReliability::from_pq(p_f[idx], q_f[idx], avg_l, n_npis),
        );
    }
    let mut mrf = HashMap::with_capacity(all_mrf_ids.len());
    for pid in all_mrf_ids {
        let idx = pid as usize;
        let (avg_l, n_npis) = global_mrf_avg.get(&pid).copied().unwrap_or((2.0, 0));
        mrf.insert(
            pid,
            SourceReliability::from_pq(p_m[idx], q_m[idx], avg_l, n_npis),
        );
    }
    EmModel {
        fhir,
        mrf,
        p_doc,
        q_doc,
        p_pri,
        q_pri,
    }
}

/// Union-Find merge of near-identical and asymmetric subset-clone non-anchor feeds
/// within one channel, returning a single-hop flattened `parent_id -> final_root_id` map.
///
/// Expects `u16` parent IDs to be canonically ordered alphabetically so size ties
/// break deterministically by parent name.
pub fn cluster_clone_sources(
    rare_pairs_by_parent: &HashMap<u16, Vec<(u64, u64)>>,
    min_pairs: usize,
) -> HashMap<u16, u16> {
    cluster_clone_sources_v11(
        rare_pairs_by_parent,
        min_pairs,
        CLONE_SUBSET_MIN_SHARED_NPIS,
    )
}

/// Union-Find merge of symmetric near-identical clones and asymmetric subset clones
/// (`global_cont >= 94%`, `shared_cont >= 96%`, `big_shared_cont >= 50%`,
/// `shared_npis >= min_shared_npis`) with single-hop root flattening.
pub fn cluster_clone_sources_v11(
    rare_pairs_by_parent: &HashMap<u16, Vec<(u64, u64)>>,
    min_pairs: usize,
    min_shared_npis: usize,
) -> HashMap<u16, u16> {
    // Pass 1 (symmetric clones) enforces `min_pairs` (50 on full builds); Pass 2
    // (asymmetric subset clones) admits smaller sub-networks down to `CLONE_SUBSET_MIN_PAIRS` (20).
    let subset_min_pairs = min_pairs.min(CLONE_SUBSET_MIN_PAIRS);
    let mut sorted_sets: Vec<(u16, Vec<(u64, u64)>)> = rare_pairs_by_parent
        .iter()
        .filter(|(_, v)| v.len() >= subset_min_pairs)
        .map(|(&k, v)| {
            let mut copy = v.clone();
            copy.sort_unstable();
            copy.dedup();
            (k, copy)
        })
        .filter(|(_, v)| v.len() >= subset_min_pairs)
        .collect();
    sorted_sets.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then_with(|| a.0.cmp(&b.0)));

    let rank_by_id: HashMap<u16, usize> = sorted_sets
        .iter()
        .enumerate()
        .map(|(idx, &(k, _))| (k, idx))
        .collect();
    let mut uf: HashMap<u16, u16> = HashMap::new();
    fn find(uf: &mut HashMap<u16, u16>, mut x: u16) -> u16 {
        let mut trail = Vec::new();
        while let Some(&p) = uf.get(&x) {
            if p == x {
                break;
            }
            trail.push(x);
            x = p;
        }
        for node in trail {
            uf.insert(node, x);
        }
        x
    }
    let union_largest_first = |uf: &mut HashMap<u16, u16>, ka: u16, kb: u16| {
        let ra = find(uf, ka);
        let rb = find(uf, kb);
        if ra == rb {
            return;
        }
        let rank_a = rank_by_id.get(&ra).copied().unwrap_or(usize::MAX);
        let rank_b = rank_by_id.get(&rb).copied().unwrap_or(usize::MAX);
        if rank_a <= rank_b {
            uf.insert(rb, ra);
        } else {
            uf.insert(ra, rb);
        }
    };

    // Pass 1: symmetric near-identical clones (enforces full `min_pairs` floor).
    for (i, &(ka, ref va)) in sorted_sets.iter().enumerate() {
        if va.len() < min_pairs {
            continue;
        }
        for &(kb, ref vb) in sorted_sets.iter().skip(i + 1) {
            if vb.len() < min_pairs {
                continue;
            }
            let min_len = va.len().min(vb.len());
            let max_len = va.len().max(vb.len());
            if (min_len as f64) / (max_len as f64) < CLONE_MIN_SIZE_RATIO {
                continue;
            }
            let inter = sorted_intersection_len(va, vb);
            let cont = (inter as f64) / (min_len as f64);
            let union_len = va.len() + vb.len() - inter;
            let jac = (inter as f64) / (union_len.max(1) as f64);
            if cont >= CLONE_MIN_CONTAINMENT && jac >= CLONE_MIN_JACCARD {
                union_largest_first(&mut uf, ka, kb);
            }
        }
    }

    // Pass 2: directional asymmetric subset-clone absorption.
    // A smaller feed attaches only to its largest qualifying superset; once absorbed,
    // `find(kb) != kb` prevents it from bridging two unrelated larger roots together.
    let by_npi: Vec<HashMap<u64, Vec<u64>>> = sorted_sets
        .iter()
        .map(|(_, pairs)| {
            let mut m: HashMap<u64, Vec<u64>> = HashMap::new();
            for &(npi, bh) in pairs {
                m.entry(npi).or_default().push(bh);
            }
            m
        })
        .collect();
    for i in 0..sorted_sets.len() {
        let (ka, ref va) = sorted_sets[i];
        if find(&mut uf, ka) != ka {
            continue;
        }
        let da = &by_npi[i];
        for j in (i + 1)..sorted_sets.len() {
            let (kb, ref vb) = sorted_sets[j];
            if find(&mut uf, kb) != kb {
                continue;
            }
            let db = &by_npi[j];
            let sm_tot = vb.len() as u128;
            if sm_tot == 0 || vb.len() < CLONE_SUBSET_MIN_PAIRS || va.len() < vb.len() {
                continue;
            }
            let mut shared_npis = 0usize;
            let (mut inter, mut ca, mut cb) = (0u128, 0u128, 0u128);
            for (npi, b_sm) in db {
                if let Some(b_big) = da.get(npi) {
                    shared_npis += 1;
                    ca += b_big.len() as u128;
                    cb += b_sm.len() as u128;
                    inter += sorted_intersection_u64_len(b_big, b_sm) as u128;
                }
            }
            if shared_npis < min_shared_npis || ca == 0 || cb == 0 {
                continue;
            }
            let meets_global = inter * 100 >= CLONE_SUBSET_MIN_GLOBAL_CONT_PCT * sm_tot;
            let meets_shared = inter * 100 >= CLONE_SUBSET_MIN_SHARED_CONT_PCT * cb;
            let meets_big = inter * 100 >= CLONE_SUBSET_MIN_BIG_CONT_PCT * ca;
            if meets_global && meets_shared && meets_big {
                uf.insert(kb, ka);
            }
        }
    }

    let mut remapping = HashMap::new();
    for &(k, _) in &sorted_sets {
        let r = find(&mut uf, k);
        if r != k {
            remapping.insert(k, r);
        }
    }
    remapping
}

/// Cross-channel echo-family link edge meeting exact Ochiai `sim >= 0.85`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EchoFamilyEdge {
    pub left_parent: u16,
    pub right_parent: u16,
    pub similarity: f64,
    pub shared_npis: usize,
}

/// Build strict complete-linkage cross-channel echo families over post-clone-collapse
/// non-anchor observations grouped by canonical `parent_id`.
///
/// Uses exact `u128` squared-Ochiai thresholds (`0.85^2 = 7225/10000` link edge,
/// `0.65^2 = 4225/10000` complete-link check) and blocks merges whenever any
/// cross-cluster pair is unmeasured (`shared_npis < min_shared_npis`) or below `0.65`.
pub fn build_complete_link_echo_families(
    non_anchor_by_parent: &HashMap<u16, Vec<(u64, u64)>>,
    min_pairs: usize,
    min_shared_npis: usize,
) -> (HashMap<u16, u16>, Vec<EchoFamilyEdge>) {
    let (family_of, edges, _blocked) = build_complete_link_echo_families_with_stats(
        non_anchor_by_parent,
        min_pairs,
        min_shared_npis,
    );
    (family_of, edges)
}

/// Complete-linkage cross-channel echo-family clustering returning
/// `(family_of, edges, blocked_missing_pair_merges)`.
pub fn build_complete_link_echo_families_with_stats(
    non_anchor_by_parent: &HashMap<u16, Vec<(u64, u64)>>,
    min_pairs: usize,
    min_shared_npis: usize,
) -> (HashMap<u16, u16>, Vec<EchoFamilyEdge>, usize) {
    let mut srcs: Vec<(u16, HashMap<u64, Vec<u64>>, usize)> = non_anchor_by_parent
        .iter()
        .filter_map(|(&pid, pairs)| {
            let mut by_npi: HashMap<u64, Vec<u64>> = HashMap::new();
            for &(npi, bh) in pairs {
                by_npi.entry(npi).or_default().push(bh);
            }
            let mut total = 0usize;
            for v in by_npi.values_mut() {
                v.sort_unstable();
                v.dedup();
                total += v.len();
            }
            (total >= min_pairs).then_some((pid, by_npi, total))
        })
        .collect();
    srcs.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));

    let k = srcs.len();
    let idx_of: HashMap<u16, usize> = srcs
        .iter()
        .enumerate()
        .map(|(i, &(pid, _, _))| (pid, i))
        .collect();
    // Pairwise cluster incompatibility state: 0 = compatible (sim >= 0.65),
    // 1 = incompatible (unmeasured only), 2 = incompatible (measured < 0.65).
    // Taking element-wise max on cluster merges preserves exact complete-link
    // semantics in O(K^2 + E) total work instead of worst-case O(K^4).
    let mut incompat = vec![1u8; k * k];
    for i in 0..k {
        incompat[i * k + i] = 0;
    }
    let mut edges: Vec<EchoFamilyEdge> = Vec::new();
    for i in 0..k {
        let (pa, ref da, _) = srcs[i];
        for j in (i + 1)..k {
            let (pb, ref db, _) = srcs[j];
            let (small, large) = if da.len() <= db.len() {
                (da, db)
            } else {
                (db, da)
            };
            let mut shared = 0usize;
            let (mut inter, mut ca, mut cb) = (0u128, 0u128, 0u128);
            for (npi, b1) in small {
                if let Some(b2) = large.get(npi) {
                    shared += 1;
                    ca += b1.len() as u128;
                    cb += b2.len() as u128;
                    inter += sorted_intersection_u64_len(b1, b2) as u128;
                }
            }
            if shared < min_shared_npis || ca == 0 || cb == 0 {
                continue;
            }
            let lhs = inter * inter * ECHO_FAMILY_SIM_SQ_DEN;
            let denom = ca * cb;
            let status = if lhs >= ECHO_FAMILY_MIN_PAIR_SIM_SQ_NUM * denom {
                0u8
            } else {
                2u8
            };
            incompat[i * k + j] = status;
            incompat[j * k + i] = status;
            if lhs >= ECHO_FAMILY_LINK_SIM_SQ_NUM * denom {
                let (lo, hi) = if pa < pb { (pa, pb) } else { (pb, pa) };
                let similarity = (inter as f64) / ((ca as f64) * (cb as f64)).sqrt();
                edges.push(EchoFamilyEdge {
                    left_parent: lo,
                    right_parent: hi,
                    similarity,
                    shared_npis: shared,
                });
            }
        }
    }
    edges.sort_by(|a, b| {
        b.similarity
            .total_cmp(&a.similarity)
            .then_with(|| a.left_parent.cmp(&b.left_parent))
            .then_with(|| a.right_parent.cmp(&b.right_parent))
    });

    let mut members: Vec<Vec<usize>> = (0..k).map(|i| vec![i]).collect();
    let mut root_idx: Vec<usize> = (0..k).collect();
    let mut blocked_missing_pair_merges = 0usize;
    for edge in &edges {
        let ra = root_idx[idx_of[&edge.left_parent]];
        let rb = root_idx[idx_of[&edge.right_parent]];
        if ra == rb {
            continue;
        }
        match incompat[ra * k + rb] {
            0 => {}
            1 => {
                blocked_missing_pair_merges += 1;
                continue;
            }
            _ => continue,
        }
        let len_a = members[ra].len();
        let len_b = members[rb].len();
        let (keep, drop_idx) = if len_a > len_b || (len_a == len_b && srcs[ra].0 < srcs[rb].0) {
            (ra, rb)
        } else {
            (rb, ra)
        };
        for o in 0..k {
            let merged = incompat[keep * k + o].max(incompat[drop_idx * k + o]);
            incompat[keep * k + o] = merged;
            incompat[o * k + keep] = merged;
        }
        incompat[keep * k + keep] = 0;
        let moved = std::mem::take(&mut members[drop_idx]);
        for m in moved {
            root_idx[m] = keep;
            members[keep].push(m);
        }
    }

    let mut family_of: HashMap<u16, u16> = HashMap::with_capacity(non_anchor_by_parent.len());
    for &pid in non_anchor_by_parent.keys() {
        let fam = idx_of
            .get(&pid)
            .map(|&i| srcs[root_idx[i]].0)
            .unwrap_or(pid);
        family_of.insert(pid, fam);
    }
    (family_of, edges, blocked_missing_pair_merges)
}

/// Source channel and interned corporate-parent identifier pair.
pub type SourceKey = (u8, u16);

/// High-correlation source pair with estimated correlation and shared-NPI count.
pub type HighRhoPair = (SourceKey, SourceKey, f64, usize);

type SourceBuildingMap = (SourceKey, HashMap<u64, Vec<u64>>);

/// Detect high-correlation JV / shared-noise source pairs (`rho >= HIGH_RHO_THRESHOLD`)
/// restricted to shared NPIs' non-anchor addresses.
pub fn detect_high_rho_pairs(
    rare_pairs_by_parent: &HashMap<SourceKey, Vec<(u64, u64)>>,
    min_shared_npis: usize,
) -> Vec<HighRhoPair> {
    let mut by_src: Vec<SourceBuildingMap> = rare_pairs_by_parent
        .iter()
        .filter(|(_, v)| v.len() >= 40)
        .map(|(&sk, pairs)| {
            let mut m: HashMap<u64, Vec<u64>> = HashMap::new();
            for &(npi, bh) in pairs {
                m.entry(npi).or_default().push(bh);
            }
            for v in m.values_mut() {
                v.sort_unstable();
                v.dedup();
            }
            (sk, m)
        })
        .collect();
    by_src.sort_by_key(|x| x.0);

    let mut out = Vec::new();
    for (i, &(sa, ref da)) in by_src.iter().enumerate() {
        for &(sb, ref db) in by_src.iter().skip(i + 1) {
            if sa.1 == sb.1 {
                continue;
            }
            let (small, large) = if da.len() <= db.len() {
                (da, db)
            } else {
                (db, da)
            };
            let mut shared = 0usize;
            let (mut inter, mut ca, mut cb) = (0usize, 0usize, 0usize);
            for (npi, b1) in small {
                if let Some(b2) = large.get(npi) {
                    shared += 1;
                    ca += b1.len();
                    cb += b2.len();
                    inter += sorted_intersection_u64_len(b1, b2);
                }
            }
            if shared < min_shared_npis || ca == 0 || cb == 0 {
                continue;
            }
            let sim = (inter as f64) / ((ca as f64) * (cb as f64)).sqrt();
            if sim > 0.30 {
                let rho = ((sim - 0.30) / 0.55).min(1.0);
                if rho >= HIGH_RHO_THRESHOLD {
                    out.push((sa, sb, rho, shared));
                }
            }
        }
    }
    out.sort_by(|a, b| b.2.total_cmp(&a.2));
    out
}

fn sorted_intersection_len(a: &[(u64, u64)], b: &[(u64, u64)]) -> usize {
    let (mut i, mut j, mut count) = (0usize, 0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                count += 1;
                i += 1;
                j += 1;
            }
        }
    }
    count
}

fn sorted_intersection_u64_len(a: &[u64], b: &[u64]) -> usize {
    let (mut i, mut j, mut count) = (0usize, 0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                count += 1;
                i += 1;
                j += 1;
            }
        }
    }
    count
}

#[derive(Debug, Clone, Copy)]
pub struct BuildingScoreInput {
    pub has_cms_doctors: bool,
    pub has_pecos_ffs: bool,
    pub has_nppes_primary: bool,
    pub has_recent_nppes_primary: bool,
    pub n_cms_doctors_buildings: u32,
    pub n_pecos_ffs_buildings: u32,
    pub npi_has_primary_anywhere: bool,
    pub is_organization: bool,
    pub distance_to_anchor_miles: Option<f64>,
    pub is_distance_anchor: bool,
    pub moved_out_of_state: bool,
    pub npi_total_absence_logit: f64,
    pub present_fhir_pos_sum: f64,
    pub present_fhir_neg_sum: f64,
    pub present_mrf_pos_sum: f64,
    pub present_mrf_neg_sum: f64,
    pub distinct_fhir_count: u32,
    pub distinct_mrf_only_count: u32,
}

/// Compute global V8 additive log-odds for one consolidated building.
pub fn compute_building_global_logit(input: &BuildingScoreInput) -> f64 {
    let mut z = V5_LOGIT_BIAS + input.npi_total_absence_logit;
    z += input.present_fhir_pos_sum - input.present_fhir_neg_sum;
    z += input.present_mrf_pos_sum - input.present_mrf_neg_sum;

    if input.has_cms_doctors {
        let scale = 1.0 / (input.n_cms_doctors_buildings.max(1) as f64).powf(DOC_FANOUT_EXP);
        z += W_CMS_DOCTORS * scale;
        if input.has_pecos_ffs {
            z += W_PECOS_FFS_CO_BONUS;
        }
    } else if input.has_pecos_ffs {
        let scale = 1.0 / (input.n_pecos_ffs_buildings.max(1) as f64).powf(PECOS_FANOUT_EXP);
        z += W_PECOS_FFS * scale;
    } else if input.n_cms_doctors_buildings > 0 {
        z += W_CMS_DOCTORS_ABSENT;
    }

    if input.has_nppes_primary {
        z += W_NPPES_PRIMARY;
        if input.has_recent_nppes_primary {
            z += W_RECENT_PRIMARY_HERE;
        }
    } else if input.npi_has_primary_anywhere {
        z += W_NPPES_PRIMARY_ABSENT;
    }

    if !input.is_organization {
        z += geo_distance_logit(
            input.distance_to_anchor_miles,
            input.is_distance_anchor,
            input.moved_out_of_state,
        );
    }

    if input.distinct_fhir_count == 0
        && input.distinct_mrf_only_count == 0
        && !input.has_cms_doctors
        && !input.has_pecos_ffs
        && !input.has_nppes_primary
    {
        z += ZERO_EVIDENCE_PENALTY;
    }

    z.clamp(-LOGIT_CLAMP, LOGIT_CLAMP)
}

/// Only a full street address can establish or receive exact-office confirmation.
pub fn street_office_key(address_key: &str, precision: &str, is_mail: bool) -> Option<[u8; 16]> {
    if is_mail || !precision.eq_ignore_ascii_case("street") {
        return None;
    }
    crate::fhir_typed_mapping::parse_uuid_str(address_key)
}

/// Test the remaining support on the same clamped logit used for scoring.
/// Subtract the strongest unrounded vote once, after payer deduplication.
pub fn independently_supported(logit: f64, payer_count: u32, strongest_vote: f64) -> bool {
    payer_count >= 2 && score_from_logit(logit - strongest_vote) >= DEFAULT_STRICT_THRESHOLD
}

/// Test secondary-address exact-office cap escape requiring 2+ independent payers
/// on the exact street address whose leave-strongest-out score clears 85.
pub fn independently_supported_secondary(
    logit: f64,
    exact_payer_count: u32,
    strongest_vote: f64,
) -> bool {
    exact_payer_count >= SECONDARY_EXACT_ESCAPE_MIN_PAYERS
        && score_from_logit(logit - strongest_vote) >= DEFAULT_STRICT_THRESHOLD
}

/// Test unanchored exact-office cap escape requiring 3+ independent payers on the
/// exact street address whose leave-strongest-out score clears 95.
pub fn independently_supported_exact(
    logit: f64,
    exact_payer_count: u32,
    strongest_vote: f64,
) -> bool {
    exact_payer_count >= EXACT_OFFICE_ESCAPE_MIN_PAYERS
        && score_from_logit(logit - strongest_vote) >= EXACT_OFFICE_ESCAPE_SCORE_THRESHOLD
}

/// Hold an office well below the provider's best office under the default cut.
#[inline]
pub fn cap_below_best_office(logit: f64, best_logit: f64) -> f64 {
    if logit < best_logit - BEST_OFFICE_MARGIN - OFFICE_MARGIN_TOLERANCE {
        logit.min(BELOW_DEFAULT_LOGIT)
    } else {
        logit
    }
}

/// Best logit among offices that have a street-precision row. An office known only at
/// city or unknown precision is published at 10 or 0, so it must not set the bar.
pub fn best_street_office_logit(offices: impl Iterator<Item = (f64, bool)>) -> f64 {
    offices
        .filter(|(_, has_street_row)| *has_street_row)
        .map(|(logit, _)| logit)
        .fold(f64::NEG_INFINITY, f64::max)
}

/// Compute exact O(1) leave-one-payer-out score from persisted `global_logit`
/// when `self_pos_logit` is listed at this building.
pub fn compute_loo_logit(
    global_logit: f64,
    self_pos_logit: f64,
    becomes_zero_evidence: bool,
    self_role_delta: f64,
) -> f64 {
    let mut z = global_logit - self_pos_logit + self_role_delta;
    if becomes_zero_evidence {
        z += ZERO_EVIDENCE_PENALTY;
    }
    z.clamp(-LOGIT_CLAMP, LOGIT_CLAMP)
}

/// Per-building inputs used to choose geographic distance anchors for one NPI.
#[derive(Debug, Clone, Copy)]
pub struct DistanceAnchorCandidate {
    pub has_pri: bool,
    pub has_recent_pri: bool,
    pub has_doc: bool,
    pub has_pecos: bool,
    pub positive_payer_count: u32,
    pub geo: Option<(f64, f64)>,
}

/// Select distance-anchor coordinates, per-building anchor flags, and whether
/// a stale primary was displaced for one NPI.
pub fn select_distance_anchors(
    candidates: &[DistanceAnchorCandidate],
) -> (Vec<(f64, f64)>, Vec<bool>, bool) {
    let min_payers = ANCHOR_CORROBORATION_MIN_PAYERS;
    let has_pri_geo = candidates.iter().any(|c| c.has_pri && c.geo.is_some());
    let has_recent_pri_geo = candidates
        .iter()
        .any(|c| c.has_recent_pri && c.geo.is_some());
    let best_pri_payers = candidates
        .iter()
        .filter(|c| c.has_pri && c.geo.is_some())
        .map(|c| c.positive_payer_count)
        .max()
        .unwrap_or(0);
    let has_corr_doc_geo = candidates
        .iter()
        .any(|c| c.has_doc && c.geo.is_some() && c.positive_payer_count >= min_payers);
    let has_corr_pecos_geo = candidates
        .iter()
        .any(|c| c.has_pecos && c.geo.is_some() && c.positive_payer_count >= min_payers);
    let legacy_drop_stale = has_pri_geo
        && !has_recent_pri_geo
        && best_pri_payers == 0
        && (has_corr_doc_geo || has_corr_pecos_geo);
    select_distance_anchors_v10(candidates, legacy_drop_stale)
}

/// V10 distance-anchor selection using the authoritative `drop_stale_pri`
/// decision from hardened stale-primary revocation.
pub fn select_distance_anchors_v10(
    candidates: &[DistanceAnchorCandidate],
    drop_stale_pri: bool,
) -> (Vec<(f64, f64)>, Vec<bool>, bool) {
    let min_payers = ANCHOR_CORROBORATION_MIN_PAYERS;
    let has_pri_geo = candidates.iter().any(|c| c.has_pri && c.geo.is_some());
    let has_doc_geo = candidates.iter().any(|c| c.has_doc && c.geo.is_some());
    let has_corr_doc_geo = candidates
        .iter()
        .any(|c| c.has_doc && c.geo.is_some() && c.positive_payer_count >= min_payers);
    let has_corr_pecos_geo = candidates
        .iter()
        .any(|c| c.has_pecos && c.geo.is_some() && c.positive_payer_count >= min_payers);

    let mut anchor_geos = Vec::new();
    let mut is_anchor = Vec::with_capacity(candidates.len());
    for c in candidates {
        let anchored = if drop_stale_pri && has_corr_doc_geo {
            c.has_doc && c.geo.is_some() && c.positive_payer_count >= min_payers
        } else if drop_stale_pri && has_corr_pecos_geo {
            c.has_pecos && c.geo.is_some() && c.positive_payer_count >= min_payers
        } else if drop_stale_pri {
            false
        } else if has_pri_geo {
            c.has_pri || (c.has_doc && c.geo.is_some() && c.positive_payer_count >= min_payers)
        } else if has_doc_geo {
            c.has_doc && c.geo.is_some()
        } else {
            c.has_pecos && c.geo.is_some()
        };
        is_anchor.push(anchored);
        if anchored && let Some(g) = c.geo {
            anchor_geos.push(g);
        }
    }
    (anchor_geos, is_anchor, drop_stale_pri)
}

/// Apply precision and row-type overrides (`mail`, `unknown`, `city_zip`).
pub fn finalize_row_score(
    global_logit: f64,
    is_mail: bool,
    is_precision_unknown: bool,
    is_precision_city_zip: bool,
) -> (f64, i16, i16) {
    if is_mail || is_precision_unknown {
        return (-LOGIT_CLAMP, 0, 1);
    }
    let mut score = score_from_logit(global_logit);
    if is_precision_city_zip {
        score = score.min(10);
    }
    (global_logit, score, confidence_tier_for_score(score))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn building_key_consolidates_inline_suites_and_number_words() {
        assert_eq!(
            normalize_building_key(Some("1521 GULL RD STE 146 E"), Some("49048-1610"), None),
            Some("1521|GULL|49048".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("1521 Gull Rd 146 E"), Some("49048"), None),
            Some("1521|GULL|49048".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("39500 West Five Mile Rd"), Some("48170"), None),
            Some("39500|5|48170".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("200 First St SW"), Some("55905"), None),
            Some("200|1ST|55905".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("PO BOX 123"), Some("48170"), Some("ABC-DEF")),
            Some("uuid:abc-def".to_owned())
        );
    }

    #[test]
    fn corporate_parent_collapses_hios_source_urls_hcsc_and_tmhp() {
        assert_eq!(
            normalize_payer_parent_key(
                Some("17808"),
                Some("https://apis.humana.com/v1/cms/providers-54.json"),
                None,
            ),
            "HUMANA"
        );
        assert_eq!(
            normalize_payer_parent_key(
                Some("17859"),
                Some("https://json.bestlife.com/cms/2026/providers_wnpi.json"),
                None,
            ),
            "HOST:json.bestlife.com"
        );
        assert_eq!(
            normalize_payer_parent_key(Some("Blue Cross Blue Shield of Texas"), None, None),
            "HCSC"
        );
        assert_eq!(
            normalize_payer_parent_key(
                Some("State of Texas"),
                Some("https://cmsinterop.tmhp.com/tmhp/fhir/pd/R4"),
                None,
            ),
            "HCSC"
        );
        assert_eq!(
            normalize_payer_parent_key(Some("Superior Health Plan"), None, None),
            "CENTENE"
        );
        assert_eq!(
            normalize_payer_parent_key(Some("Common Ground Healthcare Cooperative"), None, None),
            "CARESOURCE"
        );
        assert_eq!(
            normalize_payer_parent_key(Some("BridgeSpan Health Company"), None, None),
            "CAMBIA_REGENCE"
        );
        assert_eq!(
            normalize_payer_parent_key(Some("Health Options, Inc."), None, None),
            "FLORIDA_BLUE"
        );
        assert_eq!(
            normalize_payer_parent_key(
                Some("Regional Health Plan"),
                Some("https://fhir.1up.health/r4"),
                None,
            ),
            "ORG:REGIONAL_HEALTH_PLAN"
        );
    }

    #[test]
    fn exact_additive_loo_matches_recomputation() {
        let uhc = SourceReliability::from_pq(0.84, 0.19, 2.04, 1000);
        let aetna = SourceReliability::from_pq(0.82, 0.22, 2.06, 1000);
        let cigna = SourceReliability::from_pq(0.83, 0.35, 2.84, 1000);

        let total_neg = uhc.llr_neg + aetna.llr_neg + cigna.llr_neg;
        let z_global = compute_building_global_logit(&BuildingScoreInput {
            has_cms_doctors: true,
            has_pecos_ffs: false,
            has_nppes_primary: false,
            has_recent_nppes_primary: false,
            n_cms_doctors_buildings: 1,
            n_pecos_ffs_buildings: 0,
            npi_has_primary_anywhere: true,
            is_organization: false,
            distance_to_anchor_miles: Some(4.5),
            is_distance_anchor: false,
            moved_out_of_state: false,
            npi_total_absence_logit: total_neg,
            present_fhir_pos_sum: uhc.llr_pos + aetna.llr_pos,
            present_fhir_neg_sum: uhc.llr_neg + aetna.llr_neg,
            present_mrf_pos_sum: 0.0,
            present_mrf_neg_sum: 0.0,
            distinct_fhir_count: 2,
            distinct_mrf_only_count: 0,
        });

        let z_direct_no_uhc = compute_building_global_logit(&BuildingScoreInput {
            has_cms_doctors: true,
            has_pecos_ffs: false,
            has_nppes_primary: false,
            has_recent_nppes_primary: false,
            n_cms_doctors_buildings: 1,
            n_pecos_ffs_buildings: 0,
            npi_has_primary_anywhere: true,
            is_organization: false,
            distance_to_anchor_miles: Some(4.5),
            is_distance_anchor: false,
            moved_out_of_state: false,
            npi_total_absence_logit: aetna.llr_neg + cigna.llr_neg,
            present_fhir_pos_sum: aetna.llr_pos,
            present_fhir_neg_sum: aetna.llr_neg,
            present_mrf_pos_sum: 0.0,
            present_mrf_neg_sum: 0.0,
            distinct_fhir_count: 1,
            distinct_mrf_only_count: 0,
        });

        let z_sub = compute_loo_logit(z_global, uhc.llr_pos, false, 0.0);
        assert!((z_direct_no_uhc - z_sub).abs() < 1e-12);
    }

    #[test]
    fn offices_exactly_at_the_margin_keep_their_score() {
        let base = 2.7_f64;
        for common in [base.next_down(), base, base.next_up()] {
            let best = common + W_CMS_DOCTORS;
            let nearby = common + W_CMS_DOCTORS_ABSENT + GEO_NEAR_BONUS;
            assert_eq!(cap_below_best_office(nearby, best), nearby);
            assert_eq!(
                cap_below_best_office(nearby - 1e-10, best),
                BELOW_DEFAULT_LOGIT
            );
        }
    }

    #[test]
    fn office_far_below_the_best_office_stays_under_the_default_cut() {
        assert_eq!(score_from_logit(V5_LOGIT_BIAS + 1.0), 45);
        assert_eq!(cap_below_best_office(2.0, 3.0), 2.0);
        assert_eq!(score_from_logit(cap_below_best_office(1.0, 3.0)), 44);
        assert_eq!(cap_below_best_office(-4.0, 3.0), -4.0);
    }

    #[test]
    fn independent_support_needs_two_payers_and_a_rounded_strict_score() {
        let strongest = 1.15;
        let above = strongest + (84.51_f64 / 15.49).ln();
        let below = strongest + (84.49_f64 / 15.51).ln();
        assert!(independently_supported(above, 2, strongest));
        assert!(!independently_supported(below, 2, strongest));
        assert!(!independently_supported(above, 1, strongest));
        assert!(!independently_supported(above, 2, strongest + 0.1));
    }

    #[test]
    fn only_a_non_mail_street_uuid_identifies_an_office() {
        let nil = "00000000-0000-0000-0000-000000000000";
        assert_eq!(street_office_key(nil, "STREET", false), Some([0; 16]));
        assert_eq!(street_office_key(nil, "street", true), None);
        for precision in ["unknown", "city_zip", "", "premise"] {
            assert_eq!(street_office_key(nil, precision, false), None);
        }
        for missing in [r"\N", "", "invalid"] {
            assert_eq!(street_office_key(missing, "street", false), None);
        }
    }

    #[test]
    fn office_without_a_street_row_does_not_set_the_best_office() {
        let city_only_primary = (2.33, false);
        let street_office = (0.53, true);
        let best = best_street_office_logit([city_only_primary, street_office].into_iter());
        assert_eq!(cap_below_best_office(street_office.0, best), 0.53);
        let best_with_street_primary =
            best_street_office_logit([(2.33, true), street_office].into_iter());
        assert_eq!(
            score_from_logit(cap_below_best_office(
                street_office.0,
                best_with_street_primary
            )),
            44
        );
        assert_eq!(
            cap_below_best_office(0.53, best_street_office_logit(std::iter::empty())),
            0.53
        );
    }

    #[test]
    fn clone_clustering_merges_identical_non_anchor_feeds() {
        let pairs: Vec<(u64, u64)> = (0..60).map(|i| (1000 + i, 5000 + i)).collect();
        let mut map = HashMap::new();
        map.insert(1u16, pairs.clone());
        map.insert(2u16, pairs[..56].to_vec());
        map.insert(3u16, (0..60).map(|i| (9000 + i, 8000 + i)).collect());
        let merged = cluster_clone_sources(&map, 20);
        assert_eq!(merged.get(&2), Some(&1));
        assert!(!merged.contains_key(&3));
    }

    #[test]
    fn mail_and_unknown_precision_force_zero() {
        assert_eq!(finalize_row_score(3.0, true, false, false), (-15.0, 0, 1));
        assert_eq!(finalize_row_score(3.0, false, true, false), (-15.0, 0, 1));
        assert_eq!(finalize_row_score(3.0, false, false, true).1, 10);
    }

    #[test]
    fn v8_building_key_handles_grid_queens_directional_apostrophes_and_prefixes() {
        assert_eq!(
            normalize_building_key(Some("200 E Stop 11 Rd Ste 30"), Some("01002"), None),
            Some("200|STOP|01002".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("W100N2000 Summit Ct"), Some("01004"), None),
            Some("W100N2000|SUMMIT|01004".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("300A North Maple Street"), Some("01003"), None),
            Some("300|MAPLE|01003".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("123-45 Queens Blvd"), Some("01005"), None),
            Some("123-45|QUEENS|01005".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("123 - 45A Queens Blvd"), Some("01005"), None),
            Some("123-45|QUEENS|01005".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("100 North Ave"), Some("01006"), None),
            Some("100|N|01006".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("100 South Ave"), Some("01006"), None),
            Some("100|S|01006".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("800 W Spring St"), Some("01008"), None),
            Some("800|SPG|01008".to_owned())
        );
        assert_eq!(
            normalize_building_key(Some("900 W St Jude's Dr"), Some("01008"), None),
            normalize_building_key(Some("900 Saint Judes Dr"), Some("01008"), None)
        );
        assert_eq!(
            normalize_building_key(Some("123 STE 4"), Some("01001"), Some("FB-1")),
            Some("uuid:fb-1".to_owned())
        );
    }

    #[test]
    fn v8_corporate_parent_pecos_org_exact_escape_and_regional_silence() {
        assert_eq!(
            normalize_payer_parent_key(Some("Community Health Options"), None, None),
            "ORG:COMMUNITY_HEALTH_OPTIONS"
        );
        assert_eq!(
            normalize_payer_parent_key(
                Some("Oscar Garden State Insurance Corporation"),
                None,
                None
            ),
            "OSCAR_HEALTH"
        );
        assert_eq!(
            normalize_payer_parent_key(Some("Community Health Choice, Inc."), None, None),
            "COMMUNITY_HEALTH_CHOICE"
        );
        assert!(independently_supported_exact(4.5, 3, 1.4));
        assert!(!independently_supported_exact(4.5, 2, 1.4));
        assert!(!independently_supported_exact(3.2, 3, 1.4));
        assert!((extreme_fanout_multiplier(15, false) - 1.0).abs() < 1e-12);
        assert!(
            (extreme_fanout_multiplier(20, false) - (15.0_f64 / 20.0).powf(0.25)).abs() < 1e-12
        );
        assert!((extreme_fanout_multiplier(200, false) - (25.0_f64 / 200.0)).abs() < 1e-12);
        assert!((extreme_fanout_multiplier(200, true) - 1.0).abs() < 1e-12);
        assert!((high_rho_multiplier(1) - 1.0 / 2.0_f64.sqrt()).abs() < 1e-12);
        assert!(should_skip_regional_silence(
            *b"FL",
            &[*b"MI"],
            500,
            &[*b"MI"]
        ));
        assert!(should_skip_regional_silence(
            *b"FL",
            &[*b"CA", *b"CO", *b"DC", *b"GA", *b"MD", *b"OR", *b"VA", *b"WA"],
            500,
            &[*b"CA"]
        ));
        assert!(!should_skip_regional_silence(
            *b"MI",
            &[*b"MI"],
            500,
            &[*b"MI"]
        ));
        assert!(!should_skip_regional_silence(
            *b"FL",
            &[*b"MI"],
            50,
            &[*b"MI"]
        ));
        let capped_high = SourceReliability::from_pq(0.92, 0.20, 2.0, 500);
        let at_cap = SourceReliability::from_pq(0.80, 0.20, 2.0, 500);
        assert!(capped_high.llr_pos > at_cap.llr_pos);
        assert!((capped_high.llr_neg - at_cap.llr_neg).abs() < 1e-12);
        let expected_neg = ABSENCE_LLR_TEMPER * ((1.0 - 0.80_f64) / (1.0 - 0.20_f64)).ln();
        assert!((capped_high.llr_neg - expected_neg).abs() < 1e-12);
        assert!(is_organization_subtype(Some("organization")));
        assert!(is_organization_subtype(Some(
            "provider_directory_organization"
        )));
        assert!(!is_organization_subtype(Some("individual")));
    }

    #[test]
    fn distance_anchors_handle_stale_primary_and_corroborated_doctors() {
        let mk = |pri, rec, doc, pecos, payers, geo| DistanceAnchorCandidate {
            has_pri: pri,
            has_recent_pri: rec,
            has_doc: doc,
            has_pecos: pecos,
            positive_payer_count: payers,
            geo,
        };
        // Stale 0-payer primary yields to 2+ payer CMS Doctors.
        let (geos, flags, dropped) = select_distance_anchors(&[
            mk(true, false, false, false, 0, Some((40.00, -83.00))),
            mk(false, false, true, false, 2, Some((42.28, -83.74))),
            mk(false, false, true, false, 1, Some((43.00, -84.00))),
        ]);
        assert!(dropped);
        assert_eq!(geos, vec![(42.28, -83.74)]);
        assert_eq!(flags, vec![false, true, false]);

        // Single-payer CMS Doctors cannot self-promote into an anchor (LOO immunity).
        let (geos, flags, dropped) = select_distance_anchors(&[
            mk(true, false, false, false, 0, Some((40.00, -83.00))),
            mk(false, false, true, false, 1, Some((42.28, -83.74))),
        ]);
        assert!(!dropped);
        assert_eq!(geos, vec![(40.00, -83.00)]);
        assert_eq!(flags, vec![true, false]);

        // Recent 0-payer primary stays anchored alongside 2+ payer CMS Doctors.
        let (geos, flags, dropped) = select_distance_anchors(&[
            mk(true, true, false, false, 0, Some((40.00, -83.00))),
            mk(false, false, true, false, 2, Some((42.28, -83.74))),
        ]);
        assert!(!dropped);
        assert_eq!(geos, vec![(40.00, -83.00), (42.28, -83.74)]);
        assert_eq!(flags, vec![true, true]);

        // Corroborated primary unions with 2+ payer CMS Doctors, ignoring 0/1-payer Doctors.
        let (geos, flags, dropped) = select_distance_anchors(&[
            mk(true, false, false, false, 1, Some((40.00, -83.00))),
            mk(false, false, true, false, 3, Some((42.28, -83.74))),
            mk(false, false, true, false, 1, Some((43.50, -84.50))),
        ]);
        assert!(!dropped);
        assert_eq!(geos, vec![(40.00, -83.00), (42.28, -83.74)]);
        assert_eq!(flags, vec![true, true, false]);

        // Stale 0-payer primary falls back to 2+ payer PECOS when CMS Doctors is absent.
        let (geos, flags, dropped) = select_distance_anchors(&[
            mk(true, false, false, false, 0, Some((40.00, -83.00))),
            mk(false, false, false, true, 2, Some((42.28, -83.74))),
        ]);
        assert!(dropped);
        assert_eq!(geos, vec![(42.28, -83.74)]);
        assert_eq!(flags, vec![false, true]);

        // Co-located non-anchor at 0.0 miles receives GEO_NEAR_BONUS rather than 0.0.
        assert_eq!(geo_distance_logit(Some(0.0), false, false), GEO_NEAR_BONUS);
        assert_eq!(geo_distance_logit(Some(0.0), true, false), 0.0);
    }

    #[test]
    fn mailbox_lines_cross_line_and_whitespace_parity() {
        assert!(is_mailbox_lines(Some("P.\nO. B. 42"), None));
        assert!(is_mailbox_lines(Some("P.O."), Some("B. 42")));
        assert!(is_mailbox_lines(
            Some("P.                        O."),
            Some("B. 42")
        ));
        assert!(is_mailbox_lines(Some("P-O-B 42"), None));
        assert!(is_mailbox_lines(Some("Post Office"), Some("Box 42")));
        assert!(is_mailbox_lines(Some("Post Office"), Some("Box #42")));
        assert!(is_mailbox_lines(Some("100 Main St PMB\x0b18"), None));
        assert!(is_mailbox_lines(Some("100 Main St PMB 18 / 19"), None));
        assert!(is_mailbox_lines(Some("100 Main St PMB 18-19-20"), None));
        assert!(!is_mailbox_lines(Some("100 Main St PMB 18, 19"), None));
        assert!(!is_mailbox_lines(Some("100 Main St PMB 18-A, 19"), None));
        assert!(!is_mailbox_lines(Some("PO Box 42"), Some("123 Main St")));
        assert!(!is_mailbox_lines(Some("123 Main St"), Some("PO Box 42")));
        assert!(!is_mailbox_lines(Some("POB Medical Center"), None));
    }

    #[test]
    fn clean_token_matches_python_sql_separator_boundary_truncation() {
        let prefix = "a".repeat(63);
        let with_next_word = format!("{prefix} beta");
        assert_eq!(
            normalize_payer_parent_key(Some(&with_next_word), None, None),
            format!("ORG:{}_", "A".repeat(63))
        );
        let with_trailing_punct = format!("{prefix} !!!");
        assert_eq!(
            normalize_payer_parent_key(Some(&with_trailing_punct), None, None),
            format!("ORG:{}", "A".repeat(63))
        );
        assert_eq!(
            normalize_payer_parent_key(Some("\t\r\n"), None, None),
            "ORG:UNKNOWN"
        );
        assert_eq!(
            normalize_payer_parent_key(Some("\u{00a0}\u{2003}\u{3000}"), None, None),
            "ORG:UNKNOWN"
        );
        // Primary Health Partners direct clinic must not collapse into HEALTHPARTNERS.
        assert_eq!(
            normalize_payer_parent_key(
                Some("Primary Health Partners"),
                Some("https://primary-healthpartners.com"),
                None,
            ),
            "HOST:primary-healthpartners.com"
        );
        assert_eq!(
            normalize_payer_parent_key(Some("Primary Health Partners"), None, None),
            "ORG:PRIMARY_HEALTH_PARTNERS"
        );
        assert_eq!(
            normalize_payer_parent_key(
                Some("HealthPartners"),
                Some("https://api.healthpartners.example/fhir"),
                None,
            ),
            "HEALTHPARTNERS"
        );
    }
}
