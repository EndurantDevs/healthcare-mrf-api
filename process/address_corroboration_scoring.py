# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cross-payer building-level address corroboration and Empirical-Bayes scoring.

Computes calibrated 0..100 ``address_score`` / ``confidence_score`` values across
FHIR provider directories and ACA marketplace provider files at a consolidated
building level (normalized ``house_num|primary_street_token|zip5`` with UUID
fallback so unnormalized inline suites and spelled-out street numbers corroborate
together).

Design properties:
- Pure Python reference helpers, matching set-based PostgreSQL SQL builders, and
  a streaming Rust binary fast path (``HLTHPRT_ADDRESS_CORROBORATION_BIN``) with
  strict parity (no stored functions, triggers, foreign keys, or custody checks).
- Zero hardcoded payer brand quality weights: unsupervised echo-chamber-guarded
  Dawid-Skene EM learns per-source sensitivity ``p_s`` and false-positive rate
  ``q_s`` (floored by global average buildings per NPI) from unlabeled cross-source
  agreement. Every source that lists any office for the provider counts in full:
  its positive ratio where it lists the building, its negative ratio where it is
  silent.
- Pure additive log-odds (centered at ``V5_LOGIT_BIAS = -1.20`` so ``45`` sits at
  one unit of net evidence) enable exact O(1) leave-one-payer-out subtraction
  during per-network publication: ``z_net = global_logit - self_pos_logit + delta``.
- An office far below the provider's best office stays under the default cut
  unless its exact address is anchored and still strongly supported without
  its largest payer contribution.
- Deduplicates stale duplicate FHIR endpoints by latest ``published_at`` per
  ``canonical_api_base`` / ``api_base``, filters ACA MRF evidence to each issuer's
  latest active plan year, resolves corporate parents via ``LEFT JOIN`` fallback
  through ``company_registry`` plus ``m.source_url`` host extraction, enforces
  NPI-level FHIR-overrides-MRF deduplication, and collapses near-identical
  non-anchor feeds automatically via clone clustering.
- Credits ``cms_doctors`` and strictly ``nppes`` ``type = 'primary'``; assigns
  zero corroboration credit to ``cms_npd``, ``nppes`` ``type = 'secondary'``,
  and ``nppes`` ``type = 'mail'`` (explicitly resetting ``mail`` rows to score 0).
- Uses continuous Haversine distance from the NPI's primary/Medicare anchor
  (with out-of-state fallback when coordinates are absent) instead of a crude
  state-border-only penalty.
- Guards zombie ``PractitionerRole.meta.lastUpdated`` lag penalties so they apply
  only to periodic full-refresh directories, never lazy-bump directories.
- Records ``is_hospital_facility`` as independent unpenalized metadata.
"""

from __future__ import annotations

import math
import os
import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process import address_corroboration_aliases as office_aliases
from process.address_corroboration_aliases import AliasSqlConfig

SCORING_VERSION = 7

# A source's fitted evidence counts in full, for a listing and for silence, so
# this bias puts address_score = 45 at one unit of net evidence.
V5_LOGIT_BIAS = -1.20
FANOUT_EXP = 0.50
# Below this margin an office needs independent evidence to escape the cap.
BEST_OFFICE_MARGIN = 1.5
# Keep a mathematical tie after floating-point vote accumulation, as in the Rust scorer.
OFFICE_MARGIN_TOLERANCE = 1e-12
# Highest logit that still rounds to address_score = 44.
BELOW_DEFAULT_LOGIT = -0.2412

W_CMS_DOCTORS = 1.35
W_CMS_DOCTORS_ABSENT = -0.30
DOC_FANOUT_EXP = 0.25
W_NPPES_PRIMARY = 1.55
W_NPPES_PRIMARY_ABSENT = -0.25
W_RECENT_PRIMARY_HERE = 0.50
RECENT_PRIMARY_LOOKBACK_MONTHS = 24
ZERO_EVIDENCE_PENALTY = -1.50

GEO_NEAR_MILES = 10.0
GEO_NEAR_BONUS = 0.15
GEO_MID_MILES = 60.0
GEO_FAR_MILES = 150.0
GEO_MID_PENALTY = -0.60
GEO_FAR_PENALTY = -1.05
MOVED_OOS_FALLBACK_PENALTY = -0.95
LOGIT_CLAMP = 15.0

# Optional role-local logit modifiers for per-network LOO evaluation.
SELF_HOURS_BONUS = 0.20
SELF_ROLE_FANOUT_MEDIUM_MIN = 6
SELF_ROLE_FANOUT_MEDIUM_PENALTY = -0.15
SELF_ROLE_FANOUT_HIGH_MIN = 11
SELF_ROLE_FANOUT_HIGH_PENALTY = -0.35
SELF_ROLE_STALE_DAYS_MEDIUM = 30
SELF_ROLE_STALE_DAYS_MEDIUM_PENALTY = -1.40
SELF_ROLE_STALE_DAYS_HIGH = 90
SELF_ROLE_STALE_DAYS_HIGH_PENALTY = -2.20
SELF_HCS_MISMATCH_PENALTY = -1.50
PERIODIC_FULL_REFRESH_MIN_FRACTION = 0.50

# Unsupervised clone & JV correlation thresholds.
CLONE_MIN_SIZE_RATIO = 0.45
CLONE_MIN_CONTAINMENT = 0.85
CLONE_MIN_JACCARD = 0.60
HIGH_RHO_THRESHOLD = 0.78

# Monotonic 1..5 confidence tiers aligned to the V5 0..100 probability-calibrated score.
CONFIDENCE_TIER_THRESHOLDS: tuple[tuple[int, int], ...] = (
    (75, 5),
    (60, 4),
    (45, 3),
    (20, 2),
    (0, 1),
)
DEFAULT_HIGH_RECALL_THRESHOLD = 10
DEFAULT_BALANCED_THRESHOLD = 45
DEFAULT_MIN_ADDRESS_SCORE = 45
DEFAULT_STRICT_THRESHOLD = 85
DEFAULT_HYBRID_FLOOR_THRESHOLD = 20

# Source bitmask constants matching process.entity_address_unified._source_mask_expr.
NPPES_SOURCE_BIT = 1
CMS_DOCTORS_SOURCE_BIT = 4

RUST_SCORER_BIN_ENV = "HLTHPRT_ADDRESS_CORROBORATION_BIN"
RUST_SCORER_BIN_NAME = "address_corroboration_score"

_DIRECTIONAL_TOKENS: tuple[str, ...] = (
    "N",
    "S",
    "E",
    "W",
    "NE",
    "NW",
    "SE",
    "SW",
    "NORTH",
    "SOUTH",
    "EAST",
    "WEST",
)
_NUMBER_WORD_MAP: tuple[tuple[str, str], ...] = (
    ("FIRST", "1ST"),
    ("SECOND", "2ND"),
    ("THIRD", "3RD"),
    ("FOURTH", "4TH"),
    ("FIFTH", "5TH"),
    ("SIXTH", "6TH"),
    ("SEVENTH", "7TH"),
    ("EIGHTH", "8TH"),
    ("NINTH", "9TH"),
    ("TENTH", "10TH"),
    ("ONE", "1"),
    ("TWO", "2"),
    ("THREE", "3"),
    ("FOUR", "4"),
    ("FIVE", "5"),
    ("SIX", "6"),
    ("SEVEN", "7"),
    ("EIGHT", "8"),
    ("NINE", "9"),
    ("TEN", "10"),
    ("ELEVEN", "11"),
    ("TWELVE", "12"),
    ("THIRTEEN", "13"),
    ("FOURTEEN", "14"),
    ("FIFTEEN", "15"),
    ("SIXTEEN", "16"),
)
_NUMBER_WORD_DICT = dict(_NUMBER_WORD_MAP)
_DIRECTIONAL_SET = set(_DIRECTIONAL_TOKENS)
_SUITE_STOP_RE = re.compile(r"\b(STE|SUITE|UNIT|APT|BLDG|FL|FLOOR|RM|ROOM|DEPT|STOP|BOX)\b.*$")
_HOUSE_NUM_RE = re.compile(r"^[0-9]+$")
_DIGITS_ONLY_RE = re.compile(r"[^0-9]+")

# Shared multi-tenant FHIR hosts where hostname alone cannot identify one payer.
_SHARED_FHIR_HOST_SUBSTRINGS: tuple[str, ...] = (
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
)

# Ordered (parent_key, lowercase substring tokens) rules for collapsing public
# insurer subsidiaries across FHIR org names/endpoints and ACA issuer names/URLs.
# Matches support/ptg2_scanner/src/address_corroboration.rs identically.
_CORPORATE_PARENT_RULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("HAP", ("hap.org", "health alliance plan", "hap midwest", "hap empowered")),
    ("CARESOURCE", ("caresource", "common ground")),
    (
        "UNITEDHEALTH_GROUP",
        ("unitedhealth", "uhc.com", "optum", "all savers", "oxford health"),
    ),
    ("COFINITY", ("cofinity",)),
    ("CVS_AETNA", ("aetna", "cvs health", "cvshealth", "meritain")),
    ("HUMANA", ("humana",)),
    ("CIGNA_GROUP", ("cigna", "evernorth")),
    (
        "ELEVANCE_HEALTH",
        (
            "anthem",
            "elevance",
            "wellpoint",
            "empire blue",
            "amerigroup",
            "community insurance company",
            "healthy alliance life",
            "compcare health services",
            "blue cross blue shield of wisconsin",
        ),
    ),
    (
        "CENTENE",
        (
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
        ),
    ),
    (
        "BCBS_MICHIGAN",
        (
            "blue cross blue shield of michigan",
            "blue cross and blue shield of michigan",
            "blue care network",
            "bcbsm",
        ),
    ),
    ("PRIORITY_HEALTH", ("priority health", "priorityhealth")),
    ("MCLAREN", ("mclaren",)),
    ("MOLINA_HEALTHCARE", ("molina",)),
    ("OSCAR_HEALTH", ("oscar health", "oscar insurance", "oscar buckeye", "hioscar")),
    ("KAISER_PERMANENTE", ("kaiser",)),
    ("NOMI_HEALTH", ("nomi health", "nomihealth")),
    ("SELECTHEALTH", ("selecthealth", "select health")),
    ("HIGHMARK_HEALTH", ("highmark", "api.hmhs.com", "united concordia")),
    ("HEALTHPARTNERS", ("healthpartners", "health partners")),
    ("IBX_AMERIHEALTH", ("amerihealth", "independence blue", "ibx.com")),
    (
        "HCSC",
        (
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
        ),
    ),
    ("CAMBIA_REGENCE", ("regence", "cambia", "bridgespan")),
    (
        "FLORIDA_BLUE",
        (
            "florida blue",
            "guidewell",
            "blue cross blue shield of florida",
            "blue cross and blue shield of florida",
            "health options",
        ),
    ),
    ("BLUE_SHIELD_CA", ("blue shield of california",)),
    (
        "BCBS_LOUISIANA",
        (
            "lablue.com",
            "louisiana health service",
            "hmo louisiana",
            "blue cross and blue shield of louisiana",
            "blue cross blue shield of louisiana",
        ),
    ),
    ("PARAMOUNT", ("paramount",)),
    ("MEDICAL_MUTUAL", ("medical mutual", "medical health insuring")),
    ("PHP_MI", ("physicians health plan", "u of m health plan")),
)

_PLACEHOLDER_HOURS = {"", "00:00", "00:00:00", "00:00:00.000"}
_NON_ALNUM_RE = re.compile(r"[^A-Z0-9]+")
_SCHEME_RE = re.compile(r"^https?://", re.IGNORECASE)
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


@dataclass(frozen=True)
class SourceReliability:
    """Unsupervised per-source Dawid-Skene sensitivity and false-positive parameters."""

    p: float
    q: float
    avg_locs_per_npi: float = 2.0
    n_npis: int = 0

    @property
    def llr_pos(self) -> float:
        """Positive log-likelihood ratio for source corroboration presence."""
        return max(0.0, math.log(self.p / self.q))

    @property
    def llr_neg(self) -> float:
        """Negative log-likelihood ratio for source corroboration absence."""
        return min(0.0, math.log((1.0 - self.p) / (1.0 - self.q)))


DEFAULT_FHIR_RELIABILITY = SourceReliability(p=0.70, q=0.22, avg_locs_per_npi=2.0)
DEFAULT_MRF_RELIABILITY = SourceReliability(p=0.50, q=0.22, avg_locs_per_npi=2.0)


@dataclass(frozen=True)
class SelfRoleModifiers:
    """Optional role-local modifiers evaluated when scoring inside one network."""

    has_valid_hours: bool | None = None
    role_location_count: int | None = None
    role_stale_days: int | None = None
    is_periodic_full_refresh_source: bool = False
    hcs_location_confirmed: bool | None = None

    def logit_delta(self) -> float:
        """Sum applicable role-local log-odds adjustments for one network listing."""
        delta = 0.0
        if self.has_valid_hours is True:
            delta += SELF_HOURS_BONUS
        if self.role_location_count is not None:
            if self.role_location_count >= SELF_ROLE_FANOUT_HIGH_MIN:
                delta += SELF_ROLE_FANOUT_HIGH_PENALTY
            elif self.role_location_count >= SELF_ROLE_FANOUT_MEDIUM_MIN:
                delta += SELF_ROLE_FANOUT_MEDIUM_PENALTY
        if self.is_periodic_full_refresh_source and self.role_stale_days is not None:
            if self.role_stale_days >= SELF_ROLE_STALE_DAYS_HIGH:
                delta += SELF_ROLE_STALE_DAYS_HIGH_PENALTY
            elif self.role_stale_days >= SELF_ROLE_STALE_DAYS_MEDIUM:
                delta += SELF_ROLE_STALE_DAYS_MEDIUM_PENALTY
        if self.hcs_location_confirmed is False:
            delta += SELF_HCS_MISMATCH_PENALTY
        return delta


@dataclass(frozen=True)
class AnchorEvidence:
    """CMS Doctors, NPPES primary, and anchor-distance inputs for V5 scoring."""

    has_cms_doctors: bool = False
    n_cms_doctors_buildings: int | None = None
    has_nppes_primary: bool = False
    npi_has_primary_anywhere: bool | None = None
    has_recent_nppes_primary_here: bool = False
    distance_to_anchor_miles: float | None = None
    is_distance_anchor: bool | None = None
    is_moved_out_of_state: bool = False
    # CMS Doctors or NPPES primary/secondary at this NPI and exact street address key.
    has_exact_office_anchor: bool = False


@dataclass(frozen=True)
class CorroborationScoreOptions:
    """Optional universe, reliability, LOO exclusion, and override inputs."""

    npi_all_fhir_parents: Collection[str] | None = None
    npi_all_mrf_parents: Collection[str] | None = None
    fhir_reliability: Mapping[str, SourceReliability] | None = None
    mrf_reliability: Mapping[str, SourceReliability] | None = None
    self_parent: str | None = None
    excluded_parents: Collection[str] = ()
    self_role: SelfRoleModifiers | None = None
    address_type: str | None = None
    address_precision: str | None = None
    npi_best_logit: float | None = None


@dataclass(frozen=True)
class FhirCorroborationSqlConfig:
    """Configuration flags for :func:`load_fhir_payer_corroboration_sql`."""

    shards: int
    has_source_table: bool
    has_dataset_table: bool
    has_eligible_column: bool = False
    has_overlay_premise_key: bool = True
    affected_group_table: str | None = None
    overlay_table: str = "provider_directory_address_overlay"
    alias_table: str | None = None


@dataclass(frozen=True)
class MrfCorroborationSqlConfig:
    """Select the marketplace rows and the optional confirmed office aliases."""

    shards: int
    has_registry_tables: bool = True
    has_year_column: bool = True
    affected_group_table: str | None = None
    alias_table: str | None = None


@dataclass(frozen=True)
class ShardCorroborationSqlConfig:
    """Configuration flags for :func:`apply_payer_corroboration_shard_sql`."""

    shards: int
    shard: int
    hospital_table: str | None = None
    has_source_stats_table: bool = False
    has_global_logit_column: bool = True
    has_building_key_column: bool = True
    affected_group_table: str | None = None
    alias_table: str | None = None
    has_payer_logits_column: bool = False


@dataclass(frozen=True)
class CorroborationScoreResult:
    """Result of evaluating calibrated V5 cross-payer address corroboration."""

    score: int
    tier: int
    global_logit: float
    distinct_payer_count: int
    distinct_fhir_payer_count: int
    distinct_mrf_only_payer_count: int
    fhir_payer_credit: float
    mrf_only_payer_credit: float


def resolve_rust_scorer_binary() -> Path | None:
    """Return executable path to ``address_corroboration_score`` when available."""
    configured = (os.getenv(RUST_SCORER_BIN_ENV) or "").strip()
    if configured:
        candidate = Path(configured)
        return candidate if candidate.is_file() and os.access(candidate, os.X_OK) else None
    scanner_env = (os.getenv("HLTHPRT_PTG2_RUST_SCANNER_BIN") or "").strip()
    if scanner_env:
        sibling = Path(scanner_env).with_name(RUST_SCORER_BIN_NAME)
        if sibling.is_file() and os.access(sibling, os.X_OK):
            return sibling
    repo_root = Path(__file__).resolve().parent.parent
    for profile in ("release", "debug"):
        local = repo_root / "support" / "ptg2_scanner" / "target" / profile / RUST_SCORER_BIN_NAME
        if local.is_file() and os.access(local, os.X_OK):
            return local
    return None


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _validate_identifier(identifier: str, label: str = "identifier") -> str:
    if not _IDENTIFIER_RE.fullmatch(identifier):
        raise ValueError(f"invalid SQL {label}: {identifier!r}")
    return identifier


def normalize_building_key(
    first_line: str | None,
    postal_code: str | None,
    fallback_key: str | None = None,
) -> str | None:
    """Consolidate inline suite and number-word variants onto one building key."""
    cleaned = _NON_ALNUM_RE.sub(" ", (first_line or "").upper()).strip()
    stripped = _SUITE_STOP_RE.sub("", cleaned).strip()
    tokens = stripped.split()
    digits = _DIGITS_ONLY_RE.sub("", postal_code or "")
    zip5 = digits[:5] if len(digits) >= 5 else ""
    if len(tokens) >= 2 and _HOUSE_NUM_RE.fullmatch(tokens[0]) and zip5:
        primary = next((tok for tok in tokens[1:] if tok not in _DIRECTIONAL_SET), "")
        if primary:
            mapped = _NUMBER_WORD_DICT.get(primary, primary)
            return f"{tokens[0]}|{mapped}|{zip5}"[:128]
    fb = (fallback_key or "").strip().lower()
    return f"uuid:{fb}"[:128] if fb else None


def building_key_sql(
    first_line_expr: str,
    postal_code_expr: str,
    fallback_uuid_expr: str = "NULL::text",
) -> str:
    """Return a pure PostgreSQL expression matching :func:`normalize_building_key`."""
    cleaned = f"BTRIM(regexp_replace(UPPER(COALESCE(({first_line_expr})::text, '')), '[^A-Z0-9]+', ' ', 'g'))"
    stripped = (
        f"BTRIM(regexp_replace({cleaned}, "
        r"'\y(STE|SUITE|UNIT|APT|BLDG|FL|FLOOR|RM|ROOM|DEPT|STOP|BOX)\y.*$', ''))"
    )
    zip_digits = f"regexp_replace(COALESCE(({postal_code_expr})::text, ''), '[^0-9]+', '', 'g')"
    zip5 = f"CASE WHEN length({zip_digits}) >= 5 THEN left({zip_digits}, 5) ELSE '' END"
    house = f"split_part({stripped}, ' ', 1)"
    tail = f"BTRIM(substr({stripped}, length({house}) + 1))"
    dir_pattern = "|".join(_DIRECTIONAL_TOKENS)
    tail_no_dir = f"BTRIM(regexp_replace({tail}, '^(({dir_pattern})( +|$))+', ''))"
    raw_primary = f"split_part({tail_no_dir}, ' ', 1)"
    word_cases = " ".join(f"WHEN {_sql_literal(word)} THEN {_sql_literal(repl)}" for word, repl in _NUMBER_WORD_MAP)
    mapped_primary = f"CASE {raw_primary} {word_cases} ELSE {raw_primary} END"
    fallback_text = f"NULLIF(BTRIM(LOWER(COALESCE(({fallback_uuid_expr})::text, ''))), '')"
    return (
        f"(CASE WHEN {house} ~ '^[0-9]+$' AND {raw_primary} <> '' AND {zip5} <> '' "
        f"THEN LEFT({house} || '|' || ({mapped_primary}) || '|' || {zip5}, 128) "
        f"WHEN {fallback_text} IS NOT NULL THEN LEFT('uuid:' || {fallback_text}, 128) "
        "ELSE NULL::text END)::varchar(128)"
    )


def per_npi_payer_credit(n_locs: int) -> float:
    """Return continuous ``1 / sqrt(n_locs)`` per-NPI inverse fan-out weight."""
    return 1.0 / (max(1, int(n_locs)) ** FANOUT_EXP)


def per_npi_payer_credit_sql(count_expr: str) -> str:
    """Return a PostgreSQL expression matching :func:`per_npi_payer_credit`."""
    return f"(1.0::double precision / sqrt(GREATEST(1, ({count_expr}))::double precision))"


def score_from_logit(logit: float) -> int:
    """Convert a V5 log-odds value onto a bounded 0..100 integer score."""
    z = max(-LOGIT_CLAMP, min(LOGIT_CLAMP, float(logit)))
    return max(0, min(100, int(math.floor(100.0 / (1.0 + math.exp(-z)) + 0.5))))


def cap_below_best_office(
    logit: float,
    best_logit: float,
    *,
    exact_anchor: bool = False,
    payer_count: int = 0,
    strongest_vote: float = 0.0,
) -> float:
    """Keep a supported second office when it clears the independent evidence threshold."""
    if logit >= best_logit - BEST_OFFICE_MARGIN - OFFICE_MARGIN_TOLERANCE:
        return logit
    if exact_anchor and payer_count >= 2 and score_from_logit(logit - strongest_vote) >= DEFAULT_STRICT_THRESHOLD:
        return logit
    return min(logit, BELOW_DEFAULT_LOGIT)


def compute_loo_logit(
    global_logit: float,
    self_pos_logit: float,
    *,
    becomes_zero_evidence: bool = False,
    self_role: SelfRoleModifiers | None = None,
) -> float:
    """Compute exact O(1) leave-one-payer-out logit from persisted ``global_logit``."""
    delta = self_role.logit_delta() if self_role is not None else 0.0
    z = float(global_logit) - float(self_pos_logit) + delta
    if becomes_zero_evidence:
        z += ZERO_EVIDENCE_PENALTY
    return max(-LOGIT_CLAMP, min(LOGIT_CLAMP, z))


def haversine_miles(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in statute miles."""
    earth_radius_miles = 3958.7613
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    rlat1 = math.radians(lat1)
    rlat2 = math.radians(lat2)
    a = math.sin(dlat * 0.5) ** 2 + math.cos(rlat1) * math.cos(rlat2) * math.sin(dlon * 0.5) ** 2
    return 2.0 * earth_radius_miles * math.asin(math.sqrt(max(0.0, min(1.0, a))))


def geo_distance_logit(
    distance_miles: float | None,
    *,
    is_anchor: bool = False,
    moved_out_of_state: bool = False,
) -> float:
    """Continuous distance adjustment relative to the NPI's primary/Medicare anchor."""
    if is_anchor:
        return 0.0
    if distance_miles is None:
        return MOVED_OOS_FALLBACK_PENALTY if moved_out_of_state else 0.0
    if distance_miles <= 0.0:
        return 0.0
    if distance_miles <= GEO_NEAR_MILES:
        return GEO_NEAR_BONUS
    if distance_miles <= GEO_MID_MILES:
        return 0.0
    if distance_miles <= GEO_FAR_MILES:
        return GEO_MID_PENALTY
    return GEO_FAR_PENALTY


def is_periodic_full_refresh_distribution(fraction_updated_near_max: float) -> bool:
    """Return True when a dataset refreshes most active roles together (not lazy-bump)."""
    return float(fraction_updated_near_max) >= PERIODIC_FULL_REFRESH_MIN_FRACTION


def confidence_tier_for_score(score: int | float | None) -> int | None:
    """Map a 0..100 confidence score onto monotonic 1..5 tiers."""
    if score is None:
        return None
    numeric_score = float(score)
    for min_score, tier in CONFIDENCE_TIER_THRESHOLDS:
        if numeric_score >= min_score:
            return tier
    return 1


def confidence_tier_sql(score_expr: str) -> str:
    """Return a PostgreSQL CASE expression matching :func:`confidence_tier_for_score`."""
    branches = " ".join(
        f"WHEN ({score_expr}) >= {min_score} THEN {tier}::smallint"
        for min_score, tier in CONFIDENCE_TIER_THRESHOLDS[:-1]
    )
    return f"(CASE WHEN ({score_expr}) IS NULL THEN NULL::smallint {branches} ELSE 1::smallint END)"


def is_valid_hours_of_operation(hours: Sequence[Mapping[str, Any]] | None) -> bool:
    """Return True when FHIR Location ``hoursOfOperation`` carries non-placeholder clinic hours."""
    if not hours:
        return False
    for entry in hours:
        if not isinstance(entry, Mapping):
            continue
        if entry.get("allDay") is True:
            return True
        opening = str(entry.get("openingTime") or "").strip()
        closing = str(entry.get("closingTime") or "").strip()
        if opening and closing and (opening not in _PLACEHOLDER_HOURS or closing not in _PLACEHOLDER_HOURS):
            if opening != closing:
                return True
    return False


def _clean_token(value: str | None, max_len: int = 48) -> str:
    cleaned = _NON_ALNUM_RE.sub("_", (value or "").upper()).strip("_")
    return cleaned[:max_len]


def _extract_host(api_base: str | None) -> str:
    stripped = _SCHEME_RE.sub("", (api_base or "").strip().lower())
    return stripped.split("/", 1)[0].split(":", 1)[0].strip()


def normalize_payer_parent_key(
    org_name: str | None,
    api_base: str | None = None,
    registry_group_name: str | None = None,
) -> str:
    """Resolve one payer source/issuer into a canonical corporate-parent grouping key."""
    org_text = (org_name or "").strip()
    api_text = (api_base or "").strip()
    group_text = (registry_group_name or "").strip()
    combined = f"{group_text} {org_text} {api_text}".lower()

    if org_text.upper() == "HAP":
        return "HAP"
    for parent_key, tokens in _CORPORATE_PARENT_RULES:
        if any(token in combined for token in tokens):
            return parent_key
    if group_text:
        group_token = _clean_token(group_text, max_len=64)
        if group_token:
            return f"GROUP:{group_token}"
    host = _extract_host(api_text)
    if host and not any(shared in host for shared in _SHARED_FHIR_HOST_SUBSTRINGS):
        return f"HOST:{host[:80]}"
    org_token = _clean_token(org_text, max_len=64)
    if org_token:
        return f"ORG:{org_token}"
    if api_text:
        return f"API:{_clean_token(api_text, max_len=80)}"
    return "ORG:UNKNOWN"


def payer_parent_key_sql(
    org_name_expr: str,
    api_base_expr: str = "''",
    registry_group_expr: str = "NULL::text",
) -> str:
    """Return a pure PostgreSQL expression matching :func:`normalize_payer_parent_key`."""
    org_trim = f"BTRIM(COALESCE(({org_name_expr})::text, ''))"
    api_trim = f"BTRIM(COALESCE(({api_base_expr})::text, ''))"
    group_trim = f"BTRIM(COALESCE(({registry_group_expr})::text, ''))"
    combined = f"LOWER({group_trim} || ' ' || {org_trim} || ' ' || {api_trim})"
    host_expr = f"split_part(split_part(regexp_replace(LOWER({api_trim}), '^https?://', ''), '/', 1), ':', 1)"

    clauses = [f"WHEN UPPER({org_trim}) = 'HAP' THEN 'HAP'"]
    for parent_key, tokens in _CORPORATE_PARENT_RULES:
        predicates = " OR ".join(f"strpos({combined}, {_sql_literal(token)}) > 0" for token in tokens)
        clauses.append(f"WHEN ({predicates}) THEN {_sql_literal(parent_key)}")

    group_clean = f"LEFT(BTRIM(regexp_replace(UPPER({group_trim}), '[^A-Z0-9]+', '_', 'g'), '_'), 64)"
    clauses.append(f"WHEN {group_trim} <> '' AND {group_clean} <> '' THEN 'GROUP:' || {group_clean}")

    shared_host_guard = " AND ".join(
        f"strpos({host_expr}, {_sql_literal(shared)}) = 0" for shared in _SHARED_FHIR_HOST_SUBSTRINGS
    )
    clauses.append(f"WHEN {host_expr} <> '' AND {shared_host_guard} THEN 'HOST:' || LEFT({host_expr}, 80)")

    org_clean = f"LEFT(BTRIM(regexp_replace(UPPER({org_trim}), '[^A-Z0-9]+', '_', 'g'), '_'), 64)"
    clauses.append(f"WHEN {org_trim} <> '' AND {org_clean} <> '' THEN 'ORG:' || {org_clean}")

    api_clean = f"LEFT(BTRIM(regexp_replace(UPPER({api_trim}), '[^A-Z0-9]+', '_', 'g'), '_'), 80)"
    clauses.append(f"WHEN {api_trim} <> '' THEN 'API:' || {api_clean}")

    return f"(CASE {' '.join(clauses)} ELSE 'ORG:UNKNOWN' END)::varchar(128)"


def cluster_clone_sources(
    rare_pairs_by_parent: Mapping[str, Collection[tuple[int, str]]],
    *,
    min_pairs: int = 50,
) -> dict[str, str]:
    """Merge near-identical non-anchor feeds within one channel via union-find."""
    sets = [(parent, set(pairs)) for parent, pairs in rare_pairs_by_parent.items() if len(set(pairs)) >= min_pairs]
    sets.sort(key=lambda item: (-len(item[1]), item[0]))
    parent_by_node: dict[str, str] = {}

    def _find(key: str) -> str:
        while parent_by_node.get(key, key) != key:
            key = parent_by_node[key]
        return key

    for i, (ka, sa) in enumerate(sets):
        for kb, sb in sets[i + 1 :]:
            min_len = min(len(sa), len(sb))
            max_len = max(len(sa), len(sb))
            if min_len / max_len < CLONE_MIN_SIZE_RATIO:
                continue
            inter = len(sa & sb)
            cont = inter / min_len
            jac = inter / max(1, len(sa) + len(sb) - inter)
            if cont >= CLONE_MIN_CONTAINMENT and jac >= CLONE_MIN_JACCARD:
                ra, rb = _find(ka), _find(kb)
                if ra != rb:
                    parent_by_node[rb] = ra

    return {k: _find(k) for k, _ in sets if _find(k) != k}


def _resolve_active_payer_credits(
    fhir_parent_n_locs: Mapping[str, int],
    mrf_locs_map: Mapping[str, int],
    options: CorroborationScoreOptions,
) -> tuple[set[str], set[str], dict[str, int], dict[str, int]]:
    excluded_parents = {parent_key for parent_key in options.excluded_parents if parent_key}
    if options.self_parent:
        excluded_parents.add(options.self_parent)

    npi_fhir = (
        set(options.npi_all_fhir_parents) if options.npi_all_fhir_parents is not None else set(fhir_parent_n_locs)
    )
    # FHIR overrides MRF at NPI level even when self_parent is excluded.
    raw_fhir_parents = set(npi_fhir)
    active_fhir_parents = {parent_key for parent_key in npi_fhir if parent_key and parent_key not in excluded_parents}
    npi_mrf = set(options.npi_all_mrf_parents) if options.npi_all_mrf_parents is not None else set(mrf_locs_map)
    active_mrf_parents = {
        parent_key
        for parent_key in npi_mrf
        if parent_key and parent_key not in excluded_parents and parent_key not in raw_fhir_parents
    }

    fhir_credit_by_parent = {
        parent_key: max(1, int(loc_count))
        for parent_key, loc_count in fhir_parent_n_locs.items()
        if parent_key and parent_key not in excluded_parents and int(loc_count) > 0
    }
    mrf_credit_by_parent = {
        parent_key: max(1, int(loc_count))
        for parent_key, loc_count in mrf_locs_map.items()
        if parent_key
        and parent_key not in excluded_parents
        and parent_key not in raw_fhir_parents
        and int(loc_count) > 0
    }
    active_fhir_parents |= set(fhir_credit_by_parent)
    active_mrf_parents |= set(mrf_credit_by_parent)
    return active_fhir_parents, active_mrf_parents, fhir_credit_by_parent, mrf_credit_by_parent


def _compute_payer_logit(
    active_fhir_parents: set[str],
    active_mrf_parents: set[str],
    fhir_credit_by_parent: Mapping[str, int],
    mrf_credit_by_parent: Mapping[str, int],
    *,
    fhir_rel_by_parent: Mapping[str, SourceReliability],
    mrf_rel_by_parent: Mapping[str, SourceReliability],
) -> tuple[float, float]:
    covering_sources = [fhir_rel_by_parent.get(key, DEFAULT_FHIR_RELIABILITY) for key in active_fhir_parents]
    covering_sources += [mrf_rel_by_parent.get(key, DEFAULT_MRF_RELIABILITY) for key in active_mrf_parents]
    listing_sources = [fhir_rel_by_parent.get(key, DEFAULT_FHIR_RELIABILITY) for key in fhir_credit_by_parent]
    listing_sources += [mrf_rel_by_parent.get(key, DEFAULT_MRF_RELIABILITY) for key in mrf_credit_by_parent]
    total_absence = sum(source.llr_neg for source in covering_sources)
    logit = V5_LOGIT_BIAS + total_absence + sum(source.llr_pos - source.llr_neg for source in listing_sources)
    return logit, max((source.llr_pos for source in listing_sources), default=0.0)


def _compute_anchor_logit(anchor: AnchorEvidence) -> float:
    delta = 0.0
    doc_count = (
        anchor.n_cms_doctors_buildings
        if anchor.n_cms_doctors_buildings is not None
        else (1 if anchor.has_cms_doctors else 0)
    )
    if anchor.has_cms_doctors:
        delta += W_CMS_DOCTORS / (max(1, doc_count) ** DOC_FANOUT_EXP)
    elif doc_count > 0:
        delta += W_CMS_DOCTORS_ABSENT

    has_pri_any = (
        anchor.npi_has_primary_anywhere if anchor.npi_has_primary_anywhere is not None else anchor.has_nppes_primary
    )
    if anchor.has_nppes_primary:
        delta += W_NPPES_PRIMARY
        if anchor.has_recent_nppes_primary_here:
            delta += W_RECENT_PRIMARY_HERE
    elif has_pri_any:
        delta += W_NPPES_PRIMARY_ABSENT

    is_anchor = anchor.is_distance_anchor if anchor.is_distance_anchor is not None else anchor.has_nppes_primary
    delta += geo_distance_logit(
        anchor.distance_to_anchor_miles,
        is_anchor=is_anchor,
        moved_out_of_state=anchor.is_moved_out_of_state,
    )
    return delta


def _apply_address_overrides(
    raw_logit: float,
    address_type: str | None,
    address_precision: str | None,
) -> tuple[float, int]:
    clamped = max(-LOGIT_CLAMP, min(LOGIT_CLAMP, raw_logit))
    norm_type = (address_type or "").strip().lower()
    norm_prec = (address_precision or "").strip().lower()
    if norm_type == "mail" or norm_prec == "unknown":
        return -LOGIT_CLAMP, 0
    score = score_from_logit(clamped)
    if norm_prec == "city_zip":
        score = min(score, 10)
    return clamped, score


def score_address_corroboration(
    *,
    fhir_parent_n_locs: Mapping[str, int],
    mrf_parent_n_locs: Mapping[str, int] | None = None,
    anchor: AnchorEvidence | None = None,
    options: CorroborationScoreOptions | None = None,
) -> CorroborationScoreResult:
    """Compute calibrated V5 additive Empirical-Bayes 0..100 score and 1..5 tier."""
    resolved_anchor = anchor or AnchorEvidence()
    resolved_options = options or CorroborationScoreOptions()
    mrf_locs_map: Mapping[str, int] = mrf_parent_n_locs if isinstance(mrf_parent_n_locs, Mapping) else {}
    active_fhir_parents, active_mrf_parents, fhir_credit_by_parent, mrf_credit_by_parent = (
        _resolve_active_payer_credits(fhir_parent_n_locs, mrf_locs_map, resolved_options)
    )
    z, strongest_vote = _compute_payer_logit(
        active_fhir_parents,
        active_mrf_parents,
        fhir_credit_by_parent,
        mrf_credit_by_parent,
        fhir_rel_by_parent=resolved_options.fhir_reliability or {},
        mrf_rel_by_parent=resolved_options.mrf_reliability or {},
    )
    z += _compute_anchor_logit(resolved_anchor)
    if (
        not fhir_credit_by_parent
        and not mrf_credit_by_parent
        and not resolved_anchor.has_cms_doctors
        and not resolved_anchor.has_nppes_primary
    ):
        z += ZERO_EVIDENCE_PENALTY
    if resolved_options.self_role is not None:
        z += resolved_options.self_role.logit_delta()
    payer_count = len(fhir_credit_by_parent) + len(mrf_credit_by_parent)
    if resolved_options.npi_best_logit is not None:
        z = cap_below_best_office(
            max(-LOGIT_CLAMP, min(LOGIT_CLAMP, z)),
            resolved_options.npi_best_logit,
            exact_anchor=resolved_anchor.has_exact_office_anchor
            and (resolved_options.address_precision or "").lower() == "street",
            payer_count=payer_count,
            strongest_vote=strongest_vote,
        )

    global_logit, score = _apply_address_overrides(z, resolved_options.address_type, resolved_options.address_precision)
    fhir_credit = round(min(9999.99, sum(per_npi_payer_credit(nl) for nl in fhir_credit_by_parent.values())), 2)
    mrf_only_credit = round(min(9999.99, sum(per_npi_payer_credit(nl) for nl in mrf_credit_by_parent.values())), 2)
    tier = confidence_tier_for_score(score)
    assert tier is not None
    return CorroborationScoreResult(
        score=score,
        tier=tier,
        global_logit=round(global_logit, 5),
        distinct_payer_count=payer_count,
        distinct_fhir_payer_count=len(fhir_credit_by_parent),
        distinct_mrf_only_payer_count=len(mrf_credit_by_parent),
        fhir_payer_credit=fhir_credit,
        mrf_only_payer_credit=mrf_only_credit,
    )


def select_hybrid_locations(
    locations: Sequence[Mapping[str, Any]],
    *,
    high_threshold: int = DEFAULT_BALANCED_THRESHOLD,
    floor_threshold: int = DEFAULT_HYBRID_FLOOR_THRESHOLD,
    score_key: str = "address_score",
) -> list[Mapping[str, Any]]:
    """Keep locations at ``>= high_threshold``, falling back to ``>= floor_threshold`` if empty."""

    def _val(loc: Mapping[str, Any]) -> float:
        raw = loc.get(score_key)
        if raw is None and score_key != "confidence_score":
            raw = loc.get("confidence_score")
        return float(raw or 0)

    high_score_locations = [loc for loc in locations if _val(loc) >= high_threshold]
    if high_score_locations:
        return high_score_locations
    return [loc for loc in locations if _val(loc) >= floor_threshold]


# ---------------------------------------------------------------------------
# PostgreSQL COPY / staging SQL builders (for both Rust fast path and SQL fallback)
# ---------------------------------------------------------------------------


def payer_corroboration_table_name(stage_table: str) -> str:
    """Derive the bounded work-table identifier for payer corroboration pairs."""
    _validate_identifier(stage_table, "stage_table")
    suffix = "_pcorrob"
    return f"{stage_table[: 63 - len(suffix)]}{suffix}"


def corroboration_alias_table_name(stage_table: str) -> str:
    """Candidate work table for confirmed spelling aliases."""
    _validate_identifier(stage_table, "stage_table")
    return f"{stage_table[:54]}_offalias"


def score_aliases_sql(db_schema: str, stage_table: str, *, config: AliasSqlConfig) -> str:
    """Select clinician-scoped, exact-office aliases before payer or anchor aggregation."""
    for name in (db_schema, stage_table, config.archive_table, config.overlay_table, config.affected_group_table):
        if name is not None:
            _validate_identifier(name)
    scope = _affected_npi_join_sql(db_schema, config.affected_group_table, "affected", "COALESCE(t.npi,t.inferred_npi)")
    return office_aliases.select_aliases(
        db_schema, stage_table, config, scope, building_key_sql("first_line", "postal_code")
    )


def _alias_lookup_sql(db_schema: str, alias_table: str | None, entity_npi: str) -> tuple[str, str]:
    if not alias_table:
        return "", "computed.building_key"
    _validate_identifier(alias_table)
    join = f"""LEFT JOIN {db_schema}.{alias_table} AS alias
        ON alias.npi = {entity_npi} AND alias.legacy_key = computed.building_key"""
    return join, "COALESCE(alias.building_key, computed.building_key)"


def hospital_buildings_table_name(stage_table: str) -> str:
    """Derive the bounded work-table identifier for hospital building keys."""
    _validate_identifier(stage_table, "stage_table")
    suffix = "_hospbldg"
    return f"{stage_table[: 63 - len(suffix)]}{suffix}"


def score_load_table_name(stage_table: str) -> str:
    """Derive the bounded staging-table identifier for Rust score COPY loads."""
    _validate_identifier(stage_table, "stage_table")
    suffix = "_v5scores"
    return f"{stage_table[: 63 - len(suffix)]}{suffix}"


def _affected_npi_join_sql(
    db_schema: str,
    affected_group_table: str | None,
    alias: str,
    npi_expr: str,
) -> str:
    if not affected_group_table:
        return ""
    _validate_identifier(affected_group_table, "affected_group_table")
    return f"""
          JOIN (
              SELECT DISTINCT entity_npi
                FROM {db_schema}.{affected_group_table}
               WHERE entity_npi IS NOT NULL
          ) AS {alias}
            ON {alias}.entity_npi = {npi_expr}"""


def _shard_expr(npi_expr: str, shards: int) -> str:
    shard_count = max(1, int(shards))
    return f"(((({npi_expr}) % {shard_count}) + {shard_count}) % {shard_count})::int"


def _issuer_parent_cte_sql(db_schema: str) -> str:
    """Resolve HIOS issuer IDs with LEFT JOIN fallback to company_registry display_name."""
    return f"""
    issuer_parent AS (
        SELECT DISTINCT ON (ica.hios_issuer_id)
            ica.hios_issuer_id,
            comp.display_name AS company_display_name,
            grp.display_name AS group_display_name
          FROM {db_schema}.registry_issuer_company_assertion AS ica
          LEFT JOIN {db_schema}.company_registry AS comp
            ON comp.company_id = ica.company_id
          LEFT JOIN {db_schema}.registry_company_group_assertion AS cga
            ON cga.company_id = ica.company_id
           AND cga.resolution_status = 'resolved'
           AND (cga.valid_to IS NULL OR cga.valid_to >= CURRENT_DATE)
          LEFT JOIN {db_schema}.company_group_registry AS grp
            ON grp.group_id = cga.group_id
           AND COALESCE(grp.archived, false) = false
         WHERE ica.resolution_status = 'resolved'
           AND (ica.valid_to IS NULL OR ica.valid_to >= CURRENT_DATE)
         ORDER BY
            ica.hios_issuer_id,
            CASE WHEN grp.group_kind = 'corporate_parent' THEN 0 ELSE 1 END,
            (grp.display_name IS NULL) ASC,
            cga.valid_from DESC NULLS LAST,
            grp.display_name ASC NULLS LAST,
            comp.display_name ASC NULLS LAST
    )"""


def _active_fhir_sources_cte_sql(
    db_schema: str,
    *,
    has_dataset_table: bool,
    has_eligible_column: bool,
) -> str:
    """Select active FHIR sources deduplicated to latest published_at per API base."""
    eligible_expr = "COALESCE(src.corroboration_eligible, true)" if has_eligible_column else "true"
    if has_dataset_table:
        pub_join = f"""
          LEFT JOIN (
              SELECT endpoint_id, MAX(published_at) AS published_at
                FROM {db_schema}.provider_directory_endpoint_dataset
               WHERE COALESCE(is_current, false) = true
                 AND published_at IS NOT NULL
               GROUP BY endpoint_id
          ) AS cur_ds ON cur_ds.endpoint_id = src.endpoint_id"""
        pub_expr = "cur_ds.published_at"
    else:
        pub_join = ""
        pub_expr = "NULL::timestamptz"
    return f"""
    fhir_src_ranked AS (
        SELECT
            src.source_id,
            COALESCE(NULLIF(BTRIM(src.org_name), ''), src.source_id) AS org_name,
            COALESCE(NULLIF(BTRIM(src.canonical_api_base), ''), src.api_base, '') AS api_base,
            {pub_expr} AS published_at,
            {eligible_expr} AS corroboration_eligible,
            LOWER(RTRIM(BTRIM(COALESCE(NULLIF(BTRIM(src.canonical_api_base), ''), src.api_base, '')), '/')) AS norm_api
          FROM {db_schema}.provider_directory_source AS src{pub_join}
    ),
    fhir_src_best AS (
        SELECT norm_api, MAX(published_at) AS max_published_at
          FROM fhir_src_ranked
         WHERE norm_api <> '' AND published_at IS NOT NULL
         GROUP BY norm_api
    )"""


def copy_stage_export_sql(
    db_schema: str,
    stage_table: str,
    *,
    affected_group_table: str | None = None,
) -> str:
    """SELECT used with PostgreSQL COPY TO STDOUT for the Rust V5 binary ``--stage`` input."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(stage_table, "stage_table")
    entity_npi = "COALESCE(t.npi, t.inferred_npi)"
    aff = _affected_npi_join_sql(db_schema, affected_group_table, "aff", entity_npi)
    return f"""
    SELECT
        t.location_key,
        {entity_npi}::bigint AS npi,
        t.first_line,
        COALESCE(NULLIF(t.zip5, ''), t.postal_code) AS postal_code,
        t.premise_key,
        t.address_key,
        t.type,
        COALESCE(t.address_source_mask, 0) AS address_source_mask,
        t.date_added::date::text AS date_added,
        NULLIF(UPPER(LEFT(BTRIM(COALESCE(NULLIF(t.state_code, ''), t.state_name, '')), 2)), '') AS state_code,
        t.lat,
        t.long,
        t.address_precision
      FROM {db_schema}.{stage_table} AS t{aff}
     WHERE t.entity_type = 'npi'
       AND {entity_npi} IS NOT NULL
    """


def copy_fhir_sources_export_sql(
    db_schema: str,
    *,
    has_dataset_table: bool,
    has_eligible_column: bool,
) -> str:
    """SELECT for ``--fhir-sources`` metadata input to the Rust V5 binary."""
    _validate_identifier(db_schema, "db_schema")
    eligible_expr = "COALESCE(src.corroboration_eligible, true)" if has_eligible_column else "true"
    if has_dataset_table:
        return f"""
        SELECT
            src.source_id,
            COALESCE(NULLIF(BTRIM(src.org_name), ''), ''),
            COALESCE(NULLIF(BTRIM(src.canonical_api_base), ''), src.api_base, ''),
            COALESCE(to_char(MAX(ds.published_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS'), ''),
            {eligible_expr}
          FROM {db_schema}.provider_directory_source AS src
          LEFT JOIN {db_schema}.provider_directory_endpoint_dataset AS ds
            ON ds.endpoint_id = src.endpoint_id
           AND COALESCE(ds.is_current, false) = true
           AND ds.published_at IS NOT NULL
         GROUP BY src.source_id, src.org_name, src.canonical_api_base, src.api_base, {eligible_expr}
        """
    return f"""
    SELECT
        src.source_id,
        COALESCE(NULLIF(BTRIM(src.org_name), ''), ''),
        COALESCE(NULLIF(BTRIM(src.canonical_api_base), ''), src.api_base, ''),
        '',
        {eligible_expr}
      FROM {db_schema}.provider_directory_source AS src
    """


def copy_issuer_parents_export_sql(db_schema: str) -> str:
    """SELECT for ``--issuer-parents`` metadata input to the Rust V5 binary."""
    _validate_identifier(db_schema, "db_schema")
    return f"""
    WITH {_issuer_parent_cte_sql(db_schema)}
    SELECT hios_issuer_id, COALESCE(company_display_name, ''), COALESCE(group_display_name, '')
      FROM issuer_parent
    """


def _fhir_superseded_run_filter_sql(db_schema: str, *, has_dataset_table: bool) -> str:
    if not has_dataset_table:
        return ""
    return f"""
       AND NOT EXISTS (
            SELECT 1
              FROM {db_schema}.provider_directory_source AS pds
              JOIN {db_schema}.provider_directory_endpoint_dataset AS ds
                ON ds.endpoint_id = pds.endpoint_id
             WHERE pds.source_id = overlay.source_id
               AND COALESCE(ds.is_current, false) = true
               AND ds.published_at IS NOT NULL
               AND ds.import_run_id IS NOT NULL
               AND overlay.last_seen_run_id IS DISTINCT FROM ds.import_run_id
       )"""


def _mrf_year_clauses_sql(db_schema: str, *, has_year_column: bool) -> tuple[str, str, str]:
    if not has_year_column:
        return "", "", ""
    year_cte = f"""
    issuer_max_year AS (
        SELECT issuer_id, MAX(year) AS max_year
          FROM {db_schema}.mrf_address_evidence
         WHERE year IS NOT NULL
         GROUP BY issuer_id
    )"""
    year_join = "LEFT JOIN issuer_max_year AS imy ON imy.issuer_id = m.issuer_id"
    year_pred = " AND (m.year IS NULL OR imy.max_year IS NULL OR m.year = imy.max_year)"
    return year_cte, year_join, year_pred


def copy_fhir_overlay_export_sql(
    db_schema: str,
    *,
    has_dataset_table: bool,
    has_overlay_premise_key: bool = True,
    affected_group_table: str | None = None,
    overlay_table: str = "provider_directory_address_overlay",
) -> str:
    """SELECT for ``--fhir`` streaming input to the Rust V5 binary."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(overlay_table, "overlay_table")
    aff = _affected_npi_join_sql(db_schema, affected_group_table, "aff", "overlay.npi")
    pk_expr = "overlay.premise_key" if has_overlay_premise_key else "NULL::uuid"
    superseded = _fhir_superseded_run_filter_sql(db_schema, has_dataset_table=has_dataset_table)
    return f"""
    SELECT
        overlay.npi::bigint,
        overlay.first_line,
        overlay.postal_code,
        {pk_expr},
        overlay.address_key,
        overlay.source_id
      FROM {db_schema}.{overlay_table} AS overlay{aff}
     WHERE overlay.npi IS NOT NULL{superseded}
    """


def copy_mrf_evidence_export_sql(
    db_schema: str,
    *,
    has_year_column: bool = True,
    affected_group_table: str | None = None,
) -> str:
    """SELECT for ``--mrf`` streaming input to the Rust V5 binary (latest active year per issuer)."""
    _validate_identifier(db_schema, "db_schema")
    aff = _affected_npi_join_sql(db_schema, affected_group_table, "aff", "m.npi")
    year_cte_body, year_join, year_pred = _mrf_year_clauses_sql(db_schema, has_year_column=has_year_column)
    year_cte = f"\n    WITH {year_cte_body.lstrip()}" if year_cte_body else ""
    return f"""{year_cte}
    SELECT
        m.npi::bigint,
        m.first_line,
        m.postal_code,
        m.address_key,
        m.issuer_id,
        m.issuer_name,
        m.source_url
      FROM {db_schema}.mrf_address_evidence AS m{aff}
      {year_join}
     WHERE m.npi IS NOT NULL
       AND COALESCE(LOWER(m.type), '') <> 'mail'{year_pred}
    """


def prepare_score_load_table_sql(db_schema: str, load_table: str, *, unlogged: bool = True) -> str:
    """Create the temporary table receiving Rust scorer COPY output."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(load_table, "load_table")
    mode = "UNLOGGED " if unlogged else ""
    on_commit = ""
    if db_schema == "pg_temp":
        mode, on_commit = "TEMP ", " ON COMMIT DROP"
    return f"""
    CREATE {mode}TABLE {db_schema}.{load_table} (
        location_key text NOT NULL,
        building_key varchar(128) NOT NULL,
        distinct_payer_count int NOT NULL,
        distinct_fhir_payer_count int NOT NULL,
        distinct_mrf_only_payer_count int NOT NULL,
        fhir_payer_credit numeric(6, 2) NOT NULL,
        mrf_only_payer_credit numeric(6, 2) NOT NULL,
        is_hospital_facility boolean NOT NULL,
        min_payer_npi_location_count int,
        global_logit real NOT NULL,
        confidence_score smallint NOT NULL,
        confidence_tier smallint NOT NULL,
        payer_positive_logits jsonb NOT NULL
    ){on_commit};
    """


def apply_score_load_table_sql(
    db_schema: str,
    stage_table: str,
    load_table: str,
    *,
    has_payer_logits_column: bool = False,
    load_schema: str | None = None,
) -> str:
    """Apply loaded V5 corroboration scores onto changed stage rows."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(stage_table, "stage_table")
    _validate_identifier(load_table, "load_table")
    load_schema = _validate_identifier(load_schema or db_schema, "load_schema")
    logits_set = ", payer_positive_logits = s.payer_positive_logits" if has_payer_logits_column else ""
    logits_diff = (
        "OR t.payer_positive_logits IS DISTINCT FROM s.payer_positive_logits" if has_payer_logits_column else ""
    )
    return f"""
    UPDATE {db_schema}.{stage_table} AS t
       SET building_key = s.building_key,
           distinct_payer_count = s.distinct_payer_count,
           distinct_fhir_payer_count = s.distinct_fhir_payer_count,
           distinct_mrf_only_payer_count = s.distinct_mrf_only_payer_count,
           fhir_payer_credit = s.fhir_payer_credit,
           mrf_only_payer_credit = s.mrf_only_payer_credit,
           is_hospital_facility = s.is_hospital_facility,
           min_payer_npi_location_count = s.min_payer_npi_location_count,
           global_logit = s.global_logit,
           confidence_score = s.confidence_score,
           confidence_tier = s.confidence_tier{logits_set}
      FROM {load_schema}.{load_table} AS s
     WHERE t.location_key = s.location_key
       AND (
            t.building_key IS DISTINCT FROM s.building_key
            OR t.distinct_payer_count IS DISTINCT FROM s.distinct_payer_count
            OR t.distinct_fhir_payer_count IS DISTINCT FROM s.distinct_fhir_payer_count
            OR t.distinct_mrf_only_payer_count IS DISTINCT FROM s.distinct_mrf_only_payer_count
            OR t.fhir_payer_credit IS DISTINCT FROM s.fhir_payer_credit
            OR t.mrf_only_payer_credit IS DISTINCT FROM s.mrf_only_payer_credit
            OR t.is_hospital_facility IS DISTINCT FROM s.is_hospital_facility
            OR t.min_payer_npi_location_count IS DISTINCT FROM s.min_payer_npi_location_count
            OR t.global_logit IS DISTINCT FROM s.global_logit
            OR t.confidence_score IS DISTINCT FROM s.confidence_score
            OR t.confidence_tier IS DISTINCT FROM s.confidence_tier
            {logits_diff}
       );
    """


def prepare_payer_corroboration_table_sql(
    db_schema: str,
    corrob_table: str,
    *,
    unlogged: bool = True,
) -> str:
    """Create the sharded work table holding distinct payer-building pairs."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(corrob_table, "corrob_table")
    storage_mode = "UNLOGGED " if unlogged else ""
    return f"""
    CREATE {storage_mode}TABLE {db_schema}.{corrob_table} (
        shard int NOT NULL,
        npi bigint NOT NULL,
        building_key varchar(128) NOT NULL,
        channel char(1) NOT NULL CHECK (channel IN ('f', 'm')),
        parent_key varchar(128) NOT NULL
    );
    """


@dataclass(frozen=True)
class PayerObservations:
    """One eligibility query shared by SQL scoring and native partial preparation."""

    channel: str
    alias: str
    ctes: str
    relations: str
    filters: str
    fallback: str
    parent_fields: tuple[str, str, str]


def _fhir_source_clauses_sql(
    db_schema: str,
    *,
    has_source_table: bool,
    has_dataset_table: bool,
    has_eligible_column: bool,
) -> tuple[str, str, str, tuple[str, str, str]]:
    if not has_source_table:
        return "", "", "", ("overlay.source_id", "''", "NULL::text")
    src_cte = "WITH " + _active_fhir_sources_cte_sql(
        db_schema,
        has_dataset_table=has_dataset_table,
        has_eligible_column=has_eligible_column,
    )
    source_join = (
        "LEFT JOIN fhir_src_ranked AS src ON src.source_id = overlay.source_id "
        "LEFT JOIN fhir_src_best AS sbest ON sbest.norm_api = src.norm_api"
    )
    stale_endpoint_filter = (
        "\n       AND COALESCE(src.corroboration_eligible, true) = true"
        "\n       AND (src.published_at IS NULL OR sbest.max_published_at IS NULL "
        "OR src.published_at = sbest.max_published_at)"
    )
    parent_fields = (
        "COALESCE(NULLIF(BTRIM(src.org_name), ''), overlay.source_id)",
        "COALESCE(src.api_base, '')",
        "NULL::text",
    )
    return src_cte, source_join, stale_endpoint_filter, parent_fields


def fhir_observations(db_schema: str, config: FhirCorroborationSqlConfig) -> PayerObservations:
    """Keep endpoint, run and provider selection in the source database."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(config.overlay_table, "overlay_table")
    src_cte, source_join, stale_endpoint_filter, parent_fields = _fhir_source_clauses_sql(
        db_schema,
        has_source_table=config.has_source_table,
        has_dataset_table=config.has_dataset_table,
        has_eligible_column=config.has_eligible_column,
    )
    superseded_run_filter = _fhir_superseded_run_filter_sql(db_schema, has_dataset_table=config.has_dataset_table)
    affected_join = _affected_npi_join_sql(db_schema, config.affected_group_table, "aff", "overlay.npi")
    fallback_uuid = (
        "COALESCE(overlay.premise_key, overlay.address_key)"
        if config.has_overlay_premise_key
        else "overlay.address_key"
    )
    return PayerObservations(
        "f",
        "overlay",
        src_cte,
        f"{db_schema}.{config.overlay_table} AS overlay {affected_join} {source_join}",
        stale_endpoint_filter + superseded_run_filter,
        fallback_uuid,
        parent_fields,
    )


def load_fhir_payer_corroboration_sql(
    db_schema: str,
    corrob_table: str,
    *,
    config: FhirCorroborationSqlConfig,
) -> str:
    """Seed distinct pairs from active FHIR overlays."""
    return insert_payer_observations_sql(db_schema, corrob_table, config, fhir_observations(db_schema, config))


def _mrf_registry_clauses_sql(db_schema: str, *, has_registry_tables: bool) -> tuple[str, str, str, str]:
    if not has_registry_tables:
        return "", "", "COALESCE(NULLIF(BTRIM(m.issuer_name), ''), m.issuer_id::text)", "NULL::text"
    issuer_join = "LEFT JOIN issuer_parent AS ip ON ip.hios_issuer_id = m.issuer_id::text"
    org_expr = (
        "CASE WHEN NULLIF(BTRIM(m.issuer_name), '') IS NOT NULL AND BTRIM(m.issuer_name) !~ '^[0-9]+$' "
        "THEN BTRIM(m.issuer_name) "
        "WHEN NULLIF(BTRIM(ip.company_display_name), '') IS NOT NULL THEN BTRIM(ip.company_display_name) "
        "ELSE COALESCE(NULLIF(BTRIM(m.issuer_name), ''), m.issuer_id::text) END"
    )
    group_expr = "COALESCE(NULLIF(BTRIM(ip.group_display_name), ''), NULLIF(BTRIM(ip.company_display_name), ''))"
    return _issuer_parent_cte_sql(db_schema), issuer_join, org_expr, group_expr


def load_mrf_payer_corroboration_sql(
    db_schema: str,
    corrob_table: str,
    *,
    shards: int,
    has_archive_table: bool = False,
    has_registry_tables: bool = True,
    has_year_column: bool = True,
    affected_group_table: str | None = None,
    archive_table: str = "address_archive_v2",
) -> str:
    """Seed distinct ``(npi, building_key, 'm', parent_key)`` rows using source_url & LEFT JOIN registry."""
    _validate_identifier(archive_table, "archive_table")
    config = MrfCorroborationSqlConfig(shards, has_registry_tables, has_year_column, affected_group_table)
    return mrf_payer_evidence_insert_sql(db_schema, corrob_table, config)


def mrf_payer_evidence_insert_sql(db_schema: str, corrob_table: str, config: MrfCorroborationSqlConfig) -> str:
    """Assign each marketplace observation to its confirmed clinician and office before payer deduplication."""
    return insert_payer_observations_sql(db_schema, corrob_table, config, mrf_observations(db_schema, config))


def mrf_observations(db_schema: str, config: MrfCorroborationSqlConfig) -> PayerObservations:
    """Resolve the latest year across all observations, including unaffected providers."""
    _validate_identifier(db_schema, "db_schema")
    reg_cte, issuer_join, org_expr, group_expr = _mrf_registry_clauses_sql(
        db_schema, has_registry_tables=config.has_registry_tables
    )
    year_cte, year_join, year_pred = _mrf_year_clauses_sql(db_schema, has_year_column=config.has_year_column)
    ctes = [cte for cte in (reg_cte, year_cte) if cte]
    cte_sql = ("WITH " + ", ".join(ctes)) if ctes else ""
    year_clause = f"\n      {year_pred}" if year_pred else ""
    affected_join = _affected_npi_join_sql(db_schema, config.affected_group_table, "aff", "m.npi")
    return PayerObservations(
        "m",
        "m",
        cte_sql,
        f"{db_schema}.mrf_address_evidence AS m {affected_join} {issuer_join} {year_join}",
        f" AND COALESCE(LOWER(m.type), '') <> 'mail'{year_clause}",
        "m.address_key",
        (org_expr, "COALESCE(m.source_url, '')", group_expr),
    )


def insert_payer_observations_sql(db_schema, corrob_table, config, source, *, prepared=None):
    """Apply the same clinician-scoped aliases and global deduplication to both paths."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(corrob_table, "corrob_table")
    if prepared:
        _validate_identifier(prepared)
        ctes, filters = "", ""
        relations = f"pg_temp.{prepared} AS computed"
        npi, parent = "computed.npi", "computed.parent_key"
    else:
        ctes, filters = source.ctes, source.filters
        npi = f"{source.alias}.npi"
        building = building_key_sql(f"{source.alias}.first_line", f"{source.alias}.postal_code", source.fallback)
        parent = payer_parent_key_sql(*source.parent_fields)
        relations = f"{source.relations} CROSS JOIN LATERAL (SELECT {building} AS building_key) AS computed"
    alias_join, key = _alias_lookup_sql(db_schema, config.alias_table, npi)
    return f"""{ctes}
    INSERT INTO {db_schema}.{corrob_table} (shard, npi, building_key, channel, parent_key)
    SELECT DISTINCT
        {_shard_expr(npi, config.shards)} AS shard,
        {npi}::bigint AS npi,
        {key} AS building_key,
        '{source.channel}'::char(1) AS channel,
        {parent} AS parent_key
      FROM {relations}
      {alias_join}
     WHERE {npi} IS NOT NULL
       AND computed.building_key IS NOT NULL{filters};
    """


def index_payer_corroboration_table_sql(db_schema: str, corrob_table: str) -> str:
    """Create the shard/NPI lookup index on the payer corroboration work table."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(corrob_table, "corrob_table")
    index_name = f"{corrob_table[:55]}_idx_sn"
    return f"""
    CREATE INDEX IF NOT EXISTS {index_name}
        ON {db_schema}.{corrob_table} (shard, npi);
    """


def prepare_hospital_buildings_table_sql(
    db_schema: str,
    hospital_table: str,
    *,
    unlogged: bool = True,
) -> str:
    """Create the work table holding distinct hospital facility building keys."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(hospital_table, "hospital_table")
    storage_mode = "UNLOGGED " if unlogged else ""
    return f"""
    CREATE {storage_mode}TABLE {db_schema}.{hospital_table} (
        building_key varchar(128) PRIMARY KEY
    );
    """


def load_hospital_buildings_table_sql(
    db_schema: str,
    hospital_table: str,
    *,
    has_archive_table: bool = False,
    archive_table: str = "address_archive_v2",
) -> str:
    """Populate distinct normalized building keys for enrolled hospital facilities."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(hospital_table, "hospital_table")
    _validate_identifier(archive_table, "archive_table")
    del has_archive_table
    bldg_expr = building_key_sql("h.address_line_1", "h.zip_code", "NULL::text")
    return f"""
    INSERT INTO {db_schema}.{hospital_table} (building_key)
    SELECT DISTINCT computed.building_key
      FROM {db_schema}.provider_enrollment_hospital AS h
      CROSS JOIN LATERAL (SELECT {bldg_expr} AS building_key) AS computed
     WHERE NULLIF(BTRIM(COALESCE(h.address_line_1, '')), '') IS NOT NULL
       AND computed.building_key IS NOT NULL
    ON CONFLICT (building_key) DO NOTHING;
    """


def _shard_source_stats_sql(db_schema: str, *, has_source_stats_table: bool) -> dict[str, str]:
    default_f_pos = DEFAULT_FHIR_RELIABILITY.llr_pos
    default_f_neg = DEFAULT_FHIR_RELIABILITY.llr_neg
    default_m_pos = DEFAULT_MRF_RELIABILITY.llr_pos
    default_m_neg = DEFAULT_MRF_RELIABILITY.llr_neg
    if has_source_stats_table:
        return {
            "f_join": (
                f"LEFT JOIN {db_schema}.address_corroboration_source_stats AS fs "
                "ON fs.channel = 'f' AND fs.parent_key = fw.parent_key"
            ),
            "m_join": (
                f"LEFT JOIN {db_schema}.address_corroboration_source_stats AS ms "
                "ON ms.channel = 'm' AND ms.parent_key = mw.parent_key"
            ),
            "f_pos": f"COALESCE(fs.llr_pos::double precision, {default_f_pos:.8f}::double precision)",
            "f_neg": f"COALESCE(fs.llr_neg::double precision, {default_f_neg:.8f}::double precision)",
            "m_pos": f"COALESCE(ms.llr_pos::double precision, {default_m_pos:.8f}::double precision)",
            "m_neg": f"COALESCE(ms.llr_neg::double precision, {default_m_neg:.8f}::double precision)",
        }
    return {
        "f_join": "",
        "m_join": "",
        "f_pos": f"{default_f_pos:.8f}::double precision",
        "f_neg": f"{default_f_neg:.8f}::double precision",
        "m_pos": f"{default_m_pos:.8f}::double precision",
        "m_neg": f"{default_m_neg:.8f}::double precision",
    }


def _shard_geo_logit_sql() -> tuple[str, str]:
    haversine_sql = (
        "2.0 * 3958.7613 * asin(sqrt(LEAST(1.0, GREATEST(0.0, "
        "power(sin(radians(sb.lat - ag.alat) * 0.5), 2) + "
        "cos(radians(ag.alat)) * cos(radians(sb.lat)) * "
        "power(sin(radians(sb.lon - ag.alon) * 0.5), 2)))))"
    )
    geo_logit_sql = (
        f"CASE WHEN sb.is_anchor THEN 0.0::double precision "
        f"WHEN sb.min_dist_mi IS NULL THEN "
        f"CASE WHEN sb.bldg_state IS NOT NULL AND nps.primary_states IS NOT NULL "
        f"AND NOT (sb.bldg_state = ANY(nps.primary_states)) "
        f"THEN ({MOVED_OOS_FALLBACK_PENALTY:.2f})::double precision ELSE 0.0::double precision END "
        f"WHEN sb.min_dist_mi <= 0.0 THEN 0.0::double precision "
        f"WHEN sb.min_dist_mi <= {GEO_NEAR_MILES:.1f} THEN {GEO_NEAR_BONUS:.2f}::double precision "
        f"WHEN sb.min_dist_mi <= {GEO_MID_MILES:.1f} THEN 0.0::double precision "
        f"WHEN sb.min_dist_mi <= {GEO_FAR_MILES:.1f} THEN ({GEO_MID_PENALTY:.2f})::double precision "
        f"ELSE ({GEO_FAR_PENALTY:.2f})::double precision END"
    )
    return haversine_sql, geo_logit_sql


def _shard_clamped_logit_sql(geo_logit_sql: str) -> str:
    raw_logit_sql = (
        f"({V5_LOGIT_BIAS:.4f}::double precision "
        "+ COALESCE(na.total_absence_logit, 0.0::double precision) "
        "+ COALESCE(fa.f_pos_sum, 0.0::double precision) - COALESCE(fa.f_neg_sum, 0.0::double precision) "
        "+ COALESCE(ma.m_pos_sum, 0.0::double precision) - COALESCE(ma.m_neg_sum, 0.0::double precision) "
        f"+ CASE WHEN sb.has_cms_doctors THEN {W_CMS_DOCTORS:.4f}::double precision / power(GREATEST(1, nanc.n_doc_bldgs)::double precision, {DOC_FANOUT_EXP:.2f}) "
        f"WHEN COALESCE(nanc.n_doc_bldgs, 0) > 0 THEN ({W_CMS_DOCTORS_ABSENT:.4f})::double precision ELSE 0.0::double precision END "
        f"+ CASE WHEN sb.has_nppes_primary THEN {W_NPPES_PRIMARY:.4f}::double precision + CASE WHEN sb.has_recent_nppes_primary THEN {W_RECENT_PRIMARY_HERE:.4f}::double precision ELSE 0.0::double precision END "
        f"WHEN COALESCE(nanc.has_pri_any, false) THEN ({W_NPPES_PRIMARY_ABSENT:.4f})::double precision ELSE 0.0::double precision END "
        f"+ {geo_logit_sql} "
        f"+ CASE WHEN COALESCE(fa.distinct_fhir_payer_count, 0) = 0 AND COALESCE(ma.distinct_mrf_only_payer_count, 0) = 0 "
        f"AND NOT sb.has_cms_doctors AND NOT sb.has_nppes_primary THEN ({ZERO_EVIDENCE_PENALTY:.4f})::double precision ELSE 0.0::double precision END)"
    )
    return (
        f"LEAST({LOGIT_CLAMP:.1f}::double precision, GREATEST(({-LOGIT_CLAMP:.1f})::double precision, {raw_logit_sql}))"
    )


def _shard_affected_filter_sql(db_schema: str, affected_group_table: str | None, entity_npi: str) -> str:
    if not affected_group_table:
        return ""
    _validate_identifier(affected_group_table, "affected_group_table")
    return f"""
           AND EXISTS (
                SELECT 1
                  FROM {db_schema}.{affected_group_table} AS aff
                 WHERE aff.entity_npi IS NOT NULL
                   AND aff.entity_npi = {entity_npi}
           )"""


def _shard_stage_rows_cte_sql(db_schema: str, stage_table: str, config: ShardCorroborationSqlConfig) -> str:
    entity_npi = "COALESCE(t.npi, t.inferred_npi)"
    stage_bldg_expr = building_key_sql(
        "t.first_line",
        "COALESCE(NULLIF(t.zip5, ''), t.postal_code)",
        "COALESCE(t.premise_key, t.address_key)",
    )
    state_expr = "NULLIF(UPPER(LEFT(BTRIM(COALESCE(NULLIF(t.state_code, ''), t.state_name, '')), 2)), '')"
    affected_filter = _shard_affected_filter_sql(db_schema, config.affected_group_table, entity_npi)
    alias_join, key = _alias_lookup_sql(db_schema, config.alias_table, entity_npi)
    return f"""
    WITH stage_rows AS (
        SELECT
            t.location_key,
            {entity_npi}::bigint AS npi,
            CASE WHEN LOWER(t.address_precision) = 'street' THEN t.address_key END AS street_address_key,
            CASE WHEN LOWER(COALESCE(t.type, '')) = 'mail' THEN computed.building_key ELSE {key} END AS building_key,
            (COALESCE(LOWER(t.type), '') = 'mail') AS is_mail,
            (LOWER(COALESCE(t.address_precision, '')) NOT IN ('unknown', 'city_zip')) AS is_street_precision,
            t.type,
            t.address_source_mask,
            t.date_added,
            {state_expr}::varchar(2) AS norm_state,
            t.lat::double precision AS lat,
            t.long::double precision AS lon
          FROM {db_schema}.{stage_table} AS t
          CROSS JOIN LATERAL (SELECT {stage_bldg_expr} AS building_key) AS computed
          {alias_join}
         WHERE t.entity_type = 'npi'
           AND {entity_npi} IS NOT NULL
           AND computed.building_key IS NOT NULL
           AND {_shard_expr(entity_npi, config.shards)} = {int(config.shard)}{affected_filter}
    ),"""


def _shard_office_ctes_sql() -> str:
    """Keep exact street anchors separate from the per-building scoring inputs."""
    return f"""
    office_anchors AS (
        SELECT DISTINCT npi, street_address_key
          FROM stage_rows
         WHERE NOT is_mail AND street_address_key IS NOT NULL
           AND ((address_source_mask & {CMS_DOCTORS_SOURCE_BIT}) <> 0
                OR ((address_source_mask & {NPPES_SOURCE_BIT}) <> 0 AND LOWER(type) IN ('primary', 'secondary')))
    ),
    building_observations AS (
        SELECT
            sr.npi,
            sr.building_key,
            MAX(sr.norm_state COLLATE "C") FILTER (
                WHERE sr.norm_state COLLATE "C" ~ '^[A-Z][A-Z]$'
            )::varchar(2) AS bldg_state,
            -- Compare whole points at the precision stored by the native scorer.
            MIN(ARRAY[sr.lat::real, sr.lon::real]) FILTER (
                WHERE sr.lat BETWEEN -90 AND 90 AND sr.lon BETWEEN -180 AND 180
            ) AS geo,
            bool_or(
                LOWER(COALESCE(sr.type, '')) = 'primary'
                AND (COALESCE(sr.address_source_mask, 0) & {NPPES_SOURCE_BIT}) <> 0
            ) AS has_nppes_primary,
            bool_or(
                LOWER(COALESCE(sr.type, '')) = 'primary'
                AND (COALESCE(sr.address_source_mask, 0) & {NPPES_SOURCE_BIT}) <> 0
                AND sr.date_added IS NOT NULL
                AND sr.date_added >= (CURRENT_DATE - INTERVAL '{RECENT_PRIMARY_LOOKBACK_MONTHS} months')::date
            ) AS has_recent_nppes_primary,
            bool_or(
                (COALESCE(sr.address_source_mask, 0) & {CMS_DOCTORS_SOURCE_BIT}) <> 0
            ) AS has_cms_doctors,
            bool_or(sr.is_street_precision) AS has_street_row
          FROM stage_rows AS sr
         WHERE NOT sr.is_mail
         GROUP BY sr.npi, sr.building_key
    ),
    stage_buildings_raw AS (
        SELECT npi, building_key, bldg_state,
               geo[1]::double precision AS lat, geo[2]::double precision AS lon,
               has_nppes_primary, has_recent_nppes_primary, has_cms_doctors, has_street_row
          FROM building_observations
    ),"""


def _shard_anchor_ctes_sql(haversine_sql: str) -> str:
    return f"""
    npi_anchors AS (
        SELECT
            npi,
            COUNT(*) FILTER (WHERE has_cms_doctors)::int AS n_doc_bldgs,
            bool_or(has_nppes_primary) AS has_pri_any,
            bool_or(has_nppes_primary AND lat IS NOT NULL AND lon IS NOT NULL) AS has_pri_geo
          FROM stage_buildings_raw
         GROUP BY npi
    ),
    anchor_geos AS (
        SELECT
            s.npi,
            s.lat AS alat,
            s.lon AS alon
          FROM stage_buildings_raw AS s
          JOIN npi_anchors AS na ON na.npi = s.npi
         WHERE s.lat IS NOT NULL AND s.lon IS NOT NULL
           AND ((na.has_pri_geo AND s.has_nppes_primary) OR (NOT na.has_pri_geo AND s.has_cms_doctors))
    ),
    building_distances AS (
        SELECT sb.npi, sb.building_key, MIN({haversine_sql}) AS min_dist_mi
          FROM stage_buildings_raw AS sb
          JOIN anchor_geos AS ag ON ag.npi = sb.npi
         WHERE sb.lat IS NOT NULL AND sb.lon IS NOT NULL
         GROUP BY sb.npi, sb.building_key
    ),
    stage_buildings AS (
        SELECT
            sb.*,
            CASE WHEN COALESCE(na.has_pri_geo, false) THEN sb.has_nppes_primary
                 ELSE (sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL) END AS is_anchor,
            bd.min_dist_mi
          FROM stage_buildings_raw AS sb
          LEFT JOIN npi_anchors AS na ON na.npi = sb.npi
          LEFT JOIN building_distances AS bd ON bd.npi = sb.npi AND bd.building_key = sb.building_key
    ),
    npi_primary_states AS (
        SELECT
            npi,
            ARRAY_AGG(DISTINCT bldg_state) FILTER (WHERE bldg_state IS NOT NULL) AS primary_states
          FROM stage_buildings_raw
         WHERE has_nppes_primary
         GROUP BY npi
    ),"""


def _shard_fhir_ctes_sql(
    db_schema: str,
    corrob_table: str,
    shard_int: int,
    stats_sql_by_key: Mapping[str, str],
) -> str:
    credit_expr = per_npi_payer_credit_sql("n_locs")
    return f"""
    fhir_pairs AS (
        SELECT DISTINCT npi, building_key, parent_key
          FROM {db_schema}.{corrob_table}
         WHERE shard = {shard_int} AND channel = 'f'
    ),
    npi_fhir_parents AS (
        SELECT DISTINCT npi, parent_key FROM fhir_pairs
    ),
    fhir_weighted AS (
        SELECT
            fw.npi,
            fw.building_key,
            fw.parent_key,
            fw.n_locs,
            ({stats_sql_by_key["f_pos"]}) AS pos_logit,
            ({stats_sql_by_key["f_neg"]}) AS neg_logit,
            {credit_expr} AS unit_credit
          FROM (
              SELECT npi, building_key, parent_key, COUNT(*) OVER (PARTITION BY npi, parent_key) AS n_locs
                FROM fhir_pairs
          ) AS fw
          {stats_sql_by_key["f_join"]}
    ),
    fhir_agg AS (
        SELECT
            npi,
            building_key,
            COUNT(*)::int AS distinct_fhir_payer_count,
            LEAST(9999.99, ROUND(SUM(unit_credit)::numeric, 2))::numeric(6, 2) AS fhir_payer_credit,
            jsonb_object_agg(parent_key, pos_logit) AS payer_positive_logits,
            SUM(pos_logit) AS f_pos_sum,
            MAX(pos_logit) AS f_max_pos,
            SUM(neg_logit) AS f_neg_sum,
            MIN(n_locs)::int AS min_fhir_n_locs
          FROM fhir_weighted
         GROUP BY npi, building_key
    ),"""


def _shard_mrf_ctes_sql(
    db_schema: str,
    corrob_table: str,
    shard_int: int,
    stats_sql_by_key: Mapping[str, str],
) -> str:
    credit_expr = per_npi_payer_credit_sql("n_locs")
    return f"""
    mrf_pairs AS (
        SELECT DISTINCT c.npi, c.building_key, c.parent_key
          FROM {db_schema}.{corrob_table} AS c
         WHERE c.shard = {shard_int}
           AND c.channel = 'm'
           AND NOT EXISTS (
                SELECT 1
                  FROM npi_fhir_parents AS nfp
                 WHERE nfp.npi = c.npi AND nfp.parent_key = c.parent_key
           )
    ),
    mrf_weighted AS (
        SELECT
            mw.npi,
            mw.building_key,
            mw.parent_key,
            mw.n_locs,
            ({stats_sql_by_key["m_pos"]}) AS pos_logit,
            ({stats_sql_by_key["m_neg"]}) AS neg_logit,
            {credit_expr} AS unit_credit
          FROM (
              SELECT npi, building_key, parent_key, COUNT(*) OVER (PARTITION BY npi, parent_key) AS n_locs
                FROM mrf_pairs
          ) AS mw
          {stats_sql_by_key["m_join"]}
    ),
    mrf_only_agg AS (
        SELECT
            npi,
            building_key,
            COUNT(*)::int AS distinct_mrf_only_payer_count,
            LEAST(9999.99, ROUND(SUM(unit_credit)::numeric, 2))::numeric(6, 2) AS mrf_only_payer_credit,
            jsonb_object_agg(parent_key, pos_logit) AS payer_positive_logits,
            SUM(pos_logit) AS m_pos_sum,
            MAX(pos_logit) AS m_max_pos,
            SUM(neg_logit) AS m_neg_sum,
            MIN(n_locs)::int AS min_mrf_n_locs
          FROM mrf_weighted
         GROUP BY npi, building_key
    ),
    npi_absence AS (
        SELECT npi, SUM(neg_logit) AS total_absence_logit
          FROM (
              SELECT DISTINCT npi, 'f'::char(1) AS ch, parent_key, neg_logit FROM fhir_weighted
              UNION ALL
              SELECT DISTINCT npi, 'm'::char(1) AS ch, parent_key, neg_logit FROM mrf_weighted
          ) AS u
         GROUP BY npi
    ),"""


# Matches cap_below_best_office: shards split by NPI, so one window sees every office of a provider.
# Only an office with a street-precision row sets the bar; other rows publish at 10 or 0 anyway.
_BEST_OFFICE_CAP_CTE_SQL = f"""
    bldg_scored AS (
        SELECT
            br.*,
            CASE WHEN br.raw_logit < MAX(br.raw_logit) FILTER (WHERE br.has_street_row) OVER (PARTITION BY br.npi)
                                     - {BEST_OFFICE_MARGIN:.4f} - {OFFICE_MARGIN_TOLERANCE}::double precision
                 THEN LEAST(br.raw_logit, ({BELOW_DEFAULT_LOGIT:.4f})::double precision)
                 ELSE br.raw_logit END AS v5_logit
          FROM bldg_raw AS br
    ),"""


def _shard_scored_ctes_sql(db_schema: str, config: ShardCorroborationSqlConfig, clamped_logit: str) -> str:
    hospital_table = config.hospital_table
    hospital_join = ""
    hospital_expr = "false"
    if hospital_table:
        _validate_identifier(hospital_table, "hospital_table")
        hospital_join = f"LEFT JOIN {db_schema}.{hospital_table} AS hosp ON hosp.building_key = sb.building_key"
        hospital_expr = "(hosp.building_key IS NOT NULL)"
        if config.alias_table:
            _validate_identifier(config.alias_table)
            hospital_join += f"""
            LEFT JOIN (SELECT DISTINCT a.npi, a.building_key
                       FROM {db_schema}.{config.alias_table} AS a
                       JOIN {db_schema}.{hospital_table} AS h ON h.building_key = a.legacy_key) AS alias_hospital
            ON alias_hospital.npi = sb.npi AND alias_hospital.building_key = sb.building_key"""
            hospital_expr = "(hosp.building_key IS NOT NULL OR alias_hospital.building_key IS NOT NULL)"
    return f"""
    bldg_raw AS (
        SELECT
            sb.npi,
            sb.building_key, sb.has_street_row,
            COALESCE(fa.distinct_fhir_payer_count, 0)::int AS distinct_fhir_payer_count,
            COALESCE(ma.distinct_mrf_only_payer_count, 0)::int AS distinct_mrf_only_payer_count,
            (COALESCE(fa.distinct_fhir_payer_count, 0) + COALESCE(ma.distinct_mrf_only_payer_count, 0))::int AS distinct_payer_count,
            COALESCE(fa.fhir_payer_credit, 0::numeric)::numeric(6, 2) AS fhir_payer_credit,
            COALESCE(ma.mrf_only_payer_credit, 0::numeric)::numeric(6, 2) AS mrf_only_payer_credit,
            {hospital_expr} AS is_hospital_facility,
            COALESCE(fa.payer_positive_logits, '{{}}'::jsonb) || COALESCE(ma.payer_positive_logits, '{{}}'::jsonb) AS payer_positive_logits,
            LEAST(fa.min_fhir_n_locs, ma.min_mrf_n_locs)::int AS min_payer_npi_location_count,
            GREATEST(fa.f_max_pos, ma.m_max_pos, 0.0) AS strongest_vote,
            ({clamped_logit}) AS raw_logit
          FROM stage_buildings AS sb
          LEFT JOIN npi_anchors AS nanc ON nanc.npi = sb.npi
          LEFT JOIN npi_primary_states AS nps ON nps.npi = sb.npi
          LEFT JOIN npi_absence AS na ON na.npi = sb.npi
          LEFT JOIN fhir_agg AS fa ON fa.npi = sb.npi AND fa.building_key = sb.building_key
          LEFT JOIN mrf_only_agg AS ma ON ma.npi = sb.npi AND ma.building_key = sb.building_key
          {hospital_join}
    ),{_BEST_OFFICE_CAP_CTE_SQL}"""


def _office_score_ctes_sql() -> str:
    """Apply the independent support exception only to individually anchored offices."""
    return f"""
    office_logits AS (
        SELECT
            sr.location_key,
            sr.building_key,
            sr.is_mail,
            COALESCE(bs.payer_positive_logits, '{{}}'::jsonb) AS payer_positive_logits,
            CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(bs.distinct_payer_count, 0) END AS distinct_payer_count,
            CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(bs.distinct_fhir_payer_count, 0) END AS distinct_fhir_payer_count,
            CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(bs.distinct_mrf_only_payer_count, 0) END AS distinct_mrf_only_payer_count,
            CASE WHEN sr.is_mail THEN 0::numeric(6,2) ELSE COALESCE(bs.fhir_payer_credit, 0::numeric(6,2)) END AS fhir_payer_credit,
            CASE WHEN sr.is_mail THEN 0::numeric(6,2) ELSE COALESCE(bs.mrf_only_payer_credit, 0::numeric(6,2)) END AS mrf_only_payer_credit,
            CASE WHEN sr.is_mail THEN false ELSE COALESCE(bs.is_hospital_facility, false) END AS is_hospital_facility,
            CASE WHEN sr.is_mail THEN NULL::int ELSE bs.min_payer_npi_location_count END AS min_payer_npi_location_count,
            CASE WHEN bs.v5_logit < bs.raw_logit AND oa.street_address_key IS NOT NULL
                       AND bs.distinct_payer_count >= 2
                       AND FLOOR(100.0 / (1.0 + exp(bs.strongest_vote - bs.raw_logit)) + 0.5) >= {DEFAULT_STRICT_THRESHOLD}
                 THEN bs.raw_logit
                 ELSE COALESCE(bs.v5_logit, ({-LOGIT_CLAMP:.1f})::double precision)
            END AS v5_logit
          FROM stage_rows AS sr
          LEFT JOIN bldg_scored AS bs
            ON NOT sr.is_mail AND bs.npi = sr.npi AND bs.building_key = sr.building_key
          LEFT JOIN office_anchors AS oa
            ON oa.npi = sr.npi AND oa.street_address_key = sr.street_address_key
    ),
    scored AS (
        SELECT ol.*, FLOOR(100.0 / (1.0 + exp(-ol.v5_logit)) + 0.5)::smallint AS v5_score
          FROM office_logits AS ol
    )"""


def _shard_update_sql(
    db_schema: str,
    stage_table: str,
    *,
    has_building_key_column: bool,
    has_global_logit_column: bool,
    has_payer_logits_column: bool,
) -> str:
    final_logit = (
        "CASE WHEN scored.is_mail OR LOWER(COALESCE(t.address_precision, '')) = 'unknown' "
        f"THEN ({-LOGIT_CLAMP:.1f})::real ELSE scored.v5_logit::real END"
    )
    final_score = (
        "CASE WHEN scored.is_mail OR LOWER(COALESCE(t.address_precision, '')) = 'unknown' THEN 0::smallint "
        "WHEN LOWER(COALESCE(t.address_precision, '')) = 'city_zip' THEN LEAST(10, scored.v5_score)::smallint "
        "ELSE scored.v5_score::smallint END"
    )
    final_tier = confidence_tier_sql(final_score)
    extra_set = ""
    extra_diff = ""
    if has_building_key_column:
        extra_set += "\n           building_key = scored.building_key,"
        extra_diff += "\n            OR t.building_key IS DISTINCT FROM scored.building_key"
    if has_payer_logits_column:
        extra_set += "\n           payer_positive_logits = scored.payer_positive_logits,"
        extra_diff += "\n            OR t.payer_positive_logits IS DISTINCT FROM scored.payer_positive_logits"
    if has_global_logit_column:
        extra_set += f"\n           global_logit = {final_logit},"
        extra_diff += f"\n            OR t.global_logit IS DISTINCT FROM ({final_logit})"
    return f"""
    UPDATE {db_schema}.{stage_table} AS t
       SET{extra_set}
           distinct_payer_count = scored.distinct_payer_count,
           distinct_fhir_payer_count = scored.distinct_fhir_payer_count,
           distinct_mrf_only_payer_count = scored.distinct_mrf_only_payer_count,
           fhir_payer_credit = scored.fhir_payer_credit,
           mrf_only_payer_credit = scored.mrf_only_payer_credit,
           is_hospital_facility = scored.is_hospital_facility,
           min_payer_npi_location_count = scored.min_payer_npi_location_count,
           confidence_score = {final_score},
           confidence_tier = {final_tier}
      FROM scored
     WHERE t.location_key = scored.location_key
       AND (
            t.distinct_payer_count IS DISTINCT FROM scored.distinct_payer_count
            OR t.distinct_fhir_payer_count IS DISTINCT FROM scored.distinct_fhir_payer_count
            OR t.distinct_mrf_only_payer_count IS DISTINCT FROM scored.distinct_mrf_only_payer_count
            OR t.fhir_payer_credit IS DISTINCT FROM scored.fhir_payer_credit
            OR t.mrf_only_payer_credit IS DISTINCT FROM scored.mrf_only_payer_credit
            OR t.is_hospital_facility IS DISTINCT FROM scored.is_hospital_facility
            OR t.min_payer_npi_location_count IS DISTINCT FROM scored.min_payer_npi_location_count
            OR t.confidence_score IS DISTINCT FROM ({final_score})
            OR t.confidence_tier IS DISTINCT FROM ({final_tier}){extra_diff}
       );
    """


def apply_payer_corroboration_shard_sql(
    db_schema: str,
    stage_table: str,
    corrob_table: str,
    *,
    config: ShardCorroborationSqlConfig,
) -> str:
    """Pure-SQL V5 fallback: score one NPI hash shard using additive Empirical-Bayes log-odds."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(stage_table, "stage_table")
    _validate_identifier(corrob_table, "corrob_table")
    shard_int = int(config.shard)
    stats_sql_by_key = _shard_source_stats_sql(db_schema, has_source_stats_table=config.has_source_stats_table)
    haversine_sql, geo_logit_sql = _shard_geo_logit_sql()
    clamped_logit = _shard_clamped_logit_sql(geo_logit_sql)
    return "".join(
        (
            _shard_stage_rows_cte_sql(db_schema, stage_table, config),
            _shard_office_ctes_sql(),
            _shard_anchor_ctes_sql(haversine_sql),
            _shard_fhir_ctes_sql(db_schema, corrob_table, shard_int, stats_sql_by_key),
            _shard_mrf_ctes_sql(db_schema, corrob_table, shard_int, stats_sql_by_key),
            _shard_scored_ctes_sql(db_schema, config, clamped_logit),
            _office_score_ctes_sql(),
            _shard_update_sql(
                db_schema,
                stage_table,
                has_building_key_column=config.has_building_key_column,
                has_global_logit_column=config.has_global_logit_column,
                has_payer_logits_column=config.has_payer_logits_column,
            ),
        )
    )
