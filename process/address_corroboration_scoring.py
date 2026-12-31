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
  Single-site V9 reference scoring lives in ``score_address_corroboration``; full
  multi-site V11 Two-Level GLS scoring (echo-family + cross-family GLS,
  stale-primary revocation, continuous soft competition gap, and
  Sherman-Morrison monotonic fixed-anchor O(1) LOO debits) lives in ``address_corroboration_v11`` and
  ``address_corroboration_v11.rs``.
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
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from process import address_corroboration_aliases as office_aliases
from process import address_corroboration_v8_sql as v8_sql
from process import address_corroboration_v9 as v9
from process import address_corroboration_v10 as v10
from process import address_corroboration_v11 as v11
from process import address_corroboration_v14 as v14
from process.address_corroboration_aliases import AliasSqlConfig
from process.address_corroboration_building_key import (
    BUILDING_IDENTITY_VERSION,
    PRIMARY_CANON_MAP,
    alias_compat_sig_sql,
    alias_normalize_compat_sig,
    building_key_and_compat_sql,
    building_key_sql,
    is_compat_signature_match,
    normalize_building_key,
    normalize_building_key_and_compat,
    resolve_site_signatures,
    site_key_for_resolved_sig,
)
from process.address_corroboration_v9 import (
    SECONDARY_EXACT_ESCAPE_MIN_PAYERS,
    SubpremiseParts,
    has_subpremise_conflict,
    is_mailbox_canonical,
    is_po_box_street_norm,
    parse_subpremise_parts,
    subtract_calendar_months,
)
from process.address_corroboration_v10 import (
    SILENCE_COCONTRACT_PRIOR,
    STALE_PRIMARY_LOOKBACK_MONTHS,
    PyRevokeBuilding,
    compute_ppcc_silence_py,
    llr_neg_at_pi,
    quantize_f32_for_storage,
    should_revoke_stale_primary_py,
)
from process.address_corroboration_v11 import (
    COMPETITION_GAMMA,
    COMPETITION_M0,
    GLS_RHO0,
    GLS_RHO1,
    STALE_DOC_REVOKE_ESTABLISHED_MONTHS,
    STALE_DOC_REVOKE_FRESH_MONTHS,
    PyV11ActivePayer,
    PyV11BuildingInput,
    PyV11BuildingOutput,
    PyV13StaleDocBuilding,
    evaluate_stale_doc_revocation_py,
    gls_family_denom,
    saturate_negative_llr_py,
    score_npi_v11_native,
    score_npi_v11_py,
    should_revoke_primary_v11,
)

_NUMBER_WORD_MAP = PRIMARY_CANON_MAP[:26]

SCORING_VERSION = v8_sql.SCORING_VERSION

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
W_PECOS_FFS = v8_sql.V8_W_PECOS_FFS
W_PECOS_FFS_CO_BONUS = v8_sql.V8_W_PECOS_FFS_CO_BONUS
PECOS_FANOUT_EXP = v8_sql.V8_PECOS_FANOUT_EXP
W_NPPES_PRIMARY = 1.55
W_NPPES_PRIMARY_ABSENT = -0.25
W_RECENT_PRIMARY_HERE = 0.50
RECENT_PRIMARY_LOOKBACK_MONTHS = 24
ZERO_EVIDENCE_PENALTY = -1.50

EXTREME_FANOUT_FREE_LOCS = v8_sql.V8_EXTREME_FANOUT_FREE_LOCS
EXTREME_FANOUT_EXP = v8_sql.V8_EXTREME_FANOUT_EXP
EXTREME_FANOUT_TAIL_CAP_LOCS = v8_sql.V8_EXTREME_FANOUT_TAIL_CAP_LOCS
ABSENCE_SENSITIVITY_CAP = 0.80
ABSENCE_LLR_TEMPER = 0.85
EXACT_OFFICE_ESCAPE_MIN_PAYERS = v8_sql.V8_EXACT_OFFICE_ESCAPE_MIN_PAYERS
EXACT_OFFICE_ESCAPE_SCORE_THRESHOLD = v8_sql.V8_EXACT_OFFICE_ESCAPE_SCORE_THRESHOLD
REGIONAL_SILENCE_MIN_REL_PENETRATION = 0.20
REGIONAL_SILENCE_MIN_NPIS = v8_sql.V8_REGIONAL_SILENCE_MIN_NPIS
ORGANIZATION_ENTITY_SUBTYPES: frozenset[str] = frozenset(("organization", "provider_directory_organization"))

GEO_NEAR_MILES = 20.0
GEO_NEAR_BONUS = 0.15
GEO_MID_MILES = 60.0
GEO_FAR_MILES = 150.0
GEO_MID_PENALTY = -0.60
GEO_FAR_PENALTY = -1.05
MOVED_OOS_FALLBACK_PENALTY = -0.95
ANCHOR_CORROBORATION_MIN_PAYERS = 2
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
PECOS_FFS_ADDRESS_SOURCE_BIT = v8_sql.V8_PECOS_SOURCE_BIT

RUST_SCORER_BIN_ENV = "HLTHPRT_ADDRESS_CORROBORATION_BIN"
RUST_SCORER_BIN_NAME = "address_corroboration_score"
DEFAULT_PAYER_CORROBORATION_RUST_ENABLED = True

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
    ("OSCAR_HEALTH", ("oscar health", "oscar insurance", "oscar buckeye", "oscar garden state", "hioscar")),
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
            "health options, inc",
            "health options inc",
        ),
    ),
    ("COMMUNITY_HEALTH_CHOICE", ("community health choice", "communityhealthchoice.org")),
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

_CORPORATE_PARENT_EXCLUSIONS: dict[str, tuple[str, ...]] = {
    "HEALTHPARTNERS": ("primary health partners", "primary-healthpartners", "primaryhealthpartners"),
}

_PLACEHOLDER_HOURS = {"", "00:00", "00:00:00", "00:00:00.000"}
_NON_ALNUM_RE = re.compile(r"[^A-Z0-9]+")
_SCHEME_RE = re.compile(r"^https?://", re.IGNORECASE)
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
# Exact 25-character Unicode White_Space set matching Rust str::trim().
_UNICODE_WS_CHARS = (
    " \t\n\x0b\x0c\r\x85\xa0\u1680"
    "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
    "\u2028\u2029\u202f\u205f\u3000"
)
_UNICODE_WS_SQL = (
    "U&' \\0009\\000A\\000B\\000C\\000D\\0085\\00A0\\1680"
    "\\2000\\2001\\2002\\2003\\2004\\2005\\2006\\2007\\2008\\2009\\200A"
    "\\2028\\2029\\202F\\205F\\3000'"
)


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
        """Bounded, tempered negative log-likelihood ratio for source absence."""
        p_neg = min(self.p, ABSENCE_SENSITIVITY_CAP)
        return min(0.0, ABSENCE_LLR_TEMPER * math.log((1.0 - p_neg) / (1.0 - self.q)))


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
    """CMS Doctors, PECOS FFS, NPPES primary, and anchor-distance inputs for V8 scoring."""

    has_cms_doctors: bool = False
    n_cms_doctors_buildings: int | None = None
    has_pecos_ffs: bool = False
    n_pecos_ffs_buildings: int | None = None
    has_nppes_primary: bool = False
    npi_has_primary_anywhere: bool | None = None
    has_recent_nppes_primary_here: bool = False
    distance_to_anchor_miles: float | None = None
    is_distance_anchor: bool | None = None
    is_moved_out_of_state: bool = False
    is_organization: bool = False
    # CMS Doctors, PECOS FFS, or NPPES primary at this NPI and exact street address key.
    has_exact_office_anchor: bool = False
    # NPPES secondary at this NPI and exact street address key (site-scoped).
    has_exact_secondary_anchor: bool = False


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
    exact_office_payer_count: int = 0
    high_rho_peers_by_channel: Mapping[tuple[str, str], Collection[str]] | None = None
    covered_states_by_channel: Mapping[tuple[str, str], Collection[str]] | None = None
    building_state: str | None = None
    npi_payer_states_by_channel: Mapping[tuple[str, str], Collection[str]] | None = None
    is_mailbox: bool = False
    suite_conflict_dampened: bool = False


@dataclass(frozen=True)
class EndpointDatasetHeader:
    """Resolved current published dataset header for one FHIR endpoint."""

    endpoint_id: str
    published_at: datetime | str
    acquisition_root_run_id: str | None = None
    import_run_id: str | None = None
    dataset_id: str | None = None
    source_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class FhirOverlayExportConfig:
    """Configuration flags for :func:`fhir_overlay_export_sql`."""

    has_dataset_table: bool
    has_source_table: bool = True
    has_overlay_premise_key: bool = True
    affected_group_table: str | None = None
    overlay_table: str = "provider_directory_address_overlay"
    has_overlay_published_at: bool = False
    has_dataset_acquisition_root: bool = False
    has_second_line_column: bool = False
    has_overlay_telehealth_only: bool = False
    named_dataset_headers: tuple[EndpointDatasetHeader, ...] = ()
    ctid_predicate: str | None = None
    precomputed_superseded_sources: tuple[tuple[str, str, Any], ...] | None = None
    has_first_party_operator_column: bool = False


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
    has_overlay_published_at: bool = False
    has_dataset_acquisition_root: bool = False
    has_second_line_column: bool = False
    has_overlay_telehealth_only: bool = False
    named_dataset_headers: tuple[EndpointDatasetHeader, ...] = ()
    ctid_predicate: str | None = None
    precomputed_superseded_sources: tuple[tuple[str, str, Any], ...] | None = None
    has_first_party_operator_column: bool = False


@dataclass(frozen=True)
class MrfCorroborationSqlConfig:
    """Select the marketplace rows and the optional confirmed office aliases."""

    shards: int
    has_registry_tables: bool = True
    has_year_column: bool = True
    affected_group_table: str | None = None
    alias_table: str | None = None
    archive_table: str | None = None
    has_second_line_column: bool = False


@dataclass(frozen=True)
class ShardCorroborationSqlConfig:
    """Configuration flags for :func:`apply_payer_corroboration_shard_sql`."""

    shards: int
    shard: int
    hospital_table: str | None = None
    has_source_stats_table: bool = False
    has_source_stats_v8_columns: bool = False
    has_source_stats_version_column: bool = False
    has_source_stats_pq_columns: bool = True
    has_source_stats_avg_other_column: bool = False
    has_captive_buildings_table: bool = False
    has_global_logit_column: bool = True
    has_building_key_column: bool = True
    has_entity_subtype_column: bool = False
    has_corrob_address_key_column: bool = True
    has_corrob_compat_sig_column: bool = True
    has_corrob_first_party_column: bool = True
    affected_group_table: str | None = None
    alias_table: str | None = None
    has_payer_logits_column: bool = False
    has_second_line_column: bool = False
    has_npi_registry_dates: bool = False
    has_npi_taxonomy_table: bool = False
    has_telehealth_only_column: bool = False
    recent_cutoff_iso: str | None = None
    stale_primary_cutoff_iso: str | None = None
    recent_12m_cutoff_iso: str | None = None
    recent_6m_cutoff_iso: str | None = None
    source_stats_snapshot_json: str | None = None
    captive_buildings_snapshot_json: str | None = None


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


def _sql_safe_text_literal(text_value: str) -> str:
    """Quote a SQL string without raw colons that SQLAlchemy text() could parse as bind params."""
    if ":" not in text_value:
        return _sql_literal(text_value)
    return " || chr(58) || ".join(_sql_literal(segment) for segment in text_value.split(":"))


def _utc_naive_timestamp_iso(published_at: datetime | str) -> str:
    """Normalize a published_at value to UTC-naive microsecond SQL timestamp text."""
    if isinstance(published_at, datetime):
        parsed = published_at
    elif isinstance(published_at, str) and published_at.strip():
        raw_text = published_at.strip()
        if raw_text.endswith(("Z", "z")):
            raw_text = raw_text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(raw_text)
    else:
        raise ValueError(f"invalid dataset published_at: {published_at!r}")
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(UTC).replace(tzinfo=None)
    return parsed.isoformat(sep=" ", timespec="microseconds")


@dataclass(frozen=True)
class _DatasetRelationSpec:
    has_dataset_table: bool
    has_dataset_acquisition_root: bool
    named_dataset_headers: tuple[EndpointDatasetHeader, ...]
    include_run_ids: bool


def _deduplicated_dataset_headers(
    headers: Sequence[EndpointDatasetHeader],
) -> tuple[tuple[EndpointDatasetHeader, str], ...]:
    """Validate and deduplicate named dataset headers by endpoint_id, keeping latest published_at."""
    by_endpoint: dict[str, tuple[EndpointDatasetHeader, str]] = {}
    for header in headers:
        endpoint_id = str(header.endpoint_id or "").strip()
        if not endpoint_id:
            raise ValueError("named dataset header requires non-empty endpoint_id")
        published_iso = _utc_naive_timestamp_iso(header.published_at)
        existing = by_endpoint.get(endpoint_id)
        if existing is None or published_iso >= existing[1]:
            by_endpoint[endpoint_id] = (header, published_iso)
    return tuple(by_endpoint[ep_id] for ep_id in sorted(by_endpoint))


def _nullable_text_sql(text_value: str | None) -> str:
    if text_value is None or not str(text_value).strip():
        return "NULL::text"
    return f"({_sql_safe_text_literal(str(text_value))})::text"


def _named_dataset_values_sql(
    normalized_headers: Sequence[tuple[EndpointDatasetHeader, str]],
    *,
    include_run_ids: bool,
) -> str:
    value_rows: list[str] = []
    for header, published_iso in normalized_headers:
        ep_sql = f"({_sql_safe_text_literal(header.endpoint_id)})::text"
        pub_sql = f"{_sql_literal(published_iso)}::timestamp"
        if include_run_ids:
            root_sql = _nullable_text_sql(header.acquisition_root_run_id)
            imp_sql = _nullable_text_sql(header.import_run_id)
            value_rows.append(f"({ep_sql}, true, {pub_sql}, {root_sql}, {imp_sql})")
        else:
            value_rows.append(f"({ep_sql}, true, {pub_sql})")
    cols = (
        "endpoint_id, is_current, published_at, acquisition_root_run_id, import_run_id"
        if include_run_ids
        else "endpoint_id, is_current, published_at"
    )
    return (
        f"SELECT {cols}\n          FROM (VALUES\n            "
        + ",\n            ".join(value_rows)
        + f"\n          ) AS named({cols})"
    )


def _legacy_dataset_exclusion_sql(
    normalized_headers: Sequence[tuple[EndpointDatasetHeader, str]],
) -> str:
    endpoint_literals = ", ".join(_sql_safe_text_literal(hdr.endpoint_id) for hdr, _ in normalized_headers)
    return f"NOT (legacy.endpoint_id = ANY(ARRAY[{endpoint_literals}]::text[]))"


def _current_datasets_cte_sql(db_schema: str, spec: _DatasetRelationSpec) -> tuple[str, str]:
    """Return ``(materialized_cte_sql, relation_name)`` merging named editions with legacy fallback."""
    if not spec.named_dataset_headers:
        return "", f"{db_schema}.provider_directory_endpoint_dataset"
    normalized = _deduplicated_dataset_headers(spec.named_dataset_headers)
    named_select = _named_dataset_values_sql(normalized, include_run_ids=spec.include_run_ids)
    branches = [named_select]
    if spec.has_dataset_table:
        exclusion = _legacy_dataset_exclusion_sql(normalized)
        run_cols = ""
        if spec.include_run_ids:
            root_col = "legacy.acquisition_root_run_id::text" if spec.has_dataset_acquisition_root else "NULL::text"
            run_cols = f", {root_col} AS acquisition_root_run_id, legacy.import_run_id::text AS import_run_id"
        branches.append(
            f"SELECT legacy.endpoint_id::text AS endpoint_id, true AS is_current, "
            f"legacy.published_at AS published_at{run_cols}\n"
            f"          FROM {db_schema}.provider_directory_endpoint_dataset AS legacy\n"
            f"         WHERE COALESCE(legacy.is_current, false) = true\n"
            f"           AND legacy.published_at IS NOT NULL\n"
            f"           AND {exclusion}"
        )
    union_body = "\n        UNION ALL\n        ".join(branches)
    return f"fhir_cur_ds AS MATERIALIZED (\n        {union_body}\n    )", "fhir_cur_ds"


def _validate_identifier(identifier: str, label: str = "identifier") -> str:
    if not _IDENTIFIER_RE.fullmatch(identifier):
        raise ValueError(f"invalid SQL {label}: {identifier!r}")
    return identifier


def per_npi_payer_credit(n_locs: int) -> float:
    """Return continuous ``1 / sqrt(n_locs)`` per-NPI inverse fan-out weight."""
    return 1.0 / (max(1, int(n_locs)) ** FANOUT_EXP)


def extreme_fanout_multiplier(n_locs: int, *, is_organization: bool = False) -> float:
    """Dampen extreme per-NPI payer roster fan-out (>15 offices, bounded 25/L tail) for individual NPIs."""
    if is_organization or int(n_locs) <= EXTREME_FANOUT_FREE_LOCS:
        return 1.0
    nl = float(n_locs)
    return min((EXTREME_FANOUT_FREE_LOCS / nl) ** EXTREME_FANOUT_EXP, EXTREME_FANOUT_TAIL_CAP_LOCS / nl)


def high_rho_multiplier(co_peer_count: int) -> float:
    """Discount same-channel positive votes co-occurring with high-rho correlated peers."""
    if co_peer_count <= 0:
        return 1.0
    return 1.0 / math.sqrt(1.0 + float(co_peer_count))


def per_npi_payer_credit_sql(count_expr: str) -> str:
    """Return a PostgreSQL expression matching :func:`per_npi_payer_credit`."""
    return f"(1.0::double precision / sqrt(GREATEST(1, ({count_expr}))::double precision))"


def score_from_logit(logit: float) -> int:
    """Convert a V8 log-odds value onto a bounded 0..100 integer score."""
    z = max(-LOGIT_CLAMP, min(LOGIT_CLAMP, float(logit)))
    return max(0, min(100, int(math.floor(100.0 / (1.0 + math.exp(-z)) + 0.5))))


def cap_below_best_office(
    logit: float,
    best_logit: float,
    *,
    exact_anchor: bool = False,
    exact_secondary_anchor: bool = False,
    payer_count: int = 0,
    strongest_vote: float = 0.0,
    exact_office_payer_count: int = 0,
    is_organization: bool = False,
) -> float:
    """Keep a supported second office when it clears the independent evidence threshold."""
    if is_organization or logit >= best_logit - BEST_OFFICE_MARGIN - OFFICE_MARGIN_TOLERANCE:
        return logit
    rem_score = score_from_logit(logit - strongest_vote)
    if exact_anchor and payer_count >= 2 and rem_score >= DEFAULT_STRICT_THRESHOLD:
        return logit
    if (
        exact_secondary_anchor
        and exact_office_payer_count >= SECONDARY_EXACT_ESCAPE_MIN_PAYERS
        and rem_score >= DEFAULT_STRICT_THRESHOLD
    ):
        return logit
    if exact_office_payer_count >= EXACT_OFFICE_ESCAPE_MIN_PAYERS and rem_score >= EXACT_OFFICE_ESCAPE_SCORE_THRESHOLD:
        return logit
    return min(logit, BELOW_DEFAULT_LOGIT)


def compute_loo_logit(
    global_logit: float,
    self_pos_logit: float,
    *,
    becomes_zero_evidence: bool = False,
    complete_debit: bool = False,
    self_role: SelfRoleModifiers | None = None,
    uncapped_raw_logit: float | None = None,
    suite_conflict_triggered: bool = False,
) -> float:
    """Compute exact O(1) leave-one-payer-out logit from persisted global/raw logits."""
    delta = self_role.logit_delta() if self_role is not None else 0.0
    zero_ev = 0.0 if complete_debit else (ZERO_EVIDENCE_PENALTY if becomes_zero_evidence else 0.0)
    if uncapped_raw_logit is not None:
        z = min(float(global_logit), float(uncapped_raw_logit) - float(self_pos_logit) + delta + zero_ev)
    else:
        z = float(global_logit) - float(self_pos_logit) + delta + zero_ev
    if suite_conflict_triggered:
        z = min(z, BELOW_DEFAULT_LOGIT)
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
    stripped = _SCHEME_RE.sub("", (api_base or "").strip(_UNICODE_WS_CHARS).lower())
    return stripped.split("/", 1)[0].split(":", 1)[0].strip(_UNICODE_WS_CHARS)


def normalize_payer_parent_key(
    org_name: str | None,
    api_base: str | None = None,
    registry_group_name: str | None = None,
) -> str:
    """Resolve one payer source/issuer into a canonical corporate-parent grouping key."""
    org_text = (org_name or "").strip(_UNICODE_WS_CHARS)
    api_text = (api_base or "").strip(_UNICODE_WS_CHARS)
    group_text = (registry_group_name or "").strip(_UNICODE_WS_CHARS)
    combined = f"{group_text} {org_text} {api_text}".lower()

    if org_text.upper() == "HAP":
        return "HAP"
    for parent_key, tokens in _CORPORATE_PARENT_RULES:
        exclusions = _CORPORATE_PARENT_EXCLUSIONS.get(parent_key, ())
        if any(token in combined for token in tokens) and not any(excl in combined for excl in exclusions):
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
    org_trim = f"BTRIM(COALESCE(({org_name_expr})::text, ''), {_UNICODE_WS_SQL})"
    api_trim = f"BTRIM(COALESCE(({api_base_expr})::text, ''), {_UNICODE_WS_SQL})"
    group_trim = f"BTRIM(COALESCE(({registry_group_expr})::text, ''), {_UNICODE_WS_SQL})"
    combined = f"LOWER({group_trim} || ' ' || {org_trim} || ' ' || {api_trim})"
    host_expr = f"split_part(split_part(regexp_replace(LOWER({api_trim}), '^https?://', ''), '/', 1), ':', 1)"

    clauses = [f"WHEN UPPER({org_trim}) = 'HAP' THEN 'HAP'"]
    for parent_key, tokens in _CORPORATE_PARENT_RULES:
        predicates = " OR ".join(f"strpos({combined}, {_sql_literal(token)}) > 0" for token in tokens)
        exclusions = _CORPORATE_PARENT_EXCLUSIONS.get(parent_key, ())
        if exclusions:
            excl_guard = " AND ".join(f"strpos({combined}, {_sql_literal(excl)}) = 0" for excl in exclusions)
            clauses.append(f"WHEN ({predicates}) AND ({excl_guard}) THEN {_sql_literal(parent_key)}")
        else:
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


def _should_skip_regional_silence(
    channel: str,
    parent_key: str,
    reliability: SourceReliability,
    options: CorroborationScoreOptions,
) -> bool:
    bldg_state = (options.building_state or "").strip().upper()
    if len(bldg_state) != 2 or not bldg_state.isalpha():
        return False
    if reliability.n_npis < REGIONAL_SILENCE_MIN_NPIS:
        return False
    covered = (options.covered_states_by_channel or {}).get((channel, parent_key))
    if not covered:
        return False
    covered_state_set = {st.strip().upper() for st in covered}
    if bldg_state in covered_state_set:
        return False
    npi_states = (options.npi_payer_states_by_channel or {}).get((channel, parent_key), ())
    return bldg_state not in {st.strip().upper() for st in npi_states}


def _effective_pos_vote(
    channel: str,
    parent_key: str,
    n_locs: int,
    reliability: SourceReliability,
    present_parents: Mapping[str, int],
    *,
    is_organization: bool,
    high_rho_peers: Mapping[tuple[str, str], Collection[str]] | None,
) -> float:
    peers = (high_rho_peers or {}).get((channel, parent_key), ())
    co_peers = sum(1 for peer in peers if peer != parent_key and peer in present_parents)
    return (
        reliability.llr_pos
        * extreme_fanout_multiplier(n_locs, is_organization=is_organization)
        * high_rho_multiplier(co_peers)
    )


def _compute_payer_logit(
    active_fhir_parents: set[str],
    active_mrf_parents: set[str],
    fhir_credit_by_parent: Mapping[str, int],
    mrf_credit_by_parent: Mapping[str, int],
    *,
    fhir_rel_by_parent: Mapping[str, SourceReliability],
    mrf_rel_by_parent: Mapping[str, SourceReliability],
    options: CorroborationScoreOptions | None = None,
    is_organization: bool = False,
) -> tuple[float, float]:
    resolved_options = options or CorroborationScoreOptions()
    total_absence = 0.0
    for channel, active_parents, present_map, rel_map, default_rel in (
        ("f", active_fhir_parents, fhir_credit_by_parent, fhir_rel_by_parent, DEFAULT_FHIR_RELIABILITY),
        ("m", active_mrf_parents, mrf_credit_by_parent, mrf_rel_by_parent, DEFAULT_MRF_RELIABILITY),
    ):
        for parent_key in active_parents:
            if parent_key in present_map:
                continue
            rel = rel_map.get(parent_key, default_rel)
            if not _should_skip_regional_silence(channel, parent_key, rel, resolved_options):
                total_absence += rel.llr_neg

    logit = V5_LOGIT_BIAS + total_absence
    strongest_vote = 0.0
    for channel, present_map, rel_map, default_rel in (
        ("f", fhir_credit_by_parent, fhir_rel_by_parent, DEFAULT_FHIR_RELIABILITY),
        ("m", mrf_credit_by_parent, mrf_rel_by_parent, DEFAULT_MRF_RELIABILITY),
    ):
        for parent_key, n_locs in present_map.items():
            rel = rel_map.get(parent_key, default_rel)
            pos = _effective_pos_vote(
                channel,
                parent_key,
                n_locs,
                rel,
                present_map,
                is_organization=is_organization,
                high_rho_peers=resolved_options.high_rho_peers_by_channel,
            )
            logit += pos
            strongest_vote = max(strongest_vote, pos)
    return logit, strongest_vote


def _compute_anchor_logit(anchor: AnchorEvidence) -> float:
    delta = 0.0
    doc_count = (
        anchor.n_cms_doctors_buildings
        if anchor.n_cms_doctors_buildings is not None
        else (1 if anchor.has_cms_doctors else 0)
    )
    pecos_count = (
        anchor.n_pecos_ffs_buildings if anchor.n_pecos_ffs_buildings is not None else (1 if anchor.has_pecos_ffs else 0)
    )
    if anchor.has_cms_doctors:
        delta += W_CMS_DOCTORS / (max(1, doc_count) ** DOC_FANOUT_EXP)
        if anchor.has_pecos_ffs:
            delta += W_PECOS_FFS_CO_BONUS
    elif anchor.has_pecos_ffs:
        delta += W_PECOS_FFS / (max(1, pecos_count) ** PECOS_FANOUT_EXP)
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

    if not anchor.is_organization:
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
    *,
    is_mailbox: bool = False,
) -> tuple[float, int]:
    clamped = max(-LOGIT_CLAMP, min(LOGIT_CLAMP, raw_logit))
    norm_type = (address_type or "").strip().lower()
    norm_prec = (address_precision or "").strip().lower()
    if norm_type == "mail" or is_mailbox or norm_prec == "unknown":
        return -LOGIT_CLAMP, 0
    score = score_from_logit(clamped)
    if norm_prec == "city_zip":
        score = min(score, 10)
    return clamped, score


def _build_score_result(
    logit: float,
    fhir_credit_by_parent: Mapping[str, int],
    mrf_credit_by_parent: Mapping[str, int],
    options: CorroborationScoreOptions,
) -> CorroborationScoreResult:
    norm_type = (options.address_type or "").strip().lower()
    if norm_type == "mail" or options.is_mailbox:
        return CorroborationScoreResult(
            score=0,
            tier=1,
            global_logit=round(-LOGIT_CLAMP, 5),
            distinct_payer_count=0,
            distinct_fhir_payer_count=0,
            distinct_mrf_only_payer_count=0,
            fhir_payer_credit=0.0,
            mrf_only_payer_credit=0.0,
        )
    global_logit, score = _apply_address_overrides(
        logit, options.address_type, options.address_precision, is_mailbox=options.is_mailbox
    )
    fhir_credit = round(min(9999.99, sum(per_npi_payer_credit(nl) for nl in fhir_credit_by_parent.values())), 2)
    mrf_only_credit = round(min(9999.99, sum(per_npi_payer_credit(nl) for nl in mrf_credit_by_parent.values())), 2)
    tier = confidence_tier_for_score(score)
    assert tier is not None
    return CorroborationScoreResult(
        score=score,
        tier=tier,
        global_logit=round(global_logit, 5),
        distinct_payer_count=len(fhir_credit_by_parent) + len(mrf_credit_by_parent),
        distinct_fhir_payer_count=len(fhir_credit_by_parent),
        distinct_mrf_only_payer_count=len(mrf_credit_by_parent),
        fhir_payer_credit=fhir_credit,
        mrf_only_payer_credit=mrf_only_credit,
    )


def score_address_corroboration(
    *,
    fhir_parent_n_locs: Mapping[str, int],
    mrf_parent_n_locs: Mapping[str, int] | None = None,
    anchor: AnchorEvidence | None = None,
    options: CorroborationScoreOptions | None = None,
) -> CorroborationScoreResult:
    """Compute single-site V9 additive Empirical-Bayes 0..100 score (V10 multi-site lives in ``address_corroboration_v10``)."""
    resolved_anchor = anchor or AnchorEvidence()
    resolved_options = options or CorroborationScoreOptions()
    if (resolved_options.address_type or "").strip().lower() == "mail" or resolved_options.is_mailbox:
        return _build_score_result(-LOGIT_CLAMP, {}, {}, resolved_options)
    mrf_locs_map: Mapping[str, int] = mrf_parent_n_locs if isinstance(mrf_parent_n_locs, Mapping) else {}
    active_fhir, active_mrf, fhir_credits, mrf_credits = _resolve_active_payer_credits(
        fhir_parent_n_locs, mrf_locs_map, resolved_options
    )
    logit, strongest_vote = _compute_payer_logit(
        active_fhir,
        active_mrf,
        fhir_credits,
        mrf_credits,
        fhir_rel_by_parent=resolved_options.fhir_reliability or {},
        mrf_rel_by_parent=resolved_options.mrf_reliability or {},
        options=resolved_options,
        is_organization=resolved_anchor.is_organization,
    )
    logit += _compute_anchor_logit(resolved_anchor)
    has_any_anchor = (
        resolved_anchor.has_cms_doctors or resolved_anchor.has_pecos_ffs or resolved_anchor.has_nppes_primary
    )
    if not fhir_credits and not mrf_credits and not has_any_anchor:
        logit += ZERO_EVIDENCE_PENALTY
    if resolved_options.self_role is not None:
        logit += resolved_options.self_role.logit_delta()
    if resolved_options.npi_best_logit is not None:
        is_street = (resolved_options.address_precision or "").lower() == "street"
        logit = cap_below_best_office(
            max(-LOGIT_CLAMP, min(LOGIT_CLAMP, logit)),
            resolved_options.npi_best_logit,
            exact_anchor=resolved_anchor.has_exact_office_anchor and is_street,
            exact_secondary_anchor=resolved_anchor.has_exact_secondary_anchor and is_street,
            payer_count=len(fhir_credits) + len(mrf_credits),
            strongest_vote=strongest_vote,
            exact_office_payer_count=resolved_options.exact_office_payer_count if is_street else 0,
            is_organization=resolved_anchor.is_organization,
        )
    if resolved_options.suite_conflict_dampened:
        logit = min(logit, BELOW_DEFAULT_LOGIT)
    return _build_score_result(logit, fhir_credits, mrf_credits, resolved_options)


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
    return office_aliases.select_aliases(db_schema, stage_table, config, scope)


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
    has_first_party_operator_column: bool = False,
    dataset_relation: str | None = None,
) -> str:
    """Select active FHIR sources deduplicated to latest published_at per API base."""
    eligible_expr = "COALESCE(src.corroboration_eligible, true)" if has_eligible_column else "true"
    first_party_expr = "COALESCE(src.is_first_party_operator, false)" if has_first_party_operator_column else "false"
    has_effective_datasets = has_dataset_table or dataset_relation is not None
    if has_effective_datasets:
        ds_ref = dataset_relation or f"{db_schema}.provider_directory_endpoint_dataset"
        pub_join = f"""
          LEFT JOIN (
              SELECT endpoint_id, MAX(published_at) AS published_at
                FROM {ds_ref}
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
            COALESCE(NULLIF(BTRIM(src.org_name, {_UNICODE_WS_SQL}), ''), src.source_id) AS org_name,
            COALESCE(NULLIF(BTRIM(src.canonical_api_base, {_UNICODE_WS_SQL}), ''), src.api_base, '') AS api_base,
            {pub_expr} AS published_at,
            {eligible_expr} AS corroboration_eligible,
            {first_party_expr} AS is_first_party_operator,
            LOWER(RTRIM(BTRIM(COALESCE(NULLIF(BTRIM(src.canonical_api_base, {_UNICODE_WS_SQL}), ''), src.api_base, ''), {_UNICODE_WS_SQL}), '/')) AS norm_api
          FROM {db_schema}.provider_directory_source AS src{pub_join}
    ),
    fhir_src_best AS (
        SELECT norm_api, MAX(published_at) AS max_published_at
          FROM fhir_src_ranked
         WHERE norm_api <> '' AND published_at IS NOT NULL AND corroboration_eligible
         GROUP BY norm_api
    )"""


def copy_stage_export_sql(
    db_schema: str,
    stage_table: str,
    *,
    affected_group_table: str | None = None,
    has_entity_subtype_column: bool = False,
    has_second_line_column: bool = False,
    has_npi_registry_dates: bool = False,
    has_telehealth_only_column: bool = False,
    ctid_predicate: str | None = None,
) -> str:
    """SELECT used with PostgreSQL COPY TO STDOUT for the Rust V10 binary ``--stage`` input."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(stage_table, "stage_table")
    entity_npi = "COALESCE(t.npi, t.inferred_npi)"
    aff = _affected_npi_join_sql(db_schema, affected_group_table, "aff", entity_npi)
    second_line_col = "t.second_line" if has_second_line_column else "NULL::text AS second_line"
    subtype_col = "t.entity_subtype" if has_entity_subtype_column else "NULL::text AS entity_subtype"
    type_col = (
        "CASE WHEN COALESCE(t.is_telehealth_only, false) THEN 'mail'::varchar ELSE t.type END AS type"
        if has_telehealth_only_column
        else "t.type"
    )
    npi_join = (
        f"\n      LEFT JOIN {db_schema}.npi AS n ON n.npi = {entity_npi}::bigint" if has_npi_registry_dates else ""
    )
    reg_col = (
        "to_char(GREATEST(n.last_update_date, n.certification_date)::date, 'YYYY-MM-DD') AS registry_activity_date"
        if has_npi_registry_dates
        else "NULL::text AS registry_activity_date"
    )
    ctid_clause = f"\n       AND ({ctid_predicate})" if ctid_predicate else ""
    return f"""
    SELECT
        t.location_key,
        {entity_npi}::bigint AS npi,
        t.first_line,
        {second_line_col},
        COALESCE(NULLIF(t.zip5, ''), t.postal_code) AS postal_code,
        t.premise_key,
        t.address_key,
        {type_col},
        COALESCE(t.address_source_mask, 0) AS address_source_mask,
        to_char(t.date_added::date, 'YYYY-MM-DD') AS date_added,
        NULLIF(UPPER(LEFT(BTRIM(COALESCE(NULLIF(t.state_code, ''), t.state_name, '')), 2)), '') AS state_code,
        t.lat,
        t.long,
        t.address_precision,
        {subtype_col},
        {reg_col}
      FROM {db_schema}.{stage_table} AS t{aff}{npi_join}
     WHERE t.entity_type = 'npi'
       AND {entity_npi} IS NOT NULL{ctid_clause}
    """


def copy_npi_taxonomy_export_sql(
    db_schema: str,
    *,
    affected_group_table: str | None = None,
) -> str:
    """SELECT used with PostgreSQL COPY TO STDOUT for the Rust V13 ``--npi-taxonomy`` input."""
    _validate_identifier(db_schema, "db_schema")
    aff = _affected_npi_join_sql(db_schema, affected_group_table, "aff", "t.npi")
    return f"""
    SELECT
        t.npi::bigint AS npi,
        bool_or(
            BTRIM(COALESCE(t.healthcare_provider_taxonomy_code, '')) LIKE '2084P%'
            OR BTRIM(COALESCE(t.healthcare_provider_taxonomy_code, '')) LIKE '2085%'
        ) AS is_telehealth_spec,
        string_agg(
            DISTINCT UPPER(BTRIM(t.provider_license_number_state_code)),
            ',' ORDER BY UPPER(BTRIM(t.provider_license_number_state_code))
        ) FILTER (
            WHERE UPPER(BTRIM(COALESCE(t.healthcare_provider_primary_taxonomy_switch, ''))) = 'Y'
              AND UPPER(BTRIM(COALESCE(t.provider_license_number_state_code, ''))) ~ '^[A-Z][A-Z]$'
        ) AS pri_lic_states_csv
      FROM {db_schema}.npi_taxonomy AS t{aff}
     WHERE t.npi IS NOT NULL
     GROUP BY t.npi
    HAVING bool_or(
               BTRIM(COALESCE(t.healthcare_provider_taxonomy_code, '')) LIKE '2084P%'
               OR BTRIM(COALESCE(t.healthcare_provider_taxonomy_code, '')) LIKE '2085%'
           )
        OR COUNT(*) FILTER (
               WHERE UPPER(BTRIM(COALESCE(t.healthcare_provider_primary_taxonomy_switch, ''))) = 'Y'
                 AND UPPER(BTRIM(COALESCE(t.provider_license_number_state_code, ''))) ~ '^[A-Z][A-Z]$'
           ) > 0
    """


def copy_fhir_sources_export_sql(
    db_schema: str,
    *,
    has_dataset_table: bool,
    has_eligible_column: bool,
    has_first_party_operator_column: bool = False,
    named_dataset_headers: Sequence[EndpointDatasetHeader] = (),
) -> str:
    """SELECT for ``--fhir-sources`` metadata input to the Rust V14 binary."""
    _validate_identifier(db_schema, "db_schema")
    eligible_expr = "COALESCE(src.corroboration_eligible, true)" if has_eligible_column else "true"
    first_party_expr = "COALESCE(src.is_first_party_operator, false)" if has_first_party_operator_column else "false"
    group_by_flags = (f", {eligible_expr}" if has_eligible_column else "") + (
        f", {first_party_expr}" if has_first_party_operator_column else ""
    )
    headers = tuple(named_dataset_headers)
    if has_dataset_table or headers:
        cte_sql, ds_rel = _current_datasets_cte_sql(
            db_schema,
            _DatasetRelationSpec(
                has_dataset_table=has_dataset_table,
                has_dataset_acquisition_root=False,
                named_dataset_headers=headers,
                include_run_ids=False,
            ),
        )
        cte_prefix = f"\n        WITH {cte_sql}" if cte_sql else ""
        return f"""{cte_prefix}
        SELECT
            src.source_id,
            COALESCE(NULLIF(BTRIM(src.org_name, {_UNICODE_WS_SQL}), ''), ''),
            COALESCE(NULLIF(BTRIM(src.canonical_api_base, {_UNICODE_WS_SQL}), ''), src.api_base, ''),
            COALESCE(to_char(MAX(ds.published_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US'), ''),
            {eligible_expr},
            {first_party_expr}
          FROM {db_schema}.provider_directory_source AS src
          LEFT JOIN {ds_rel} AS ds
            ON ds.endpoint_id = src.endpoint_id
           AND COALESCE(ds.is_current, false) = true
           AND ds.published_at IS NOT NULL
         GROUP BY src.source_id, src.org_name, src.canonical_api_base, src.api_base{group_by_flags}
        """
    return f"""
    SELECT
        src.source_id,
        COALESCE(NULLIF(BTRIM(src.org_name, {_UNICODE_WS_SQL}), ''), ''),
        COALESCE(NULLIF(BTRIM(src.canonical_api_base, {_UNICODE_WS_SQL}), ''), src.api_base, ''),
        '',
        {eligible_expr},
        {first_party_expr}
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


_SQL_SCALAR_TYPE_RE = re.compile(r"^[a-z][a-z0-9_ ]*(?:\([0-9]+\))?$")
_INTEGER_SQL_TYPES = frozenset({"smallint", "int2", "integer", "int", "int4", "bigint", "int8"})


def _validate_sql_scalar_type(sql_type: str) -> str:
    cleaned = str(sql_type or "").strip().lower()
    if not _SQL_SCALAR_TYPE_RE.fullmatch(cleaned):
        raise ValueError(f"invalid SQL scalar type: {sql_type!r}")
    return cleaned


def _superseded_sources_select_sql(
    db_schema: str,
    *,
    overlay_table: str,
    ds_ref: str,
    use_acquisition_root: bool,
) -> str:
    ds_run_expr = (
        "COALESCE(ds.acquisition_root_run_id, ds.import_run_id)" if use_acquisition_root else "ds.import_run_id"
    )
    return f"""
        SELECT DISTINCT
            pds.source_id::text AS source_id,
            {ds_run_expr}::text AS current_run_id,
            ds.published_at AS published_at
          FROM {db_schema}.provider_directory_source AS pds
          JOIN {ds_ref} AS ds
            ON ds.endpoint_id = pds.endpoint_id
         WHERE COALESCE(ds.is_current, false) = true
           AND ds.published_at IS NOT NULL
           AND {ds_run_expr} IS NOT NULL
           AND EXISTS (
                SELECT 1
                  FROM {db_schema}.provider_directory_source AS sib
                  JOIN {db_schema}.{overlay_table} AS cur_ov
                    ON cur_ov.source_id = sib.source_id
                 WHERE sib.endpoint_id = pds.endpoint_id
                   AND cur_ov.last_seen_run_id = {ds_run_expr}
           )"""


def _superseded_sources_not_exists_sql(*, has_overlay_published_at: bool) -> str:
    published_at_guard = (
        "\n               AND (overlay.published_at IS NULL OR overlay.published_at <= ds.published_at)"
        if has_overlay_published_at
        else ""
    )
    return f"""
       AND NOT EXISTS (
            SELECT 1
              FROM superseded_sources AS ds
             WHERE ds.source_id = overlay.source_id
               AND overlay.last_seen_run_id IS DISTINCT FROM ds.current_run_id{published_at_guard}
       )"""


def _precomputed_superseded_sources_cte_sql(entries: Sequence[tuple[str, str, Any]]) -> str:
    value_rows: list[str] = []
    for source_id, current_run_id, published_at in entries:
        src_sql = f"({_sql_safe_text_literal(str(source_id))})::text"
        run_sql = f"({_sql_safe_text_literal(str(current_run_id))})::text"
        pub_sql = f"{_sql_literal(_utc_naive_timestamp_iso(published_at))}::timestamp"
        value_rows.append(f"({src_sql}, {run_sql}, {pub_sql})")
    return (
        "superseded_sources(source_id, current_run_id, published_at) AS MATERIALIZED (\n"
        "        SELECT source_id, current_run_id, published_at\n"
        "          FROM (VALUES\n            "
        + ",\n            ".join(value_rows)
        + "\n          ) AS pre(source_id, current_run_id, published_at)\n    )"
    )


def superseded_sources_query_sql(db_schema: str, config: FhirOverlayExportConfig) -> str | None:
    """Return a standalone query materializing superseded overlay sources once on a coordinator."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(config.overlay_table, "overlay_table")
    if not config.has_source_table or not (config.has_dataset_table or config.named_dataset_headers):
        return None
    cte_sql, ds_rel = _current_datasets_cte_sql(
        db_schema,
        _DatasetRelationSpec(
            has_dataset_table=config.has_dataset_table,
            has_dataset_acquisition_root=config.has_dataset_acquisition_root,
            named_dataset_headers=config.named_dataset_headers,
            include_run_ids=True,
        ),
    )
    cte_prefix = f"WITH {cte_sql}\n" if cte_sql else ""
    body_sql = _superseded_sources_select_sql(
        db_schema,
        overlay_table=config.overlay_table,
        ds_ref=ds_rel,
        use_acquisition_root=config.has_dataset_acquisition_root or bool(cte_sql),
    )
    return f"{cte_prefix}{body_sql}"


def _fhir_superseded_run_filter_sql(
    db_schema: str,
    *,
    has_dataset_table: bool,
    overlay_table: str = "provider_directory_address_overlay",
    has_overlay_published_at: bool = False,
    has_dataset_acquisition_root: bool = False,
    dataset_relation: str | None = None,
) -> str:
    if not (has_dataset_table or dataset_relation is not None):
        return ""
    _validate_identifier(overlay_table, "overlay_table")
    ds_ref = dataset_relation or f"{db_schema}.provider_directory_endpoint_dataset"
    use_acquisition_root = has_dataset_acquisition_root or dataset_relation is not None
    ds_run_expr = (
        "COALESCE(ds.acquisition_root_run_id, ds.import_run_id)" if use_acquisition_root else "ds.import_run_id"
    )
    published_at_guard = (
        "\n               AND (overlay.published_at IS NULL OR overlay.published_at <= ds.published_at)"
        if has_overlay_published_at
        else ""
    )
    return f"""
       AND NOT EXISTS (
            SELECT 1
              FROM {db_schema}.provider_directory_source AS pds
              JOIN {ds_ref} AS ds
                ON ds.endpoint_id = pds.endpoint_id
             WHERE pds.source_id = overlay.source_id
               AND COALESCE(ds.is_current, false) = true
               AND ds.published_at IS NOT NULL
               AND {ds_run_expr} IS NOT NULL
               AND overlay.last_seen_run_id IS DISTINCT FROM {ds_run_expr}{published_at_guard}
               AND EXISTS (
                    SELECT 1
                      FROM {db_schema}.provider_directory_source AS sib
                      JOIN {db_schema}.{overlay_table} AS cur_ov
                        ON cur_ov.source_id = sib.source_id
                     WHERE sib.endpoint_id = pds.endpoint_id
                       AND cur_ov.last_seen_run_id = {ds_run_expr}
               )
       )"""


def mrf_max_year_skip_scan_sql(db_schema: str) -> str:
    """Return a backwards B-tree skip-scan computing global latest year per issuer_id."""
    _validate_identifier(db_schema, "db_schema")
    return f"""
    WITH RECURSIVE issuer_max_year(issuer_id, max_year) AS (
        (SELECT issuer_id, year AS max_year
           FROM {db_schema}.mrf_address_evidence
          WHERE issuer_id IS NOT NULL
            AND year IS NOT NULL
          ORDER BY issuer_id DESC, year DESC
          LIMIT 1)
        UNION ALL
        SELECT next_row.issuer_id, next_row.max_year
          FROM issuer_max_year AS prev
          CROSS JOIN LATERAL (
              SELECT m.issuer_id, m.year AS max_year
                FROM {db_schema}.mrf_address_evidence AS m
               WHERE m.issuer_id < prev.issuer_id
                 AND m.year IS NOT NULL
               ORDER BY m.issuer_id DESC, m.year DESC
               LIMIT 1
          ) AS next_row
    )
    SELECT issuer_id, max_year FROM issuer_max_year
    """


def mrf_issuer_max_year_grouped_sql(db_schema: str) -> str:
    """Return the fallback GROUP BY query computing global latest year per issuer_id."""
    _validate_identifier(db_schema, "db_schema")
    return f"""
    SELECT issuer_id, MAX(year) AS max_year
      FROM {db_schema}.mrf_address_evidence
     WHERE issuer_id IS NOT NULL
       AND year IS NOT NULL
     GROUP BY issuer_id
    """


def _precomputed_issuer_max_year_cte_sql(
    entries: Sequence[tuple[Any, int]],
    issuer_id_sql_type: str,
) -> str:
    safe_type = _validate_sql_scalar_type(issuer_id_sql_type)
    if not entries:
        return f"issuer_max_year AS (SELECT NULL::{safe_type} AS issuer_id, NULL::integer AS max_year WHERE FALSE)"
    is_int_type = safe_type in _INTEGER_SQL_TYPES
    value_rows: list[str] = []
    for issuer_id, max_year in entries:
        id_sql = (
            f"{int(issuer_id)}::{safe_type}"
            if is_int_type
            else f"({_sql_safe_text_literal(str(issuer_id))})::{safe_type}"
        )
        value_rows.append(f"({id_sql}, {int(max_year)}::integer)")
    return (
        "issuer_max_year(issuer_id, max_year) AS MATERIALIZED (\n"
        "        SELECT issuer_id, max_year\n"
        "          FROM (VALUES\n            "
        + ",\n            ".join(value_rows)
        + "\n          ) AS pre(issuer_id, max_year)\n    )"
    )


def _mrf_year_clauses_sql(
    db_schema: str,
    *,
    has_year_column: bool,
    precomputed_issuer_max_years: Sequence[tuple[Any, int]] | None = None,
    issuer_id_sql_type: str = "integer",
) -> tuple[str, str, str]:
    if not has_year_column:
        return "", "", ""
    if precomputed_issuer_max_years is not None:
        year_cte = _precomputed_issuer_max_year_cte_sql(precomputed_issuer_max_years, issuer_id_sql_type)
    else:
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


def fhir_overlay_export_sql(db_schema: str, config: FhirOverlayExportConfig) -> str:
    """SELECT for ``--fhir`` streaming input to the Rust scorer, merging named editions."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(config.overlay_table, "overlay_table")
    aff = _affected_npi_join_sql(db_schema, config.affected_group_table, "aff", "overlay.npi")
    second_line_col = "overlay.second_line" if config.has_second_line_column else "NULL::text AS second_line"
    pk_expr = "overlay.premise_key" if config.has_overlay_premise_key else "NULL::uuid"
    cte_parts: list[str] = []
    superseded = ""
    if config.precomputed_superseded_sources is not None:
        if config.precomputed_superseded_sources:
            cte_parts.append(_precomputed_superseded_sources_cte_sql(config.precomputed_superseded_sources))
            superseded = _superseded_sources_not_exists_sql(has_overlay_published_at=config.has_overlay_published_at)
    elif config.has_source_table and (config.has_dataset_table or config.named_dataset_headers):
        cte_sql, ds_rel = _current_datasets_cte_sql(
            db_schema,
            _DatasetRelationSpec(
                has_dataset_table=config.has_dataset_table,
                has_dataset_acquisition_root=config.has_dataset_acquisition_root,
                named_dataset_headers=config.named_dataset_headers,
                include_run_ids=True,
            ),
        )
        if cte_sql:
            cte_parts.append(cte_sql)
        sup_select = _superseded_sources_select_sql(
            db_schema,
            overlay_table=config.overlay_table,
            ds_ref=ds_rel,
            use_acquisition_root=config.has_dataset_acquisition_root or bool(cte_sql),
        )
        cte_parts.append(f"superseded_sources AS MATERIALIZED ({sup_select}\n    )")
        superseded = _superseded_sources_not_exists_sql(has_overlay_published_at=config.has_overlay_published_at)
    cte_prefix = ("\n    WITH " + ",\n    ".join(cte_parts)) if cte_parts else ""
    ctid_clause = f"\n       AND ({config.ctid_predicate})" if config.ctid_predicate else ""
    telehealth_clause = (
        "\n       AND NOT COALESCE(overlay.is_telehealth_only, false)" if config.has_overlay_telehealth_only else ""
    )
    return f"""{cte_prefix}
    SELECT
        overlay.npi::bigint,
        overlay.first_line,
        {second_line_col},
        overlay.postal_code,
        {pk_expr},
        overlay.address_key,
        overlay.source_id
      FROM {db_schema}.{config.overlay_table} AS overlay{aff}
     WHERE overlay.npi IS NOT NULL{telehealth_clause}{ctid_clause}{superseded}
    """


def copy_fhir_overlay_export_sql(
    db_schema: str,
    *,
    has_dataset_table: bool,
    has_overlay_premise_key: bool = True,
    affected_group_table: str | None = None,
    overlay_table: str = "provider_directory_address_overlay",
    has_overlay_published_at: bool = False,
    has_dataset_acquisition_root: bool = False,
    has_second_line_column: bool = False,
) -> str:
    """SELECT for ``--fhir`` streaming input to the Rust V9 binary."""
    return fhir_overlay_export_sql(
        db_schema,
        FhirOverlayExportConfig(
            has_dataset_table=has_dataset_table,
            has_overlay_premise_key=has_overlay_premise_key,
            affected_group_table=affected_group_table,
            overlay_table=overlay_table,
            has_overlay_published_at=has_overlay_published_at,
            has_dataset_acquisition_root=has_dataset_acquisition_root,
            has_second_line_column=has_second_line_column,
        ),
    )


def copy_mrf_evidence_export_sql(
    db_schema: str,
    *,
    has_year_column: bool = True,
    affected_group_table: str | None = None,
    archive_table: str | None = None,
    has_second_line_column: bool = False,
    ctid_predicate: str | None = None,
    precomputed_issuer_max_years: Sequence[tuple[Any, int]] | None = None,
    issuer_id_sql_type: str = "integer",
) -> str:
    """SELECT for ``--mrf`` streaming input to the Rust V10 binary (latest active year per issuer)."""
    _validate_identifier(db_schema, "db_schema")
    aff = _affected_npi_join_sql(db_schema, affected_group_table, "aff", "m.npi")
    second_line_col = "m.second_line" if has_second_line_column else "NULL::text AS second_line"
    year_cte_body, year_join, year_pred = _mrf_year_clauses_sql(
        db_schema,
        has_year_column=has_year_column,
        precomputed_issuer_max_years=precomputed_issuer_max_years,
        issuer_id_sql_type=issuer_id_sql_type,
    )
    year_cte = f"\n    WITH {year_cte_body.lstrip()}" if year_cte_body else ""
    if archive_table:
        _validate_identifier(archive_table, "archive_table")
        archive_join = (
            f"\n      LEFT JOIN {db_schema}.{archive_table} AS arch"
            " ON arch.address_key = m.address_key"
            " AND arch.premise_key IS NOT NULL"
            " AND arch.premise_key <> arch.address_key"
        )
        premise_col = ",\n        arch.premise_key"
    else:
        archive_join = ""
        premise_col = ""
    ctid_clause = f"\n       AND ({ctid_predicate})" if ctid_predicate else ""
    return f"""{year_cte}
    SELECT
        m.npi::bigint,
        m.first_line,
        {second_line_col},
        m.postal_code,
        m.address_key,
        m.issuer_id,
        m.issuer_name,
        m.source_url{premise_col}
      FROM {db_schema}.mrf_address_evidence AS m{aff}
      {year_join}{archive_join}
     WHERE m.npi IS NOT NULL
       AND COALESCE(LOWER(m.type), '') <> 'mail'{ctid_clause}{year_pred}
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
        building_key varchar(128),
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
    """Create the sharded work table holding distinct payer-building-office pairs."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(corrob_table, "corrob_table")
    storage_mode = "UNLOGGED " if unlogged else ""
    return f"""
    CREATE {storage_mode}TABLE {db_schema}.{corrob_table} (
        shard int NOT NULL,
        npi bigint NOT NULL,
        building_key varchar(128) NOT NULL,
        compat_sig varchar(128) NOT NULL DEFAULT '',
        channel char(1) NOT NULL CHECK (channel IN ('f', 'm')),
        parent_key varchar(128) NOT NULL,
        address_key uuid,
        is_first_party_operator boolean NOT NULL DEFAULT false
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
    address_key_expr: str = "NULL::uuid"
    second_line_expr: str | None = None
    first_party_expr: str = "false"


def _fhir_source_clauses_sql(
    db_schema: str,
    *,
    has_source_table: bool,
    has_dataset_table: bool,
    has_eligible_column: bool,
    has_first_party_operator_column: bool = False,
    dataset_cte_sql: str = "",
    dataset_relation: str | None = None,
) -> tuple[str, str, str, tuple[str, str, str]]:
    if not has_source_table:
        return "", "", "", ("overlay.source_id", "''", "NULL::text")
    active_cte = _active_fhir_sources_cte_sql(
        db_schema,
        has_dataset_table=has_dataset_table,
        has_eligible_column=has_eligible_column,
        has_first_party_operator_column=has_first_party_operator_column,
        dataset_relation=dataset_relation,
    )
    src_cte = f"WITH {dataset_cte_sql},\n{active_cte}" if dataset_cte_sql else f"WITH {active_cte}"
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
        f"COALESCE(NULLIF(BTRIM(src.org_name, {_UNICODE_WS_SQL}), ''), overlay.source_id)",
        "COALESCE(src.api_base, '')",
        "NULL::text",
    )
    return src_cte, source_join, stale_endpoint_filter, parent_fields


def _fhir_dataset_spec(config: FhirCorroborationSqlConfig) -> _DatasetRelationSpec:
    """Build dataset relation spec for FHIR corroboration observations."""
    return _DatasetRelationSpec(
        has_dataset_table=config.has_dataset_table,
        has_dataset_acquisition_root=config.has_dataset_acquisition_root,
        named_dataset_headers=config.named_dataset_headers,
        include_run_ids=True,
    )


def fhir_observations(db_schema: str, config: FhirCorroborationSqlConfig) -> PayerObservations:
    """Keep endpoint, run and provider selection in the source database."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(config.overlay_table, "overlay_table")
    dataset_cte_sql, dataset_rel = (
        _current_datasets_cte_sql(db_schema, _fhir_dataset_spec(config)) if config.has_source_table else ("", "")
    )
    resolved_ds_rel = dataset_rel if dataset_cte_sql else None
    src_cte, source_join, stale_endpoint_filter, parent_fields = _fhir_source_clauses_sql(
        db_schema,
        has_source_table=config.has_source_table,
        has_dataset_table=config.has_dataset_table,
        has_eligible_column=config.has_eligible_column,
        has_first_party_operator_column=config.has_first_party_operator_column,
        dataset_cte_sql=dataset_cte_sql,
        dataset_relation=resolved_ds_rel,
    )
    superseded_run_filter = (
        _fhir_superseded_run_filter_sql(
            db_schema,
            has_dataset_table=config.has_dataset_table,
            overlay_table=config.overlay_table,
            has_overlay_published_at=config.has_overlay_published_at,
            has_dataset_acquisition_root=config.has_dataset_acquisition_root,
            dataset_relation=resolved_ds_rel,
        )
        if config.has_source_table
        else ""
    )
    affected_join = _affected_npi_join_sql(db_schema, config.affected_group_table, "aff", "overlay.npi")
    fallback_uuid = (
        "COALESCE(overlay.premise_key, overlay.address_key)"
        if config.has_overlay_premise_key
        else "overlay.address_key"
    )
    has_fp_col = config.has_source_table and config.has_first_party_operator_column
    telehealth_filter = (
        "\n       AND NOT COALESCE(overlay.is_telehealth_only, false)" if config.has_overlay_telehealth_only else ""
    )
    return PayerObservations(
        "f",
        "overlay",
        src_cte,
        f"{db_schema}.{config.overlay_table} AS overlay {affected_join} {source_join}",
        stale_endpoint_filter + superseded_run_filter + telehealth_filter,
        fallback_uuid,
        parent_fields,
        address_key_expr="overlay.address_key",
        second_line_expr="overlay.second_line" if config.has_second_line_column else None,
        first_party_expr="COALESCE(src.is_first_party_operator, false)" if has_fp_col else "false",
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
    """Seed distinct ``(npi, building_key, 'm', parent_key, address_key)`` rows using source_url & registry."""
    _validate_identifier(archive_table, "archive_table")
    config = MrfCorroborationSqlConfig(
        shards,
        has_registry_tables,
        has_year_column,
        affected_group_table,
        archive_table=archive_table if has_archive_table else None,
    )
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
    if config.archive_table:
        _validate_identifier(config.archive_table, "archive_table")
        archive_join = (
            f" LEFT JOIN {db_schema}.{config.archive_table} AS arch"
            " ON arch.address_key = m.address_key"
            " AND arch.premise_key IS NOT NULL"
            " AND arch.premise_key <> arch.address_key"
        )
        fallback = "COALESCE(arch.premise_key, m.address_key)"
    else:
        archive_join = ""
        fallback = "m.address_key"
    return PayerObservations(
        "m",
        "m",
        cte_sql,
        f"{db_schema}.mrf_address_evidence AS m {affected_join} {issuer_join} {year_join}{archive_join}",
        f" AND COALESCE(LOWER(m.type), '') <> 'mail'{year_clause}",
        fallback,
        (org_expr, "COALESCE(m.source_url, '')", group_expr),
        address_key_expr="m.address_key",
        second_line_expr="m.second_line" if config.has_second_line_column else None,
    )


def _live_observation_parts(db_schema: str, observation_source) -> tuple[str, str, str, str, str, str, str, str]:
    second_line_expr = getattr(observation_source, "second_line_expr", None)
    bldg_joins: list[str] = []
    building, compat = building_key_and_compat_sql(
        f"{observation_source.alias}.first_line",
        f"{observation_source.alias}.postal_code",
        observation_source.fallback,
        second_line_expr=second_line_expr,
        lateral_joins=bldg_joins,
        alias_prefix="paybk",
    )
    mailbox_guard = v9.payer_not_mailbox_sql(
        db_schema, f"{observation_source.alias}.first_line", second_line_expr or "NULL::text"
    )
    relations = (
        f"{observation_source.relations} {' '.join(bldg_joins)} "
        f"CROSS JOIN LATERAL (SELECT {building} AS building_key, {compat} AS compat_sig) AS computed"
    )
    return (
        observation_source.ctes,
        f"{observation_source.filters} AND {mailbox_guard}",
        relations,
        f"{observation_source.alias}.npi",
        payer_parent_key_sql(*observation_source.parent_fields),
        f"({observation_source.address_key_expr})::uuid",
        "computed.compat_sig",
        f"COALESCE(({getattr(observation_source, 'first_party_expr', 'false')})::boolean, false)",
    )


def insert_payer_observations_sql(
    db_schema,
    corrob_table,
    config,
    observation_source,
    *,
    prepared=None,
    has_prepared_address_key: bool = False,
    has_prepared_compat_sig: bool = False,
    has_prepared_first_party: bool = False,
):
    """Apply the same clinician-scoped aliases and global deduplication to both paths."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(corrob_table, "corrob_table")
    if prepared:
        _validate_identifier(prepared)
        ctes, filters, relations = "", "", f"pg_temp.{prepared} AS computed"
        npi, parent = "computed.npi", "computed.parent_key"
        addr_key = "computed.address_key" if has_prepared_address_key else "NULL::uuid"
        raw_compat = "computed.compat_sig" if has_prepared_compat_sig else "''::varchar(128)"
        first_party = "COALESCE(computed.is_first_party_operator, false)" if has_prepared_first_party else "false"
    else:
        ctes, filters, relations, npi, parent, addr_key, raw_compat, first_party = _live_observation_parts(
            db_schema, observation_source
        )
    alias_join, resolved_building_key = _alias_lookup_sql(db_schema, config.alias_table, npi)
    resolved_compat = alias_compat_sig_sql(raw_compat, "computed.building_key", resolved_building_key)
    return f"""{ctes}
    INSERT INTO {db_schema}.{corrob_table} (
        shard, npi, building_key, compat_sig, channel, parent_key, address_key, is_first_party_operator
    )
    SELECT DISTINCT {_shard_expr(npi, config.shards)} AS shard, {npi}::bigint AS npi,
           {resolved_building_key} AS building_key, {resolved_compat} AS compat_sig,
           '{observation_source.channel}'::char(1) AS channel,
           {parent} AS parent_key, {addr_key} AS address_key, {first_party} AS is_first_party_operator
      FROM {relations}
      {alias_join}
     WHERE {npi} IS NOT NULL AND computed.building_key IS NOT NULL{filters};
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
    """Create the work table holding distinct hospital facility building keys and signatures."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(hospital_table, "hospital_table")
    storage_mode = "UNLOGGED " if unlogged else ""
    return f"""
    CREATE {storage_mode}TABLE {db_schema}.{hospital_table} (
        building_key varchar(128) NOT NULL,
        compat_sig varchar(128) NOT NULL DEFAULT '',
        PRIMARY KEY (building_key, compat_sig)
    );
    """


def load_hospital_buildings_table_sql(
    db_schema: str,
    hospital_table: str,
    *,
    has_archive_table: bool = False,
    archive_table: str = "address_archive_v2",
    has_second_line_column: bool = False,
) -> str:
    """Populate distinct normalized building keys and site signatures for enrolled hospitals."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(hospital_table, "hospital_table")
    _validate_identifier(archive_table, "archive_table")
    del has_archive_table
    bldg_joins: list[str] = []
    bldg_expr, compat_expr = building_key_and_compat_sql(
        "h.address_line_1",
        "h.zip_code",
        "NULL::text",
        second_line_expr="h.address_line_2" if has_second_line_column else "NULL::text",
        lateral_joins=bldg_joins,
        alias_prefix="hospbk",
    )
    joins_sql = "\n      ".join(bldg_joins)
    return f"""
    INSERT INTO {db_schema}.{hospital_table} (building_key, compat_sig)
    SELECT DISTINCT computed.building_key, computed.compat_sig
      FROM {db_schema}.provider_enrollment_hospital AS h
      {joins_sql}
      CROSS JOIN LATERAL (SELECT {bldg_expr} AS building_key, {compat_expr} AS compat_sig) AS computed
     WHERE NULLIF(BTRIM(COALESCE(h.address_line_1, '')), '') IS NOT NULL
       AND computed.building_key IS NOT NULL
    ON CONFLICT (building_key, compat_sig) DO NOTHING;
    """


def _v8_score_constants(
    *,
    recent_cutoff_iso: str | None = None,
    stale_primary_cutoff_iso: str | None = None,
    recent_12m_cutoff_iso: str | None = None,
    recent_6m_cutoff_iso: str | None = None,
) -> v8_sql.V8ScoreConstants:
    return v8_sql.V8ScoreConstants(
        bias=V5_LOGIT_BIAS,
        best_margin=BEST_OFFICE_MARGIN,
        below_default_logit=BELOW_DEFAULT_LOGIT,
        strict_threshold=DEFAULT_STRICT_THRESHOLD,
        logit_clamp=LOGIT_CLAMP,
        w_doc=W_CMS_DOCTORS,
        w_doc_abs=W_CMS_DOCTORS_ABSENT,
        doc_exp=DOC_FANOUT_EXP,
        w_pri=W_NPPES_PRIMARY,
        w_pri_abs=W_NPPES_PRIMARY_ABSENT,
        w_rec=W_RECENT_PRIMARY_HERE,
        zero_ev=ZERO_EVIDENCE_PENALTY,
        default_f_pos=quantize_f32_for_storage(DEFAULT_FHIR_RELIABILITY.llr_pos),
        default_f_neg=quantize_f32_for_storage(DEFAULT_FHIR_RELIABILITY.llr_neg),
        default_m_pos=quantize_f32_for_storage(DEFAULT_MRF_RELIABILITY.llr_pos),
        default_m_neg=quantize_f32_for_storage(DEFAULT_MRF_RELIABILITY.llr_neg),
        nppes_bit=NPPES_SOURCE_BIT,
        cms_bit=CMS_DOCTORS_SOURCE_BIT,
        recent_months=RECENT_PRIMARY_LOOKBACK_MONTHS,
        scoring_version=SCORING_VERSION,
        recent_cutoff_iso=recent_cutoff_iso,
        stale_primary_cutoff_iso=stale_primary_cutoff_iso,
        recent_12m_cutoff_iso=recent_12m_cutoff_iso,
        recent_6m_cutoff_iso=recent_6m_cutoff_iso,
        default_f_p=quantize_f32_for_storage(DEFAULT_FHIR_RELIABILITY.p),
        default_f_q=quantize_f32_for_storage(DEFAULT_FHIR_RELIABILITY.q),
        default_m_p=quantize_f32_for_storage(DEFAULT_MRF_RELIABILITY.p),
        default_m_q=quantize_f32_for_storage(DEFAULT_MRF_RELIABILITY.q),
    )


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
        f"WHEN sb.min_dist_mi <= {GEO_NEAR_MILES:.1f} THEN {GEO_NEAR_BONUS:.2f}::double precision "
        f"WHEN sb.min_dist_mi <= {GEO_MID_MILES:.1f} THEN 0.0::double precision "
        f"WHEN sb.min_dist_mi <= {GEO_FAR_MILES:.1f} THEN ({GEO_MID_PENALTY:.2f})::double precision "
        f"ELSE ({GEO_FAR_PENALTY:.2f})::double precision END"
    )
    return haversine_sql, geo_logit_sql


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


def _shard_hospital_sites_sql(db_schema: str, config: ShardCorroborationSqlConfig) -> tuple[str, str, str]:
    if config.hospital_table:
        _validate_identifier(config.hospital_table, "hospital_table")
    if config.alias_table:
        _validate_identifier(config.alias_table, "alias_table")
    return v9.hospital_sites_cte_sql(db_schema, config.hospital_table, config.alias_table)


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


def _shard_stage_rows_cte_sql(db_schema: str, stage_table: str, config: ShardCorroborationSqlConfig) -> str:
    entity_npi = "COALESCE(t.npi, t.inferred_npi)"
    affected_filter = _shard_affected_filter_sql(db_schema, config.affected_group_table, entity_npi)
    shard_pred = f"{_shard_expr(entity_npi, config.shards)} = {int(config.shard)}{affected_filter}"
    alias_clause = _alias_lookup_sql(db_schema, config.alias_table, entity_npi)
    return v8_sql.stage_rows_cte_sql(
        db_schema,
        stage_table,
        shard_pred,
        alias_clause,
        has_entity_subtype_column=config.has_entity_subtype_column,
        has_second_line_column=config.has_second_line_column,
        has_telehealth_only_column=config.has_telehealth_only_column,
    )


def _shard_office_ctes_sql() -> str:
    return v8_sql.office_observations_ctes_sql(_v8_score_constants())


def _shard_anchor_ctes_sql(haversine_sql: str) -> str:
    return v8_sql.anchor_distance_ctes_sql(haversine_sql)


def _pinned_source_stats_cte_sql(snapshot_json: str | None) -> str:
    """Embed one validated MVCC calibration snapshot so concurrent publishes cannot drift shards."""
    if snapshot_json is None:
        return ""
    literal = _sql_literal(snapshot_json)
    return f"""
    pinned_source_stats AS MATERIALIZED (
        SELECT s.channel, s.parent_key, COALESCE(s.n_npis, 0)::bigint AS n_npis,
               s.llr_pos, s.llr_neg, s.sensitivity_p, s.false_positive_q,
               s.scoring_version, s.canonical_parent_key,
               s.covered_states::varchar(2)[] AS covered_states,
               s.high_rho_peers,
               s.source_avg_other_families
          FROM jsonb_to_recordset({literal}::jsonb) AS s(
              channel char(1), parent_key varchar(128), n_npis bigint,
              llr_pos real, llr_neg real, sensitivity_p real, false_positive_q real,
              scoring_version smallint, canonical_parent_key varchar(128),
              covered_states text, high_rho_peers jsonb, source_avg_other_families real
          )
    ),"""


def _v14_captive_anchor_ctes_sql(
    db_schema: str, config: ShardCorroborationSqlConfig, consts: v8_sql.V8ScoreConstants, haversine_sql: str
) -> tuple[str, ...]:
    return (
        v14.v14_captivity_ctes_sql(),
        v14.v14_anchor_ctes_sql(
            db_schema,
            consts,
            haversine_sql,
            has_npi_registry_dates=config.has_npi_registry_dates,
            has_npi_taxonomy_table=config.has_npi_taxonomy_table,
        ),
    )


def _shard_scoring_ctes_sql(
    db_schema: str,
    corrob_table: str,
    config: ShardCorroborationSqlConfig,
    consts: v8_sql.V8ScoreConstants,
    stats_by_key: Mapping[str, str],
) -> tuple[str, ...]:
    """Build the V14 corroboration, site-splitting, weighting, revocation, captivity, and conflict CTE chain."""
    has_v8_cols = bool(config.has_source_stats_table and config.has_source_stats_v8_columns)
    has_version_col = bool(config.has_source_stats_table and config.has_source_stats_version_column)
    stats_rel = "pinned_source_stats" if config.source_stats_snapshot_json is not None else None
    credit_expr = per_npi_payer_credit_sql("n_locs")
    haversine_sql, _ = _shard_geo_logit_sql()
    canon_opts = v8_sql.CorrobCanonicalOptions(
        has_v8_stats_columns=has_v8_cols,
        has_corrob_address_key=config.has_corrob_address_key_column,
        has_corrob_compat_sig=config.has_corrob_compat_sig_column,
        has_corrob_first_party=config.has_corrob_first_party_column,
        stats_scoring_version=consts.scoring_version if has_version_col else None,
        source_stats_relation=stats_rel,
    )
    return (
        _pinned_source_stats_cte_sql(config.source_stats_snapshot_json),
        v14.pinned_captive_buildings_cte_sql(
            db_schema,
            has_captive_table=config.has_captive_buildings_table,
            captive_snapshot_json=config.captive_buildings_snapshot_json,
            scoring_version=consts.scoring_version,
        ),
        v8_sql.corrob_canonical_raw_cte_sql(db_schema, corrob_table, int(config.shard), canon_opts),
        v9.site_resolution_ctes_sql(),
        v8_sql.stage_buildings_raw_ctes_sql(consts),
        v8_sql.fhir_weighting_ctes_sql(
            db_schema,
            stats_by_key,
            credit_expr,
            has_v8_stats_columns=has_v8_cols,
            has_version_column=has_version_col,
            scoring_version=consts.scoring_version,
            source_stats_relation=stats_rel,
        ),
        v8_sql.mrf_weighting_ctes_sql(stats_by_key, credit_expr),
        v11.active_and_stage_payer_ctes_sql(),
        v11.revocation_and_anchors_ctes_sql(
            db_schema,
            consts,
            haversine_sql,
            has_npi_registry_dates=config.has_npi_registry_dates,
            has_npi_taxonomy_table=config.has_npi_taxonomy_table,
            stale_cutoff_iso=consts.stale_primary_cutoff_iso,
        ),
        v9.suite_conflict_ctes_sql(),
        *_v14_captive_anchor_ctes_sql(db_schema, config, consts, haversine_sql),
    )


def _build_shard_stats_by_key(
    db_schema: str,
    config: ShardCorroborationSqlConfig,
    consts: v8_sql.V8ScoreConstants,
) -> dict[str, str]:
    """Build source-stats join expressions using either pinned snapshot CTE or live stats table."""
    has_v8_cols = bool(config.has_source_stats_table and config.has_source_stats_v8_columns)
    has_version_col = bool(config.has_source_stats_table and config.has_source_stats_version_column)
    stats_rel = "pinned_source_stats" if config.source_stats_snapshot_json is not None else None
    has_avg_other = (config.source_stats_snapshot_json is not None) or config.has_source_stats_avg_other_column
    return v8_sql.source_stats_v8_sql(
        db_schema,
        consts,
        has_source_stats_table=config.has_source_stats_table,
        has_v8_columns=has_v8_cols,
        has_version_column=has_version_col,
        has_pq_columns=config.has_source_stats_pq_columns,
        has_avg_other_column=has_avg_other,
        source_stats_relation=stats_rel,
    )


def apply_payer_corroboration_shard_sql(
    db_schema: str,
    stage_table: str,
    corrob_table: str,
    *,
    config: ShardCorroborationSqlConfig,
) -> str:
    """Pure-SQL V11 scorer: score one NPI hash shard with Two-Level GLS, revocation, and monotonic LOO."""
    _validate_identifier(db_schema, "db_schema")
    _validate_identifier(stage_table, "stage_table")
    _validate_identifier(corrob_table, "corrob_table")
    v10.validate_iso_date_literal(config.recent_cutoff_iso, "recent_cutoff_iso")
    v10.validate_iso_date_literal(config.stale_primary_cutoff_iso, "stale_primary_cutoff_iso")
    v10.validate_iso_date_literal(config.recent_12m_cutoff_iso, "recent_12m_cutoff_iso")
    v10.validate_iso_date_literal(config.recent_6m_cutoff_iso, "recent_6m_cutoff_iso")
    consts = _v8_score_constants(
        recent_cutoff_iso=config.recent_cutoff_iso,
        stale_primary_cutoff_iso=config.stale_primary_cutoff_iso,
        recent_12m_cutoff_iso=config.recent_12m_cutoff_iso,
        recent_6m_cutoff_iso=config.recent_6m_cutoff_iso,
    )
    stats_by_key = _build_shard_stats_by_key(db_schema, config, consts)
    _, geo_logit_sql = _shard_geo_logit_sql()
    entity_npi = "COALESCE(t.npi, t.inferred_npi)"
    shard_pred = (
        f"{_shard_expr(entity_npi, config.shards)} = {int(config.shard)}"
        f"{_shard_affected_filter_sql(db_schema, config.affected_group_table, entity_npi)}"
    )
    hospital_cte_sql, hospital_join_sql, hospital_expr_sql = _shard_hospital_sites_sql(db_schema, config)
    sections = (
        v8_sql.stage_rows_cte_sql(
            db_schema,
            stage_table,
            shard_pred,
            _alias_lookup_sql(db_schema, config.alias_table, entity_npi),
            has_entity_subtype_column=config.has_entity_subtype_column,
            has_second_line_column=config.has_second_line_column,
            has_telehealth_only_column=config.has_telehealth_only_column,
        ),
        *_shard_scoring_ctes_sql(db_schema, corrob_table, config, consts, stats_by_key),
        v11.gls_scoring_and_loo_ctes_sql(geo_logit_sql, consts),
        v14.v14_gls_loo_sql(consts),
        v14.office_v14_merged_ctes_sql(
            consts,
            hospital_exists_expr=hospital_expr_sql,
            hospital_cte_sql=hospital_cte_sql,
            hospital_join_sql=hospital_join_sql,
        ),
        _shard_update_sql(
            db_schema,
            stage_table,
            has_building_key_column=config.has_building_key_column,
            has_global_logit_column=config.has_global_logit_column,
            has_payer_logits_column=config.has_payer_logits_column,
        ),
    )
    return "".join(sections)
