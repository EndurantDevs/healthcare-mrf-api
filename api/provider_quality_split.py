# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Async DB enrichment for split Clinical Quality (with Care Compare) and Cost Efficiency."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, NamedTuple

import sanic
from sqlalchemy import text

from api.provider_quality_scoring import (
    PrecomputedEstimateRequest,
    _build_precomputed_estimate_query,
    _is_missing_schema_object_error,
    _optional_query_savepoint,
    _precomputed_probe_rows,
    min_peer_n_for_scope,
)
from api.provider_quality_v50 import (
    load_v50_batch_clinical_measures,
    load_v50_clinical_measures,
    load_v50_provider_enrichment,
)
from api.provider_quality_values import empty_domain_payload
from process.provider_quality_parts.scoring_math import (
    MODEL_VERSION_V3,
    MODEL_VERSION_V4,
    MODEL_VERSION_V41,
    MODEL_VERSION_V50,
    QPP_MEASURE_ID_V3,
    QPP_MEASURE_ID_V4,
    QPP_MEASURE_ID_V41,
    QPP_MEASURE_ID_V50,
    estimated_confidence_v3,
    is_v4_model_version,
    is_v41_model_version,
    is_v50_model_version,
)
from process.provider_quality_parts.split_scoring import (
    SPLIT_MODEL_VERSION,
    ClinicalOutcomeOptions,
    compute_care_compare_clinical_quality,
    compute_clinician_clinical_quality,
    compute_medicare_cost_efficiency,
    format_utilization_screen,
    is_valid_domain_stats,
    split_version_for_model_version,
    summarize_clinical_quality,
    summarize_cost_efficiency,
    unavailable_clinical_quality,
    unavailable_cost_efficiency,
)

CARE_COMPARE_FACILITY_TABLE = "cms_care_compare_facility"
CARE_COMPARE_MEASURE_TABLE = "cms_care_compare_measure"
CARE_COMPARE_NPI_LINK_TABLE = "cms_care_compare_npi_link"
NPI_TABLE_NAME = "npi"
QUALITY_SCORE_TABLE_NAME = "pricing_provider_quality_score"
QUALITY_MEASURE_TABLE_NAME = "pricing_provider_quality_measure"
QUALITY_FEATURE_TABLE_NAME = "pricing_provider_quality_feature"
QUALITY_PEER_TARGET_TABLE_NAME = "pricing_provider_quality_peer_target"
QUALITY_DOMAIN_TABLE_NAME = "pricing_provider_quality_domain"
QUALITY_RUN_TABLE_NAME = "pricing_quality_run"
QPP_QUALITY_MEASURE_ID = QPP_MEASURE_ID_V3
QPP_QUALITY_MEASURE_ID_V4 = QPP_MEASURE_ID_V4
QPP_QUALITY_MEASURE_ID_V41 = QPP_MEASURE_ID_V41
QPP_QUALITY_MEASURE_ID_V50 = QPP_MEASURE_ID_V50

_BENCHMARK_MODE_ORDER = ("zip", "state", "national")
_SCORE_VARIANTS_SCOPE_PROVIDER = "provider"
_OBSERVED_SCORE_METHODS = frozenset({"direct", "mixed"})
_MAX_MULTI_CCN_HYDRATE = 25
_QPP_FALLBACK_ORDER: dict[str, tuple[str, ...]] = {
    "zip": ("state", "national"),
    "state": ("national",),
    "national": (),
}


def _finite_float(raw_value: Any) -> float | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _default_ci_payload(low: Any, high: Any) -> dict[str, float | None]:
    return {"low": _finite_float(low), "high": _finite_float(high)}


def _to_int(raw_value: Any) -> int | None:
    parsed = _finite_float(raw_value)
    return int(parsed) if parsed is not None else None


def _norm_class(raw_value: Any) -> str:
    return str(raw_value or "").strip().lower()


@dataclass(frozen=True)
class SplitEnrichmentContext:
    """Schema and helper callbacks supplied by the pricing endpoint module."""

    schema: str
    is_table_available: Callable[..., Any]
    row_to_dict: Callable[..., dict[str, Any]]
    parse_specialty: Callable[..., str | None]
    as_float: Callable[[Any], float | None] = _finite_float
    ci_payload: Callable[[Any, Any], dict[str, float | None]] = _default_ci_payload
    benchmark_mode_order: tuple[str, ...] = _BENCHMARK_MODE_ORDER


class ProviderQualityResponseIdentity(NamedTuple):
    """Canonical identity fields for a provider quality score response."""

    provider_npi: int
    year_used: int
    year_source: str
    plan_release_id: str | None = None
    requested_procedure_codes: tuple[tuple[str, str] | str, ...] = ()
    schema: str = "mrf"
    episode_procedure_codes: tuple[str, ...] = ()
    episode_procedure_code_system: str = "HP_PROCEDURE_CODE"


@dataclass(frozen=True)
class ScoreResponseBuildSpec:
    """Bundled mode payloads and rendering flags for /pricing/providers/{npi}/score."""

    selected_payload: dict[str, Any]
    selected_mode: str
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None]
    benchmark_mode: str | None
    restrict_available_to_selected: bool = False
    variants_scope: str | None = None
    variants_by_benchmark_mode: dict[str, list[dict[str, Any]]] | None = None


@dataclass(frozen=True)
class UnavailableScoreSpec:
    """Inputs for building an unavailable provider quality mode row and cohort context."""

    model_version: str
    selected_mode: str
    profile: Mapping[str, Any] | None
    data_coverage: float | None
    reasons: list[str]
    selected_geography: str | None
    specialty_override: str | None
    taxonomy_override: str | None


def build_unavailable_score_row_and_context(
    spec: UnavailableScoreSpec,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Build canonical unavailable score row and cohort_context dicts for fallback responses."""
    profile_map = spec.profile or {}
    score_row_dict = {
        "model_version": spec.model_version,
        "benchmark_mode": spec.selected_mode,
        "tier": None,
        "borderline_status": None,
        "score_0_100": None,
        "estimated_cost_level": None,
        "score_method": "unavailable",
        "confidence_0_100": 0.0,
        "confidence_band": "none",
        "cost_source": "unavailable",
        "data_coverage_0_100": spec.data_coverage,
        "provider_class": profile_map.get("provider_class"),
        "location_source": profile_map.get("location_source"),
        "has_claims": False,
        "has_qpp": False,
        "has_rx": False,
        "has_enrollment": profile_map.get("has_enrollment"),
        "has_medicare_claims": profile_map.get("has_medicare_claims"),
        "risk_ratio_point": None,
        "ci75_low": None,
        "ci75_high": None,
        "ci90_low": None,
        "ci90_high": None,
        "low_score_threshold_failed": False,
        "low_confidence_threshold_failed": False,
        "high_score_threshold_passed": False,
        "high_confidence_threshold_passed": False,
        "unavailable_reasons": spec.reasons,
    }
    cohort_context = (
        {
            "selected_geography": spec.selected_geography,
            "selected_cohort_level": None,
            "peer_count": None,
            "specialty_key": spec.specialty_override or spec.profile.get("specialty_key"),
            "taxonomy_code": spec.taxonomy_override or spec.profile.get("taxonomy_code"),
            "procedure_bucket": None,
            "computed_live": False,
            "procedure_match_threshold": None,
        }
        if spec.profile is not None
        else None
    )
    return score_row_dict, cohort_context


def _default_row_to_dict(row: Any) -> dict[str, Any]:
    if isinstance(row, Mapping):
        return dict(row)
    mapping = getattr(row, "_mapping", None)
    return dict(mapping) if mapping is not None else {}


async def _is_schema_table_available(session: Any, schema: str, table_name: str) -> bool:
    try:
        async with _optional_query_savepoint(session):
            res = await session.execute(
                text("SELECT to_regclass(:qualified)"),
                {"qualified": f"{schema}.{table_name}"},
            )
            return bool(res.scalar())
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception:
        return False


async def finalize_provider_quality_response_payload(
    session: Any,
    *,
    identity: ProviderQualityResponseIdentity,
    spec: ScoreResponseBuildSpec,
) -> dict[str, Any]:
    """Assemble provider quality response and attach additive v5.0 enrichment and optional commercial PTG overlay."""
    response_document = build_provider_quality_response_payload(
        identity=identity,
        selected_payload=spec.selected_payload,
        selected_mode=spec.selected_mode,
        scores_by_benchmark_mode=spec.scores_by_benchmark_mode,
        benchmark_mode=spec.benchmark_mode,
        restrict_available_to_selected=spec.restrict_available_to_selected,
        variants_scope=spec.variants_scope,
        variants_by_benchmark_mode=spec.variants_by_benchmark_mode,
    )
    if session is not None and is_v50_model_version(response_document.get("model_version")):
        episode_codes: Sequence[tuple[str, str] | str] = identity.requested_procedure_codes
        if not episode_codes and identity.episode_procedure_codes:
            from api.provider_quality_commercial import resolve_commercial_requested_codes

            episode_codes = await resolve_commercial_requested_codes(
                session,
                identity.episode_procedure_codes,
                identity.episode_procedure_code_system,
                schema=identity.schema,
                enforce_limit=False,
            )
        v50_extra = await load_v50_provider_enrichment(
            session,
            npi=identity.provider_npi,
            year=identity.year_used,
            schema=identity.schema,
            requested_procedure_codes=episode_codes,
            is_table_available=lambda sess, tbl: _is_schema_table_available(sess, identity.schema, tbl),
            safe_fetchall=_safe_fetchall,
            row_to_dict=_default_row_to_dict,
        )
        for key, val in v50_extra.items():
            response_document[key] = val
    if not identity.plan_release_id:
        return response_document
    from api.provider_quality_commercial import (
        CommercialOverlayRequest,
        apply_commercial_cost_overlay,
    )

    return await apply_commercial_cost_overlay(
        session,
        response_document,
        request=CommercialOverlayRequest(
            npi=identity.provider_npi,
            plan_release_id=identity.plan_release_id,
            requested_procedure_codes=identity.requested_procedure_codes,
            schema=identity.schema,
        ),
    )


def build_provider_quality_response_payload(
    *,
    identity: ProviderQualityResponseIdentity,
    selected_payload: dict[str, Any],
    selected_mode: str,
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None],
    benchmark_mode: str | None,
    restrict_available_to_selected: bool = False,
    variants_scope: str | None = None,
    variants_by_benchmark_mode: dict[str, list[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Assemble the top-level /pricing/providers/{npi}/score JSON response document."""
    mode_order = tuple(scores_by_benchmark_mode.keys()) or _BENCHMARK_MODE_ORDER
    available_modes = [mode for mode in mode_order if scores_by_benchmark_mode.get(mode) is not None]
    response_payload_map: dict[str, Any] = {
        "npi": identity.provider_npi,
        "year_used": identity.year_used,
        "year_source": identity.year_source,
        "model_version": selected_payload.get("model_version"),
        "benchmark_mode": selected_mode,
        "tier": selected_payload.get("tier"),
        "borderline_status": selected_payload.get("borderline_status"),
        "score_0_100": selected_payload.get("score_0_100"),
        "estimated_cost_level": selected_payload.get("estimated_cost_level"),
        "score_method": selected_payload.get("score_method"),
        "confidence_0_100": selected_payload.get("confidence_0_100"),
        "confidence_band": selected_payload.get("confidence_band"),
        "cost_source": selected_payload.get("cost_source"),
        "data_coverage_0_100": selected_payload.get("data_coverage_0_100"),
        "provider_class": selected_payload.get("provider_class"),
        "evidence_profile": selected_payload.get("evidence_profile"),
        "unavailable_reasons": selected_payload.get("unavailable_reasons"),
        "overall": selected_payload.get("overall"),
        "domains": selected_payload.get("domains"),
        "curation_checks": selected_payload.get("curation_checks"),
        "available_benchmark_modes": (
            available_modes
            if (
                benchmark_mode is None
                or selected_payload.get("score_method") == "unavailable"
                or not restrict_available_to_selected
            )
            else [selected_mode]
        ),
        "scores_by_benchmark_mode": scores_by_benchmark_mode,
    }
    for optional_key in ("clinical_quality", "cost_efficiency", "cohort_context"):
        if selected_payload.get(optional_key) is not None:
            response_payload_map[optional_key] = selected_payload[optional_key]
    if variants_scope == _SCORE_VARIANTS_SCOPE_PROVIDER:
        response_payload_map["variants_scope"] = variants_scope
        response_payload_map["variants_by_benchmark_mode"] = variants_by_benchmark_mode or {
            mode: [] for mode in mode_order
        }
    return response_payload_map


def _empty_domains_by_name() -> dict[str, dict[str, Any]]:
    return {
        "appropriateness": empty_domain_payload(),
        "effectiveness": empty_domain_payload(),
        "cost": empty_domain_payload(),
    }


async def load_materialized_quality_domains(
    session: Any,
    *,
    npi: int,
    year: int,
    ctx: SplitEnrichmentContext,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, dict[str, Any]]]]:
    """Load public and statistical quality domain rows with graceful fallback for pre-v3 schemas."""
    mode_order = ctx.benchmark_mode_order
    domains_by_mode: dict[str, dict[str, Any]] = {mode: _empty_domains_by_name() for mode in mode_order}
    raw_domains_by_mode: dict[str, dict[str, dict[str, Any]]] = {mode: {} for mode in mode_order}
    v3_sql = (
        f"SELECT benchmark_mode, domain, risk_ratio, score_0_100, ci75_low, ci75_high, "
        f"ci90_low, ci90_high, evidence_n, log_risk_ratio, log_variance, "
        f"shrinkage_reliability, measure_count "
        f"FROM {ctx.schema}.{QUALITY_DOMAIN_TABLE_NAME} WHERE npi = :npi AND year = :year"
    )
    legacy_sql = (
        f"SELECT benchmark_mode, domain, risk_ratio, score_0_100, ci75_low, ci75_high, "
        f"ci90_low, ci90_high, evidence_n "
        f"FROM {ctx.schema}.{QUALITY_DOMAIN_TABLE_NAME} WHERE npi = :npi AND year = :year"
    )
    try:
        async with _optional_query_savepoint(session):
            domain_query_result = await session.execute(text(v3_sql), {"npi": npi, "year": year})
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        domain_query_result = await session.execute(text(legacy_sql), {"npi": npi, "year": year})

    for domain_row in domain_query_result:
        domain_entry = ctx.row_to_dict(domain_row)
        mode = str(domain_entry.get("benchmark_mode") or "").strip().lower()
        domain_name = str(domain_entry.get("domain") or "").strip().lower()
        if mode not in domains_by_mode or domain_name not in domains_by_mode[mode]:
            continue
        raw_domains_by_mode[mode][domain_name] = domain_entry
        domains_by_mode[mode][domain_name] = {
            "risk_ratio_point": ctx.as_float(domain_entry.get("risk_ratio")),
            "score_0_100": ctx.as_float(domain_entry.get("score_0_100")),
            "evidence_n": ctx.as_float(domain_entry.get("evidence_n")),
            "ci_75": ctx.ci_payload(domain_entry.get("ci75_low"), domain_entry.get("ci75_high")),
            "ci_90": ctx.ci_payload(domain_entry.get("ci90_low"), domain_entry.get("ci90_high")),
        }
    return domains_by_mode, raw_domains_by_mode


async def _safe_fetchall(
    session: Any,
    sql_text: str,
    params_by_name: Mapping[str, Any],
    row_to_dict: Callable[..., dict[str, Any]],
) -> list[dict[str, Any]]:
    try:
        async with _optional_query_savepoint(session):
            query_result = await session.execute(text(sql_text), dict(params_by_name))
            return [row_to_dict(entry) for entry in query_result]
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if _is_missing_schema_object_error(error):
            return []
        raise


async def _load_nppes_entity_types(
    session: Any,
    npis: Sequence[int],
    ctx: SplitEnrichmentContext,
) -> dict[int, int | None]:
    """Return authoritative NPPES entity_type_code per NPI (missing key -> unverified)."""
    if not npis or not await ctx.is_table_available(session, NPI_TABLE_NAME):
        return {}
    npi_rows = await _safe_fetchall(
        session,
        f"SELECT npi, entity_type_code FROM {ctx.schema}.{NPI_TABLE_NAME} WHERE npi = ANY(CAST(:npis AS bigint[]))",
        {"npis": list(npis)},
        ctx.row_to_dict,
    )
    entity_by_npi: dict[int, int | None] = {}
    for npi_entry in npi_rows:
        npi_val = _to_int(npi_entry.get("npi"))
        if npi_val is not None:
            entity_by_npi[npi_val] = _to_int(npi_entry.get("entity_type_code"))
    return entity_by_npi


async def _load_care_compare_links_by_npi(
    session: Any,
    npis: Sequence[int],
    ctx: SplitEnrichmentContext,
) -> dict[int, list[dict[str, Any]]]:
    """Load linked Care Compare facilities deterministically per NPI (never filtering by per-CCN is_primary)."""
    if not npis:
        return {}
    if not await ctx.is_table_available(session, CARE_COMPARE_NPI_LINK_TABLE):
        return {}
    if not await ctx.is_table_available(session, CARE_COMPARE_FACILITY_TABLE):
        return {}
    sql_text = (
        f"SELECT l.npi, l.facility_type, l.medicare_ccn, l.match_method, l.match_confidence, "
        f"f.facility_name, f.overall_star_rating, f.measures_better, f.measures_same, "
        f"f.measures_worse, f.source_modified "
        f"FROM {ctx.schema}.{CARE_COMPARE_NPI_LINK_TABLE} l "
        f"JOIN {ctx.schema}.{CARE_COMPARE_FACILITY_TABLE} f "
        f"  ON f.facility_type = l.facility_type AND f.medicare_ccn = l.medicare_ccn "
        f"WHERE l.npi = ANY(CAST(:npis AS bigint[])) "
        f"ORDER BY l.npi ASC, l.facility_type ASC, l.medicare_ccn ASC"
    )
    link_rows = await _safe_fetchall(session, sql_text, {"npis": list(npis)}, ctx.row_to_dict)
    by_npi: dict[int, list[dict[str, Any]]] = {}
    seen_keys: set[tuple[int, str, str]] = set()
    for link_entry in link_rows:
        npi_val = _to_int(link_entry.get("npi"))
        ftype = str(link_entry.get("facility_type") or "").strip().lower()
        ccn = str(link_entry.get("medicare_ccn") or "").strip()
        if npi_val is None or not ftype or not ccn:
            continue
        dedupe_key = (npi_val, ftype, ccn)
        if dedupe_key in seen_keys:
            continue
        seen_keys.add(dedupe_key)
        by_npi.setdefault(npi_val, []).append(link_entry)
    return by_npi


async def _load_care_compare_measures_by_ccn(
    session: Any,
    facility_keys: Sequence[tuple[str, str]],
    ctx: SplitEnrichmentContext,
) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """Load benchmarked Care Compare clinical outcomes using paired (facility_type, medicare_ccn) index join."""
    if not facility_keys or not await ctx.is_table_available(session, CARE_COMPARE_MEASURE_TABLE):
        return {}
    unique_pairs = sorted({(ftype.strip().lower(), ccn.strip()) for ftype, ccn in facility_keys if ftype and ccn})
    if not unique_pairs:
        return {}
    allowed_keys = set(unique_pairs)
    facility_types = [pair[0] for pair in unique_pairs]
    medicare_ccns = [pair[1] for pair in unique_pairs]
    sql_text = (
        f"SELECT m.facility_type, m.medicare_ccn, m.measure_domain, m.measure_id, "
        f"m.performance_tier, m.reporting_year, m.end_date "
        f"FROM {ctx.schema}.{CARE_COMPARE_MEASURE_TABLE} m "
        f"JOIN unnest(CAST(:types AS varchar[]), CAST(:ccns AS varchar[])) "
        f"  AS req(facility_type, medicare_ccn) "
        f"  ON m.facility_type = req.facility_type AND m.medicare_ccn = req.medicare_ccn "
        f"WHERE m.performance_tier IN ('better', 'same', 'worse')"
    )
    measure_rows = await _safe_fetchall(
        session, sql_text, {"types": facility_types, "ccns": medicare_ccns}, ctx.row_to_dict
    )
    by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for measure_entry in measure_rows:
        pair_key = (
            str(measure_entry.get("facility_type") or "").strip().lower(),
            str(measure_entry.get("medicare_ccn") or "").strip(),
        )
        if pair_key in allowed_keys:
            by_key.setdefault(pair_key, []).append(measure_entry)
    return by_key


def _qpp_measure_id_for_split_version(split_version: str) -> str:
    if is_v50_model_version(split_version):
        return QPP_QUALITY_MEASURE_ID_V50
    if is_v41_model_version(split_version):
        return QPP_QUALITY_MEASURE_ID_V41
    return QPP_QUALITY_MEASURE_ID_V4 if is_v4_model_version(split_version) else QPP_QUALITY_MEASURE_ID


async def resolve_active_quality_model_version(
    session: Any,
    *,
    year: int,
    ctx: SplitEnrichmentContext,
    default_version: str = MODEL_VERSION_V50,
) -> str:
    """Resolve active published score model_version directly in the request's DB session (no TTL cache)."""
    if await ctx.is_table_available(session, QUALITY_SCORE_TABLE_NAME):
        score_rows = await _safe_fetchall(
            session,
            f"SELECT model_version FROM {ctx.schema}.{QUALITY_SCORE_TABLE_NAME} "
            f"WHERE year = :year AND model_version IS NOT NULL LIMIT 1",
            {"year": year},
            ctx.row_to_dict,
        )
        if score_rows:
            found_version = str(score_rows[0].get("model_version") or "").strip()
            if found_version:
                return found_version
    if await ctx.is_table_available(session, QUALITY_MEASURE_TABLE_NAME):
        measure_rows = await _safe_fetchall(
            session,
            f"SELECT source FROM {ctx.schema}.{QUALITY_MEASURE_TABLE_NAME} "
            f"WHERE year = :year AND source IS NOT NULL LIMIT 1",
            {"year": year},
            ctx.row_to_dict,
        )
        if measure_rows:
            src_lower = str(measure_rows[0].get("source") or "").strip().lower()
            if src_lower.startswith(("claims_pricing_v50", "cms_qpp_v50", "cms_admin_ec_v50", "cms_admin_grp_v50")):
                return MODEL_VERSION_V50
            if src_lower.startswith(("claims_pricing_v41", "cms_qpp_v41")):
                return MODEL_VERSION_V41
            if src_lower.startswith(("claims_pricing_v4", "cms_qpp_v4")):
                return MODEL_VERSION_V4
            if src_lower.startswith(("claims_pricing_v3", "cms_qpp_v3")):
                return MODEL_VERSION_V3
    if await ctx.is_table_available(session, QUALITY_RUN_TABLE_NAME):
        run_rows = await _safe_fetchall(
            session,
            f"SELECT model_version FROM {ctx.schema}.{QUALITY_RUN_TABLE_NAME} "
            f"WHERE year = :year AND status = 'published' AND model_version IS NOT NULL "
            f"ORDER BY finished_at DESC NULLS LAST, updated_at DESC NULLS LAST LIMIT 1",
            {"year": year},
            ctx.row_to_dict,
        )
        if run_rows:
            found_run_version = str(run_rows[0].get("model_version") or "").strip()
            if found_run_version:
                return found_run_version
    return default_version


async def _load_qpp_measures_for_npi(
    session: Any,
    *,
    npi: int,
    year: int,
    ctx: SplitEnrichmentContext,
    split_version: str = SPLIT_MODEL_VERSION,
) -> tuple[dict[str, tuple[float | None, float | None]], bool]:
    """Load canonical QPP effectiveness (observed, target) per benchmark_mode for the active generation."""
    if not await ctx.is_table_available(session, QUALITY_MEASURE_TABLE_NAME):
        return {}, False
    measure_id = _qpp_measure_id_for_split_version(split_version)
    sql_text = (
        f"SELECT benchmark_mode, observed, target "
        f"FROM {ctx.schema}.{QUALITY_MEASURE_TABLE_NAME} "
        f"WHERE npi = :npi AND year = :year AND domain = 'effectiveness' "
        f"  AND measure_id = :measure_id "
        f"ORDER BY benchmark_mode ASC, measure_id ASC"
    )
    measure_rows = await _safe_fetchall(
        session,
        sql_text,
        {"npi": npi, "year": year, "measure_id": measure_id},
        ctx.row_to_dict,
    )
    by_mode: dict[str, tuple[float | None, float | None]] = {}
    for measure_entry in measure_rows:
        mode = str(measure_entry.get("benchmark_mode") or "").strip().lower()
        if mode in _BENCHMARK_MODE_ORDER and mode not in by_mode:
            by_mode[mode] = (_finite_float(measure_entry.get("observed")), _finite_float(measure_entry.get("target")))
    return by_mode, True


def _normalize_cost_profile(
    profile: Mapping[str, Any],
    ctx: SplitEnrichmentContext,
) -> dict[str, Any]:
    raw_spec = (
        profile.get("specialty_key") or profile.get("feature_specialty_key") or profile.get("taxonomy_classification")
    )
    raw_tax = profile.get("taxonomy_code") or profile.get("feature_taxonomy_code")
    normalized_dict = dict(profile)
    normalized_dict["specialty_key"] = ctx.parse_specialty(raw_spec)
    normalized_dict["taxonomy_code"] = str(raw_tax or "").strip().upper() or None
    normalized_dict["state_key"] = str(profile.get("state_key") or profile.get("state") or "").strip().upper() or None
    normalized_dict["zip5"] = str(profile.get("zip5") or "").strip()[:5] or None
    normalized_dict["provider_class"] = _norm_class(profile.get("provider_class")) or "unknown"
    return normalized_dict


async def _load_feature_profile_for_cost_estimate(
    session: Any,
    *,
    npi: int,
    year: int,
    ctx: SplitEnrichmentContext,
) -> dict[str, Any] | None:
    """Lightweight PK lookup on pricing_provider_quality_feature for QPP-only cost peer estimation."""
    if not await ctx.is_table_available(session, QUALITY_FEATURE_TABLE_NAME):
        return None
    sql_text = (
        f"SELECT state, zip5, provider_class, location_source, has_enrollment, "
        f"has_medicare_claims, specialty_key, taxonomy_code, taxonomy_classification "
        f"FROM {ctx.schema}.{QUALITY_FEATURE_TABLE_NAME} "
        f"WHERE npi = :npi AND year = :year LIMIT 1"
    )
    feature_rows = await _safe_fetchall(session, sql_text, {"npi": npi, "year": year}, ctx.row_to_dict)
    if not feature_rows:
        return None
    feature_entry = feature_rows[0]
    return _normalize_cost_profile(
        {
            "npi": npi,
            "state_key": feature_entry.get("state"),
            "zip5": feature_entry.get("zip5"),
            "provider_class": feature_entry.get("provider_class"),
            "location_source": str(feature_entry.get("location_source") or "").strip() or "unknown",
            "has_enrollment": bool(feature_entry.get("has_enrollment")),
            "has_medicare_claims": bool(feature_entry.get("has_medicare_claims")),
            "specialty_key": feature_entry.get("specialty_key") or feature_entry.get("taxonomy_classification"),
            "taxonomy_code": feature_entry.get("taxonomy_code"),
        },
        ctx,
    )


async def load_peer_estimated_cost_for_mode(
    session: Any,
    *,
    profile: Mapping[str, Any],
    year: int,
    mode: str,
    ctx: SplitEnrichmentContext,
) -> tuple[float | None, float | None]:
    """O(1) cost-specific peer lookup requiring finite positive est_rr_cost."""
    profile_dict = _normalize_cost_profile(profile, ctx)
    specialty_key = profile_dict["specialty_key"]
    taxonomy_code = profile_dict["taxonomy_code"]
    if not specialty_key and not taxonomy_code:
        return None, None
    if not await ctx.is_table_available(session, QUALITY_PEER_TARGET_TABLE_NAME):
        return None, None
    probes = _precomputed_probe_rows(mode, profile_dict, specialty_key, taxonomy_code)
    if not probes:
        return None, None
    request = PrecomputedEstimateRequest(
        schema=ctx.schema,
        peer_target_table=QUALITY_PEER_TARGET_TABLE_NAME,
        profile_by_field=profile_dict,
        year=year,
        mode=mode,
        specialty_key=specialty_key,
        taxonomy_code=taxonomy_code,
        provider_class=profile_dict["provider_class"] if profile_dict["provider_class"] != "unknown" else None,
    )
    cost_query_sql, params_by_name = _build_precomputed_estimate_query(request, probes, require_cost_estimate=True)
    peer_rows = await _safe_fetchall(session, cost_query_sql, params_by_name, ctx.row_to_dict)
    if not peer_rows:
        return None, None
    est_row = peer_rows[0]
    peer_count = _to_int(est_row.get("est_peer_n")) or 0
    scope = str(est_row.get("geography_scope") or mode)
    est_rr_cost = _finite_float(est_row.get("est_rr_cost"))
    if peer_count < min_peer_n_for_scope(scope) or est_rr_cost is None or est_rr_cost <= 0.0:
        return None, None
    return est_rr_cost, estimated_confidence_v3(profile_dict, peer_count)


def _is_valid_qpp_pair(qpp_obs: float | None, qpp_tgt: float | None) -> bool:
    return qpp_obs is not None and qpp_tgt is not None and qpp_tgt > 0.0


def resolve_effective_qpp_for_mode(
    mode: str,
    raw_domains_by_mode: Mapping[str, Mapping[str, Mapping[str, Any] | None]],
    qpp_by_mode: Mapping[str, tuple[float | None, float | None]],
) -> tuple[Mapping[str, Any] | None, float | None, float | None, list[str]]:
    """Resolve mode effectiveness domain, always failing closed on missing/nonpositive target with zip->state->national fallback."""
    mode_domains = raw_domains_by_mode.get(mode) or {}
    eff_domain = mode_domains.get("effectiveness")
    qpp_obs, qpp_tgt = qpp_by_mode.get(mode, (None, None))
    if eff_domain is None:
        return None, qpp_obs, qpp_tgt, []
    if _is_valid_qpp_pair(qpp_obs, qpp_tgt):
        return eff_domain, qpp_obs, qpp_tgt, []

    for fallback_mode in _QPP_FALLBACK_ORDER.get(mode, ()):
        fb_eff = (raw_domains_by_mode.get(fallback_mode) or {}).get("effectiveness")
        fb_obs, fb_tgt = qpp_by_mode.get(fallback_mode, (None, None))
        if fb_eff is not None and _is_valid_qpp_pair(fb_obs, fb_tgt):
            return fb_eff, fb_obs, fb_tgt, ["degenerate_qpp_target_fallback"]
    reason = "degenerate_qpp_target" if (qpp_tgt is not None and qpp_tgt <= 0.0) else "missing_qpp_target"
    return None, qpp_obs, qpp_tgt, [reason]


def _classify_care_compare_path(
    entity_type: int | None,
    provider_class: str | None,
    has_links: bool,
) -> tuple[bool, str | None]:
    """Unified NPPES-first policy shared across /score, live variants, and provider list."""
    norm_cls = _norm_class(provider_class)
    if entity_type == 1:
        return False, None
    if entity_type == 2:
        if norm_cls == "clinician":
            return False, None
        return True, None
    if has_links or norm_cls in {"facility", "organization"}:
        return True, "entity_type_unverified"
    return False, None


async def resolve_facility_clinical_quality(
    session: Any,
    *,
    npi: int,
    provider_class: str | None,
    approp_domain: Mapping[str, Any] | None,
    ctx: SplitEnrichmentContext,
    split_version: str = SPLIT_MODEL_VERSION,
) -> tuple[bool, dict[str, Any] | None]:
    """Resolve Care Compare clinical_quality strictly for NPPES-verified Type-2 non-clinician NPIs."""
    entity_by_npi = await _load_nppes_entity_types(session, (npi,), ctx)
    entity_type = entity_by_npi.get(npi)
    norm_cls = _norm_class(provider_class)
    if entity_type == 1 or (entity_type == 2 and norm_cls == "clinician"):
        return False, None

    utilization_screen = format_utilization_screen(approp_domain)
    links_by_npi = await _load_care_compare_links_by_npi(session, (npi,), ctx)
    linked = links_by_npi.get(npi) or []
    is_facility_path, fail_reason = _classify_care_compare_path(entity_type, provider_class, bool(linked))
    if not is_facility_path:
        return False, None
    if fail_reason is not None:
        return True, unavailable_clinical_quality(
            reasons=[fail_reason],
            utilization_screen=utilization_screen,
            split_version=split_version,
        )

    ccn_pairs = [
        (str(entry.get("facility_type") or "").strip().lower(), str(entry.get("medicare_ccn") or "").strip())
        for entry in linked[:_MAX_MULTI_CCN_HYDRATE]
        if entry.get("facility_type") and entry.get("medicare_ccn")
    ]
    measures_by_ccn = await _load_care_compare_measures_by_ccn(session, ccn_pairs, ctx) if ccn_pairs else {}
    return True, compute_care_compare_clinical_quality(
        linked,
        measures_by_ccn=measures_by_ccn,
        utilization_screen=utilization_screen,
        split_version=split_version,
    )


def _attach_split_fields_to_mode(
    mode_payload: dict[str, Any],
    clinical_quality: dict[str, Any],
    cost_efficiency: dict[str, Any],
) -> None:
    mode_payload["clinical_quality"] = clinical_quality
    mode_payload["cost_efficiency"] = cost_efficiency


def _copy_facility_clinical_with_screen(
    facility_clinical: dict[str, Any],
    approp_domain: Mapping[str, Any] | None,
) -> dict[str, Any]:
    copied_map = dict(facility_clinical)
    copied_map["utilization_screen"] = format_utilization_screen(approp_domain)
    return copied_map


@dataclass(frozen=True)
class _CostEstimateScope:
    npi: int
    year: int
    provider_class: str | None
    cached_profiles: list[dict[str, Any] | None]
    allow_estimated_fallback: bool = True
    split_version: str = SPLIT_MODEL_VERSION


async def _cost_efficiency_for_materialized_mode(
    session: Any,
    *,
    scope: _CostEstimateScope,
    mode: str,
    cost_domain: Mapping[str, Any] | None,
    ctx: SplitEnrichmentContext,
) -> dict[str, Any]:
    if is_valid_domain_stats(cost_domain):
        return compute_medicare_cost_efficiency(cost_domain, split_version=scope.split_version)
    if (
        isinstance(cost_domain, Mapping)
        and cost_domain.get("log_variance") is None
        and _finite_float(cost_domain.get("risk_ratio")) is not None
    ):
        return unavailable_cost_efficiency(
            reasons=["legacy_domain_stats_unavailable"], split_version=scope.split_version
        )
    if not scope.allow_estimated_fallback or _norm_class(scope.provider_class) == "facility":
        return unavailable_cost_efficiency(reasons=["no_medicare_cost_evidence"], split_version=scope.split_version)
    if not scope.cached_profiles:
        scope.cached_profiles.append(
            await _load_feature_profile_for_cost_estimate(session, npi=scope.npi, year=scope.year, ctx=ctx)
        )
    profile = scope.cached_profiles[0]
    if profile is not None:
        est_rr, est_conf = await load_peer_estimated_cost_for_mode(
            session, profile=profile, year=scope.year, mode=mode, ctx=ctx
        )
        if est_rr is not None:
            return compute_medicare_cost_efficiency(
                None,
                peer_estimated_rr=est_rr,
                peer_estimated_confidence=est_conf,
                split_version=scope.split_version,
            )
    return unavailable_cost_efficiency(reasons=["no_medicare_cost_evidence"], split_version=scope.split_version)


def _clinical_for_materialized_mode(
    mode: str,
    raw_domains_by_mode: Mapping[str, Mapping[str, Mapping[str, Any] | None]],
    qpp_by_mode: Mapping[str, tuple[float | None, float | None]],
    is_facility_path: bool,
    facility_clinical: dict[str, Any] | None,
    *,
    split_version: str = SPLIT_MODEL_VERSION,
    v50_clin_meta: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    mode_domains = raw_domains_by_mode.get(mode) or {}
    if is_facility_path and facility_clinical is not None:
        return _copy_facility_clinical_with_screen(facility_clinical, mode_domains.get("appropriateness"))
    if v50_clin_meta is not None:
        eff_domain = mode_domains.get("effectiveness")
        qpp_obs, qpp_tgt = (v50_clin_meta.get("qpp_by_mode") or {}).get(mode, (None, None))
        ec480_modes = v50_clin_meta.get("ec480_modes") or set()
        attr_scope = (v50_clin_meta.get("attr_by_mode") or {}).get(mode)
        grp_clin = (v50_clin_meta.get("grp_clin_by_mode") or {}).get(mode)
        if eff_domain is not None and mode in ec480_modes and not _is_valid_qpp_pair(qpp_obs, qpp_tgt):
            return compute_clinician_clinical_quality(
                eff_domain,
                mode_domains.get("appropriateness"),
                split_version=split_version,
                options=ClinicalOutcomeOptions(
                    basis_override="clinical_outcomes",
                    attribution_scope="individual",
                    allow_qpp_veto=False,
                ),
            )
        eff_res, q_obs, q_tgt, q_reasons = resolve_effective_qpp_for_mode(
            mode, raw_domains_by_mode, v50_clin_meta.get("qpp_by_mode") or {}
        )
        return compute_clinician_clinical_quality(
            eff_res,
            mode_domains.get("appropriateness"),
            qpp_observed=q_obs,
            qpp_target=q_tgt,
            extra_reasons=q_reasons,
            split_version=split_version,
            options=ClinicalOutcomeOptions(
                attribution_scope=attr_scope,
                group_clinical_measure=grp_clin if eff_res is None else None,
            ),
        )
    eff_domain, qpp_obs, qpp_tgt, qpp_reasons = resolve_effective_qpp_for_mode(mode, raw_domains_by_mode, qpp_by_mode)
    return compute_clinician_clinical_quality(
        eff_domain,
        mode_domains.get("appropriateness"),
        qpp_observed=qpp_obs,
        qpp_target=qpp_tgt,
        extra_reasons=qpp_reasons,
        split_version=split_version,
    )


@dataclass(frozen=True)
class _MaterializedSplitState:
    npi: int
    year: int
    raw_domains_by_mode: Mapping[str, Mapping[str, Mapping[str, Any] | None]]
    qpp_by_mode: Mapping[str, tuple[float | None, float | None]]
    is_facility_path: bool
    facility_clinical: dict[str, Any] | None
    cached_profiles: list[dict[str, Any] | None]
    ctx: SplitEnrichmentContext
    split_version: str = SPLIT_MODEL_VERSION
    v50_clin_meta: Mapping[str, Any] | None = None


async def _enrich_single_materialized_mode(
    session: Any,
    state: _MaterializedSplitState,
    mode: str,
    mode_payload: dict[str, Any],
) -> None:
    mode_domains = state.raw_domains_by_mode.get(mode) or {}
    clinical_quality = _clinical_for_materialized_mode(
        mode,
        state.raw_domains_by_mode,
        state.qpp_by_mode,
        state.is_facility_path,
        state.facility_clinical,
        split_version=state.split_version,
        v50_clin_meta=state.v50_clin_meta,
    )
    cost_efficiency = await _cost_efficiency_for_materialized_mode(
        session,
        scope=_CostEstimateScope(
            npi=state.npi,
            year=state.year,
            provider_class=mode_payload.get("provider_class"),
            cached_profiles=state.cached_profiles,
            split_version=state.split_version,
        ),
        mode=mode,
        cost_domain=mode_domains.get("cost"),
        ctx=state.ctx,
    )
    _attach_split_fields_to_mode(mode_payload, clinical_quality, cost_efficiency)


async def _load_materialized_clinical_meta(
    session: Any,
    *,
    npi: int,
    year: int,
    is_facility_path: bool,
    has_any_eff: bool,
    split_version: str,
    ctx: SplitEnrichmentContext,
) -> tuple[dict[str, tuple[float | None, float | None]], dict[str, Any] | None]:
    if (not is_facility_path) and is_v50_model_version(split_version):
        v50_clin_meta = await load_v50_clinical_measures(
            session,
            npi=npi,
            year=year,
            schema=ctx.schema,
            is_table_available=ctx.is_table_available,
            safe_fetchall=_safe_fetchall,
            row_to_dict=ctx.row_to_dict,
            measure_table=QUALITY_MEASURE_TABLE_NAME,
        )
        return v50_clin_meta["qpp_by_mode"], v50_clin_meta
    if has_any_eff:
        qpp_by_mode, _ = await _load_qpp_measures_for_npi(
            session, npi=npi, year=year, ctx=ctx, split_version=split_version
        )
        return qpp_by_mode, None
    return {}, None


async def enrich_materialized_score_modes(
    session: Any,
    *,
    npi: int,
    year: int,
    selected_mode: str,
    selected_payload: dict[str, Any],
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None],
    raw_domains_by_mode: Mapping[str, Mapping[str, Mapping[str, Any] | None]],
    ctx: SplitEnrichmentContext,
) -> None:
    """Attach split clinical_quality and cost_efficiency to materialized /score mode payloads."""
    split_version = split_version_for_model_version(selected_payload.get("model_version"))
    selected_approp = (raw_domains_by_mode.get(selected_mode) or {}).get("appropriateness")
    is_facility_path, facility_clinical = await resolve_facility_clinical_quality(
        session,
        npi=npi,
        provider_class=selected_payload.get("provider_class"),
        approp_domain=selected_approp,
        ctx=ctx,
        split_version=split_version,
    )
    has_any_eff = (not is_facility_path) and any(
        (raw_domains_by_mode.get(mode) or {}).get("effectiveness") is not None for mode in ctx.benchmark_mode_order
    )
    qpp_by_mode, v50_clin_meta = await _load_materialized_clinical_meta(
        session,
        npi=npi,
        year=year,
        is_facility_path=is_facility_path,
        has_any_eff=has_any_eff,
        split_version=split_version,
        ctx=ctx,
    )
    state = _MaterializedSplitState(
        npi=npi,
        year=year,
        raw_domains_by_mode=raw_domains_by_mode,
        qpp_by_mode=qpp_by_mode,
        is_facility_path=is_facility_path,
        facility_clinical=facility_clinical,
        cached_profiles=[],
        ctx=ctx,
        split_version=split_version,
        v50_clin_meta=v50_clin_meta,
    )
    for mode in ctx.benchmark_mode_order:
        mode_payload = scores_by_benchmark_mode.get(mode)
        if mode_payload is not None:
            await _enrich_single_materialized_mode(session, state, mode, mode_payload)
    selected_from_map = scores_by_benchmark_mode.get(selected_mode)
    if selected_from_map is not None:
        _attach_split_fields_to_mode(
            selected_payload, selected_from_map["clinical_quality"], selected_from_map["cost_efficiency"]
        )
    else:
        await _enrich_single_materialized_mode(session, state, selected_mode, selected_payload)


def _cost_efficiency_from_estimated_mode(
    mode_payload: Mapping[str, Any],
    *,
    split_version: str = SPLIT_MODEL_VERSION,
) -> dict[str, Any]:
    domains = mode_payload.get("domains") or {}
    cost_dom = domains.get("cost") if isinstance(domains, Mapping) else None
    cost_rr = _finite_float(cost_dom.get("risk_ratio_point")) if isinstance(cost_dom, Mapping) else None
    if cost_rr is not None and cost_rr > 0.0:
        return compute_medicare_cost_efficiency(
            None,
            peer_estimated_rr=cost_rr,
            peer_estimated_confidence=_finite_float(mode_payload.get("confidence_0_100")),
            split_version=split_version,
        )
    return unavailable_cost_efficiency(reasons=["no_medicare_cost_evidence"], split_version=split_version)


def _collect_distinct_mode_payloads(
    selected_mode: str,
    selected_payload: dict[str, Any],
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None],
    mode_order: tuple[str, ...],
) -> list[tuple[str, dict[str, Any]]]:
    mode_entries: list[tuple[str, dict[str, Any]]] = []
    seen_ids: set[int] = set()
    for mode in mode_order:
        mode_payload = scores_by_benchmark_mode.get(mode)
        if mode_payload is not None and id(mode_payload) not in seen_ids:
            mode_entries.append((mode, mode_payload))
            seen_ids.add(id(mode_payload))
    if id(selected_payload) not in seen_ids:
        mode_entries.append((selected_mode, selected_payload))
    return mode_entries


def _observed_approp_for_mode(mode_payload: Mapping[str, Any]) -> Mapping[str, Any] | None:
    method = str(mode_payload.get("score_method") or "").strip().lower()
    if method not in _OBSERVED_SCORE_METHODS:
        return None
    mode_domains = mode_payload.get("domains") or {}
    approp = mode_domains.get("appropriateness") if isinstance(mode_domains, Mapping) else None
    return approp if isinstance(approp, Mapping) else None


def _clinical_for_fallback_mode(
    mode_payload: Mapping[str, Any],
    is_facility_path: bool,
    facility_clinical: dict[str, Any] | None,
    *,
    split_version: str = SPLIT_MODEL_VERSION,
) -> dict[str, Any]:
    if is_facility_path and facility_clinical is not None:
        return _copy_facility_clinical_with_screen(facility_clinical, _observed_approp_for_mode(mode_payload))
    if mode_payload.get("clinical_quality") is not None:
        return mode_payload["clinical_quality"]
    method = str(mode_payload.get("score_method") or "").strip().lower()
    reason = "estimated_peer_cohort_only" if method == "estimated" else "no_clinical_quality_evidence"
    is_facility_class = _norm_class(mode_payload.get("provider_class")) == "facility"
    coverage = 0.0 if is_v4_model_version(split_version) and not is_facility_path and not is_facility_class else None
    return unavailable_clinical_quality(reasons=[reason], coverage_0_100=coverage, split_version=split_version)


@dataclass(frozen=True)
class _FallbackEnrichmentState:
    npi: int
    year: int
    provider_class: str | None
    is_facility_path: bool
    facility_clinical: dict[str, Any] | None
    cached_profiles: list[dict[str, Any] | None]
    peer_cost_by_mode: dict[str, dict[str, Any]]
    allow_estimated_fallback: bool
    ctx: SplitEnrichmentContext
    split_version: str = SPLIT_MODEL_VERSION


async def _resolve_fallback_cost_for_mode(
    session: Any,
    state: _FallbackEnrichmentState,
    mode: str,
    mode_payload: Mapping[str, Any],
) -> dict[str, Any]:
    existing_cost = mode_payload.get("cost_efficiency")
    if isinstance(existing_cost, Mapping) and existing_cost.get("source") != "unavailable":
        return dict(existing_cost)
    if str(mode_payload.get("score_method") or "").strip().lower() == "estimated":
        estimated_cost = _cost_efficiency_from_estimated_mode(mode_payload, split_version=state.split_version)
        if estimated_cost.get("source") != "unavailable":
            return estimated_cost
    if mode not in state.peer_cost_by_mode:
        state.peer_cost_by_mode[mode] = await _cost_efficiency_for_materialized_mode(
            session,
            scope=_CostEstimateScope(
                npi=state.npi,
                year=state.year,
                provider_class=state.provider_class,
                cached_profiles=state.cached_profiles,
                allow_estimated_fallback=state.allow_estimated_fallback,
                split_version=state.split_version,
            ),
            mode=mode,
            cost_domain=None,
            ctx=state.ctx,
        )
    return state.peer_cost_by_mode[mode]


@dataclass(frozen=True)
class FallbackSplitRequest:
    """Inputs for split-pillar enrichment on fallback, estimated, or live-override responses."""

    npi: int
    year: int
    selected_mode: str
    selected_payload: dict[str, Any]
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None]
    profile: Mapping[str, Any] | None = None
    allow_estimated_fallback: bool = True
    variants_by_benchmark_mode: Mapping[str, Sequence[dict[str, Any]]] | None = None
    active_model_version: str | None = None


async def _enrich_live_variants(
    session: Any,
    state: _FallbackEnrichmentState,
    variants_by_benchmark_mode: Mapping[str, Sequence[dict[str, Any]]] | None,
) -> None:
    if not variants_by_benchmark_mode:
        return
    for mode, variants in variants_by_benchmark_mode.items():
        for variant_entry in variants:
            if not isinstance(variant_entry, dict):
                continue
            clinical_quality = _clinical_for_fallback_mode(
                variant_entry,
                state.is_facility_path,
                state.facility_clinical,
                split_version=state.split_version,
            )
            cost_efficiency = await _resolve_fallback_cost_for_mode(session, state, mode, variant_entry)
            _attach_split_fields_to_mode(variant_entry, clinical_quality, cost_efficiency)


async def enrich_fallback_or_live_score_modes(
    session: Any,
    *,
    request: FallbackSplitRequest,
    ctx: SplitEnrichmentContext,
) -> None:
    """Attach Care Compare clinical_quality and Medicare cost_efficiency on fallback or live paths."""
    resolved_model_version = (
        request.active_model_version
        or request.selected_payload.get("model_version")
        or await resolve_active_quality_model_version(session, year=request.year, ctx=ctx)
    )
    split_version = split_version_for_model_version(resolved_model_version)
    provider_class = request.selected_payload.get("provider_class") or (request.profile or {}).get("provider_class")
    is_facility_path, facility_clinical = await resolve_facility_clinical_quality(
        session,
        npi=request.npi,
        provider_class=provider_class,
        approp_domain=_observed_approp_for_mode(request.selected_payload),
        ctx=ctx,
        split_version=split_version,
    )
    state = _FallbackEnrichmentState(
        npi=request.npi,
        year=request.year,
        provider_class=provider_class,
        is_facility_path=is_facility_path,
        facility_clinical=facility_clinical,
        cached_profiles=[dict(request.profile)] if request.profile is not None else [],
        peer_cost_by_mode={},
        allow_estimated_fallback=request.allow_estimated_fallback,
        ctx=ctx,
        split_version=split_version,
    )
    mode_entries = _collect_distinct_mode_payloads(
        request.selected_mode, request.selected_payload, request.scores_by_benchmark_mode, ctx.benchmark_mode_order
    )
    for mode, mode_payload in mode_entries:
        clinical_quality = _clinical_for_fallback_mode(
            mode_payload, is_facility_path, facility_clinical, split_version=split_version
        )
        cost_efficiency = await _resolve_fallback_cost_for_mode(session, state, mode, mode_payload)
        _attach_split_fields_to_mode(mode_payload, clinical_quality, cost_efficiency)
    await _enrich_live_variants(session, state, request.variants_by_benchmark_mode)


async def _load_batch_score_meta_for_list(
    session: Any,
    *,
    npis: Sequence[int],
    year: int,
    ctx: SplitEnrichmentContext,
) -> tuple[dict[int, str], dict[int, set[str]], str | None]:
    """Batch-load authoritative provider_class, available benchmark modes, and active model_version."""
    if not npis or not await ctx.is_table_available(session, QUALITY_SCORE_TABLE_NAME):
        return {}, {}, None
    sql_text = (
        f"SELECT npi, benchmark_mode, provider_class, score_method, score_0_100, model_version "
        f"FROM {ctx.schema}.{QUALITY_SCORE_TABLE_NAME} "
        f"WHERE year = :year AND npi = ANY(CAST(:npis AS bigint[]))"
    )
    score_rows = await _safe_fetchall(session, sql_text, {"year": year, "npis": list(npis)}, ctx.row_to_dict)
    class_by_npi: dict[int, str] = {}
    modes_by_npi: dict[int, set[str]] = {}
    detected_version: str | None = None
    for score_entry in score_rows:
        if detected_version is None:
            raw_ver = str(score_entry.get("model_version") or "").strip()
            if raw_ver:
                detected_version = raw_ver
        npi_val = _to_int(score_entry.get("npi"))
        if npi_val is None:
            continue
        pclass = _norm_class(score_entry.get("provider_class"))
        if pclass and npi_val not in class_by_npi:
            class_by_npi[npi_val] = pclass
        mode = str(score_entry.get("benchmark_mode") or "").strip().lower()
        method = str(score_entry.get("score_method") or "direct").strip().lower()
        if mode in _BENCHMARK_MODE_ORDER and score_entry.get("score_0_100") is not None and method != "unavailable":
            modes_by_npi.setdefault(npi_val, set()).add(mode)
    return class_by_npi, modes_by_npi, detected_version


async def _load_batch_domains_for_list(
    session: Any,
    *,
    npis: Sequence[int],
    year: int,
    ctx: SplitEnrichmentContext,
) -> dict[int, dict[str, dict[str, dict[str, Any]]]]:
    if not npis or not await ctx.is_table_available(session, QUALITY_DOMAIN_TABLE_NAME):
        return {}
    sql_text = (
        f"SELECT npi, benchmark_mode, domain, risk_ratio, score_0_100, evidence_n, "
        f"log_risk_ratio, log_variance, shrinkage_reliability, measure_count "
        f"FROM {ctx.schema}.{QUALITY_DOMAIN_TABLE_NAME} "
        f"WHERE year = :year AND npi = ANY(CAST(:npis AS bigint[]))"
    )
    domain_rows = await _safe_fetchall(session, sql_text, {"year": year, "npis": list(npis)}, ctx.row_to_dict)
    by_npi: dict[int, dict[str, dict[str, dict[str, Any]]]] = {}
    for domain_entry in domain_rows:
        npi_val = _to_int(domain_entry.get("npi"))
        mode = str(domain_entry.get("benchmark_mode") or "").strip().lower()
        domain_name = str(domain_entry.get("domain") or "").strip().lower()
        if (
            npi_val is not None
            and mode in _BENCHMARK_MODE_ORDER
            and domain_name in {"cost", "appropriateness", "effectiveness"}
        ):
            by_npi.setdefault(npi_val, {}).setdefault(mode, {})[domain_name] = domain_entry
    return by_npi


async def _load_batch_qpp_measures_for_list(
    session: Any,
    *,
    npis: Sequence[int],
    year: int,
    ctx: SplitEnrichmentContext,
    split_version: str = SPLIT_MODEL_VERSION,
) -> tuple[dict[int, dict[str, tuple[float | None, float | None]]], bool]:
    if not npis or not await ctx.is_table_available(session, QUALITY_MEASURE_TABLE_NAME):
        return {}, False
    measure_id = _qpp_measure_id_for_split_version(split_version)
    sql_text = (
        f"SELECT npi, benchmark_mode, observed, target "
        f"FROM {ctx.schema}.{QUALITY_MEASURE_TABLE_NAME} "
        f"WHERE year = :year AND domain = 'effectiveness' AND measure_id = :measure_id "
        f"  AND npi = ANY(CAST(:npis AS bigint[])) "
        f"ORDER BY npi ASC, benchmark_mode ASC, measure_id ASC"
    )
    measure_rows = await _safe_fetchall(
        session,
        sql_text,
        {"year": year, "measure_id": measure_id, "npis": list(npis)},
        ctx.row_to_dict,
    )
    by_npi: dict[int, dict[str, tuple[float | None, float | None]]] = {}
    for measure_entry in measure_rows:
        npi_val = _to_int(measure_entry.get("npi"))
        mode = str(measure_entry.get("benchmark_mode") or "").strip().lower()
        if npi_val is not None and mode in _BENCHMARK_MODE_ORDER:
            by_npi.setdefault(npi_val, {}).setdefault(
                mode, (_finite_float(measure_entry.get("observed")), _finite_float(measure_entry.get("target")))
            )
    return by_npi, True


async def _load_batch_peer_costs_for_list(
    session: Any,
    *,
    npis: Sequence[int],
    year: int,
    mode_by_npi: Mapping[int, str],
    ctx: SplitEnrichmentContext,
) -> dict[int, tuple[float | None, float | None]]:
    """Batch-resolve peer_estimated Medicare cost for page clinicians lacking observed cost domain."""
    if not npis or not await ctx.is_table_available(session, QUALITY_FEATURE_TABLE_NAME):
        return {}
    if not await ctx.is_table_available(session, QUALITY_PEER_TARGET_TABLE_NAME):
        return {}
    feature_sql = (
        f"SELECT npi, state, zip5, provider_class, location_source, has_enrollment, "
        f"has_medicare_claims, specialty_key, taxonomy_code, taxonomy_classification "
        f"FROM {ctx.schema}.{QUALITY_FEATURE_TABLE_NAME} "
        f"WHERE year = :year AND npi = ANY(CAST(:npis AS bigint[]))"
    )
    feature_rows = await _safe_fetchall(session, feature_sql, {"year": year, "npis": list(npis)}, ctx.row_to_dict)
    profiles_by_npi: dict[int, dict[str, Any]] = {}
    for feature_entry in feature_rows:
        npi_val = _to_int(feature_entry.get("npi"))
        if npi_val is not None:
            profiles_by_npi[npi_val] = _normalize_cost_profile(feature_entry, ctx)
    if not profiles_by_npi:
        return {}

    peer_by_npi: dict[int, tuple[float | None, float | None]] = {}
    memo_by_key: dict[
        tuple[str, str | None, str | None, str | None, str | None, str], tuple[float | None, float | None]
    ] = {}
    for npi_val, profile_dict in profiles_by_npi.items():
        if profile_dict["provider_class"] == "facility":
            continue
        mode = mode_by_npi.get(npi_val, "national")
        lookup_key = (
            mode,
            profile_dict["specialty_key"],
            profile_dict["taxonomy_code"],
            profile_dict["state_key"],
            profile_dict["zip5"],
            profile_dict["provider_class"],
        )
        if lookup_key not in memo_by_key:
            memo_by_key[lookup_key] = await load_peer_estimated_cost_for_mode(
                session, profile=profile_dict, year=year, mode=mode, ctx=ctx
            )
        peer_by_npi[npi_val] = memo_by_key[lookup_key]
    return peer_by_npi


def _select_list_mode_for_npi(
    requested_mode: str | None,
    available_modes: set[str],
    domain_modes: Mapping[str, Any],
    mode_order: tuple[str, ...],
) -> str:
    if requested_mode in mode_order:
        return requested_mode
    for candidate_mode in mode_order:
        if candidate_mode in available_modes:
            return candidate_mode
    for candidate_mode in mode_order:
        if candidate_mode in domain_modes:
            return candidate_mode
    return "national"


@dataclass(frozen=True)
class _ListSplitBatchData:
    mode_by_npi: Mapping[int, str]
    class_by_npi: Mapping[int, str]
    domains_by_npi: Mapping[int, Mapping[str, Mapping[str, Mapping[str, Any]]]]
    entity_by_npi: Mapping[int, int | None]
    qpp_by_npi: Mapping[int, Mapping[str, tuple[float | None, float | None]]]
    has_measure_table: bool
    links_by_npi: Mapping[int, Sequence[Mapping[str, Any]]]
    measures_by_ccn: Mapping[tuple[str, str], Sequence[Mapping[str, Any]]]
    peer_cost_by_npi: Mapping[int, tuple[float | None, float | None]]
    split_version: str = SPLIT_MODEL_VERSION
    v50_clin_by_npi: Mapping[int, Mapping[str, Any]] | None = None


def _summarize_list_entry_split_pillars(
    entry: dict[str, Any],
    batch_data: _ListSplitBatchData,
) -> None:
    npi_val = _to_int(entry.get("npi"))
    if npi_val is None:
        entry["clinical_quality"] = summarize_clinical_quality(None)
        entry["cost_efficiency"] = summarize_cost_efficiency(None)
        return
    mode = batch_data.mode_by_npi.get(npi_val, "national")
    raw_by_mode = batch_data.domains_by_npi.get(npi_val) or {}
    mode_domains = raw_by_mode.get(mode) or {}
    entity_type = batch_data.entity_by_npi.get(npi_val)
    pclass = batch_data.class_by_npi.get(npi_val) or entry.get("provider_class")
    linked = batch_data.links_by_npi.get(npi_val) or ()
    is_facility_path, fail_reason = _classify_care_compare_path(entity_type, pclass, bool(linked))
    if is_facility_path:
        screen = format_utilization_screen(mode_domains.get("appropriateness"))
        clinical_full = (
            unavailable_clinical_quality(
                reasons=[fail_reason], utilization_screen=screen, split_version=batch_data.split_version
            )
            if fail_reason is not None
            else compute_care_compare_clinical_quality(
                linked,
                measures_by_ccn=batch_data.measures_by_ccn,
                utilization_screen=screen,
                split_version=batch_data.split_version,
            )
        )
    else:
        v50_meta = (
            (batch_data.v50_clin_by_npi or {}).get(npi_val) if is_v50_model_version(batch_data.split_version) else None
        )
        clinical_full = _clinical_for_materialized_mode(
            mode,
            raw_by_mode,
            batch_data.qpp_by_npi.get(npi_val) or {},
            False,
            None,
            split_version=batch_data.split_version,
            v50_clin_meta=v50_meta,
        )
    cost_dom = mode_domains.get("cost")
    est_rr, est_conf = batch_data.peer_cost_by_npi.get(npi_val, (None, None))
    cost_full = compute_medicare_cost_efficiency(
        cost_dom,
        peer_estimated_rr=est_rr,
        peer_estimated_confidence=est_conf,
        split_version=batch_data.split_version,
    )
    entry["clinical_quality"] = summarize_clinical_quality(clinical_full)
    entry["cost_efficiency"] = summarize_cost_efficiency(cost_full)


def _list_npis_needing_peer_cost(
    npis: Sequence[int],
    mode_by_npi: Mapping[int, str],
    domains_by_npi: Mapping[int, Mapping[str, Mapping[str, Mapping[str, Any]]]],
    class_by_npi: Mapping[int, str],
) -> list[int]:
    candidate_npis: list[int] = []
    for npi_val in npis:
        if class_by_npi.get(npi_val) == "facility":
            continue
        mode_doms = (domains_by_npi.get(npi_val) or {}).get(mode_by_npi.get(npi_val, "national")) or {}
        if not is_valid_domain_stats(mode_doms.get("cost")) and "effectiveness" in mode_doms:
            candidate_npis.append(npi_val)
    return candidate_npis


async def _load_list_care_compare_batch(
    session: Any,
    *,
    npis: Sequence[int],
    entity_by_npi: Mapping[int, int | None],
    class_by_npi: Mapping[int, str],
    ctx: SplitEnrichmentContext,
) -> tuple[dict[int, list[dict[str, Any]]], dict[tuple[str, str], list[dict[str, Any]]]]:
    cc_candidate_npis = [npi_val for npi_val in npis if entity_by_npi.get(npi_val) != 1]
    links_by_npi = await _load_care_compare_links_by_npi(session, cc_candidate_npis, ctx) if cc_candidate_npis else {}
    ccn_pairs = [
        (str(link_entry.get("facility_type") or "").strip().lower(), str(link_entry.get("medicare_ccn") or "").strip())
        for npi_val, link_group in links_by_npi.items()
        if entity_by_npi.get(npi_val) == 2 and class_by_npi.get(npi_val) != "clinician"
        for link_entry in link_group[:_MAX_MULTI_CCN_HYDRATE]
        if link_entry.get("facility_type") and link_entry.get("medicare_ccn")
    ]
    measures_by_ccn = await _load_care_compare_measures_by_ccn(session, ccn_pairs, ctx) if ccn_pairs else {}
    return links_by_npi, measures_by_ccn


def _clear_list_split_pillars(provider_items: list[dict[str, Any]]) -> None:
    for entry in provider_items:
        entry["clinical_quality"] = summarize_clinical_quality(None)
        entry["cost_efficiency"] = summarize_cost_efficiency(None)


async def _load_list_qpp_or_v50(
    session: Any,
    *,
    npis: list[int],
    eff_npis: list[int],
    year: int,
    split_version: str,
    ctx: SplitEnrichmentContext,
) -> tuple[dict[int, dict[str, tuple[float | None, float | None]]], bool, dict[int, dict[str, Any]] | None]:
    if is_v50_model_version(split_version):
        v50_clin_by_npi = await load_v50_batch_clinical_measures(
            session,
            npis=npis,
            year=year,
            schema=ctx.schema,
            is_table_available=ctx.is_table_available,
            safe_fetchall=_safe_fetchall,
            row_to_dict=ctx.row_to_dict,
            measure_table=QUALITY_MEASURE_TABLE_NAME,
        )
        qpp_by_npi = {npi_val: meta["qpp_by_mode"] for npi_val, meta in v50_clin_by_npi.items()}
        return qpp_by_npi, True, v50_clin_by_npi
    qpp_by_npi, has_measure_table = await _load_batch_qpp_measures_for_list(
        session, npis=eff_npis, year=year, ctx=ctx, split_version=split_version
    )
    return qpp_by_npi, has_measure_table, None


async def _has_list_split_sources(
    session: Any,
    domains_by_npi: Mapping[int, Any],
    split_version: str,
    ctx: SplitEnrichmentContext,
) -> bool:
    if domains_by_npi:
        return True
    if is_v50_model_version(split_version) and await ctx.is_table_available(session, QUALITY_MEASURE_TABLE_NAME):
        return True
    return await ctx.is_table_available(session, CARE_COMPARE_NPI_LINK_TABLE)


async def _load_list_split_batch_data(
    session: Any,
    *,
    npis: list[int],
    year: int,
    benchmark_mode: str | None,
    ctx: SplitEnrichmentContext,
) -> _ListSplitBatchData | None:
    """Batch-load domains, QPP measures, Care Compare links, and peer costs for provider list rows."""
    class_by_npi, modes_by_npi, detected_version = await _load_batch_score_meta_for_list(
        session, npis=npis, year=year, ctx=ctx
    )
    split_version = split_version_for_model_version(
        detected_version or await resolve_active_quality_model_version(session, year=year, ctx=ctx)
    )
    domains_by_npi = await _load_batch_domains_for_list(session, npis=npis, year=year, ctx=ctx)
    if not await _has_list_split_sources(session, domains_by_npi, split_version, ctx):
        return None
    requested_mode = benchmark_mode if benchmark_mode in ctx.benchmark_mode_order else None
    mode_by_npi = {
        npi_val: _select_list_mode_for_npi(
            requested_mode, modes_by_npi.get(npi_val, set()), domains_by_npi.get(npi_val, {}), ctx.benchmark_mode_order
        )
        for npi_val in npis
    }
    entity_by_npi = await _load_nppes_entity_types(session, npis, ctx)
    eff_npis = [
        npi_val
        for npi_val, mode_map in domains_by_npi.items()
        if any("effectiveness" in mode_doms for mode_doms in mode_map.values())
    ]
    qpp_by_npi, has_measure_table, v50_clin_by_npi = await _load_list_qpp_or_v50(
        session, npis=npis, eff_npis=eff_npis, year=year, split_version=split_version, ctx=ctx
    )
    links_by_npi, measures_by_ccn = await _load_list_care_compare_batch(
        session, npis=npis, entity_by_npi=entity_by_npi, class_by_npi=class_by_npi, ctx=ctx
    )
    peer_cost_by_npi = await _load_batch_peer_costs_for_list(
        session,
        npis=_list_npis_needing_peer_cost(npis, mode_by_npi, domains_by_npi, class_by_npi),
        year=year,
        mode_by_npi=mode_by_npi,
        ctx=ctx,
    )
    return _ListSplitBatchData(
        mode_by_npi,
        class_by_npi,
        domains_by_npi,
        entity_by_npi,
        qpp_by_npi,
        has_measure_table,
        links_by_npi,
        measures_by_ccn,
        peer_cost_by_npi,
        split_version,
        v50_clin_by_npi,
    )


async def enrich_provider_list_split_pillars(
    session: Any,
    *,
    provider_items: list[dict[str, Any]],
    year: int,
    benchmark_mode: str | None,
    ctx: SplitEnrichmentContext,
) -> None:
    """Batch-attach compact clinical_quality and cost_efficiency summaries onto provider list rows."""
    npis = sorted({npi_val for entry in provider_items if (npi_val := _to_int(entry.get("npi"))) is not None})
    if not provider_items or not npis:
        return
    batch_data = await _load_list_split_batch_data(
        session, npis=npis, year=year, benchmark_mode=benchmark_mode, ctx=ctx
    )
    if batch_data is None:
        _clear_list_split_pillars(provider_items)
        return
    for entry in provider_items:
        _summarize_list_entry_split_pillars(entry, batch_data)
