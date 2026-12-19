# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Rolling-safe v5.0 API loaders for episode profiles, affiliated facilities, data recency, and clinical outcomes."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any

import sanic
from sqlalchemy import text

from api.provider_quality_scoring import _is_missing_schema_object_error, _optional_query_savepoint
from process.provider_quality_parts.scoring_math import (
    CLIN_EC_480_MEASURE_ID_V50,
    CLIN_GRP_ADMIN_MEASURE_ID_V50,
    QPP_MEASURE_ID_V50,
)
from process.provider_quality_parts.v50_catalog import match_episode_keys_for_codes

EPISODE_PROFILE_TABLE_NAME = "pricing_provider_episode_profile"
FACILITY_AFFILIATION_TABLE_NAME = "pricing_provider_facility_affiliation"
QUALITY_FEATURE_TABLE_NAME = "pricing_provider_quality_feature"
QUALITY_MEASURE_TABLE_NAME = "pricing_provider_quality_measure"

_BENCHMARK_MODE_ORDER = ("zip", "state", "national")


def _finite_float(raw_value: Any) -> float | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _to_int(raw_value: Any) -> int | None:
    parsed = _finite_float(raw_value)
    return int(parsed) if parsed is not None else None


def _format_episode_profile_row(
    entry: Mapping[str, Any],
    matched_keys: set[str],
) -> dict[str, Any]:
    ep_key = str(entry.get("episode_key") or "").strip()
    attr_scope = str(entry.get("attribution_scope") or "").strip() or "experience_only"
    # Governance invariant: cost_level ($..$$$$$) is exposed ONLY for individual attribution.
    cost_level = entry.get("cost_level") if attr_scope == "individual" else None
    return {
        "episode_key": ep_key,
        "episode_label": entry.get("episode_label"),
        "episode_category": entry.get("episode_category"),
        "attribution_scope": attr_scope,
        "cost_score_0_100": _finite_float(entry.get("cost_score_0_100")),
        "cost_level": cost_level,
        "cost_risk_ratio": _finite_float(entry.get("cost_risk_ratio")),
        "cost_patient_count": _to_int(entry.get("cost_patient_count")),
        "complication_score_0_100": _finite_float(entry.get("complication_score_0_100")),
        "complication_rate": _finite_float(entry.get("complication_rate")),
        "complication_patient_count": _to_int(entry.get("complication_patient_count")),
        "cms_volume_count_display": entry.get("cms_volume_count_display"),
        "cms_volume_percentile": _finite_float(entry.get("cms_volume_percentile")),
        "partb_service_count": _finite_float(entry.get("partb_service_count")),
        "partb_non_facility_share": _finite_float(entry.get("partb_non_facility_share")),
        "org_pac_id": entry.get("org_pac_id"),
        "org_member_count": _to_int(entry.get("org_member_count")),
        "performance_year": _to_int(entry.get("performance_year")),
        "matched_requested_code": ep_key in matched_keys,
    }


def _format_affiliated_facility_row(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "medicare_ccn": entry.get("medicare_ccn"),
        "facility_name": entry.get("facility_name"),
        "facility_type": entry.get("facility_type"),
        "city": entry.get("city"),
        "state": entry.get("state"),
        "overall_star_rating": _finite_float(entry.get("overall_star_rating")),
        "measures_better": _to_int(entry.get("measures_better")),
        "measures_same": _to_int(entry.get("measures_same")),
        "measures_worse": _to_int(entry.get("measures_worse")),
    }


async def _load_episode_profiles(
    session: Any,
    *,
    npi: int,
    year: int,
    schema: str,
    matched_keys: set[str],
    is_table_available: Any,
    safe_fetchall: Any,
    row_to_dict: Any,
) -> list[dict[str, Any]]:
    if not await is_table_available(session, EPISODE_PROFILE_TABLE_NAME):
        return []
    ep_rows = await safe_fetchall(
        session,
        f"SELECT episode_key, episode_label, episode_category, attribution_scope, "
        f"cost_score_0_100, cost_level, cost_risk_ratio, cost_patient_count, "
        f"complication_score_0_100, complication_rate, complication_patient_count, "
        f"cms_volume_count_display, cms_volume_percentile, partb_service_count, "
        f"partb_non_facility_share, org_pac_id, org_member_count, performance_year "
        f"FROM {schema}.{EPISODE_PROFILE_TABLE_NAME} "
        f"WHERE npi = :npi AND year = :year "
        f"ORDER BY CASE attribution_scope WHEN 'individual' THEN 1 WHEN 'group_practice' THEN 2 ELSE 3 END ASC, "
        f"episode_key ASC",
        {"npi": npi, "year": year},
        row_to_dict,
    )
    return [_format_episode_profile_row(entry, matched_keys) for entry in ep_rows]


async def _load_affiliated_facilities(
    session: Any,
    *,
    npi: int,
    year: int,
    schema: str,
    is_table_available: Any,
    safe_fetchall: Any,
    row_to_dict: Any,
) -> list[dict[str, Any]]:
    if not await is_table_available(session, FACILITY_AFFILIATION_TABLE_NAME):
        return []
    aff_rows = await safe_fetchall(
        session,
        f"SELECT medicare_ccn, facility_name, facility_type, city, state, "
        f"overall_star_rating, measures_better, measures_same, measures_worse "
        f"FROM {schema}.{FACILITY_AFFILIATION_TABLE_NAME} "
        f"WHERE npi = :npi AND year = :year "
        f"ORDER BY affiliation_rank ASC, medicare_ccn ASC LIMIT 5",
        {"npi": npi, "year": year},
        row_to_dict,
    )
    return [_format_affiliated_facility_row(entry) for entry in aff_rows]


async def _load_data_recency(
    session: Any,
    *,
    npi: int,
    year: int,
    schema: str,
    is_table_available: Any,
    safe_fetchall: Any,
    row_to_dict: Any,
) -> str | None:
    if not await is_table_available(session, QUALITY_FEATURE_TABLE_NAME):
        return None
    feat_rows = await safe_fetchall(
        session,
        f"SELECT is_prior_year_carry_forward FROM {schema}.{QUALITY_FEATURE_TABLE_NAME} "
        f"WHERE npi = :npi AND year = :year LIMIT 1",
        {"npi": npi, "year": year},
        row_to_dict,
    )
    if feat_rows and feat_rows[0].get("is_prior_year_carry_forward") is not None:
        return "prior_year_carry_forward" if bool(feat_rows[0]["is_prior_year_carry_forward"]) else "current_year"
    return None


async def load_v50_provider_enrichment(
    session: Any,
    *,
    npi: int,
    year: int,
    schema: str,
    requested_procedure_codes: Sequence[tuple[str, str] | str],
    is_table_available: Any,
    safe_fetchall: Any,
    row_to_dict: Any,
) -> dict[str, Any]:
    """Load additive v5.0 episode_profiles, affiliated_facilities, and data_recency safely."""
    enrichment_map: dict[str, Any] = {}
    matched_keys = set(match_episode_keys_for_codes(requested_procedure_codes))
    formatted_eps = await _load_episode_profiles(
        session,
        npi=npi,
        year=year,
        schema=schema,
        matched_keys=matched_keys,
        is_table_available=is_table_available,
        safe_fetchall=safe_fetchall,
        row_to_dict=row_to_dict,
    )
    if formatted_eps:
        enrichment_map["episode_profiles"] = formatted_eps
        matched_eps = [ep for ep in formatted_eps if ep["matched_requested_code"]]
        if matched_eps:
            enrichment_map["matched_episode_profiles"] = matched_eps

    facilities = await _load_affiliated_facilities(
        session,
        npi=npi,
        year=year,
        schema=schema,
        is_table_available=is_table_available,
        safe_fetchall=safe_fetchall,
        row_to_dict=row_to_dict,
    )
    if facilities:
        enrichment_map["affiliated_facilities"] = facilities

    recency = await _load_data_recency(
        session,
        npi=npi,
        year=year,
        schema=schema,
        is_table_available=is_table_available,
        safe_fetchall=safe_fetchall,
        row_to_dict=row_to_dict,
    )
    if recency is not None:
        enrichment_map["data_recency"] = recency
    return enrichment_map


def _parse_v50_eff_measure_rows(
    entries: Sequence[Mapping[str, Any]],
) -> tuple[
    dict[str, tuple[float | None, float | None]],
    set[str],
    dict[str, str],
    dict[str, dict[str, Any]],
]:
    qpp_by_mode: dict[str, tuple[float | None, float | None]] = {}
    ec480_modes: set[str] = set()
    attr_by_mode: dict[str, str] = {}
    grp_clin_by_mode: dict[str, dict[str, Any]] = {}
    for entry in entries:
        mode = str(entry.get("benchmark_mode") or "").strip().lower()
        if mode not in _BENCHMARK_MODE_ORDER:
            continue
        mid = str(entry.get("measure_id") or "").strip()
        scope = str(entry.get("attribution_scope") or "").strip().lower()
        if mid == QPP_MEASURE_ID_V50:
            qpp_by_mode.setdefault(mode, (_finite_float(entry.get("observed")), _finite_float(entry.get("target"))))
            if scope and mode not in attr_by_mode:
                attr_by_mode[mode] = scope
        elif mid == CLIN_EC_480_MEASURE_ID_V50:
            ec480_modes.add(mode)
            attr_by_mode[mode] = "individual"
        elif mid == CLIN_GRP_ADMIN_MEASURE_ID_V50 and mode not in grp_clin_by_mode:
            grp_clin_by_mode[mode] = dict(entry)
    return qpp_by_mode, ec480_modes, attr_by_mode, grp_clin_by_mode


async def _fetch_v50_measures(
    session: Any,
    sql_v50: str,
    sql_fallback: str,
    query_params: dict[str, Any],
    row_to_dict: Any,
) -> list[dict[str, Any]]:
    """Query v5.0 measure columns and fall back cleanly on pre-migration v4.1 schemas."""
    try:
        async with _optional_query_savepoint(session):
            res = await session.execute(text(sql_v50), query_params)
            raw_rows = res.all() if hasattr(res, "all") else list(res)
            return [row_to_dict(item) for item in raw_rows]
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
    try:
        async with _optional_query_savepoint(session):
            res = await session.execute(text(sql_fallback), query_params)
            raw_rows = res.all() if hasattr(res, "all") else list(res)
            return [row_to_dict(item) for item in raw_rows]
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if _is_missing_schema_object_error(error):
            return []
        raise


def _v50_measure_queries(schema: str, measure_table: str, *, batch: bool) -> tuple[str, str]:
    npi_col = "npi, " if batch else ""
    npi_pred = "npi = ANY(CAST(:npis AS bigint[]))" if batch else "npi = :npi"
    order_by = "npi ASC, benchmark_mode ASC, measure_id ASC" if batch else "benchmark_mode ASC, measure_id ASC"
    sql_v50 = (
        f"SELECT {npi_col}benchmark_mode, measure_id, domain, observed, target, log_risk_ratio, "
        f"log_variance, shrinkage_reliability, attribution_scope, raw_cms_rate "
        f"FROM {schema}.{measure_table} "
        f"WHERE {npi_pred} AND year = :year AND domain IN ('effectiveness', 'effectiveness_group') "
        f"  AND measure_id IN (:qpp_id, :ec480_id, :grp_id) ORDER BY {order_by}"
    )
    sql_fallback = (
        f"SELECT {npi_col}benchmark_mode, measure_id, domain, observed, target, log_risk_ratio, "
        f"log_variance, shrinkage_reliability "
        f"FROM {schema}.{measure_table} "
        f"WHERE {npi_pred} AND year = :year AND domain = 'effectiveness' "
        f"  AND measure_id IN (:qpp_id, :ec480_id, :grp_id) ORDER BY {order_by}"
    )
    return sql_v50, sql_fallback


async def load_v50_clinical_measures(
    session: Any,
    *,
    npi: int,
    year: int,
    schema: str,
    is_table_available: Any,
    safe_fetchall: Any,
    row_to_dict: Any,
    measure_table: str = QUALITY_MEASURE_TABLE_NAME,
) -> dict[str, Any]:
    """Load v5.0 effectiveness and group-clinical measure metadata for one NPI."""
    _ = safe_fetchall
    empty_map: dict[str, Any] = {"qpp_by_mode": {}, "ec480_modes": set(), "attr_by_mode": {}, "grp_clin_by_mode": {}}
    if not await is_table_available(session, measure_table):
        return empty_map
    sql_v50, sql_fallback = _v50_measure_queries(schema, measure_table, batch=False)
    params_by_name = {
        "npi": npi,
        "year": year,
        "qpp_id": QPP_MEASURE_ID_V50,
        "ec480_id": CLIN_EC_480_MEASURE_ID_V50,
        "grp_id": CLIN_GRP_ADMIN_MEASURE_ID_V50,
    }
    measure_rows = await _fetch_v50_measures(session, sql_v50, sql_fallback, params_by_name, row_to_dict)
    qpp_by_mode, ec480_modes, attr_by_mode, grp_clin_by_mode = _parse_v50_eff_measure_rows(measure_rows)
    return {
        "qpp_by_mode": qpp_by_mode,
        "ec480_modes": ec480_modes,
        "attr_by_mode": attr_by_mode,
        "grp_clin_by_mode": grp_clin_by_mode,
    }


async def load_v50_batch_clinical_measures(
    session: Any,
    *,
    npis: Sequence[int],
    year: int,
    schema: str,
    is_table_available: Any,
    safe_fetchall: Any,
    row_to_dict: Any,
    measure_table: str = QUALITY_MEASURE_TABLE_NAME,
) -> dict[int, dict[str, Any]]:
    """Batch-load v5.0 clinical measure metadata for provider list split summaries."""
    _ = safe_fetchall
    if not npis or not await is_table_available(session, measure_table):
        return {}
    sql_v50, sql_fallback = _v50_measure_queries(schema, measure_table, batch=True)
    measure_rows = await _fetch_v50_measures(
        session,
        sql_v50,
        sql_fallback,
        {
            "year": year,
            "qpp_id": QPP_MEASURE_ID_V50,
            "ec480_id": CLIN_EC_480_MEASURE_ID_V50,
            "grp_id": CLIN_GRP_ADMIN_MEASURE_ID_V50,
            "npis": list(npis),
        },
        row_to_dict,
    )
    rows_by_npi: dict[int, list[Mapping[str, Any]]] = {}
    for measure_row in measure_rows:
        npi_val = _to_int(measure_row.get("npi"))
        if npi_val is not None:
            rows_by_npi.setdefault(npi_val, []).append(measure_row)
    clinical_by_npi: dict[int, dict[str, Any]] = {}
    for npi_val, npi_rows in rows_by_npi.items():
        qpp_m, ec_m, attr_m, grp_m = _parse_v50_eff_measure_rows(npi_rows)
        clinical_by_npi[npi_val] = {
            "qpp_by_mode": qpp_m,
            "ec480_modes": ec_m,
            "attr_by_mode": attr_m,
            "grp_clin_by_mode": grp_m,
        }
    return clinical_by_npi
