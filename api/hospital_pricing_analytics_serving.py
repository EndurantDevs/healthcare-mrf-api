# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""O(1) cached serving layer for pre-aggregated hospital pricing analytics."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import json
import os
import re
import time
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import text

from api.hospital_price_request import HospitalPriceInvalidRequestError
from api.serving_epochs import hospital_pricing_analytics_epoch_digest
from process.hospital_pricing_analytics import (
    ANALYTICS_SCHEMA_VERSION,
    PROCEDURE_SUMMARY_TABLE,
    REPORT_BENCHMARKS_KEY,
    REPORT_METRO_DISPERSION_KEY,
    REPORT_RATE_QUALITY_KEY,
    REPORT_SUMMARY_TABLE,
)
from process.hospital_pricing_metros import US_STATE_CODES_51
from process.hospital_pricing_quality import DEFAULT_MAX_FACT_BLOCKS_PER_VERSION

_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}\Z")
_PROCEDURE_CODE_RE = re.compile(r"[A-Z0-9-]{4,10}\Z")
_ALLOWED_CODE_TYPES = frozenset({"CPT", "HCPCS"})
_CACHE_TTL_ENV = "HLTHPRT_HOSPITAL_PRICING_ANALYTICS_CACHE_TTL_SECONDS"
_DEFAULT_CACHE_TTL_SECONDS = 60.0
_UNMATERIALIZED_CACHE_TTL_SECONDS = 5.0
_REPORT_CACHE_MAX_ENTRIES = 32
_PROCEDURE_CACHE_MAX_ENTRIES = 256
_UTC_TS_FORMAT = 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
_READ_ONLY_SQL = text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")

_CacheKey = tuple[Any, ...]
_ANALYTICS_CACHE: OrderedDict[_CacheKey, tuple[float, dict[str, Any]]] = OrderedDict()
_INFLIGHT_LOCKS_BY_KEY: OrderedDict[tuple[int, _CacheKey], asyncio.Lock] = OrderedDict()
_CACHE_STATE_BY_KEY: dict[str, int] = {"generation": 0}


@dataclass(frozen=True, slots=True)
class ProcedureAnalyticsQuery:
    """Validated query parameters for GET /analytics/procedures."""

    code_type: str
    code: str
    state: str | None


def validate_procedure_analytics_query(values_by_field: Mapping[str, str]) -> ProcedureAnalyticsQuery:
    """Validate strict query parameters for procedure pricing summary lookups."""
    code_type = values_by_field.get("code_type", "CPT")
    if type(code_type) is not str or code_type not in _ALLOWED_CODE_TYPES:
        raise HospitalPriceInvalidRequestError("hospital pricing analytics code_type is invalid")
    code = values_by_field.get("code")
    if type(code) is not str or _PROCEDURE_CODE_RE.fullmatch(code) is None:
        raise HospitalPriceInvalidRequestError("hospital pricing analytics code is invalid")
    state = values_by_field.get("state")
    if state is not None and (type(state) is not str or state not in US_STATE_CODES_51):
        raise HospitalPriceInvalidRequestError("hospital pricing analytics state is invalid")
    return ProcedureAnalyticsQuery(code_type=code_type, code=code, state=state)


def _resolve_db_schema(db_schema: str | None = None) -> str:
    candidate = (db_schema or os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf").strip()
    if _IDENTIFIER_RE.fullmatch(candidate) is None:
        raise ValueError("Database schema identifier is invalid")
    return candidate


def _qualified(schema_name: str, table_name: str) -> str:
    if _IDENTIFIER_RE.fullmatch(schema_name) is None or _IDENTIFIER_RE.fullmatch(table_name) is None:
        raise ValueError("Relation identifier is invalid")
    return f'"{schema_name}"."{table_name}"'


def _cache_ttl_seconds() -> float:
    raw = os.getenv(_CACHE_TTL_ENV)
    if raw is None or not raw.strip():
        return _DEFAULT_CACHE_TTL_SECONDS
    try:
        return max(0.0, float(raw))
    except ValueError:
        return _DEFAULT_CACHE_TTL_SECONDS


def _session_bind_id(session: Any) -> int | None:
    bind_getter = getattr(session, "get_bind", None)
    if not callable(bind_getter):
        return None
    try:
        bind = bind_getter()
    except Exception:
        return None
    if bind is None:
        return None
    engine = getattr(bind, "sync_engine", None) or getattr(bind, "engine", None) or bind
    resolved = getattr(engine, "sync_engine", None) or engine
    return id(resolved)


def _format_utc(raw_timestamp: Any) -> str | None:
    if raw_timestamp is None:
        return None
    if isinstance(raw_timestamp, datetime):
        utc_dt = (
            raw_timestamp.replace(tzinfo=timezone.utc)
            if raw_timestamp.tzinfo is None
            else raw_timestamp.astimezone(timezone.utc)
        )
        return utc_dt.isoformat().replace("+00:00", "Z")
    if isinstance(raw_timestamp, str) and raw_timestamp.strip():
        return raw_timestamp.strip()
    return None


def _float_or_none(raw_number: Any) -> float | None:
    if raw_number is None or isinstance(raw_number, bool):
        return None
    if isinstance(raw_number, (int, float, Decimal)):
        return float(raw_number)
    return float(raw_number)


async def _can_select(session: Any, schema_name: str, table_name: str) -> bool:
    if _IDENTIFIER_RE.fullmatch(schema_name) is None or _IDENTIFIER_RE.fullmatch(table_name) is None:
        return False
    probe = await session.execute(
        text("SELECT to_regclass(:rel) IS NOT NULL AND has_table_privilege(current_user, to_regclass(:rel), 'SELECT')"),
        {"rel": _qualified(schema_name, table_name)},
    )
    return probe.scalar() is True


@contextlib.asynccontextmanager
async def _read_only_snapshot(session: Any):
    begin_fn = getattr(session, "begin", None)
    in_tx_fn = getattr(session, "in_transaction", None)
    is_in_tx = bool(in_tx_fn()) if callable(in_tx_fn) else False
    if callable(begin_fn) and not is_in_tx:
        async with begin_fn():
            await session.execute(_READ_ONLY_SQL)
            yield
        return
    yield


async def _read_snapshot_analytics_epoch(session: Any, resolved_db: str) -> str:
    """Compute the canonical hospital_pricing_analytics epoch inside the active read snapshot."""
    if not await _can_select(session, resolved_db, REPORT_SUMMARY_TABLE):
        return "unmaterialized"
    report_table = _qualified(resolved_db, REPORT_SUMMARY_TABLE)
    epoch_record = (
        (
            await session.execute(
                text(
                    "SELECT count(*)::bigint AS report_count, "
                    f"to_char(max(updated_at) AT TIME ZONE 'UTC', '{_UTC_TS_FORMAT}') AS max_updated_at "
                    f"FROM {report_table}"
                )
            )
        )
        .mappings()
        .first()
    )
    if epoch_record is None:
        return "unmaterialized"
    report_count = int(epoch_record.get("report_count") or 0)
    if report_count <= 0:
        return "unmaterialized"
    max_updated_raw = epoch_record.get("max_updated_at")
    if isinstance(max_updated_raw, datetime):
        utc_dt = (
            max_updated_raw.replace(tzinfo=timezone.utc)
            if max_updated_raw.tzinfo is None
            else max_updated_raw.astimezone(timezone.utc)
        )
        max_updated_utc: str | None = utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    elif isinstance(max_updated_raw, str) and max_updated_raw.strip():
        max_updated_utc = max_updated_raw.strip()
    else:
        max_updated_utc = None
    return hospital_pricing_analytics_epoch_digest(report_count, max_updated_utc)


def _cache_lookup(cache_key: _CacheKey, ttl: float) -> dict[str, Any] | None:
    if ttl <= 0:
        return None
    cached = _ANALYTICS_CACHE.get(cache_key)
    if cached is not None and cached[0] > time.monotonic():
        _ANALYTICS_CACHE.move_to_end(cache_key)
        return copy.deepcopy(cached[1])
    return None


def _lru_put(cache_key: _CacheKey, expires_at: float, document_by_field: dict[str, Any], *, max_entries: int) -> None:
    _ANALYTICS_CACHE[cache_key] = (expires_at, copy.deepcopy(document_by_field))
    _ANALYTICS_CACHE.move_to_end(cache_key)
    while len(_ANALYTICS_CACHE) > max_entries:
        _ANALYTICS_CACHE.popitem(last=False)


def _inflight_lock(cache_key: _CacheKey) -> asyncio.Lock:
    loop_key = (id(asyncio.get_running_loop()), cache_key)
    existing = _INFLIGHT_LOCKS_BY_KEY.get(loop_key)
    if existing is not None:
        _INFLIGHT_LOCKS_BY_KEY.move_to_end(loop_key)
        return existing
    created = asyncio.Lock()
    _INFLIGHT_LOCKS_BY_KEY[loop_key] = created
    while len(_INFLIGHT_LOCKS_BY_KEY) > _PROCEDURE_CACHE_MAX_ENTRIES:
        oldest_key, oldest_lock = next(iter(_INFLIGHT_LOCKS_BY_KEY.items()))
        if oldest_lock.locked():
            break
        _INFLIGHT_LOCKS_BY_KEY.pop(oldest_key, None)
    return created


def _empty_benchmarks_skeleton(source_epoch: str) -> dict[str, Any]:
    return {
        "schema_version": ANALYTICS_SCHEMA_VERSION,
        "materialized": False,
        "source_epoch": source_epoch,
        "computed_at": None,
        "summary": {
            "hospitals_evaluated": 0,
            "canonical_hospitals": 0,
            "states_covered": 0,
            "procedures_benchmarked": 0,
            "total_observations": 0,
            "median_gross_to_cash_markup": None,
            "overall_cash_beats_max_share": None,
            "max_p90_to_p10_spread": None,
            "max_spread_cpt": None,
        },
        "procedures": [],
        "states": [],
        "state_by_procedure": {},
    }


def _empty_metro_skeleton(source_epoch: str) -> dict[str, Any]:
    return {
        "schema_version": ANALYTICS_SCHEMA_VERSION,
        "materialized": False,
        "source_epoch": source_epoch,
        "computed_at": None,
        "summary": {
            "metros_covered": 0,
            "hospitals_in_metros": 0,
            "canonical_hospitals_in_metros": 0,
            "procedures_benchmarked": 0,
            "metro_procedure_pairs": 0,
            "median_within_metro_spread": None,
            "max_within_metro_spread": None,
            "max_spread_metro": None,
            "max_spread_cpt": None,
        },
        "metros": [],
        "metro_procedures": [],
    }


def _empty_rate_quality_skeleton(source_epoch: str) -> dict[str, Any]:
    return {
        "schema_version": ANALYTICS_SCHEMA_VERSION,
        "materialized": False,
        "source_epoch": source_epoch,
        "computed_at": None,
        "sampling": {
            "mode": "unmaterialized",
            "versions_audited": 0,
            "versions_total": 0,
            "fact_rows_audited": 0,
            "total_negotiated_rates": 0,
            "max_blocks_per_version": DEFAULT_MAX_FACT_BLOCKS_PER_VERSION,
        },
        "summary": {
            "hospitals_published": 0,
            "canonical_hospitals": 0,
            "total_negotiated_rates": 0,
            "actionable_dollar_share": None,
            "percentage_only_share": None,
            "algorithm_only_share": None,
            "other_or_unpriced_share": None,
            "plan_missing_share": None,
            "estimated_amount_share": None,
            "non_dollar_with_estimate_share": None,
            "cms_v3_median_share": None,
            "cms_v3_percentile_share": None,
            "cms_v3_allowed_count_share": None,
        },
        "methodologies": [],
        "by_format": [],
        "states": [],
    }


def _empty_report_skeleton(report_key: str, source_epoch: str) -> dict[str, Any]:
    """Return a closed unmaterialized report skeleton matching the public contract."""
    builder_by_key = {
        REPORT_BENCHMARKS_KEY: _empty_benchmarks_skeleton,
        REPORT_METRO_DISPERSION_KEY: _empty_metro_skeleton,
        REPORT_RATE_QUALITY_KEY: _empty_rate_quality_skeleton,
    }
    builder = builder_by_key.get(report_key)
    if builder is None:
        raise ValueError(f"Unsupported hospital pricing analytics report key: {report_key!r}")
    return builder(source_epoch)


async def read_persisted_pricing_report(
    session: Any,
    report_key: str,
    *,
    db_schema: str | None = None,
) -> dict[str, Any] | None:
    """Read one precomputed analytics report document via O(1) primary-key lookup."""
    resolved_db = _resolve_db_schema(db_schema)
    if not await _can_select(session, resolved_db, REPORT_SUMMARY_TABLE):
        return None
    report_record = (
        (
            await session.execute(
                text(
                    "SELECT payload_json, source_epoch, computed_at "
                    f"FROM {_qualified(resolved_db, REPORT_SUMMARY_TABLE)} "
                    "WHERE report_key = :report_key LIMIT 1"
                ),
                {"report_key": report_key},
            )
        )
        .mappings()
        .first()
    )
    if report_record is None:
        return None
    raw_doc = report_record.get("payload_json")
    if isinstance(raw_doc, str):
        try:
            raw_doc = json.loads(raw_doc)
        except ValueError:
            return None
    if not isinstance(raw_doc, dict):
        return None
    report_by_field = dict(raw_doc)
    report_by_field.setdefault("schema_version", ANALYTICS_SCHEMA_VERSION)
    report_by_field.setdefault("materialized", True)
    if not report_by_field.get("source_epoch") and report_record.get("source_epoch"):
        report_by_field["source_epoch"] = str(report_record["source_epoch"])
    if not report_by_field.get("computed_at") and report_record.get("computed_at") is not None:
        report_by_field["computed_at"] = _format_utc(report_record.get("computed_at"))
    return report_by_field


async def read_pricing_report_with_epoch(
    session: Any,
    report_key: str,
    *,
    db_schema: str | None = None,
) -> tuple[dict[str, Any], str]:
    """Return one cached O(1) precomputed report alongside its atomic snapshot epoch."""
    resolved_db = _resolve_db_schema(db_schema)
    bind_id = _session_bind_id(session)
    ttl = _cache_ttl_seconds()
    async with _read_only_snapshot(session):
        snapshot_epoch = await _read_snapshot_analytics_epoch(session, resolved_db)
        cache_key: _CacheKey = ("report", bind_id, resolved_db, snapshot_epoch, report_key)
        cached_doc = _cache_lookup(cache_key, ttl)
        if cached_doc is not None:
            return cached_doc, snapshot_epoch
        async with _inflight_lock(cache_key):
            cached_doc = _cache_lookup(cache_key, ttl)
            if cached_doc is not None:
                return cached_doc, snapshot_epoch
            generation = _CACHE_STATE_BY_KEY["generation"]
            report_by_field = (
                None
                if snapshot_epoch == "unmaterialized"
                else await read_persisted_pricing_report(session, report_key, db_schema=resolved_db)
            )
            entry_ttl = ttl
            if report_by_field is None:
                report_by_field = _empty_report_skeleton(report_key, snapshot_epoch)
                entry_ttl = min(ttl, _UNMATERIALIZED_CACHE_TTL_SECONDS)
            if entry_ttl > 0 and _CACHE_STATE_BY_KEY["generation"] == generation:
                _lru_put(
                    cache_key,
                    time.monotonic() + entry_ttl,
                    report_by_field,
                    max_entries=_REPORT_CACHE_MAX_ENTRIES,
                )
            return copy.deepcopy(report_by_field), snapshot_epoch


async def read_pricing_analytics_report(
    session: Any,
    report_key: str,
    *,
    db_schema: str | None = None,
) -> dict[str, Any]:
    """Return one cached O(1) precomputed report or a graceful unmaterialized skeleton."""
    report_by_field, _epoch = await read_pricing_report_with_epoch(session, report_key, db_schema=db_schema)
    return report_by_field


def _format_scope_summary(scope_record: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "scope_code": str(scope_record["scope_code"]),
        "hospitals_priced": int(scope_record["hospitals_priced"]),
        "gross_median": _float_or_none(scope_record.get("gross_median")),
        "gross_p10": _float_or_none(scope_record.get("gross_p10")),
        "gross_p90": _float_or_none(scope_record.get("gross_p90")),
        "cash_median": _float_or_none(scope_record.get("cash_median")),
        "cash_p10": _float_or_none(scope_record.get("cash_p10")),
        "cash_p90": _float_or_none(scope_record.get("cash_p90")),
        "min_negotiated_median": _float_or_none(scope_record.get("min_negotiated_median")),
        "max_negotiated_median": _float_or_none(scope_record.get("max_negotiated_median")),
        "cash_beats_max_share": _float_or_none(scope_record.get("cash_beats_max_share")),
        "gross_to_cash_ratio": _float_or_none(scope_record.get("gross_to_cash_ratio")),
    }


async def _query_procedure_scope_records(
    session: Any,
    proc_table: str,
    query: ProcedureAnalyticsQuery,
) -> list[Mapping[str, Any]]:
    return list(
        (
            await session.execute(
                text(
                    "SELECT scope_type, scope_code, hospitals_priced, "
                    "gross_median, gross_p10, gross_p90, cash_median, cash_p10, cash_p90, "
                    "min_negotiated_median, max_negotiated_median, cash_beats_max_share, "
                    "gross_to_cash_ratio, source_epoch, computed_at "
                    f"FROM {proc_table} "
                    "WHERE code_type = :code_type AND code = :code "
                    "AND ((scope_type = 'national' AND scope_code = 'US') "
                    "OR (CAST(:state_code AS text) IS NOT NULL "
                    "AND scope_type = 'state' AND scope_code = CAST(:state_code AS text)))"
                ),
                {"code_type": query.code_type, "code": query.code, "state_code": query.state},
            )
        )
        .mappings()
        .all()
    )


async def _fetch_persisted_procedure_summary(
    session: Any,
    query: ProcedureAnalyticsQuery,
    *,
    resolved_db: str,
    epoch_token: str,
) -> dict[str, Any]:
    """Fetch national and optional state summary rows for one procedure code."""
    empty_by_field = {
        "schema_version": ANALYTICS_SCHEMA_VERSION,
        "materialized": False,
        "available": False,
        "code_type": query.code_type,
        "code": query.code,
        "source_epoch": epoch_token,
        "computed_at": None,
        "national": None,
        "state": None,
    }
    if not await _can_select(session, resolved_db, PROCEDURE_SUMMARY_TABLE):
        return empty_by_field
    proc_table = _qualified(resolved_db, PROCEDURE_SUMMARY_TABLE)
    scope_records = await _query_procedure_scope_records(session, proc_table, query)
    if not scope_records:
        presence_record = (
            (await session.execute(text(f"SELECT source_epoch, computed_at FROM {proc_table} LIMIT 1")))
            .mappings()
            .first()
        )
        if presence_record is None:
            return empty_by_field
        return {
            **empty_by_field,
            "materialized": True,
            "source_epoch": str(presence_record.get("source_epoch") or epoch_token),
            "computed_at": _format_utc(presence_record.get("computed_at")),
        }

    national_by_field = None
    state_by_field = None
    row_epoch = epoch_token
    row_computed_at = None
    for scope_record in scope_records:
        row_epoch = str(scope_record.get("source_epoch") or row_epoch)
        row_computed_at = _format_utc(scope_record.get("computed_at")) or row_computed_at
        if scope_record.get("scope_type") == "national":
            national_by_field = _format_scope_summary(scope_record)
        elif scope_record.get("scope_type") == "state":
            state_by_field = _format_scope_summary(scope_record)
    return {
        "schema_version": ANALYTICS_SCHEMA_VERSION,
        "materialized": True,
        "available": national_by_field is not None or state_by_field is not None,
        "code_type": query.code_type,
        "code": query.code,
        "source_epoch": row_epoch,
        "computed_at": row_computed_at,
        "national": national_by_field,
        "state": state_by_field,
    }


async def read_procedure_summary_with_epoch(
    session: Any,
    query: ProcedureAnalyticsQuery,
    *,
    db_schema: str | None = None,
) -> tuple[dict[str, Any], str]:
    """Return one cached O(1) procedure summary lookup alongside its atomic snapshot epoch."""
    resolved_db = _resolve_db_schema(db_schema)
    bind_id = _session_bind_id(session)
    ttl = _cache_ttl_seconds()
    async with _read_only_snapshot(session):
        snapshot_epoch = await _read_snapshot_analytics_epoch(session, resolved_db)
        cache_key: _CacheKey = (
            "procedure",
            bind_id,
            resolved_db,
            snapshot_epoch,
            query.code_type,
            query.code,
            query.state,
        )
        cached_doc = _cache_lookup(cache_key, ttl)
        if cached_doc is not None:
            return cached_doc, snapshot_epoch
        async with _inflight_lock(cache_key):
            cached_doc = _cache_lookup(cache_key, ttl)
            if cached_doc is not None:
                return cached_doc, snapshot_epoch
            generation = _CACHE_STATE_BY_KEY["generation"]
            summary_by_field = await _fetch_persisted_procedure_summary(
                session, query, resolved_db=resolved_db, epoch_token=snapshot_epoch
            )
            entry_ttl = ttl if summary_by_field["materialized"] else min(ttl, _UNMATERIALIZED_CACHE_TTL_SECONDS)
            if entry_ttl > 0 and _CACHE_STATE_BY_KEY["generation"] == generation:
                _lru_put(
                    cache_key,
                    time.monotonic() + entry_ttl,
                    summary_by_field,
                    max_entries=_PROCEDURE_CACHE_MAX_ENTRIES,
                )
            return copy.deepcopy(summary_by_field), snapshot_epoch


async def read_pricing_procedure_summary(
    session: Any,
    query: ProcedureAnalyticsQuery,
    *,
    db_schema: str | None = None,
) -> dict[str, Any]:
    """Return one cached O(1) national/state procedure summary lookup."""
    summary_by_field, _epoch = await read_procedure_summary_with_epoch(session, query, db_schema=db_schema)
    return summary_by_field


def clear_hospital_pricing_analytics_cache() -> None:
    """Invalidate all in-process hospital pricing analytics report and procedure caches."""
    _CACHE_STATE_BY_KEY["generation"] += 1
    _ANALYTICS_CACHE.clear()
    _INFLIGHT_LOCKS_BY_KEY.clear()
