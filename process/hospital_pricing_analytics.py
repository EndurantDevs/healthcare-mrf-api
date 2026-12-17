# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pre-aggregated hospital pricing analytics materializer and CLI."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import json
import os
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text

from process.hospital_pricing_benchmarks import (
    assemble_benchmarks_report,
    assemble_metro_dispersion_report,
    assemble_procedure_summaries,
    fetch_extra_claims_codes,
    fetch_procedure_observations,
)
from process.hospital_pricing_catalog import (
    CURATED_SHOPPABLE_PROCEDURES,
    HospitalPricingSourceUnavailableError,
)
from process.hospital_pricing_metros import resolve_hospital_geographies
from process.hospital_pricing_quality import (
    DEFAULT_MAX_FACT_BLOCKS_PER_VERSION,
    compute_rate_quality_report,
)

try:
    import ptg2_address_canon as _NATIVE
except ImportError:
    _NATIVE = None

REPORT_SUMMARY_TABLE = "hospital_pricing_report_summary"
PROCEDURE_SUMMARY_TABLE = "hospital_pricing_procedure_summary"
REPORT_BENCHMARKS_KEY = "benchmarks_v1"
REPORT_METRO_DISPERSION_KEY = "metro_dispersion_v1"
REPORT_RATE_QUALITY_KEY = "rate_quality_v1"
ANALYTICS_SCHEMA_VERSION = 1

_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}\Z")
_READ_ONLY_SQL = text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
_PERSIST_LOCK_SQL = text("SELECT pg_advisory_xact_lock(hashtext('hospital_pricing_analytics_persist'))")
_NATIVE_REQUIRED_FUNCS = (
    "hospital_price_selector_sha256",
    "hospital_price_decode_selector_page",
    "hospital_price_decode_service_block",
    "hospital_price_decode_fact_block",
)
_UPSERT_BATCH_SIZE = 200
_UTC_TS_FORMAT = 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'


def _resolve_db_schema(db_schema: str | None = None) -> str:
    candidate = (db_schema or os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf").strip()
    if _IDENTIFIER_RE.fullmatch(candidate) is None:
        raise ValueError("Database schema identifier is invalid")
    return candidate


def _qualified(schema_name: str, table_name: str) -> str:
    if _IDENTIFIER_RE.fullmatch(schema_name) is None or _IDENTIFIER_RE.fullmatch(table_name) is None:
        raise ValueError("Relation identifier is invalid")
    return f'"{schema_name}"."{table_name}"'


def _to_utc_datetime(moment: datetime) -> datetime:
    return moment.replace(tzinfo=timezone.utc) if moment.tzinfo is None else moment.astimezone(timezone.utc)


def _format_utc(moment: datetime) -> str:
    return _to_utc_datetime(moment).isoformat().replace("+00:00", "Z")


def _require_native_module(native_module: Any | None = None) -> Any:
    module = _NATIVE if native_module is None else native_module
    if module is None or any(not hasattr(module, fn_name) for fn_name in _NATIVE_REQUIRED_FUNCS):
        raise RuntimeError("Hospital price native block decoder is unavailable")
    return module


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


async def _read_hospital_publication_epoch(session: Any, resolved_db: str) -> str:
    """Compute a 16-hex epoch from published hospital_price_current rows only (ignoring scrape attempts)."""
    current_table = _qualified(resolved_db, "hospital_price_current")
    epoch_record = (
        (
            await session.execute(
                text(
                    "SELECT count(*) FILTER (WHERE version_id IS NOT NULL)::bigint AS published_count, "
                    "coalesce(sum(generation) FILTER (WHERE version_id IS NOT NULL), 0)::text AS generation_sum, "
                    f"to_char(max(last_success_at) AT TIME ZONE 'UTC', '{_UTC_TS_FORMAT}') AS latest_success_at "
                    f"FROM {current_table}"
                )
            )
        )
        .mappings()
        .first()
    )
    if epoch_record is None or not int(epoch_record.get("published_count") or 0):
        return "unverified"
    canonical = json.dumps(
        {
            "domain": "hospital_prices_published",
            "inputs": [
                int(epoch_record["published_count"]),
                str(epoch_record.get("generation_sum") or "0"),
                epoch_record.get("latest_success_at"),
            ],
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


async def _read_analytics_snapshot(
    session: Any,
    resolved_db: str,
    *,
    max_fact_blocks_per_version: int,
    extra_top_claims_codes: int,
    native_module: Any,
) -> tuple[str, list[Any], dict[tuple[str, str], dict[str, Any]], dict[str, Any], datetime]:
    async with _read_only_snapshot(session):
        snapshot_started_at = datetime.now(timezone.utc)
        profiles = await resolve_hospital_geographies(session, resolved_db)
        if not profiles:
            raise HospitalPricingSourceUnavailableError(
                "No published hospitals found in hospital_price_current; refusing to overwrite analytics summaries"
            )
        source_epoch = await _read_hospital_publication_epoch(session, resolved_db)
        extra_procedures = await fetch_extra_claims_codes(session, resolved_db, extra_top_claims_codes)
        target_procedures = (*CURATED_SHOPPABLE_PROCEDURES, *extra_procedures)
        obs_by_code = await fetch_procedure_observations(
            session,
            resolved_db,
            [profile.version_id for profile in profiles],
            target_procedures,
            native_module=native_module,
        )
        rate_quality_by_field = await compute_rate_quality_report(
            session,
            resolved_db,
            profiles,
            native_module=native_module,
            source_epoch=source_epoch,
            computed_at=_format_utc(snapshot_started_at),
            max_blocks_per_version=max_fact_blocks_per_version,
        )
    return source_epoch, profiles, obs_by_code, rate_quality_by_field, snapshot_started_at


async def compute_hospital_pricing_analytics(
    session: Any,
    *,
    db_schema: str | None = None,
    max_fact_blocks_per_version: int = DEFAULT_MAX_FACT_BLOCKS_PER_VERSION,
    extra_top_claims_codes: int = 0,
    native_module: Any | None = None,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]], str, str]:
    """Compute all three pricing analytics reports and procedure summaries in a read-only snapshot."""
    resolved_db = _resolve_db_schema(db_schema)
    native = _require_native_module(native_module)
    source_epoch, profiles, obs_by_code, rate_quality_by_field, snapshot_started_at = await _read_analytics_snapshot(
        session,
        resolved_db,
        max_fact_blocks_per_version=max_fact_blocks_per_version,
        extra_top_claims_codes=extra_top_claims_codes,
        native_module=native,
    )
    computed_at = _format_utc(snapshot_started_at)
    benchmarks_by_field, national_cash_by_cpt = assemble_benchmarks_report(
        profiles, obs_by_code, source_epoch=source_epoch, computed_at=computed_at
    )
    metro_dispersion_by_field = assemble_metro_dispersion_report(
        profiles, obs_by_code, national_cash_by_cpt, source_epoch=source_epoch, computed_at=computed_at
    )
    procedure_summary_rows = assemble_procedure_summaries(profiles, obs_by_code, source_epoch=source_epoch)
    reports_by_key = {
        REPORT_BENCHMARKS_KEY: benchmarks_by_field,
        REPORT_METRO_DISPERSION_KEY: metro_dispersion_by_field,
        REPORT_RATE_QUALITY_KEY: rate_quality_by_field,
    }
    return reports_by_key, procedure_summary_rows, source_epoch, computed_at


def _report_upsert_sql(report_table: str):
    return text(
        f"INSERT INTO {report_table} "
        "(report_key, schema_version, source_epoch, payload_json, computed_at, updated_at) "
        "VALUES (:report_key, :schema_version, :source_epoch, CAST(:payload_json AS jsonb), "
        ":computed_at, :updated_at) "
        "ON CONFLICT (report_key) DO UPDATE SET "
        "schema_version = EXCLUDED.schema_version, "
        "source_epoch = EXCLUDED.source_epoch, "
        "payload_json = EXCLUDED.payload_json, "
        "computed_at = EXCLUDED.computed_at, "
        "updated_at = EXCLUDED.updated_at"
    )


def _procedure_upsert_sql(procedure_table: str):
    return text(
        f"INSERT INTO {procedure_table} ("
        "code_type, code, scope_type, scope_code, hospitals_priced, "
        "gross_median, gross_p10, gross_p90, cash_median, cash_p10, cash_p90, "
        "min_negotiated_median, max_negotiated_median, cash_beats_max_share, "
        "gross_to_cash_ratio, source_epoch, computed_at, updated_at"
        ") VALUES ("
        ":code_type, :code, :scope_type, :scope_code, :hospitals_priced, "
        ":gross_median, :gross_p10, :gross_p90, :cash_median, :cash_p10, :cash_p90, "
        ":min_negotiated_median, :max_negotiated_median, :cash_beats_max_share, "
        ":gross_to_cash_ratio, :source_epoch, :computed_at, :updated_at"
        ") ON CONFLICT (code_type, code, scope_type, scope_code) DO UPDATE SET "
        "hospitals_priced = EXCLUDED.hospitals_priced, "
        "gross_median = EXCLUDED.gross_median, gross_p10 = EXCLUDED.gross_p10, gross_p90 = EXCLUDED.gross_p90, "
        "cash_median = EXCLUDED.cash_median, cash_p10 = EXCLUDED.cash_p10, cash_p90 = EXCLUDED.cash_p90, "
        "min_negotiated_median = EXCLUDED.min_negotiated_median, "
        "max_negotiated_median = EXCLUDED.max_negotiated_median, "
        "cash_beats_max_share = EXCLUDED.cash_beats_max_share, "
        "gross_to_cash_ratio = EXCLUDED.gross_to_cash_ratio, "
        "source_epoch = EXCLUDED.source_epoch, computed_at = EXCLUDED.computed_at, updated_at = EXCLUDED.updated_at"
    )


async def _ensure_monotonic_write_timestamps(
    session: Any,
    report_table: str,
    candidate_dt: datetime,
) -> tuple[datetime, datetime]:
    latest_record = (
        (
            await session.execute(
                text(
                    f"SELECT max(computed_at) AS latest_computed_at, "
                    f"max(updated_at) AS latest_updated_at FROM {report_table}"
                )
            )
        )
        .mappings()
        .first()
    )
    computed_utc = _to_utc_datetime(candidate_dt)
    latest_computed = latest_record.get("latest_computed_at") if latest_record is not None else None
    if isinstance(latest_computed, datetime) and _to_utc_datetime(latest_computed) >= computed_utc:
        raise HospitalPricingSourceUnavailableError(
            "Stale hospital pricing analytics refresh rejected because a newer snapshot is already persisted"
        )
    updated_utc = max(datetime.now(timezone.utc), computed_utc)
    latest_updated = latest_record.get("latest_updated_at") if latest_record is not None else None
    if isinstance(latest_updated, datetime):
        prev_updated_utc = _to_utc_datetime(latest_updated)
        if updated_utc <= prev_updated_utc:
            updated_utc = prev_updated_utc + timedelta(microseconds=1)
    return computed_utc, updated_utc


async def persist_hospital_pricing_analytics(
    session: Any,
    *,
    reports_by_key: Mapping[str, Mapping[str, Any]],
    procedure_summary_rows: Sequence[Mapping[str, Any]],
    source_epoch: str,
    computed_at: datetime,
    db_schema: str | None = None,
) -> tuple[int, int]:
    """Serialize and atomically upsert analytics summaries without ACCESS EXCLUSIVE locks."""
    resolved_db = _resolve_db_schema(db_schema)
    report_table = _qualified(resolved_db, REPORT_SUMMARY_TABLE)
    procedure_table = _qualified(resolved_db, PROCEDURE_SUMMARY_TABLE)
    await session.execute(_PERSIST_LOCK_SQL)
    computed_utc, updated_utc = await _ensure_monotonic_write_timestamps(session, report_table, computed_at)

    report_upsert = _report_upsert_sql(report_table)
    procedure_upsert = _procedure_upsert_sql(procedure_table)
    for report_key, report_by_field in reports_by_key.items():
        await session.execute(
            report_upsert,
            {
                "report_key": report_key,
                "schema_version": ANALYTICS_SCHEMA_VERSION,
                "source_epoch": source_epoch,
                "payload_json": json.dumps(dict(report_by_field), sort_keys=True),
                "computed_at": computed_utc,
                "updated_at": updated_utc,
            },
        )
    for offset in range(0, len(procedure_summary_rows), _UPSERT_BATCH_SIZE):
        batch_rows = [
            {**dict(entry), "computed_at": computed_utc, "updated_at": updated_utc}
            for entry in procedure_summary_rows[offset : offset + _UPSERT_BATCH_SIZE]
        ]
        await session.execute(procedure_upsert, batch_rows)
    await session.execute(
        text(f"DELETE FROM {procedure_table} WHERE updated_at < :updated_at"),
        {"updated_at": updated_utc},
    )
    return len(reports_by_key), len(procedure_summary_rows)


async def refresh_hospital_pricing_analytics(
    session: Any,
    *,
    db_schema: str | None = None,
    max_fact_blocks_per_version: int = DEFAULT_MAX_FACT_BLOCKS_PER_VERSION,
    extra_top_claims_codes: int = 0,
    native_module: Any | None = None,
) -> dict[str, Any]:
    """Recompute and persist all hospital pricing analytics summaries."""
    reports_by_key, procedure_summary_rows, source_epoch, computed_at = await compute_hospital_pricing_analytics(
        session,
        db_schema=db_schema,
        max_fact_blocks_per_version=max_fact_blocks_per_version,
        extra_top_claims_codes=extra_top_claims_codes,
        native_module=native_module,
    )
    write_dt = datetime.fromisoformat(computed_at.replace("Z", "+00:00"))
    reports_updated, procedure_rows_updated = await persist_hospital_pricing_analytics(
        session,
        reports_by_key=reports_by_key,
        procedure_summary_rows=procedure_summary_rows,
        source_epoch=source_epoch,
        computed_at=write_dt,
        db_schema=db_schema,
    )
    return {
        "status": "ok",
        "source_epoch": source_epoch,
        "computed_at": computed_at,
        "reports_updated": reports_updated,
        "procedure_rows_updated": procedure_rows_updated,
    }


def _parse_cli_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Materialize pre-aggregated hospital pricing analytics summaries.")
    parser.add_argument(
        "--max-fact-blocks-per-version",
        type=int,
        default=DEFAULT_MAX_FACT_BLOCKS_PER_VERSION,
        help="Max hash-stratified fact blocks decoded per published version (0 for full census).",
    )
    parser.add_argument(
        "--extra-top-claims-codes",
        type=int,
        default=0,
        help="Additional top-volume CPT/HCPCS claims codes from pricing_procedure beyond curated procedures.",
    )
    return parser.parse_args(argv)


async def _run_analytics_cli(
    *,
    max_fact_blocks_per_version: int,
    extra_top_claims_codes: int,
) -> dict[str, Any]:
    from api.hospital_pricing_analytics_serving import clear_hospital_pricing_analytics_cache
    from db.connection import db

    await db.connect()
    try:
        async with db.session() as session:
            receipt_by_field = await refresh_hospital_pricing_analytics(
                session,
                max_fact_blocks_per_version=max_fact_blocks_per_version,
                extra_top_claims_codes=extra_top_claims_codes,
            )
            await session.commit()
            clear_hospital_pricing_analytics_cache()
        print(json.dumps(receipt_by_field, indent=2, sort_keys=True))
        return receipt_by_field
    finally:
        await db.disconnect()


if __name__ == "__main__":
    cli_args = _parse_cli_args()
    asyncio.run(
        _run_analytics_cli(
            max_fact_blocks_per_version=max(0, int(cli_args.max_fact_blocks_per_version)),
            extra_top_claims_codes=max(0, int(cli_args.extra_top_claims_codes)),
        )
    )
