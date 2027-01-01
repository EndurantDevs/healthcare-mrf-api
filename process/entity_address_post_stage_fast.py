# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel post-stage helpers for coordinate repair, same-provider backfill, and alias checks."""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_scoring as scoring

logger = logging.getLogger(__name__)

_DEFAULT_PARALLEL_WORKERS = 8
_DEFAULT_ALIAS_CTID_MIN_PAGES = 16
_POST_STAGE_LOCK_TIMEOUT = "30s"
_SIMPLE_RELATION_RE = re.compile(r'^(?:"?[A-Za-z_][A-Za-z0-9_]*"?\.)?"?[A-Za-z_][A-Za-z0-9_]*"?$')


@dataclass(frozen=True)
class PostBuildExecutors:
    """Per-phase execution hooks for unified post-build coordinate and contact passes."""

    archive_backfill: Callable[[str], Awaitable[int | None]]
    inherit_archive: Callable[[str, str, str | None], Awaitable[dict[str, int]]]
    same_provider_backfill: Callable[[str], Awaitable[int | None]]
    clear_invalid: Callable[[str], Awaitable[int | None]]


@dataclass(frozen=True)
class _AliasViolationRecord:
    violation_kind: str
    source_address_key: Any
    target_address_key: Any


def _has_monkeypatched_db_methods(database: Any) -> bool:
    """Detect unit-test monkeypatches on the shared Database facade."""
    instance_dict = getattr(database, "__dict__", None)
    if not isinstance(instance_dict, dict):
        return False
    return any(method_name in instance_dict for method_name in ("first", "status", "scalar", "all"))


def _can_use_fast_post_stage(native: Any) -> bool:
    """Allow isolated parallel helpers only on ordinary full builds with a live pool."""
    return (
        native.preparation_admission._ADMISSION.get() is None
        and native.candidate_preparation.current() is None
        and native.preparation_admission.ordinary_preparation.current() is None
        and getattr(native.db, "_transaction_binding", lambda: None)() is None
        and getattr(native.db, "_reader_binding", lambda: None)() is None
        and not _has_monkeypatched_db_methods(native.db)
        and getattr(native.db, "engine", None) is not None
        and callable(getattr(native.db, "acquire_driver", None))
    )


def _parse_update_count(status: Any) -> int:
    parts = str(status or "").strip().split()
    if len(parts) == 2 and parts[0] == "UPDATE" and parts[1].isdigit():
        return int(parts[1])
    raise RuntimeError(f"Unexpected PostgreSQL UPDATE status: {status!r}")


async def _prepare_parallel_ctas_tx(
    raw_conn: Any,
    db_schema: str,
    stage_table: str,
    *,
    work_mem: str = "512MB",
    disable_nestloop: bool = True,
) -> None:
    gather_workers = max(1, min(32, _DEFAULT_PARALLEL_WORKERS))
    await raw_conn.execute(f"SET LOCAL lock_timeout = '{_POST_STAGE_LOCK_TIMEOUT}'")
    await raw_conn.execute(f"LOCK TABLE {db_schema}.{stage_table} IN SHARE ROW EXCLUSIVE MODE")
    await raw_conn.execute(f"SET LOCAL max_parallel_workers_per_gather = {gather_workers}")
    await raw_conn.execute(f"SET LOCAL work_mem = '{work_mem}'")
    if disable_nestloop:
        await raw_conn.execute("SET LOCAL enable_nestloop = off")
    await raw_conn.execute("SET LOCAL synchronous_commit = off")
    await raw_conn.execute("SET LOCAL jit = off")


async def _apply_ordered_tid_update(
    raw_conn: Any,
    delta_table: str,
    update_sql: str,
    expected_rows: int,
    *,
    label: str,
) -> int:
    await raw_conn.execute(f"ANALYZE pg_temp.{delta_table}")
    await raw_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
    await raw_conn.execute("SET LOCAL enable_nestloop = on")
    await raw_conn.execute("SET LOCAL enable_hashjoin = off")
    await raw_conn.execute("SET LOCAL enable_mergejoin = off")
    updated_rows = _parse_update_count(await raw_conn.execute(update_sql))
    if updated_rows != expected_rows:
        raise RuntimeError(f"{label} delta count mismatch: delta={expected_rows} updated={updated_rows}")
    return updated_rows


def _same_provider_candidate_ctes_sql(
    native: Any,
    db_schema: str,
    stage_table: str,
    *,
    cross_entity_only: bool = False,
) -> str:
    provider_npi_sql = native._entity_address_provider_npi_expr()
    invalid_coord_sql = native._coordinate_invalid_sql("")
    if cross_entity_only:
        narrow_cols = f"entity_type, entity_id, {provider_npi_sql} AS provider_npi, address_key"
        having_sql = "COUNT(*) > 1 AND BOOL_OR(entity_type <> 'npi' OR entity_id IS DISTINCT FROM provider_npi::text)"
    else:
        narrow_cols = f"{provider_npi_sql} AS provider_npi, address_key, lat, long"
        having_sql = f"COUNT(*) > 1 OR BOOL_OR(lat IS NOT NULL AND long IS NOT NULL AND ({invalid_coord_sql}))"
    return f"""
    candidate_groups AS MATERIALIZED (
        SELECT provider_npi, address_key
          FROM (
                SELECT {narrow_cols}
                  FROM {db_schema}.{stage_table}
                 WHERE address_key IS NOT NULL
          ) AS narrow_rows
         WHERE provider_npi IS NOT NULL
         GROUP BY provider_npi, address_key
        HAVING {having_sql}
    ),
    source_rows AS MATERIALIZED (
        SELECT src.target_ctid, src.location_key, src.provider_npi, src.address_key,
               src.telephone_number, src.phone_number, src.phone_extension,
               src.fax_number, src.fax_number_digits, src.fax_extension,
               src.lat, src.long, src.source_count, src.updated_at
          FROM (
                SELECT ctid AS target_ctid, location_key, {provider_npi_sql} AS provider_npi, address_key,
                       telephone_number, phone_number, phone_extension,
                       fax_number, fax_number_digits, fax_extension,
                       lat, long, source_count, updated_at
                  FROM {db_schema}.{stage_table}
                 WHERE address_key IS NOT NULL
          ) AS src
          JOIN candidate_groups AS cg
            ON cg.provider_npi = src.provider_npi
           AND cg.address_key = src.address_key
    )"""


def same_provider_delta_sql(
    native: Any,
    db_schema: str,
    stage_table: str,
    delta_table: str,
    *,
    cross_entity_only: bool = False,
) -> str:
    """Compute same-provider contact/coordinate updates in parallel using one sort per group."""
    from process import entity_address_phone_consensus as phone_consensus

    scoring._validate_identifier(db_schema, "schema")
    scoring._validate_identifier(stage_table, "stage_table")
    scoring._validate_identifier(delta_table, "delta_table")
    target_coord_missing = native._coordinate_missing_or_invalid_sql("target_row")
    candidate_ctes = _same_provider_candidate_ctes_sql(
        native, db_schema, stage_table, cross_entity_only=cross_entity_only
    )
    contact_exprs = phone_consensus.same_provider_atomic_contact_expressions()
    return f"""
    CREATE TEMP TABLE {delta_table} ON COMMIT DROP AS
    WITH {candidate_ctes},
    {native._same_provider_grouped_fields_sql()}
    SELECT target_row.target_ctid, target_row.location_key,
           {contact_exprs["telephone_number"]} AS telephone_number,
           {contact_exprs["phone_number"]} AS phone_number,
           {contact_exprs["phone_extension"]} AS phone_extension,
           {contact_exprs["fax_number"]} AS fax_number,
           {contact_exprs["fax_number_digits"]} AS fax_number_digits,
           {contact_exprs["fax_extension"]} AS fax_extension,
           CASE WHEN {target_coord_missing} THEN grouped_fields.lat ELSE target_row.lat END AS lat,
           CASE WHEN {target_coord_missing} THEN grouped_fields.long ELSE target_row.long END AS long
      FROM source_rows AS target_row
      JOIN grouped_fields
        ON target_row.address_key = grouped_fields.address_key
       AND target_row.provider_npi = grouped_fields.provider_npi
     WHERE {native._same_provider_update_needed_sql(target_coord_missing)}
     ORDER BY target_row.target_ctid;
    """


async def run_same_provider_backfill_fast(
    native: Any,
    db_schema: str,
    stage_table: str,
    fallback_sql: str,
    *,
    cross_entity_only: bool = False,
) -> int | None:
    """Run same-provider backfill via parallel delta materialization + ordered Tid Scan UPDATE."""
    if not _can_use_fast_post_stage(native):
        return await native._status_with_entity_address_tuning(fallback_sql)
    scoring._validate_identifier(db_schema, "schema")
    scoring._validate_identifier(stage_table, "stage_table")
    delta_table = f"sp_backfill_delta_{uuid4().hex[:12]}"
    async with native.db.acquire_driver() as raw_conn:
        async with raw_conn.transaction():
            await _prepare_parallel_ctas_tx(raw_conn, db_schema, stage_table)
            await raw_conn.execute(
                same_provider_delta_sql(
                    native, db_schema, stage_table, delta_table, cross_entity_only=cross_entity_only
                )
            )
            delta_rows = int(await raw_conn.fetchval(f"SELECT COUNT(*) FROM pg_temp.{delta_table}") or 0)
            if delta_rows == 0:
                return 0
            update_sql = f"""
                UPDATE {db_schema}.{stage_table} AS target_row
                   SET telephone_number = d.telephone_number, phone_number = d.phone_number,
                       phone_extension = d.phone_extension, fax_number = d.fax_number,
                       fax_number_digits = d.fax_number_digits, fax_extension = d.fax_extension,
                       lat = d.lat, long = d.long
                  FROM pg_temp.{delta_table} AS d
                 WHERE target_row.ctid = d.target_ctid AND target_row.location_key = d.location_key
            """
            return await _apply_ordered_tid_update(
                raw_conn, delta_table, update_sql, delta_rows, label="Same-provider backfill"
            )


async def run_archive_backfill_fast(native: Any, db_schema: str, stage_table: str) -> int:
    """Parallel-scan archive coordinate matches and skip UPDATE completely when zero rows match."""
    scoring._validate_identifier(db_schema, "schema")
    scoring._validate_identifier(stage_table, "stage_table")
    archive_table = native.candidate_preparation.table_name("address_archive_v2")
    target_missing = native._coordinate_missing_or_invalid_sql("t")
    archive_missing = native._coordinate_missing_or_invalid_sql("a")
    delta_table = f"arch_coord_delta_{uuid4().hex[:12]}"
    async with native.db.acquire_driver() as raw_conn:
        async with raw_conn.transaction():
            await _prepare_parallel_ctas_tx(raw_conn, db_schema, stage_table)
            await raw_conn.execute(
                f"""
                CREATE TEMP TABLE {delta_table} ON COMMIT DROP AS
                SELECT t.ctid AS target_ctid, t.location_key, a.lat, a.long
                  FROM {db_schema}.{stage_table} AS t
                  JOIN {db_schema}.{archive_table} AS a
                    ON a.address_key = t.address_key
                 WHERE t.address_key IS NOT NULL
                   AND a.merged_into IS NULL
                   AND NOT ({archive_missing})
                   AND ({target_missing})
                 ORDER BY t.ctid
                """
            )
            delta_rows = int(await raw_conn.fetchval(f"SELECT COUNT(*) FROM pg_temp.{delta_table}") or 0)
            if delta_rows == 0:
                return 0
            update_sql = f"""
                UPDATE {db_schema}.{stage_table} AS t
                   SET lat = d.lat, long = d.long
                  FROM pg_temp.{delta_table} AS d
                 WHERE t.ctid = d.target_ctid AND t.location_key = d.location_key
            """
            return await _apply_ordered_tid_update(
                raw_conn, delta_table, update_sql, delta_rows, label="Archive coordinate backfill"
            )


def _inherit_archive_delta_sql(native: Any, db_schema: str, stage_table: str, delta_table: str) -> str:
    archive_table = native.candidate_preparation.table_name("address_archive_v2")
    target_missing = native._coordinate_missing_or_invalid_sql("target")
    legacy_missing = native._coordinate_missing_or_invalid_sql("legacy")
    return f"""
    CREATE TEMP TABLE {delta_table} ON COMMIT DROP AS
    WITH eligible_targets AS MATERIALIZED (
        SELECT target.ctid AS target_ctid, target.location_key,
               current_archive.address_key AS current_address_key,
               current_archive.identity_version AS current_identity_version,
               current_archive.line1_norm, current_archive.city_norm,
               current_archive.state_code, current_archive.zip5, current_archive.country_code
          FROM {db_schema}.{stage_table} AS target
          JOIN {db_schema}.{archive_table} AS current_archive
            ON current_archive.address_key = target.address_key
           AND current_archive.merged_into IS NULL
         WHERE ({target_missing})
           AND target.address_precision = 'street'
           AND current_archive.precision = 'street'
           AND current_archive.country_code = 'US'
           AND NULLIF(BTRIM(current_archive.line1_norm), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.city_norm), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.state_code), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.zip5), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.country_code), '') IS NOT NULL
    )
    SELECT eligible.target_ctid, eligible.location_key,
           MIN(legacy.lat) AS lat, MIN(legacy.long) AS long,
           COUNT(DISTINCT legacy.address_key)::bigint AS candidate_count
      FROM eligible_targets AS eligible
      JOIN {db_schema}.{archive_table} AS legacy
        ON legacy.identity_version < eligible.current_identity_version
       AND legacy.address_key <> eligible.current_address_key
       AND legacy.line1_norm = eligible.line1_norm
       AND legacy.city_norm = eligible.city_norm
       AND legacy.state_code = eligible.state_code
       AND legacy.zip5 = eligible.zip5
       AND legacy.country_code = eligible.country_code
     WHERE legacy.merged_into IS NULL
       AND legacy.precision = 'street'
       AND legacy.country_code = 'US'
       AND NOT ({legacy_missing})
     GROUP BY eligible.target_ctid, eligible.location_key
     ORDER BY eligible.target_ctid
    """


async def run_inherit_archive_fast(native: Any, db_schema: str, stage_table: str) -> dict[str, int]:
    """Parallel-scan exact legacy archive inheritance candidates and skip UPDATE when zero match."""
    scoring._validate_identifier(db_schema, "schema")
    scoring._validate_identifier(stage_table, "stage_table")
    delta_table = f"inherit_coord_delta_{uuid4().hex[:12]}"
    async with native.db.acquire_driver() as raw_conn:
        async with raw_conn.transaction():
            await _prepare_parallel_ctas_tx(raw_conn, db_schema, stage_table)
            await raw_conn.execute(_inherit_archive_delta_sql(native, db_schema, stage_table, delta_table))
            counts_row = await raw_conn.fetchrow(
                f"""
                SELECT COUNT(*) FILTER (WHERE candidate_count = 1)::bigint AS inheritable_rows,
                       COUNT(*) FILTER (WHERE candidate_count > 1)::bigint AS ambiguous_rows
                  FROM pg_temp.{delta_table}
                """
            )
            inheritable = int(counts_row["inheritable_rows"] or 0)
            ambiguous = int(counts_row["ambiguous_rows"] or 0)
            if inheritable == 0:
                return {"inherited_rows": 0, "ambiguous_rows": ambiguous}
            update_sql = f"""
                UPDATE {db_schema}.{stage_table} AS target
                   SET lat = d.lat, long = d.long
                  FROM pg_temp.{delta_table} AS d
                 WHERE d.candidate_count = 1
                   AND target.ctid = d.target_ctid
                   AND target.location_key = d.location_key
            """
            updated = await _apply_ordered_tid_update(
                raw_conn, delta_table, update_sql, inheritable, label="Legacy coordinate inheritance"
            )
            return {"inherited_rows": updated, "ambiguous_rows": ambiguous}


async def run_clear_invalid_fast(native: Any, db_schema: str, stage_table: str) -> int:
    """Parallel-scan invalid coordinates and skip UPDATE completely when zero rows are invalid."""
    scoring._validate_identifier(db_schema, "schema")
    scoring._validate_identifier(stage_table, "stage_table")
    delta_table = f"invalid_coord_delta_{uuid4().hex[:12]}"
    async with native.db.acquire_driver() as raw_conn:
        async with raw_conn.transaction():
            await _prepare_parallel_ctas_tx(raw_conn, db_schema, stage_table, work_mem="256MB", disable_nestloop=False)
            await raw_conn.execute(
                f"""
                CREATE TEMP TABLE {delta_table} ON COMMIT DROP AS
                SELECT t.ctid AS target_ctid, t.location_key
                  FROM {db_schema}.{stage_table} AS t
                 WHERE {native._coordinate_invalid_sql("t")}
                 ORDER BY t.ctid
                """
            )
            delta_rows = int(await raw_conn.fetchval(f"SELECT COUNT(*) FROM pg_temp.{delta_table}") or 0)
            if delta_rows == 0:
                return 0
            update_sql = f"""
                UPDATE {db_schema}.{stage_table} AS t
                   SET lat = NULL, long = NULL
                  FROM pg_temp.{delta_table} AS d
                 WHERE t.ctid = d.target_ctid AND t.location_key = d.location_key
            """
            return await _apply_ordered_tid_update(
                raw_conn, delta_table, update_sql, delta_rows, label="Invalid coordinate clear"
            )


@asynccontextmanager
async def post_build_coordinate_scope(
    native: Any,
    db_schema: str,
    stage_table: str,
    *,
    coordinate_scope_table: str | None,
):
    """Dispatch ordinary full post-build coordinate and same-provider passes to parallel CTAS helpers."""
    if coordinate_scope_table or not _can_use_fast_post_stage(native):
        yield PostBuildExecutors(
            archive_backfill=native._status_with_entity_address_tuning,
            inherit_archive=lambda schema, table, scope: native._inherit_archive_coordinates(
                schema, table, coordinate_scope_table=scope
            ),
            same_provider_backfill=native._status_with_entity_address_tuning,
            clear_invalid=native._status_with_entity_address_tuning,
        )
        return
    yield PostBuildExecutors(
        archive_backfill=lambda _sql: run_archive_backfill_fast(native, db_schema, stage_table),
        inherit_archive=lambda schema, table, _scope: run_inherit_archive_fast(native, schema, table),
        same_provider_backfill=lambda sql: run_same_provider_backfill_fast(native, db_schema, stage_table, sql),
        clear_invalid=lambda _sql: run_clear_invalid_fast(native, db_schema, stage_table),
    )


_MAX_ALIAS_PREFILTER_LOOKUPS = 50_000


@dataclass(frozen=True)
class _AliasPrefilterSet:
    lookup_keys: tuple[str, ...]
    first_lines: tuple[str, ...]
    has_null_first_line: bool


@dataclass(frozen=True)
class _AliasShardSpec:
    db_schema: str
    raw_table: str
    computed_address_key: str
    snapshot_id: str
    is_address_canon_available: bool
    prefilter: _AliasPrefilterSet | None = None


async def _load_alias_prefilter_set(
    coord_conn: Any,
    native: Any,
    db_schema: str,
    *,
    is_address_canon_available: bool,
) -> _AliasPrefilterSet | None:
    """Resolve the narrow subset of distinct batch tuples whose computed key can hit an active alias."""
    if not is_address_canon_available:
        return None
    batch_table = native.address_batches._TABLE.get()
    if not (isinstance(batch_table, str) and _SIMPLE_RELATION_RE.fullmatch(batch_table.strip())):
        return None
    alias_table = native.address_alias_sql.ADDRESS_ALIAS_TABLE
    await coord_conn.execute("SET LOCAL max_parallel_workers_per_gather = 8")
    await coord_conn.execute("SET LOCAL work_mem = '512MB'")
    matched_records = await coord_conn.fetch(
        f"""
        SELECT b.lookup_key, b.first_line
          FROM {batch_table.strip()} AS b
         WHERE b.native_fields IS NULL
            OR (
                (b.native_fields->>'address_key') IS NOT NULL
                AND (b.native_fields->>'address_key')::uuid IN (
                    SELECT source_address_key
                      FROM {db_schema}.{alias_table}
                     WHERE revoked_at IS NULL
                )
            )
         LIMIT {_MAX_ALIAS_PREFILTER_LOOKUPS + 1}
        """
    )
    if len(matched_records) > _MAX_ALIAS_PREFILTER_LOOKUPS:
        return None
    lookup_keys = tuple(str(matched_record["lookup_key"]) for matched_record in matched_records)
    has_null = any(matched_record["first_line"] is None for matched_record in matched_records)
    first_lines = tuple(
        sorted(
            {
                str(matched_record["first_line"])
                for matched_record in matched_records
                if matched_record["first_line"] is not None
            }
        )
    )
    return _AliasPrefilterSet(lookup_keys=lookup_keys, first_lines=first_lines, has_null_first_line=has_null)


def _alias_shard_where_and_params(
    native: Any,
    spec: _AliasShardSpec,
    ctid_predicate: str | None,
) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if ctid_predicate:
        clauses.append(ctid_predicate)
    if spec.prefilter is not None:
        alias_table = native.address_alias_sql.ADDRESS_ALIAS_TABLE
        direct_match = (
            "(raw.address_key IS NOT NULL AND raw.address_key IN ("
            f"SELECT source_address_key FROM {spec.db_schema}.{alias_table} WHERE revoked_at IS NULL))"
        )
        if not spec.prefilter.lookup_keys:
            clauses.append(direct_match)
        else:
            params.append(list(spec.prefilter.lookup_keys))
            lookup_param = f"${len(params)}::text[]"
            line_guards: list[str] = []
            if spec.prefilter.has_null_first_line:
                line_guards.append("raw.first_line IS NULL")
            if spec.prefilter.first_lines:
                params.append(list(spec.prefilter.first_lines))
                line_guards.append(f"raw.first_line::text = ANY(${len(params)}::text[])")
            line_guard_sql = f"({' OR '.join(line_guards)}) AND " if line_guards else ""
            raw_lookup_sql = (
                "jsonb_build_array((raw.first_line)::text,(raw.second_line)::text,(raw.city_name)::text,"
                "(raw.state_name)::text,(raw.postal_code)::text,(raw.country_code)::text)::text"
            )
            computed_match = f"(raw.address_source <> 'ptg' AND {line_guard_sql}{raw_lookup_sql} = ANY({lookup_param}))"
            clauses.append(f"({direct_match} OR {computed_match})")
    return (f"WHERE {' AND '.join(clauses)}" if clauses else ""), params


async def _run_alias_ctid_shard(
    native: Any,
    spec: _AliasShardSpec,
    page_range: tuple[int | None, int | None],
    semaphore: asyncio.Semaphore,
    progress: Any,
) -> _AliasViolationRecord | None:
    predicate = parallel_io.ctid_predicate_sql("raw", page_range[0], page_range[1])
    range_where, query_params = _alias_shard_where_and_params(native, spec, predicate)
    sql = native._RAW_ALIAS_INTEGRITY_SQL.format(
        db_schema=spec.db_schema,
        raw_table=spec.raw_table,
        alias_table=native.address_alias_sql.ADDRESS_ALIAS_TABLE,
        archive_relation=native.candidate_preparation.table_name("address_archive_v2"),
        computed_address_key=native.address_batches.key_sql(
            spec.computed_address_key, "raw.address_source", spec.is_address_canon_available
        ),
        checksum_where=range_where,
        source_identity_key=(
            native.address_batches.identity_sql(spec.db_schema, "raw")
            if spec.is_address_canon_available
            else "NULL::text"
        ),
        batch_join=native.address_batches.join_sql("raw", checksum_shard=bool(range_where)),
    )
    async with semaphore:
        async with native.db.acquire_driver() as raw_conn:
            async with raw_conn.transaction(isolation="repeatable_read", readonly=True):
                await raw_conn.execute(f"SET TRANSACTION SNAPSHOT '{spec.snapshot_id}'")
                await raw_conn.execute(f"SET LOCAL lock_timeout = '{_POST_STAGE_LOCK_TIMEOUT}'")
                await raw_conn.execute("SET LOCAL work_mem = '512MB'")
                await raw_conn.execute("SET LOCAL jit = off")
                await raw_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                violation_row = await raw_conn.fetchrow(sql, *query_params)
    await native._report_raw_alias_integrity_progress(progress, is_completed=True)
    if violation_row is None:
        return None
    return _AliasViolationRecord(
        violation_kind=str(violation_row["violation_kind"]),
        source_address_key=violation_row["source_address_key"],
        target_address_key=violation_row["target_address_key"],
    )


def _alias_lock_relations(native: Any, db_schema: str, raw_table: str) -> list[str]:
    alias_table = native.address_alias_sql.ADDRESS_ALIAS_TABLE
    archive_table = native.candidate_preparation.table_name("address_archive_v2")
    relations = {
        f'"{db_schema}"."{raw_table}"',
        f'"{db_schema}"."{alias_table}"',
        f'"{db_schema}"."{archive_table}"',
    }
    batch_table = native.address_batches._TABLE.get()
    if isinstance(batch_table, str) and _SIMPLE_RELATION_RE.fullmatch(batch_table.strip()):
        relations.add(batch_table.strip())
    return sorted(relations)


def _raise_if_alias_violation(violation: Any) -> None:
    if violation:
        raise RuntimeError(
            f"entity-address-unified alias integrity violation: kind={violation.violation_kind} "
            f"source={violation.source_address_key} target={violation.target_address_key}"
        )


async def _execute_alias_ctid_shards(
    native: Any,
    spec: _AliasShardSpec,
    page_ranges: list[tuple[int | None, int | None]],
    *,
    worker_budget: int,
    started: float,
    run_id: str | None,
) -> Any:
    progress = native._AliasIntegrityProgress(run_id=run_id, total=len(page_ranges), started=started)
    await native._report_raw_alias_integrity_progress(progress, is_completed=False)
    semaphore = asyncio.Semaphore(max(1, min(worker_budget, len(page_ranges))))
    shard_outcomes = await native.address_batches.gather(
        *(_run_alias_ctid_shard(native, spec, page_range, semaphore, progress) for page_range in page_ranges),
        return_exceptions=True,
    )
    return native._first_raw_alias_integrity_violation(shard_outcomes)


async def _export_alias_snapshot_id(coord_conn: Any) -> str:
    snapshot_id = str(await coord_conn.fetchval("SELECT pg_export_snapshot()") or "")
    if not parallel_io._SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    return snapshot_id


def _alias_ctid_budget_and_min_pages(native: Any, concurrency: int) -> tuple[int, int]:
    min_pages = max(1, min(1_000_000, _DEFAULT_ALIAS_CTID_MIN_PAGES))
    worker_budget = min(
        parallel_io._pool_worker_budget(native.db, max(1, int(concurrency))),
        parallel_io._available_pool_connections(native.db),
    )
    return min_pages, worker_budget


def _record_alias_timing(native: Any, context: dict | None, started: float) -> None:
    if context is not None:
        native._record_phase_timing(
            context, "entity-address-unified validating aliases", time.monotonic() - started, None
        )


@dataclass(frozen=True)
class _AliasCoordOptions:
    db_schema: str
    raw_table: str
    is_address_canon_available: bool
    checksum_ranges: list[tuple[int, int]] | None
    concurrency: int
    started: float
    run_id: str | None


async def _run_alias_ctid_coordinator(
    coord_conn: Any,
    native: Any,
    options: _AliasCoordOptions,
) -> tuple[bool, Any]:
    min_pages, worker_budget = _alias_ctid_budget_and_min_pages(native, options.concurrency)
    alias_table = native.address_alias_sql.ADDRESS_ALIAS_TABLE
    await coord_conn.execute(parallel_io._DISABLE_COORDINATOR_TIMEOUTS_SQL)
    await coord_conn.execute(f"SET LOCAL lock_timeout = '{_POST_STAGE_LOCK_TIMEOUT}'")
    await coord_conn.execute(
        f"LOCK TABLE {', '.join(_alias_lock_relations(native, options.db_schema, options.raw_table))} IN ACCESS SHARE MODE"
    )
    has_active = bool(
        await coord_conn.fetchval(
            f"SELECT EXISTS (SELECT 1 FROM {options.db_schema}.{alias_table} WHERE revoked_at IS NULL)"
        )
    )
    if not has_active:
        return True, None
    total_pages = await parallel_io._heap_page_count(coord_conn, options.db_schema, options.raw_table)
    if total_pages < min_pages or worker_budget < 1:
        return False, None
    snapshot_id = await _export_alias_snapshot_id(coord_conn)
    prefilter = await _load_alias_prefilter_set(
        coord_conn,
        native,
        options.db_schema,
        is_address_canon_available=options.is_address_canon_available,
    )
    requested_shards = len(options.checksum_ranges) if options.checksum_ranges else max(1, int(options.concurrency))
    computed_address_key = native._address_key_expr(
        options.db_schema, options.is_address_canon_available, address_source="raw.address_source", table_alias="raw"
    )
    spec = _AliasShardSpec(
        options.db_schema,
        options.raw_table,
        computed_address_key,
        snapshot_id,
        options.is_address_canon_available,
        prefilter=prefilter,
    )
    violation = await _execute_alias_ctid_shards(
        native,
        spec,
        parallel_io.ctid_page_ranges(total_pages, requested_shards),
        worker_budget=worker_budget,
        started=options.started,
        run_id=options.run_id,
    )
    return True, violation


async def _has_validated_alias_ctid(
    native: Any,
    db_schema: str,
    raw_table: str,
    *,
    is_address_canon_available: bool,
    checksum_ranges: list[tuple[int, int]] | None,
    concurrency: int,
    context: dict | None,
    run_id: str | None,
) -> bool:
    """Validate alias integrity under one shared MVCC snapshot using contiguous ctid ranges."""
    started = time.monotonic()
    options = _AliasCoordOptions(
        db_schema, raw_table, is_address_canon_available, checksum_ranges, concurrency, started, run_id
    )
    async with native.db.acquire_driver() as coord_conn:
        async with coord_conn.transaction(isolation="repeatable_read", readonly=True):
            did_validate, violation = await _run_alias_ctid_coordinator(coord_conn, native, options)
    if not did_validate:
        return False
    _record_alias_timing(native, context, started)
    _raise_if_alias_violation(violation)
    return True


async def validate_raw_alias_integrity(
    native: Any,
    db_schema: str,
    raw_table: str,
    *,
    is_address_canon_available: bool,
    checksum_ranges: list[tuple[int, int]] | None,
    concurrency: int,
    context: dict | None,
    run_id: str | None,
) -> None:
    """Validate raw alias integrity using fast zero-alias skip and snapshot-pinned ctid ranges when eligible."""
    if _can_use_fast_post_stage(native):
        scoring._validate_identifier(db_schema, "schema")
        scoring._validate_identifier(raw_table, "raw_table")
        if await _has_validated_alias_ctid(
            native,
            db_schema,
            raw_table,
            is_address_canon_available=is_address_canon_available,
            checksum_ranges=checksum_ranges,
            concurrency=concurrency,
            context=context,
            run_id=run_id,
        ):
            return
    shard_ranges = checksum_ranges or [(None, None)]
    started = time.monotonic()
    progress = native._AliasIntegrityProgress(run_id=run_id, total=len(shard_ranges), started=started)
    computed_address_key = native._address_key_expr(
        db_schema, is_address_canon_available, address_source="raw.address_source", table_alias="raw"
    )
    await native._report_raw_alias_integrity_progress(progress, is_completed=False)
    semaphore = asyncio.Semaphore(max(1, min(int(concurrency), len(shard_ranges))))
    shard_outcomes = await native.address_batches.gather(
        *(
            native._raw_alias_integrity_violation_for_range(
                db_schema,
                raw_table,
                computed_address_key,
                checksum_range,
                semaphore,
                progress,
                is_address_canon_available=is_address_canon_available,
            )
            for checksum_range in shard_ranges
        ),
        return_exceptions=True,
    )
    violation = native._first_raw_alias_integrity_violation(shard_outcomes)
    if context is not None:
        native._record_phase_timing(
            context, "entity-address-unified validating aliases", time.monotonic() - started, None
        )
    _raise_if_alias_violation(violation)
