# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Snapshot-synchronized parallel COPY export and zero-bloat score apply for Rust corroboration."""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from db.models.entity_address_unified import has_supported_address_storage_columns
from process import address_corroboration_aliases as office_aliases
from process import address_corroboration_scoring as scoring
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_ordinary_preparation as ordinary_preparation
from process import entity_address_preparation_admission as preparation_admission
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)

_SNAPSHOT_ID_RE = re.compile(r"^[0-9A-Fa-f]+-[0-9A-Fa-f]+-[0-9]+$")
_COPY_COUNT_RE = re.compile(r"^COPY\s+(\d+)$")
_INSERT_COUNT_RE = re.compile(r"^INSERT\s+\d+\s+(\d+)$")

_SCORE_COLUMNS = (
    "location_key",
    "building_key",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "fhir_payer_credit",
    "mrf_only_payer_credit",
    "is_hospital_facility",
    "min_payer_npi_location_count",
    "global_logit",
    "confidence_score",
    "confidence_tier",
    "payer_positive_logits",
)
_SCORED_UPDATE_COLUMN_SET = frozenset(_SCORE_COLUMNS[1:])
_VIRTUAL_ONLY_SCORE_DEFAULTS: dict[str, str] = {
    "confidence_score": "0::smallint",
    "confidence_tier": "1::smallint",
    "distinct_payer_count": "0::int",
    "distinct_fhir_payer_count": "0::int",
    "distinct_mrf_only_payer_count": "0::int",
    "fhir_payer_credit": "0.0::numeric(6,2)",
    "mrf_only_payer_credit": "0.0::numeric(6,2)",
    "global_logit": "-15.0::double precision",
    "payer_positive_logits": "'{}'::jsonb",
}
_DEFAULT_EXPORT_MIN_PAGES = 8_192
_DEFAULT_MAX_EXPORT_WORKERS = 8
_DEFAULT_ALIAS_EXPORT_PARALLEL_WORKERS = 4
_DEFAULT_PARTIAL_MRF_SHARD_MIN_NPIS = 2_000
_DEFAULT_MAX_APPLY_WORKERS = 8
_LARGE_SCORE_LOAD_MIN_PAGES = 8_192
_WORKER_LOCK_TIMEOUT = "30s"
_DISABLE_COORDINATOR_TIMEOUTS_SQL = (
    "SELECT set_config('idle_in_transaction_session_timeout', '0', true), "
    "CASE WHEN current_setting('transaction_timeout', true) IS NOT NULL "
    "THEN set_config('transaction_timeout', '0', true) END"
)


@dataclass(frozen=True)
class CorroborationExportManifest:
    """Exported TSV file paths and exact PostgreSQL COPY row counts per stream."""

    stage_paths: tuple[Path, ...]
    fhir_paths: tuple[Path, ...]
    fhir_sources_path: Path | None
    mrf_paths: tuple[Path, ...]
    issuer_parents_path: Path | None
    hospitals_path: Path | None
    aliases_path: Path
    stage_rows: int
    fhir_rows: int | None
    mrf_rows: int | None
    npi_taxonomy_path: Path | None = None


@dataclass(frozen=True)
class _AliasPrefilterPlan:
    db_schema: str
    stage_table: str
    alias_config: office_aliases.AliasSqlConfig
    scope: str


@dataclass(frozen=True)
class _ExportJob:
    stream_name: str
    output_path: Path
    query: str
    force_hash_join: bool = False
    prefer_index_scan: bool = False
    parallel_workers: int = 0
    alias_prefilter: _AliasPrefilterPlan | None = None


@dataclass(frozen=True)
class _CoordinatorPrecompute:
    issuer_max_years: tuple[tuple[Any, int], ...] | None
    issuer_id_sql_type: str
    superseded_sources: tuple[tuple[str, str, Any], ...] | None
    mrf_force_hash_join: bool | None = None
    mrf_prefer_index_scan: bool = False


@dataclass(frozen=True)
class _ShardedJobContext:
    db_schema: str
    stage_table: str
    config: Any
    overlay_config: scoring.FhirOverlayExportConfig
    precompute: _CoordinatorPrecompute
    temp_dir: Path


def parse_copy_count(status: Any) -> int:
    """Extract row count from PostgreSQL ``COPY <n>`` status text."""
    matched = _COPY_COUNT_RE.match(str(status or "").strip())
    if matched is None:
        raise RuntimeError(f"Unexpected PostgreSQL COPY status: {status!r}")
    return int(matched.group(1))


def parse_insert_count(status: Any) -> int:
    """Extract row count from PostgreSQL ``INSERT 0 <n>`` status text."""
    matched = _INSERT_COUNT_RE.match(str(status or "").strip())
    if matched is None:
        raise RuntimeError(f"Unexpected PostgreSQL INSERT status: {status!r}")
    return int(matched.group(1))


def ctid_page_ranges(total_pages: int, shard_count: int) -> list[tuple[int | None, int | None]]:
    """Build exhaustive, disjoint half-open page intervals with an open-ended last shard."""
    clamped_shards = max(1, min(int(shard_count), max(1, int(total_pages))))
    if clamped_shards <= 1 or total_pages <= 1:
        return [(None, None)]
    step = (total_pages + clamped_shards - 1) // clamped_shards
    bounds: list[tuple[int | None, int | None]] = []
    page_cursor = 0
    while page_cursor < total_pages:
        next_page = page_cursor + step
        start_bound = None if page_cursor == 0 else page_cursor
        end_bound = None if next_page >= total_pages else next_page
        bounds.append((start_bound, end_bound))
        if end_bound is None:
            break
        page_cursor = next_page
    return bounds


def ctid_predicate_sql(alias: str, start_page: int | None, end_page: int | None) -> str | None:
    """Build one half-open ``ctid`` range predicate on ``alias``."""
    scoring._validate_identifier(alias, "alias")
    clauses: list[str] = []
    if start_page is not None:
        clauses.append(f"{alias}.ctid >= '({int(start_page)},0)'::tid")
    if end_page is not None:
        clauses.append(f"{alias}.ctid < '({int(end_page)},0)'::tid")
    return " AND ".join(clauses) if clauses else None


def compact_score_select_sql(
    stage_columns: Sequence[str],
    *,
    stage_alias: str = "t",
    score_alias: str = "s",
    enforce_virtual_only: bool = False,
) -> str:
    """Project compact stage columns using explicit match guards so scored NULLs are preserved."""
    scoring._validate_identifier(stage_alias, "stage_alias")
    scoring._validate_identifier(score_alias, "score_alias")
    apply_virtual_defaults = enforce_virtual_only and "is_telehealth_only" in stage_columns
    projections: list[str] = []
    for col_name in stage_columns:
        scoring._validate_identifier(col_name, "column")
        if col_name in _SCORED_UPDATE_COLUMN_SET:
            if apply_virtual_defaults and col_name in _VIRTUAL_ONLY_SCORE_DEFAULTS:
                projections.append(
                    f"CASE WHEN COALESCE({stage_alias}.is_telehealth_only, false) "
                    f"THEN {_VIRTUAL_ONLY_SCORE_DEFAULTS[col_name]} "
                    f"WHEN {score_alias}.location_key IS NOT NULL "
                    f'THEN {score_alias}."{col_name}" ELSE {stage_alias}."{col_name}" END AS "{col_name}"'
                )
            else:
                projections.append(
                    f"CASE WHEN {score_alias}.location_key IS NOT NULL "
                    f'THEN {score_alias}."{col_name}" ELSE {stage_alias}."{col_name}" END AS "{col_name}"'
                )
        else:
            projections.append(f'{stage_alias}."{col_name}"')
    return ", ".join(projections)


def _pool_total_capacity(database: Any) -> int | None:
    engine = getattr(database, "engine", None)
    pool = getattr(engine, "pool", None) if engine is not None else None
    if pool is None or not callable(getattr(pool, "size", None)):
        return None
    base_size = int(pool.size())
    max_overflow = getattr(pool, "_max_overflow", 0)
    if isinstance(max_overflow, int) and max_overflow >= 0:
        return base_size + max_overflow
    return 16


def _pool_worker_budget(database: Any, requested: int) -> int:
    total_capacity = _pool_total_capacity(database)
    if total_capacity is None:
        return max(1, requested)
    if total_capacity <= 1:
        return 0
    return min(max(1, requested), total_capacity - 1)


def _available_pool_connections(database: Any) -> int:
    total_capacity = _pool_total_capacity(database)
    if total_capacity is None:
        return 8
    pool = database.engine.pool
    checked_out = int(pool.checkedout()) if callable(getattr(pool, "checkedout", None)) else 0
    return max(0, total_capacity - checked_out)


def _can_use_parallel_pool(database: Any) -> bool:
    return (
        preparation_admission._ADMISSION.get() is None
        and candidate_preparation.current() is None
        and ordinary_preparation.current() is None
        and getattr(database, "_transaction_binding", lambda: None)() is None
        and getattr(database, "_reader_binding", lambda: None)() is None
        and getattr(database, "engine", None) is not None
        and callable(getattr(database, "acquire_driver", None))
    )


async def _heap_page_count(raw_conn: Any, db_schema: str, table_name: str) -> int:
    relation_info = await raw_conn.fetchrow(
        """
        SELECT c.relkind::text AS relkind,
               CASE WHEN c.relkind = 'r'
                    THEN GREATEST(0, pg_relation_size(c.oid) / current_setting('block_size')::bigint)
                    ELSE 0 END AS pages
          FROM pg_catalog.pg_class AS c
          JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
         WHERE n.nspname = $1 AND c.relname = $2
        """,
        db_schema,
        table_name,
    )
    if not relation_info or relation_info["relkind"] != "r":
        return 0
    return int(relation_info["pages"] or 0)


async def _has_mrf_issuer_year_btree_index(raw_conn: Any, db_schema: str) -> bool:
    return bool(
        await raw_conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_index AS ix
                  JOIN pg_catalog.pg_class AS tbl ON tbl.oid = ix.indrelid
                  JOIN pg_catalog.pg_namespace AS ns ON ns.oid = tbl.relnamespace
                  JOIN pg_catalog.pg_class AS idx ON idx.oid = ix.indexrelid
                  JOIN pg_catalog.pg_am AS am ON am.oid = idx.relam
                  JOIN pg_catalog.pg_attribute AS a0
                    ON a0.attrelid = tbl.oid AND a0.attnum = ix.indkey[0]
                  JOIN pg_catalog.pg_attribute AS a1
                    ON a1.attrelid = tbl.oid AND a1.attnum = ix.indkey[1]
                 WHERE ns.nspname = $1
                   AND tbl.relname = 'mrf_address_evidence'
                   AND am.amname = 'btree'
                   AND ix.indisvalid IS TRUE
                   AND ix.indisready IS TRUE
                   AND ix.indpred IS NULL
                   AND ix.indnkeyatts >= 2
                   AND a0.attname = 'issuer_id'
                   AND a1.attname = 'year'
                   AND (ix.indoption[0] & 3) = 0
                   AND (ix.indoption[1] & 3) = 0
            )
            """,
            db_schema,
        )
    )


async def _has_mrf_npi_btree_index(raw_conn: Any, db_schema: str) -> bool:
    return bool(
        await raw_conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_index AS ix
                  JOIN pg_catalog.pg_class AS tbl ON tbl.oid = ix.indrelid
                  JOIN pg_catalog.pg_namespace AS ns ON ns.oid = tbl.relnamespace
                  JOIN pg_catalog.pg_class AS idx ON idx.oid = ix.indexrelid
                  JOIN pg_catalog.pg_am AS am ON am.oid = idx.relam
                  JOIN pg_catalog.pg_attribute AS a0
                    ON a0.attrelid = tbl.oid AND a0.attnum = ix.indkey[0]
                 WHERE ns.nspname = $1
                   AND tbl.relname = 'mrf_address_evidence'
                   AND am.amname = 'btree'
                   AND ix.indisvalid IS TRUE
                   AND ix.indisready IS TRUE
                   AND ix.indpred IS NULL
                   AND ix.indnkeyatts >= 1
                   AND a0.attname = 'npi'
            )
            """,
            db_schema,
        )
    )


async def _column_sql_type(raw_conn: Any, db_schema: str, table_name: str, column_name: str) -> str:
    resolved = await raw_conn.fetchval(
        """
        SELECT format_type(a.atttypid, a.atttypmod)
          FROM pg_catalog.pg_attribute AS a
          JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
          JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
         WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3
           AND a.attnum > 0 AND NOT a.attisdropped
        """,
        db_schema,
        table_name,
        column_name,
    )
    return str(resolved or "integer")


async def _has_at_least_distinct_affected_npis(
    raw_conn: Any,
    db_schema: str,
    affected_group_table: str,
    *,
    min_npis: int,
) -> bool:
    """Return True when ``affected_group_table`` has at least ``min_npis`` distinct non-NULL NPIs."""
    scoring._validate_identifier(db_schema, "db_schema")
    scoring._validate_identifier(affected_group_table, "affected_group_table")
    offset = max(0, int(min_npis) - 1)
    probe = await raw_conn.fetchval(
        f'SELECT DISTINCT entity_npi FROM "{db_schema}"."{affected_group_table}" '
        "WHERE entity_npi IS NOT NULL ORDER BY entity_npi LIMIT 1 OFFSET $1",
        offset,
    )
    return probe is not None


async def _resolve_mrf_export_strategy(
    coord_conn: Any,
    db_schema: str,
    config: Any,
    *,
    min_pages: int,
    shard_min_npis: int,
) -> tuple[int, bool, bool]:
    """Return ``(mrf_pages, force_hash_join, prefer_index_scan)`` for full or partial MRF export."""
    if not config.has_mrf_evidence:
        return 0, False, False
    mrf_pages = await _heap_page_count(coord_conn, db_schema, "mrf_address_evidence")
    if config.affected_group_table is None:
        return mrf_pages, True, False
    is_broad_partial = await _has_at_least_distinct_affected_npis(
        coord_conn, db_schema, config.affected_group_table, min_npis=shard_min_npis
    )
    if is_broad_partial:
        return mrf_pages, True, False
    if mrf_pages < min_pages:
        return mrf_pages, False, False
    if await _has_mrf_npi_btree_index(coord_conn, db_schema):
        return mrf_pages, False, True
    return mrf_pages, True, False


async def _precompute_coordinator_metadata(
    raw_conn: Any,
    db_schema: str,
    config: Any,
    overlay_config: scoring.FhirOverlayExportConfig,
) -> _CoordinatorPrecompute:
    issuer_max_years: tuple[tuple[Any, int], ...] | None = None
    issuer_id_sql_type = "integer"
    if config.has_mrf_evidence and config.has_mrf_year:
        issuer_id_sql_type = await _column_sql_type(raw_conn, db_schema, "mrf_address_evidence", "issuer_id")
        use_skip_scan = await _has_mrf_issuer_year_btree_index(raw_conn, db_schema)
        year_query = (
            scoring.mrf_max_year_skip_scan_sql(db_schema)
            if use_skip_scan
            else scoring.mrf_issuer_max_year_grouped_sql(db_schema)
        )
        year_records = await raw_conn.fetch(year_query)
        issuer_max_years = tuple((rec[0], int(rec[1])) for rec in year_records)

    superseded_sources: tuple[tuple[str, str, Any], ...] | None = None
    if config.has_overlay and config.has_source:
        sup_query = scoring.superseded_sources_query_sql(db_schema, overlay_config)
        if sup_query is not None:
            sup_records = await raw_conn.fetch(sup_query)
            superseded_sources = tuple((str(rec[0]), str(rec[1]), rec[2]) for rec in sup_records)

    return _CoordinatorPrecompute(
        issuer_max_years=issuer_max_years,
        issuer_id_sql_type=issuer_id_sql_type,
        superseded_sources=superseded_sources,
    )


def _export_lock_relations(db_schema: str, stage_table: str, config: Any) -> list[str]:
    """Return relation names requiring full-table ACCESS SHARE locks before parallel snapshot export."""
    relations = {f'"{db_schema}"."{stage_table}"'}
    if config.affected_group_table:
        scoring._validate_identifier(config.affected_group_table, "affected_group_table")
        relations.add(f'"{db_schema}"."{config.affected_group_table}"')
    if config.has_overlay:
        relations.add(f'"{db_schema}"."{config.overlay_table}"')
        if config.has_source:
            relations.add(f'"{db_schema}".provider_directory_source')
        if config.has_dataset:
            relations.add(f'"{db_schema}".provider_directory_endpoint_dataset')
    if config.has_mrf_evidence:
        relations.add(f'"{db_schema}".mrf_address_evidence')
        if config.has_registry:
            for reg_table in (
                "registry_issuer_company_assertion",
                "company_registry",
                "registry_company_group_assertion",
                "company_group_registry",
            ):
                relations.add(f'"{db_schema}".{reg_table}')
    if config.archive_table:
        relations.add(f'"{db_schema}"."{config.archive_table}"')
    if config.has_hospital:
        relations.add(f'"{db_schema}".provider_enrollment_hospital')
    if "address_alias_v1" in str(getattr(config, "alias_query", "") or ""):
        relations.add(f'"{db_schema}".address_alias_v1')
    return sorted(relations)


async def _set_coordinator_local_timeouts(coord_conn: Any) -> None:
    """Disable transaction timeouts via pure ``SET LOCAL`` so no MVCC snapshot is taken before locking."""
    await coord_conn.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
    get_ver = getattr(coord_conn, "get_server_version", None)
    server_major = getattr(get_ver(), "major", 0) if callable(get_ver) else 0
    if server_major >= 17:
        await coord_conn.execute("SET LOCAL transaction_timeout = '0'")


async def _resolve_npi_lock_targets(
    conn: Any,
    db_schema: str,
    config: Any,
) -> tuple[list[str], list[tuple[str, str]]]:
    """Split enabled npi/npi_taxonomy tables into table-lockable vs column-only SELECT targets."""
    table_locks: list[str] = []
    col_only_targets: list[tuple[str, str]] = []
    candidates = (
        (config.has_npi_registry_dates, "npi", "npi, last_update_date, certification_date"),
        (
            getattr(config, "has_npi_taxonomy", False),
            "npi_taxonomy",
            "npi, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch, "
            "provider_license_number_state_code",
        ),
    )
    for is_enabled, rel_name, cols_sql in candidates:
        if not is_enabled:
            continue
        rel_ref = f'"{db_schema}"."{rel_name}"'
        has_table_select = bool(await conn.fetchval("SELECT has_table_privilege(current_user, $1, 'SELECT')", rel_ref))
        if has_table_select:
            table_locks.append(f'"{db_schema}".{rel_name}')
        else:
            col_only_targets.append((rel_name, cols_sql))
    return table_locks, col_only_targets


async def _hold_column_scoped_locks(
    stack: AsyncExitStack,
    database: Any,
    db_schema: str,
    col_only_targets: Sequence[tuple[str, str]],
) -> None:
    """Hold column-scoped ACCESS SHARE locks in a separate READ COMMITTED transaction before snapshot creation."""
    if not col_only_targets:
        return
    if _available_pool_connections(database) < 1:
        raise RuntimeError(
            "Cannot acquire column-scoped ACCESS SHARE locks before export snapshot: "
            "no spare pool connection is available."
        )
    lock_conn = await stack.enter_async_context(database.acquire_driver())
    await stack.enter_async_context(lock_conn.transaction(isolation="read_committed", readonly=True))
    await _set_coordinator_local_timeouts(lock_conn)
    await lock_conn.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
    for rel_name, cols_sql in col_only_targets:
        await lock_conn.execute(f'SELECT {cols_sql} FROM "{db_schema}".{rel_name} LIMIT 0')


async def _acquire_export_access_share_locks(
    coord_conn: Any,
    db_schema: str,
    stage_table: str,
    config: Any,
    *,
    extra_table_locks: Sequence[str] = (),
) -> None:
    """Acquire coordinator ACCESS SHARE locks via LOCK TABLE before taking the REPEATABLE READ snapshot."""
    relations = sorted({*_export_lock_relations(db_schema, stage_table, config), *extra_table_locks})
    lock_sql = ", ".join(relations)
    await coord_conn.execute(f"LOCK TABLE {lock_sql} IN ACCESS SHARE MODE")


def _append_stage_export_jobs(
    ctx: _ShardedJobContext,
    page_ranges: Sequence[tuple[int | None, int | None]],
    jobs: list[_ExportJob],
) -> tuple[Path, ...]:
    stage_paths: list[Path] = []
    for idx, (start_p, end_p) in enumerate(page_ranges):
        out_path = ctx.temp_dir / (f"stage_{idx:02d}.tsv" if len(page_ranges) > 1 else "stage.tsv")
        stage_paths.append(out_path)
        jobs.append(
            _ExportJob(
                "stage",
                out_path,
                scoring.copy_stage_export_sql(
                    ctx.db_schema,
                    ctx.stage_table,
                    affected_group_table=ctx.config.affected_group_table,
                    has_entity_subtype_column=ctx.config.has_entity_subtype,
                    has_second_line_column=ctx.config.has_stage_second_line,
                    has_npi_registry_dates=ctx.config.has_npi_registry_dates,
                    has_telehealth_only_column=ctx.config.has_stage_telehealth_only,
                    ctid_predicate=ctid_predicate_sql("t", start_p, end_p),
                ),
                force_hash_join=ctx.config.affected_group_table is None,
            )
        )
    return tuple(stage_paths)


async def _partition_leaf_export_predicates(
    raw_conn: Any,
    db_schema: str,
    table_name: str,
    max_workers: int,
) -> list[str]:
    """Bin-pack partitioned overlay leaves by byte size into partition-prunable predicates."""
    from process.provider_directory_address_overlay_partitioning import (
        format_list_bound_values_sql,
        parse_list_partition_bound,
    )

    leaf_rows = await raw_conn.fetch(
        """
        SELECT pt.relid::oid::bigint AS leaf_oid,
               GREATEST(1, pg_relation_size(pt.relid))::bigint AS leaf_bytes,
               pg_catalog.pg_get_expr(lc.relpartbound, lc.oid) AS bound_expr
          FROM pg_catalog.pg_class AS parent
          JOIN pg_catalog.pg_namespace AS ns ON ns.oid = parent.relnamespace
          JOIN pg_catalog.pg_partition_tree(parent.oid) AS pt ON pt.isleaf
          JOIN pg_catalog.pg_class AS lc ON lc.oid = pt.relid
         WHERE ns.nspname = $1 AND parent.relname = $2 AND parent.relkind = 'p'
         ORDER BY leaf_bytes DESC, leaf_oid;
        """,
        db_schema,
        table_name,
    )
    if not leaf_rows:
        return []
    bucket_count = max(1, min(int(max_workers), len(leaf_rows)))
    leaf_bins: list[list[tuple[int, tuple[str, ...] | None]]] = [[] for _ in range(bucket_count)]
    totals = [0] * bucket_count
    for leaf_entry in leaf_rows:
        chosen_bucket = min(range(bucket_count), key=lambda idx: totals[idx])
        parsed_bounds: tuple[str, ...] | None = None
        if leaf_entry["bound_expr"]:
            try:
                parsed_bounds = parse_list_partition_bound(str(leaf_entry["bound_expr"]))
            except ValueError:
                parsed_bounds = None
        leaf_bins[chosen_bucket].append((int(leaf_entry["leaf_oid"]), parsed_bounds))
        totals[chosen_bucket] += int(leaf_entry["leaf_bytes"] or 1)
    predicates: list[str] = []
    for entries in leaf_bins:
        if not entries:
            continue
        if all(bound_values is not None for _oid, bound_values in entries):
            merged_sources = sorted({src for _oid, bound_values in entries if bound_values for src in bound_values})
            bound_sql = format_list_bound_values_sql(merged_sources) if len(merged_sources) <= 100 else None
            if bound_sql is None:
                quoted = ", ".join("'" + src.replace("'", "''") + "'" for src in merged_sources)
                predicates.append(f"overlay.source_id = ANY(ARRAY[{quoted}]::varchar[])")
            else:
                predicates.append(f"overlay.source_id = ANY(ARRAY[{bound_sql}]::varchar[])")
        else:
            oid_list = ",".join(str(oid) for oid, _bound_values in sorted(entries))
            predicates.append(f"overlay.tableoid = ANY(ARRAY[{oid_list}]::oid[])")
    return predicates


def _append_fhir_export_jobs(
    ctx: _ShardedJobContext,
    page_ranges: Sequence[tuple[int | None, int | None]],
    jobs: list[_ExportJob],
    *,
    fhir_predicates: Sequence[str] | None = None,
) -> tuple[Path | None, tuple[Path, ...]]:
    if not ctx.config.has_overlay:
        return None, ()
    fhir_sources_path: Path | None = None
    if ctx.config.has_source:
        fhir_sources_path = ctx.temp_dir / "fhir_sources.tsv"
        jobs.append(
            _ExportJob(
                "fhir_sources",
                fhir_sources_path,
                scoring.copy_fhir_sources_export_sql(
                    ctx.db_schema,
                    has_dataset_table=ctx.config.has_dataset,
                    has_eligible_column=ctx.config.has_eligible_column,
                    has_first_party_operator_column=getattr(ctx.config, "has_first_party_operator_column", False),
                    named_dataset_headers=ctx.config.named_dataset_headers,
                ),
            )
        )
    predicates = (
        list(fhir_predicates)
        if fhir_predicates
        else [ctid_predicate_sql("overlay", start_p, end_p) for start_p, end_p in page_ranges]
    )
    fhir_paths: list[Path] = []
    for idx, predicate_sql in enumerate(predicates):
        out_path = ctx.temp_dir / (f"fhir_{idx:02d}.tsv" if len(predicates) > 1 else "fhir.tsv")
        fhir_paths.append(out_path)
        part_cfg = scoring.FhirOverlayExportConfig(
            has_dataset_table=ctx.overlay_config.has_dataset_table,
            has_source_table=ctx.overlay_config.has_source_table,
            has_overlay_premise_key=ctx.overlay_config.has_overlay_premise_key,
            affected_group_table=ctx.overlay_config.affected_group_table,
            overlay_table=ctx.overlay_config.overlay_table,
            has_overlay_published_at=ctx.overlay_config.has_overlay_published_at,
            has_dataset_acquisition_root=ctx.overlay_config.has_dataset_acquisition_root,
            has_second_line_column=ctx.overlay_config.has_second_line_column,
            has_overlay_telehealth_only=ctx.overlay_config.has_overlay_telehealth_only,
            named_dataset_headers=ctx.overlay_config.named_dataset_headers,
            ctid_predicate=predicate_sql,
            precomputed_superseded_sources=ctx.precompute.superseded_sources,
        )
        jobs.append(_ExportJob("fhir", out_path, scoring.fhir_overlay_export_sql(ctx.db_schema, part_cfg)))
    return fhir_sources_path, tuple(fhir_paths)


def _append_mrf_export_jobs(
    ctx: _ShardedJobContext,
    page_ranges: Sequence[tuple[int | None, int | None]],
    jobs: list[_ExportJob],
) -> tuple[Path | None, tuple[Path, ...]]:
    if not ctx.config.has_mrf_evidence:
        return None, ()
    issuer_parents_path: Path | None = None
    if ctx.config.has_registry:
        issuer_parents_path = ctx.temp_dir / "issuer_parents.tsv"
        jobs.append(
            _ExportJob("issuer_parents", issuer_parents_path, scoring.copy_issuer_parents_export_sql(ctx.db_schema))
        )
    force_hash_join = (
        ctx.precompute.mrf_force_hash_join
        if ctx.precompute.mrf_force_hash_join is not None
        else (ctx.config.affected_group_table is None)
    )
    prefer_index_scan = False if force_hash_join else ctx.precompute.mrf_prefer_index_scan
    mrf_paths: list[Path] = []
    for idx, (start_p, end_p) in enumerate(page_ranges):
        out_path = ctx.temp_dir / (f"mrf_{idx:02d}.tsv" if len(page_ranges) > 1 else "mrf.tsv")
        mrf_paths.append(out_path)
        jobs.append(
            _ExportJob(
                "mrf",
                out_path,
                scoring.copy_mrf_evidence_export_sql(
                    ctx.db_schema,
                    has_year_column=ctx.config.has_mrf_year,
                    affected_group_table=ctx.config.affected_group_table,
                    archive_table=ctx.config.archive_table,
                    has_second_line_column=ctx.config.has_mrf_second_line,
                    ctid_predicate=ctid_predicate_sql("m", start_p, end_p),
                    precomputed_issuer_max_years=ctx.precompute.issuer_max_years,
                    issuer_id_sql_type=ctx.precompute.issuer_id_sql_type,
                ),
                force_hash_join=force_hash_join,
                prefer_index_scan=prefer_index_scan,
            )
        )
    return issuer_parents_path, tuple(mrf_paths)


def _append_optional_export_jobs(
    ctx: _ShardedJobContext,
    jobs: list[_ExportJob],
    resolved_alias_workers: int,
) -> tuple[Path | None, Path | None]:
    """Append optional hospital and NPI taxonomy COPY export jobs."""
    hospitals_path: Path | None = None
    if ctx.config.has_hospital:
        hospitals_path = ctx.temp_dir / "hospitals.tsv"
        hosp_l2 = "address_line_2" if ctx.config.has_hospital_second_line else "NULL::text"
        jobs.append(
            _ExportJob(
                "hospitals",
                hospitals_path,
                f"SELECT address_line_1, {hosp_l2}, zip_code FROM {ctx.db_schema}.provider_enrollment_hospital "
                "WHERE NULLIF(BTRIM(COALESCE(address_line_1, '')), '') IS NOT NULL",
            )
        )
    npi_taxonomy_path: Path | None = None
    if getattr(ctx.config, "has_npi_taxonomy", False):
        npi_taxonomy_path = ctx.temp_dir / "npi_taxonomy.tsv"
        jobs.append(
            _ExportJob(
                "npi_taxonomy",
                npi_taxonomy_path,
                scoring.copy_npi_taxonomy_export_sql(
                    ctx.db_schema,
                    affected_group_table=ctx.config.affected_group_table,
                ),
                parallel_workers=resolved_alias_workers,
            )
        )
    return hospitals_path, npi_taxonomy_path


def _build_sharded_jobs(
    ctx: _ShardedJobContext,
    ranges_by_stream: dict[str, list[tuple[int | None, int | None]]],
    *,
    alias_parallel_workers: int | None = None,
    fhir_predicates: Sequence[str] | None = None,
) -> tuple[list[_ExportJob], CorroborationExportManifest]:
    """Assemble per-stream COPY export jobs and their corresponding manifest paths."""
    aliases_path = ctx.temp_dir / "aliases.tsv"
    if alias_parallel_workers is None:
        alias_parallel_workers = max(0, min(8, _DEFAULT_ALIAS_EXPORT_PARALLEL_WORKERS))
    resolved_alias_workers = alias_parallel_workers if len(ranges_by_stream["stage"]) > 1 else 0
    alias_prefilter: _AliasPrefilterPlan | None = None
    alias_config = getattr(ctx.config, "alias_config", None)
    if alias_config is not None and len(ranges_by_stream["stage"]) > 1:
        scope = scoring._affected_npi_join_sql(
            ctx.db_schema, alias_config.affected_group_table, "affected", "COALESCE(t.npi,t.inferred_npi)"
        )
        alias_prefilter = _AliasPrefilterPlan(
            db_schema=ctx.db_schema,
            stage_table=ctx.stage_table,
            alias_config=alias_config,
            scope=scope,
        )
    jobs: list[_ExportJob] = [
        _ExportJob(
            "aliases",
            aliases_path,
            ctx.config.alias_query,
            parallel_workers=resolved_alias_workers,
            alias_prefilter=alias_prefilter,
        )
    ]
    stage_paths = _append_stage_export_jobs(ctx, ranges_by_stream["stage"], jobs)
    fhir_sources_path, fhir_paths = _append_fhir_export_jobs(
        ctx, ranges_by_stream["fhir"], jobs, fhir_predicates=fhir_predicates
    )
    issuer_parents_path, mrf_paths = _append_mrf_export_jobs(ctx, ranges_by_stream["mrf"], jobs)
    hospitals_path, npi_taxonomy_path = _append_optional_export_jobs(ctx, jobs, resolved_alias_workers)
    manifest = CorroborationExportManifest(
        stage_paths=stage_paths,
        fhir_paths=fhir_paths,
        fhir_sources_path=fhir_sources_path,
        mrf_paths=mrf_paths,
        issuer_parents_path=issuer_parents_path,
        hospitals_path=hospitals_path,
        aliases_path=aliases_path,
        stage_rows=0,
        fhir_rows=0 if ctx.config.has_overlay else None,
        mrf_rows=0 if ctx.config.has_mrf_evidence else None,
        npi_taxonomy_path=npi_taxonomy_path,
    )
    return jobs, manifest


async def _run_export_job(raw_conn: Any, job: _ExportJob) -> tuple[str, int]:
    if job.force_hash_join:
        await raw_conn.execute("SET LOCAL enable_mergejoin = off")
        await raw_conn.execute("SET LOCAL enable_nestloop = off")
    elif job.prefer_index_scan:
        await raw_conn.execute("SET LOCAL enable_seqscan = off")
    status = await raw_conn.copy_from_query(job.query, output=str(job.output_path), format="text")
    if job.force_hash_join:
        await raw_conn.execute("SET LOCAL enable_mergejoin TO DEFAULT")
        await raw_conn.execute("SET LOCAL enable_nestloop TO DEFAULT")
    elif job.prefer_index_scan:
        await raw_conn.execute("SET LOCAL enable_seqscan TO DEFAULT")
    return job.stream_name, parse_copy_count(status)


async def _run_prefiltered_alias_export(worker_conn: Any, job: _ExportJob) -> tuple[str, int]:
    """Run parallel-safe alias prefilter into temp tables before the recursive proof query."""
    plan = job.alias_prefilter
    assert plan is not None
    suffix = uuid4().hex[:12]
    cand_table = f"alias_cand_npis_{suffix}"
    slice_table = f"alias_stage_slice_{suffix}"
    parallel_workers = max(4, min(8, int(job.parallel_workers)))
    await worker_conn.execute("SET LOCAL work_mem = '512MB'")
    await worker_conn.execute("SET LOCAL jit = off")
    await worker_conn.execute(f"SET LOCAL max_parallel_workers_per_gather = {parallel_workers}")
    await worker_conn.execute(
        office_aliases.prefilter_candidate_npis_sql(
            plan.db_schema, plan.stage_table, plan.alias_config, plan.scope, cand_table
        )
    )
    cand_count = int(await worker_conn.fetchval(f"SELECT COUNT(*) FROM pg_temp.{cand_table}") or 0)
    if cand_count == 0:
        job.output_path.write_bytes(b"")
        return job.stream_name, 0
    await worker_conn.execute(f"ANALYZE pg_temp.{cand_table}")
    await worker_conn.execute(
        office_aliases.prefilter_stage_slice_sql(
            plan.db_schema, plan.stage_table, plan.alias_config, cand_table, slice_table
        )
    )
    await worker_conn.execute(f"ANALYZE pg_temp.{slice_table}")
    proof_query = office_aliases.select_aliases(
        plan.db_schema,
        plan.stage_table,
        plan.alias_config,
        "",
        stage_relation=f"pg_temp.{slice_table}",
    )
    status = await worker_conn.copy_from_query(proof_query, output=str(job.output_path), format="text")
    return job.stream_name, parse_copy_count(status)


async def _run_snapshot_export_worker(
    database: Any,
    semaphore: asyncio.Semaphore,
    snapshot_id: str,
    job: _ExportJob,
) -> tuple[str, int]:
    is_readonly = job.alias_prefilter is None
    async with semaphore:
        async with database.acquire_driver() as worker_conn:
            async with worker_conn.transaction(isolation="repeatable_read", readonly=is_readonly):
                await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
                await worker_conn.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
                await worker_conn.execute("SET LOCAL TIME ZONE 'UTC'")
                if job.alias_prefilter is not None:
                    return await _run_prefiltered_alias_export(worker_conn, job)
                parallel_workers = max(0, min(8, int(job.parallel_workers)))
                work_mem = "256MB" if parallel_workers > 0 else "512MB"
                await worker_conn.execute(f"SET LOCAL work_mem = '{work_mem}'")
                await worker_conn.execute(f"SET LOCAL max_parallel_workers_per_gather = {parallel_workers}")
                return await _run_export_job(worker_conn, job)


def _finalize_manifest_counts(
    manifest: CorroborationExportManifest,
    counts: Sequence[tuple[str, int]],
) -> CorroborationExportManifest:
    by_stream: dict[str, int] = {}
    for stream_name, copied_rows in counts:
        by_stream[stream_name] = by_stream.get(stream_name, 0) + copied_rows
    return CorroborationExportManifest(
        stage_paths=manifest.stage_paths,
        fhir_paths=manifest.fhir_paths,
        fhir_sources_path=manifest.fhir_sources_path,
        mrf_paths=manifest.mrf_paths,
        issuer_parents_path=manifest.issuer_parents_path,
        hospitals_path=manifest.hospitals_path,
        aliases_path=manifest.aliases_path,
        stage_rows=by_stream.get("stage", 0),
        fhir_rows=by_stream.get("fhir", 0) if manifest.fhir_rows is not None else None,
        mrf_rows=by_stream.get("mrf", 0) if manifest.mrf_rows is not None else None,
        npi_taxonomy_path=manifest.npi_taxonomy_path,
    )


async def _compute_export_shard_ranges(
    coord_conn: Any,
    db_schema: str,
    stage_table: str,
    config: Any,
    *,
    min_pages: int,
    worker_budget: int,
    mrf_pages: int | None = None,
    shard_mrf: bool | None = None,
) -> dict[str, list[tuple[int | None, int | None]]]:
    ranges_by_stream: dict[str, list[tuple[int | None, int | None]]] = {
        "stage": [(None, None)],
        "fhir": [(None, None)],
        "mrf": [(None, None)],
    }
    stage_pages = await _heap_page_count(coord_conn, db_schema, stage_table)
    if stage_pages >= min_pages:
        ranges_by_stream["stage"] = ctid_page_ranges(stage_pages, min(4, worker_budget))
    if config.affected_group_table is None and config.has_overlay:
        fhir_pages = await _heap_page_count(coord_conn, db_schema, config.overlay_table)
        if fhir_pages >= min_pages:
            ranges_by_stream["fhir"] = ctid_page_ranges(fhir_pages, min(4, worker_budget))
    should_shard_mrf = (config.affected_group_table is None) if shard_mrf is None else shard_mrf
    if config.has_mrf_evidence and should_shard_mrf:
        resolved_mrf_pages = (
            mrf_pages
            if mrf_pages is not None
            else await _heap_page_count(coord_conn, db_schema, "mrf_address_evidence")
        )
        if resolved_mrf_pages >= min_pages:
            ranges_by_stream["mrf"] = ctid_page_ranges(resolved_mrf_pages, min(6, worker_budget))
    return ranges_by_stream


async def _run_parallel_export_jobs(
    database: Any,
    coord_conn: Any,
    job_ctx: _ShardedJobContext,
    *,
    min_pages: int,
    worker_budget: int,
    alias_parallel_workers: int,
    mrf_pages: int,
) -> CorroborationExportManifest:
    """Export snapshot-synchronized sharded streams across bounded worker connections."""
    snapshot_id = str(await coord_conn.fetchval("SELECT pg_export_snapshot()") or "")
    if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    ranges_by_stream = await _compute_export_shard_ranges(
        coord_conn,
        job_ctx.db_schema,
        job_ctx.stage_table,
        job_ctx.config,
        min_pages=min_pages,
        worker_budget=worker_budget,
        mrf_pages=mrf_pages,
        shard_mrf=job_ctx.precompute.mrf_force_hash_join,
    )
    fhir_predicates: list[str] | None = None
    should_shard_fhir = job_ctx.config.has_overlay and (
        job_ctx.config.affected_group_table is None or len(ranges_by_stream["stage"]) > 1
    )
    if should_shard_fhir:
        candidate_preds = await _partition_leaf_export_predicates(
            coord_conn, job_ctx.db_schema, job_ctx.config.overlay_table, min(4, worker_budget)
        )
        if candidate_preds and (
            job_ctx.config.affected_group_table is None
            or all("overlay.source_id =" in pred for pred in candidate_preds)
        ):
            fhir_predicates = candidate_preds
    jobs, manifest = _build_sharded_jobs(
        job_ctx, ranges_by_stream, alias_parallel_workers=alias_parallel_workers, fhir_predicates=fhir_predicates
    )
    semaphore = asyncio.Semaphore(worker_budget)
    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(_run_snapshot_export_worker(database, semaphore, snapshot_id, job)) for job in jobs]
    return _finalize_manifest_counts(manifest, [task.result() for task in tasks])


async def _prepare_export_job_context(
    coord_conn: Any,
    db_schema: str,
    stage_table: str,
    config: Any,
    overlay_config: scoring.FhirOverlayExportConfig,
    temp_dir: Path,
    *,
    min_pages: int,
    shard_min_npis: int,
) -> tuple[_ShardedJobContext, int]:
    """Precompute metadata and MRF sharding strategy under the active coordinator snapshot."""
    base_precompute = await _precompute_coordinator_metadata(coord_conn, db_schema, config, overlay_config)
    mrf_pages, mrf_force_hash_join, mrf_prefer_index_scan = await _resolve_mrf_export_strategy(
        coord_conn, db_schema, config, min_pages=min_pages, shard_min_npis=shard_min_npis
    )
    precompute = _CoordinatorPrecompute(
        issuer_max_years=base_precompute.issuer_max_years,
        issuer_id_sql_type=base_precompute.issuer_id_sql_type,
        superseded_sources=base_precompute.superseded_sources,
        mrf_force_hash_join=mrf_force_hash_join,
        mrf_prefer_index_scan=mrf_prefer_index_scan,
    )
    return _ShardedJobContext(db_schema, stage_table, config, overlay_config, precompute, temp_dir), mrf_pages


def _export_settings(database: Any) -> tuple[int, int, int, int]:
    """Return bounded export sharding and concurrency defaults."""
    min_pages = max(1, min(1_000_000_000, _DEFAULT_EXPORT_MIN_PAGES))
    alias_parallel_workers = max(0, min(8, _DEFAULT_ALIAS_EXPORT_PARALLEL_WORKERS))
    shard_min_npis = max(1, min(10_000_000, _DEFAULT_PARTIAL_MRF_SHARD_MIN_NPIS))
    worker_budget = _pool_worker_budget(database, max(1, min(16, _DEFAULT_MAX_EXPORT_WORKERS)))
    return min_pages, alias_parallel_workers, shard_min_npis, worker_budget


async def export_corroboration_inputs_fast(
    database: Any,
    db_schema: str,
    stage_table: str,
    config: Any,
    overlay_config: scoring.FhirOverlayExportConfig,
    temp_dir: Path,
) -> CorroborationExportManifest:
    """Export all corroboration TSV inputs under one MVCC snapshot, sharding giant heaps in parallel."""
    min_pages, alias_parallel_workers, shard_min_npis, worker_budget = _export_settings(database)

    async with AsyncExitStack() as lock_stack:
        coord_conn = await lock_stack.enter_async_context(database.acquire_driver())
        extra_table_locks, col_only_targets = await _resolve_npi_lock_targets(coord_conn, db_schema, config)
        await _hold_column_scoped_locks(lock_stack, database, db_schema, col_only_targets)
        worker_budget = min(worker_budget, _available_pool_connections(database))
        use_parallel = _can_use_parallel_pool(database) and worker_budget >= 2
        async with coord_conn.transaction(isolation="repeatable_read", readonly=True):
            # Pure SET LOCAL and LOCK TABLE run before any SELECT, so all ACCESS SHARE locks precede snapshot creation.
            await _set_coordinator_local_timeouts(coord_conn)
            await coord_conn.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
            await coord_conn.execute("SET LOCAL TIME ZONE 'UTC'")
            await coord_conn.execute("SET LOCAL work_mem = '512MB'")
            await _acquire_export_access_share_locks(
                coord_conn, db_schema, stage_table, config, extra_table_locks=extra_table_locks
            )
            job_ctx, mrf_pages = await _prepare_export_job_context(
                coord_conn,
                db_schema,
                stage_table,
                config,
                overlay_config,
                temp_dir,
                min_pages=min_pages,
                shard_min_npis=shard_min_npis,
            )
            if not use_parallel:
                await coord_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                default_ranges_by_stream = {"stage": [(None, None)], "fhir": [(None, None)], "mrf": [(None, None)]}
                jobs, manifest = _build_sharded_jobs(job_ctx, default_ranges_by_stream)
                counts = [await _run_export_job(coord_conn, job) for job in jobs]
                return _finalize_manifest_counts(manifest, counts)
            return await _run_parallel_export_jobs(
                database,
                coord_conn,
                job_ctx,
                min_pages=min_pages,
                worker_budget=worker_budget,
                alias_parallel_workers=alias_parallel_workers,
                mrf_pages=mrf_pages,
            )


async def _stage_rewrite_columns(raw_conn: Any, db_schema: str, stage_table: str) -> tuple[str, ...] | None:
    meta = await raw_conn.fetchrow(
        """
        SELECT c.relpersistence::text AS persistence,
               (SELECT count(*) FROM pg_catalog.pg_indexes
                 WHERE schemaname = $1 AND tablename = $2) AS idx_count,
               (SELECT array_agg(column_name::text ORDER BY ordinal_position)
                  FROM information_schema.columns
                 WHERE table_schema = $1 AND table_name = $2) AS col_names
          FROM pg_catalog.pg_class AS c
          JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
         WHERE n.nspname = $1 AND c.relname = $2
        """,
        db_schema,
        stage_table,
    )
    if not meta or meta["persistence"] != "u" or int(meta["idx_count"] or 0) != 1:
        return None
    col_names = tuple(meta["col_names"] or ())
    if not has_supported_address_storage_columns(col_names):
        return None
    return col_names


async def _copy_score_file_worker(
    database: Any,
    semaphore: asyncio.Semaphore,
    db_schema: str,
    load_table: str,
    score_path: Path,
) -> int:
    async with semaphore:
        async with database.acquire_driver() as worker_conn:
            async with worker_conn.transaction():
                await worker_conn.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
                await worker_conn.execute("SET LOCAL synchronous_commit = off")
                status = await worker_conn.copy_to_table(
                    load_table,
                    schema_name=db_schema,
                    columns=_SCORE_COLUMNS,
                    source=str(score_path),
                    format="text",
                )
                return parse_copy_count(status)


async def _insert_compact_score_chunk(
    database: Any,
    semaphore: asyncio.Semaphore,
    insert_sql: str,
    *,
    is_large_load: bool,
) -> int:
    async with semaphore:
        async with database.acquire_driver() as worker_conn:
            async with worker_conn.transaction():
                await worker_conn.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
                await worker_conn.execute("SET LOCAL synchronous_commit = off")
                await worker_conn.execute("SET LOCAL work_mem = '512MB'")
                await worker_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                await worker_conn.execute("SET LOCAL enable_mergejoin = off")
                if is_large_load:
                    await worker_conn.execute("SET LOCAL enable_hashjoin = off")
                status = await worker_conn.execute(insert_sql)
                return parse_insert_count(status)


async def _drop_scratch_tables(database: Any, db_schema: str, tables: Sequence[str]) -> None:
    if not tables:
        return
    async with database.acquire_driver() as cleanup_conn:
        for table_name in tables:
            await cleanup_conn.execute(f"DROP TABLE IF EXISTS {db_schema}.{table_name}")


async def _load_and_index_score_table(
    database: Any,
    db_schema: str,
    load_table: str,
    score_files: Sequence[Path],
    *,
    expected_rows: int,
    worker_budget: int,
    created_tables: list[str],
) -> int:
    async with database.acquire_driver() as setup_conn:
        await setup_conn.execute(
            scoring.prepare_score_load_table_sql(db_schema, load_table, unlogged=True).rstrip().rstrip(";")
            + " WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false);"
        )
        created_tables.append(load_table)
    copy_sem = asyncio.Semaphore(worker_budget)
    async with asyncio.TaskGroup() as copy_group:
        copy_tasks = [
            copy_group.create_task(_copy_score_file_worker(database, copy_sem, db_schema, load_table, score_path))
            for score_path in score_files
        ]
    copied_total = sum(task.result() for task in copy_tasks)
    if copied_total != expected_rows:
        raise RuntimeError(f"Corroboration score count differs: expected {expected_rows}, received COPY {copied_total}")
    async with database.acquire_driver() as index_conn:
        async with index_conn.transaction():
            await index_conn.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
            await index_conn.execute("SET LOCAL maintenance_work_mem = '4GB'")
            await index_conn.execute("SET LOCAL max_parallel_maintenance_workers = 4")
            await index_conn.execute(f"CREATE UNIQUE INDEX ON {db_schema}.{load_table} (location_key)")
            await index_conn.execute(f"ANALYZE {db_schema}.{load_table}")
            return await _heap_page_count(index_conn, db_schema, load_table)


@dataclass(frozen=True)
class _ScoreRewriteTables:
    db_schema: str
    stage_table: str
    load_table: str
    compact_table: str
    stage_columns: tuple[str, ...]


async def _copy_stage_into_compact(
    database: Any,
    coord_conn: Any,
    tables: _ScoreRewriteTables,
    *,
    worker_budget: int,
    is_large_load: bool,
    enforce_virtual_only: bool = False,
) -> int:
    await coord_conn.execute("SET LOCAL max_parallel_workers_per_gather = 8")
    await coord_conn.execute("SET LOCAL jit = off")
    stage_rows = int(await coord_conn.fetchval(f"SELECT COUNT(*) FROM {tables.db_schema}.{tables.stage_table}") or 0)
    stage_pages = await _heap_page_count(coord_conn, tables.db_schema, tables.stage_table)
    ranges = ctid_page_ranges(stage_pages, worker_budget)
    select_sql = compact_score_select_sql(tables.stage_columns, enforce_virtual_only=enforce_virtual_only)
    insert_sem = asyncio.Semaphore(worker_budget)
    async with asyncio.TaskGroup() as insert_group:
        insert_tasks = []
        for start_p, end_p in ranges:
            pred = ctid_predicate_sql("t", start_p, end_p)
            where_sql = f" WHERE {pred}" if pred else ""
            stmt = (
                f"INSERT INTO {tables.db_schema}.{tables.compact_table} "
                f"SELECT {select_sql} "
                f"FROM {tables.db_schema}.{tables.stage_table} AS t "
                f"LEFT JOIN {tables.db_schema}.{tables.load_table} AS s ON s.location_key = t.location_key"
                f"{where_sql}"
            )
            insert_tasks.append(
                insert_group.create_task(
                    _insert_compact_score_chunk(database, insert_sem, stmt, is_large_load=is_large_load)
                )
            )
    inserted_total = sum(task.result() for task in insert_tasks)
    if inserted_total != stage_rows:
        raise RuntimeError(
            f"Compact corroboration rewrite row count differs: expected {stage_rows}, inserted {inserted_total}"
        )
    return stage_rows


async def _finalize_and_swap_compact_score_stage(coord_conn: Any, tables: _ScoreRewriteTables) -> None:
    await coord_conn.execute("SET LOCAL maintenance_work_mem = '4GB'")
    await coord_conn.execute("SET LOCAL max_parallel_maintenance_workers = 4")
    await coord_conn.execute(f"ALTER TABLE {tables.db_schema}.{tables.compact_table} ADD PRIMARY KEY (location_key)")
    await coord_conn.execute(f"ANALYZE {tables.db_schema}.{tables.compact_table}")
    await coord_conn.execute("SET LOCAL max_parallel_workers_per_gather = 8")
    await coord_conn.execute("SET LOCAL work_mem = '2GB'")
    await coord_conn.execute("SET LOCAL hash_mem_multiplier = 4.0")
    await coord_conn.execute("SET LOCAL enable_mergejoin = off")
    await coord_conn.execute("SET LOCAL enable_nestloop = off")
    has_orphan_score = bool(
        await coord_conn.fetchval(
            f"SELECT EXISTS (SELECT 1 FROM {tables.db_schema}.{tables.load_table} AS s "
            f"WHERE NOT EXISTS (SELECT 1 FROM {tables.db_schema}.{tables.compact_table} AS c "
            "WHERE c.location_key = s.location_key))"
        )
    )
    if has_orphan_score:
        raise RuntimeError("Corroboration score apply found orphan location_key rows absent from stage.")
    await coord_conn.execute(f"LOCK TABLE {tables.db_schema}.{tables.stage_table} IN ACCESS EXCLUSIVE MODE NOWAIT")
    await coord_conn.execute(f"DROP TABLE {tables.db_schema}.{tables.stage_table} RESTRICT")
    await coord_conn.execute(f"ALTER TABLE {tables.db_schema}.{tables.compact_table} RENAME TO {tables.stage_table}")


async def _rewrite_fresh_stage_with_scores(
    database: Any,
    db_schema: str,
    stage_table: str,
    score_files: Sequence[Path],
    stage_columns: tuple[str, ...],
    *,
    expected_rows: int,
    worker_budget: int,
    enforce_virtual_only: bool = False,
) -> None:
    """Replace an expendable unlogged stage with a zero-bloat copy merged with Rust scores."""
    suffix = uuid4().hex[:12]
    tables = _ScoreRewriteTables(db_schema, stage_table, f"cs_load_{suffix}", f"cs_cmp_{suffix}", stage_columns)
    created_tables: list[str] = []
    is_swapped = False
    try:
        load_pages = await _load_and_index_score_table(
            database,
            db_schema,
            tables.load_table,
            score_files,
            expected_rows=expected_rows,
            worker_budget=worker_budget,
            created_tables=created_tables,
        )
        async with database.acquire_driver() as setup_conn:
            await setup_conn.execute(
                f"CREATE UNLOGGED TABLE {db_schema}.{tables.compact_table} "
                f"(LIKE {db_schema}.{stage_table} INCLUDING ALL EXCLUDING INDEXES) "
                "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false);"
            )
            created_tables.append(tables.compact_table)
        async with database.acquire_driver() as coord_conn:
            async with coord_conn.transaction():
                # Keep the SHARE ROW EXCLUSIVE coordinator alive while parallel compact inserts run.
                await coord_conn.execute(_DISABLE_COORDINATOR_TIMEOUTS_SQL)
                await coord_conn.execute(f"LOCK TABLE {db_schema}.{stage_table} IN SHARE ROW EXCLUSIVE MODE NOWAIT")
                await _copy_stage_into_compact(
                    database,
                    coord_conn,
                    tables,
                    worker_budget=worker_budget,
                    is_large_load=load_pages >= _LARGE_SCORE_LOAD_MIN_PAGES,
                    enforce_virtual_only=enforce_virtual_only,
                )
                await _finalize_and_swap_compact_score_stage(coord_conn, tables)
            is_swapped = True
    finally:
        cleanup_tables = [name for name in created_tables if not (is_swapped and name == tables.compact_table)]
        await drain_operation(_drop_scratch_tables(database, db_schema, cleanup_tables), preserve_cancellation=True)


def _invalid_score_key_exists_sql(
    db_schema: str,
    stage_table: str,
    load_table: str,
    *,
    affected_group_table: str | None = None,
) -> str:
    """Build the anti-join existence query rejecting orphan or out-of-scope score keys."""
    scoring._validate_identifier(db_schema, "db_schema")
    scoring._validate_identifier(stage_table, "stage_table")
    scoring._validate_identifier(load_table, "load_table")
    scope_join = ""
    scope_filter = ""
    if affected_group_table is not None:
        scoring._validate_identifier(affected_group_table, "affected_group_table")
        scope_join = scoring._affected_npi_join_sql(
            db_schema, affected_group_table, "aff", "COALESCE(t.npi, t.inferred_npi)"
        )
        scope_filter = " AND t.entity_type = 'npi'"
    return (
        f'SELECT EXISTS (SELECT 1 FROM pg_temp."{load_table}" AS s '
        f"WHERE NOT EXISTS (SELECT 1 FROM {db_schema}.{stage_table} AS t{scope_join} "
        f"WHERE t.location_key = s.location_key{scope_filter}))"
    )


_PLANNER_FLAG_SQL: dict[str, tuple[str, str, str]] = {
    "enable_mergejoin": (
        "SHOW enable_mergejoin",
        "SET LOCAL enable_mergejoin = off",
        "SET LOCAL enable_mergejoin = on",
    ),
    "enable_nestloop": (
        "SHOW enable_nestloop",
        "SET LOCAL enable_nestloop = off",
        "SET LOCAL enable_nestloop = on",
    ),
}


async def _has_invalid_score_key(raw_conn: Any, invalid_key_sql: str) -> bool:
    """Run score-key validation as a hash anti-join while preserving caller planner settings."""
    restore_statements: list[str] = []
    for flag_name, (show_sql, disable_sql, enable_sql) in _PLANNER_FLAG_SQL.items():
        current_value = str(await raw_conn.fetchval(show_sql) or "").strip().lower()
        if current_value == "on":
            await raw_conn.execute(disable_sql)
            restore_statements.append(enable_sql)
        elif current_value != "off":
            raise RuntimeError(f"Unexpected PostgreSQL setting for {flag_name}: {current_value!r}")
    has_invalid_score_key = bool(await raw_conn.fetchval(invalid_key_sql))
    for restore_sql in restore_statements:
        await raw_conn.execute(restore_sql)
    return has_invalid_score_key


async def _copy_and_validate_temp_score_load(
    raw_conn: Any,
    db_schema: str,
    stage_table: str,
    load_table: str,
    score_files: Sequence[Path],
    *,
    expected_rows: int,
    affected_group_table: str | None = None,
) -> None:
    """Load score TSV files into ``pg_temp``, enforce unique keys, and reject orphan or out-of-scope keys."""
    scoring._validate_identifier(db_schema, "db_schema")
    scoring._validate_identifier(stage_table, "stage_table")
    await raw_conn.execute(scoring.prepare_score_load_table_sql("pg_temp", load_table))
    copied_total = 0
    for score_path in score_files:
        status = await raw_conn.copy_to_table(
            load_table,
            schema_name="pg_temp",
            columns=_SCORE_COLUMNS,
            source=str(score_path),
            format="text",
        )
        copied_total += parse_copy_count(status)
    if copied_total != expected_rows:
        raise RuntimeError(f"Corroboration score count differs: expected {expected_rows}, received COPY {copied_total}")
    await raw_conn.execute(f'CREATE UNIQUE INDEX ON pg_temp."{load_table}" (location_key)')
    await raw_conn.execute(f'ANALYZE pg_temp."{load_table}"')
    invalid_key_sql = _invalid_score_key_exists_sql(
        db_schema,
        stage_table,
        load_table,
        affected_group_table=affected_group_table,
    )
    if await _has_invalid_score_key(raw_conn, invalid_key_sql):
        raise RuntimeError("Corroboration score apply found orphan or out-of-scope location_key rows.")


async def _apply_scores_via_temp_update(
    database: Any,
    db_schema: str,
    stage_table: str,
    score_files: Sequence[Path],
    *,
    expected_rows: int,
    affected_group_table: str | None = None,
) -> None:
    """Apply Rust corroboration score files into ``stage_table`` via a validated ``pg_temp`` table."""
    scoring._validate_identifier(db_schema, "db_schema")
    scoring._validate_identifier(stage_table, "stage_table")
    if affected_group_table is not None:
        scoring._validate_identifier(affected_group_table, "affected_group_table")
    load_table = scoring.score_load_table_name(stage_table)
    async with database.acquire_driver() as raw_conn:
        async with raw_conn.transaction():
            await raw_conn.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
            await raw_conn.execute("SET LOCAL synchronous_commit = off")
            await raw_conn.execute("SET LOCAL work_mem = '512MB'")
            await raw_conn.execute("SET LOCAL jit = off")
            await _copy_and_validate_temp_score_load(
                raw_conn,
                db_schema,
                stage_table,
                load_table,
                score_files,
                expected_rows=expected_rows,
                affected_group_table=affected_group_table,
            )
            has_logits_col = bool(
                await raw_conn.fetchval(
                    """
                    SELECT EXISTS (
                        SELECT 1
                          FROM information_schema.columns
                         WHERE table_schema = $1
                           AND table_name = $2
                           AND column_name = 'payer_positive_logits'
                    )
                    """,
                    db_schema,
                    stage_table,
                )
            )
            await raw_conn.execute(
                scoring.apply_score_load_table_sql(
                    db_schema, stage_table, load_table, load_schema="pg_temp", has_payer_logits_column=has_logits_col
                )
            )


@dataclass(frozen=True)
class ScoreApplyOutcome:
    """Result metadata from applying Rust corroboration score files."""

    virtual_only_scores_enforced: bool = False


async def apply_scores_to_stage_fast(
    database: Any,
    db_schema: str,
    stage_table: str,
    score_files: Sequence[Path],
    *,
    expected_rows: int,
    is_fresh_stage: bool = False,
    affected_group_table: str | None = None,
    enforce_virtual_only: bool = False,
) -> ScoreApplyOutcome:
    """Apply Rust corroboration score files via zero-bloat fresh-stage rewrite or tuned UPDATE."""
    requested_workers = max(1, min(16, _DEFAULT_MAX_APPLY_WORKERS))
    worker_budget = min(
        _pool_worker_budget(database, requested_workers), max(0, _available_pool_connections(database) - 1)
    )
    if is_fresh_stage and affected_group_table is None and _can_use_parallel_pool(database) and worker_budget >= 2:
        async with database.acquire_driver() as probe_conn:
            stage_columns = await _stage_rewrite_columns(probe_conn, db_schema, stage_table)
        if stage_columns is not None:
            await _rewrite_fresh_stage_with_scores(
                database,
                db_schema,
                stage_table,
                score_files,
                stage_columns,
                expected_rows=expected_rows,
                worker_budget=worker_budget,
                enforce_virtual_only=enforce_virtual_only,
            )
            return ScoreApplyOutcome(
                virtual_only_scores_enforced=enforce_virtual_only and "is_telehealth_only" in stage_columns
            )
    await _apply_scores_via_temp_update(
        database,
        db_schema,
        stage_table,
        score_files,
        expected_rows=expected_rows,
        affected_group_table=affected_group_table,
    )
    return ScoreApplyOutcome(virtual_only_scores_enforced=False)
