# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel filtered snapshot carry-forward and PK building for FHIR catalog candidates."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Sequence
from dataclasses import dataclass

from db.plan_release_storage import storage_identifier
from db.registry_fhir_catalog import primary_key_index_sql
from process.registry_fhir_catalog_custody import PHYSICAL_TABLES

_CATALOG_COPY_WORKER_COUNT = 6
_OBSERVATION_SHARD_COUNT = 4
_MIN_SHARDED_OBSERVATION_ROWS = 2000
_WORKER_LOCK_TIMEOUT = "10s"
_BINDING_EVIDENCE_INDEX_SQL = (
    "CREATE INDEX registry_fhir_catalog_binding_evidence_idx ON {namespace}.registry_fhir_catalog_binding "
    "((document_json->>'evidence_id') COLLATE \"C\")"
)


@dataclass(frozen=True, slots=True)
class FilteredCopyParams:
    """Parameters governing filtered carry-forward from a validated predecessor catalog snapshot."""

    metadata_generation: str
    skip_automatic_binding_generations: tuple[str, ...] = ()
    skip_source_generations: tuple[str, ...] = ()
    current_status_generations: tuple[str, ...] = ()
    approved_revision: int | None = None
    control_schema: str | None = None
    include_conflict: bool = True


def _automatic_binding_filter(param_ref: str) -> str:
    return (
        "document_json->>'source_system'='fhir' "
        "AND document_json->'source_scope' ? 'organization_id' "
        f"AND split_part(document_json->>'evidence_id',':',1)=ANY({param_ref}::text[])"
    )


def _retired_binding_filter(param_ref: str) -> str:
    return (
        f"(coalesce(document_json->'source_scope'->>'source_generation','')=ANY({param_ref}::text[]) "
        f"OR coalesce(split_part(document_json->>'evidence_id',':',1),'')=ANY({param_ref}::text[]))"
    )


def _binding_document_copy_expr(current_param_ref: str | None) -> str:
    if current_param_ref is None:
        return 'document_json||\'{"status":"last_good"}\'::jsonb'
    return (
        "document_json||CASE WHEN NOT(document_json->'source_scope' ? 'insurance_plan_id') "
        f"AND split_part(document_json->>'evidence_id',':',1)=ANY({current_param_ref}::text[]) "
        'THEN \'{"status":"current"}\'::jsonb ELSE \'{"status":"last_good"}\'::jsonb END'
    )


def _network_filter_clauses(params: FilteredCopyParams, arguments: list) -> tuple[str, str, str]:
    """Bind automatic-skip, retired-source, and manual-preservation predicates for network copy."""

    def _bind(value) -> str:
        arguments.append(value)
        return f"${len(arguments)}"

    auto_pred = (
        _automatic_binding_filter(_bind(list(params.skip_automatic_binding_generations)))
        if params.skip_automatic_binding_generations
        else "false"
    )
    retired_pred = (
        _retired_binding_filter(_bind(list(params.skip_source_generations)))
        if params.skip_source_generations
        else "false"
    )
    if not params.skip_source_generations:
        return auto_pred, retired_pred, "true"
    if params.approved_revision is None or not params.control_schema:
        raise ValueError("registry_fhir_catalog_store_options_invalid")
    control = storage_identifier(params.control_schema)
    rev_ref = _bind(params.approved_revision)
    manual_absent_sql = (
        f"NOT EXISTS(SELECT FROM {control}.registry_approved_record manual "
        f"WHERE manual.approved_revision={rev_ref} AND manual.record_kind='network' "
        "AND manual.record_key=skipped.network_id::text)"
    )
    return auto_pred, retired_pred, manual_absent_sql


def _network_copy_sql(
    previous_schema: str,
    candidate_schema: str,
    columns: tuple[str, ...],
    params: FilteredCopyParams,
    conflict_suffix: str,
) -> tuple[str, list]:
    """Build filtered network carry-forward SQL preserving exact sequential copy+retire parity."""
    arguments: list = [params.metadata_generation]
    prefixed_columns = ["$1::text" if name == "metadata_generation" else f"prev.{name}" for name in columns]
    if not params.skip_automatic_binding_generations and not params.skip_source_generations:
        sql = (
            f"INSERT INTO {candidate_schema}.registry_fhir_catalog_network ({','.join(columns)}) "
            f"SELECT {','.join(prefixed_columns)} FROM {previous_schema}.registry_fhir_catalog_network prev "
            f"WHERE $1::text IS NOT NULL{conflict_suffix}"
        )
        return sql, arguments
    auto_pred, retired_pred, manual_absent_sql = _network_filter_clauses(params, arguments)
    # Only bindings that survived automatic-skip filtering reach post-copy retirement; keep 3-valued parity.
    sql = (
        "WITH skipped_networks AS MATERIALIZED ("
        f"SELECT DISTINCT network_id,false AS is_retired FROM {previous_schema}.registry_fhir_catalog_binding "
        f"WHERE {auto_pred} "
        "UNION "
        f"SELECT DISTINCT network_id,true AS is_retired FROM {previous_schema}.registry_fhir_catalog_binding "
        f"WHERE ({auto_pred}) IS FALSE AND {retired_pred}), "
        "dropped_networks AS MATERIALIZED ("
        "SELECT skipped.network_id FROM ("
        "SELECT network_id,bool_or(is_retired) AS any_retired FROM skipped_networks GROUP BY network_id"
        ") skipped "
        f"WHERE NOT EXISTS(SELECT FROM {candidate_schema}.registry_fhir_catalog_binding kept_binding "
        "WHERE kept_binding.network_id=skipped.network_id) "
        f"AND NOT EXISTS(SELECT FROM {candidate_schema}.registry_fhir_catalog_relationship kept_edge "
        "WHERE kept_edge.network_id=skipped.network_id) "
        f"AND (NOT skipped.any_retired OR {manual_absent_sql})) "
        f"INSERT INTO {candidate_schema}.registry_fhir_catalog_network ({','.join(columns)}) "
        f"SELECT {','.join(prefixed_columns)} FROM {previous_schema}.registry_fhir_catalog_network prev "
        "WHERE $1::text IS NOT NULL "
        f"AND NOT EXISTS(SELECT FROM dropped_networks dropped WHERE dropped.network_id=prev.network_id)"
        f"{conflict_suffix}"
    )
    return sql, arguments


def _table_copy_predicates(
    table: str,
    params: FilteredCopyParams,
    arguments: list,
    observation_bounds: tuple[str | None, str | None] | None,
) -> list[str]:
    """Build table-specific WHERE predicates and bind corresponding query arguments."""

    def _bind(value) -> str:
        arguments.append(value)
        return f"${len(arguments)}"

    predicates = ["$1::text IS NOT NULL"]
    if (
        table in {"registry_fhir_catalog_source", "registry_fhir_catalog_observation"}
        and params.skip_source_generations
    ):
        predicates.append(f"NOT (source_generation=ANY({_bind(list(params.skip_source_generations))}::text[]))")
    if table == "registry_fhir_catalog_observation" and observation_bounds is not None:
        lo_bound, hi_bound = observation_bounds
        if lo_bound is not None:
            predicates.append(f'source_generation COLLATE "C" >= {_bind(lo_bound)}::text')
        if hi_bound is not None:
            predicates.append(f'source_generation COLLATE "C" < {_bind(hi_bound)}::text')
    elif table == "registry_fhir_catalog_binding":
        if params.skip_automatic_binding_generations:
            predicates.append(
                f"NOT ({_automatic_binding_filter(_bind(list(params.skip_automatic_binding_generations)))})"
            )
        if params.skip_source_generations:
            predicates.append(f"NOT {_retired_binding_filter(_bind(list(params.skip_source_generations)))}")
    elif table == "registry_fhir_catalog_relationship":
        if params.skip_automatic_binding_generations:
            predicates.append(
                f"NOT (source_generation=ANY({_bind(list(params.skip_automatic_binding_generations))}::text[]))"
            )
        if params.skip_source_generations:
            predicates.append(
                f"NOT (source_id<>'registry-manual' AND source_generation=ANY({_bind(list(params.skip_source_generations))}::text[]))"
            )
    return predicates


def build_filtered_copy_query(
    previous_schema: str,
    candidate_schema: str,
    table: str,
    columns: tuple[str, ...],
    params: FilteredCopyParams,
    *,
    conflict_suffix: str = "",
    observation_bounds: tuple[str | None, str | None] | None = None,
) -> tuple[str, list]:
    """Build parameterized filtered INSERT...SELECT SQL and bound arguments for one catalog table."""
    if table == "registry_fhir_catalog_network":
        return _network_copy_sql(previous_schema, candidate_schema, columns, params, conflict_suffix)
    arguments: list = [params.metadata_generation]
    current_ref = None
    if table == "registry_fhir_catalog_binding" and params.current_status_generations:
        arguments.append(list(params.current_status_generations))
        current_ref = f"${len(arguments)}"
    expressions = [
        "$1::text"
        if name == "metadata_generation"
        else _binding_document_copy_expr(current_ref)
        if table == "registry_fhir_catalog_binding" and name == "document_json"
        else name
        for name in columns
    ]
    predicates = _table_copy_predicates(table, params, arguments, observation_bounds)
    sql = (
        f"INSERT INTO {candidate_schema}.{table} ({','.join(columns)}) "
        f"SELECT {','.join(expressions)} FROM {previous_schema}.{table} "
        f"WHERE {' AND '.join(predicates)}{conflict_suffix}"
    )
    return sql, arguments


def verified_previous_table_totals(
    previous_snapshot: dict, table_names: Sequence[str]
) -> dict[str, tuple[int, int]] | None:
    """Read already-validated table row and byte totals from previous custody metadata with zero SQL scans."""
    custody = previous_snapshot.get("custody_json")
    if type(custody) is str:
        try:
            custody = json.loads(custody)
        except ValueError:
            return None
    if type(custody) is not dict or type(custody.get("tables")) is not dict:
        return None
    tables = custody["tables"]
    totals_by_table: dict[str, tuple[int, int]] = {}
    for table in table_names:
        report = tables.get(table)
        if type(report) is not dict:
            return None
        row_count, byte_count = report.get("rows"), report.get("bytes")
        if type(row_count) is not int or type(byte_count) is not int or row_count < 0 or byte_count < 0:
            return None
        totals_by_table[table] = (row_count, byte_count)
    return totals_by_table


def _unwrap_group_error(exc_group: BaseExceptionGroup) -> BaseException:
    current: BaseException = exc_group
    while isinstance(current, BaseExceptionGroup) and current.exceptions:
        current = current.exceptions[0]
    return current


async def _observation_copy_bounds(
    connection, previous_schema: str, skip_source_generations: tuple[str, ...]
) -> list[tuple[str | None, str | None]]:
    """Compute up to four balanced COLLATE C cutpoint ranges for parallel observation carry-forward."""
    source_rows = await connection.fetch(
        f"SELECT source_generation, observation_rows FROM {previous_schema}.registry_fhir_catalog_source "
        "WHERE NOT (source_generation = ANY($1::text[])) "
        'ORDER BY source_generation COLLATE "C"',
        list(skip_source_generations),
    )
    total_obs = sum(max(0, int(source_row["observation_rows"] or 0)) for source_row in source_rows)
    if len(source_rows) < _OBSERVATION_SHARD_COUNT or total_obs < _MIN_SHARDED_OBSERVATION_ROWS:
        return [(None, None)]
    cutpoints: list[str] = []
    for shard_idx in range(1, _OBSERVATION_SHARD_COUNT):
        target_obs = (total_obs * shard_idx) // _OBSERVATION_SHARD_COUNT
        running_obs = 0
        for pos, source_row in enumerate(source_rows):
            running_obs += max(0, int(source_row["observation_rows"] or 0))
            if running_obs < target_obs:
                continue
            if pos + 1 < len(source_rows):
                candidate_cut = source_rows[pos + 1]["source_generation"]
                if not cutpoints or candidate_cut > cutpoints[-1]:
                    cutpoints.append(candidate_cut)
            break
    if not cutpoints:
        return [(None, None)]
    bounds: list[tuple[str | None, str | None]] = [(None, cutpoints[0])]
    for idx in range(len(cutpoints) - 1):
        bounds.append((cutpoints[idx], cutpoints[idx + 1]))
    bounds.append((cutpoints[-1], None))
    return bounds


async def _execute_copy_job(pool, queries: Sequence[tuple[str, list]]) -> int:
    affected = 0
    async with pool.acquire() as worker_conn, worker_conn.transaction():
        await worker_conn.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        await worker_conn.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
        await worker_conn.execute("SET LOCAL work_mem = '256MB'")
        for query, arguments in queries:
            status = await worker_conn.execute(query, *arguments)
            affected += int(status.rsplit(" ", 1)[-1])
    return affected


async def _build_table_primary_key_on_worker(pool, namespace: str, table: str) -> None:
    statements = list(primary_key_index_sql(namespace, table))
    if table == "registry_fhir_catalog_binding":
        statements.append(_BINDING_EVIDENCE_INDEX_SQL.format(namespace=namespace))
    async with pool.acquire() as worker_conn, worker_conn.transaction():
        await worker_conn.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        await worker_conn.execute("SET LOCAL statement_timeout = '0'")
        await worker_conn.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
        await worker_conn.execute("SET LOCAL maintenance_work_mem = '1GB'")
        await worker_conn.execute("SET LOCAL max_parallel_maintenance_workers = 4")
        for statement in statements:
            await worker_conn.execute(statement)


async def build_candidate_primary_keys_parallel(pool_factory, namespace: str) -> None:
    """Build all five physical primary keys and the binding evidence index concurrently."""
    tables = tuple(sorted(PHYSICAL_TABLES))
    selected_error: BaseException | None = None
    async with pool_factory(max_workers=len(tables)) as pool:
        try:
            async with asyncio.TaskGroup() as group:
                for table in tables:
                    group.create_task(_build_table_primary_key_on_worker(pool, namespace, table))
        except BaseExceptionGroup as exc_group:
            selected_error = _unwrap_group_error(exc_group)
    if selected_error is not None:
        raise selected_error


def _build_wave_a_copy_jobs(
    previous_schema: str,
    candidate_schema: str,
    table_columns: dict[str, tuple[str, ...]],
    params: FilteredCopyParams,
    obs_bounds: list[tuple[str | None, str | None]],
) -> tuple[list[list[tuple[str, list]]], bool]:
    """Assemble Wave A parallel copy jobs and return whether network copy must follow Wave A."""
    defer_network = bool(params.skip_automatic_binding_generations or params.skip_source_generations)
    wave_a_jobs: list[list[tuple[str, list]]] = [
        [
            build_filtered_copy_query(
                previous_schema,
                candidate_schema,
                "registry_fhir_catalog_observation",
                table_columns["registry_fhir_catalog_observation"],
                params,
                observation_bounds=bounds,
            )
        ]
        for bounds in obs_bounds
    ]
    wave_a_jobs.append(
        [
            build_filtered_copy_query(
                previous_schema,
                candidate_schema,
                "registry_fhir_catalog_relationship",
                table_columns["registry_fhir_catalog_relationship"],
                params,
            )
        ]
    )
    metadata_queries = [
        build_filtered_copy_query(previous_schema, candidate_schema, table, table_columns[table], params)
        for table in (
            "registry_fhir_catalog_source",
            "registry_fhir_catalog_binding",
            *(("registry_fhir_catalog_network",) if not defer_network else ()),
        )
    ]
    wave_a_jobs.append(metadata_queries)
    return wave_a_jobs, defer_network


async def _run_copy_wave(pool, wave_a_jobs: list[list[tuple[str, list]]]) -> tuple[int, BaseException | None]:
    tasks: list[asyncio.Task[int]] = []
    try:
        async with asyncio.TaskGroup() as group:
            for job in wave_a_jobs:
                tasks.append(group.create_task(_execute_copy_job(pool, job)))
    except BaseExceptionGroup as exc_group:
        return 0, _unwrap_group_error(exc_group)
    return sum(task.result() for task in tasks), None


async def _run_pk_wave(pool, candidate_schema: str) -> BaseException | None:
    try:
        async with asyncio.TaskGroup() as group:
            for table in sorted(PHYSICAL_TABLES):
                group.create_task(_build_table_primary_key_on_worker(pool, candidate_schema, table))
    except BaseExceptionGroup as exc_group:
        return _unwrap_group_error(exc_group)
    return None


async def run_parallel_catalog_copy(
    connection,
    pool_factory,
    previous_schema: str,
    candidate_schema: str,
    table_columns: dict[str, tuple[str, ...]],
    params: FilteredCopyParams,
) -> int:
    """Run filtered 6-worker carry-forward into unindexed candidate heaps, then build all PKs concurrently."""
    obs_bounds = await _observation_copy_bounds(connection, previous_schema, params.skip_source_generations)
    wave_a_jobs, defer_network = _build_wave_a_copy_jobs(
        previous_schema, candidate_schema, table_columns, params, obs_bounds
    )
    worker_count = min(_CATALOG_COPY_WORKER_COUNT, max(len(wave_a_jobs), len(PHYSICAL_TABLES)))
    affected_rows = 0
    selected_error: BaseException | None = None
    async with pool_factory(max_workers=worker_count) as pool:
        affected_rows, selected_error = await _run_copy_wave(pool, wave_a_jobs)
        if selected_error is None and defer_network:
            net_query = build_filtered_copy_query(
                previous_schema,
                candidate_schema,
                "registry_fhir_catalog_network",
                table_columns["registry_fhir_catalog_network"],
                params,
            )
            affected_rows += await _execute_copy_job(pool, [net_query])
        if selected_error is None:
            selected_error = await _run_pk_wave(pool, candidate_schema)
    if selected_error is not None:
        raise selected_error
    return affected_rows
