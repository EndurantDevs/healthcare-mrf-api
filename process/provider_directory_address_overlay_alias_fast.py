# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Deduplicated parallel alias materialization and stage index builds for the address overlay."""

from __future__ import annotations

import os
import re
from typing import Any
from unittest.mock import NonCallableMock

from process import provider_directory_address_overlay_role_parallel as role_parallel
from process.ext import address_alias_sql

DEFAULT_ALIAS_PARALLEL_MIN_PAGES = 1_024
DEFAULT_ALIAS_PARALLEL_WORKERS = 8
MAX_ALIAS_PARALLEL_WORKERS = 12
DEFAULT_ALIAS_WORK_MEM = "256MB"
DEFAULT_STAGE_INDEX_CONCURRENCY = 4
MAX_STAGE_INDEX_CONCURRENCY = 4
DEFAULT_STAGE_INDEX_MAINTENANCE_WORKERS = 2
_WORK_MEM_RE = re.compile(r"^[1-9][0-9]{0,5}(?:kB|MB|GB)$")


def _env_int(env_name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw_value = os.getenv(env_name)
    if raw_value is None:
        return default
    try:
        parsed = int(raw_value.strip())
    except ValueError:
        return default
    return max(minimum, min(maximum, parsed))


def configured_alias_parallel_workers() -> int:
    """Return bounded PostgreSQL parallel gather workers for distinct alias revalidation."""
    return _env_int(
        "HLTHPRT_OVERLAY_ALIAS_PARALLEL_WORKERS",
        DEFAULT_ALIAS_PARALLEL_WORKERS,
        minimum=2,
        maximum=MAX_ALIAS_PARALLEL_WORKERS,
    )


def configured_alias_work_mem() -> str:
    """Return a validated work_mem setting for deduplicated alias staging."""
    raw_value = (os.getenv("HLTHPRT_OVERLAY_ALIAS_WORK_MEM") or "").strip()
    return raw_value if _WORK_MEM_RE.fullmatch(raw_value) else DEFAULT_ALIAS_WORK_MEM


def configured_stage_index_concurrency(fhir: Any) -> int:
    """Return bounded concurrency for independent stage-only CREATE INDEX builds."""
    requested = _env_int(
        "HLTHPRT_OVERLAY_STAGE_INDEX_CONCURRENCY",
        DEFAULT_STAGE_INDEX_CONCURRENCY,
        minimum=1,
        maximum=MAX_STAGE_INDEX_CONCURRENCY,
    )
    engine = getattr(fhir.db, "engine", None)
    pool = getattr(engine, "pool", None) if engine is not None else None
    pool_size_fn = getattr(pool, "size", None)
    if not callable(pool_size_fn):
        return 1
    try:
        pool_size = int(pool_size_fn())
        max_overflow = max(0, int(getattr(pool, "_max_overflow", 0)))
    except TypeError, ValueError:
        return 1
    total_capacity = pool_size + max_overflow
    if total_capacity <= 2:
        return 1
    # Reserve two connections for the build-guard lock and control-run heartbeats.
    return max(1, min(requested, total_capacity - 2))


def _uses_real_database(fhir: Any) -> bool:
    database = getattr(fhir, "db", None)
    if getattr(database, "engine", None) is None:
        return False
    db_cls = type(database)
    for method_name in ("status", "scalar", "first"):
        bound = getattr(database, method_name, None)
        class_method = getattr(db_cls, method_name, None)
        if (
            class_method is None
            or isinstance(bound, NonCallableMock)
            or isinstance(class_method, NonCallableMock)
            or getattr(bound, "__func__", None) is not class_method
        ):
            return False
    return True


def _has_outer_transaction(fhir: Any) -> bool:
    tx_binding = getattr(fhir.db, "_transaction_binding", None)
    reader_binding = getattr(fhir.db, "_reader_binding", None)
    return (callable(tx_binding) and tx_binding() is not None) or (
        callable(reader_binding) and reader_binding() is not None
    )


def _stage_owner_run_id(fhir: Any) -> str | None:
    scope_var = getattr(fhir.overlay_keys, "_BUILD_SCOPE", None)
    if scope_var is not None:
        scope = scope_var.get()
        if isinstance(scope, tuple) and scope:
            return scope[0]
    return None


_CANDIDATE_CTAS_TEMPLATE = """
        CREATE UNLOGGED TABLE {cand_ref} WITH (autovacuum_enabled = false) AS
        WITH distinct_stage AS MATERIALIZED (
            SELECT
                stage_row.address_key AS source_address_key,
                stage_row.first_line,
                stage_row.second_line,
                stage_row.city_name,
                stage_row.state_name,
                stage_row.postal_code,
                COALESCE(stage_row.country_code, 'US') AS norm_country_code,
                active.target_address_key,
                active.alias_kind,
                array_agg(stage_row.tableoid) AS row_tableoids,
                array_agg(stage_row.ctid) AS row_tids,
                count(*)::bigint AS row_count
              FROM {stage_ref} AS stage_row
              JOIN {aliases} AS active
                ON active.source_address_key = stage_row.address_key
               AND active.revoked_at IS NULL
             GROUP BY
                stage_row.address_key,
                stage_row.first_line,
                stage_row.second_line,
                stage_row.city_name,
                stage_row.state_name,
                stage_row.postal_code,
                COALESCE(stage_row.country_code, 'US'),
                active.target_address_key,
                active.alias_kind
        )
        SELECT
            row_number() OVER ()::bigint AS cand_id,
            staged.source_address_key,
            staged.first_line,
            staged.second_line,
            staged.city_name,
            staged.state_name,
            staged.postal_code,
            staged.norm_country_code,
            staged.row_tableoids,
            staged.row_tids,
            staged.row_count,
            staged.alias_kind,
            target.address_key,
            target.premise_key,
            target.lat,
            target.long,
            target.first_line AS target_first_line,
            target.second_line AS target_second_line,
            target.city_name AS target_city_name,
            target.state_name AS target_state_name,
            target.postal_code AS target_postal_code,
            COALESCE(target.country_code, 'US') AS target_country_code
          FROM distinct_stage AS staged
          JOIN {archive} AS target
            ON target.address_key = staged.target_address_key
           AND target.merged_into IS NULL;
    """


def _candidate_ctas_sql(
    cand_ref: str,
    stage_ref: str,
    aliases: str,
    archive: str,
) -> str:
    """Build CTAS SQL staging deduplicated alias candidates with their heap TIDs."""
    return _CANDIDATE_CTAS_TEMPLATE.format(
        cand_ref=cand_ref,
        stage_ref=stage_ref,
        aliases=aliases,
        archive=archive,
    )


_VALIDATED_CTAS_TEMPLATE = """
        CREATE UNLOGGED TABLE {validated_ref} WITH (autovacuum_enabled = false) AS
        WITH raw_matched AS MATERIALIZED (
            SELECT
                cand.cand_id,
                cand.source_address_key,
                cand.row_tableoids,
                cand.row_tids,
                cand.row_count,
                cand.address_key,
                cand.premise_key,
                cand.lat,
                cand.long
              FROM {cand_ref} AS cand,
                   LATERAL {quoted_schema}.addr_evidence_alias_match_v1(
                       cand.first_line,
                       cand.second_line,
                       cand.city_name,
                       cand.state_name,
                       cand.postal_code,
                       cand.norm_country_code,
                       cand.target_first_line,
                       cand.target_second_line,
                       cand.target_city_name,
                       cand.target_state_name,
                       cand.target_postal_code,
                       cand.target_country_code,
                       cand.address_key
                   ) AS matched_rule
             WHERE cand.alias_kind = '{evidence_kind}'
        )
        SELECT
            cand.cand_id,
            cand.source_address_key,
            cand.row_tableoids,
            cand.row_tids,
            cand.row_count,
            cand.address_key,
            cand.premise_key,
            cand.lat,
            cand.long
          FROM {cand_ref} AS cand
         WHERE cand.alias_kind IS DISTINCT FROM '{evidence_kind}'
        UNION ALL
        (
            SELECT DISTINCT ON (matched.cand_id)
                matched.cand_id,
                matched.source_address_key,
                matched.row_tableoids,
                matched.row_tids,
                matched.row_count,
                matched.address_key,
                matched.premise_key,
                matched.lat,
                matched.long
              FROM raw_matched AS matched
             ORDER BY matched.cand_id
        );
    """


def _validated_ctas_sql(
    validated_ref: str,
    cand_ref: str,
    quoted_schema: str,
) -> str:
    """Build CTAS SQL revalidating distinct evidence aliases in parallel workers."""
    return _VALIDATED_CTAS_TEMPLATE.format(
        validated_ref=validated_ref,
        cand_ref=cand_ref,
        quoted_schema=quoted_schema,
        evidence_kind=address_alias_sql.EVIDENCE_ADDRESS_MATCH_ALIAS_KIND,
    )


def _tid_update_sql(stage_ref: str, validated_ref: str, assignments: str) -> str:
    return f"""
        UPDATE {stage_ref} AS stage_row
           SET {assignments}
          FROM (
              SELECT
                  expanded.target_tableoid,
                  expanded.target_tid,
                  expanded.source_address_key,
                  expanded.address_key,
                  expanded.premise_key,
                  expanded.lat,
                  expanded.long
                FROM (
                    SELECT
                        unnest(validated.row_tableoids) AS target_tableoid,
                        unnest(validated.row_tids) AS target_tid,
                        validated.source_address_key,
                        validated.address_key,
                        validated.premise_key,
                        validated.lat,
                        validated.long
                      FROM {validated_ref} AS validated
                ) AS expanded
               ORDER BY expanded.target_tableoid, expanded.target_tid
          ) AS target
         WHERE stage_row.tableoid = target.target_tableoid
           AND stage_row.ctid = target.target_tid
           AND stage_row.address_key = target.source_address_key;
    """


async def _should_use_parallel_alias_rewrite(
    fhir: Any,
    stage_ref: str,
    *,
    has_match_fn: bool,
) -> bool:
    if (
        not has_match_fn
        or not _uses_real_database(fhir)
        or _has_outer_transaction(fhir)
        or role_parallel._is_admitted_overlay_build(fhir)
    ):
        return False
    min_pages = _env_int(
        "HLTHPRT_OVERLAY_ALIAS_PARALLEL_MIN_PAGES",
        DEFAULT_ALIAS_PARALLEL_MIN_PAGES,
        minimum=0,
        maximum=10_000_000,
    )
    heap_pages = await role_parallel._relation_heap_pages(fhir, stage_ref)
    return heap_pages is not None and heap_pages >= min_pages


async def _stage_alias_candidates(
    fhir: Any,
    *,
    cand_ref: str,
    stage_ref: str,
    aliases: str,
    archive: str,
    workers: int,
    work_mem: str,
    created_scratch_refs: list[str],
) -> int:
    """Materialize distinct alias candidates, check multi-hop invariants, and enable parallel scans."""
    async with fhir.db.transaction():
        await fhir.db.status(f"SET LOCAL max_parallel_workers_per_gather = {workers};")
        await fhir.db.status(f"SET LOCAL work_mem = '{work_mem}';")
        await fhir.db.status(_candidate_ctas_sql(cand_ref, stage_ref, aliases, archive))
        created_scratch_refs.append(cand_ref)
        cand_count = int(await fhir.db.scalar(f"SELECT count(*)::bigint FROM {cand_ref};") or 0)
        if cand_count == 0:
            return 0
        has_multi_hop = bool(
            await fhir.db.scalar(
                f"""
                SELECT EXISTS (
                    SELECT 1
                      FROM {cand_ref} AS left_cand
                      JOIN {cand_ref} AS right_cand
                        ON right_cand.source_address_key = left_cand.address_key
                );
                """
            )
        )
        if has_multi_hop:
            raise RuntimeError("provider-directory address alias integrity violation: frozen candidate multi-hop")
        await fhir.db.status(f"ALTER TABLE {cand_ref} SET (parallel_workers = {workers});")
        await fhir.db.status(f"ANALYZE {cand_ref};")
        return cand_count


async def _validate_and_apply_alias_candidates(
    fhir: Any,
    *,
    validation_sql: str,
    validated_ref: str,
    stage_ref: str,
    assignments: str,
    workers: int,
    work_mem: str,
    created_scratch_refs: list[str],
) -> int:
    """Revalidate distinct candidates in parallel and apply one atomic Tid Scan UPDATE."""
    async with fhir.db.transaction():
        await fhir.db.status(f"SET LOCAL max_parallel_workers_per_gather = {workers};")
        await fhir.db.status("SET LOCAL min_parallel_table_scan_size = 0;")
        await fhir.db.status("SET LOCAL parallel_setup_cost = 0;")
        await fhir.db.status("SET LOCAL parallel_tuple_cost = 0;")
        await fhir.db.status(f"SET LOCAL work_mem = '{work_mem}';")
        await fhir.db.status(validation_sql)
        created_scratch_refs.append(validated_ref)
        await fhir.db.status(f"ANALYZE {validated_ref};")
        expected_rows = int(
            await fhir.db.scalar(f"SELECT COALESCE(SUM(row_count), 0)::bigint FROM {validated_ref};") or 0
        )
        if expected_rows == 0:
            return 0
        updated_rows = fhir._coerce_rowcount(
            await fhir.db.status(_tid_update_sql(stage_ref, validated_ref, assignments))
        )
        if updated_rows != expected_rows:
            raise RuntimeError(
                "provider-directory address alias rewrite row count mismatch: "
                f"updated={updated_rows} expected={expected_rows}"
            )
        return updated_rows


async def _run_parallel_alias_rewrite(
    fhir: Any,
    *,
    schema: str,
    stage_ref: str,
    aliases: str,
    archive: str,
    assignments: str,
) -> int:
    """Execute deduplicated parallel CTAS revalidation and atomic Tid Scan rewrite with scratch cleanup."""
    owner_run_id = _stage_owner_run_id(fhir)
    cand_ref = fhir._unscoped_qt(schema, fhir._address_overlay_stage_table_name(owner_run_id))
    validated_ref = fhir._unscoped_qt(schema, fhir._address_overlay_stage_table_name(owner_run_id))
    workers = configured_alias_parallel_workers()
    work_mem = configured_alias_work_mem()
    created_scratch_refs: list[str] = []
    try:
        cand_count = await _stage_alias_candidates(
            fhir,
            cand_ref=cand_ref,
            stage_ref=stage_ref,
            aliases=aliases,
            archive=archive,
            workers=workers,
            work_mem=work_mem,
            created_scratch_refs=created_scratch_refs,
        )
        if cand_count == 0:
            return 0
        return await _validate_and_apply_alias_candidates(
            fhir,
            validation_sql=_validated_ctas_sql(validated_ref, cand_ref, fhir._q(schema)),
            validated_ref=validated_ref,
            stage_ref=stage_ref,
            assignments=assignments,
            workers=workers,
            work_mem=work_mem,
            created_scratch_refs=created_scratch_refs,
        )
    finally:
        if created_scratch_refs:

            async def _drop_scratch_tables() -> None:
                while created_scratch_refs:
                    await fhir._drop_address_overlay_stage_best_effort(created_scratch_refs.pop())

            await role_parallel._drain_and_reraise_cancel(_drop_scratch_tables())


async def rewrite_address_overlay_alias_rows(
    fhir: Any,
    stage_ref: str,
    aliases: str,
    archive: str,
    *,
    schema: str | None = None,
    defer_archive_fields: bool = False,
) -> tuple[int, int]:
    """Rewrite active source keys and return materialized and residual counts."""
    resolved_schema = schema or aliases.split(".", 1)[0].strip('"')
    if defer_archive_fields:
        assignments = "address_key = target.address_key"
    else:
        assignments = ", ".join(f"{col} = {expr}" for col, expr in fhir.address_overlay_alias_columns().items())
    fn_sig = f'"{resolved_schema}".{address_alias_sql.EVIDENCE_MATCH_FN_SIGNATURE}'
    has_match_fn = bool(await fhir.db.scalar("SELECT to_regprocedure(:fn_sig) IS NOT NULL;", fn_sig=fn_sig))
    if await _should_use_parallel_alias_rewrite(fhir, stage_ref, has_match_fn=has_match_fn):
        materialized = await _run_parallel_alias_rewrite(
            fhir,
            schema=resolved_schema,
            stage_ref=stage_ref,
            aliases=aliases,
            archive=archive,
            assignments=assignments,
        )
    else:
        rewrite_sql = address_alias_sql.overlay_alias_rewrite_sql(
            schema=resolved_schema,
            stage_ref=stage_ref,
            aliases=aliases,
            archive=archive,
            assignments=assignments,
            has_evidence_match_fn=has_match_fn,
        )
        materialized = fhir._coerce_rowcount(await fhir.db.status(rewrite_sql))
    residual_sql = address_alias_sql.residual_alias_source_count_sql(
        schema=resolved_schema,
        stage_relation=stage_ref,
        archive_relation=archive,
        alias_relation=aliases,
        has_evidence_match_fn=has_match_fn,
        has_alias_kind=True,
    )
    return materialized, int(await fhir.db.scalar(residual_sql) or 0)


def overlay_index_statements(
    fhir: Any,
    schema: str,
    table_name: str,
    *,
    include_premise_index: bool = False,
    include_scope_index: bool = False,
    is_partitioned: bool = False,
) -> list[str]:
    """Return overlay CREATE INDEX statements ordered largest-first for concurrent scheduling."""
    if is_partitioned:
        from process import provider_directory_address_overlay_partitioning as overlay_partitioning

        return overlay_partitioning.overlay_partition_index_statements(fhir, schema, table_name, if_not_exists=True)
    table_ref = fhir._qt(schema, table_name)
    statements = [
        f"CREATE UNIQUE INDEX IF NOT EXISTS {fhir._q(fhir._address_overlay_index_name(table_name, 'source_record_idx'))} "
        f"ON {table_ref} (source_record_id);",
    ]
    if include_scope_index:
        statements.append(
            f"""
            CREATE INDEX IF NOT EXISTS {fhir._q(fhir._address_overlay_index_name(table_name, "source_run_resource_idx"))}
                ON {table_ref} (source_id, last_seen_run_id, resource_type, resource_id);
            """
        )
    if include_premise_index:
        statements.append(
            f"""
            CREATE INDEX IF NOT EXISTS {fhir._q(fhir._address_overlay_index_name(table_name, "npi_premise_key_idx"))}
                ON {table_ref} (npi, premise_key)
             WHERE premise_key IS NOT NULL;
            """
        )
    statements.extend(
        [
            f"""
            CREATE INDEX IF NOT EXISTS {fhir._q(fhir._address_overlay_index_name(table_name, "phone_idx"))}
                ON {table_ref} (phone_number, npi)
             WHERE phone_number IS NOT NULL AND phone_number <> '';
            """,
            f"CREATE INDEX IF NOT EXISTS {fhir._q(fhir._address_overlay_index_name(table_name, 'npi_idx'))} "
            f"ON {table_ref} (npi);",
            f"CREATE INDEX IF NOT EXISTS {fhir._q(fhir._address_overlay_index_name(table_name, 'address_key_idx'))} "
            f"ON {table_ref} (address_key);",
            f"CREATE INDEX IF NOT EXISTS {fhir._q(fhir._address_overlay_index_name(table_name, 'source_idx'))} "
            f"ON {table_ref} (source_id);",
        ]
    )
    return statements


async def _run_stage_index_statement(fhir: Any, statement: str, *, maintenance_workers: int) -> None:
    if getattr(fhir.db, "engine", None) is None:
        await fhir.db.status(statement)
        return
    async with fhir.db.transaction():
        await fhir.db.status(f"SET LOCAL max_parallel_maintenance_workers = {maintenance_workers};")
        await fhir.db.status(statement)


async def create_overlay_indexes(
    fhir: Any,
    schema: str,
    table_name: str,
    *,
    include_premise_index: bool = False,
    include_scope_index: bool = False,
    parallel: bool = False,
    is_partitioned: bool = False,
) -> None:
    """Create overlay indexes sequentially on live tables or bounded-parallel on private stages."""
    statements = overlay_index_statements(
        fhir,
        schema,
        table_name,
        include_premise_index=include_premise_index,
        include_scope_index=include_scope_index,
        is_partitioned=is_partitioned,
    )
    can_parallelize = (
        parallel
        and not is_partitioned
        and table_name != fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
        and _uses_real_database(fhir)
        and not _has_outer_transaction(fhir)
        and not role_parallel._is_admitted_overlay_build(fhir)
    )
    concurrency = configured_stage_index_concurrency(fhir) if can_parallelize else 1
    if not can_parallelize:
        for statement in statements:
            await fhir.db.status(statement)
        return
    maintenance_workers = _env_int(
        "HLTHPRT_OVERLAY_STAGE_INDEX_MAINTENANCE_WORKERS",
        DEFAULT_STAGE_INDEX_MAINTENANCE_WORKERS,
        minimum=0,
        maximum=4,
    )
    factories = [
        (lambda stmt=stmt: _run_stage_index_statement(fhir, stmt, maintenance_workers=maintenance_workers))
        for stmt in statements
    ]
    await role_parallel._run_bounded(
        factories,
        concurrency=concurrency,
        progress_stage="building indexes",
        progress_unit="indexes",
        heartbeat_enabled=True,
    )
