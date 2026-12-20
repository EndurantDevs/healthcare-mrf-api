# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Stage naming, partition-safety checks, and orphan cleanup for address overlay builds."""

from __future__ import annotations

import os
from typing import Any


def resolve_overlay_stage_owner_run_id(fhir: Any, run_id: str | None) -> str | None:
    """Prefer the active build scope's control run ID over a scoped query run ID."""
    return fhir._clean_text(fhir.overlay_keys._BUILD_SCOPE.get()[0]) or fhir._clean_text(run_id)


def sibling_overlay_stage_table_name(fhir: Any, stage_table: str) -> str:
    """Generate a distinct overlay stage name preserving any 12-hex owner prefix on stage_table."""
    owner_run_id = resolve_overlay_stage_owner_run_id(fhir, None)
    if owner_run_id:
        return fhir._address_overlay_stage_table_name(owner_run_id)
    if fhir._is_address_overlay_stage_table_name(stage_table):
        stage_suffix = stage_table.rsplit("_", 1)[-1]
        if len(stage_suffix) == fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH:
            owner_token = stage_suffix[: fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH]
            nonce_bytes = fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_NONCE_HEX_LENGTH // 2
            while True:
                candidate = f"{fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_{owner_token}{os.urandom(nonce_bytes).hex()}"
                if candidate != stage_table:
                    return candidate
    return fhir._address_overlay_stage_table_name(None)


async def assert_partitioned_relation_logged(fhir: Any, schema: str, relation: str) -> None:
    """Verify every partition in a real relation tree is LOGGED."""
    from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast

    if not overlay_alias_fast._uses_real_database(fhir):
        return
    all_logged = await fhir.db.scalar(
        "SELECT COALESCE(bool_and(c.relpersistence = 'p'), true) "
        "FROM pg_catalog.pg_partition_tree(to_regclass(:relation_ref)) AS pt "
        "JOIN pg_catalog.pg_class AS c ON c.oid = pt.relid;",
        relation_ref=fhir._qt(schema, relation),
    )
    if all_logged is not True:
        raise RuntimeError(f"Provider Directory artifact relation {schema}.{relation} contains non-LOGGED partitions")


async def assert_overlay_stage_kind_compatible(
    fhir: Any,
    schema: str,
    target_relation: str,
    stage_table: str,
    target_kind: str | None,
) -> None:
    """Refuse replacing a partitioned address overlay with a plain heap stage."""
    if target_kind == "p" and target_relation == fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE:
        stage_kind = await fhir._provider_directory_relation_attribute(schema, stage_table, "relkind")
        if stage_kind == "r":
            raise RuntimeError("cannot replace partitioned provider_directory_address_overlay with a plain heap stage")


async def fetch_address_overlay_stage_owners(
    fhir: Any,
    schema: str,
) -> dict[str, list[tuple[str, bool]]] | None:
    """Map stage owner tokens to run status and age-qualified terminal state."""
    try:
        owner_rows = await fhir.db.all(
            f"""
            SELECT run_id,
                   status,
                   FALSE AS cleanup_eligible
              FROM {fhir._qt(schema, "import_run")}
             WHERE importer IN ('provider-directory-fhir', 'entity-address-unified')
               AND status NOT IN ('succeeded', 'failed', 'canceled')
            UNION ALL
            SELECT run_id,
                   status,
                   finished_at IS NOT NULL
                   AND finished_at <= now() - make_interval(secs => :minimum_age_seconds)
                       AS cleanup_eligible
              FROM (
                    SELECT run_id, status, finished_at
                      FROM {fhir._qt(schema, "import_run")}
                     WHERE importer IN ('provider-directory-fhir', 'entity-address-unified')
                       AND status IN ('succeeded', 'failed', 'canceled')
                     ORDER BY created_at DESC
                     LIMIT :owner_history_limit
                   ) AS terminal_runs;
            """,
            minimum_age_seconds=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_MIN_AGE_SECONDS,
            owner_history_limit=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_HISTORY_LIMIT,
        )
    except Exception:
        fhir.LOGGER.warning(
            "Skipped Provider Directory overlay orphan cleanup because run ownership could not be resolved",
            exc_info=True,
        )
        return None

    owners_by_stage_token: dict[str, list[tuple[str, bool]]] = {}
    for owner_row in owner_rows:
        owner_run_id = fhir._clean_text(owner_row[0] if owner_row else None)
        owner_status = fhir._clean_text(owner_row[1] if owner_row else None) or ""
        if not owner_run_id:
            continue
        owner_stage_token = fhir._address_overlay_stage_owner_token(owner_run_id)
        owners_by_stage_token.setdefault(owner_stage_token, []).append((owner_status, bool(owner_row[2])))
    return owners_by_stage_token


async def fetch_address_overlay_stage_catalog_rows(fhir: Any, schema: str) -> list[Any]:
    """List a bounded set of syntactically eligible overlay stage relations."""
    stage_name_pattern = fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX.replace("_", r"\_") + r"\_%"
    return await fhir.db.all(
        """
        SELECT cls.relname
          FROM pg_catalog.pg_class AS cls
          JOIN pg_catalog.pg_namespace AS ns ON ns.oid = cls.relnamespace
         WHERE ns.nspname = :schema_name
           AND cls.relkind IN ('r', 'p') AND NOT cls.relispartition
           AND cls.relname LIKE :stage_name_pattern ESCAPE '\\'
         ORDER BY cls.relname
         LIMIT :scan_limit;
        """,
        schema_name=schema,
        stage_name_pattern=stage_name_pattern,
        scan_limit=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CATALOG_SCAN_LIMIT,
    )


async def _execute_bounded_stage_drop(
    fhir: Any,
    stage_ref: str,
    *,
    lock_timeout: str,
) -> None:
    """Execute DROP TABLE IF EXISTS under a bounded lock_timeout without leaking outer settings."""
    from process import provider_directory_address_overlay_schema as overlay_schema
    from process.entity_address_cutover_contract import preserve_transaction_sql_settings
    from process.entity_address_unified import _sql_literal

    drop_sql = f"DROP TABLE IF EXISTS {stage_ref};"
    if not overlay_schema._has_transactional_alter_support(fhir.db):
        await fhir.db.status(drop_sql)
        return
    timeout_sql = f"SET LOCAL lock_timeout = '{lock_timeout}';"
    has_outer_tx = hasattr(fhir.db, "_transaction_binding") and fhir.db._transaction_binding() is not None
    if has_outer_tx:
        async with preserve_transaction_sql_settings(fhir.db, ("lock_timeout",), _sql_literal):
            await fhir.db.status(timeout_sql)
            await fhir.db.status(drop_sql)
    else:
        async with fhir.db.transaction():
            await fhir.db.status(timeout_sql)
            await fhir.db.status(drop_sql)


async def drop_address_overlay_stage_best_effort(fhir: Any, stage_ref: str) -> None:
    """Drop an overlay stage under a 500ms lock timeout, logging and leaving busy stages for orphan cleanup."""
    try:
        await _execute_bounded_stage_drop(fhir, stage_ref, lock_timeout="500ms")
    except Exception:  # pragma: no cover - cleanup best effort
        fhir.LOGGER.warning(
            "Failed to clean Provider Directory address overlay stage %s",
            stage_ref,
            exc_info=True,
        )


async def drop_orphan_stage_with_lock_timeout(
    fhir: Any,
    schema: str,
    table_name: str,
) -> str:
    """Drop one orphan stage under a short lock_timeout, returning 'removed' or 'busy'."""
    try:
        await _execute_bounded_stage_drop(fhir, fhir._qt(schema, table_name), lock_timeout="100ms")
    except Exception as exc:
        if fhir._is_provider_directory_artifact_cutover_retryable(exc):
            fhir.LOGGER.warning(
                "Skipped busy Provider Directory orphan address overlay stage %s.%s",
                schema,
                table_name,
            )
            return "busy"
        raise
    return "removed"


async def cleanup_orphan_address_overlay_stages(
    fhir: Any,
    schema: str,
    *,
    current_stage_table: str,
) -> dict[str, int]:
    """Drop only old stages owned by terminal Provider Directory runs."""
    if not fhir._is_address_overlay_stage_table_name(current_stage_table):
        raise ValueError(f"invalid Provider Directory address overlay stage: {current_stage_table!r}")
    cleanup_counts_by_status = fhir._address_overlay_stage_cleanup_counts()
    owners_by_stage_token = await fhir._address_overlay_stage_owners(schema)
    if owners_by_stage_token is None:
        cleanup_counts_by_status["ownership_unavailable"] = 1
        return cleanup_counts_by_status

    stage_name_rows = await fhir._address_overlay_stage_catalog_rows(schema)
    for stage_name_row in stage_name_rows:
        table_name = fhir._clean_text(stage_name_row[0] if stage_name_row else None)
        cleanup_counts_by_status["scanned"] += 1
        retention_status = fhir._address_overlay_stage_retention_status(
            table_name,
            current_stage_table,
            owners_by_stage_token,
        )
        if retention_status:
            cleanup_counts_by_status[retention_status] += 1
        if retention_status == "rejected":
            fhir.LOGGER.warning("Rejected invalid Provider Directory address overlay stage from catalog")
        if retention_status:
            continue
        assert table_name is not None
        if cleanup_counts_by_status["removed"] >= fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_LIMIT:
            continue
        drop_outcome = await drop_orphan_stage_with_lock_timeout(fhir, schema, table_name)
        if drop_outcome == "removed":
            cleanup_counts_by_status["removed"] += 1
        else:
            cleanup_counts_by_status["active_stage_retained"] += 1
    return cleanup_counts_by_status


async def drain_overlay_cleanup_if_unbound(fhir: Any, awaitable: Any) -> Any:
    """Shield a cleanup sequence outside a transaction, or run directly when transaction-bound."""
    if hasattr(fhir.db, "_transaction_binding") and fhir.db._transaction_binding() is not None:
        return await awaitable
    from process import provider_directory_address_overlay_verify as overlay_verify

    return await overlay_verify.drain_overlay_cleanup(awaitable)


async def drain_overlay_stage_drop_on_cancel(fhir: Any, stage_ref: str) -> None:
    """Shield best-effort stage drop outside a transaction, or run directly when transaction-bound."""
    await drain_overlay_cleanup_if_unbound(fhir, fhir._drop_address_overlay_stage_best_effort(stage_ref))


async def backfill_stage_premise_keys(fhir: Any, schema: str, stage_ref: str) -> int:
    """Replace staged premise keys with the current unmerged archive value across partitions."""
    if not await fhir._is_table_present(schema, "address_archive_v2"):
        return fhir._coerce_rowcount(
            await fhir.db.status(f"UPDATE {stage_ref} SET premise_key = NULL WHERE premise_key IS NOT NULL;")
        )
    archive_ref = fhir._qt(schema, "address_archive_v2")
    return fhir._coerce_rowcount(
        await fhir.db.status(
            f"""
            WITH desired_premise AS MATERIALIZED (
                SELECT stage_source.tableoid AS stage_tableoid,
                       stage_source.ctid AS stage_row_id,
                       archive.premise_key
                  FROM {stage_ref} AS stage_source
                  LEFT JOIN {archive_ref} AS archive
                    ON archive.address_key = stage_source.address_key
                   AND archive.merged_into IS NULL
                 WHERE stage_source.address_key IS NOT NULL
                   AND stage_source.premise_key IS DISTINCT FROM archive.premise_key
            )
            UPDATE {stage_ref} AS stage_row
               SET premise_key = desired_premise.premise_key
              FROM desired_premise
             WHERE desired_premise.stage_tableoid = stage_row.tableoid
               AND desired_premise.stage_row_id = stage_row.ctid
               AND stage_row.premise_key IS DISTINCT FROM desired_premise.premise_key;
            """
        )
    )


async def dedupe_stage_rows(
    fhir: Any,
    stage_ref: str,
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
    resource_types: list[str] | tuple[str, ...] | None = None,
) -> int:
    """Delete lower-ranked duplicate source_record_id rows safely across partitioned leaves."""
    where_clauses: list[str] = []
    query_param_dict: dict[str, Any] = {}
    cleaned_source_ids = fhir._clean_source_id_list(source_ids)
    if cleaned_source_ids:
        where_clauses.append("source_id = ANY(CAST(:dedupe_source_ids AS varchar[]))")
        query_param_dict["dedupe_source_ids"] = cleaned_source_ids
    cleaned_resource_types = [
        resource_type
        for resource_type in (fhir._clean_text(entry) for entry in (resource_types or ()))
        if resource_type
    ]
    if cleaned_resource_types:
        where_clauses.append("resource_type = ANY(CAST(:dedupe_resource_types AS varchar[]))")
        query_param_dict["dedupe_resource_types"] = cleaned_resource_types
    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    return fhir._coerce_rowcount(
        await fhir.db.status(
            f"""
            WITH dup_keys AS MATERIALIZED (
                SELECT source_record_id AS dup_source_record_id
                  FROM {stage_ref}
                 {where_sql}
                 GROUP BY source_record_id
                HAVING count(*) > 1
            ),
            ranked AS (
                SELECT
                    stage_source.tableoid,
                    stage_source.ctid,
                    row_number() OVER (
                        PARTITION BY stage_source.source_record_id
                        ORDER BY {fhir.ADDRESS_OVERLAY_DUPLICATE_ORDER}
                    ) AS duplicate_rank
                  FROM {stage_ref} AS stage_source
                  JOIN dup_keys
                    ON dup_keys.dup_source_record_id = stage_source.source_record_id
                 {where_sql}
            )
            DELETE FROM {stage_ref} AS stage_row
             USING ranked
             WHERE stage_row.tableoid = ranked.tableoid
               AND stage_row.ctid = ranked.ctid
               AND ranked.duplicate_rank > 1;
            """,
            **query_param_dict,
        )
    )
