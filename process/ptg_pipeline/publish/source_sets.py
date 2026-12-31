# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Logical snapshot source-set publication, cleanup, and reuse validation."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_lifecycle_lock import (
    acquire_ptg2_source_lifecycle_lock,
    ptg2_lifecycle_transaction,
    run_with_ptg2_lifecycle_retry,
)
from process.ptg_parts.ptg2_shared_audit import sealed_audit_sample_metadata
from process.ptg_parts.ptg2_shared_blocks import PTG2_V3_SHARED_GENERATION
from process.ptg_parts.ptg2_shared_publish import _validated_coverage_scope_id
from process.ptg_parts.ptg2_shared_reuse import (
    SharedLogicalPlanScope,
    SharedSnapshotSourceAssignment,
    deterministic_source_key_assignments,
    shared_source_set_metadata,
)
from process.ptg_parts.ptg2_snapshot_sources_tx import (
    SnapshotSourcesTxContext,
    publish_snapshot_sources_with_retry,
)
from process.ptg_parts.ptg2_v4_stale_metadata_fence import lock_writable_snapshot
from process.ptg_pipeline.publish.compat import publish_override


def _row_mapping(row: Any) -> dict[str, Any]:
    mapping = getattr(row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    if isinstance(row, Mapping):
        return dict(row)
    return dict(row or {})


def _snapshot_source_rows(
    *,
    snapshot_id: str,
    assignments: Iterable[SharedSnapshotSourceAssignment],
) -> list[dict[str, Any]]:
    normalized_snapshot_id = str(snapshot_id or "").strip()
    if not normalized_snapshot_id or len(normalized_snapshot_id) > 96:
        raise ValueError("strict V3 source publication requires a valid snapshot_id")
    source_records = [
        {
            "snapshot_id": normalized_snapshot_id,
            "source_key": int(assignment.source_key),
            **assignment.identity.as_dict(),
            "raw_container_sha256": assignment.raw_container_sha256,
            "logical_json_sha256": assignment.logical_json_sha256,
            "logical_hash_deferred": assignment.logical_hash_deferred,
            "source_trace_set_hash": str(assignment.source_trace_set_hash),
        }
        for assignment in assignments
    ]
    if not source_records or [source_record["source_key"] for source_record in source_records] != list(
        range(len(source_records))
    ):
        raise ValueError("strict V3 snapshot source keys must be complete and dense")
    source_key_assigner = publish_override(
        "deterministic_source_key_assignments",
        deterministic_source_key_assignments,
    )
    expected_dense = source_key_assigner(
        {field_name: source_record[field_name] for field_name in ("source_type", "identity_kind", "identity_sha256")}
        for source_record in source_records
    )
    if any(
        source_key != source_record["source_key"]
        or identity.as_dict()
        != {field_name: source_record[field_name] for field_name in ("source_type", "identity_kind", "identity_sha256")}
        for source_record, (source_key, identity) in zip(source_records, expected_dense, strict=False)
    ):
        raise ValueError("strict V3 snapshot source keys do not match physical artifact ordinals")
    return source_records


def _logical_snapshot_source_set_update_sql(schema: str) -> str:
    """Build the guarded logical source-set update without touching layouts."""
    return f"""
        WITH expected_source_set AS (
            SELECT jsonb_build_object(
                'contract', CAST(:source_set_contract AS text),
                'source_count', CAST(:source_set_count AS integer),
                'raw_container_sha256_digest', CAST(:source_set_digest AS text)
            ) AS value
        )
        UPDATE {schema}.ptg2_snapshot AS snapshot
           SET manifest = CAST(
               jsonb_set(
                   COALESCE(snapshot.manifest::jsonb, '{{}}'::jsonb),
                   '{{serving_index}}',
                   COALESCE(
                       snapshot.manifest::jsonb->'serving_index',
                       '{{}}'::jsonb
                   ) || jsonb_build_object(
                       'source_set', expected_source_set.value
                   ),
                   true
               ) AS json
           )
          FROM expected_source_set
         WHERE snapshot.snapshot_id = :snapshot_id
           AND snapshot.status = 'building'
           AND jsonb_typeof(COALESCE(
               snapshot.manifest::jsonb->'serving_index',
               '{{}}'::jsonb
           )) = 'object'
           AND (
               snapshot.manifest::jsonb #> '{{serving_index,source_set}}' IS NULL
               OR snapshot.manifest::jsonb #> '{{serving_index,source_set}}'
                   = expected_source_set.value
           )
        RETURNING snapshot.manifest::jsonb
            #> '{{serving_index,source_set}}' AS snapshot_source_set
    """


async def _persist_logical_snapshot_source_set(
    session: Any,
    *,
    schema: str,
    snapshot_id: str,
    source_set_by_field: Mapping[str, Any],
) -> None:
    """Seal one logical source set without changing reusable physical metadata."""
    active_db = publish_override("db", db)
    sql_builder = publish_override(
        "_logical_snapshot_source_set_update_sql",
        _logical_snapshot_source_set_update_sql,
    )
    update_result = await session.execute(
        active_db.text(sql_builder(schema)),
        {
            "snapshot_id": str(snapshot_id),
            "source_set_contract": source_set_by_field["contract"],
            "source_set_count": source_set_by_field["source_count"],
            "source_set_digest": source_set_by_field["raw_container_sha256_digest"],
        },
    )
    updated_row = update_result.first()
    persisted_source_set = _row_mapping(updated_row).get("snapshot_source_set") if updated_row is not None else None
    if persisted_source_set != dict(source_set_by_field):
        raise RuntimeError(f"PTG snapshot {snapshot_id} has a conflicting logical source-set seal")


def _normalized_plan_scopes(
    plan_scopes: Iterable[SharedLogicalPlanScope],
) -> tuple[SharedLogicalPlanScope, ...]:
    normalized_scopes = tuple(
        sorted(
            {
                SharedLogicalPlanScope(
                    plan_id=str(scope.plan_id or "").strip(),
                    plan_id_type=str(scope.plan_id_type or "").strip().lower(),
                    plan_market_type=str(scope.plan_market_type or "").strip().lower(),
                )
                for scope in plan_scopes
                if str(scope.plan_id or "").strip()
            }
        )
    )
    if not normalized_scopes:
        raise ValueError("strict V3 source publication requires logical plans")
    return normalized_scopes


async def publish_shared_v3_snapshot_sources(
    *,
    schema_name: str,
    snapshot_id: str,
    plan_scopes: Iterable[SharedLogicalPlanScope],
    coverage_scope_id: bytes,
    assignments: Iterable[SharedSnapshotSourceAssignment],
) -> tuple[dict[str, Any], ...]:
    """Publish immutable source and logical-plan mappings for one snapshot."""
    source_records = publish_override("_snapshot_source_rows", _snapshot_source_rows)(
        snapshot_id=snapshot_id,
        assignments=assignments,
    )
    source_set_by_field = publish_override("shared_source_set_metadata", shared_source_set_metadata)(
        source_record["raw_container_sha256"] for source_record in source_records
    )
    scope_id = publish_override("_validated_coverage_scope_id", _validated_coverage_scope_id)(coverage_scope_id)
    normalized_plan_scopes = _normalized_plan_scopes(plan_scopes)
    tx_ctx = SnapshotSourcesTxContext(
        schema_name=schema_name,
        schema=_quote_ident(schema_name),
        snapshot_id=str(snapshot_id),
        scope_id=scope_id,
        primary_plan=normalized_plan_scopes[0],
        normalized_plan_scopes=normalized_plan_scopes,
        source_records=source_records,
        source_set_by_field=source_set_by_field,
    )
    await publish_override("publish_snapshot_sources_with_retry", publish_snapshot_sources_with_retry)(
        publish_override("db", db),
        tx_ctx,
        publish_override("_persist_logical_snapshot_source_set", _persist_logical_snapshot_source_set),
        acquire_lifecycle_lock=publish_override(
            "acquire_ptg2_source_lifecycle_lock",
            acquire_ptg2_source_lifecycle_lock,
        ),
        lock_snapshot=publish_override("lock_writable_snapshot", lock_writable_snapshot),
    )
    return tuple(source_records)


async def _delete_unbound_snapshot_source_metadata(
    session: Any,
    *,
    schema: str,
    snapshot_id: str,
) -> None:
    """Delete the two logical-source relations while no binding exists."""
    active_db = publish_override("db", db)
    for table_name in (
        "ptg2_v3_snapshot_source",
        "ptg2_v3_snapshot_scope",
    ):
        await session.execute(
            active_db.text(
                f"""
                DELETE FROM {schema}.{table_name} AS owned
                 WHERE owned.snapshot_id = :snapshot_id
                   AND NOT EXISTS (
                        SELECT 1
                          FROM {schema}.ptg2_v3_snapshot_binding AS binding
                         WHERE binding.snapshot_id = owned.snapshot_id
                   )
                """
            ),
            {"snapshot_id": str(snapshot_id)},
        )


def _can_delete_unpublished_sources(snapshot_row: Any) -> bool:
    """Allow cleanup only for unbound logical snapshots that never published."""
    snapshot_state = _row_mapping(snapshot_row) if snapshot_row is not None else {}
    return not snapshot_state.get("is_bound") and str(snapshot_state.get("status") or "") in {"building", "failed"}


async def delete_unpublished_snapshot_sources(
    *,
    schema_name: str,
    snapshot_id: str,
    internal_run_id: str | None = None,
) -> None:
    """Remove failed logical metadata without releasing or changing shared layouts."""
    schema = _quote_ident(schema_name)
    active_db = publish_override("db", db)
    lifecycle_tx = publish_override("ptg2_lifecycle_transaction", ptg2_lifecycle_transaction)
    lifecycle_lock = publish_override(
        "acquire_ptg2_source_lifecycle_lock",
        acquire_ptg2_source_lifecycle_lock,
    )
    writable_lock = publish_override("lock_writable_snapshot", lock_writable_snapshot)
    can_delete = publish_override("_can_delete_unpublished_sources", _can_delete_unpublished_sources)
    delete_metadata = publish_override(
        "_delete_unbound_snapshot_source_metadata",
        _delete_unbound_snapshot_source_metadata,
    )
    retry_runner = publish_override("run_with_ptg2_lifecycle_retry", run_with_ptg2_lifecycle_retry)

    async def _delete_tx() -> None:
        async with lifecycle_tx(
            active_db, busy_message=f"PTG snapshot cleanup fence is busy for {snapshot_id}; retry"
        ) as session:
            await lifecycle_lock(session, source_key=f"snapshot_{snapshot_id}")
            await writable_lock(
                session,
                active_db,
                schema_name=schema_name,
                snapshot_id=snapshot_id,
                internal_run_id=internal_run_id,
            )
            snapshot_result = await session.execute(
                active_db.text(
                    f"SELECT snapshot.status, EXISTS (SELECT 1 FROM {schema}.ptg2_v3_snapshot_binding AS b "
                    f"WHERE b.snapshot_id = snapshot.snapshot_id) AS is_bound "
                    f"FROM {schema}.ptg2_snapshot AS snapshot WHERE snapshot.snapshot_id = :snapshot_id FOR UPDATE"
                ),
                {"snapshot_id": str(snapshot_id)},
            )
            if can_delete(snapshot_result.first()):
                await delete_metadata(session, schema=schema, snapshot_id=snapshot_id)

    await retry_runner(_delete_tx)


async def validate_reused_snapshot_sources(
    *,
    schema_name: str,
    snapshot_key: int,
    logical_snapshot_id: str,
    expected_generation: str = PTG2_V3_SHARED_GENERATION,
) -> dict[str, Any]:
    """Validate reused physical audit source keys against this logical dictionary."""
    active_db = publish_override("db", db)
    audit_loader = publish_override("sealed_audit_sample_metadata", sealed_audit_sample_metadata)
    async with active_db.transaction() as session:
        return await audit_loader(
            session,
            schema_name=schema_name,
            snapshot_key=int(snapshot_key),
            logical_snapshot_id=str(logical_snapshot_id),
            expected_generation=expected_generation,
        )


delete_unpublished_shared_v3_snapshot_sources = delete_unpublished_snapshot_sources
validate_reused_shared_v3_snapshot_sources = validate_reused_snapshot_sources
