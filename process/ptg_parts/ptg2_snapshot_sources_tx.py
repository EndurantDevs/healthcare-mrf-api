# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Retryable transaction helpers for publishing PTG logical snapshot scopes and sources."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Mapping

from process.ptg_parts.ptg2_code_dict import row_to_dict
from process.ptg_parts.ptg2_lifecycle_lock import (
    acquire_ptg2_source_lifecycle_lock,
    run_with_ptg2_lifecycle_retry,
)
from process.ptg_parts.ptg2_shared_reuse import SharedLogicalPlanScope
from process.ptg_parts.ptg2_v4_stale_metadata_fence import lock_writable_snapshot


@dataclass(frozen=True)
class SnapshotSourcesTxContext:
    """Immutable inputs for publishing logical snapshot scopes and source rows."""

    schema_name: str
    schema: str
    snapshot_id: str
    scope_id: bytes
    primary_plan: SharedLogicalPlanScope
    normalized_plan_scopes: tuple[SharedLogicalPlanScope, ...]
    source_records: list[dict[str, Any]]
    source_set_by_field: Mapping[str, Any]


async def _upsert_and_verify_plan_scopes(
    database: Any,
    session: Any,
    ctx: SnapshotSourcesTxContext,
) -> None:
    """Persist and verify every logical plan scope row for the snapshot."""

    plan_scope_records = [
        {
            "snapshot_id": ctx.snapshot_id,
            "plan_id": logical_plan.plan_id,
            "plan_market_type": logical_plan.plan_market_type,
        }
        for logical_plan in ctx.normalized_plan_scopes
    ]
    await session.execute(
        database.text(
            f"INSERT INTO {ctx.schema}.ptg2_v3_snapshot_plan_scope "
            "(snapshot_id, plan_id, plan_market_type) VALUES (:snapshot_id, :plan_id, :plan_market_type) "
            "ON CONFLICT (snapshot_id, plan_id, plan_market_type) DO NOTHING"
        ),
        plan_scope_records,
    )
    observed_plan_result = await session.execute(
        database.text(
            f"SELECT plan_id, plan_market_type FROM {ctx.schema}.ptg2_v3_snapshot_plan_scope "
            "WHERE snapshot_id = :snapshot_id ORDER BY plan_id, plan_market_type"
        ),
        {"snapshot_id": ctx.snapshot_id},
    )
    observed_plans = {
        (
            str(row_to_dict(plan_scope_row).get("plan_id") or ""),
            str(row_to_dict(plan_scope_row).get("plan_market_type") or ""),
        )
        for plan_scope_row in observed_plan_result
    }
    expected_plans = {
        (logical_plan.plan_id, logical_plan.plan_market_type) for logical_plan in ctx.normalized_plan_scopes
    }
    if observed_plans != expected_plans:
        raise RuntimeError(f"PTG snapshot {ctx.snapshot_id} has stale logical plan mappings")


async def _upsert_and_verify_snapshot_scope(
    database: Any,
    session: Any,
    ctx: SnapshotSourcesTxContext,
) -> None:
    """Persist and verify primary and full logical plan-scope rows."""

    await session.execute(
        database.text(
            f"INSERT INTO {ctx.schema}.ptg2_v3_snapshot_scope "
            "(snapshot_id, plan_id, plan_market_type, coverage_scope_id) "
            "VALUES (:snapshot_id, :plan_id, :plan_market_type, :coverage_scope_id) "
            "ON CONFLICT (snapshot_id) DO NOTHING"
        ),
        {
            "snapshot_id": ctx.snapshot_id,
            "plan_id": ctx.primary_plan.plan_id,
            "plan_market_type": ctx.primary_plan.plan_market_type,
            "coverage_scope_id": ctx.scope_id,
        },
    )
    scope_result = await session.execute(
        database.text(
            f"SELECT plan_id, plan_market_type, coverage_scope_id "
            f"FROM {ctx.schema}.ptg2_v3_snapshot_scope WHERE snapshot_id = :snapshot_id"
        ),
        {"snapshot_id": ctx.snapshot_id},
    )
    scope_by_field = row_to_dict(scope_result.first())
    if (
        str(scope_by_field.get("plan_id") or "") != ctx.primary_plan.plan_id
        or str(scope_by_field.get("plan_market_type") or "") != ctx.primary_plan.plan_market_type
        or bytes(scope_by_field.get("coverage_scope_id") or b"") != ctx.scope_id
    ):
        raise RuntimeError(f"PTG snapshot {ctx.snapshot_id} already has another immutable source scope")
    await _upsert_and_verify_plan_scopes(database, session, ctx)


async def _publish_snapshot_sources_once(
    database: Any,
    ctx: SnapshotSourcesTxContext,
    persist_source_set: Callable[..., Awaitable[None]],
    *,
    acquire_lifecycle_lock: Callable[..., Awaitable[Any]] = acquire_ptg2_source_lifecycle_lock,
    lock_snapshot: Callable[..., Awaitable[Any]] = lock_writable_snapshot,
) -> None:
    """Execute one fenced transaction persisting snapshot scope and source rows."""

    async with database.transaction() as session:
        await acquire_lifecycle_lock(session, source_key=f"snapshot_{ctx.snapshot_id}")
        await lock_snapshot(session, database, schema_name=ctx.schema_name, snapshot_id=ctx.snapshot_id)
        await _upsert_and_verify_snapshot_scope(database, session, ctx)
        await session.execute(
            database.text(
                f"INSERT INTO {ctx.schema}.ptg2_v3_snapshot_source "
                "(snapshot_id, source_key, source_type, identity_kind, identity_sha256, "
                "raw_container_sha256, logical_json_sha256, logical_hash_deferred, source_trace_set_hash) "
                "VALUES (:snapshot_id, :source_key, :source_type, :identity_kind, :identity_sha256, "
                ":raw_container_sha256, :logical_json_sha256, :logical_hash_deferred, :source_trace_set_hash) "
                "ON CONFLICT (snapshot_id, source_key) DO NOTHING"
            ),
            ctx.source_records,
        )
        observed_result = await session.execute(
            database.text(
                f"SELECT snapshot_id, source_key, source_type, identity_kind, identity_sha256, "
                f"raw_container_sha256, logical_json_sha256, logical_hash_deferred, source_trace_set_hash "
                f"FROM {ctx.schema}.ptg2_v3_snapshot_source WHERE snapshot_id = :snapshot_id ORDER BY source_key"
            ),
            {"snapshot_id": ctx.snapshot_id},
        )
        observed_records = [row_to_dict(source_record) for source_record in observed_result]
        if observed_records != ctx.source_records:
            raise RuntimeError(f"PTG snapshot {ctx.snapshot_id} already has a conflicting source-key mapping")
        await persist_source_set(
            session,
            schema=ctx.schema,
            snapshot_id=ctx.snapshot_id,
            source_set_by_field=ctx.source_set_by_field,
        )


async def publish_snapshot_sources_with_retry(
    database: Any,
    ctx: SnapshotSourcesTxContext,
    persist_source_set: Callable[..., Awaitable[None]],
    *,
    acquire_lifecycle_lock: Callable[..., Awaitable[Any]] = acquire_ptg2_source_lifecycle_lock,
    lock_snapshot: Callable[..., Awaitable[Any]] = lock_writable_snapshot,
) -> None:
    """Publish snapshot scopes and source rows with bounded retry on lifecycle deferral."""

    await run_with_ptg2_lifecycle_retry(
        lambda: _publish_snapshot_sources_once(
            database,
            ctx,
            persist_source_set,
            acquire_lifecycle_lock=acquire_lifecycle_lock,
            lock_snapshot=lock_snapshot,
        )
    )


__all__ = ["SnapshotSourcesTxContext", "publish_snapshot_sources_with_retry"]
