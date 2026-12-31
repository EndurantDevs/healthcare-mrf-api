# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Support stage table creation and bounded concurrent indexing helpers."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from db.models import EntityAddressUnified
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_publish_validation as publish_guard
from process.addresses.compat import unified_override
from process.addresses.constants import (
    DEFAULT_SUPPORT_HEAP_LOAD,
    DEFAULT_SUPPORT_INDEX_CONCURRENCY,
)
from process.addresses.runtime import env_int
from process.addresses.staging.profiles import support_stage_classes
from process.addresses.staging.stage_indexes import (
    create_stage_indexes,
    drop_stage_primary_key_sql,
    ensure_stage_primary_key,
)
from process.live_progress import enqueue_live_progress

__all__ = (
    "_SupportIndexProgress",
    "create_support_stage_indexes",
    "index_support_stage",
    "prepare_support_stage_tables",
    "report_support_index_progress",
    "run_concurrent_support_indexes",
)


async def prepare_support_stage_tables(db_schema: str, import_date: str) -> dict[type, type]:
    """Create support stage tables and optionally drop PKs for heap loading."""
    admission = unified_override("preparation_admission", preparation_admission)
    support_cls_fn = unified_override("_support_stage_classes", support_stage_classes)
    stage_classes = publish_guard.support_stage_classes_for_schema(
        support_cls_fn,
        EntityAddressUnified,
        import_date,
        db_schema,
    )
    should_use_heap_load = bool(unified_override("DEFAULT_SUPPORT_HEAP_LOAD", DEFAULT_SUPPORT_HEAP_LOAD))
    for stage_cls in stage_classes.values():
        await admission.create_stage_table(db_schema, stage_cls)
        if should_use_heap_load:
            await admission.stage_status(drop_stage_primary_key_sql(db_schema, stage_cls.__tablename__))
    return stage_classes


@dataclass
class _SupportIndexProgress:
    context: dict[str, Any]
    db_schema: str
    run_id: str | None
    concurrency: int
    total: int
    lock: asyncio.Lock
    completed: int = 0


async def report_support_index_progress(
    progress: _SupportIndexProgress,
    index: int,
    table_name: str,
    *,
    is_completed: bool,
) -> None:
    """Emit serialized start or completion progress for one support table."""
    if not progress.run_id:
        return
    enqueue = unified_override("enqueue_live_progress", enqueue_live_progress)
    async with progress.lock:
        if is_completed:
            progress.completed += 1
        done = progress.completed
        message = (
            f"indexed support table {index}/{progress.total}: {table_name}"
            if is_completed
            else (f"indexing support table {index}/{progress.total}: {table_name} (concurrency {progress.concurrency})")
        )
        enqueue(
            run_id=progress.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified indexing support tables",
            unit="tables",
            done=done,
            total=progress.total,
            pct=99,
            message=message,
        )


async def index_support_stage(
    progress: _SupportIndexProgress,
    index: int,
    stage_cls: Any,
) -> None:
    """Restore a support table primary key and build its additional indexes."""
    report_progress_fn = unified_override("_report_support_index_progress", report_support_index_progress)
    ensure_pk_fn = unified_override("_ensure_stage_primary_key", ensure_stage_primary_key)
    create_indexes_fn = unified_override("_create_stage_indexes", create_stage_indexes)
    table_name = stage_cls.__tablename__
    await report_progress_fn(
        progress,
        index,
        table_name,
        is_completed=False,
    )
    await ensure_pk_fn(
        stage_cls,
        progress.db_schema,
        context=progress.context,
    )
    await create_indexes_fn(
        stage_cls,
        progress.db_schema,
        context=progress.context,
    )
    await report_progress_fn(
        progress,
        index,
        table_name,
        is_completed=True,
    )


async def run_concurrent_support_indexes(
    progress: _SupportIndexProgress,
    stage_table_classes: list[type],
) -> None:
    """Run support indexing with bounded concurrency and propagate cancellation."""
    admission = unified_override("preparation_admission", preparation_admission)
    index_fn = unified_override("_index_support_stage", index_support_stage)
    semaphore = asyncio.Semaphore(progress.concurrency)

    async def _guarded(index: int, stage_cls: type) -> None:
        async with semaphore:
            await index_fn(progress, index, stage_cls)

    index_results = await admission.gather(
        *(_guarded(index, stage_cls) for index, stage_cls in enumerate(stage_table_classes, start=1)),
        return_exceptions=True,
    )
    for index_result in index_results:
        if isinstance(index_result, BaseException):
            raise index_result


async def create_support_stage_indexes(
    stage_classes: dict[type, type],
    db_schema: str,
    *,
    context: dict[str, Any] | None = None,
    run_id: str | None = None,
) -> None:
    """Build support-table primary keys and indexes with bounded concurrency."""
    admission = unified_override("preparation_admission", preparation_admission)
    env_int_fn = unified_override("_env_int", env_int)
    default_concurrency = unified_override("DEFAULT_SUPPORT_INDEX_CONCURRENCY", DEFAULT_SUPPORT_INDEX_CONCURRENCY)

    phase_context = context if context is not None else {}
    stage_table_classes = list(stage_classes.values())
    if not stage_table_classes:
        return
    index_concurrency = min(
        env_int_fn(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SUPPORT_INDEX_CONCURRENCY",
            default_concurrency,
            minimum=1,
        ),
        len(stage_table_classes),
    )
    if admission._ADMISSION.get() is not None:
        index_concurrency = 1  # Primary-key DDL must not compete with sibling ownership locks.
    phase_context["support_stage_index_concurrency"] = index_concurrency
    progress = _SupportIndexProgress(
        context=phase_context,
        db_schema=db_schema,
        run_id=run_id,
        concurrency=index_concurrency,
        total=len(stage_table_classes),
        lock=asyncio.Lock(),
    )
    if index_concurrency <= 1 or len(stage_table_classes) == 1:
        index_fn = unified_override("_index_support_stage", index_support_stage)
        for index, stage_cls in enumerate(stage_table_classes, start=1):
            await index_fn(progress, index, stage_cls)
        return
    run_concurrent_fn = unified_override("_run_concurrent_support_indexes", run_concurrent_support_indexes)
    await run_concurrent_fn(progress, stage_table_classes)
