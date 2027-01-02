# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Terminal completion persistence, heartbeats, failure recording, and abandonment cleanup."""

from __future__ import annotations

import asyncio
import datetime
import json
import os
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from db.connection import db
from db.models import PTG2ImportRun, PTG2Snapshot
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.domain import PTG2_STATUS_FAILED, PTG2_STATUS_PUBLISHED, PTG2_STATUS_VALIDATED
from process.ptg_parts.live_progress import write_live_progress
from process.ptg_parts.progress import _utcnow
from process.ptg_parts.ptg2_artifact_blobs import delete_ptg2_artifacts_for_snapshot
from process.ptg_parts.ptg2_manifest_publish import _ptg2_manifest_support_stage_table
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.ptg2_shared_blocks import PTG2_V3_SHARED_GENERATION, is_shared_layout_build_abandoned
from process.ptg_parts.ptg2_shared_gc import PTG2SharedLayoutAbandonmentDeferred, abandon_owned_v4_layout
from process.ptg_parts.ptg2_shared_snapshot_publish import delete_unpublished_snapshot_sources
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_SHARED_GENERATION
from process.ptg_parts.ptg2_v4_stale_metadata_fence import (
    is_stale_metadata_fence_error,
    lock_writable_snapshot,
    raise_stale_metadata_fence,
)
from process.ptg_parts.ptg_wave_terminal_snapshot_pin import insert_ordinary_terminal_snapshot_pin
from process.ptg_parts.snapshot_cleanup import (
    _cleanup_old_ptg2_source_tables,
    _drop_ptg2_snapshot_table_names,
    _drop_ptg2_snapshot_tables_for_manifest,
)
from process.ptg_parts.source_pointers import _current_source_snapshot_id
from process.ptg_pipeline.compat import ptg_logger, ptg_override
from process.ptg_pipeline.fenced_persistence import _push_ptg2_objects, _row_mapping
from process.ptg_pipeline.job_identity import _delete_allowed_snapshot_rows
from process.ptg_pipeline.manifest_copy import (
    _cleanup_manifest_copy_entries,
    _cleanup_strict_v3_graph_artifacts,
)
from process.ptg_pipeline.strict_v3_parse import _PendingStrictV3State, _StageTimer

_PTG2_MANIFEST_STAGE_SUPPORT_KINDS = (
    "price_atom",
    "price_set_atom",
    "price_set_summary",
)


def _ptg2_manifest_stage_table_names(serving_stage_table: str) -> list[str]:
    return [
        serving_stage_table,
        *(_ptg2_manifest_support_stage_table(serving_stage_table, kind) for kind in _PTG2_MANIFEST_STAGE_SUPPORT_KINDS),
    ]


@dataclass
class _CompletedImportPersistence:
    import_run_id: str
    import_month: datetime.date
    started_at: datetime.datetime
    options: Mapping[str, Any]
    report_payload: dict[str, Any]
    timing_payload: dict[str, Any]
    import_started_monotonic: float
    post_publish_started_monotonic: float
    post_publish_stage_timer: _StageTimer
    snapshot_id: str | None = None
    manifest_stage_table: str | None = None


def _completed_import_run_row(
    state: _CompletedImportPersistence,
    *,
    finished_at: datetime.datetime,
    report: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "import_run_id": state.import_run_id,
        "import_month": state.import_month,
        "status": PTG2_STATUS_VALIDATED,
        "started_at": state.started_at,
        "finished_at": finished_at,
        "heartbeat_at": finished_at,
        "options": dict(state.options),
        "report": dict(report),
        "error": None,
    }


def _finalize_completion_report(
    state: _CompletedImportPersistence,
) -> None:
    completed_monotonic = ptg_override("_ptg2_monotonic", time.monotonic)()
    for key, stage_seconds in state.post_publish_stage_timer.durations_by_stage.items():
        state.timing_payload[f"post_publish_{key}_seconds"] = stage_seconds
    state.timing_payload["post_publish_seconds"] = completed_monotonic - state.post_publish_started_monotonic
    state.timing_payload["total_seconds"] = completed_monotonic - state.import_started_monotonic
    state.report_payload["timings"] = state.timing_payload
    state.report_payload["timing_contract"] = {
        "version": 2,
        "total_boundary": "after_required_run_state_persistence",
        "completion_metrics_write_excluded": True,
    }


async def _persist_completed_ptg2_import_run(
    state: _CompletedImportPersistence,
) -> datetime.datetime:
    """Atomically persist completion and any required receipt retention pin."""

    if bool(state.snapshot_id) != bool(state.manifest_stage_table):
        raise ValueError("completion stage release requires both snapshot and stage identifiers")

    database = ptg_override("db", db)
    utcnow_fn = ptg_override("_utcnow", _utcnow)
    push_fn = ptg_override("_push_ptg2_objects", _push_ptg2_objects)
    provisional_finished_at = utcnow_fn()
    provisional_report_by_field = {
        **state.report_payload,
        "timings": dict(state.timing_payload),
        "timing_contract": {
            "version": 2,
            "completion_metrics_pending": True,
        },
    }
    async with database.transaction() as session:
        await push_fn(
            [
                _completed_import_run_row(
                    state,
                    finished_at=provisional_finished_at,
                    report=provisional_report_by_field,
                )
            ],
            PTG2ImportRun,
            rewrite=True,
        )
        state.post_publish_stage_timer.mark("run_state_persistence")
        _finalize_completion_report(state)
        completed_at = utcnow_fn()
        await push_fn(
            [
                _completed_import_run_row(
                    state,
                    finished_at=completed_at,
                    report=state.report_payload,
                )
            ],
            PTG2ImportRun,
            rewrite=True,
        )
        if state.snapshot_id is not None:
            await ptg_override("insert_ordinary_terminal_snapshot_pin", insert_ordinary_terminal_snapshot_pin)(
                session,
                schema_name=ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)(),
                snapshot_id=state.snapshot_id,
                internal_run_id=state.import_run_id,
                options=state.options,
            )
    return completed_at


async def _has_cleaned_terminal_stages(
    *,
    stage_table_names: list[str],
    snapshot_id: str,
    internal_run_id: str,
) -> bool:
    """Best-effort cleanup; durable stage registration remains on interruption."""

    if not stage_table_names:
        return True
    try:
        await ptg_override("_drop_ptg2_snapshot_table_names", _drop_ptg2_snapshot_table_names)(
            stage_table_names,
            snapshot_id=snapshot_id,
            internal_run_id=internal_run_id,
        )
    except asyncio.CancelledError:
        ptg_logger().warning("PTG terminal stage cleanup was cancelled after success; retry deferred")
        return False
    except Exception:
        ptg_logger().warning(
            "PTG terminal stage cleanup deferred after successful completion",
            exc_info=True,
        )
        return False
    return True


async def _has_cleaned_old_source_state(
    *,
    source_key: str,
    snapshot_id: str,
) -> bool:
    """Attempt lineage cleanup without making terminal success depend on GC."""

    try:
        await ptg_override("_cleanup_old_ptg2_source_tables", _cleanup_old_ptg2_source_tables)(
            source_key,
            {snapshot_id},
            lock_pointer_state=True,
        )
    except asyncio.CancelledError:
        ptg_logger().warning("PTG old-source cleanup was cancelled after success; retry deferred")
        return False
    except Exception:
        ptg_logger().warning(
            "PTG old-source cleanup deferred after successful completion",
            exc_info=True,
        )
        return False
    return True


def _terminal_retry_update_statement(schema: str) -> Any:
    database = ptg_override("db", db)
    return database.text(
        f"""
        UPDATE {schema}.ptg2_import_run AS internal_run
           SET status = CAST(:terminal_run_status AS varchar(32)),
               finished_at = CASE
                   WHEN internal_run.status = CAST(
                       :terminal_run_status AS varchar(32)
                   )
                    AND internal_run.finished_at IS NOT NULL
                   THEN internal_run.finished_at
                   ELSE statement_timestamp()
               END,
               heartbeat_at = CASE
                   WHEN internal_run.status = CAST(
                       :terminal_run_status AS varchar(32)
                   )
                   THEN COALESCE(
                       internal_run.heartbeat_at,
                       internal_run.finished_at,
                       statement_timestamp()
                   )
                   ELSE statement_timestamp()
               END,
               report = CASE
                   WHEN internal_run.status = CAST(
                       :terminal_run_status AS varchar(32)
                   )
                    AND COALESCE(
                       internal_run.report::jsonb,
                       '{{}}'::jsonb
                   ) <> '{{}}'::jsonb
                   THEN internal_run.report
                   ELSE snapshot.manifest
               END,
               error = NULL
          FROM {schema}.ptg2_snapshot AS snapshot
         WHERE internal_run.import_run_id = :internal_run_id
           AND snapshot.snapshot_id = :snapshot_id
           AND snapshot.import_run_id = internal_run.import_run_id
           AND snapshot.status IN (:validated_status, :published_status)
        RETURNING internal_run.import_run_id, internal_run.options
        """
    )


def _terminal_retry_options(terminal_row: Mapping[str, Any]) -> dict[str, Any]:
    options = terminal_row.get("options")
    if isinstance(options, str):
        options = json.loads(options)
    if not isinstance(options, Mapping):
        raise RuntimeError("terminal snapshot retry has invalid run options")
    return dict(options)


async def _registered_terminal_stage_names(
    session: Any,
    *,
    schema: str,
    snapshot_id: str,
    internal_run_id: str,
) -> list[str]:
    database = ptg_override("db", db)
    stage_result = await session.execute(
        database.text(
            f"""
            SELECT table_name
              FROM {schema}.ptg2_v4_attempt_stage
             WHERE snapshot_id = :snapshot_id
               AND internal_run_id = :internal_run_id
             ORDER BY table_name
            """
        ),
        {
            "snapshot_id": snapshot_id,
            "internal_run_id": internal_run_id,
        },
    )
    return [str(stage_record[0]) for stage_record in stage_result.all()]


async def _finalize_resumed_terminal_attempt(
    snapshot_attributes: Mapping[str, Any],
    *,
    internal_run_id: str,
) -> None:
    """Finish an exact terminal retry and remove any retained V4 stages."""

    snapshot_id = str(snapshot_attributes.get("snapshot_id") or "")
    snapshot_run_id = str(snapshot_attributes.get("import_run_id") or "")
    if not snapshot_id or snapshot_run_id != internal_run_id:
        raise RuntimeError("terminal snapshot retry changed its attempt pair")
    database = ptg_override("db", db)
    schema_name = ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)()
    schema = _quote_ident(schema_name)
    async with database.transaction() as session:
        assert session is not None
        await ptg_override("lock_writable_snapshot", lock_writable_snapshot)(
            session,
            database,
            schema_name=schema_name,
            snapshot_id=snapshot_id,
            internal_run_id=internal_run_id,
        )
        terminal_result = await session.execute(
            _terminal_retry_update_statement(schema),
            {
                "terminal_run_status": PTG2_STATUS_VALIDATED,
                "internal_run_id": internal_run_id,
                "snapshot_id": snapshot_id,
                "validated_status": PTG2_STATUS_VALIDATED,
                "published_status": PTG2_STATUS_PUBLISHED,
            },
        )
        terminal_record = terminal_result.first()
        if terminal_record is None:
            raise RuntimeError("terminal snapshot retry is not finalizable")
        terminal_row = _row_mapping(terminal_record)
        await ptg_override("insert_ordinary_terminal_snapshot_pin", insert_ordinary_terminal_snapshot_pin)(
            session,
            schema_name=schema_name,
            snapshot_id=snapshot_id,
            internal_run_id=internal_run_id,
            options=_terminal_retry_options(terminal_row),
        )
        registered_stage_names = await _registered_terminal_stage_names(
            session,
            schema=schema,
            snapshot_id=snapshot_id,
            internal_run_id=internal_run_id,
        )
    await _has_cleaned_terminal_stages(
        stage_table_names=registered_stage_names,
        snapshot_id=snapshot_id,
        internal_run_id=internal_run_id,
    )


async def _heartbeat_ptg2_import_run(import_run_id: str) -> None:
    """Keep the internal PTG run lease current while a long import is active."""

    interval = max(
        float(os.getenv("HLTHPRT_IMPORT_LIVE_PROGRESS_HEARTBEAT_SECONDS", "15")),
        1.0,
    )
    database = ptg_override("db", db)
    schema_name = ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)()
    schema = _quote_ident(schema_name)
    while True:
        await asyncio.sleep(interval)
        try:
            async with database.transaction() as session:
                assert session is not None
                await ptg_override("lock_writable_snapshot", lock_writable_snapshot)(
                    session,
                    database,
                    schema_name=schema_name,
                    snapshot_id="",
                    internal_run_id=import_run_id,
                )
                await session.execute(
                    database.text(
                        f"""
                        UPDATE {schema}.ptg2_import_run
                           SET heartbeat_at = timezone(
                               'UTC',
                               statement_timestamp()
                           )
                         WHERE import_run_id = :import_run_id
                           AND status IN ('pending', 'running', 'building')
                        """
                    ),
                    {"import_run_id": import_run_id},
                )
        except Exception as exc:
            if is_stale_metadata_fence_error(exc):
                raise_stale_metadata_fence(exc)
            ptg_logger().warning(
                "Failed to persist PTG2 import heartbeat for %s",
                import_run_id,
                exc_info=True,
            )


async def _stop_ptg2_import_heartbeat(task: asyncio.Task[Any] | None) -> None:
    if task is None:
        return
    if task.done():
        if task.cancelled():
            return
        task.result()
        return
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        return


@dataclass
class _FailedImportPersistence:
    import_run_id: str
    snapshot_id: str
    import_month: datetime.date
    started_at: datetime.datetime
    error: BaseException | str
    report: dict[str, Any] | None = None
    options: dict[str, Any] | None = None
    manifest_stage_table: str | None = None
    should_preserve_published_snapshot: bool = False
    import_started_monotonic: float | None = None
    failure_handling_started_monotonic: float | None = None


def _failed_snapshot_row(
    state: _FailedImportPersistence,
    report_by_field: Mapping[str, Any],
    error_text: str,
) -> dict[str, Any]:
    return {
        "snapshot_id": state.snapshot_id,
        "import_run_id": state.import_run_id,
        "import_month": state.import_month,
        "status": PTG2_STATUS_FAILED,
        "created_at": state.started_at,
        "validated_at": None,
        "published_at": None,
        "previous_snapshot_id": None,
        "manifest": {
            **report_by_field,
            "error": error_text,
        },
    }


def _failed_import_run_row(
    state: _FailedImportPersistence,
    *,
    finished_at: datetime.datetime,
    report: Mapping[str, Any],
    error_text: str,
) -> dict[str, Any]:
    return {
        "import_run_id": state.import_run_id,
        "import_month": state.import_month,
        "status": PTG2_STATUS_FAILED,
        "started_at": state.started_at,
        "finished_at": finished_at,
        "heartbeat_at": finished_at,
        "options": dict(state.options or {}),
        "report": dict(report),
        "error": error_text,
    }


def _finalize_failure_report(
    state: _FailedImportPersistence,
    report_by_field: dict[str, Any],
    timing_by_metric: dict[str, Any],
    *,
    persistence_started_monotonic: float,
) -> None:
    persisted_monotonic = ptg_override("_ptg2_monotonic", time.monotonic)()
    timing_by_metric["failure_state_persistence_seconds"] = persisted_monotonic - persistence_started_monotonic
    if state.failure_handling_started_monotonic is not None:
        timing_by_metric["failure_handling_seconds"] = persisted_monotonic - state.failure_handling_started_monotonic
    assert state.import_started_monotonic is not None
    timing_by_metric["total_seconds"] = persisted_monotonic - state.import_started_monotonic
    report_by_field["timings"] = timing_by_metric
    report_by_field["timing_contract"] = {
        "version": 2,
        "total_boundary": "after_required_failure_state_persistence",
        "completion_metrics_write_excluded": True,
    }


async def _persist_provisional_failure(
    state: _FailedImportPersistence,
    report_by_field: dict[str, Any],
    *,
    error_text: str,
) -> None:
    provisional_finished_at = ptg_override("_utcnow", _utcnow)()
    push_fn = ptg_override("_push_ptg2_objects", _push_ptg2_objects)
    if not state.should_preserve_published_snapshot:
        await push_fn(
            [_failed_snapshot_row(state, report_by_field, error_text)],
            PTG2Snapshot,
            rewrite=True,
        )
    provisional_report_by_field = {
        **report_by_field,
        "timing_contract": {
            "version": 2,
            "completion_metrics_pending": True,
        },
    }
    await push_fn(
        [
            _failed_import_run_row(
                state,
                finished_at=provisional_finished_at,
                report=provisional_report_by_field,
                error_text=error_text,
            )
        ],
        PTG2ImportRun,
        rewrite=True,
    )
    if state.manifest_stage_table is not None:
        await ptg_override("_drop_ptg2_snapshot_table_names", _drop_ptg2_snapshot_table_names)(
            _ptg2_manifest_stage_table_names(state.manifest_stage_table),
            snapshot_id=state.snapshot_id,
            internal_run_id=state.import_run_id,
        )


async def _persist_final_failure(
    state: _FailedImportPersistence,
    report_by_field: dict[str, Any],
    timing_by_metric: dict[str, Any],
    *,
    error_text: str,
    persistence_started_monotonic: float,
) -> None:
    if state.import_started_monotonic is None:
        return
    _finalize_failure_report(
        state,
        report_by_field,
        timing_by_metric,
        persistence_started_monotonic=persistence_started_monotonic,
    )
    final_finished_at = ptg_override("_utcnow", _utcnow)()
    await ptg_override("_push_ptg2_objects", _push_ptg2_objects)(
        [
            _failed_import_run_row(
                state,
                finished_at=final_finished_at,
                report=report_by_field,
                error_text=error_text,
            )
        ],
        PTG2ImportRun,
        rewrite=True,
    )


async def _mark_ptg2_import_failed(
    state: _FailedImportPersistence,
) -> dict[str, Any] | None:
    """Persist failed import state and return its report, or None on failure."""

    database = ptg_override("db", db)
    error_text = str(state.error)
    report_by_field = dict(state.report or {})
    report_by_field.setdefault("snapshot_id", state.snapshot_id)
    timing_by_metric = dict(report_by_field.get("timings") or {})
    timing_by_metric.pop("total_seconds", None)
    report_by_field["timings"] = timing_by_metric
    persistence_started_monotonic = ptg_override("_ptg2_monotonic", time.monotonic)()
    try:
        async with database.transaction():
            await _persist_provisional_failure(
                state,
                report_by_field,
                error_text=error_text,
            )
            await _persist_final_failure(
                state,
                report_by_field,
                timing_by_metric,
                error_text=error_text,
                persistence_started_monotonic=persistence_started_monotonic,
            )
        return report_by_field
    except Exception as mark_exc:
        if is_stale_metadata_fence_error(mark_exc):
            raise_stale_metadata_fence(mark_exc)
        ptg_logger().error(
            "Failed to mark PTG2 import %s as failed: %s",
            state.import_run_id,
            mark_exc,
        )
        return None


async def _is_failed_shared_layout_abandoned(
    shared_layout_reservation: Any,
    *,
    build_token: str,
    expected_generation: str = PTG2_V3_SHARED_GENERATION,
    progress_callback: Callable[[str, int], None] | None = None,
) -> bool | None:
    """Abandon an owned unpublished layout, or defer interrupted cleanup to GC."""

    if shared_layout_reservation is None or shared_layout_reservation.reused:
        return None
    database = ptg_override("db", db)
    for attempt in range(3):
        try:
            if expected_generation == PTG2_V4_SHARED_GENERATION:
                abandonment = await ptg_override("abandon_owned_v4_layout", abandon_owned_v4_layout)(
                    snapshot_key=shared_layout_reservation.snapshot_key,
                    build_token=build_token,
                    progress_callback=progress_callback,
                )
                return abandonment.logical_layout_count == 1
            async with database.transaction() as session:
                return await ptg_override("is_shared_layout_build_abandoned", is_shared_layout_build_abandoned)(
                    session,
                    schema_name=ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)(),
                    snapshot_key=shared_layout_reservation.snapshot_key,
                    build_token=build_token,
                )
        except PTG2SharedLayoutAbandonmentDeferred:
            ptg_logger().warning(
                "Bounded PTG V4 failed-layout cleanup deferred to recurring GC",
                exc_info=True,
            )
            return None
        except Exception:
            if attempt == 2:
                ptg_logger().warning(
                    "Failed to abandon unpublished shared PTG layout after retries; recurring GC will retry",
                    exc_info=True,
                )
                return None
            await asyncio.sleep(0.1 * (2**attempt))
    return None


async def _cleanup_failed_ptg2_source_state(
    *,
    serving_index: dict[str, Any] | None,
    snapshot_id: str,
    internal_run_id: str,
) -> None:
    """Remove unpublished relational, artifact, and source-dictionary state."""

    try:
        await ptg_override("_drop_ptg2_snapshot_tables_for_manifest", _drop_ptg2_snapshot_tables_for_manifest)(
            serving_index
        )
    except Exception as exc:
        if is_stale_metadata_fence_error(exc):
            raise_stale_metadata_fence(exc)
        ptg_logger().debug(
            "Failed to clean PTG2 source-scoped tables for failed import",
            exc_info=True,
        )
    try:
        await ptg_override("delete_ptg2_artifacts_for_snapshot", delete_ptg2_artifacts_for_snapshot)(
            snapshot_id,
            import_run_id=internal_run_id,
        )
    except Exception as exc:
        if is_stale_metadata_fence_error(exc):
            raise_stale_metadata_fence(exc)
        ptg_logger().debug("Failed to clean PTG2 artifacts for failed import", exc_info=True)
    try:
        await ptg_override("delete_unpublished_snapshot_sources", delete_unpublished_snapshot_sources)(
            schema_name=ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)(),
            snapshot_id=snapshot_id,
            internal_run_id=internal_run_id,
        )
    except Exception as exc:
        if is_stale_metadata_fence_error(exc):
            raise_stale_metadata_fence(exc)
        ptg_logger().debug(
            "Failed to clean PTG2 shared source metadata for failed import",
            exc_info=True,
        )
    try:
        await ptg_override("_delete_allowed_snapshot_rows", _delete_allowed_snapshot_rows)(
            snapshot_id,
            internal_run_id=internal_run_id,
        )
    except Exception as exc:
        if is_stale_metadata_fence_error(exc):
            raise_stale_metadata_fence(exc)
        ptg_logger().debug(
            "Failed to clean PTG2 allowed-amount rows for failed import",
            exc_info=True,
        )


@dataclass
class _FailedImportCleanupContext:
    serving_index: dict[str, Any] | None
    snapshot_id: str
    import_run_id: str
    source_key: str
    is_known_published: bool
    candidate_staged: bool
    shared_layout_reservation: Any
    shared_layout_build_token: str
    shared_storage_generation: str
    failure_report_by_field: dict[str, Any]
    pending_strict_v3: _PendingStrictV3State


@dataclass
class _AbandonmentProgress:
    failure_report_by_field: dict[str, Any]
    amount_by_metric: dict[str, int] = field(default_factory=dict)

    def report(self, metric: str, amount: int) -> None:
        """Project committed bounded cleanup work into live progress."""

        self.amount_by_metric[metric] = self.amount_by_metric.get(metric, 0) + int(amount)
        self.failure_report_by_field["shared_layout_abandonment_progress"] = dict(sorted(self.amount_by_metric.items()))
        ptg_override("write_live_progress", write_live_progress)(
            phase="failure_cleanup",
            pct=99,
            message=(f"bounded PTG shared-layout cleanup {metric}={self.amount_by_metric[metric]}"),
        )


async def _should_preserve_failed_candidate_tables(
    context: _FailedImportCleanupContext,
) -> bool:
    should_preserve = context.is_known_published or context.candidate_staged
    if should_preserve or context.serving_index is None:
        return should_preserve
    try:
        current_id = await ptg_override("_current_source_snapshot_id", _current_source_snapshot_id)(context.source_key)
        return current_id == context.snapshot_id
    except Exception:
        ptg_logger().warning(
            "Could not recheck the PTG source pointer during failure handling; "
            "preserving candidate tables to avoid deleting live data",
            exc_info=True,
        )
        return True


async def _abandon_failed_shared_layout(
    context: _FailedImportCleanupContext,
) -> None:
    abandonment_progress = _AbandonmentProgress(context.failure_report_by_field)
    abandoned_layout = await ptg_override("_is_failed_shared_layout_abandoned", _is_failed_shared_layout_abandoned)(
        context.shared_layout_reservation,
        build_token=context.shared_layout_build_token,
        expected_generation=context.shared_storage_generation,
        progress_callback=abandonment_progress.report,
    )
    if abandoned_layout is not None:
        context.failure_report_by_field["shared_layout_abandoned"] = abandoned_layout
    elif context.shared_layout_reservation is not None and not context.shared_layout_reservation.reused:
        context.failure_report_by_field["shared_layout_abandoned"] = False
        context.failure_report_by_field["shared_layout_abandonment_deferred"] = True


async def _should_preserve_after_failed_import_cleanup(
    context: _FailedImportCleanupContext,
) -> bool:
    """Clean unpublished artifacts and report whether candidate tables remain."""

    should_preserve = await _should_preserve_failed_candidate_tables(context)
    if not should_preserve:
        await ptg_override("_cleanup_failed_ptg2_source_state", _cleanup_failed_ptg2_source_state)(
            serving_index=context.serving_index,
            snapshot_id=context.snapshot_id,
            internal_run_id=context.import_run_id,
        )
        await _abandon_failed_shared_layout(context)
    ptg_override("_cleanup_manifest_copy_entries", _cleanup_manifest_copy_entries)(
        context.pending_strict_v3.copy_entries_by_kind
    )
    ptg_override("_cleanup_strict_v3_graph_artifacts", _cleanup_strict_v3_graph_artifacts)(
        context.pending_strict_v3.graph_artifacts_map
    )
    context.pending_strict_v3.copy_entries_by_kind = {}
    context.pending_strict_v3.graph_artifacts_map = {}
    return should_preserve
