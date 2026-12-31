# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Checkpointed bulk export output streaming, concurrency scheduling, and resume flows."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import replace
from functools import partial
from typing import Any

import aiohttp

from process import provider_directory_bulk_parallel as bulk_parallel
from process import provider_directory_incremental_baseline as incremental_baseline
from process.control_cancel import ImportCancelledError
from process.importers.provider_directory.bulk_export.checkpoint_manifest import _checkpointed_bulk_fetch_result
from process.importers.provider_directory.bulk_export.checkpoint_store import _record_bulk_export_checkpoint_error
from process.importers.provider_directory.bulk_export.http_probe import _bulk_export_log, _bulk_transport_error
from process.importers.provider_directory.bulk_export.output_state_sql import (
    _begin_bulk_export_output,
    _complete_bulk_export_checkpoint,
    _complete_bulk_export_output,
    _record_bulk_export_output_error,
    _record_bulk_export_output_progress,
)
from process.importers.provider_directory.bulk_export.output_stream import _stream_bulk_export_output_rows
from process.importers.provider_directory.bulk_export.output_validators import (
    _bulk_output_checkpoint_error,
    _bulk_output_checkpoint_for_manifest_output,
    _load_bulk_output_checkpoints,
    _prepare_bulk_output_validators,
    _stored_bulk_output_validator,
)
from process.importers.provider_directory.bulk_export.security import (
    _assert_bulk_output_pool_capacity,
    _bulk_output_concurrency,
    _is_bulk_range_resume_enabled,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.options import ResourceImportControlPlaneFailure
from process.importers.provider_directory.pagination import (
    BulkExportCheckpointIdentity,
    BulkExportFetchOptions,
    BulkExportManifest,
    BulkExportManifestOutput,
    BulkExportStreamOptions,
    BulkExportStreamState,
    BulkOutputResumeOptions,
)
from process.provider_directory_fetch_types import ResourceFetchResult
from process.provider_directory_source_checkpoint_control import BulkCheckpointProbes as _BulkCheckpointProbes

__all__ = (
    "_bulk_output_rows_written",
    "_bulk_stream_options",
    "_cancel_bulk_output_tasks",
    "_checkpointed_bulk_stream_result",
    "_completed_bulk_output_error",
    "_fill_active_bulk_tasks",
    "_finalize_checkpointed_bulk_outputs",
    "_finish_checkpointed_bulk_output",
    "_log_checkpointed_bulk_output",
    "_pending_bulk_outputs",
    "_persist_checkpointed_bulk_output_progress",
    "_prepare_checkpointed_output_validators",
    "_request_checkpointed_bulk_output",
    "_resume_checkpointed_bulk_outputs",
    "_run_pending_bulk_output_tasks",
    "_stream_checkpointed_bulk_outputs",
    "_stream_one_checkpointed_bulk_output",
    "_validated_bulk_output_checkpoints",
    "_write_owned_bulk_batch",
)


def _bulk_output_rows_written(
    output_checkpoints: list[dict[str, Any]],
) -> int:
    return sum(max(0, int(output.get("rows_written") or 0)) for output in output_checkpoints)


def _checkpointed_bulk_stream_result(
    options: BulkExportStreamOptions,
    stream_state: BulkExportStreamState,
    output_checkpoints: list[dict[str, Any]],
    *,
    is_complete: bool = False,
    error: str | None = None,
) -> ResourceFetchResult:
    return monolith_override("_checkpointed_bulk_fetch_result", _checkpointed_bulk_fetch_result)(
        options.model,
        rows=stream_state.retained_resource_rows,
        rows_fetched=monolith_override("_bulk_output_rows_written", _bulk_output_rows_written)(output_checkpoints),
        rows_written=stream_state.rows_written_this_run,
        outputs_processed=stream_state.outputs_processed,
        polls=options.polls,
        complete=is_complete,
        error=error,
    )


def _bulk_stream_options(
    model: type,
    fetch_options: BulkExportFetchOptions,
    polls: int,
    ownership_probe: Callable[[], Awaitable[None]],
    source_record: dict[str, Any],
) -> BulkExportStreamOptions:
    output_concurrency = monolith_override("_bulk_output_concurrency", _bulk_output_concurrency)(source_record)
    monolith_override("_assert_bulk_output_pool_capacity", _assert_bulk_output_pool_capacity)(output_concurrency)
    return monolith_override("BulkExportStreamOptions", BulkExportStreamOptions)(
        model=model,
        timeout=fetch_options.timeout,
        run_id=fetch_options.run_id,
        row_batch_handler=fetch_options.row_batch_handler,
        row_batch_size=fetch_options.row_batch_size,
        retain_rows=fetch_options.retain_rows,
        polls=polls,
        ownership_probe=ownership_probe,
        range_resume_enabled=monolith_override("_is_bulk_range_resume_enabled", _is_bulk_range_resume_enabled)(
            source_record
        ),
        output_concurrency=output_concurrency,
    )


def _log_checkpointed_bulk_output(
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    *,
    rows_fetched: int,
    rows_written: int,
    is_limited: bool,
    output_error: str | None,
) -> None:
    monolith_override("_bulk_export_log", _bulk_export_log)(
        "stream_output",
        source_id=source_record.get("source_id"),
        resource=identity.resource_type,
        fetched=rows_fetched,
        written=rows_written,
        limited=is_limited,
        error=output_error,
    )


async def _request_checkpointed_bulk_output(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
    manifest_output: BulkExportManifestOutput,
    output_checkpoint: dict[str, Any],
    options: BulkExportStreamOptions,
    progress_handler: Callable[[int, int], Awaitable[None]],
) -> tuple[list[dict[str, Any]], int, int, bool, str | None]:
    validator = (
        monolith_override("_stored_bulk_output_validator", _stored_bulk_output_validator)(output_checkpoint)
        if options.range_resume_enabled
        else None
    )
    resume_offset = max(0, int(output_checkpoint.get("committed_bytes") or 0)) if validator is not None else 0
    if validator is not None and resume_offset == validator.content_length_bytes:
        return [], 0, 0, False, None
    guarded_row_batch_handler = monolith_override("partial", partial)(
        monolith_override("_write_owned_bulk_batch", _write_owned_bulk_batch),
        options,
    )
    return await monolith_override("_stream_bulk_export_output_rows", _stream_bulk_export_output_rows)(
        session,
        source_record,
        manifest_output.url,
        model=options.model,
        resource_type=identity.resource_type,
        per_resource_limit=0,
        timeout=options.timeout,
        run_id=options.run_id,
        row_batch_handler=guarded_row_batch_handler,
        row_batch_size=options.row_batch_size,
        retain_rows=options.retain_rows,
        requires_access_token=manifest.requires_access_token,
        resume_options=monolith_override("BulkOutputResumeOptions", BulkOutputResumeOptions)(
            row_progress_handler=progress_handler,
            resume_offset=resume_offset,
            expected_etag=validator.etag if validator is not None else None,
            expected_content_length=(validator.content_length_bytes if validator is not None else None),
            cancel_probe=(
                options.ownership_probe.stream_probe
                if isinstance(
                    options.ownership_probe, monolith_override("_BulkCheckpointProbes", _BulkCheckpointProbes)
                )
                else options.ownership_probe
            ),
        ),
    )


async def _write_owned_bulk_batch(
    options: BulkExportStreamOptions,
    model: type,
    resource_rows: list[dict[str, Any]],
) -> int:
    await options.ownership_probe()
    return await options.row_batch_handler(model, resource_rows)


async def _persist_checkpointed_bulk_output_progress(
    identity: BulkExportCheckpointIdentity,
    output_id: str,
    base_rows_written: int,
    progress_by_name: dict[str, int],
    ownership_probe: Callable[[], Awaitable[None]],
    attempt_rows_written: int,
    committed_bytes: int,
) -> None:
    # Recheck after COPY (or skipped rows), inside the same payload transaction.
    await ownership_probe()
    await monolith_override("_record_bulk_export_output_progress", _record_bulk_export_output_progress)(
        identity,
        output_id,
        base_rows_written + attempt_rows_written,
        committed_bytes,
    )
    progress_by_name["committed_bytes"] = committed_bytes


async def _finish_checkpointed_bulk_output(
    identity: BulkExportCheckpointIdentity,
    output_id: str,
    options: BulkExportStreamOptions,
    stream_state: BulkExportStreamState,
    source_record: dict[str, Any],
    progress_by_name: dict[str, int],
    stream_result: tuple[list[dict[str, Any]], int, int, bool, str | None],
) -> str | None:
    streamed_rows, rows_fetched, rows_written, is_limited, stream_error = stream_result
    total_rows_written = progress_by_name["base_rows_written"] + rows_written
    stream_state.outputs_processed += 1
    stream_state.rows_written_this_run += rows_written
    stream_state.retained_resource_rows.extend(streamed_rows)
    output_error = stream_error or ("bulk_export_checkpoint_output_bounded" if is_limited else None)
    monolith_override("_log_checkpointed_bulk_output", _log_checkpointed_bulk_output)(
        source_record,
        identity,
        rows_fetched=rows_fetched,
        rows_written=rows_written,
        is_limited=is_limited,
        output_error=output_error,
    )
    if output_error:
        await options.ownership_probe()
        await monolith_override("_record_bulk_export_output_error", _record_bulk_export_output_error)(
            identity,
            output_id,
            total_rows_written,
            progress_by_name["committed_bytes"],
            output_error,
            record_checkpoint=False,
        )
        return output_error
    await options.ownership_probe()
    await monolith_override("_complete_bulk_export_output", _complete_bulk_export_output)(
        identity,
        output_id,
        total_rows_written,
        progress_by_name["committed_bytes"],
        require_validator=options.range_resume_enabled,
    )
    return None


async def _stream_one_checkpointed_bulk_output(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
    manifest_output: BulkExportManifestOutput,
    output_checkpoint: dict[str, Any],
    options: BulkExportStreamOptions,
    stream_state: BulkExportStreamState,
) -> str | None:
    """Resume one incomplete output and persist committed NDJSON boundaries."""
    output_id = str(output_checkpoint["output_id"])
    base_rows_written = max(0, int(output_checkpoint.get("rows_written") or 0)) if options.range_resume_enabled else 0
    progress_by_name = {
        "base_rows_written": base_rows_written,
        "committed_bytes": (
            max(0, int(output_checkpoint.get("committed_bytes") or 0)) if options.range_resume_enabled else 0
        ),
    }
    await options.ownership_probe()
    await monolith_override("_begin_bulk_export_output", _begin_bulk_export_output)(
        identity,
        output_id,
        preserve_progress=options.range_resume_enabled,
    )

    progress_handler = monolith_override("partial", partial)(
        monolith_override("_persist_checkpointed_bulk_output_progress", _persist_checkpointed_bulk_output_progress),
        identity,
        output_id,
        base_rows_written,
        progress_by_name,
        options.ownership_probe,
    )
    stream_result = await monolith_override("_request_checkpointed_bulk_output", _request_checkpointed_bulk_output)(
        session,
        source_record,
        identity,
        manifest,
        manifest_output,
        output_checkpoint,
        options,
        progress_handler,
    )
    return await monolith_override("_finish_checkpointed_bulk_output", _finish_checkpointed_bulk_output)(
        identity,
        output_id,
        options,
        stream_state,
        source_record,
        progress_by_name,
        stream_result,
    )


async def _finalize_checkpointed_bulk_outputs(
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
    options: BulkExportStreamOptions,
    stream_state: BulkExportStreamState,
    output_checkpoints: list[dict[str, Any]],
) -> ResourceFetchResult:
    output_checkpoint_error = monolith_override("_bulk_output_checkpoint_error", _bulk_output_checkpoint_error)(
        identity.checkpoint_id,
        manifest,
        output_checkpoints,
    )
    is_every_output_complete = bool(output_checkpoints) and all(
        output.get("state") == monolith_attr("BULK_EXPORT_OUTPUT_COMPLETE") for output in output_checkpoints
    )
    if output_checkpoint_error or not is_every_output_complete:
        final_error = output_checkpoint_error or "bulk_export_outputs_incomplete"
        await options.ownership_probe()
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity,
            final_error,
            terminal=True,
        )
        return monolith_override("_checkpointed_bulk_stream_result", _checkpointed_bulk_stream_result)(
            options,
            stream_state,
            output_checkpoints,
            error=final_error,
        )
    bulk_diag_by_field = monolith_override("incremental_baseline", incremental_baseline).bulk_checkpoints_diagnostic(
        output_checkpoints,
        monolith_override("_stored_bulk_output_validator", _stored_bulk_output_validator),
        resource_type=identity.resource_type,
    )
    try:
        await options.ownership_probe()
        await monolith_override("_complete_bulk_export_checkpoint", _complete_bulk_export_checkpoint)(
            identity,
            require_validators=options.range_resume_enabled,
        )
    except RuntimeError as exc:
        return monolith_override("_checkpointed_bulk_stream_result", _checkpointed_bulk_stream_result)(
            options,
            stream_state,
            output_checkpoints,
            error=str(exc),
        )
    return monolith_override("replace", replace)(
        monolith_override("_checkpointed_bulk_stream_result", _checkpointed_bulk_stream_result)(
            options,
            stream_state,
            output_checkpoints,
            is_complete=True,
        ),
        fetch_diagnostic=bulk_diag_by_field,
    )


async def _validated_bulk_output_checkpoints(
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
    ownership_probe: Callable[[], Awaitable[None]],
) -> tuple[list[dict[str, Any]], str | None]:
    output_checkpoints = await monolith_override("_load_bulk_output_checkpoints", _load_bulk_output_checkpoints)(
        identity.checkpoint_id
    )
    checkpoint_error = monolith_override("_bulk_output_checkpoint_error", _bulk_output_checkpoint_error)(
        identity.checkpoint_id,
        manifest,
        output_checkpoints,
    )
    if checkpoint_error:
        await ownership_probe()
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity,
            checkpoint_error,
            terminal=True,
        )
    return output_checkpoints, checkpoint_error


def _pending_bulk_outputs(
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
    output_checkpoints: list[dict[str, Any]],
) -> tuple[
    list[tuple[BulkExportManifestOutput, dict[str, Any]]],
    str | None,
]:
    pending_outputs: list[tuple[BulkExportManifestOutput, dict[str, Any]]] = []
    for manifest_output in manifest.outputs:
        output_checkpoint = monolith_override(
            "_bulk_output_checkpoint_for_manifest_output", _bulk_output_checkpoint_for_manifest_output
        )(
            identity.checkpoint_id,
            manifest_output,
            output_checkpoints,
        )
        if output_checkpoint.get("state") == monolith_attr("BULK_EXPORT_OUTPUT_COMPLETE"):
            continue
        if output_checkpoint.get("state") == monolith_attr("BULK_EXPORT_OUTPUT_FAILED"):
            return pending_outputs, (
                monolith_attr("_clean_text")(output_checkpoint.get("error")) or "bulk_export_output_checkpoint_failed"
            )
        pending_outputs.append((manifest_output, output_checkpoint))
    return pending_outputs, None


def _completed_bulk_output_error(
    completed_tasks: set[asyncio.Task[str | None]],
    active_item_by_task: dict[
        asyncio.Task[str | None],
        tuple[BulkExportManifestOutput, dict[str, Any]],
    ],
) -> str | None:
    output_error: str | None = None
    for completed_task in completed_tasks:
        active_item_by_task.pop(completed_task)
        try:
            task_error = completed_task.result()
        except (
            monolith_override("ImportCancelledError", ImportCancelledError),
            monolith_override("asyncio", asyncio).CancelledError,
            monolith_override("ResourceImportControlPlaneFailure", ResourceImportControlPlaneFailure),
        ):
            raise
        except RuntimeError as exc:
            if str(exc) in monolith_attr("BULK_EXPORT_FENCING_ERRORS"):
                raise
            task_error = monolith_override("_bulk_transport_error", _bulk_transport_error)(exc)
        except Exception as exc:
            task_error = monolith_override("_bulk_transport_error", _bulk_transport_error)(exc)
        output_error = monolith_override("bulk_parallel", bulk_parallel).preferred_output_error(
            monolith_module(), output_error, task_error
        )
    return output_error


async def _cancel_bulk_output_tasks(
    active_item_by_task: dict[
        asyncio.Task[str | None],
        tuple[BulkExportManifestOutput, dict[str, Any]],
    ],
) -> None:
    for active_task in active_item_by_task:
        active_task.cancel()
    await monolith_override("asyncio", asyncio).gather(*active_item_by_task, return_exceptions=True)
    active_item_by_task.clear()


def _fill_active_bulk_tasks(
    active_item_by_task: dict[
        asyncio.Task[str | None],
        tuple[BulkExportManifestOutput, dict[str, Any]],
    ],
    pending_iter: Any,
    output_concurrency: int,
    stream_output: Callable[
        [tuple[BulkExportManifestOutput, dict[str, Any]]],
        Awaitable[str | None],
    ],
) -> None:
    while len(active_item_by_task) < output_concurrency:
        item = next(pending_iter, None)
        if item is None:
            return
        active_item_by_task[monolith_override("asyncio", asyncio).create_task(stream_output(item))] = item


async def _run_pending_bulk_output_tasks(
    identity: BulkExportCheckpointIdentity,
    options: BulkExportStreamOptions,
    stream_state: BulkExportStreamState,
    pending_outputs: list[tuple[BulkExportManifestOutput, dict[str, Any]]],
    stream_output: Callable[
        [tuple[BulkExportManifestOutput, dict[str, Any]]],
        Awaitable[str | None],
    ],
) -> tuple[BulkExportStreamState, str | None]:
    return await monolith_override("bulk_parallel", bulk_parallel).run_outputs(
        monolith_module(), identity, options, stream_state, pending_outputs, stream_output
    )


async def _resume_checkpointed_bulk_outputs(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
    options: BulkExportStreamOptions,
    output_checkpoints: list[dict[str, Any]],
) -> tuple[BulkExportStreamState, str | None]:
    """Run incomplete outputs with bounded concurrency and isolated transport retries."""
    stream_state = monolith_override("BulkExportStreamState", BulkExportStreamState)()
    pending_outputs, pending_error = monolith_override("_pending_bulk_outputs", _pending_bulk_outputs)(
        identity,
        manifest,
        output_checkpoints,
    )
    if pending_error:
        await options.ownership_probe()
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity,
            pending_error,
            terminal=True,
        )
        return stream_state, pending_error

    async def stream_output(
        item: tuple[BulkExportManifestOutput, dict[str, Any]],
    ) -> str | None:
        """Stream one scheduled manifest output."""
        return await monolith_override("bulk_parallel", bulk_parallel).stream_output(
            monolith_module(),
            session,
            source_record,
            identity,
            manifest,
            item,
            options,
            stream_state,
        )

    return await monolith_override("_run_pending_bulk_output_tasks", _run_pending_bulk_output_tasks)(
        identity,
        options,
        stream_state,
        pending_outputs,
        stream_output,
    )


async def _prepare_checkpointed_output_validators(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
    options: BulkExportStreamOptions,
    output_checkpoints: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], str | None]:
    """Prepare resumable range validators when that mode is enabled."""
    if not options.range_resume_enabled:
        return output_checkpoints, None
    return await monolith_override("_prepare_bulk_output_validators", _prepare_bulk_output_validators)(
        session,
        source_record,
        identity,
        manifest,
        output_checkpoints,
        timeout=options.timeout,
        ownership_probe=options.ownership_probe,
    )


async def _stream_checkpointed_bulk_outputs(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
    options: BulkExportStreamOptions,
) -> ResourceFetchResult:
    """Validate, stream, and atomically finalize manifest outputs."""
    output_checkpoints, checkpoint_error = await monolith_override(
        "_validated_bulk_output_checkpoints", _validated_bulk_output_checkpoints
    )(identity, manifest, options.ownership_probe)
    if checkpoint_error:
        empty_state = monolith_override("BulkExportStreamState", BulkExportStreamState)()
        return monolith_override("_checkpointed_bulk_stream_result", _checkpointed_bulk_stream_result)(
            options, empty_state, output_checkpoints, error=checkpoint_error
        )
    output_checkpoints, validator_error = await monolith_override(
        "_prepare_checkpointed_output_validators", _prepare_checkpointed_output_validators
    )(session, source_record, identity, manifest, options, output_checkpoints)
    if validator_error:
        empty_state = monolith_override("BulkExportStreamState", BulkExportStreamState)()
        return monolith_override("_checkpointed_bulk_stream_result", _checkpointed_bulk_stream_result)(
            options, empty_state, output_checkpoints, error=validator_error
        )
    stream_state, output_error = await monolith_override(
        "_resume_checkpointed_bulk_outputs", _resume_checkpointed_bulk_outputs
    )(session, source_record, identity, manifest, options, output_checkpoints)
    if output_error:
        output_checkpoints = await monolith_override("_load_bulk_output_checkpoints", _load_bulk_output_checkpoints)(
            identity.checkpoint_id
        )
        return monolith_override("_checkpointed_bulk_stream_result", _checkpointed_bulk_stream_result)(
            options, stream_state, output_checkpoints, error=output_error
        )
    output_checkpoints = await monolith_override("_load_bulk_output_checkpoints", _load_bulk_output_checkpoints)(
        identity.checkpoint_id
    )
    return await monolith_override("_finalize_checkpointed_bulk_outputs", _finalize_checkpointed_bulk_outputs)(
        identity, manifest, options, stream_state, output_checkpoints
    )
