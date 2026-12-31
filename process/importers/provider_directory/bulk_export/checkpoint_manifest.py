# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Checkpointed bulk export start acceptance and manifest polling orchestration."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from functools import partial
from typing import Any

import aiohttp

from process.importers.provider_directory.bulk_export.checkpoint_store import (
    _accept_bulk_export_checkpoint,
    _bulk_checkpoint_status_url,
    _is_bulk_export_error_terminal,
    _load_bulk_export_checkpoint,
    _persist_bulk_export_next_poll_at,
    _record_bulk_export_checkpoint_error,
    _release_bulk_export_reservation,
)
from process.importers.provider_directory.bulk_export.http_probe import (
    _bulk_capability_log_identity,
    _bulk_export_log,
    _bulk_export_log_url,
    _bulk_http_get_json,
)
from process.importers.provider_directory.bulk_export.manifest import (
    _bulk_export_manifest_from_payload,
    _bulk_export_payload_error,
    _is_bulk_export_status_payload,
)
from process.importers.provider_directory.bulk_export.output_state_sql import _refresh_bulk_export_rows_written
from process.importers.provider_directory.bulk_export.output_validators import (
    _bulk_manifest_from_checkpoint,
    _persist_bulk_export_manifest,
)
from process.importers.provider_directory.bulk_export.polling import _bulk_export_poll_manifest
from process.importers.provider_directory.bulk_export.security import (
    _bulk_export_output_request_options,
    _resolved_bulk_export_status_url,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.pagination import (
    BulkExportCheckpointIdentity,
    BulkExportManifest,
    BulkExportPollOptions,
)
from process.provider_directory_fetch_types import ResourceFetchResult

__all__ = (
    "_accept_checkpointed_bulk_start",
    "_checkpointed_bulk_export_manifest",
    "_checkpointed_bulk_fetch_result",
    "_fail_unknown_bulk_export_acceptance",
    "_persist_ready_bulk_export_manifest",
    "_poll_checkpointed_bulk_export_manifest",
    "_start_checkpointed_bulk_export",
)


def _checkpointed_bulk_fetch_result(
    model: type,
    *,
    rows: list[dict[str, Any]] | None = None,
    rows_fetched: int = 0,
    rows_written: int = 0,
    outputs_processed: int = 0,
    polls: int = 0,
    complete: bool = False,
    error: str | None = None,
) -> ResourceFetchResult:
    return monolith_override("ResourceFetchResult", ResourceFetchResult)(
        model=model,
        rows=rows or [],
        rows_fetched=rows_fetched,
        rows_written=rows_written,
        pages_fetched=outputs_processed + polls,
        complete=complete,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=not complete,
        error=error,
        fetch_mode="checkpointed_bulk_export",
    )


async def _accept_checkpointed_bulk_start(
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    status_code: int,
    raw_status_location: str | None,
    status_payload: dict[str, Any] | None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, str | None]:
    status_url: str | None = None
    if status_code == 202:
        try:
            status_url = monolith_override("_resolved_bulk_export_status_url", _resolved_bulk_export_status_url)(
                source_record,
                identity.start_url,
                raw_status_location,
            )
        except ValueError as exc:
            checkpoint = await monolith_override("_accept_bulk_export_checkpoint", _accept_bulk_export_checkpoint)(
                identity,
                None,
            )
            await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
                identity,
                str(exc),
                terminal=True,
            )
            return checkpoint, None, str(exc)
    try:
        checkpoint = await monolith_override("_accept_bulk_export_checkpoint", _accept_bulk_export_checkpoint)(
            identity, status_url
        )
    except RuntimeError as exc:
        return (
            await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(identity),
            None,
            str(exc),
        )
    return checkpoint, status_payload if status_code == 200 else None, None


async def _start_checkpointed_bulk_export(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    *,
    timeout: int,
    ownership_probe: Callable[[], Awaitable[None]],
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, str | None]:
    status_code, headers, status_payload, start_error = await monolith_override(
        "_bulk_http_get_json", _bulk_http_get_json
    )(
        session,
        source_record,
        identity.start_url,
        timeout=timeout,
        prefer_async=True,
    )
    raw_status_location = monolith_attr("_clean_text")(headers.get("content-location") or headers.get("location"))
    monolith_override("_bulk_export_log", _bulk_export_log)(
        "start",
        source_id=source_record.get("source_id"),
        resource=identity.resource_type,
        status=status_code,
        error=start_error,
        start_url=monolith_override("_bulk_export_log_url", _bulk_export_log_url)(identity.start_url),
        status_url=monolith_override("_bulk_capability_log_identity", _bulk_capability_log_identity)(
            raw_status_location
        ),
    )
    await ownership_probe()
    if start_error or status_code is None:
        return await monolith_override("_fail_unknown_bulk_export_acceptance", _fail_unknown_bulk_export_acceptance)(
            identity
        )
    if status_code in {503, 504}:
        return await monolith_override("_fail_unknown_bulk_export_acceptance", _fail_unknown_bulk_export_acceptance)(
            identity
        )
    if status_code not in {200, 202}:
        await monolith_override("_release_bulk_export_reservation", _release_bulk_export_reservation)(identity)
        if status_code == 429:
            return {}, None, "bulk_export_start_http_429"
        return None, None, None
    if status_code == 200 and not monolith_override("_is_bulk_export_status_payload", _is_bulk_export_status_payload)(
        status_payload
    ):
        await monolith_override("_release_bulk_export_reservation", _release_bulk_export_reservation)(identity)
        return None, None, None
    return await monolith_override("_accept_checkpointed_bulk_start", _accept_checkpointed_bulk_start)(
        source_record,
        identity,
        status_code,
        raw_status_location,
        status_payload,
    )


async def _poll_checkpointed_bulk_export_manifest(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    checkpoint: dict[str, Any],
    *,
    timeout: int,
    max_pending_seconds: int,
    runtime_probe: Callable[[], Awaitable[None]],
) -> tuple[dict[str, Any] | None, str | None, int]:
    """Poll one accepted checkpoint status URL and persist any manifest poll failure."""
    if checkpoint.get("accepted_at") is None:
        checkpoint_error = "bulk_export_checkpoint_accepted_at_invalid"
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity, checkpoint_error, terminal=True
        )
        return None, checkpoint_error, 0
    try:
        stored_status_url = monolith_override("_bulk_checkpoint_status_url", _bulk_checkpoint_status_url)(checkpoint)
        status_url = monolith_override("_resolved_bulk_export_status_url", _resolved_bulk_export_status_url)(
            source_record, identity.start_url, stored_status_url
        )
    except (RuntimeError, ValueError) as exc:
        checkpoint_error = str(exc)
        is_term = monolith_override("_is_bulk_export_error_terminal", _is_bulk_export_error_terminal)(checkpoint_error)
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity, checkpoint_error, terminal=is_term
        )
        return None, checkpoint_error, 0
    lease_handler = monolith_override("partial", partial)(
        monolith_override("_refresh_bulk_export_rows_written", _refresh_bulk_export_rows_written), identity
    )
    next_poll_handler = monolith_override("partial", partial)(
        monolith_override("_persist_bulk_export_next_poll_at", _persist_bulk_export_next_poll_at), identity
    )
    poll_opts = monolith_override("BulkExportPollOptions", BulkExportPollOptions)(
        lease_handler=lease_handler,
        accepted_at=checkpoint.get("accepted_at"),
        next_poll_at=checkpoint.get("next_poll_at"),
        max_pending_seconds=max_pending_seconds,
        next_poll_handler=next_poll_handler,
        cancel_probe=runtime_probe,
    )
    status_payload, poll_error, polls = await monolith_override(
        "_bulk_export_poll_manifest", _bulk_export_poll_manifest
    )(session, source_record, status_url, resource_type=identity.resource_type, timeout=timeout, poll_options=poll_opts)
    if poll_error:
        is_term = monolith_override("_is_bulk_export_error_terminal", _is_bulk_export_error_terminal)(poll_error)
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity, poll_error, terminal=is_term
        )
    return status_payload, poll_error, polls


async def _persist_ready_bulk_export_manifest(
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    status_payload: dict[str, Any] | None,
    *,
    polls: int,
) -> tuple[BulkExportManifest | None, str | None, int]:
    payload_error = monolith_override("_bulk_export_payload_error", _bulk_export_payload_error)(status_payload)
    if payload_error:
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity,
            payload_error,
            terminal=True,
        )
        return None, payload_error, polls
    try:
        manifest = monolith_override("_bulk_export_manifest_from_payload", _bulk_export_manifest_from_payload)(
            status_payload,
            identity.resource_type,
            expected_request_url=identity.start_url,
        )
        for manifest_output in manifest.outputs:
            monolith_override("_bulk_export_output_request_options", _bulk_export_output_request_options)(
                source_record,
                manifest_output.url,
                requires_access_token=manifest.requires_access_token,
            )
        await monolith_override("_persist_bulk_export_manifest", _persist_bulk_export_manifest)(identity, manifest)
    except (RuntimeError, ValueError) as exc:
        manifest_error = str(exc)
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity,
            manifest_error,
            terminal=monolith_override("_is_bulk_export_error_terminal", _is_bulk_export_error_terminal)(
                manifest_error
            ),
        )
        return None, manifest_error, polls
    return manifest, None, polls


async def _checkpointed_bulk_export_manifest(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    checkpoint: dict[str, Any],
    *,
    initial_status_payload: dict[str, Any] | None,
    timeout: int,
    max_pending_seconds: int,
    runtime_probe: Callable[[], Awaitable[None]],
) -> tuple[BulkExportManifest | None, str | None, int]:
    await runtime_probe()
    try:
        stored_manifest = monolith_override("_bulk_manifest_from_checkpoint", _bulk_manifest_from_checkpoint)(
            checkpoint,
            identity.resource_type,
            identity.start_url,
        )
    except (RuntimeError, ValueError) as exc:
        checkpoint_error = str(exc)
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity,
            checkpoint_error,
            terminal=monolith_override("_is_bulk_export_error_terminal", _is_bulk_export_error_terminal)(
                checkpoint_error
            ),
        )
        return None, checkpoint_error, 0
    if stored_manifest is not None:
        return stored_manifest, None, 0
    status_payload = initial_status_payload
    polls = 0
    if status_payload is None:
        status_payload, poll_error, polls = await monolith_override(
            "_poll_checkpointed_bulk_export_manifest", _poll_checkpointed_bulk_export_manifest
        )(
            session,
            source_record,
            identity,
            checkpoint,
            timeout=timeout,
            max_pending_seconds=max_pending_seconds,
            runtime_probe=runtime_probe,
        )
        if poll_error:
            return None, poll_error, polls
    return await monolith_override("_persist_ready_bulk_export_manifest", _persist_ready_bulk_export_manifest)(
        source_record,
        identity,
        status_payload,
        polls=polls,
    )


async def _fail_unknown_bulk_export_acceptance(
    identity: BulkExportCheckpointIdentity,
) -> tuple[dict[str, Any], None, str]:
    acceptance_error = "bulk_export_acceptance_outcome_unknown"
    await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
        identity,
        acceptance_error,
        terminal=True,
    )
    checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(identity)
    return checkpoint, None, acceptance_error
