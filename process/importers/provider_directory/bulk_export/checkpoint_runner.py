# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Top-level checkpointed bulk export lifecycle, recovery, and stream-cycle runner."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Mapping
from functools import partial
from typing import Any

import aiohttp

from db.models import db
from process.importers.provider_directory.bulk_export.capability_refresh import (
    _refresh_checkpointed_bulk_export_capabilities,
)
from process.importers.provider_directory.bulk_export.checkpoint_manifest import (
    _checkpointed_bulk_export_manifest,
    _checkpointed_bulk_fetch_result,
    _fail_unknown_bulk_export_acceptance,
    _start_checkpointed_bulk_export,
)
from process.importers.provider_directory.bulk_export.checkpoint_store import (
    _adopt_bulk_export_checkpoint,
    _bulk_acquisition_checkpoint_table_ref,
    _is_bulk_export_capability_refresh_error,
    _load_bulk_export_checkpoint,
    _record_bulk_export_checkpoint_error,
    _repair_terminal_bulk_export_checkpoint,
    _reserve_bulk_export_checkpoint,
)
from process.importers.provider_directory.bulk_export.checkpoint_streaming import (
    _bulk_stream_options,
    _stream_checkpointed_bulk_outputs,
)
from process.importers.provider_directory.bulk_export.manifest import _bulk_export_checkpoint_identity
from process.importers.provider_directory.bulk_export.polling import (
    _bulk_cancel_probe,
    _bulk_checkpoint_runtime_probe,
    _bulk_deadline_at,
)
from process.importers.provider_directory.bulk_export.security import (
    _bulk_checkpoint_primary_secret,
    _bulk_checkpoint_worker_guard,
    _bulk_client_session,
    _bulk_export_start_url,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.pagination import (
    BulkExportCheckpointIdentity,
    BulkExportFetchOptions,
    BulkExportManifest,
    BulkExportStreamOptions,
    _bulk_checkpoint_lease_seconds,
    _BulkCapabilityRefreshProgress,
)
from process.importers.provider_directory.publication import _coerce_rowcount
from process.provider_directory_fetch_types import PaginationCheckpointContext, ResourceFetchResult
from process.provider_directory_source_checkpoint_control import BulkCheckpointProbes as _BulkCheckpointProbes
from process.provider_directory_source_checkpoint_control import source_checkpoint_transaction

__all__ = (
    "_bulk_fetch_runtime_probes",
    "_bulk_manifest_failure_result",
    "_claim_existing_bulk_export_checkpoint",
    "_claim_failed_bulk_export_checkpoint",
    "_configured_bulk_stream_options",
    "_fetch_checkpointed_bulk_export_resource_rows",
    "_fetch_owned_checkpointed_bulk_resource_rows",
    "_load_active_bulk_checkpoint",
    "_load_or_start_checkpointed_bulk_export",
    "_next_checkpointed_bulk_manifest",
    "_recover_failed_bulk_export_capability_checkpoint",
    "_run_checkpointed_bulk_stream_cycles",
    "_terminal_bulk_checkpoint_result",
)


async def _load_or_start_checkpointed_bulk_export(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    *,
    timeout: int,
    ownership_probe: Callable[[], Awaitable[None]],
    cancel_probe: Callable[[], Awaitable[None]] | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, str | None]:
    checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(identity)
    if checkpoint:
        return await monolith_override(
            "_claim_existing_bulk_export_checkpoint", _claim_existing_bulk_export_checkpoint
        )(
            identity,
            checkpoint,
            ownership_probe=ownership_probe,
            cancel_probe=cancel_probe,
        )
    try:
        monolith_override("_bulk_checkpoint_primary_secret", _bulk_checkpoint_primary_secret)()
    except RuntimeError as exc:
        return {}, None, str(exc)
    checkpoint, is_reservation_owner = await monolith_override(
        "_reserve_bulk_export_checkpoint", _reserve_bulk_export_checkpoint
    )(identity)
    if not is_reservation_owner:
        return await monolith_override(
            "_claim_existing_bulk_export_checkpoint", _claim_existing_bulk_export_checkpoint
        )(
            identity,
            checkpoint,
            ownership_probe=ownership_probe,
            cancel_probe=cancel_probe,
        )
    await ownership_probe()
    return await monolith_override("_start_checkpointed_bulk_export", _start_checkpointed_bulk_export)(
        session,
        source_record,
        identity,
        timeout=timeout,
        ownership_probe=ownership_probe,
    )


async def _recover_failed_bulk_export_capability_checkpoint(
    identity: BulkExportCheckpointIdentity,
    checkpoint: Mapping[str, Any],
) -> dict[str, Any]:
    """Reopen only an exact failed lineage whose output capability expired."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db), schema=monolith_attr("_schema")(), bulk_identity=identity
    ):
        observed_owner_run_id = monolith_attr("_clean_text")(checkpoint.get("owner_run_id"))
        observed_error = monolith_attr("_clean_text")(checkpoint.get("error"))
        if (
            not identity.lineage_verified
            or observed_owner_run_id is None
            or not monolith_override(
                "_is_bulk_export_capability_refresh_error", _is_bulk_export_capability_refresh_error
            )(observed_error)
        ):
            raise RuntimeError("bulk_export_output_capability_refresh_lineage_unverified")
        retry_of_run_id = (
            observed_owner_run_id
            if observed_owner_run_id != identity.owner_run_id
            else monolith_attr("_clean_text")(checkpoint.get("retry_of_run_id"))
        )
        table_ref = monolith_override(
            "_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref
        )()
        recovered_count = await monolith_override("db", db).status(
            f"""
            UPDATE {table_ref}
               SET owner_run_id = :owner_run_id, retry_of_run_id = :retry_of_run_id,
                   status_url_hash = NULL, state = :retryable_state,
                   lease_expires_at = now() + make_interval(secs => :lease_seconds), updated_at = now()
             WHERE checkpoint_id = :checkpoint_id AND acquisition_root_run_id = :acquisition_root_run_id
               AND endpoint_id = :endpoint_id AND dataset_id = :dataset_id
               AND owner_run_id = :observed_owner_run_id AND state = :failed_state AND error = :observed_error;
            """,
            checkpoint_id=identity.checkpoint_id,
            acquisition_root_run_id=identity.acquisition_root_run_id,
            endpoint_id=identity.endpoint_id,
            dataset_id=identity.dataset_id,
            owner_run_id=identity.owner_run_id,
            retry_of_run_id=retry_of_run_id,
            observed_owner_run_id=observed_owner_run_id,
            observed_error=observed_error,
            retryable_state=monolith_attr("BULK_EXPORT_CHECKPOINT_RETRYABLE"),
            failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
            lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(recovered_count) != 1:
            raise RuntimeError("bulk_export_checkpoint_ownership_conflict")
        recovered_checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(
            identity
        )
        if not recovered_checkpoint:
            raise RuntimeError("bulk_export_checkpoint_adoption_lost")
        return recovered_checkpoint


async def _claim_failed_bulk_export_checkpoint(
    identity: BulkExportCheckpointIdentity,
    checkpoint: dict[str, Any],
    ownership_probe: Callable[[], Awaitable[None]],
) -> tuple[dict[str, Any], None, str | None]:
    checkpoint_error = monolith_attr("_clean_text")(checkpoint.get("error"))
    if not monolith_override("_is_bulk_export_capability_refresh_error", _is_bulk_export_capability_refresh_error)(
        checkpoint_error
    ):
        return checkpoint, None, None
    if not identity.lineage_verified:
        return (
            checkpoint,
            None,
            "bulk_export_output_capability_refresh_lineage_unverified",
        )
    try:
        recovered_checkpoint = await monolith_override(
            "_recover_failed_bulk_export_capability_checkpoint", _recover_failed_bulk_export_capability_checkpoint
        )(
            identity,
            checkpoint,
        )
        await ownership_probe()
        return recovered_checkpoint, None, None
    except RuntimeError as exc:
        return checkpoint, None, str(exc)


async def _claim_existing_bulk_export_checkpoint(
    identity: BulkExportCheckpointIdentity,
    checkpoint: dict[str, Any],
    *,
    ownership_probe: Callable[[], Awaitable[None]],
    cancel_probe: Callable[[], Awaitable[None]] | None = None,
) -> tuple[dict[str, Any], None, str | None]:
    """Claim, adopt, or safely reopen one exact checkpoint lineage."""

    claim_deadline = (
        monolith_override("time", time).monotonic()
        + monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)()
    )
    while True:
        if cancel_probe is not None:
            await cancel_probe()
        checkpoint_owner = monolith_attr("_clean_text")(checkpoint.get("owner_run_id"))
        checkpoint_state = monolith_attr("_clean_text")(checkpoint.get("state"))
        if checkpoint_state == monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"):
            return checkpoint, None, None
        if checkpoint_state == monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"):
            return await monolith_override(
                "_claim_failed_bulk_export_checkpoint", _claim_failed_bulk_export_checkpoint
            )(
                identity,
                checkpoint,
                ownership_probe,
            )
        if checkpoint_owner == identity.owner_run_id:
            await ownership_probe()
            if checkpoint_state == monolith_attr("BULK_EXPORT_CHECKPOINT_STARTING"):
                return await monolith_override(
                    "_fail_unknown_bulk_export_acceptance", _fail_unknown_bulk_export_acceptance
                )(identity)
            return checkpoint, None, None
        if identity.retry_of_run_id != checkpoint_owner:
            return checkpoint, None, "bulk_export_checkpoint_lineage_mismatch"
        try:
            adopted_checkpoint = await monolith_override(
                "_adopt_bulk_export_checkpoint", _adopt_bulk_export_checkpoint
            )(identity)
            await ownership_probe()
            return adopted_checkpoint, None, None
        except RuntimeError as exc:
            if str(exc) != "bulk_export_checkpoint_ownership_conflict":
                return checkpoint, None, str(exc)
        if monolith_override("time", time).monotonic() >= claim_deadline:
            error = (
                "bulk_export_acceptance_outcome_unknown"
                if checkpoint_state == monolith_attr("BULK_EXPORT_CHECKPOINT_STARTING")
                else "bulk_export_checkpoint_ownership_conflict"
            )
            return checkpoint, None, error
        await monolith_override("asyncio", asyncio).sleep(5)
        checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(identity)
        if not checkpoint:
            return {}, None, "bulk_export_checkpoint_adoption_lost"


def _terminal_bulk_checkpoint_result(
    model: type,
    checkpoint: dict[str, Any],
) -> ResourceFetchResult | None:
    checkpoint_state = checkpoint.get("state")
    checkpoint_rows = max(0, int(checkpoint.get("rows_written") or 0))
    if checkpoint_state == monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"):
        return monolith_override("_checkpointed_bulk_fetch_result", _checkpointed_bulk_fetch_result)(
            model,
            rows_fetched=checkpoint_rows,
            complete=True,
        )
    if checkpoint_state == monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"):
        return monolith_override("_checkpointed_bulk_fetch_result", _checkpointed_bulk_fetch_result)(
            model,
            rows_fetched=checkpoint_rows,
            error=monolith_attr("_clean_text")(checkpoint.get("error")) or "bulk_export_checkpoint_failed",
        )
    return None


async def _fetch_checkpointed_bulk_export_resource_rows(
    source_record: dict[str, Any],
    resource_type: str,
    checkpoint_context: PaginationCheckpointContext,
    fetch_options: BulkExportFetchOptions,
) -> ResourceFetchResult | None:
    """Resume one candidate-bound export without replacing an accepted job."""
    model = monolith_attr("RESOURCE_MODELS_BY_TYPE").get(resource_type)
    start_url = monolith_override("_bulk_export_start_url", _bulk_export_start_url)(source_record, resource_type)
    if model is None or not start_url:
        return None
    identity = monolith_override("_bulk_export_checkpoint_identity", _bulk_export_checkpoint_identity)(
        checkpoint_context,
        resource_type,
        start_url,
    )
    try:
        async with monolith_override("_bulk_checkpoint_worker_guard", _bulk_checkpoint_worker_guard)(
            identity
        ) as ownership_probe:
            return await monolith_override(
                "_fetch_owned_checkpointed_bulk_resource_rows", _fetch_owned_checkpointed_bulk_resource_rows
            )(
                source_record,
                identity,
                model,
                fetch_options,
                ownership_probe,
            )
    except RuntimeError as exc:
        if str(exc) == "bulk_export_checkpoint_worker_active":
            return monolith_override("_checkpointed_bulk_fetch_result", _checkpointed_bulk_fetch_result)(
                model, error=str(exc)
            )
        raise


async def _configured_bulk_stream_options(
    identity: BulkExportCheckpointIdentity,
    model: type,
    fetch_options: BulkExportFetchOptions,
    polls: int,
    ownership_probe: Callable[[], Awaitable[None]],
    source_record: dict[str, Any],
    checkpoint: dict[str, Any],
) -> tuple[BulkExportStreamOptions | None, ResourceFetchResult | None]:
    try:
        return (
            monolith_override("_bulk_stream_options", _bulk_stream_options)(
                model,
                fetch_options,
                polls,
                ownership_probe,
                source_record,
            ),
            None,
        )
    except ValueError as exc:
        configuration_error = str(exc)
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity,
            configuration_error,
            terminal=False,
        )
        return None, monolith_override("_checkpointed_bulk_fetch_result", _checkpointed_bulk_fetch_result)(
            model,
            rows_fetched=max(0, int(checkpoint.get("rows_written") or 0)),
            polls=polls,
            error=configuration_error,
        )


async def _load_active_bulk_checkpoint(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    model: type,
    fetch_options: BulkExportFetchOptions,
    ownership_probe: Callable[[], Awaitable[None]],
    cancel_probe: Callable[[], Awaitable[None]],
) -> tuple[
    dict[str, Any] | None,
    dict[str, Any] | None,
    ResourceFetchResult | None,
]:
    checkpoint, initial_status_payload, start_error = await monolith_override(
        "_load_or_start_checkpointed_bulk_export", _load_or_start_checkpointed_bulk_export
    )(
        session,
        source_record,
        identity,
        timeout=fetch_options.timeout,
        ownership_probe=ownership_probe,
        cancel_probe=cancel_probe,
    )
    if checkpoint is None:
        return None, None, None
    if start_error:
        return (
            None,
            None,
            monolith_override("_checkpointed_bulk_fetch_result", _checkpointed_bulk_fetch_result)(
                model,
                error=start_error,
            ),
        )
    terminal_result = monolith_override("_terminal_bulk_checkpoint_result", _terminal_bulk_checkpoint_result)(
        model, checkpoint
    )
    if terminal_result is not None:
        terminal_state = monolith_attr("_clean_text")(checkpoint.get("state"))
        if terminal_state is None:
            raise RuntimeError("bulk_export_terminal_checkpoint_state_missing")
        await monolith_override("_repair_terminal_bulk_export_checkpoint", _repair_terminal_bulk_export_checkpoint)(
            identity,
            terminal_state,
        )
        repaired_checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(
            identity
        )
        repaired_result = monolith_override("_terminal_bulk_checkpoint_result", _terminal_bulk_checkpoint_result)(
            model,
            repaired_checkpoint,
        )
        if repaired_result is None:
            raise RuntimeError("bulk_export_terminal_checkpoint_repair_lost")
        return None, None, repaired_result
    return checkpoint, initial_status_payload, None


def _bulk_manifest_failure_result(
    model: type,
    checkpoint: Mapping[str, Any],
    polls: int,
    manifest_error: str | None,
) -> ResourceFetchResult:
    """Build the terminal fetch result for an unavailable manifest."""
    return monolith_override("_checkpointed_bulk_fetch_result", _checkpointed_bulk_fetch_result)(
        model,
        rows_fetched=max(0, int(checkpoint.get("rows_written") or 0)),
        polls=polls,
        error=manifest_error or "bulk_export_manifest_unavailable",
    )


async def _next_checkpointed_bulk_manifest(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    checkpoint: dict[str, Any],
    fetch_options: BulkExportFetchOptions,
    initial_status_payload: dict[str, Any] | None,
    runtime_probe: Callable[[], Awaitable[None]],
) -> tuple[BulkExportManifest | None, str | None, int]:
    await runtime_probe()
    if monolith_override("_is_bulk_export_capability_refresh_error", _is_bulk_export_capability_refresh_error)(
        monolith_attr("_clean_text")(checkpoint.get("error"))
    ):
        return await monolith_override(
            "_refresh_checkpointed_bulk_export_capabilities", _refresh_checkpointed_bulk_export_capabilities
        )(
            session,
            source_record,
            identity,
            checkpoint,
            fetch_options,
            runtime_probe,
        )
    return await monolith_override("_checkpointed_bulk_export_manifest", _checkpointed_bulk_export_manifest)(
        session,
        source_record,
        identity,
        checkpoint,
        initial_status_payload=initial_status_payload,
        timeout=fetch_options.timeout,
        max_pending_seconds=fetch_options.bulk_export_max_pending_seconds,
        runtime_probe=runtime_probe,
    )


async def _run_checkpointed_bulk_stream_cycles(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    checkpoint: dict[str, Any],
    initial_status_payload: dict[str, Any] | None,
    model: type,
    fetch_options: BulkExportFetchOptions,
    runtime_probe: Callable[[], Awaitable[None]],
) -> ResourceFetchResult:
    """Iterate manifest resolution, capability refresh, and streaming until terminal."""
    progress = monolith_override("_BulkCapabilityRefreshProgress", _BulkCapabilityRefreshProgress)()
    pending_status_payload = initial_status_payload
    while True:
        manifest, manifest_error, polls = await monolith_override(
            "_next_checkpointed_bulk_manifest", _next_checkpointed_bulk_manifest
        )(session, source_record, identity, checkpoint, fetch_options, pending_status_payload, runtime_probe)
        pending_status_payload = None
        if manifest_error or manifest is None:
            return progress.merged_result(
                monolith_override("_bulk_manifest_failure_result", _bulk_manifest_failure_result)(
                    model, checkpoint, polls, manifest_error
                )
            )
        stream_options, configuration_result = await monolith_override(
            "_configured_bulk_stream_options", _configured_bulk_stream_options
        )(identity, model, fetch_options, polls, runtime_probe, source_record, checkpoint)
        if configuration_result is not None:
            return progress.merged_result(configuration_result)
        if stream_options is None:
            raise RuntimeError("bulk_export_stream_options_unavailable")
        stream_result = await monolith_override("_stream_checkpointed_bulk_outputs", _stream_checkpointed_bulk_outputs)(
            session, source_record, identity, manifest, stream_options
        )
        if not monolith_override("_is_bulk_export_capability_refresh_error", _is_bulk_export_capability_refresh_error)(
            stream_result.error
        ):
            return progress.merged_result(stream_result)
        progress.absorb(stream_result)
        checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(identity)
        if not checkpoint:
            raise RuntimeError("bulk_export_checkpoint_adoption_lost")


async def _fetch_owned_checkpointed_bulk_resource_rows(
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    model: type,
    fetch_options: BulkExportFetchOptions,
    ownership_probe: Callable[[], Awaitable[None]],
) -> ResourceFetchResult | None:
    """Continue one checkpoint while its worker guard is held."""
    cancel_probe, runtime_probe = monolith_override("_bulk_fetch_runtime_probes", _bulk_fetch_runtime_probes)(
        ownership_probe,
        fetch_options,
    )
    await cancel_probe()
    async with monolith_override("_bulk_client_session", _bulk_client_session)() as session:
        checkpoint, initial_status_payload, early_result = await monolith_override(
            "_load_active_bulk_checkpoint", _load_active_bulk_checkpoint
        )(
            session,
            source_record,
            identity,
            model,
            fetch_options,
            ownership_probe,
            cancel_probe,
        )
        if early_result is not None:
            return early_result
        if checkpoint is None:
            return None
        return await monolith_override("_run_checkpointed_bulk_stream_cycles", _run_checkpointed_bulk_stream_cycles)(
            session,
            source_record,
            identity,
            checkpoint,
            initial_status_payload,
            model,
            fetch_options,
            runtime_probe,
        )


def _bulk_fetch_runtime_probes(
    ownership_probe: Callable[[], Awaitable[None]],
    fetch_options: BulkExportFetchOptions,
) -> tuple[
    Callable[[], Awaitable[None]],
    Callable[[], Awaitable[None]],
]:
    deadline_at = monolith_override("_bulk_deadline_at", _bulk_deadline_at)(fetch_options.deadline_seconds)
    cancel_probe = monolith_override("partial", partial)(
        monolith_override("_bulk_cancel_probe", _bulk_cancel_probe),
        fetch_options.cancel_ctx,
        fetch_options.cancel_task,
        deadline_at,
    )
    runtime_probe = monolith_override("partial", partial)(
        monolith_override("_bulk_checkpoint_runtime_probe", _bulk_checkpoint_runtime_probe),
        ownership_probe,
        fetch_options.cancel_ctx,
        fetch_options.cancel_task,
        deadline_at,
    )
    if isinstance(ownership_probe, monolith_override("_BulkCheckpointProbes", _BulkCheckpointProbes)):
        runtime_probe = monolith_override("_BulkCheckpointProbes", _BulkCheckpointProbes)(
            runtime_probe,
            monolith_override("partial", partial)(
                monolith_override("_bulk_checkpoint_runtime_probe", _bulk_checkpoint_runtime_probe),
                ownership_probe.stream_probe,
                fetch_options.cancel_ctx,
                fetch_options.cancel_task,
                deadline_at,
            ),
        )
    return cancel_probe, runtime_probe
