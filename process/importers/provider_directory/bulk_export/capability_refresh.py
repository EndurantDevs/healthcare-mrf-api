# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bulk export capability URL refresh negotiation, validator re-probing, and persistence."""

from __future__ import annotations

import datetime
import hashlib
import json
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

import aiohttp

from db.models import db
from process import provider_directory_bulk_parallel as bulk_parallel
from process.importers.provider_directory.bulk_export.checkpoint_store import (
    _bulk_acquisition_checkpoint_table_ref,
    _bulk_output_checkpoint_table_ref,
    _is_bulk_export_error_terminal,
    _record_bulk_export_checkpoint_error,
)
from process.importers.provider_directory.bulk_export.http_probe import (
    _bulk_capability_log_identity,
    _bulk_export_log,
    _bulk_export_log_url,
    _bulk_http_get_json,
    _bulk_http_probe_output,
    _bulk_output_validator_from_probe,
)
from process.importers.provider_directory.bulk_export.manifest import (
    _assert_bulk_transaction_time_window,
    _bulk_export_manifest_from_payload,
    _bulk_manifest_audit_payload,
)
from process.importers.provider_directory.bulk_export.output_validators import (
    _bulk_manifest_output_id,
    _bulk_output_validator_proof,
    _load_bulk_output_checkpoints,
)
from process.importers.provider_directory.bulk_export.security import (
    _bulk_export_output_request_options,
    _encrypt_bulk_capability,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import (
    BulkExportCheckpointIdentity,
    BulkExportFetchOptions,
    BulkExportManifest,
    BulkExportManifestOutput,
    BulkExportOutputValidator,
    BulkExportPollOptions,
    _bulk_checkpoint_lease_seconds,
)
from process.importers.provider_directory.publication import _coerce_rowcount, _identity_hash
from process.provider_directory_generic_source_policy import source_copy_executor
from process.provider_directory_source_checkpoint_control import (
    require_checkpoint_executor,
    source_checkpoint_transaction,
)

__all__ = (
    "_assert_bulk_capability_refresh_manifest_contract",
    "_begin_bulk_capability_refresh",
    "_bulk_capability_output_update_sql",
    "_bulk_capability_parent_update_sql",
    "_bulk_capability_refresh_audit_payload",
    "_bulk_capability_refresh_output_pairs",
    "_bulk_validator_expiration",
    "_persist_bulk_capability_refresh",
    "_persist_refreshed_bulk_manifest",
    "_persist_refreshed_bulk_output",
    "_poll_bulk_capability_refresh_request",
    "_prepare_bulk_capability_refresh",
    "_probe_bulk_capability_refresh_validators",
    "_record_bulk_capability_refresh_error",
    "_refresh_checkpointed_bulk_export_capabilities",
    "_request_bulk_capability_refresh_for_options",
    "_request_bulk_capability_refresh_manifest",
    "_start_bulk_capability_refresh_request",
    "_validate_and_persist_bulk_capabilities",
    "_validated_bulk_capability_refresh_manifest",
)


def _bulk_capability_refresh_output_pairs(
    manifest: BulkExportManifest,
    output_checkpoints: list[dict[str, Any]],
) -> list[tuple[BulkExportManifestOutput, dict[str, Any]]]:
    checkpoint_by_index = {output.get("output_index"): output for output in output_checkpoints}
    if len(checkpoint_by_index) != len(output_checkpoints) or len(manifest.outputs) != len(output_checkpoints):
        raise ValueError("bulk_export_manifest_output_checkpoint_mismatch")
    pairs: list[tuple[BulkExportManifestOutput, dict[str, Any]]] = []
    for manifest_output in manifest.outputs:
        output_checkpoint = checkpoint_by_index.get(manifest_output.output_index)
        if (
            output_checkpoint is None
            or monolith_attr("_clean_text")(output_checkpoint.get("resource_type")) != manifest_output.resource_type
        ):
            raise ValueError("bulk_export_manifest_output_checkpoint_mismatch")
        monolith_override("_bulk_output_validator_proof", _bulk_output_validator_proof)(output_checkpoint)
        pairs.append((manifest_output, output_checkpoint))
    return pairs


def _assert_bulk_capability_refresh_manifest_contract(
    checkpoint: Mapping[str, Any],
    manifest: BulkExportManifest,
) -> None:
    manifest_audit = checkpoint.get("manifest_json")
    if (
        not monolith_attr("_clean_text")(checkpoint.get("manifest_hash"))
        or not isinstance(manifest_audit, Mapping)
        or not isinstance(manifest_audit.get("requiresAccessToken"), bool)
    ):
        raise ValueError("bulk_export_manifest_checkpoint_corrupt")
    if manifest_audit["requiresAccessToken"] is not manifest.requires_access_token:
        raise ValueError("bulk_export_manifest_mismatch")


async def _begin_bulk_capability_refresh(
    identity: BulkExportCheckpointIdentity,
    checkpoint: Mapping[str, Any],
    output_checkpoints: list[dict[str, Any]],
    *,
    fresh_export: bool = True,
) -> None:
    await monolith_override("bulk_parallel", bulk_parallel).begin_capability_refresh(
        monolith_module(), identity, checkpoint, output_checkpoints, fresh_export=fresh_export
    )


async def _start_bulk_capability_refresh_request(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, str | None]:
    status_code, headers, status_payload, request_error = await monolith_override(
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
        "capability_refresh_start",
        source_id=source_record.get("source_id"),
        resource=identity.resource_type,
        status=status_code,
        error=request_error,
        start_url=monolith_override("_bulk_export_log_url", _bulk_export_log_url)(identity.start_url),
        status_url=monolith_override("_bulk_capability_log_identity", _bulk_capability_log_identity)(
            raw_status_location
        ),
    )
    return status_code, status_payload, raw_status_location, request_error


async def _poll_bulk_capability_refresh_request(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    raw_status_location: str | None,
    *,
    timeout: int,
    max_pending_seconds: int,
    runtime_probe: Callable[[], Awaitable[None]],
    checkpoint: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any] | None, str | None, int]:
    return await monolith_override("bulk_parallel", bulk_parallel).poll_capability_refresh(
        monolith_module(),
        session,
        source_record,
        identity,
        raw_status_location,
        monolith_override("BulkExportPollOptions", BulkExportPollOptions)(
            accepted_at=(checkpoint or {}).get("accepted_at"),
            next_poll_at=(checkpoint or {}).get("next_poll_at"),
            max_pending_seconds=max_pending_seconds,
            cancel_probe=runtime_probe,
        ),
        timeout,
    )


def _validated_bulk_capability_refresh_manifest(
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    status_payload: dict[str, Any] | None,
) -> tuple[BulkExportManifest | None, str | None]:
    try:
        manifest = monolith_override("_bulk_export_manifest_from_payload", _bulk_export_manifest_from_payload)(
            status_payload,
            identity.resource_type,
            expected_request_url=identity.start_url,
        )
        monolith_override("_assert_bulk_transaction_time_window", _assert_bulk_transaction_time_window)(
            str(manifest.payload["transactionTime"])
        )
        for manifest_output in manifest.outputs:
            monolith_override("_bulk_export_output_request_options", _bulk_export_output_request_options)(
                source_record,
                manifest_output.url,
                requires_access_token=manifest.requires_access_token,
            )
    except (RuntimeError, ValueError) as exc:
        return None, str(exc)
    return manifest, None


async def _request_bulk_capability_refresh_manifest(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    *,
    timeout: int,
    max_pending_seconds: int,
    runtime_probe: Callable[[], Awaitable[None]],
) -> tuple[BulkExportManifest | None, str | None, int]:
    return await monolith_override("bulk_parallel", bulk_parallel).request_capability_refresh(
        monolith_module(), session, source_record, identity, timeout, max_pending_seconds, runtime_probe
    )


async def _probe_bulk_capability_refresh_validators(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    manifest: BulkExportManifest,
    output_pairs: list[tuple[BulkExportManifestOutput, dict[str, Any]]],
    *,
    timeout: int,
    runtime_probe: Callable[[], Awaitable[None]],
) -> tuple[list[BulkExportOutputValidator], str | None]:
    observed_validators: list[BulkExportOutputValidator] = []
    for manifest_output, output_checkpoint in output_pairs:
        await runtime_probe()
        status_code, headers_by_name, request_error = await monolith_override(
            "_bulk_http_probe_output", _bulk_http_probe_output
        )(
            session,
            source_record,
            manifest_output.url,
            requires_access_token=manifest.requires_access_token,
            timeout=timeout,
            expected_etag=None,
        )
        if request_error is not None:
            return [], request_error
        if status_code != 206:
            return [], (
                "bulk_export_output_range_response_invalid"
                if status_code == 200
                else f"bulk_export_output_http_{status_code}"
            )
        try:
            observed_validator = monolith_override(
                "_bulk_output_validator_from_probe", _bulk_output_validator_from_probe
            )(
                manifest_output.url,
                headers_by_name,
            )
            expected_length, expected_etag_hash = monolith_override(
                "_bulk_output_validator_proof", _bulk_output_validator_proof
            )(output_checkpoint)
            if (
                observed_validator.content_length_bytes != expected_length
                or observed_validator.etag_hash != expected_etag_hash
            ):
                raise ValueError("bulk_export_output_validator_mismatch")
        except (RuntimeError, ValueError) as exc:
            return [], str(exc)
        observed_validators.append(observed_validator)
    return observed_validators, None


def _bulk_capability_refresh_audit_payload(
    checkpoint: Mapping[str, Any],
    manifest: BulkExportManifest,
    output_pairs: list[tuple[BulkExportManifestOutput, dict[str, Any]]],
) -> dict[str, Any]:
    previous_audit = checkpoint.get("manifest_json")
    refresh_count = (
        int(previous_audit.get("capability_refresh_count") or 0) + 1 if isinstance(previous_audit, Mapping) else 1
    )
    previous_chain_hash = (
        monolith_attr("_clean_text")(previous_audit.get("capability_refresh_chain_hash"))
        if isinstance(previous_audit, Mapping)
        else None
    )
    audit_payload = monolith_override("_bulk_manifest_audit_payload", _bulk_manifest_audit_payload)(manifest.payload)
    audit_payload.update(
        {
            "capability_refresh_count": refresh_count,
            "capability_refresh_previous_manifest_hash": (
                monolith_attr("_clean_text")(checkpoint.get("manifest_hash"))
            ),
            "capability_refresh_chain_hash": monolith_override("_identity_hash", _identity_hash)(
                {
                    "previous_chain_hash": previous_chain_hash,
                    "previous_manifest_hash": monolith_attr("_clean_text")(checkpoint.get("manifest_hash")),
                    "refreshed_manifest_hash": manifest.identity_hash,
                    "output_proofs": [
                        {
                            "output_id": output_checkpoint["output_id"],
                            "content_length_bytes": (output_checkpoint["content_length_bytes"]),
                            "etag_hash": output_checkpoint["etag_hash"],
                        }
                        for _manifest_output, output_checkpoint in output_pairs
                    ],
                }
            ),
        }
    )
    return audit_payload


def _bulk_capability_output_update_sql() -> str:
    return f"""
        UPDATE {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()}
           SET output_id = :refreshed_output_id,
               output_url_ciphertext = CASE
                    WHEN :is_complete THEN NULL
                    ELSE :output_url_ciphertext
               END,
               output_url_hash = :output_url_hash,
               etag_ciphertext = CASE
                    WHEN :is_complete THEN NULL
                    ELSE :etag_ciphertext
               END,
               output_expires_at = :output_expires_at,
               validator_checked_at = now(),
               state = CASE
                    WHEN :is_complete THEN state
                    ELSE :pending_state
               END,
               error = NULL,
               updated_at = now()
         WHERE checkpoint_id = :checkpoint_id
           AND output_id = :output_id
           AND output_index = :output_index
           AND resource_type = :resource_type
           AND content_length_bytes = :content_length_bytes
           AND etag_hash = :etag_hash;
    """


def _bulk_capability_parent_update_sql() -> str:
    return f"""
        UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
           SET manifest_hash = :manifest_hash,
               manifest_ciphertext = :manifest_ciphertext,
               status_url_ciphertext = :status_url_ciphertext,
               status_url_hash = :status_url_hash,
               manifest_json = CAST(:manifest_audit_json AS jsonb),
               state = :manifest_ready_state,
               error = NULL,
               next_poll_at = NULL,
               manifest_received_at = now(),
               lease_expires_at =
                   now() + make_interval(secs => :lease_seconds),
               updated_at = now()
         WHERE checkpoint_id = :checkpoint_id
           AND owner_run_id = :owner_run_id
           AND state = :retryable_state
           AND error = :refresh_error;
    """


def _bulk_validator_expiration(
    validator: BulkExportOutputValidator,
) -> datetime.datetime | None:
    if validator.output_expires_at is None:
        return None
    return validator.output_expires_at.astimezone(monolith_override("datetime", datetime).UTC).replace(tzinfo=None)


async def _persist_refreshed_bulk_output(
    connection: Any,
    identity: BulkExportCheckpointIdentity,
    manifest_output: BulkExportManifestOutput,
    output_checkpoint: Mapping[str, Any],
    validator: BulkExportOutputValidator,
) -> None:
    await monolith_override("require_checkpoint_executor", require_checkpoint_executor)(
        connection, bulk_identity=identity
    )
    connection = monolith_override("source_copy_executor", source_copy_executor)(connection)
    is_complete = output_checkpoint.get("state") == monolith_attr("BULK_EXPORT_OUTPUT_COMPLETE")
    output_count = await connection.status(
        monolith_override("_bulk_capability_output_update_sql", _bulk_capability_output_update_sql)(),
        checkpoint_id=identity.checkpoint_id,
        output_id=output_checkpoint["output_id"],
        refreshed_output_id=monolith_override("_bulk_manifest_output_id", _bulk_manifest_output_id)(
            identity.checkpoint_id,
            manifest_output,
        ),
        output_index=manifest_output.output_index,
        resource_type=manifest_output.resource_type,
        output_url_ciphertext=monolith_override("_encrypt_bulk_capability", _encrypt_bulk_capability)(
            manifest_output.url
        ),
        output_url_hash=manifest_output.url_hash,
        etag_ciphertext=monolith_override("_encrypt_bulk_capability", _encrypt_bulk_capability)(validator.etag),
        output_expires_at=monolith_override("_bulk_validator_expiration", _bulk_validator_expiration)(validator),
        is_complete=is_complete,
        pending_state=monolith_attr("BULK_EXPORT_OUTPUT_PENDING"),
        content_length_bytes=validator.content_length_bytes,
        etag_hash=validator.etag_hash,
    )
    if monolith_override("_coerce_rowcount", _coerce_rowcount)(output_count) != 1:
        raise RuntimeError("bulk_export_output_validator_mismatch")


async def _persist_refreshed_bulk_manifest(
    connection: Any,
    identity: BulkExportCheckpointIdentity,
    checkpoint: Mapping[str, Any],
    manifest: BulkExportManifest,
    manifest_audit_json: str,
) -> None:
    await monolith_override("require_checkpoint_executor", require_checkpoint_executor)(
        connection, bulk_identity=identity
    )
    connection = monolith_override("source_copy_executor", source_copy_executor)(connection)
    parent_count = await connection.status(
        monolith_override("_bulk_capability_parent_update_sql", _bulk_capability_parent_update_sql)(),
        checkpoint_id=identity.checkpoint_id,
        owner_run_id=identity.owner_run_id,
        retryable_state=monolith_attr("BULK_EXPORT_CHECKPOINT_RETRYABLE"),
        refresh_error=monolith_attr("_clean_text")(checkpoint.get("error")),
        manifest_hash=manifest.identity_hash,
        manifest_ciphertext=monolith_override("_encrypt_bulk_capability", _encrypt_bulk_capability)(
            monolith_override("json", json).dumps(manifest.payload, sort_keys=True)
        ),
        manifest_audit_json=manifest_audit_json,
        status_url_ciphertext=monolith_override("_encrypt_bulk_capability", _encrypt_bulk_capability)(
            manifest.status_url
        )
        if manifest.status_url
        else None,
        status_url_hash=monolith_override("hashlib", hashlib).sha256(manifest.status_url.encode()).hexdigest()
        if manifest.status_url
        else None,
        manifest_ready_state=monolith_attr("BULK_EXPORT_CHECKPOINT_MANIFEST_READY"),
        lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
    )
    if monolith_override("_coerce_rowcount", _coerce_rowcount)(parent_count) != 1:
        raise RuntimeError("bulk_export_checkpoint_ownership_lost")


async def _persist_bulk_capability_refresh(
    identity: BulkExportCheckpointIdentity,
    checkpoint: Mapping[str, Any],
    manifest: BulkExportManifest,
    output_pairs: list[tuple[BulkExportManifestOutput, dict[str, Any]]],
    observed_validators: list[BulkExportOutputValidator],
) -> None:
    """Atomically replace capabilities after exact byte-proof validation."""

    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        manifest_audit_json = monolith_override("json", json).dumps(
            monolith_override("_bulk_capability_refresh_audit_payload", _bulk_capability_refresh_audit_payload)(
                checkpoint,
                manifest,
                output_pairs,
            ),
            sort_keys=True,
        )
        async with monolith_override("db", db).acquire() as connection:
            for output_pair, validator in zip(
                output_pairs,
                observed_validators,
                strict=True,
            ):
                await monolith_override("_persist_refreshed_bulk_output", _persist_refreshed_bulk_output)(
                    connection,
                    identity,
                    *output_pair,
                    validator,
                )
            await monolith_override("_persist_refreshed_bulk_manifest", _persist_refreshed_bulk_manifest)(
                connection,
                identity,
                checkpoint,
                manifest,
                manifest_audit_json,
            )


async def _record_bulk_capability_refresh_error(
    identity: BulkExportCheckpointIdentity,
    refresh_error: str,
    polls: int,
    *,
    terminal: bool | None = None,
) -> tuple[None, str, int]:
    # Retryable failures retain the renewal trigger; the caller receives the latest error.
    is_terminal = (
        monolith_override("_is_bulk_export_error_terminal", _is_bulk_export_error_terminal)(refresh_error)
        if terminal is None
        else terminal
    )
    if is_terminal:
        await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
            identity, refresh_error, terminal=True
        )
    return None, refresh_error, polls


async def _prepare_bulk_capability_refresh(
    identity: BulkExportCheckpointIdentity,
    checkpoint: Mapping[str, Any],
) -> list[dict[str, Any]]:
    if not identity.lineage_verified:
        raise ValueError("bulk_export_output_capability_refresh_lineage_unverified")
    output_checkpoints = await monolith_override("_load_bulk_output_checkpoints", _load_bulk_output_checkpoints)(
        identity.checkpoint_id
    )
    for output_checkpoint in output_checkpoints:
        monolith_override("_bulk_output_validator_proof", _bulk_output_validator_proof)(output_checkpoint)
    await monolith_override("_begin_bulk_capability_refresh", _begin_bulk_capability_refresh)(
        identity,
        checkpoint,
        output_checkpoints,
        fresh_export=False,
    )
    return output_checkpoints


async def _request_bulk_capability_refresh_for_options(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    fetch_options: BulkExportFetchOptions,
    runtime_probe: Callable[[], Awaitable[None]],
    *,
    checkpoint: dict[str, Any] | None = None,
) -> tuple[BulkExportManifest | None, str | None, int]:
    return await monolith_override("bulk_parallel", bulk_parallel).refresh_capabilities(
        monolith_module(), session, source_record, identity, checkpoint, fetch_options, runtime_probe
    )


async def _validate_and_persist_bulk_capabilities(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    checkpoint: Mapping[str, Any],
    manifest: BulkExportManifest,
    output_checkpoints: list[dict[str, Any]],
    fetch_options: BulkExportFetchOptions,
    runtime_probe: Callable[[], Awaitable[None]],
) -> str | None:
    monolith_override(
        "_assert_bulk_capability_refresh_manifest_contract", _assert_bulk_capability_refresh_manifest_contract
    )(checkpoint, manifest)
    output_pairs = monolith_override("_bulk_capability_refresh_output_pairs", _bulk_capability_refresh_output_pairs)(
        manifest,
        output_checkpoints,
    )
    observed_validators, refresh_error = await monolith_override(
        "_probe_bulk_capability_refresh_validators", _probe_bulk_capability_refresh_validators
    )(
        session,
        source_record,
        manifest,
        output_pairs,
        timeout=fetch_options.timeout,
        runtime_probe=runtime_probe,
    )
    if refresh_error is not None:
        return refresh_error
    await monolith_override("_persist_bulk_capability_refresh", _persist_bulk_capability_refresh)(
        identity,
        checkpoint,
        manifest,
        output_pairs,
        observed_validators,
    )
    return None


async def _refresh_checkpointed_bulk_export_capabilities(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    checkpoint: dict[str, Any],
    fetch_options: BulkExportFetchOptions,
    runtime_probe: Callable[[], Awaitable[None]],
) -> tuple[BulkExportManifest | None, str | None, int]:
    """Refresh expired URLs only when every immutable byte proof matches."""
    try:
        output_checkpoints = await monolith_override(
            "_prepare_bulk_capability_refresh", _prepare_bulk_capability_refresh
        )(
            identity,
            checkpoint,
        )
    except (RuntimeError, ValueError) as exc:
        return await monolith_override("_record_bulk_capability_refresh_error", _record_bulk_capability_refresh_error)(
            identity,
            str(exc),
            0,
        )
    return await monolith_override("bulk_parallel", bulk_parallel).renew_capabilities(
        monolith_module(),
        session,
        source_record,
        identity,
        checkpoint,
        output_checkpoints,
        fetch_options,
        runtime_probe,
    )
