# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bulk manifest output checkpoint loading, validator persistence, and proof helpers."""

from __future__ import annotations

import datetime
import hashlib
import json
import re
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

import aiohttp

from db.models import db
from process import provider_directory_bulk_parallel as bulk_parallel
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process.importers.provider_directory.bulk_export.checkpoint_store import (
    _bulk_acquisition_checkpoint_table_ref,
    _bulk_output_checkpoint_table_ref,
    _load_bulk_export_checkpoint,
)
from process.importers.provider_directory.bulk_export.http_probe import (
    _bulk_http_probe_output,
    _bulk_output_validator_from_probe,
)
from process.importers.provider_directory.bulk_export.manifest import (
    _assert_bulk_transaction_time_window,
    _bulk_export_manifest_from_payload,
    _bulk_export_now_utc,
    _bulk_export_utc_datetime,
    _bulk_manifest_audit_payload,
)
from process.importers.provider_directory.bulk_export.output_state_sql import _record_bulk_export_output_error
from process.importers.provider_directory.bulk_export.security import _decrypt_bulk_capability, _encrypt_bulk_capability
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import (
    BulkExportCheckpointIdentity,
    BulkExportManifest,
    BulkExportManifestOutput,
    BulkExportOutputValidator,
    _bulk_checkpoint_lease_seconds,
)
from process.importers.provider_directory.publication import _coerce_rowcount, _identity_hash
from process.provider_directory_generic_source_policy import source_copy_executor
from process.provider_directory_source_checkpoint_control import (
    require_checkpoint_executor,
    source_checkpoint_transaction,
)

__all__ = (
    "_assert_bulk_export_manifest_unchanged",
    "_assert_bulk_output_validator_unchanged",
    "_bulk_manifest_from_checkpoint",
    "_bulk_manifest_output_id",
    "_bulk_manifest_payload_from_checkpoint",
    "_bulk_output_checkpoint_error",
    "_bulk_output_checkpoint_for_manifest_output",
    "_bulk_output_validator_proof",
    "_bulk_output_validator_update_sql",
    "_clear_bulk_output_capability",
    "_is_complete_bulk_output_proof",
    "_load_bulk_output_checkpoints",
    "_persist_bulk_export_manifest",
    "_persist_bulk_manifest_outputs",
    "_persist_bulk_output_validator",
    "_prepare_bulk_output_validators",
    "_probe_and_persist_bulk_output_validator",
    "_stored_bulk_output_validator",
)


def _bulk_manifest_payload_from_checkpoint(
    checkpoint: dict[str, Any],
) -> dict[str, Any] | None:
    manifest_ciphertext = monolith_attr("_clean_text")(checkpoint.get("manifest_ciphertext"))
    if not manifest_ciphertext:
        return None
    try:
        manifest_payload = monolith_override("json", json).loads(
            monolith_override("_decrypt_bulk_capability", _decrypt_bulk_capability)(manifest_ciphertext)
        )
    except monolith_override("json", json).JSONDecodeError as exc:
        raise RuntimeError("bulk_export_manifest_checkpoint_corrupt") from exc
    if not isinstance(manifest_payload, dict):
        raise RuntimeError("bulk_export_manifest_checkpoint_corrupt")
    return manifest_payload


def _bulk_manifest_from_checkpoint(
    checkpoint: dict[str, Any],
    resource_type: str,
    expected_request_url: str,
) -> BulkExportManifest | None:
    manifest_hash = monolith_attr("_clean_text")(checkpoint.get("manifest_hash"))
    manifest_payload = monolith_override(
        "_bulk_manifest_payload_from_checkpoint", _bulk_manifest_payload_from_checkpoint
    )(checkpoint)
    if not manifest_hash and manifest_payload is None:
        return None
    if not manifest_hash or manifest_payload is None:
        raise ValueError("bulk_export_manifest_checkpoint_corrupt")
    manifest = monolith_override("_bulk_export_manifest_from_payload", _bulk_export_manifest_from_payload)(
        manifest_payload,
        resource_type,
        expected_request_url=expected_request_url,
    )
    if manifest.identity_hash != manifest_hash:
        raise ValueError("bulk_export_manifest_checkpoint_corrupt")
    return manifest


def _assert_bulk_export_manifest_unchanged(
    checkpoint: dict[str, Any],
    manifest: BulkExportManifest,
) -> None:
    stored_manifest_hash = monolith_attr("_clean_text")(checkpoint.get("manifest_hash"))
    if stored_manifest_hash and stored_manifest_hash != manifest.identity_hash:
        raise ValueError("bulk_export_manifest_mismatch")


def _bulk_manifest_output_id(
    checkpoint_id: str,
    output: BulkExportManifestOutput,
) -> str:
    return monolith_override("_identity_hash", _identity_hash)(
        {
            "checkpoint_id": checkpoint_id,
            "output_identity_hash": output.identity_hash,
        }
    )


async def _persist_bulk_manifest_outputs(
    connection: Any,
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
) -> None:
    await monolith_override("require_checkpoint_executor", require_checkpoint_executor)(
        connection, bulk_identity=identity
    )
    connection = monolith_override("source_copy_executor", source_copy_executor)(connection)
    for manifest_output in manifest.outputs:
        await connection.status(
            f"""
            INSERT INTO {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} (
                checkpoint_id, output_id, output_index, resource_type,
                output_url_ciphertext, output_url_hash, state, rows_written,
                attempt_count, created_at, updated_at
            ) VALUES (
                :checkpoint_id, :output_id, :output_index, :resource_type,
                :output_url_ciphertext, :output_url_hash, :state, 0, 0,
                now(), now()
            ) ON CONFLICT DO NOTHING;
            """,
            checkpoint_id=identity.checkpoint_id,
            output_id=monolith_override("_bulk_manifest_output_id", _bulk_manifest_output_id)(
                identity.checkpoint_id,
                manifest_output,
            ),
            output_index=manifest_output.output_index,
            resource_type=manifest_output.resource_type,
            output_url_ciphertext=monolith_override("_encrypt_bulk_capability", _encrypt_bulk_capability)(
                manifest_output.url
            ),
            output_url_hash=manifest_output.url_hash,
            state=monolith_attr("BULK_EXPORT_OUTPUT_PENDING"),
        )


async def _persist_bulk_export_manifest(
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
) -> dict[str, Any]:
    """Persist one immutable encrypted manifest under the current owner lease."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db), schema=monolith_attr("_schema")(), bulk_identity=identity
    ):
        monolith_override("_assert_bulk_transaction_time_window", _assert_bulk_transaction_time_window)(
            str(manifest.payload["transactionTime"])
        )
        checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(identity)
        monolith_override("_assert_bulk_export_manifest_unchanged", _assert_bulk_export_manifest_unchanged)(
            checkpoint, manifest
        )
        manifest_json = monolith_override("json", json).dumps(manifest.payload, sort_keys=True)
        manifest_ciphertext = monolith_override("_encrypt_bulk_capability", _encrypt_bulk_capability)(manifest_json)
        audit_payload = monolith_override("_bulk_manifest_audit_payload", _bulk_manifest_audit_payload)(
            manifest.payload
        )
        manifest_audit_json = monolith_override("json", json).dumps(audit_payload, sort_keys=True)
        table_ref = monolith_override(
            "_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref
        )()
        async with monolith_override("db", db).acquire() as connection:
            manifest_update_count = await connection.status(
                f"""
                UPDATE {table_ref}
                   SET manifest_hash = :manifest_hash, manifest_ciphertext = :manifest_ciphertext,
                       manifest_json = CAST(:manifest_audit_json AS jsonb), state = :state, error = NULL,
                       last_polled_at = now(), next_poll_at = NULL,
                       lease_expires_at = now() + make_interval(secs => :lease_seconds),
                       manifest_received_at = COALESCE(manifest_received_at, now()), updated_at = now()
                 WHERE checkpoint_id = :checkpoint_id AND owner_run_id = :owner_run_id
                   AND state NOT IN (:complete_state, :failed_state)
                   AND (manifest_hash IS NULL OR manifest_hash = :manifest_hash);
                """,
                checkpoint_id=identity.checkpoint_id,
                owner_run_id=identity.owner_run_id,
                complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
                failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
                manifest_hash=manifest.identity_hash,
                manifest_ciphertext=manifest_ciphertext,
                manifest_audit_json=manifest_audit_json,
                lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
                state=monolith_attr("BULK_EXPORT_CHECKPOINT_MANIFEST_READY"),
            )
            if monolith_override("_coerce_rowcount", _coerce_rowcount)(manifest_update_count) <= 0:
                raise ValueError("bulk_export_manifest_mismatch")
            await monolith_override("_persist_bulk_manifest_outputs", _persist_bulk_manifest_outputs)(
                connection, identity, manifest
            )
        checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(identity)
        monolith_override("_assert_bulk_export_manifest_unchanged", _assert_bulk_export_manifest_unchanged)(
            checkpoint, manifest
        )
        return checkpoint


async def _load_bulk_output_checkpoints(
    checkpoint_id: str,
) -> list[dict[str, Any]]:
    async with monolith_override("profile_scope_copy", profile_scope_copy).source_read_transaction(monolith_module()):
        output_rows = await monolith_override("db", db).all(
            f"""
            SELECT checkpoint_id, output_id, output_index, resource_type,
                   output_url_ciphertext, output_url_hash, state, rows_written,
                   content_length_bytes, etag_ciphertext, etag_hash,
                   committed_bytes, output_expires_at, validator_checked_at,
                   attempt_count, error, last_error, last_error_at,
                   started_at, completed_at, updated_at
              FROM {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()}
             WHERE checkpoint_id = :checkpoint_id
             ORDER BY output_index;
            """,
            checkpoint_id=checkpoint_id,
        )
    return [monolith_attr("_pagination_checkpoint_row_mapping")(row) for row in output_rows]


def _bulk_output_checkpoint_error(
    checkpoint_id: str,
    manifest: BulkExportManifest,
    output_checkpoints: list[dict[str, Any]],
) -> str | None:
    expected_output_identities = [
        (
            monolith_override("_bulk_manifest_output_id", _bulk_manifest_output_id)(checkpoint_id, output),
            output.output_index,
            output.resource_type,
            output.url_hash,
        )
        for output in manifest.outputs
    ]
    observed_output_identities = [
        (
            monolith_attr("_clean_text")(output.get("output_id")),
            output.get("output_index"),
            monolith_attr("_clean_text")(output.get("resource_type")),
            monolith_attr("_clean_text")(output.get("output_url_hash")),
        )
        for output in output_checkpoints
    ]
    if observed_output_identities != expected_output_identities:
        return "bulk_export_manifest_output_checkpoint_mismatch"
    return None


def _bulk_output_checkpoint_for_manifest_output(
    checkpoint_id: str,
    manifest_output: BulkExportManifestOutput,
    output_checkpoints: list[dict[str, Any]],
) -> dict[str, Any]:
    index_matches = [
        output for output in output_checkpoints if output.get("output_index") == manifest_output.output_index
    ]
    if len(index_matches) == 1:
        return index_matches[0]
    expected_output_id = monolith_override("_bulk_manifest_output_id", _bulk_manifest_output_id)(
        checkpoint_id,
        manifest_output,
    )
    id_matches = [
        output
        for output in output_checkpoints
        if monolith_attr("_clean_text")(output.get("output_id")) == expected_output_id
    ]
    if len(id_matches) != 1:
        raise ValueError("bulk_export_manifest_output_checkpoint_mismatch")
    return id_matches[0]


def _stored_bulk_output_validator(
    output_checkpoint: dict[str, Any],
) -> BulkExportOutputValidator | None:
    validator_values = (
        output_checkpoint.get("content_length_bytes"),
        monolith_attr("_clean_text")(output_checkpoint.get("etag_ciphertext")),
        monolith_attr("_clean_text")(output_checkpoint.get("etag_hash")),
        output_checkpoint.get("validator_checked_at"),
    )
    if all(validator_value is None for validator_value in validator_values):
        return None
    if any(validator_value is None for validator_value in validator_values):
        raise ValueError("bulk_export_output_validator_checkpoint_corrupt")
    try:
        content_length = int(output_checkpoint["content_length_bytes"])
        committed_bytes = int(output_checkpoint.get("committed_bytes") or 0)
    except (TypeError, ValueError) as exc:
        raise ValueError("bulk_export_output_validator_checkpoint_corrupt") from exc
    if content_length <= 0 or not 0 <= committed_bytes <= content_length:
        raise ValueError("bulk_export_output_validator_checkpoint_corrupt")
    etag = monolith_override("_decrypt_bulk_capability", _decrypt_bulk_capability)(
        str(output_checkpoint["etag_ciphertext"])
    )
    etag_hash = monolith_override("hashlib", hashlib).sha256(etag.encode("utf-8")).hexdigest()
    if etag_hash != output_checkpoint["etag_hash"] or etag.lower().startswith("w/"):
        raise ValueError("bulk_export_output_validator_checkpoint_corrupt")
    expires_at = output_checkpoint.get("output_expires_at")
    return monolith_override("BulkExportOutputValidator", BulkExportOutputValidator)(
        content_length_bytes=content_length,
        etag=etag,
        etag_hash=etag_hash,
        output_expires_at=(
            monolith_override("_bulk_export_utc_datetime", _bulk_export_utc_datetime)(
                expires_at,
                error="bulk_export_output_expiration_invalid",
            )
            if expires_at is not None
            else None
        ),
    )


def _is_complete_bulk_output_proof(
    output_checkpoint: dict[str, Any],
) -> bool:
    if output_checkpoint.get("state") != monolith_attr("BULK_EXPORT_OUTPUT_COMPLETE"):
        return False
    try:
        raw_content_length: Any = output_checkpoint.get("content_length_bytes")
        raw_committed_bytes: Any = output_checkpoint.get("committed_bytes")
        content_length = int(raw_content_length)
        committed_bytes = int(raw_committed_bytes)
    except TypeError, ValueError:
        return False
    etag_hash = monolith_attr("_clean_text")(output_checkpoint.get("etag_hash")) or ""
    return (
        content_length > 0
        and committed_bytes == content_length
        and monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", etag_hash) is not None
        and output_checkpoint.get("validator_checked_at") is not None
    )


async def _clear_bulk_output_capability(
    identity: BulkExportCheckpointIdentity,
    output_id: str,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        updated_count = await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
               SET output_url_ciphertext = NULL,
                   etag_ciphertext = NULL,
                   updated_at = now()
             WHERE output.checkpoint_id = :checkpoint_id
               AND output.output_id = :output_id
               AND EXISTS (
                    SELECT 1
                      FROM {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()} AS acquisition
                     WHERE acquisition.checkpoint_id = output.checkpoint_id
                       AND acquisition.owner_run_id = :owner_run_id
               );
            """,
            checkpoint_id=identity.checkpoint_id,
            output_id=output_id,
            owner_run_id=identity.owner_run_id,
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) <= 0:
            raise RuntimeError("bulk_export_output_ownership_lost")


def _assert_bulk_output_validator_unchanged(
    stored: BulkExportOutputValidator | None,
    observed: BulkExportOutputValidator,
) -> None:
    if stored is None:
        return
    if stored.content_length_bytes != observed.content_length_bytes or stored.etag_hash != observed.etag_hash:
        raise ValueError("bulk_export_output_validator_mismatch")


def _bulk_output_validator_update_sql() -> str:
    return f"""
        UPDATE {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
           SET content_length_bytes = :content_length_bytes,
               output_url_ciphertext = CASE
                    WHEN :is_complete THEN NULL
                    ELSE output_url_ciphertext
               END,
               etag_ciphertext = CASE
                    WHEN :is_complete THEN NULL
                    ELSE :etag_ciphertext
               END,
               etag_hash = :etag_hash,
               committed_bytes = CASE
                    WHEN :is_complete THEN :content_length_bytes
                    WHEN :is_legacy THEN 0
                    ELSE committed_bytes
               END,
               rows_written = CASE
                    WHEN :is_legacy AND NOT :is_complete THEN 0
                    ELSE rows_written
               END,
               state = CASE
                    WHEN :is_legacy AND NOT :is_complete THEN :pending_state
                    ELSE state
               END,
               last_error = CASE
                    WHEN :is_legacy AND NOT :is_complete
                    THEN COALESCE(error, last_error)
                    ELSE last_error
               END,
               last_error_at = CASE
                    WHEN :is_legacy AND NOT :is_complete AND error IS NOT NULL
                    THEN now()
                    ELSE last_error_at
               END,
               error = CASE
                    WHEN :is_legacy AND NOT :is_complete THEN NULL
                    ELSE error
               END,
               output_expires_at = :output_expires_at,
               validator_checked_at = now(),
               updated_at = now()
         WHERE output.checkpoint_id = :checkpoint_id
           AND output.output_id = :output_id
           AND EXISTS (
                SELECT 1
                  FROM {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()} AS acquisition
                 WHERE acquisition.checkpoint_id = output.checkpoint_id
                   AND acquisition.owner_run_id = :owner_run_id
                   AND acquisition.state NOT IN (
                        :checkpoint_complete_state,
                        :checkpoint_failed_state
                   )
           );
    """


async def _persist_bulk_output_validator(
    identity: BulkExportCheckpointIdentity,
    output_checkpoint: dict[str, Any],
    validator: BulkExportOutputValidator,
) -> None:
    """Adopt or refresh an output's immutable resume validator."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        is_legacy = (
            monolith_override("_stored_bulk_output_validator", _stored_bulk_output_validator)(output_checkpoint) is None
        )
        is_complete = output_checkpoint.get("state") == monolith_attr("BULK_EXPORT_OUTPUT_COMPLETE")
        expires_at = (
            validator.output_expires_at.astimezone(monolith_override("datetime", datetime).UTC).replace(tzinfo=None)
            if validator.output_expires_at is not None
            else None
        )
        updated_count = await monolith_override("db", db).status(
            monolith_override("_bulk_output_validator_update_sql", _bulk_output_validator_update_sql)(),
            checkpoint_id=identity.checkpoint_id,
            output_id=output_checkpoint["output_id"],
            owner_run_id=identity.owner_run_id,
            content_length_bytes=validator.content_length_bytes,
            etag_ciphertext=monolith_override("_encrypt_bulk_capability", _encrypt_bulk_capability)(validator.etag),
            etag_hash=validator.etag_hash,
            output_expires_at=expires_at,
            is_complete=is_complete,
            is_legacy=is_legacy,
            pending_state=monolith_attr("BULK_EXPORT_OUTPUT_PENDING"),
            checkpoint_complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
            checkpoint_failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) <= 0:
            raise RuntimeError("bulk_export_output_ownership_lost")


async def _probe_and_persist_bulk_output_validator(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
    manifest_output: BulkExportManifestOutput,
    output_checkpoint: dict[str, Any],
    *,
    timeout: int,
) -> str | None:
    try:
        stored_validator = monolith_override("_stored_bulk_output_validator", _stored_bulk_output_validator)(
            output_checkpoint
        )
        if monolith_override("bulk_parallel", bulk_parallel).holds_copy(
            source_record, identity.checkpoint_id, output_checkpoint, stored_validator
        ):
            return None  # the saved copy holds the validated bytes; its link may have expired
        expires_at = stored_validator.output_expires_at if stored_validator is not None else None
        if expires_at is not None and expires_at <= monolith_override("_bulk_export_now_utc", _bulk_export_now_utc)():
            return "bulk_export_output_url_expired"
        status_code, headers_by_name, request_error = await monolith_override(
            "_bulk_http_probe_output", _bulk_http_probe_output
        )(
            session,
            source_record,
            manifest_output.url,
            requires_access_token=manifest.requires_access_token,
            timeout=timeout,
            expected_etag=(stored_validator.etag if stored_validator is not None else None),
        )
        if request_error is not None:
            return request_error
        if status_code != 206:
            return (
                "bulk_export_output_range_response_invalid"
                if status_code == 200
                else f"bulk_export_output_http_{status_code}"
            )
        observed_validator = monolith_override("_bulk_output_validator_from_probe", _bulk_output_validator_from_probe)(
            manifest_output.url, headers_by_name
        )
        monolith_override("_assert_bulk_output_validator_unchanged", _assert_bulk_output_validator_unchanged)(
            stored_validator, observed_validator
        )
        await monolith_override("_persist_bulk_output_validator", _persist_bulk_output_validator)(
            identity, output_checkpoint, observed_validator
        )
    except (RuntimeError, ValueError) as exc:
        return str(exc)
    return None


async def _prepare_bulk_output_validators(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
    manifest: BulkExportManifest,
    output_checkpoints: list[dict[str, Any]],
    *,
    timeout: int,
    ownership_probe: Callable[[], Awaitable[None]],
) -> tuple[list[dict[str, Any]], str | None]:
    """Persist immutable validators before any incomplete output is streamed."""
    for manifest_output in manifest.outputs:
        output_checkpoint = monolith_override(
            "_bulk_output_checkpoint_for_manifest_output", _bulk_output_checkpoint_for_manifest_output
        )(
            identity.checkpoint_id,
            manifest_output,
            output_checkpoints,
        )
        output_id = str(output_checkpoint["output_id"])
        if monolith_override("_is_complete_bulk_output_proof", _is_complete_bulk_output_proof)(output_checkpoint):
            if output_checkpoint.get("output_url_ciphertext") or output_checkpoint.get("etag_ciphertext"):
                await monolith_override("_clear_bulk_output_capability", _clear_bulk_output_capability)(
                    identity, output_id
                )
            continue
        validation_error = await monolith_override(
            "_probe_and_persist_bulk_output_validator", _probe_and_persist_bulk_output_validator
        )(
            session,
            source_record,
            identity,
            manifest,
            manifest_output,
            output_checkpoint,
            timeout=timeout,
        )
        if validation_error is not None:
            await ownership_probe()
            await monolith_override("_record_bulk_export_output_error", _record_bulk_export_output_error)(
                identity,
                output_id,
                max(0, int(output_checkpoint.get("rows_written") or 0)),
                max(0, int(output_checkpoint.get("committed_bytes") or 0)),
                validation_error,
            )
            return output_checkpoints, validation_error
    return await monolith_override("_load_bulk_output_checkpoints", _load_bulk_output_checkpoints)(
        identity.checkpoint_id
    ), None


def _bulk_output_validator_proof(
    output_checkpoint: Mapping[str, Any],
) -> tuple[int, str]:
    """Return URL-free immutable proof retained after a capability expires."""

    try:
        raw_content_length: Any = output_checkpoint.get("content_length_bytes")
        content_length = int(raw_content_length)
        committed_bytes = int(output_checkpoint.get("committed_bytes") or 0)
    except (TypeError, ValueError) as exc:
        raise ValueError("bulk_export_output_validator_checkpoint_corrupt") from exc
    etag_hash = monolith_attr("_clean_text")(output_checkpoint.get("etag_hash")) or ""
    if (
        content_length <= 0
        or not 0 <= committed_bytes <= content_length
        or monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", etag_hash) is None
        or output_checkpoint.get("validator_checked_at") is None
    ):
        raise ValueError("bulk_export_output_validator_checkpoint_corrupt")
    if (
        output_checkpoint.get("state") == monolith_attr("BULK_EXPORT_OUTPUT_COMPLETE")
        and committed_bytes != content_length
    ):
        raise ValueError("bulk_export_output_validator_checkpoint_corrupt")
    return content_length, etag_hash
