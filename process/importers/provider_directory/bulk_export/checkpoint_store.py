# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bulk acquisition checkpoint persistence, adoption, reservation, acceptance, and error SQL."""

from __future__ import annotations

import datetime
import hashlib
from typing import Any

from db.models import ProviderDirectoryBulkAcquisitionCheckpoint, ProviderDirectoryBulkOutputCheckpoint, db
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process.importers.provider_directory.bulk_export.security import _decrypt_bulk_capability, _encrypt_bulk_capability
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import BulkExportCheckpointIdentity, _bulk_checkpoint_lease_seconds
from process.importers.provider_directory.publication import _coerce_rowcount
from process.provider_directory_source_checkpoint_control import (
    RELEASE_BULK_CHECKPOINT_SQL,
    source_checkpoint_transaction,
)

__all__ = (
    "_accept_bulk_export_checkpoint",
    "_adopt_bulk_export_checkpoint",
    "_bulk_acquisition_checkpoint_table_ref",
    "_bulk_checkpoint_error_update_sql",
    "_bulk_checkpoint_identity_error",
    "_bulk_checkpoint_status_url",
    "_bulk_checkpoint_status_url_error",
    "_bulk_output_checkpoint_table_ref",
    "_insert_accepted_bulk_checkpoint",
    "_is_bulk_export_capability_refresh_error",
    "_is_bulk_export_error_terminal",
    "_load_bulk_export_checkpoint",
    "_mark_bulk_checkpoint_accepted",
    "_persist_bulk_export_next_poll_at",
    "_record_bulk_export_checkpoint_error",
    "_release_bulk_export_reservation",
    "_repair_terminal_bulk_export_checkpoint",
    "_reserve_bulk_export_checkpoint",
)


def _bulk_acquisition_checkpoint_table_ref() -> str:
    return monolith_attr("_qt")(
        monolith_attr("_schema")(),
        monolith_override(
            "ProviderDirectoryBulkAcquisitionCheckpoint", ProviderDirectoryBulkAcquisitionCheckpoint
        ).__tablename__,
    )


def _bulk_output_checkpoint_table_ref() -> str:
    return monolith_attr("_qt")(
        monolith_attr("_schema")(),
        monolith_override("ProviderDirectoryBulkOutputCheckpoint", ProviderDirectoryBulkOutputCheckpoint).__tablename__,
    )


def _bulk_checkpoint_identity_error(
    checkpoint: dict[str, Any],
    identity: BulkExportCheckpointIdentity,
) -> str | None:
    expected_value_by_field = {
        "checkpoint_id": identity.checkpoint_id,
        "canonical_api_base": identity.canonical_api_base,
        "resource_type": identity.resource_type,
        "source_scope_hash": identity.source_scope_hash,
        "strategy_version": identity.strategy_version,
        "acquisition_root_run_id": identity.acquisition_root_run_id,
        "endpoint_id": identity.endpoint_id,
        "dataset_id": identity.dataset_id,
        "start_url_hash": identity.start_url_hash,
    }
    for field_name, expected_value in expected_value_by_field.items():
        if monolith_attr("_clean_text")(checkpoint.get(field_name)) != expected_value:
            return f"bulk_export_checkpoint_identity_mismatch_{field_name}"
    return None


def _bulk_checkpoint_status_url_error(
    checkpoint: dict[str, Any],
) -> str | None:
    status_url_ciphertext = monolith_attr("_clean_text")(checkpoint.get("status_url_ciphertext"))
    status_url_hash = monolith_attr("_clean_text")(checkpoint.get("status_url_hash"))
    if status_url_ciphertext is None and status_url_hash is None:
        return None
    if (
        status_url_ciphertext is None
        and status_url_hash is not None
        and checkpoint.get("state")
        in {monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"), monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED")}
    ):
        return None
    if status_url_ciphertext is None or status_url_hash is None:
        return "bulk_export_status_url_hash_mismatch"
    try:
        status_url = monolith_override("_decrypt_bulk_capability", _decrypt_bulk_capability)(status_url_ciphertext)
    except RuntimeError as exc:
        return str(exc)
    calculated_hash = monolith_override("hashlib", hashlib).sha256(status_url.encode("utf-8")).hexdigest()
    if calculated_hash != status_url_hash:
        return "bulk_export_status_url_hash_mismatch"
    return None


def _bulk_checkpoint_status_url(checkpoint: dict[str, Any]) -> str | None:
    status_url_error = monolith_override("_bulk_checkpoint_status_url_error", _bulk_checkpoint_status_url_error)(
        checkpoint
    )
    if status_url_error:
        raise RuntimeError(status_url_error)
    status_url_ciphertext = monolith_attr("_clean_text")(checkpoint.get("status_url_ciphertext"))
    return (
        monolith_override("_decrypt_bulk_capability", _decrypt_bulk_capability)(status_url_ciphertext)
        if status_url_ciphertext
        else None
    )


async def _load_bulk_export_checkpoint(
    identity: BulkExportCheckpointIdentity,
) -> dict[str, Any]:
    async with monolith_override("profile_scope_copy", profile_scope_copy).source_read_transaction(monolith_module()):
        checkpoint_row = await monolith_override("db", db).first(
            f"""
            SELECT checkpoint_id, canonical_api_base, resource_type,
                   source_scope_hash, strategy_version, acquisition_root_run_id,
                   owner_run_id, retry_of_run_id, endpoint_id, dataset_id,
                   start_url_hash, status_url_ciphertext, status_url_hash,
                   manifest_hash, manifest_ciphertext, manifest_json, state,
                   rows_written, error, lease_expires_at, created_at,
                   accepted_at, last_polled_at, next_poll_at, manifest_received_at,
                   completed_at, failed_at, updated_at
              FROM {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
             WHERE checkpoint_id = :checkpoint_id;
            """,
            checkpoint_id=identity.checkpoint_id,
        )
    checkpoint = monolith_attr("_pagination_checkpoint_row_mapping")(checkpoint_row)
    if not checkpoint:
        return {}
    identity_error = monolith_override("_bulk_checkpoint_identity_error", _bulk_checkpoint_identity_error)(
        checkpoint, identity
    )
    if identity_error:
        raise RuntimeError(identity_error)
    status_url_error = monolith_override("_bulk_checkpoint_status_url_error", _bulk_checkpoint_status_url_error)(
        checkpoint
    )
    if status_url_error:
        raise RuntimeError(status_url_error)
    return checkpoint


async def _adopt_bulk_export_checkpoint(
    identity: BulkExportCheckpointIdentity,
) -> dict[str, Any]:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        previous_owner_run_id = identity.retry_of_run_id
        if not previous_owner_run_id:
            raise RuntimeError("bulk_export_checkpoint_lineage_mismatch")
        adopted_count = await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
               SET owner_run_id = :owner_run_id,
                   retry_of_run_id = :previous_owner_run_id,
                   lease_expires_at = now() + make_interval(secs => :lease_seconds),
                   updated_at = now()
             WHERE checkpoint_id = :checkpoint_id
               AND acquisition_root_run_id = :acquisition_root_run_id
               AND endpoint_id = :endpoint_id
               AND dataset_id = :dataset_id
               AND owner_run_id = :previous_owner_run_id
               AND state NOT IN (:complete_state, :failed_state, :starting_state)
               AND (
                    state = :retryable_state
                    OR lease_expires_at IS NULL
                    OR lease_expires_at <= now()
               );
            """,
            checkpoint_id=identity.checkpoint_id,
            acquisition_root_run_id=identity.acquisition_root_run_id,
            endpoint_id=identity.endpoint_id,
            dataset_id=identity.dataset_id,
            owner_run_id=identity.owner_run_id,
            previous_owner_run_id=previous_owner_run_id,
            lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
            complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
            failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
            starting_state=monolith_attr("BULK_EXPORT_CHECKPOINT_STARTING"),
            retryable_state=monolith_attr("BULK_EXPORT_CHECKPOINT_RETRYABLE"),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(adopted_count) <= 0:
            raise RuntimeError("bulk_export_checkpoint_ownership_conflict")
        checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(identity)
        if not checkpoint:
            raise RuntimeError("bulk_export_checkpoint_adoption_lost")
        return checkpoint


async def _reserve_bulk_export_checkpoint(
    identity: BulkExportCheckpointIdentity,
) -> tuple[dict[str, Any], bool]:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        reservation_row = await monolith_override("db", db).first(
            f"""
            INSERT INTO {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()} (
                checkpoint_id, canonical_api_base, resource_type,
                source_scope_hash, strategy_version, acquisition_root_run_id,
                owner_run_id, retry_of_run_id, endpoint_id, dataset_id,
                start_url_hash, state, rows_written, lease_expires_at,
                created_at, updated_at
            ) VALUES (
                :checkpoint_id, :canonical_api_base, :resource_type,
                :source_scope_hash, :strategy_version, :acquisition_root_run_id,
                :owner_run_id, :retry_of_run_id, :endpoint_id, :dataset_id,
                :start_url_hash, :state, 0,
                now() + make_interval(secs => :lease_seconds), now(), now()
            ) ON CONFLICT DO NOTHING
            RETURNING checkpoint_id;
            """,
            checkpoint_id=identity.checkpoint_id,
            canonical_api_base=identity.canonical_api_base,
            resource_type=identity.resource_type,
            source_scope_hash=identity.source_scope_hash,
            strategy_version=identity.strategy_version,
            acquisition_root_run_id=identity.acquisition_root_run_id,
            owner_run_id=identity.owner_run_id,
            retry_of_run_id=identity.retry_of_run_id,
            endpoint_id=identity.endpoint_id,
            dataset_id=identity.dataset_id,
            start_url_hash=identity.start_url_hash,
            state=monolith_attr("BULK_EXPORT_CHECKPOINT_STARTING"),
            lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
        )
        checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(identity)
        if not checkpoint:
            raise RuntimeError("bulk_export_checkpoint_reservation_lost")
        return checkpoint, bool(reservation_row)


async def _release_bulk_export_reservation(
    identity: BulkExportCheckpointIdentity,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        await monolith_override("db", db).status(
            monolith_override("RELEASE_BULK_CHECKPOINT_SQL", RELEASE_BULK_CHECKPOINT_SQL).format(
                acquisition=monolith_override(
                    "_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref
                )(),
                output=monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)(),
            ),
            checkpoint_id=identity.checkpoint_id,
            state=monolith_attr("BULK_EXPORT_CHECKPOINT_STARTING"),
        )


async def _insert_accepted_bulk_checkpoint(
    identity: BulkExportCheckpointIdentity,
    status_url: str | None,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        status_url_ciphertext = (
            monolith_override("_encrypt_bulk_capability", _encrypt_bulk_capability)(status_url) if status_url else None
        )
        status_url_hash = (
            monolith_override("hashlib", hashlib).sha256(status_url.encode("utf-8")).hexdigest() if status_url else None
        )
        await monolith_override("db", db).status(
            f"""
            INSERT INTO {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()} (
                checkpoint_id, canonical_api_base, resource_type,
                source_scope_hash, strategy_version, acquisition_root_run_id,
                owner_run_id, retry_of_run_id, endpoint_id, dataset_id,
                start_url_hash, status_url_ciphertext, status_url_hash, state,
                rows_written, lease_expires_at, created_at, accepted_at, updated_at
            ) VALUES (
                :checkpoint_id, :canonical_api_base, :resource_type,
                :source_scope_hash, :strategy_version, :acquisition_root_run_id,
                :owner_run_id, :retry_of_run_id, :endpoint_id, :dataset_id,
                :start_url_hash, :status_url_ciphertext, :status_url_hash, :state, 0,
                now() + make_interval(secs => :lease_seconds), now(), now(), now()
            ) ON CONFLICT DO NOTHING;
            """,
            checkpoint_id=identity.checkpoint_id,
            canonical_api_base=identity.canonical_api_base,
            resource_type=identity.resource_type,
            source_scope_hash=identity.source_scope_hash,
            strategy_version=identity.strategy_version,
            acquisition_root_run_id=identity.acquisition_root_run_id,
            owner_run_id=identity.owner_run_id,
            retry_of_run_id=identity.retry_of_run_id,
            endpoint_id=identity.endpoint_id,
            dataset_id=identity.dataset_id,
            start_url_hash=identity.start_url_hash,
            status_url_ciphertext=status_url_ciphertext,
            status_url_hash=status_url_hash,
            state=monolith_attr("BULK_EXPORT_CHECKPOINT_ACCEPTED"),
            lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
        )


async def _mark_bulk_checkpoint_accepted(
    identity: BulkExportCheckpointIdentity,
    status_url: str | None,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        status_url_ciphertext = (
            monolith_override("_encrypt_bulk_capability", _encrypt_bulk_capability)(status_url) if status_url else None
        )
        status_url_hash = (
            monolith_override("hashlib", hashlib).sha256(status_url.encode("utf-8")).hexdigest() if status_url else None
        )
        await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
               SET status_url_ciphertext = :status_url_ciphertext,
                   status_url_hash = :status_url_hash,
                   state = :accepted_state,
                   error = NULL,
                   accepted_at = COALESCE(accepted_at, now()),
                   lease_expires_at = now() + make_interval(secs => :lease_seconds),
                   updated_at = now()
             WHERE checkpoint_id = :checkpoint_id
               AND owner_run_id = :owner_run_id
               AND (
                    state = :starting_state
                    OR (
                        state = :accepted_state
                        AND status_url_hash IS NOT DISTINCT FROM :status_url_hash
                    )
               );
            """,
            checkpoint_id=identity.checkpoint_id,
            owner_run_id=identity.owner_run_id,
            status_url_ciphertext=status_url_ciphertext,
            status_url_hash=status_url_hash,
            lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
            starting_state=monolith_attr("BULK_EXPORT_CHECKPOINT_STARTING"),
            accepted_state=monolith_attr("BULK_EXPORT_CHECKPOINT_ACCEPTED"),
        )


async def _accept_bulk_export_checkpoint(
    identity: BulkExportCheckpointIdentity,
    status_url: str | None,
) -> dict[str, Any]:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        await monolith_override("_insert_accepted_bulk_checkpoint", _insert_accepted_bulk_checkpoint)(
            identity, status_url
        )
        await monolith_override("_mark_bulk_checkpoint_accepted", _mark_bulk_checkpoint_accepted)(identity, status_url)
        checkpoint = await monolith_override("_load_bulk_export_checkpoint", _load_bulk_export_checkpoint)(identity)
        if monolith_attr("_clean_text")(checkpoint.get("owner_run_id")) != identity.owner_run_id:
            raise RuntimeError("bulk_export_checkpoint_ownership_lost")
        stored_status_url = monolith_override("_bulk_checkpoint_status_url", _bulk_checkpoint_status_url)(checkpoint)
        if stored_status_url != status_url:
            await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
                identity,
                "bulk_export_status_url_mismatch",
                terminal=True,
            )
            raise RuntimeError("bulk_export_status_url_mismatch")
        return checkpoint


def _is_bulk_export_capability_refresh_error(error: str | None) -> bool:
    return bool(error and error in monolith_attr("BULK_EXPORT_CAPABILITY_REFRESH_ERRORS"))


def _is_bulk_export_error_terminal(error: str | None) -> bool:
    if not error:
        return False
    if monolith_override("_is_bulk_export_capability_refresh_error", _is_bulk_export_capability_refresh_error)(error):
        return False
    terminal_errors = {
        "bulk_export_missing_status_url",
        "bulk_export_untrusted_status_url",
        "bulk_export_untrusted_source_url",
        "bulk_export_untrusted_output_url",
        "bulk_export_external_output_requires_access_token",
        "bulk_export_status_url_mismatch",
        "bulk_export_status_url_hash_mismatch",
        "bulk_export_acceptance_outcome_unknown",
        "bulk_export_manifest_mismatch",
        "bulk_export_manifest_checkpoint_corrupt",
        "bulk_export_status_non_bulk_payload",
        monolith_attr("BULK_EXPORT_STATUS_DEADLINE_EXCEEDED"),
        "bulk_export_checkpoint_accepted_at_invalid",
        "bulk_export_checkpoint_next_poll_at_invalid",
        "bulk_export_checkpoint_output_bounded",
        "bulk_export_checkpoint_ciphertext_invalid",
        "bulk_export_non_public_dns_address",
        "bulk_export_output_resource_type_mismatch",
        "bulk_export_output_strong_etag_required",
        "bulk_export_output_content_length_invalid",
        "bulk_export_output_content_encoding_unsupported",
        "bulk_export_output_byte_ranges_required",
        "bulk_export_output_expiration_invalid",
        "bulk_export_output_url_expired",
        "bulk_export_output_validator_mismatch",
        "bulk_export_output_validator_checkpoint_corrupt",
        "bulk_export_output_range_response_invalid",
        "bulk_export_output_content_range_invalid",
        "bulk_export_output_length_mismatch",
        "bulk_export_output_etag_mismatch",
        "bulk_export_output_capability_refresh_exhausted",
        "bulk_export_output_capability_refresh_lineage_unverified",
        "bulk_export_group_mode_changed",
        "invalid_ndjson",
    }
    terminal_prefixes = ("bulk_export_manifest_", "bulk_export_error_")
    if error in terminal_errors or error.startswith(terminal_prefixes):
        return True
    if error.startswith("bulk_export_status_http_"):
        status_text = error.rsplit("_", 1)[-1]
        return status_text.isdigit() and 300 <= int(status_text) < 500 and int(status_text) != 429
    if error.startswith("bulk_export_output_http_"):
        status_text = error.rsplit("_", 1)[-1]
        return status_text.isdigit() and 300 <= int(status_text) < 500 and int(status_text) != 429
    return False


def _bulk_checkpoint_error_update_sql() -> str:
    return f"""
        WITH eligible AS (
            SELECT checkpoint_id
              FROM {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
             WHERE checkpoint_id = :checkpoint_id
               AND owner_run_id = :owner_run_id
               AND state <> :complete_state
             FOR UPDATE
        ), cleared_outputs AS (
            UPDATE {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()}
               SET output_url_ciphertext = NULL,
                   etag_ciphertext = NULL,
                   updated_at = now()
             WHERE :terminal
               AND checkpoint_id IN (SELECT checkpoint_id FROM eligible)
         RETURNING checkpoint_id
        )
        UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
           SET state = CASE
                    WHEN :terminal THEN :failed_state
                    ELSE :retryable_state
               END,
               error = :error,
               rows_written = (
                    SELECT COALESCE(sum(output.rows_written), 0)
                      FROM {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
                     WHERE output.checkpoint_id = :checkpoint_id
               ),
               status_url_ciphertext = CASE
                    WHEN :terminal THEN NULL
                    ELSE status_url_ciphertext
               END,
               manifest_ciphertext = CASE
                    WHEN :terminal THEN NULL
                    ELSE manifest_ciphertext
               END,
               last_polled_at = now(),
               failed_at = CASE WHEN :terminal THEN now() ELSE failed_at END,
               lease_expires_at = now(),
               updated_at = now()
         WHERE checkpoint_id IN (SELECT checkpoint_id FROM eligible);
    """


async def _record_bulk_export_checkpoint_error(
    identity: BulkExportCheckpointIdentity,
    error: str,
    *,
    terminal: bool,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        updated_count = await monolith_override("db", db).status(
            monolith_override("_bulk_checkpoint_error_update_sql", _bulk_checkpoint_error_update_sql)(),
            checkpoint_id=identity.checkpoint_id,
            owner_run_id=identity.owner_run_id,
            complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
            terminal=terminal,
            failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
            retryable_state=monolith_attr("BULK_EXPORT_CHECKPOINT_RETRYABLE"),
            error=error,
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) <= 0:
            raise RuntimeError("bulk_export_checkpoint_ownership_lost")


async def _persist_bulk_export_next_poll_at(
    identity: BulkExportCheckpointIdentity,
    next_poll_at: datetime.datetime,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        normalized_next_poll_at = next_poll_at.astimezone(monolith_override("datetime", datetime).UTC).replace(
            tzinfo=None
        )
        updated_count = await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
               SET next_poll_at = :next_poll_at,
                   last_polled_at = now(),
                   lease_expires_at = now() + make_interval(secs => :lease_seconds),
                   updated_at = now()
             WHERE checkpoint_id = :checkpoint_id
               AND owner_run_id = :owner_run_id
               AND state NOT IN (:complete_state, :failed_state);
            """,
            checkpoint_id=identity.checkpoint_id,
            owner_run_id=identity.owner_run_id,
            next_poll_at=normalized_next_poll_at,
            lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
            complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
            failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) <= 0:
            raise RuntimeError("bulk_export_checkpoint_ownership_lost")


async def _repair_terminal_bulk_export_checkpoint(
    identity: BulkExportCheckpointIdentity,
    terminal_state: str,
) -> None:
    """Repair terminal aggregates and capabilities while its guard is held."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        if terminal_state not in {
            monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
            monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
        }:
            raise ValueError("bulk_export_terminal_checkpoint_state_invalid")
        updated_count = await monolith_override("db", db).status(
            f"""
            WITH eligible AS (
                SELECT checkpoint_id
                  FROM {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
                 WHERE checkpoint_id = :checkpoint_id
                   AND state = :terminal_state
                 FOR UPDATE
            ), cleared_outputs AS (
                UPDATE {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()}
                   SET output_url_ciphertext = NULL,
                       etag_ciphertext = NULL,
                       updated_at = now()
                 WHERE checkpoint_id IN (SELECT checkpoint_id FROM eligible)
             RETURNING checkpoint_id
            )
            UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
               SET rows_written = (
                        SELECT COALESCE(sum(output.rows_written), 0)
                          FROM {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
                         WHERE output.checkpoint_id = :checkpoint_id
                   ),
                   status_url_ciphertext = NULL,
                   manifest_ciphertext = NULL,
                   updated_at = now()
             WHERE checkpoint_id IN (SELECT checkpoint_id FROM eligible);
            """,
            checkpoint_id=identity.checkpoint_id,
            terminal_state=terminal_state,
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) <= 0:
            raise RuntimeError("bulk_export_terminal_checkpoint_repair_lost")
