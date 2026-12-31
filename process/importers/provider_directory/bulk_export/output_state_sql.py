# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bulk output checkpoint lifecycle transitions, progress persistence, and completion SQL."""

from __future__ import annotations

from db.models import db
from process.importers.provider_directory.bulk_export.checkpoint_store import (
    _bulk_acquisition_checkpoint_table_ref,
    _bulk_output_checkpoint_table_ref,
    _is_bulk_export_error_terminal,
    _record_bulk_export_checkpoint_error,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.pagination import BulkExportCheckpointIdentity, _bulk_checkpoint_lease_seconds
from process.importers.provider_directory.publication import _coerce_rowcount
from process.provider_directory_source_checkpoint_control import source_checkpoint_transaction

__all__ = (
    "_begin_bulk_export_output",
    "_bulk_checkpoint_completion_sql",
    "_bulk_output_begin_sql",
    "_bulk_output_completion_sql",
    "_bulk_output_error_sql",
    "_complete_bulk_export_checkpoint",
    "_complete_bulk_export_output",
    "_record_bulk_export_output_error",
    "_record_bulk_export_output_progress",
    "_refresh_bulk_export_rows_written",
)


async def _refresh_bulk_export_rows_written(
    identity: BulkExportCheckpointIdentity,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        updated_count = await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()} AS acquisition
               SET rows_written = (
                    SELECT COALESCE(sum(output.rows_written), 0)
                      FROM {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
                     WHERE output.checkpoint_id = acquisition.checkpoint_id
                   ),
                   lease_expires_at = now() + make_interval(secs => :lease_seconds),
                   updated_at = now()
             WHERE acquisition.checkpoint_id = :checkpoint_id
               AND acquisition.owner_run_id = :owner_run_id
               AND acquisition.state NOT IN (:complete_state, :failed_state);
            """,
            checkpoint_id=identity.checkpoint_id,
            owner_run_id=identity.owner_run_id,
            lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
            complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
            failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) <= 0:
            raise RuntimeError("bulk_export_checkpoint_ownership_lost")


def _bulk_output_begin_sql() -> str:
    return f"""
        UPDATE {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
           SET state = :state,
               rows_written = CASE
                    WHEN :preserve_progress THEN rows_written
                    ELSE 0
               END,
               committed_bytes = CASE
                    WHEN :preserve_progress THEN committed_bytes
                    ELSE 0
               END,
               attempt_count = attempt_count + 1,
               error = NULL,
               started_at = now(),
               completed_at = NULL,
               updated_at = now()
         WHERE output.checkpoint_id = :checkpoint_id
           AND output.output_id = :output_id
           AND output.state <> :complete_state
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


async def _begin_bulk_export_output(
    identity: BulkExportCheckpointIdentity,
    output_id: str,
    *,
    preserve_progress: bool,
) -> None:
    """Claim an incomplete output and preserve only resumable progress."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        output_update_count = await monolith_override("db", db).status(
            monolith_override("_bulk_output_begin_sql", _bulk_output_begin_sql)(),
            checkpoint_id=identity.checkpoint_id,
            output_id=output_id,
            owner_run_id=identity.owner_run_id,
            state=monolith_attr("BULK_EXPORT_OUTPUT_STREAMING"),
            preserve_progress=preserve_progress,
            complete_state=monolith_attr("BULK_EXPORT_OUTPUT_COMPLETE"),
            checkpoint_complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
            checkpoint_failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(output_update_count) <= 0:
            raise RuntimeError("bulk_export_output_ownership_lost")
        checkpoint_update_count = await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
               SET state = :state,
                   error = NULL,
                   lease_expires_at = now() + make_interval(secs => :lease_seconds),
                   updated_at = now()
             WHERE checkpoint_id = :checkpoint_id
               AND owner_run_id = :owner_run_id
               AND state <> :complete_state;
            """,
            checkpoint_id=identity.checkpoint_id,
            owner_run_id=identity.owner_run_id,
            lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
            state=monolith_attr("BULK_EXPORT_CHECKPOINT_STREAMING"),
            complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(checkpoint_update_count) <= 0:
            raise RuntimeError("bulk_export_checkpoint_ownership_lost")
        await monolith_override("_refresh_bulk_export_rows_written", _refresh_bulk_export_rows_written)(identity)


async def _record_bulk_export_output_progress(
    identity: BulkExportCheckpointIdentity,
    output_id: str,
    rows_written: int,
    committed_bytes: int,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        updated_count = await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
               SET rows_written = :rows_written,
                   committed_bytes = :committed_bytes,
                   updated_at = now()
             WHERE output.checkpoint_id = :checkpoint_id
               AND output.output_id = :output_id
               AND output.state = :state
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
            rows_written=rows_written,
            committed_bytes=committed_bytes,
            state=monolith_attr("BULK_EXPORT_OUTPUT_STREAMING"),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) <= 0:
            raise RuntimeError("bulk_export_output_ownership_lost")
        await monolith_override("_refresh_bulk_export_rows_written", _refresh_bulk_export_rows_written)(identity)


async def _complete_bulk_export_output(
    identity: BulkExportCheckpointIdentity,
    output_id: str,
    rows_written: int,
    committed_bytes: int,
    *,
    require_validator: bool,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        updated_count = await monolith_override("db", db).status(
            monolith_override("_bulk_output_completion_sql", _bulk_output_completion_sql)(),
            checkpoint_id=identity.checkpoint_id,
            output_id=output_id,
            owner_run_id=identity.owner_run_id,
            state=monolith_attr("BULK_EXPORT_OUTPUT_COMPLETE"),
            streaming_state=monolith_attr("BULK_EXPORT_OUTPUT_STREAMING"),
            checkpoint_complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
            checkpoint_failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
            rows_written=rows_written,
            committed_bytes=committed_bytes,
            require_validator=require_validator,
            lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) <= 0:
            raise RuntimeError("bulk_export_output_ownership_lost")


def _bulk_output_completion_sql() -> str:
    return f"""
        WITH completed_output AS (
            UPDATE {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
               SET state = :state,
               rows_written = :rows_written,
               committed_bytes = :committed_bytes,
               error = NULL,
               output_url_ciphertext = NULL,
               etag_ciphertext = NULL,
               completed_at = now(),
               updated_at = now()
         WHERE output.checkpoint_id = :checkpoint_id
           AND output.output_id = :output_id
           AND output.state = :streaming_state
           AND (
                NOT :require_validator
                OR (
                    output.content_length_bytes IS NOT NULL
                    AND output.etag_hash IS NOT NULL
                    AND output.validator_checked_at IS NOT NULL
                    AND :committed_bytes = output.content_length_bytes
                )
           )
           AND EXISTS (
                SELECT 1
                  FROM {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()} AS acquisition
                 WHERE acquisition.checkpoint_id = output.checkpoint_id
                   AND acquisition.owner_run_id = :owner_run_id
                   AND acquisition.state NOT IN (
                        :checkpoint_complete_state,
                        :checkpoint_failed_state
                   )
           )
         RETURNING output.checkpoint_id
        )
        UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()} AS acquisition
           SET rows_written = (
                SELECT COALESCE(
                    sum(
                        CASE
                            WHEN output.output_id = :output_id
                            THEN :rows_written
                            ELSE output.rows_written
                        END
                    ),
                    0
                )
                  FROM {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
                 WHERE output.checkpoint_id = acquisition.checkpoint_id
               ),
               lease_expires_at = now() + make_interval(secs => :lease_seconds),
               updated_at = now()
         WHERE acquisition.checkpoint_id IN (
                SELECT checkpoint_id FROM completed_output
               );
    """


def _bulk_output_error_sql() -> str:
    return f"""
        WITH failed_output AS (
            UPDATE {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
               SET state = :state,
                   rows_written = :rows_written,
                   committed_bytes = :committed_bytes,
                   error = :error,
                   last_error = :error,
                   last_error_at = now(),
                   output_url_ciphertext = CASE
                        WHEN :terminal THEN NULL
                        ELSE output_url_ciphertext
                   END,
                   etag_ciphertext = CASE
                        WHEN :terminal THEN NULL
                        ELSE etag_ciphertext
                   END,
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
               )
         RETURNING output.checkpoint_id
        )
        UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()} AS acquisition
           SET rows_written = (
                    SELECT COALESCE(
                        sum(
                            CASE
                                WHEN output.output_id = :output_id
                                THEN :rows_written
                                ELSE output.rows_written
                            END
                        ),
                        0
                    )
                      FROM {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
                     WHERE output.checkpoint_id = acquisition.checkpoint_id
               ),
               lease_expires_at = now() + make_interval(secs => :lease_seconds),
               updated_at = now()
         WHERE acquisition.checkpoint_id IN (
                SELECT checkpoint_id FROM failed_output
               )
           AND acquisition.owner_run_id = :owner_run_id
           AND acquisition.state NOT IN (
                :checkpoint_complete_state,
                :checkpoint_failed_state
           );
    """


async def _record_bulk_export_output_error(
    identity: BulkExportCheckpointIdentity,
    output_id: str,
    rows_written: int,
    committed_bytes: int,
    error: str,
    *,
    record_checkpoint: bool = True,
) -> None:
    """Persist output failure and its parent aggregate as one transaction."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        is_terminal = monolith_override("_is_bulk_export_error_terminal", _is_bulk_export_error_terminal)(error)
        updated_count = await monolith_override("db", db).status(
            monolith_override("_bulk_output_error_sql", _bulk_output_error_sql)(),
            checkpoint_id=identity.checkpoint_id,
            output_id=output_id,
            owner_run_id=identity.owner_run_id,
            state=(
                monolith_attr("BULK_EXPORT_OUTPUT_FAILED")
                if is_terminal
                else monolith_attr("BULK_EXPORT_OUTPUT_PENDING")
            ),
            terminal=is_terminal,
            rows_written=rows_written,
            committed_bytes=committed_bytes,
            error=error,
            lease_seconds=monolith_override("_bulk_checkpoint_lease_seconds", _bulk_checkpoint_lease_seconds)(),
            checkpoint_complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
            checkpoint_failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) <= 0:
            raise RuntimeError("bulk_export_output_ownership_lost")
        if record_checkpoint:
            await monolith_override("_record_bulk_export_checkpoint_error", _record_bulk_export_checkpoint_error)(
                identity,
                error,
                terminal=is_terminal,
            )


def _bulk_checkpoint_completion_sql() -> str:
    return f"""
        WITH eligible AS (
            SELECT acquisition.checkpoint_id
              FROM {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()} AS acquisition
             WHERE acquisition.checkpoint_id = :checkpoint_id
               AND acquisition.owner_run_id = :owner_run_id
               AND acquisition.state <> :failed_state
               AND EXISTS (
                    SELECT 1
                      FROM {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
                     WHERE output.checkpoint_id = acquisition.checkpoint_id
                   )
               AND NOT EXISTS (
                    SELECT 1
                      FROM {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
                     WHERE output.checkpoint_id = acquisition.checkpoint_id
                       AND (
                            output.state <> :output_complete_state
                            OR (
                                :require_validators
                                AND (
                                    output.content_length_bytes IS NULL
                                    OR output.etag_hash IS NULL
                                    OR output.validator_checked_at IS NULL
                                    OR output.committed_bytes
                                       <> output.content_length_bytes
                                )
                            )
                       )
                   )
             FOR UPDATE
        ), cleared_outputs AS (
            UPDATE {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()}
               SET output_url_ciphertext = NULL,
                   etag_ciphertext = NULL,
                   updated_at = now()
             WHERE checkpoint_id IN (SELECT checkpoint_id FROM eligible)
         RETURNING checkpoint_id
        )
        UPDATE {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()} AS acquisition
           SET state = :state,
               error = NULL,
               rows_written = (
                    SELECT COALESCE(sum(output.rows_written), 0)
                      FROM {monolith_override("_bulk_output_checkpoint_table_ref", _bulk_output_checkpoint_table_ref)()} AS output
                     WHERE output.checkpoint_id = acquisition.checkpoint_id
                   ),
               status_url_ciphertext = NULL,
               manifest_ciphertext = NULL,
               completed_at = now(),
               updated_at = now()
         WHERE acquisition.checkpoint_id IN (
                SELECT checkpoint_id FROM eligible
               );
    """


async def _complete_bulk_export_checkpoint(
    identity: BulkExportCheckpointIdentity,
    *,
    require_validators: bool,
) -> None:
    """Complete an acquisition only when every output has durable proof."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        bulk_identity=identity,
    ):
        completed_count = await monolith_override("db", db).status(
            monolith_override("_bulk_checkpoint_completion_sql", _bulk_checkpoint_completion_sql)(),
            checkpoint_id=identity.checkpoint_id,
            owner_run_id=identity.owner_run_id,
            state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
            failed_state=monolith_attr("BULK_EXPORT_CHECKPOINT_FAILED"),
            output_complete_state=monolith_attr("BULK_EXPORT_OUTPUT_COMPLETE"),
            require_validators=require_validators,
        )
        checkpoint_row = await monolith_override("db", db).first(
            f"""
            SELECT state
              FROM {monolith_override("_bulk_acquisition_checkpoint_table_ref", _bulk_acquisition_checkpoint_table_ref)()}
             WHERE checkpoint_id = :checkpoint_id
               AND owner_run_id = :owner_run_id;
            """,
            checkpoint_id=identity.checkpoint_id,
            owner_run_id=identity.owner_run_id,
        )
        checkpoint = monolith_attr("_pagination_checkpoint_row_mapping")(checkpoint_row)
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(completed_count) <= 0 or checkpoint.get(
            "state"
        ) != monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"):
            raise RuntimeError("bulk_export_checkpoint_completion_lost")
