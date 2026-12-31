# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pagination checkpoint persistence, adoption, reset, and compatibility-source helpers."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from db.models import ProviderDirectoryPaginationCheckpoint, db
from process import provider_directory_anthem as anthem
from process import provider_directory_cigna as cigna
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process import provider_directory_timestamp_recovery as timestamp_recovery
from process.importers.provider_directory.acquisition.partition_fetch import _can_restart_terminal_census_checkpoint
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.options import _clean_source_id_list as _clean_source_id_list
from process.importers.provider_directory.pagination import (
    ProviderDirectoryPaginationTerminalFailure as ProviderDirectoryPaginationTerminalFailure,
)
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount
from process.provider_directory_fetch_types import (
    PaginationCheckpointContext,
    PaginationResumeState,
    ResourceFetchResult,
)
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_BLOCKED_ERROR,
    CURRENT_VERSION_CENSUS_FETCH_MODE,
    SERVER_ISSUED_SUBSET_FETCH_MODE,
)
from process.provider_directory_generic_source_policy import source_native_executor as _require_source_native_connection
from process.provider_directory_proof_store import delete_dataset_resource_proof_shards
from process.provider_directory_source_checkpoint_control import source_checkpoint_transaction

__all__ = (
    "_adopt_pagination_checkpoint_owner",
    "_can_reset_empty_pagination_checkpoint",
    "_caresource_terminal_failure_details",
    "_checkpoint_start_url_hash",
    "_clear_checkpoint_dataset_resource_type",
    "_clear_pagination_checkpoints",
    "_compatibility_storage_source_id",
    "_compatible_pagination_resume_state",
    "_current_version_census_terminal_failure_details",
    "_empty_pagination_checkpoint_restart_sql",
    "_fetch_pagination_checkpoint",
    "_finalize_source_pagination_checkpoints",
    "_fresh_pagination_resume_state",
    "_handle_incomplete_source_pagination",
    "_has_matching_pagination_checkpoint_identity",
    "_is_resource_diagnostic_acquisition_complete",
    "_last_updated_partition_terminal_failure_details",
    "_load_or_initialize_pagination_checkpoint",
    "_pagination_checkpoint_adoption_sql",
    "_pagination_checkpoint_observation_params",
    "_pagination_checkpoint_reset_sql",
    "_pagination_checkpoint_table_ref",
    "_pagination_terminal_failure_details",
    "_reset_pagination_checkpoint",
    "_reset_unexpected_empty_pagination_checkpoint",
    "_restart_empty_pagination_checkpoint",
    "_rows_for_compatibility_source",
    "_save_pagination_checkpoint",
    "_save_pagination_checkpoint_completeness",
)


def _pagination_checkpoint_table_ref() -> str:
    return monolith_attr("_qt")(
        monolith_attr("_schema")(),
        monolith_override("ProviderDirectoryPaginationCheckpoint", ProviderDirectoryPaginationCheckpoint).__tablename__,
    )


async def _fetch_pagination_checkpoint(
    context: PaginationCheckpointContext,
    resource_type: str,
) -> dict[str, Any]:
    async with monolith_override("profile_scope_copy", profile_scope_copy).source_read_transaction(monolith_module()):
        checkpoint_row = await monolith_override("db", db).first(
            f"""
            SELECT dataset_id, source_ids, acquisition_root_run_id, owner_run_id,
                   retry_of_run_id, start_url_hash, next_url, state,
                   pages_processed, rows_processed, recent_cursor_hashes,
                   completeness_json, resource_type, completed_at
              FROM {monolith_override("_pagination_checkpoint_table_ref", _pagination_checkpoint_table_ref)()}
             WHERE canonical_api_base = :canonical_api_base
               AND resource_type = :resource_type
               AND source_scope_hash = :source_scope_hash
               AND acquisition_root_run_id = :acquisition_root_run_id;
            """,
            canonical_api_base=context.canonical_api_base,
            resource_type=resource_type,
            source_scope_hash=context.source_scope_hash,
            acquisition_root_run_id=context.acquisition_root_run_id,
        )
    return monolith_attr("_pagination_checkpoint_row_mapping")(checkpoint_row)


def _compatible_pagination_resume_state(
    checkpoint: dict[str, Any],
    context: PaginationCheckpointContext,
    start_url_hash: str,
) -> PaginationResumeState | None:
    if not monolith_override(
        "_has_matching_pagination_checkpoint_identity", _has_matching_pagination_checkpoint_identity
    )(checkpoint, context):
        return None
    checkpoint_state = monolith_attr("_clean_text")(checkpoint.get("state"))
    if checkpoint_state not in {
        monolith_attr("PAGINATION_CHECKPOINT_ACTIVE"),
        monolith_attr("PAGINATION_CHECKPOINT_COMPLETE"),
    }:
        return None
    is_complete = checkpoint_state == monolith_attr("PAGINATION_CHECKPOINT_COMPLETE")
    if not is_complete and monolith_attr("_clean_text")(checkpoint.get("start_url_hash")) != start_url_hash:
        return None
    next_url = monolith_attr("_clean_text")(checkpoint.get("next_url"))
    if not is_complete and not next_url:
        return None
    completeness = monolith_attr("_json_object")(checkpoint.get("completeness_json"))
    if monolith_override("timestamp_recovery", timestamp_recovery).marked(completeness):
        from process.provider_directory_generic_source_adapters import timestamp_recovery_identity

        if monolith_attr("_clean_text")(checkpoint.get("start_url_hash")) != start_url_hash:
            raise ValueError("timestamp_recovery_start_url_changed")
        state = monolith_override("timestamp_recovery", timestamp_recovery).validate_checkpoint(
            completeness,
            identity=timestamp_recovery_identity(context, checkpoint.get("resource_type"), start_url_hash),
            next_url=next_url,
            pages_processed=int(checkpoint.get("pages_processed") or 0),
            rows_processed=int(checkpoint.get("rows_processed") or 0),
            complete=is_complete,
        )
        if is_complete:
            hashes = monolith_attr("_json_text_list")(checkpoint.get("recent_cursor_hashes"))
            if not hashes or monolith_attr("_pagination_url_hash")(state["terminal_request_url"]) != hashes[-1]:
                raise ValueError("timestamp_recovery_terminal_request_changed")
    return monolith_override("PaginationResumeState", PaginationResumeState)(
        next_url=next_url,
        pages_processed=int(checkpoint.get("pages_processed") or 0),
        rows_processed=int(checkpoint.get("rows_processed") or 0),
        recent_url_hashes=tuple(monolith_attr("_json_text_list")(checkpoint.get("recent_cursor_hashes"))),
        complete=is_complete,
        resumed=True,
        completeness=completeness,
    )


def _has_matching_pagination_checkpoint_identity(
    checkpoint: dict[str, Any],
    context: PaginationCheckpointContext,
) -> bool:
    existing_source_ids = tuple(sorted(monolith_attr("_json_text_list")(checkpoint.get("source_ids"))))
    existing_owner_run_id = monolith_attr("_clean_text")(checkpoint.get("owner_run_id"))
    existing_root_run_id = monolith_attr("_clean_text")(checkpoint.get("acquisition_root_run_id"))
    is_direct_owner = existing_owner_run_id == context.owner_run_id or (
        context.retry_of_run_id is not None and existing_owner_run_id == context.retry_of_run_id
    )
    has_verified_ancestor = bool(
        context.lineage_verified
        and context.dataset_id
        and monolith_attr("_clean_text")(checkpoint.get("dataset_id")) == context.dataset_id
    )
    has_matching_dataset = (
        context.dataset_id is None or monolith_attr("_clean_text")(checkpoint.get("dataset_id")) == context.dataset_id
    )
    return bool(
        checkpoint
        and existing_source_ids == context.source_ids
        and existing_root_run_id == context.acquisition_root_run_id
        and (is_direct_owner or has_verified_ancestor)
        and has_matching_dataset
    )


def _can_reset_empty_pagination_checkpoint(
    checkpoint: dict[str, Any],
    context: PaginationCheckpointContext,
) -> bool:
    return bool(
        context.lineage_verified
        and context.dataset_id
        and monolith_override(
            "_has_matching_pagination_checkpoint_identity", _has_matching_pagination_checkpoint_identity
        )(checkpoint, context)
        and checkpoint.get("state") == monolith_attr("PAGINATION_CHECKPOINT_ACTIVE")
        and int(checkpoint.get("pages_processed") or 0) == 0
        and int(checkpoint.get("rows_processed") or 0) == 0
    )


def _pagination_checkpoint_observation_params(
    checkpoint: dict[str, Any],
) -> dict[str, Any]:
    return {
        "observed_owner_run_id": monolith_attr("_clean_text")(checkpoint.get("owner_run_id")),
        "observed_start_url_hash": monolith_attr("_clean_text")(checkpoint.get("start_url_hash")),
        "observed_next_url": monolith_attr("_clean_text")(checkpoint.get("next_url")),
        "observed_state": monolith_attr("_clean_text")(checkpoint.get("state")),
        "observed_pages_processed": int(checkpoint.get("pages_processed") or 0),
        "observed_rows_processed": int(checkpoint.get("rows_processed") or 0),
        "observed_cursor_hashes": json.dumps(monolith_attr("_json_text_list")(checkpoint.get("recent_cursor_hashes"))),
        "observed_completeness": json.dumps(
            monolith_attr("_json_object")(checkpoint.get("completeness_json")),
            sort_keys=True,
        ),
    }


def _pagination_checkpoint_adoption_sql() -> str:
    return f"""
        UPDATE {monolith_override("_pagination_checkpoint_table_ref", _pagination_checkpoint_table_ref)()}
           SET owner_run_id = :owner_run_id,
               retry_of_run_id = :previous_owner_run_id,
               updated_at = now()
         WHERE canonical_api_base = :canonical_api_base
           AND resource_type = :resource_type
           AND source_scope_hash = :source_scope_hash
           AND acquisition_root_run_id = :acquisition_root_run_id
           AND owner_run_id = :previous_owner_run_id
           AND source_ids::jsonb = CAST(:source_ids AS jsonb)
           AND (
                CAST(:dataset_id AS varchar) IS NULL
                OR dataset_id = :dataset_id
               )
           AND start_url_hash = :observed_start_url_hash
           AND next_url IS NOT DISTINCT FROM :observed_next_url
           AND state = :observed_state
           AND pages_processed = :observed_pages_processed
           AND rows_processed = :observed_rows_processed
           AND recent_cursor_hashes::jsonb = CAST(:observed_cursor_hashes AS jsonb)
           AND completeness_json::jsonb = CAST(:observed_completeness AS jsonb);
        """


async def _adopt_pagination_checkpoint_owner(
    context: PaginationCheckpointContext,
    resource_type: str,
    previous_owner_run_id: str,
    checkpoint: dict[str, Any],
    start_url_hash: str,
) -> PaginationResumeState:
    """Atomically adopt the exact resume cursor observed by this retry."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        dataset_ids=(context.dataset_id,),
        root_run_ids=(context.acquisition_root_run_id,),
    ):
        is_direct_predecessor = context.retry_of_run_id == previous_owner_run_id
        is_verified_ancestor = bool(context.lineage_verified and context.dataset_id)
        if not (is_direct_predecessor or is_verified_ancestor):
            raise RuntimeError("provider_directory_pagination_checkpoint_lineage_mismatch")
        resume_state = monolith_override("_compatible_pagination_resume_state", _compatible_pagination_resume_state)(
            checkpoint, context, start_url_hash
        )
        if (
            resume_state is None
            or monolith_attr("_clean_text")(checkpoint.get("owner_run_id")) != previous_owner_run_id
        ):
            raise RuntimeError("provider_directory_pagination_checkpoint_lineage_mismatch")
        observed_checkpoint_params = monolith_override(
            "_pagination_checkpoint_observation_params", _pagination_checkpoint_observation_params
        )(checkpoint)
        updated = await monolith_override("db", db).status(
            monolith_override("_pagination_checkpoint_adoption_sql", _pagination_checkpoint_adoption_sql)(),
            owner_run_id=context.owner_run_id,
            previous_owner_run_id=previous_owner_run_id,
            canonical_api_base=context.canonical_api_base,
            resource_type=resource_type,
            source_scope_hash=context.source_scope_hash,
            acquisition_root_run_id=context.acquisition_root_run_id,
            source_ids=json.dumps(context.source_ids),
            dataset_id=context.dataset_id,
            **observed_checkpoint_params,
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated) <= 0:
            raise RuntimeError("provider_directory_pagination_checkpoint_ownership_lost")
        return resume_state


def _pagination_checkpoint_reset_sql() -> str:
    return f"""
    INSERT INTO {monolith_override("_pagination_checkpoint_table_ref", _pagination_checkpoint_table_ref)()} (
        canonical_api_base, resource_type, source_scope_hash, dataset_id,
        source_ids, acquisition_root_run_id, owner_run_id, retry_of_run_id,
        start_url_hash,
        next_url, state, pages_processed, rows_processed,
        recent_cursor_hashes, completeness_json,
        created_at, updated_at, completed_at
    ) VALUES (
        :canonical_api_base, :resource_type, :source_scope_hash, :dataset_id,
        CAST(:source_ids AS jsonb), :acquisition_root_run_id,
        :owner_run_id, :retry_of_run_id,
        :start_url_hash, :next_url, :state, 0, 0,
        '[]'::jsonb, '{{}}'::jsonb, now(), now(), NULL
    )
    ON CONFLICT (
        canonical_api_base, resource_type, source_scope_hash,
        acquisition_root_run_id
    )
    DO UPDATE SET
        dataset_id = EXCLUDED.dataset_id,
        source_ids = EXCLUDED.source_ids,
        acquisition_root_run_id = EXCLUDED.acquisition_root_run_id,
        owner_run_id = EXCLUDED.owner_run_id,
        retry_of_run_id = EXCLUDED.retry_of_run_id,
        start_url_hash = EXCLUDED.start_url_hash,
        next_url = EXCLUDED.next_url,
        state = EXCLUDED.state,
        pages_processed = 0,
        rows_processed = 0,
        recent_cursor_hashes = '[]'::jsonb,
        completeness_json = '{{}}'::jsonb,
        created_at = now(),
        updated_at = now(),
        completed_at = NULL;
    """


async def _clear_checkpoint_dataset_resource_type(
    context: PaginationCheckpointContext,
    resource_type: str,
    *,
    database_connection: Any | None = None,
) -> None:
    """Reset one exact acquisition family through its append-only candidate cutoff."""
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(monolith_override("db", db)):
        from process.provider_directory_generic_source_storage import (
            reset_generic_source_family,
            resolve_existing_source_candidate,
        )

        if not context.dataset_id:
            return
        if database_connection is not None:
            database_connection = await monolith_override(
                "_require_source_native_connection", _require_source_native_connection
            )(database_connection)
        candidate = await resolve_existing_source_candidate(
            monolith_override("db", db), monolith_module(), context.dataset_id
        )
        if candidate.identity["acquisition_root_run_id"] != context.acquisition_root_run_id:
            raise RuntimeError("provider_directory_endpoint_dataset_cleanup_parent_changed")
        await reset_generic_source_family(monolith_override("db", db), monolith_module(), candidate, resource_type)
        await monolith_override("delete_dataset_resource_proof_shards", delete_dataset_resource_proof_shards)(
            database_connection or monolith_override("db", db),
            monolith_attr("_schema")(),
            context.dataset_id,
            resource_type,
        )


async def _reset_pagination_checkpoint(
    context: PaginationCheckpointContext,
    resource_type: str,
    start_url: str,
    start_url_hash: str,
    *,
    database_connection: Any | None = None,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        dataset_ids=(context.dataset_id,),
        root_run_ids=(context.acquisition_root_run_id,),
    ):
        from process.provider_directory_generic_source_policy import source_transaction

        async with source_transaction(monolith_override("db", db)):
            if context.dataset_id:
                await monolith_override(
                    "_clear_checkpoint_dataset_resource_type", _clear_checkpoint_dataset_resource_type
                )(context, resource_type, database_connection=database_connection)
            async with monolith_attr("_mutable_endpoint_dataset_resource_mutation")(
                [context.dataset_id] if context.dataset_id else [],
                database_connection=database_connection,
            ) as database_executor:
                if context.dataset_id:
                    await monolith_attr("_lock_endpoint_dataset_resource_family")(
                        database_executor,
                        context.dataset_id,
                        resource_type,
                    )
                await database_executor.status(
                    monolith_override("_pagination_checkpoint_reset_sql", _pagination_checkpoint_reset_sql)(),
                    canonical_api_base=context.canonical_api_base,
                    resource_type=resource_type,
                    source_scope_hash=context.source_scope_hash,
                    dataset_id=context.dataset_id,
                    source_ids=json.dumps(context.source_ids),
                    acquisition_root_run_id=context.acquisition_root_run_id,
                    owner_run_id=context.owner_run_id,
                    retry_of_run_id=context.retry_of_run_id,
                    start_url_hash=start_url_hash,
                    next_url=start_url,
                    state=monolith_attr("PAGINATION_CHECKPOINT_ACTIVE"),
                )
                if context.dataset_id:
                    await monolith_override(
                        "delete_dataset_resource_proof_shards", delete_dataset_resource_proof_shards
                    )(
                        database_executor,
                        monolith_attr("_schema")(),
                        context.dataset_id,
                        resource_type,
                    )


def _empty_pagination_checkpoint_restart_sql() -> str:
    return f"""
        UPDATE {monolith_override("_pagination_checkpoint_table_ref", _pagination_checkpoint_table_ref)()}
           SET dataset_id = :dataset_id,
               source_ids = CAST(:source_ids AS jsonb),
               owner_run_id = :owner_run_id,
               retry_of_run_id = :retry_of_run_id,
               start_url_hash = :start_url_hash,
               next_url = :next_url,
               state = :active_state,
               pages_processed = 0,
               rows_processed = 0,
               recent_cursor_hashes = '[]'::jsonb,
               completeness_json = '{{}}'::jsonb,
               created_at = now(),
               updated_at = now(),
               completed_at = NULL
         WHERE canonical_api_base = :canonical_api_base
           AND resource_type = :resource_type
           AND source_scope_hash = :source_scope_hash
           AND acquisition_root_run_id = :acquisition_root_run_id
           AND dataset_id = :dataset_id
           AND source_ids::jsonb = CAST(:source_ids AS jsonb)
           AND owner_run_id = :observed_owner_run_id
           AND start_url_hash = :observed_start_url_hash
           AND next_url IS NOT DISTINCT FROM :observed_next_url
           AND state = :active_state
           AND pages_processed = 0
           AND rows_processed = 0
           AND recent_cursor_hashes::jsonb = CAST(:observed_cursor_hashes AS jsonb)
           AND completeness_json::jsonb = CAST(:observed_completeness AS jsonb);
        """


async def _restart_empty_pagination_checkpoint(
    context: PaginationCheckpointContext,
    resource_type: str,
    start_url: str,
    start_url_hash: str,
    checkpoint: dict[str, Any],
) -> None:
    """Restart an unchanged zero-progress checkpoint and clear it atomically."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        dataset_ids=(context.dataset_id,),
        root_run_ids=(context.acquisition_root_run_id,),
    ):
        observed_checkpoint_params = monolith_override(
            "_pagination_checkpoint_observation_params", _pagination_checkpoint_observation_params
        )(checkpoint)
        async with monolith_override("db", db).acquire() as connection:
            restarted_count = await connection.status(
                monolith_override(
                    "_empty_pagination_checkpoint_restart_sql", _empty_pagination_checkpoint_restart_sql
                )(),
                canonical_api_base=context.canonical_api_base,
                resource_type=resource_type,
                source_scope_hash=context.source_scope_hash,
                dataset_id=context.dataset_id,
                source_ids=json.dumps(context.source_ids),
                acquisition_root_run_id=context.acquisition_root_run_id,
                owner_run_id=context.owner_run_id,
                retry_of_run_id=context.retry_of_run_id,
                start_url_hash=start_url_hash,
                next_url=start_url,
                active_state=monolith_attr("PAGINATION_CHECKPOINT_ACTIVE"),
                **observed_checkpoint_params,
            )
            if monolith_override("_coerce_rowcount", _coerce_rowcount)(restarted_count) != 1:
                raise RuntimeError("provider_directory_pagination_checkpoint_ownership_lost")
            await monolith_override("_clear_checkpoint_dataset_resource_type", _clear_checkpoint_dataset_resource_type)(
                context,
                resource_type,
                database_connection=connection,
            )


def _fresh_pagination_resume_state(start_url: str) -> PaginationResumeState:
    return monolith_override("PaginationResumeState", PaginationResumeState)(
        next_url=start_url,
        pages_processed=0,
        rows_processed=0,
        recent_url_hashes=(),
    )


def _checkpoint_start_url_hash(
    context: PaginationCheckpointContext,
    resource_type: str,
    start_url: str,
    checkpoint: dict[str, Any] | None,
) -> str:
    """Resolve the canonical or legacy start-URL hash for a pagination checkpoint."""
    if context.canonical_api_base == monolith_override("anthem", anthem).API_BASE:
        completeness_json = checkpoint.get("completeness_json") if checkpoint is not None else None
        return monolith_override("anthem", anthem).checkpoint_start_hash(
            resource_type, start_url, checkpoint, monolith_attr("_json_object")(completeness_json)
        )
    if context.canonical_api_base == monolith_override("cigna", cigna).API_BASE:
        return monolith_override("cigna", cigna).checkpoint_start_hash(resource_type, start_url, checkpoint)
    return hashlib.sha256(start_url.encode("utf-8")).hexdigest()


async def _load_or_initialize_pagination_checkpoint(
    context: PaginationCheckpointContext,
    resource_type: str,
    start_url: str,
    *,
    allow_terminal_census_restart: bool = False,
) -> PaginationResumeState:
    """Resume verified lineage and replace only a direct-retry drifted slice."""
    checkpoint_tx = monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)
    fresh_state = monolith_override("_fresh_pagination_resume_state", _fresh_pagination_resume_state)
    reset_checkpoint = monolith_override("_reset_pagination_checkpoint", _reset_pagination_checkpoint)
    async with checkpoint_tx(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        dataset_ids=(context.dataset_id,),
        root_run_ids=(context.acquisition_root_run_id,),
    ):
        checkpoint = await monolith_override("_fetch_pagination_checkpoint", _fetch_pagination_checkpoint)(
            context, resource_type
        )
        start_url_hash = monolith_override("_checkpoint_start_url_hash", _checkpoint_start_url_hash)(
            context, resource_type, start_url, checkpoint
        )
        resume_state = monolith_override("_compatible_pagination_resume_state", _compatible_pagination_resume_state)(
            checkpoint, context, start_url_hash
        )
        if resume_state:
            previous_owner_run_id = monolith_attr("_clean_text")(checkpoint.get("owner_run_id"))
            if previous_owner_run_id and previous_owner_run_id != context.owner_run_id:
                adopt_owner = monolith_override(
                    "_adopt_pagination_checkpoint_owner", _adopt_pagination_checkpoint_owner
                )
                resume_state = await adopt_owner(
                    context, resource_type, previous_owner_run_id, checkpoint, start_url_hash
                )
            return resume_state
        can_restart_terminal = monolith_override(
            "_can_restart_terminal_census_checkpoint", _can_restart_terminal_census_checkpoint
        )
        if allow_terminal_census_restart and can_restart_terminal(checkpoint, context):
            await reset_checkpoint(context, resource_type, start_url, start_url_hash)
            return fresh_state(start_url)
        can_reset_empty = monolith_override(
            "_can_reset_empty_pagination_checkpoint", _can_reset_empty_pagination_checkpoint
        )
        if checkpoint and can_reset_empty(checkpoint, context):
            restart_empty = monolith_override(
                "_restart_empty_pagination_checkpoint", _restart_empty_pagination_checkpoint
            )
            await restart_empty(context, resource_type, start_url, start_url_hash, checkpoint)
            return fresh_state(start_url)
        if checkpoint:
            raise RuntimeError("provider_directory_pagination_checkpoint_lineage_conflict")
        if context.retry_of_run_id and not context.lineage_verified:
            raise RuntimeError("provider_directory_pagination_checkpoint_retry_unverified")
        await reset_checkpoint(context, resource_type, start_url, start_url_hash)
        return fresh_state(start_url)


async def _save_pagination_checkpoint(
    context: PaginationCheckpointContext,
    resource_type: str,
    *,
    next_url: str | None,
    pages_processed: int,
    rows_processed: int,
    recent_url_hashes: list[str],
    completeness: dict[str, Any] | None = None,
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        dataset_ids=(context.dataset_id,),
        root_run_ids=(context.acquisition_root_run_id,),
    ):
        bounded_hashes = recent_url_hashes[-monolith_attr("PAGINATION_CHECKPOINT_RECENT_URL_LIMIT") :]
        is_complete = next_url is None
        updated = await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryPaginationCheckpoint", ProviderDirectoryPaginationCheckpoint).__tablename__)}
               SET next_url = :next_url,
                   state = :state,
                   pages_processed = :pages_processed,
                   rows_processed = :rows_processed,
                   recent_cursor_hashes = CAST(:recent_cursor_hashes AS jsonb),
                   completeness_json = CASE
                       WHEN :has_completeness
                       THEN CAST(:completeness AS jsonb)
                       ELSE completeness_json
                   END,
                   updated_at = now(),
                   completed_at = CASE WHEN :is_complete THEN now() ELSE NULL END
             WHERE canonical_api_base = :canonical_api_base
               AND resource_type = :resource_type
               AND source_scope_hash = :source_scope_hash
               AND acquisition_root_run_id = :acquisition_root_run_id
               AND owner_run_id = :owner_run_id;
            """,
            next_url=next_url,
            state=(
                monolith_attr("PAGINATION_CHECKPOINT_COMPLETE")
                if is_complete
                else monolith_attr("PAGINATION_CHECKPOINT_ACTIVE")
            ),
            pages_processed=pages_processed,
            rows_processed=rows_processed,
            recent_cursor_hashes=json.dumps(bounded_hashes),
            has_completeness=completeness is not None,
            completeness=json.dumps(completeness or {}, sort_keys=True),
            is_complete=is_complete,
            canonical_api_base=context.canonical_api_base,
            resource_type=resource_type,
            source_scope_hash=context.source_scope_hash,
            acquisition_root_run_id=context.acquisition_root_run_id,
            owner_run_id=context.owner_run_id,
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated) <= 0:
            raise RuntimeError("provider_directory_pagination_checkpoint_ownership_lost")


async def _save_pagination_checkpoint_completeness(
    context: PaginationCheckpointContext,
    resource_type: str,
    completeness: dict[str, Any],
) -> None:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        dataset_ids=(context.dataset_id,),
        root_run_ids=(context.acquisition_root_run_id,),
    ):
        updated = await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_override("_pagination_checkpoint_table_ref", _pagination_checkpoint_table_ref)()}
               SET completeness_json = CAST(:completeness AS jsonb),
                   updated_at = now()
             WHERE canonical_api_base = :canonical_api_base
               AND resource_type = :resource_type
               AND source_scope_hash = :source_scope_hash
               AND acquisition_root_run_id = :acquisition_root_run_id
               AND owner_run_id = :owner_run_id;
            """,
            completeness=json.dumps(completeness, sort_keys=True),
            canonical_api_base=context.canonical_api_base,
            resource_type=resource_type,
            source_scope_hash=context.source_scope_hash,
            acquisition_root_run_id=context.acquisition_root_run_id,
            owner_run_id=context.owner_run_id,
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated) <= 0:
            raise RuntimeError("provider_directory_pagination_checkpoint_ownership_lost")


async def _clear_pagination_checkpoints(
    context: PaginationCheckpointContext,
    resource_types: list[str],
) -> int:
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        dataset_ids=(context.dataset_id,),
        root_run_ids=(context.acquisition_root_run_id,),
    ):
        if not resource_types:
            return 0
        deleted = await monolith_override("db", db).status(
            f"""
            DELETE FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryPaginationCheckpoint", ProviderDirectoryPaginationCheckpoint).__tablename__)}
             WHERE canonical_api_base = :canonical_api_base
               AND source_scope_hash = :source_scope_hash
               AND acquisition_root_run_id = :acquisition_root_run_id
               AND owner_run_id = :owner_run_id
               AND resource_type = ANY(CAST(:resource_types AS varchar[]));
            """,
            canonical_api_base=context.canonical_api_base,
            source_scope_hash=context.source_scope_hash,
            acquisition_root_run_id=context.acquisition_root_run_id,
            owner_run_id=context.owner_run_id,
            resource_types=resource_types,
        )
        return monolith_override("_coerce_rowcount", _coerce_rowcount)(deleted)


def _last_updated_partition_terminal_failure_details(
    diagnostics_by_resource: dict[str, dict[str, Any]],
    incomplete_resource_types: list[str],
) -> str | None:
    terminal_resource_types = [
        resource_type
        for resource_type in incomplete_resource_types
        if diagnostics_by_resource[resource_type].get("fetch_mode")
        == monolith_attr("LAST_UPDATED_PARTITION_FETCH_MODE")
        and str(diagnostics_by_resource[resource_type].get("error") or "").startswith(
            monolith_attr("LAST_UPDATED_PARTITION_BLOCKED_ERROR")
        )
    ]
    if not terminal_resource_types:
        return None
    return ",".join(
        f"{resource_type}={diagnostics_by_resource[resource_type].get('error')}"
        for resource_type in terminal_resource_types
    )


def _caresource_terminal_failure_details(
    diagnostics_by_resource: dict[str, dict[str, Any]],
    incomplete_resource_types: list[str],
) -> str | None:
    terminal_resource_types = [
        resource_type
        for resource_type in incomplete_resource_types
        if diagnostics_by_resource[resource_type].get("fetch_mode")
        == monolith_attr("CARESOURCE_OPAQUE_CURSOR_FETCH_MODE")
        and str(diagnostics_by_resource[resource_type].get("error") or "").startswith(
            monolith_attr("CARESOURCE_OPAQUE_CURSOR_BLOCKED_ERROR")
        )
    ]
    if not terminal_resource_types:
        return None
    return ",".join(
        f"{resource_type}={diagnostics_by_resource[resource_type].get('error')}"
        for resource_type in terminal_resource_types
    )


def _current_version_census_terminal_failure_details(
    diagnostics_by_resource: dict[str, dict[str, Any]],
    incomplete_resource_types: list[str],
) -> str | None:
    terminal_resource_types = [
        resource_type
        for resource_type in incomplete_resource_types
        if diagnostics_by_resource[resource_type].get("fetch_mode")
        in {
            monolith_override("CURRENT_VERSION_CENSUS_FETCH_MODE", CURRENT_VERSION_CENSUS_FETCH_MODE),
            monolith_override("SERVER_ISSUED_SUBSET_FETCH_MODE", SERVER_ISSUED_SUBSET_FETCH_MODE),
        }
        and str(diagnostics_by_resource[resource_type].get("error") or "").startswith(
            monolith_override("CURRENT_VERSION_CENSUS_BLOCKED_ERROR", CURRENT_VERSION_CENSUS_BLOCKED_ERROR)
        )
    ]
    if not terminal_resource_types:
        return None
    return ",".join(
        f"{resource_type}={diagnostics_by_resource[resource_type].get('error')}"
        for resource_type in terminal_resource_types
    )


def _pagination_terminal_failure_details(
    diagnostics_by_resource: dict[str, dict[str, Any]], incomplete_resource_types: list[str]
) -> str | None:
    """Return the first terminal completeness failure across census modes."""
    return monolith_override("fhir_response", fhir_response).pagination_terminal_failure_details(
        monolith_module(), diagnostics_by_resource, incomplete_resource_types
    )


def _handle_incomplete_source_pagination(
    source_record: dict[str, Any],
    diagnostics_by_resource: dict[str, dict[str, Any]],
    incomplete_resource_types: list[str],
    resume_required_entries: set[str] | None,
    require_complete_resources: bool,
) -> None:
    """Fail or record resumability for incomplete source pagination."""

    terminal_failure_details = monolith_override(
        "_pagination_terminal_failure_details", _pagination_terminal_failure_details
    )(
        diagnostics_by_resource,
        incomplete_resource_types,
    )
    if terminal_failure_details:
        raise monolith_override(
            "ProviderDirectoryPaginationTerminalFailure", ProviderDirectoryPaginationTerminalFailure
        )(
            terminal_failure_details,
            diagnostics_by_resource,
        )
    graph_failures = [
        resource_type
        for resource_type in incomplete_resource_types
        if diagnostics_by_resource[resource_type].get("fetch_mode") == monolith_attr("UHC_PLAN_GRAPH_FETCH_MODE")
    ]
    if graph_failures:
        failure_details = ",".join(
            f"{resource_type}={diagnostics_by_resource[resource_type].get('error') or 'incomplete'}"
            for resource_type in graph_failures
        )
        raise RuntimeError(f"{monolith_attr('UHC_PLAN_GRAPH_INCOMPLETE_ERROR')}:{failure_details}")
    context = source_record.get("_pagination_checkpoint_context")
    if (
        isinstance(context, monolith_override("PaginationCheckpointContext", PaginationCheckpointContext))
        and resume_required_entries is not None
    ):
        resume_required_entries.update(
            f"{source_record['source_id']}:{resource_type}" for resource_type in incomplete_resource_types
        )
        return
    if require_complete_resources:
        source_id = monolith_attr("_clean_text")(source_record.get("source_id")) or "unknown-source"
        failure_details = ",".join(
            f"{resource_type}={diagnostics_by_resource[resource_type].get('error') or 'incomplete'}"
            for resource_type in incomplete_resource_types
        )
        raise RuntimeError(f"{monolith_attr('RESOURCE_FETCH_INCOMPLETE_ERROR')}:{source_id}:{failure_details}")


async def _finalize_source_pagination_checkpoints(
    source_record: dict[str, Any],
    diagnostics_by_resource: dict[str, dict[str, Any]],
    resume_required_entries: set[str] | None,
    *,
    require_complete_resources: bool = False,
    retain_complete_checkpoint: bool = False,
) -> None:
    """Classify pagination and clear proof only when its dataset is durable."""
    incomplete_resource_types = [
        resource_type
        for resource_type, diagnostic in diagnostics_by_resource.items()
        if not monolith_override(
            "_is_resource_diagnostic_acquisition_complete", _is_resource_diagnostic_acquisition_complete
        )(diagnostic)
        or diagnostic.get("error")
        or diagnostic.get("bounded")
    ]
    if incomplete_resource_types:
        monolith_override("_handle_incomplete_source_pagination", _handle_incomplete_source_pagination)(
            source_record,
            diagnostics_by_resource,
            incomplete_resource_types,
            resume_required_entries,
            require_complete_resources,
        )
        return
    context = source_record.get("_pagination_checkpoint_context")
    if not isinstance(context, monolith_override("PaginationCheckpointContext", PaginationCheckpointContext)):
        return
    if retain_complete_checkpoint:
        return
    await monolith_override("_clear_pagination_checkpoints", _clear_pagination_checkpoints)(
        context,
        list(diagnostics_by_resource),
    )


def _is_resource_diagnostic_acquisition_complete(diagnostic: dict[str, Any]) -> bool:
    """Apply the shared traversal and recovery completeness rules."""
    return monolith_override("fhir_response", fhir_response).is_resource_diagnostic_acquisition_complete(
        monolith_module(), diagnostic
    )


async def _reset_unexpected_empty_pagination_checkpoint(
    source_record: dict[str, Any],
    resource_type: str,
    page_count: int,
    fetch_result: ResourceFetchResult,
) -> None:
    checkpoint_context = source_record.get("_pagination_checkpoint_context")
    if not isinstance(
        checkpoint_context, monolith_override("PaginationCheckpointContext", PaginationCheckpointContext)
    ) or fetch_result.error not in {
        monolith_attr("CIGNA_UNEXPECTED_EMPTY_RESOURCE_ERROR"),
        monolith_attr("EXPECTED_NONEMPTY_RESOURCE_ERROR"),
    }:
        return
    resource_start_urls = monolith_attr("_partitioned_resource_start_urls")(
        source_record,
        resource_type,
        page_count=page_count,
    )
    if len(resource_start_urls) != 1:
        return
    await monolith_override("_save_pagination_checkpoint", _save_pagination_checkpoint)(
        checkpoint_context,
        resource_type,
        next_url=resource_start_urls[0],
        pages_processed=0,
        rows_processed=0,
        recent_url_hashes=[],
    )


def _compatibility_storage_source_id(source_ids: list[str]) -> str:
    cleaned_source_ids = sorted(monolith_override("_clean_source_id_list", _clean_source_id_list)(source_ids))
    if not cleaned_source_ids:
        raise ValueError("resource import group has no compatibility source identity")
    return cleaned_source_ids[0]


def _rows_for_compatibility_source(
    resource_rows: list[dict[str, Any]],
    source_id: str,
) -> list[dict[str, Any]]:
    if all(resource_row.get("source_id") == source_id for resource_row in resource_rows):
        return resource_rows
    return [{**resource_row, "source_id": source_id} for resource_row in resource_rows]
