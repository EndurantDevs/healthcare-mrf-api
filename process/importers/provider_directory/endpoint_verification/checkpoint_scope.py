# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pagination checkpoint mode, scope identity, connection/worker guards, and candidate dataset lookup."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
from collections.abc import AsyncGenerator
from typing import Any

from db.models import ProviderDirectoryEndpointDataset, ProviderDirectoryPaginationCheckpoint, db
from process import provider_directory_bcbs_minnesota as bcbs_minnesota
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process import provider_directory_source_selection as source_selection
from process import provider_directory_uhc_scan as uhc_scan
from process.importers.provider_directory.acquisition import _pagination_url_identity
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.endpoint_verification.source_grouping import _resource_import_group_key
from process.importers.provider_directory.pagination import (
    LAST_UPDATED_PARTITION_STRATEGY_VERSION,
    _pagination_checkpoint_guard_key,
    _PaginationCheckpointGuardDatabase,
    _PaginationCheckpointGuardLease,
)
from process.importers.provider_directory.publication import _identity_hash
from process.provider_directory_fetch_types import PaginationCheckpointContext
from process.provider_directory_fhir_census_binding import current_version_census_contract

__all__ = (
    "_checkpoint_candidate_dataset_id",
    "_checkpoint_candidate_dataset_sql",
    "_discard_pagination_guard_connection",
    "_endpoint_dataset_candidate_id",
    "_is_pagination_checkpoint_mode_enabled",
    "_json_text_list",
    "_open_pagination_checkpoint_guard_connection",
    "_pagination_checkpoint_connection_guard",
    "_pagination_checkpoint_context",
    "_pagination_checkpoint_root_run_id",
    "_pagination_checkpoint_row_mapping",
    "_pagination_checkpoint_scope_identity",
    "_pagination_checkpoint_strategy_version",
    "_pagination_checkpoint_worker_guard",
    "_pagination_url_hash",
    "_validate_current_version_census_lineage",
)


def _is_pagination_checkpoint_mode_enabled(
    *,
    run_id: str | None,
    full_refresh: bool,
    resource_limit: int,
    page_limit: int,
    stream_batch_size: int,
    stale_cleanup: bool,
    publish_artifacts: bool,
) -> bool:
    return bool(
        run_id
        and full_refresh
        and resource_limit <= 0
        and page_limit <= 0
        and stream_batch_size > 0
        and not stale_cleanup
        and not publish_artifacts
    )


def _pagination_checkpoint_root_run_id(
    run_id: str,
    retry_of_run_id: str | None,
    pagination_root_run_id: str | None,
) -> str:
    """Validate and return the immutable checkpoint acquisition root."""
    if retry_of_run_id:
        if not pagination_root_run_id:
            raise ValueError("provider_directory_pagination_retry_root_missing")
        return pagination_root_run_id
    if pagination_root_run_id and pagination_root_run_id != run_id:
        raise ValueError("provider_directory_pagination_fresh_root_mismatch")
    return run_id


def _validate_current_version_census_lineage(
    run_id: str | None,
    retry_of_run_id: str | None,
    pagination_root_run_id: str | None,
) -> None:
    """Reject ambiguous reviewed traversal lineage before database access."""

    if run_id is None:
        raise ValueError("provider_directory_current_version_census_run_id_required")
    if retry_of_run_id is None:
        monolith_override("_pagination_checkpoint_root_run_id", _pagination_checkpoint_root_run_id)(
            run_id,
            None,
            pagination_root_run_id,
        )
        return
    if retry_of_run_id == run_id or pagination_root_run_id is None or pagination_root_run_id == run_id:
        raise ValueError("provider_directory_current_version_census_retry_lineage_invalid")
    monolith_override("_pagination_checkpoint_root_run_id", _pagination_checkpoint_root_run_id)(
        run_id,
        retry_of_run_id,
        pagination_root_run_id,
    )


def _pagination_checkpoint_strategy_version(
    canonical_api_base: str | None,
    last_updated_partition_config: dict[str, Any],
    *,
    is_opaque_cursor_census: bool = False,
) -> str:
    """Select the checkpoint compatibility contract for one endpoint."""
    if canonical_api_base == monolith_override("bcbs_minnesota", bcbs_minnesota).API_BASE:
        return monolith_override("bcbs_minnesota", bcbs_minnesota).STRATEGY_VERSION
    if canonical_api_base == monolith_attr("CARESOURCE_PROVIDER_DIRECTORY_BASE") or is_opaque_cursor_census:
        return monolith_attr("CARESOURCE_OPAQUE_CURSOR_STRATEGY_VERSION")
    if last_updated_partition_config:
        return monolith_override("LAST_UPDATED_PARTITION_STRATEGY_VERSION", LAST_UPDATED_PARTITION_STRATEGY_VERSION)
    if canonical_api_base == monolith_attr("UHC_PROVIDER_DIRECTORY_BASE"):
        return monolith_attr("UHC_PLAN_GRAPH_STRATEGY_VERSION")
    if synthetic_strategy := monolith_override("source_selection", source_selection).synthetic_checkpoint_strategy(
        monolith_module(), canonical_api_base
    ):
        return synthetic_strategy
    return monolith_attr("PAGINATION_CHECKPOINT_STRATEGY_VERSION")


def _pagination_checkpoint_scope_identity(
    source_record: dict[str, Any], source_ids: list[str], *, include_location_zip_plan: bool = True
) -> tuple[str, str] | None:
    """Return the endpoint strategy/source identity shared by root retries."""
    canonical_api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    last_updated_partition_config = monolith_attr("_last_updated_partition_resource_configs")(source_record)
    census_contract = monolith_override("current_version_census_contract", current_version_census_contract)(
        source_record
    )
    is_opaque_cursor_census = (
        monolith_attr("_source_metadata")(source_record).get("provider_directory_opaque_cursor_census") is True
    )
    supports_checkpoint = (
        canonical_api_base in monolith_attr("PAGINATION_CHECKPOINT_API_BASES")
        or monolith_attr("_is_amerihealth_caritas_provider_api_base")(canonical_api_base)
        or bool(last_updated_partition_config)
        or census_contract is not None
        or is_opaque_cursor_census
        or isinstance(monolith_attr("_source_metadata")(source_record).get("provider_directory_network_snapshot"), dict)
        or monolith_override("source_selection", source_selection).search_directory_adapter(source_record)
    )
    if not (source_ids and supports_checkpoint and canonical_api_base):
        return None
    strategy_version = (
        census_contract.strategy_version
        if census_contract is not None
        else monolith_override("_pagination_checkpoint_strategy_version", _pagination_checkpoint_strategy_version)(
            canonical_api_base, last_updated_partition_config, is_opaque_cursor_census=is_opaque_cursor_census
        )
    )
    scope_payload_dict = {
        "strategy_version": strategy_version,
        "source_ids": sorted(set(source_ids)),
        "resource_group": monolith_override("_resource_import_group_key", _resource_import_group_key)(source_record),
    }
    if (
        include_location_zip_plan
        and canonical_api_base == monolith_attr("UHC_PROVIDER_DIRECTORY_BASE")
        and (
            zip_plan := monolith_override("uhc_scan", uhc_scan).location_plan_identity(monolith_module(), source_record)
        )
    ):
        scope_payload_dict["location_zip_plan"] = zip_plan
    if monolith_attr("_source_metadata")(source_record).get("provider_directory_network_snapshot") is not None:
        scope_payload_dict["network_snapshot"] = monolith_attr("_source_metadata")(source_record)[
            "provider_directory_network_snapshot"
        ]
    if monolith_attr("_source_metadata")(source_record).get("provider_directory_pagination_same_collection") is True:
        scope_payload_dict["pagination_same_collection"] = True
    if last_updated_partition_config:
        scope_payload_dict["last_updated_partition_config"] = last_updated_partition_config
    if census_contract is not None:
        scope_payload_dict["current_version_census_identity"] = census_contract.identity()
    scope_payload = monolith_override("json", json).dumps(
        scope_payload_dict, sort_keys=True, separators=(",", ":"), default=str
    )
    return canonical_api_base, monolith_override("hashlib", hashlib).sha256(scope_payload.encode("utf-8")).hexdigest()


def _pagination_checkpoint_context(
    source_record: dict[str, Any],
    source_ids: list[str],
    *,
    run_id: str | None,
    retry_of_run_id: str | None,
    pagination_root_run_id: str | None = None,
    restart_expired_current_census_slice: bool = True,
    allow_retained_pagination_reset: bool = True,
) -> PaginationCheckpointContext | None:
    """Build the durable acquisition identity for one checkpointed source group."""
    scope_identity = monolith_override("_pagination_checkpoint_scope_identity", _pagination_checkpoint_scope_identity)(
        source_record, source_ids
    )
    if not run_id or scope_identity is None:
        return None
    acquisition_root_run_id = monolith_override(
        "_pagination_checkpoint_root_run_id", _pagination_checkpoint_root_run_id
    )(
        run_id,
        retry_of_run_id,
        pagination_root_run_id,
    )
    canonical_api_base, source_scope_hash = scope_identity
    return monolith_override("PaginationCheckpointContext", PaginationCheckpointContext)(
        canonical_api_base=canonical_api_base,
        source_scope_hash=source_scope_hash,
        source_ids=tuple(sorted(set(source_ids))),
        owner_run_id=run_id,
        retry_of_run_id=retry_of_run_id,
        acquisition_root_run_id=acquisition_root_run_id,
        restart_expired_current_census_slice=restart_expired_current_census_slice,
        allow_retained_pagination_reset=allow_retained_pagination_reset,
    )


async def _open_pagination_checkpoint_guard_connection() -> Any:
    if monolith_override("db", db).engine is None:
        await monolith_override("db", db).connect()
    assert monolith_override("db", db).engine is not None
    return await monolith_override("db", db).engine.connect()


async def _discard_pagination_guard_connection(guard_connection: Any) -> None:
    """Invalidate one uncertain guard backend before returning it to the pool."""

    with monolith_override("contextlib", contextlib).suppress(BaseException):
        await guard_connection.invalidate()
    with monolith_override("contextlib", contextlib).suppress(BaseException):
        await guard_connection.close()


@contextlib.asynccontextmanager
async def _pagination_checkpoint_worker_guard(
    context: PaginationCheckpointContext | None,
) -> AsyncGenerator[_PaginationCheckpointGuardLease | None]:
    """Serialize all writes and checkpoint changes for one FHIR endpoint."""
    if context is None:
        yield None
        return
    from process.provider_directory_generic_source_policy import is_source_storage_required, source_checkpoint_guard

    if is_source_storage_required():
        async with source_checkpoint_guard(monolith_override("db", db)) as (connection, transaction):
            async with monolith_override(
                "_pagination_checkpoint_connection_guard", _pagination_checkpoint_connection_guard
            )(context, connection, transaction) as lease:
                yield lease
        return
    connection = await monolith_override(
        "_open_pagination_checkpoint_guard_connection", _open_pagination_checkpoint_guard_connection
    )()
    async with monolith_override("_pagination_checkpoint_connection_guard", _pagination_checkpoint_connection_guard)(
        context, connection
    ) as lease:
        yield lease


@contextlib.asynccontextmanager
async def _pagination_checkpoint_connection_guard(context, guard_connection, transaction=None):
    """Retain one session lock while its bounded store transactions commit."""
    lock_key = monolith_override("_pagination_checkpoint_guard_key", _pagination_checkpoint_guard_key)(context)
    guard_database = monolith_override("_PaginationCheckpointGuardDatabase", _PaginationCheckpointGuardDatabase)(
        monolith_override("db", db),
        guard_connection,
        None,
    )
    try:
        await guard_database.scalar(
            "SELECT pg_advisory_lock(hashtextextended(:lock_key, 0));",
            lock_key=lock_key,
        )
        await guard_connection.commit()
    except monolith_override("asyncio", asyncio).CancelledError:
        await monolith_override("_discard_pagination_guard_connection", _discard_pagination_guard_connection)(
            guard_connection
        )
        raise
    except Exception as exc:
        await monolith_override("_discard_pagination_guard_connection", _discard_pagination_guard_connection)(
            guard_connection
        )
        raise RuntimeError("provider_directory_pagination_checkpoint_guard_unavailable") from exc
    guard_lease = monolith_override("_PaginationCheckpointGuardLease", _PaginationCheckpointGuardLease)(
        context=context,
        database=monolith_override("db", db) if transaction is not None else guard_database,
        transaction=transaction,
    )
    try:
        yield guard_lease
    finally:
        try:
            await guard_database.scalar("SELECT pg_advisory_unlock(hashtextextended(:lock_key, 0));", lock_key=lock_key)
            await guard_connection.commit()
        except monolith_override("asyncio", asyncio).CancelledError:
            await monolith_override("_discard_pagination_guard_connection", _discard_pagination_guard_connection)(
                guard_connection
            )
            raise
        except Exception:
            await monolith_override("_discard_pagination_guard_connection", _discard_pagination_guard_connection)(
                guard_connection
            )
        else:
            if transaction is None:
                try:
                    await guard_connection.close()
                except monolith_override("asyncio", asyncio).CancelledError:
                    await monolith_override(
                        "_discard_pagination_guard_connection", _discard_pagination_guard_connection
                    )(guard_connection)
                    raise
                except Exception:
                    await monolith_override(
                        "_discard_pagination_guard_connection", _discard_pagination_guard_connection
                    )(guard_connection)
        finally:
            guard_lease.is_held = False


def _pagination_url_hash(url: str) -> str:
    identity = monolith_override("_pagination_url_identity", _pagination_url_identity)(url)
    return monolith_override("hashlib", hashlib).sha256(identity.encode("utf-8")).hexdigest()


def _json_text_list(value: Any) -> list[str]:
    if isinstance(value, str):
        try:
            value = monolith_override("json", json).loads(value)
        except monolith_override("json", json).JSONDecodeError:
            return []
    if not isinstance(value, list):
        return []
    return [text for item in value if (text := monolith_attr("_clean_text")(item))]


def _pagination_checkpoint_row_mapping(row: Any) -> dict[str, Any]:
    if row is None:
        return {}
    if hasattr(row, "_mapping"):
        return dict(row._mapping)
    return dict(row)


def _endpoint_dataset_candidate_id(
    endpoint_id: str,
    selected_resources: tuple[str, ...],
    owner_key: str,
) -> str:
    identity_payload_map = {
        "endpoint_id": endpoint_id,
        "owner_key": owner_key,
        "selected_resources": selected_resources,
    }
    return f"pdds_{monolith_override('_identity_hash', _identity_hash)(identity_payload_map)}"


def _checkpoint_candidate_dataset_sql() -> str:
    """Return the root-fenced checkpoint candidate lookup."""
    return f"""
        WITH checkpoint AS (
            SELECT dataset_id, owner_run_id, updated_at
              FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryPaginationCheckpoint", ProviderDirectoryPaginationCheckpoint).__tablename__)}
             WHERE canonical_api_base = :canonical_api_base
               AND source_scope_hash = :source_scope_hash
               AND acquisition_root_run_id = :acquisition_root_run_id
               AND (
                    owner_run_id = :expected_owner_run_id
                    OR CAST(:allow_ancestor_owner AS boolean)
                   )
            UNION ALL
            SELECT dataset_id, owner_run_id, updated_at
              FROM {monolith_attr("_bulk_acquisition_checkpoint_table_ref")()}
             WHERE canonical_api_base = :canonical_api_base
               AND source_scope_hash = :source_scope_hash
               AND acquisition_root_run_id = :acquisition_root_run_id
               AND (
                    owner_run_id = :expected_owner_run_id
                    OR CAST(:allow_ancestor_owner AS boolean)
                   )
        )
        SELECT checkpoint.dataset_id
          FROM checkpoint
          JOIN {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__)} AS dataset
            ON dataset.dataset_id = checkpoint.dataset_id
         WHERE dataset.endpoint_id = :endpoint_id
           AND dataset.is_current = false
           AND dataset.acquisition_root_run_id = :acquisition_root_run_id
           AND dataset.status = ANY(CAST(:resumable_statuses AS varchar[]))
           AND COALESCE(
                dataset.publication_metadata_json::jsonb -> 'selected_resources',
                '[]'::jsonb
               ) = CAST(:selected_resources AS jsonb)
         ORDER BY (checkpoint.owner_run_id = :expected_owner_run_id) DESC,
                  checkpoint.updated_at DESC
         LIMIT 1;
        """


async def _checkpoint_candidate_dataset_id(
    context: PaginationCheckpointContext | None,
    endpoint_id: str,
    selected_resources: tuple[str, ...],
) -> str | None:
    """Resolve the resumable dataset proven by this root and source scope."""
    if context is None or not context.acquisition_root_run_id:
        return None
    expected_owner_run_id = context.retry_of_run_id or context.owner_run_id
    async with monolith_override("profile_scope_copy", profile_scope_copy).source_read_transaction(monolith_module()):
        checkpoint_row = await monolith_override("db", db).first(
            monolith_override("_checkpoint_candidate_dataset_sql", _checkpoint_candidate_dataset_sql)(),
            canonical_api_base=context.canonical_api_base,
            source_scope_hash=context.source_scope_hash,
            acquisition_root_run_id=context.acquisition_root_run_id,
            expected_owner_run_id=expected_owner_run_id,
            allow_ancestor_owner=context.retry_of_run_id is not None,
            endpoint_id=endpoint_id,
            resumable_statuses=[
                monolith_attr("ENDPOINT_DATASET_ACQUIRING"),
                monolith_attr("ENDPOINT_DATASET_INCOMPLETE"),
                monolith_attr("ENDPOINT_DATASET_FAILED"),
                monolith_attr("ENDPOINT_DATASET_VALIDATED"),
            ],
            selected_resources=monolith_override("json", json).dumps(selected_resources),
        )
    return monolith_attr("_clean_text")(
        monolith_override("_pagination_checkpoint_row_mapping", _pagination_checkpoint_row_mapping)(checkpoint_row).get(
            "dataset_id"
        )
    )
