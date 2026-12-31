# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Endpoint dataset semantic payload validation, deferred/compatible writes, and stale row cleanup."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, cast

from db.models import (
    ProviderDirectoryLocation,
    ProviderDirectoryOrganization,
    ProviderDirectoryPractitioner,
    ProviderDirectorySourceResource,
    db,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.options import ProviderDirectoryResourceWriteOptions
from process.importers.provider_directory.pagination import (
    DEFAULT_RESOURCES,
    EndpointDatasetWriteScope,
    _validated_semantic_projection_as_of,
)
from process.provider_directory_organization_hash import (
    canonical_organization_payload,
    merge_organization_semantic_payloads,
)
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY
from process.provider_directory_resource_hash import (
    RESOURCE_HASH_CONTRACTS,
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT,
    is_semantic_resource_hash_contract,
    merge_practitioner_semantic_payloads,
    resource_payload_sha256_for_contract,
)
from process.provider_directory_role_merge import merge_semantic_resource_payloads

__all__ = (
    "_EndpointDatasetBatchIdentity",
    "_ResourceWriteIdentity",
    "_accumulated_endpoint_dataset_rows",
    "_assert_practitioner_semantic_projection_as_of",
    "_delete_stale_resource_rows",
    "_delete_stale_rows_with_seen_table",
    "_endpoint_dataset_batch_identity",
    "_endpoint_dataset_parent_metadata",
    "_endpoint_dataset_parent_proof_resource_scope",
    "_endpoint_dataset_parent_selected_resources",
    "_endpoint_dataset_write_scope",
    "_incoming_semantic_dataset_rows_by_id",
    "_lock_endpoint_dataset_resource_family",
    "_merged_semantic_dataset_payload",
    "_persist_compatible_resource_rows",
    "_persist_endpoint_dataset_rows",
    "_prepared_resource_write_rows",
    "_resolved_resource_write_identity",
    "_resource_rows_with_location_contacts",
    "_upsert_deferred_resource_rows",
    "_upsert_resource_rows",
    "_validated_endpoint_dataset_resource_scope",
    "_validated_semantic_dataset_payload",
)


def _resource_rows_with_location_contacts(
    model: type,
    resource_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Populate retained Location contact fields before either write mode."""

    if model is monolith_override("ProviderDirectoryLocation", ProviderDirectoryLocation) and monolith_attr(
        "_has_missing_location_contact_fields"
    )(resource_rows):
        return monolith_attr("_attach_location_contact_fields")(resource_rows)
    return resource_rows


def _assert_practitioner_semantic_projection_as_of(
    model: type,
    resource_rows: list[dict[str, Any]],
    resource_hash_contract: str,
    semantic_projection_as_of: str | None,
) -> None:
    """Fence every v3 derived profile value to the immutable root date."""

    if model is not monolith_override(
        "ProviderDirectoryPractitioner", ProviderDirectoryPractitioner
    ) or not monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        resource_hash_contract
    ):
        return
    expected_as_of = monolith_override("_validated_semantic_projection_as_of", _validated_semantic_projection_as_of)(
        semantic_projection_as_of
    )
    for resource_row_by_field in resource_rows:
        age_projection = (
            resource_row_by_field.get("age_years"),
            resource_row_by_field.get("age_as_of"),
        )
        practice_projection = (
            resource_row_by_field.get("years_of_practice"),
            resource_row_by_field.get("years_of_practice_as_of"),
            resource_row_by_field.get("years_of_practice_basis"),
            resource_row_by_field.get("years_of_practice_start_date"),
        )
        if any(projection_value is None for projection_value in age_projection) and any(
            projection_value is not None for projection_value in age_projection
        ):
            raise ValueError("provider_directory_semantic_age_projection_incomplete")
        if any(projection_value is None for projection_value in practice_projection) and any(
            projection_value is not None for projection_value in practice_projection
        ):
            raise ValueError("provider_directory_semantic_practice_projection_incomplete")
        for observed_as_of in (
            age_projection[1],
            practice_projection[1],
        ):
            if observed_as_of is not None and observed_as_of != expected_as_of:
                raise ValueError("provider_directory_semantic_projection_as_of_mismatch")


async def _persist_endpoint_dataset_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    dataset_id: str | None,
    *,
    resource_hash_contract: str,
    semantic_projection_as_of: str | None,
) -> list[dict[str, Any]]:
    """Prepare purely, then append observations and page proof within the original publisher transaction."""
    from process.provider_directory_generic_source_completion import persist_ordered_endpoint_dataset_rows

    return await persist_ordered_endpoint_dataset_rows(
        monolith_module(),
        model,
        resource_rows,
        dataset_id,
        resource_hash_contract=resource_hash_contract,
        semantic_projection_as_of=semantic_projection_as_of,
    )


def _validated_endpoint_dataset_resource_scope(
    raw_scope: Any,
) -> tuple[str, ...]:
    """Return one canonical list of supported resource families."""

    if (
        type(raw_scope) is not list
        or not raw_scope
        or not all(
            isinstance(resource_type, str)
            and resource_type == resource_type.strip()
            and resource_type in monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
            for resource_type in raw_scope
        )
        or len(set(raw_scope)) != len(raw_scope)
        or raw_scope != sorted(cast(list[str], raw_scope))
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return tuple(raw_scope)


def _endpoint_dataset_parent_metadata(
    parent_by_field: Mapping[str, Any],
) -> Mapping[str, Any]:
    """Decode one parent metadata object without normalizing its identity."""

    metadata = parent_by_field.get("publication_metadata_json")
    if isinstance(metadata, str):
        try:
            metadata = monolith_override("json", json).loads(metadata)
        except monolith_override("json", json).JSONDecodeError as error:
            raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid") from error
    if not isinstance(metadata, monolith_override("Mapping", Mapping)):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return metadata


def _endpoint_dataset_parent_selected_resources(
    parent_by_field: Mapping[str, Any],
) -> tuple[str, ...]:
    """Return the crawl-root scope committed by one parent."""

    metadata = monolith_override("_endpoint_dataset_parent_metadata", _endpoint_dataset_parent_metadata)(
        parent_by_field
    )
    return monolith_override("_validated_endpoint_dataset_resource_scope", _validated_endpoint_dataset_resource_scope)(
        metadata.get("selected_resources")
    )


def _endpoint_dataset_parent_proof_resource_scope(
    parent_by_field: Mapping[str, Any],
    resource_hash_contract: str,
) -> tuple[str, ...] | None:
    """Return the exact v3 proof closure while preserving old contracts."""

    if not monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        resource_hash_contract
    ):
        raw_metadata = parent_by_field.get("publication_metadata_json")
        if raw_metadata is None:
            return None
        metadata = monolith_override("_endpoint_dataset_parent_metadata", _endpoint_dataset_parent_metadata)(
            parent_by_field
        )
        if (
            monolith_override(
                "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY",
                PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
            )
            in metadata
        ):
            raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
        return None
    metadata = monolith_override("_endpoint_dataset_parent_metadata", _endpoint_dataset_parent_metadata)(
        parent_by_field
    )
    selected_resources = monolith_override(
        "_endpoint_dataset_parent_selected_resources", _endpoint_dataset_parent_selected_resources
    )(parent_by_field)
    proof_resource_scope = monolith_override(
        "_validated_endpoint_dataset_resource_scope", _validated_endpoint_dataset_resource_scope
    )(
        metadata.get(
            monolith_override(
                "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY",
                PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
            )
        )
    )
    if not set(selected_resources).issubset(proof_resource_scope):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return proof_resource_scope


async def _lock_endpoint_dataset_resource_family(database_executor: Any, dataset_id: str, resource_type: str) -> None:
    """Require the publisher; the immutable header/candidate lifecycle fences writes."""
    from process.provider_directory_generic_source_adapters import require_source_transaction

    require_source_transaction()


def _validated_semantic_dataset_payload(
    dataset_row_by_field: Mapping[str, Any],
    resource_type: str,
    resource_hash_contract: str,
) -> dict[str, Any]:
    """Return semantic payload only when its contract hash is valid."""

    payload_by_field = dataset_row_by_field.get("payload_json")
    if not isinstance(payload_by_field, dict):
        raise RuntimeError("provider_directory_semantic_resource_payload_invalid")
    if dataset_row_by_field.get("acquired_resource_sha256") is not None:
        raise RuntimeError("provider_directory_semantic_resource_subset_invalid")
    expected_payload_hash = monolith_override(
        "resource_payload_sha256_for_contract", resource_payload_sha256_for_contract
    )(
        payload_by_field,
        resource_hash_contract,
        resource_type=resource_type,
    )
    if dataset_row_by_field.get("payload_hash") != expected_payload_hash:
        raise RuntimeError("provider_directory_semantic_resource_payload_hash_mismatch")
    return payload_by_field


def _merged_semantic_dataset_payload(
    resource_type: str,
    first_payload: Mapping[str, Any],
    second_payload: Mapping[str, Any],
    resource_hash_contract: str,
) -> dict[str, Any]:
    """Merge only the reviewed semantic shape for one repeated identity."""

    if resource_type == "Practitioner":
        return monolith_override("merge_practitioner_semantic_payloads", merge_practitioner_semantic_payloads)(
            first_payload,
            second_payload,
        )
    if resource_type == "Organization" and resource_hash_contract == monolith_override(
        "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
    ):
        return monolith_override("merge_organization_semantic_payloads", merge_organization_semantic_payloads)(
            first_payload,
            second_payload,
        )
    return monolith_override("merge_semantic_resource_payloads", merge_semantic_resource_payloads)(
        first_payload, second_payload
    )


@dataclass(frozen=True)
class _EndpointDatasetBatchIdentity:
    dataset_id: str
    resource_type: str


def _endpoint_dataset_batch_identity(
    incoming_dataset_rows: list[dict[str, Any]],
    dataset_id: str | None,
) -> _EndpointDatasetBatchIdentity:
    """Require one dataset and one resource family per mutable batch."""

    resolved_dataset_ids = {
        monolith_attr("_clean_text")(dataset_row_by_field.get("dataset_id"))
        for dataset_row_by_field in incoming_dataset_rows
    }
    if dataset_id is not None:
        resolved_dataset_ids.add(dataset_id)
    if None in resolved_dataset_ids or len(resolved_dataset_ids) != 1:
        raise RuntimeError("provider_directory_semantic_union_dataset_scope_invalid")
    resource_types = {
        monolith_attr("_clean_text")(dataset_row_by_field.get("resource_type"))
        for dataset_row_by_field in incoming_dataset_rows
    }
    if None in resource_types or len(resource_types) != 1:
        raise RuntimeError("provider_directory_semantic_resource_type_scope_invalid")
    resolved_dataset_id = next(iter(resolved_dataset_ids))
    resource_type = next(iter(resource_types))
    assert resolved_dataset_id is not None
    assert resource_type is not None
    return monolith_override("_EndpointDatasetBatchIdentity", _EndpointDatasetBatchIdentity)(
        dataset_id=resolved_dataset_id,
        resource_type=resource_type,
    )


def _incoming_semantic_dataset_rows_by_id(
    incoming_dataset_rows: list[dict[str, Any]],
    resource_type: str,
    resource_hash_contract: str,
    semantic_projection_as_of: str | None,
) -> dict[str, dict[str, Any]]:
    """Validate and index one duplicate-free v3 resource-family batch."""

    incoming_by_id: dict[str, dict[str, Any]] = {}
    for incoming_dataset_row in incoming_dataset_rows:
        resource_id = monolith_attr("_clean_text")(incoming_dataset_row.get("resource_id"))
        if resource_id is None:
            raise RuntimeError("provider_directory_semantic_resource_identity_invalid")
        incoming_payload = monolith_override(
            "_validated_semantic_dataset_payload", _validated_semantic_dataset_payload
        )(
            incoming_dataset_row,
            resource_type,
            resource_hash_contract,
        )
        if resource_type == "Practitioner":
            monolith_override(
                "_assert_practitioner_semantic_projection_as_of", _assert_practitioner_semantic_projection_as_of
            )(
                monolith_override("ProviderDirectoryPractitioner", ProviderDirectoryPractitioner),
                [incoming_payload],
                resource_hash_contract,
                semantic_projection_as_of,
            )
        if resource_id in incoming_by_id:
            raise RuntimeError("provider_directory_semantic_resource_batch_duplicate")
        incoming_by_id[resource_id] = incoming_dataset_row
    return incoming_by_id


async def _accumulated_endpoint_dataset_rows(
    database_executor: Any,
    incoming_dataset_rows: list[dict[str, Any]],
    *,
    dataset_id: str | None = None,
    resource_hash_contract: str | None,
    semantic_projection_as_of: str | None = None,
) -> list[dict[str, Any]]:
    """Prepare observations purely; complete-key union happens after intake closes."""
    from process.provider_directory_generic_source_adapters import require_source_transaction

    require_source_transaction()
    if not incoming_dataset_rows:
        return incoming_dataset_rows
    if resource_hash_contract not in monolith_override("RESOURCE_HASH_CONTRACTS", RESOURCE_HASH_CONTRACTS):
        raise RuntimeError("provider_directory_resource_hash_contract_required")
    identity = monolith_override("_endpoint_dataset_batch_identity", _endpoint_dataset_batch_identity)(
        incoming_dataset_rows, dataset_id
    )
    if monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        resource_hash_contract
    ):
        monolith_override("_incoming_semantic_dataset_rows_by_id", _incoming_semantic_dataset_rows_by_id)(
            incoming_dataset_rows, identity.resource_type, resource_hash_contract, semantic_projection_as_of
        )
    return incoming_dataset_rows


async def _upsert_deferred_resource_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    *,
    dataset_id: str | None,
    track_seen: bool,
    resource_hash_contract: str | None = None,
    semantic_projection_as_of: str | None = None,
) -> int:
    """Retain a checkpointed FHIR batch without compatibility materialization."""

    if not resource_rows:
        return 0
    if not dataset_id:
        raise ValueError("provider_directory_deferred_typed_materialization_dataset_required")
    if track_seen:
        raise ValueError("provider_directory_deferred_typed_materialization_seen_tracking_unsupported")
    if resource_hash_contract is None:
        raise ValueError("provider_directory_resource_hash_contract_required")
    resource_rows = monolith_override("_resource_rows_with_location_contacts", _resource_rows_with_location_contacts)(
        model, resource_rows
    )
    dataset_rows = await monolith_override("_persist_endpoint_dataset_rows", _persist_endpoint_dataset_rows)(
        model,
        resource_rows,
        dataset_id,
        resource_hash_contract=resource_hash_contract,
        semantic_projection_as_of=semantic_projection_as_of,
    )
    return len(dataset_rows)


def _endpoint_dataset_write_scope(
    source_record: Mapping[str, Any],
    dataset_id: str | None = None,
) -> EndpointDatasetWriteScope | None:
    """Build one complete dataset-write scope from prepared source state."""

    resolved_dataset_id = monolith_attr("_clean_text")(dataset_id or source_record.get("_endpoint_dataset_id"))
    if not resolved_dataset_id:
        return None
    raw_hash_contract: Any = source_record.get("_resource_hash_contract")
    return monolith_override("EndpointDatasetWriteScope", EndpointDatasetWriteScope)(
        dataset_id=resolved_dataset_id,
        resource_hash_contract=raw_hash_contract,
        semantic_projection_as_of=source_record.get("_semantic_projection_as_of"),
    )


@dataclass(frozen=True)
class _ResourceWriteIdentity:
    dataset_id: str | None
    resource_hash_contract: str
    semantic_projection_as_of: str | None


def _resolved_resource_write_identity(
    options: ProviderDirectoryResourceWriteOptions,
) -> _ResourceWriteIdentity:
    """Resolve and validate one write's dataset-scoped hash identity."""

    dataset_scope = options.dataset_scope
    if dataset_scope is not None and options.resource_hash_contract not in {
        None,
        dataset_scope.resource_hash_contract,
    }:
        raise ValueError("provider_directory_resource_hash_contract_scope_mismatch")
    if dataset_scope is not None and options.semantic_projection_as_of not in {
        None,
        dataset_scope.semantic_projection_as_of,
    }:
        raise ValueError("provider_directory_semantic_projection_scope_mismatch")
    resource_hash_contract = (
        dataset_scope.resource_hash_contract
        if dataset_scope
        else options.resource_hash_contract
        or monolith_override("TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT", TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT)
    )
    projection_as_of = dataset_scope.semantic_projection_as_of if dataset_scope else options.semantic_projection_as_of
    if resource_hash_contract not in monolith_override("RESOURCE_HASH_CONTRACTS", RESOURCE_HASH_CONTRACTS):
        raise ValueError("provider_directory_resource_hash_contract_invalid")
    if monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        resource_hash_contract
    ):
        projection_as_of = monolith_override(
            "_validated_semantic_projection_as_of", _validated_semantic_projection_as_of
        )(projection_as_of)
    return monolith_override("_ResourceWriteIdentity", _ResourceWriteIdentity)(
        dataset_id=dataset_scope.dataset_id if dataset_scope else None,
        resource_hash_contract=resource_hash_contract,
        semantic_projection_as_of=projection_as_of,
    )


def _prepared_resource_write_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    options: ProviderDirectoryResourceWriteOptions,
    write_identity: _ResourceWriteIdentity,
) -> list[dict[str, Any]]:
    """Apply deterministic derivations and enforce the projection date."""

    prepared_rows = (
        monolith_override("_resource_rows_with_location_contacts", _resource_rows_with_location_contacts)(
            model, resource_rows
        )
        if options.derive_location_contacts
        else resource_rows
    )
    if model is monolith_override(
        "ProviderDirectoryOrganization", ProviderDirectoryOrganization
    ) and write_identity.resource_hash_contract == monolith_override(
        "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
    ):
        prepared_rows = [
            monolith_override("canonical_organization_payload", canonical_organization_payload)(resource_row_by_field)
            for resource_row_by_field in prepared_rows
        ]
    monolith_override("_assert_practitioner_semantic_projection_as_of", _assert_practitioner_semantic_projection_as_of)(
        model,
        prepared_rows,
        write_identity.resource_hash_contract,
        write_identity.semantic_projection_as_of,
    )
    return prepared_rows


async def _persist_compatible_resource_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    options: ProviderDirectoryResourceWriteOptions,
    write_identity: _ResourceWriteIdentity,
) -> int:
    """Persist isolated SOURCE; serving compatibility rows use completed stages."""

    if write_identity.dataset_id is None:
        raise RuntimeError("provider_directory_output_snapshot_dataset_scope_required")
    dataset_rows = await monolith_override("_persist_endpoint_dataset_rows", _persist_endpoint_dataset_rows)(
        model,
        resource_rows,
        write_identity.dataset_id,
        resource_hash_contract=write_identity.resource_hash_contract,
        semantic_projection_as_of=(write_identity.semantic_projection_as_of),
    )
    return len(dataset_rows)


async def _upsert_resource_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    *,
    options: ProviderDirectoryResourceWriteOptions,
) -> int:
    """Persist one FHIR batch with its durable dataset proof shard."""

    if not resource_rows:
        return 0
    if options.dataset_scope is None:
        raise RuntimeError("provider_directory_output_snapshot_dataset_scope_required")
    write_identity = monolith_override("_resolved_resource_write_identity", _resolved_resource_write_identity)(options)
    prepared_rows = monolith_override("_prepared_resource_write_rows", _prepared_resource_write_rows)(
        model,
        resource_rows,
        options,
        write_identity,
    )
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(monolith_override("db", db)):
        return await monolith_override("_persist_compatible_resource_rows", _persist_compatible_resource_rows)(
            model,
            prepared_rows,
            options,
            write_identity,
        )


async def _delete_stale_rows_with_seen_table(
    model: type,
    source_id: str,
    run_id: str,
    resource_type: str,
    seen_table: str | None,
) -> int:
    seen_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(),
        seen_table or monolith_attr("PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE"),
    )
    run_filter = "AND seen.run_id = CAST(:run_id AS varchar)" if not seen_table else ""
    await monolith_override("db", db).status(
        f"""
        DELETE FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectorySourceResource", ProviderDirectorySourceResource).__tablename__)} AS edge
         WHERE edge.source_id = :source_id
           AND edge.resource_type = :resource_type
           AND NOT EXISTS (
                SELECT 1
                  FROM {seen_ref} AS seen
                 WHERE seen.resource_type = :resource_type
                   {run_filter}
                   AND seen.source_id = edge.source_id
                   AND seen.resource_id = edge.resource_id
           );
        """,
        source_id=source_id,
        run_id=run_id,
        resource_type=resource_type,
    )
    return int(
        await monolith_override("db", db).status(
            f"""
            DELETE FROM {monolith_attr("_qt")(monolith_attr("_schema")(), getattr(model, "__tablename__"))} AS resource
             WHERE resource.source_id = :source_id
               AND NOT EXISTS (
                    SELECT 1
                      FROM {seen_ref} AS seen
                     WHERE seen.resource_type = :resource_type
                       {run_filter}
                       AND seen.source_id = resource.source_id
                       AND seen.resource_id = resource.resource_id
               );
            """,
            source_id=source_id,
            run_id=run_id,
            resource_type=resource_type,
        )
        or 0
    )


async def _delete_stale_resource_rows(
    model: type,
    source_id: str,
    run_id: str | None,
    *,
    use_seen_table: bool = False,
    seen_table: str | None = None,
) -> int:
    """Delete stale resource rows after a successful snapshot refresh."""
    if not run_id:
        return 0
    resource_type = monolith_attr("RESOURCE_TYPES_BY_MODEL").get(model)
    if (use_seen_table or seen_table) and resource_type:
        return await monolith_override("_delete_stale_rows_with_seen_table", _delete_stale_rows_with_seen_table)(
            model,
            source_id,
            run_id,
            resource_type,
            seen_table,
        )
    if resource_type:
        await monolith_override("db", db).status(
            f"""
            DELETE FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectorySourceResource", ProviderDirectorySourceResource).__tablename__)}
             WHERE source_id = :source_id
               AND resource_type = :resource_type
               AND last_seen_run_id IS DISTINCT FROM :run_id;
            """,
            source_id=source_id,
            run_id=run_id,
            resource_type=resource_type,
        )
    return int(
        await monolith_override("db", db).status(
            f"""
            DELETE FROM {monolith_attr("_qt")(monolith_attr("_schema")(), getattr(model, "__tablename__"))}
             WHERE source_id = :source_id
               AND last_seen_run_id IS DISTINCT FROM :run_id;
            """,
            source_id=source_id,
            run_id=run_id,
        )
        or 0
    )
