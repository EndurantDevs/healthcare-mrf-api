# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Last-updated partition fingerprints, pass proof loading, and window staging."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from db.models import ProviderDirectoryOrganization, db
from process.importers.provider_directory.acquisition.last_updated_plan import (
    _last_updated_partition_fingerprint_resource_type,
)
from process.importers.provider_directory.acquisition.pagination_links import _source_semantic_projection_as_of
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES as DEFAULT_RESOURCES
from process.importers.provider_directory.pagination import (
    LAST_UPDATED_PARTITION_STRATEGY_VERSION as LAST_UPDATED_PARTITION_STRATEGY_VERSION,
)
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionPassProof as LastUpdatedPartitionPassProof,
)
from process.importers.provider_directory.pagination import LastUpdatedPartitionStage as LastUpdatedPartitionStage
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionStageOptions as LastUpdatedPartitionStageOptions,
)
from process.importers.provider_directory.pagination import (
    _validated_semantic_projection_as_of as _validated_semantic_projection_as_of,
)
from process.importers.provider_directory.publication import _identity_hash as _identity_hash
from process.importers.provider_directory.publication import _stable_identity_json as _stable_identity_json
from process.provider_directory_fetch_types import PaginationCheckpointContext
from process.provider_directory_generic_source_policy import source_native_executor as _require_source_native_connection
from process.provider_directory_proof_store import (
    ProviderDirectoryProofStoreError,
    build_dataset_proof_record,
    decode_dataset_proof_record,
    persist_dataset_proof_shard,
)
from process.provider_directory_resource_hash import (
    RESOURCE_HASH_CONTRACTS,
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    is_semantic_resource_hash_contract,
)
from process.provider_directory_time_partition import PartitionPlan, TimeWindow, fingerprint_resource

__all__ = (
    "_assert_partition_proof_keysets",
    "_assert_partition_resource_ids_unique",
    "_assert_partition_stage_identity",
    "_dataset_proof_rows_by_dataset",
    "_has_partition_fingerprint_replay",
    "_last_updated_partition_fingerprint_row",
    "_last_updated_partition_hash_identity",
    "_last_updated_partition_parsed_rows",
    "_last_updated_partition_retry_resource_types",
    "_last_updated_partition_window_proof_hash",
    "_load_last_updated_partition_window_fingerprints",
    "_load_last_updated_partition_window_proof",
    "_load_partition_pass_proof",
    "_partition_fingerprint_rows",
    "_partition_occurrence_id",
    "_partition_pass_proof_rows",
    "_partition_proof_row_fields",
    "_partition_resource_bindings",
    "_partition_stage_proof_fields",
    "_stage_last_updated_partition_window",
    "_store_last_updated_partition_window_fingerprints",
    "_store_partition_pass_proof",
    "_upsert_dataset_resource_rows_on_connection",
    "_uses_v4_organization_partition",
    "_v4_partition_candidate_proofs",
    "_v4_partition_resource_bindings",
    "_write_last_updated_partition_fingerprint_rows",
)


def _uses_v4_organization_partition(
    source_record: Mapping[str, Any],
    resource_type: str,
) -> bool:
    """Return whether repeated Organization observations are composable."""
    return resource_type == "Organization" and source_record.get("_resource_hash_contract") == monolith_override(
        "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
    )


def _partition_occurrence_id(
    window_id: str,
    resource_id: str,
    fingerprint: str,
    ordinal: int,
) -> str:
    """Bind one raw occurrence to a stable window-scoped proof identity."""

    return monolith_override("_identity_hash", _identity_hash)(
        {
            "contract": "semantic-content-v4-organization-occurrence-v1",
            "window_id": window_id,
            "resource_id": resource_id,
            "fingerprint": fingerprint,
            "ordinal": ordinal,
        }
    )


def _v4_partition_resource_bindings(
    resources: tuple[dict[str, Any], ...],
    window_id: str,
) -> tuple[
    tuple[dict[str, Any], ...],
    tuple[dict[str, Any], ...],
    tuple[str, ...],
    dict[str, str],
]:
    """Return raw, planner, and occurrence identities in stable order."""

    resources_by_identity: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for resource_by_field in resources:
        resource_id = resource_by_field.get("id")
        if not isinstance(resource_id, str) or not resource_id:
            return resources, resources, tuple(), {}
        fingerprint = monolith_override("fingerprint_resource", fingerprint_resource)(
            resource_by_field,
            monolith_attr("V4_ORGANIZATION_PARTITION_VOLATILE_PATHS"),
        )
        resources_by_identity.setdefault((resource_id, fingerprint), []).append(resource_by_field)
    bindings: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
    for (resource_id, fingerprint), grouped_observations in sorted(resources_by_identity.items()):
        for ordinal, resource_by_field in enumerate(
            sorted(grouped_observations, key=monolith_override("_stable_identity_json", _stable_identity_json))
        ):
            occurrence_id = monolith_override("_partition_occurrence_id", _partition_occurrence_id)(
                window_id,
                resource_id,
                fingerprint,
                ordinal,
            )
            proof_resource_by_field = dict(resource_by_field)
            proof_resource_by_field["id"] = occurrence_id
            bindings.append((occurrence_id, resource_by_field, proof_resource_by_field))
    bindings.sort(key=lambda binding: binding[0])
    occurrence_ids = tuple(binding[0] for binding in bindings)
    return (
        tuple(binding[1] for binding in bindings),
        tuple(binding[2] for binding in bindings),
        occurrence_ids,
        {
            binding[0]: monolith_override("fingerprint_resource", fingerprint_resource)(
                binding[1],
                monolith_attr("V4_ORGANIZATION_PARTITION_VOLATILE_PATHS"),
            )
            for binding in bindings
        },
    )


def _partition_resource_bindings(
    source_record: Mapping[str, Any],
    resource_type: str,
    plan: PartitionPlan,
    window: TimeWindow,
    resources: tuple[dict[str, Any], ...],
) -> tuple[
    tuple[dict[str, Any], ...],
    tuple[dict[str, Any], ...],
    tuple[str, ...],
    dict[str, str],
]:
    """Select strict or composable resource identities for one pass."""

    if monolith_override("_uses_v4_organization_partition", _uses_v4_organization_partition)(
        source_record, resource_type
    ):
        return monolith_override("_v4_partition_resource_bindings", _v4_partition_resource_bindings)(
            resources,
            window.window_id,
        )
    return (
        resources,
        resources,
        tuple(str(resource.get("id") or "") for resource in resources),
        {},
    )


def _last_updated_partition_retry_resource_types() -> list[str]:
    """Return every valid immutable fingerprint marker resource type."""
    return [
        monolith_override(
            "_last_updated_partition_fingerprint_resource_type", _last_updated_partition_fingerprint_resource_type
        )(
            resource_type,
            pass_number,
        )
        for resource_type in monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
        for pass_number in (1, 2)
    ]


def _last_updated_partition_window_proof_hash(
    resource_type: str,
    window_id: str,
    pass_number: int,
) -> str:
    return monolith_override("_identity_hash", _identity_hash)(
        {
            "resource_type": resource_type,
            "window_id": window_id,
            "pass_number": pass_number,
            "strategy_version": monolith_override(
                "LAST_UPDATED_PARTITION_STRATEGY_VERSION", LAST_UPDATED_PARTITION_STRATEGY_VERSION
            ),
        }
    )


def _last_updated_partition_fingerprint_row(
    row: Any,
) -> tuple[str, str, str]:
    row_map = monolith_attr("_pagination_checkpoint_row_mapping")(row)
    resource_id = monolith_attr("_clean_text")(row_map.get("resource_id"))
    payload = row_map.get("payload_json")
    if not resource_id or not isinstance(payload, dict):
        raise RuntimeError("provider_directory_last_updated_partition_fingerprint_row_invalid")
    window_id = monolith_attr("_clean_text")(payload.get("window_id"))
    fingerprint = monolith_attr("_clean_text")(payload.get("fingerprint"))
    if not window_id or not fingerprint:
        raise RuntimeError("provider_directory_last_updated_partition_fingerprint_row_invalid")
    return resource_id, window_id, fingerprint


def _partition_proof_row_fields(
    fingerprint_row: Any,
    expected_window_id: str,
) -> tuple[str, str, str | None, list[Any] | None, str | None]:
    """Decode one durable pass row and its optional v4 commitments."""

    fingerprint_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(fingerprint_row)
    resource_id, observed_window_id, fingerprint = monolith_override(
        "_last_updated_partition_fingerprint_row", _last_updated_partition_fingerprint_row
    )(fingerprint_row)
    if observed_window_id != expected_window_id:
        raise RuntimeError("provider_directory_last_updated_partition_fingerprint_row_invalid")
    proof_payload = fingerprint_row_map["payload_json"]
    candidate_payload_hash = monolith_attr("_clean_text")(proof_payload.get("candidate_payload_hash"))
    raw_proof_record = proof_payload.get("candidate_proof_record")
    try:
        proof_record = (
            monolith_override("decode_dataset_proof_record", decode_dataset_proof_record)(raw_proof_record)
            if raw_proof_record is not None
            else None
        )
    except ProviderDirectoryProofStoreError as exc:
        raise RuntimeError("provider_directory_last_updated_partition_fingerprint_row_invalid") from exc
    return (
        resource_id,
        fingerprint,
        candidate_payload_hash,
        proof_record,
        monolith_attr("_clean_text")(proof_payload.get("source_fingerprint")),
    )


async def _partition_pass_proof_rows(
    context: PaginationCheckpointContext, resource_type: str, window_id: str, pass_number: int, database_executor: Any
) -> list[Any]:
    """Read one exact immutable pass from isolated append-only input facts."""
    from process.provider_directory_generic_source_adapters import source_retry_rows

    return await source_retry_rows(
        monolith_module(),
        context.dataset_id,
        monolith_override(
            "_last_updated_partition_fingerprint_resource_type", _last_updated_partition_fingerprint_resource_type
        )(resource_type, pass_number),
        payload_hash=monolith_override(
            "_last_updated_partition_window_proof_hash", _last_updated_partition_window_proof_hash
        )(resource_type, window_id, pass_number),
    )


async def _load_partition_pass_proof(
    context: PaginationCheckpointContext,
    resource_type: str,
    window_id: str,
    pass_number: int,
    *,
    database_connection: Any | None = None,
) -> LastUpdatedPartitionPassProof:
    """Load one exact immutable pass proof from retained staging rows."""

    database_executor = database_connection or monolith_override("db", db)
    fingerprint_rows = await monolith_override("_partition_pass_proof_rows", _partition_pass_proof_rows)(
        context,
        resource_type,
        window_id,
        pass_number,
        database_executor,
    )
    fingerprints_by_id: dict[str, str] = {}
    candidate_hashes_by_id: dict[str, str] = {}
    proof_records_by_id: dict[str, list[Any]] = {}
    source_fingerprints_by_id: dict[str, str] = {}
    for fingerprint_row in fingerprint_rows:
        (
            resource_id,
            fingerprint,
            candidate_payload_hash,
            proof_record,
            source_fingerprint,
        ) = monolith_override("_partition_proof_row_fields", _partition_proof_row_fields)(fingerprint_row, window_id)
        if resource_id in fingerprints_by_id:
            raise RuntimeError("provider_directory_last_updated_partition_fingerprint_row_invalid")
        fingerprints_by_id[resource_id] = fingerprint
        if candidate_payload_hash:
            candidate_hashes_by_id[resource_id] = candidate_payload_hash
        if proof_record is not None:
            proof_records_by_id[resource_id] = proof_record
        if source_fingerprint:
            source_fingerprints_by_id[resource_id] = source_fingerprint
    return LastUpdatedPartitionPassProof(
        resource_type=resource_type,
        window_id=window_id,
        pass_number=pass_number,
        fingerprints_by_id=fingerprints_by_id,
        candidate_hashes_by_id=candidate_hashes_by_id,
        candidate_records_by_id=proof_records_by_id,
        source_fingerprints_by_id=source_fingerprints_by_id,
    )


async def _load_last_updated_partition_window_proof(
    context: PaginationCheckpointContext,
    resource_type: str,
    window_id: str,
    pass_number: int,
    *,
    database_connection: Any | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Read historical fingerprint and candidate-hash proof fields."""

    pass_proof = await monolith_override("_load_partition_pass_proof", _load_partition_pass_proof)(
        context,
        resource_type,
        window_id,
        pass_number,
        database_connection=database_connection,
    )
    return pass_proof.fingerprints_by_id, pass_proof.candidate_hashes_by_id


async def _load_last_updated_partition_window_fingerprints(
    context: PaginationCheckpointContext,
    resource_type: str,
    window_id: str,
    pass_number: int,
    *,
    database_connection: Any | None = None,
) -> dict[str, str]:
    """Read one ceiling-bounded pass fingerprint map from keyed staging."""
    fingerprints_by_id, _candidate_hashes_by_id = await monolith_override(
        "_load_last_updated_partition_window_proof", _load_last_updated_partition_window_proof
    )(
        context,
        resource_type,
        window_id,
        pass_number,
        database_connection=database_connection,
    )
    return fingerprints_by_id


def _assert_partition_proof_keysets(
    pass_proof: LastUpdatedPartitionPassProof,
) -> None:
    """Require every optional commitment to cover the exact pass identities."""

    fingerprint_ids = set(pass_proof.fingerprints_by_id)
    if pass_proof.candidate_hashes_by_id and set(pass_proof.candidate_hashes_by_id) != fingerprint_ids:
        raise RuntimeError("provider_directory_last_updated_partition_candidate_hash_mismatch")
    if pass_proof.candidate_records_by_id and set(pass_proof.candidate_records_by_id) != fingerprint_ids:
        raise RuntimeError("provider_directory_last_updated_partition_candidate_proof_mismatch")
    if pass_proof.source_fingerprints_by_id and set(pass_proof.source_fingerprints_by_id) != fingerprint_ids:
        raise RuntimeError("provider_directory_last_updated_partition_occurrence_identity_invalid")


async def _store_last_updated_partition_window_fingerprints(
    context: PaginationCheckpointContext,
    pass_proof: LastUpdatedPartitionPassProof,
    *,
    database_connection: Any | None = None,
) -> None:
    """Persist one immutable fingerprint proof for a partition pass."""
    monolith_override("_assert_partition_proof_keysets", _assert_partition_proof_keysets)(pass_proof)
    if await monolith_override("_has_partition_fingerprint_replay", _has_partition_fingerprint_replay)(
        context,
        pass_proof,
        database_connection=database_connection,
    ):
        return
    fingerprint_resource_type = monolith_override(
        "_last_updated_partition_fingerprint_resource_type", _last_updated_partition_fingerprint_resource_type
    )(
        pass_proof.resource_type,
        pass_proof.pass_number,
    )
    await monolith_override("_assert_partition_resource_ids_unique", _assert_partition_resource_ids_unique)(
        context,
        fingerprint_resource_type,
        pass_proof.window_id,
        pass_proof.fingerprints_by_id,
        database_connection=database_connection,
    )
    window_proof_hash = monolith_override(
        "_last_updated_partition_window_proof_hash", _last_updated_partition_window_proof_hash
    )(
        pass_proof.resource_type,
        pass_proof.window_id,
        pass_proof.pass_number,
    )
    staged_fingerprint_rows = monolith_override("_partition_fingerprint_rows", _partition_fingerprint_rows)(
        context,
        fingerprint_resource_type,
        pass_proof.window_id,
        window_proof_hash,
        pass_proof.fingerprints_by_id,
        pass_proof.candidate_hashes_by_id,
        pass_proof.candidate_records_by_id,
        pass_proof.source_fingerprints_by_id,
    )
    if staged_fingerprint_rows:
        await monolith_override(
            "_write_last_updated_partition_fingerprint_rows", _write_last_updated_partition_fingerprint_rows
        )(
            staged_fingerprint_rows,
            database_connection=database_connection,
        )


async def _write_last_updated_partition_fingerprint_rows(
    staged_fingerprint_rows: list[dict[str, Any]], *, database_connection: Any | None
) -> None:
    """COPY exact bounded replay observations into the same private candidate."""
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(monolith_override("db", db)):
        from process.provider_directory_generic_source_adapters import persist_source_rows

        await persist_source_rows(
            monolith_module(), staged_fingerprint_rows, resource_hash_contract=None, semantic_projection_as_of=None
        )


async def _has_partition_fingerprint_replay(
    context: PaginationCheckpointContext,
    pass_proof: LastUpdatedPartitionPassProof,
    *,
    database_connection: Any | None = None,
) -> bool:
    existing_proof = await monolith_override("_load_partition_pass_proof", _load_partition_pass_proof)(
        context,
        pass_proof.resource_type,
        pass_proof.window_id,
        pass_proof.pass_number,
        database_connection=database_connection,
    )
    if not existing_proof.fingerprints_by_id:
        return False
    if (
        existing_proof.fingerprints_by_id != pass_proof.fingerprints_by_id
        or existing_proof.candidate_hashes_by_id != pass_proof.candidate_hashes_by_id
        or existing_proof.candidate_records_by_id != pass_proof.candidate_records_by_id
        or existing_proof.source_fingerprints_by_id != pass_proof.source_fingerprints_by_id
    ):
        raise RuntimeError("provider_directory_last_updated_partition_fingerprint_replay_mismatch")
    return True


async def _assert_partition_resource_ids_unique(
    context: PaginationCheckpointContext,
    fingerprint_resource_type: str,
    window_id: str,
    fingerprints_by_id: dict[str, str],
    *,
    database_connection: Any | None = None,
) -> None:
    """Compare one bounded key set without row locks or per-resource queries."""
    from process.provider_directory_generic_source_adapters import source_retry_rows

    if not fingerprints_by_id:
        return
    rows = await source_retry_rows(
        monolith_module(), context.dataset_id, fingerprint_resource_type, resource_ids=sorted(fingerprints_by_id)
    )
    for row in rows:
        resource_id, observed_window, fingerprint = monolith_override(
            "_last_updated_partition_fingerprint_row", _last_updated_partition_fingerprint_row
        )(row)
        if observed_window != window_id or fingerprints_by_id.get(resource_id) != fingerprint:
            raise RuntimeError("provider_directory_last_updated_partition_duplicate_resource_id")


def _partition_fingerprint_rows(
    context: PaginationCheckpointContext,
    fingerprint_resource_type: str,
    window_id: str,
    window_proof_hash: str,
    fingerprints_by_id: dict[str, str],
    candidate_hashes_by_id: dict[str, str],
    candidate_proof_records_by_id: dict[str, list[Any]] | None = None,
    occurrence_source_fingerprints_by_id: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    candidate_proof_records_by_id = candidate_proof_records_by_id or {}
    occurrence_source_fingerprints_by_id = occurrence_source_fingerprints_by_id or {}
    fingerprint_rows: list[dict[str, Any]] = []
    for resource_id, fingerprint in sorted(fingerprints_by_id.items()):
        proof_payload_dict = {
            "window_id": window_id,
            "fingerprint": fingerprint,
        }
        if resource_id in candidate_hashes_by_id:
            proof_payload_dict["candidate_payload_hash"] = candidate_hashes_by_id[resource_id]
        if resource_id in candidate_proof_records_by_id:
            proof_record = candidate_proof_records_by_id[resource_id]
            proof_payload_dict["candidate_resource_id"] = proof_record[1]
            proof_payload_dict["candidate_proof_record"] = proof_record
        if resource_id in occurrence_source_fingerprints_by_id:
            proof_payload_dict["source_fingerprint"] = occurrence_source_fingerprints_by_id[resource_id]
        fingerprint_rows.append(
            {
                "dataset_id": context.dataset_id,
                "resource_type": fingerprint_resource_type,
                "resource_id": resource_id,
                "payload_hash": window_proof_hash,
                "payload_json": proof_payload_dict,
            }
        )
    return fingerprint_rows


def _dataset_proof_rows_by_dataset(
    incoming_resource_rows: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Group proof-bearing rows by their immutable parent dataset."""

    proof_rows_by_dataset: dict[str, list[dict[str, Any]]] = {}
    for dataset_resource_row in incoming_resource_rows:
        resource_type = monolith_attr("_clean_text")(dataset_resource_row.get("resource_type")) or ""
        dataset_id = monolith_attr("_clean_text")(dataset_resource_row.get("dataset_id")) or ""
        if dataset_id and not resource_type.startswith("LU:"):
            proof_rows_by_dataset.setdefault(dataset_id, []).append(dataset_resource_row)
    if not proof_rows_by_dataset:
        raise RuntimeError("provider_directory_dataset_resource_proof_rows_missing")
    return proof_rows_by_dataset


async def _upsert_dataset_resource_rows_on_connection(
    connection: Any,
    resource_rows: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    *,
    persist_content_proof: bool = False,
    resource_hash_contract: str | None = None,
    semantic_projection_as_of: str | None = None,
) -> None:
    """Append a retained/partition batch through the same isolated native COPY."""
    from process.provider_directory_generic_source_adapters import persist_source_rows

    connection = await monolith_override("_require_source_native_connection", _require_source_native_connection)(
        connection
    )
    if not resource_rows:
        return
    if resource_hash_contract is None:
        raise RuntimeError("provider_directory_resource_hash_contract_required")
    copied_rows = list(resource_rows)
    await persist_source_rows(
        monolith_module(),
        copied_rows,
        resource_hash_contract=resource_hash_contract,
        semantic_projection_as_of=semantic_projection_as_of,
    )
    if persist_content_proof:
        for dataset_id, proof_rows in sorted(
            monolith_override("_dataset_proof_rows_by_dataset", _dataset_proof_rows_by_dataset)(copied_rows).items()
        ):
            await monolith_override("persist_dataset_proof_shard", persist_dataset_proof_shard)(
                connection,
                monolith_attr("_schema")(),
                proof_rows,
                dataset_id=dataset_id,
                expected_resource_hash_contract=resource_hash_contract,
            )


async def _store_partition_pass_proof(
    context: PaginationCheckpointContext,
    resource_type: str,
    window: TimeWindow,
    pass_number: int,
    candidate_hashes_by_id: dict[str, str] | None = None,
    candidate_proof_records_by_id: dict[str, list[Any]] | None = None,
    occurrence_source_fingerprints_by_id: dict[str, str] | None = None,
    *,
    database_connection: Any | None = None,
) -> None:
    fingerprints = window.passes[pass_number].resource_fingerprints
    if pass_number == 2:
        pass_one_fingerprints = await monolith_override(
            "_load_last_updated_partition_window_fingerprints", _load_last_updated_partition_window_fingerprints
        )(
            context,
            resource_type,
            window.window_id,
            1,
            database_connection=database_connection,
        )
        if pass_one_fingerprints != fingerprints:
            raise RuntimeError("provider_directory_last_updated_partition_twin_pass_mismatch")
    await monolith_override(
        "_store_last_updated_partition_window_fingerprints", _store_last_updated_partition_window_fingerprints
    )(
        context,
        LastUpdatedPartitionPassProof(
            resource_type=resource_type,
            window_id=window.window_id,
            pass_number=pass_number,
            fingerprints_by_id=fingerprints,
            candidate_hashes_by_id=candidate_hashes_by_id or {},
            candidate_records_by_id=candidate_proof_records_by_id or {},
            source_fingerprints_by_id=(occurrence_source_fingerprints_by_id or {}),
        ),
        database_connection=database_connection,
    )


def _last_updated_partition_hash_identity(
    source_record: dict[str, Any],
) -> tuple[str, str | None]:
    """Validate the root-scoped hash identity for one staged window."""

    resource_hash_contract = source_record.get("_resource_hash_contract")
    if not isinstance(resource_hash_contract, str) or resource_hash_contract not in monolith_override(
        "RESOURCE_HASH_CONTRACTS", RESOURCE_HASH_CONTRACTS
    ):
        raise RuntimeError("provider_directory_resource_hash_contract_required")
    semantic_projection_as_of = source_record.get("_semantic_projection_as_of")
    if monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        resource_hash_contract
    ):
        semantic_projection_as_of = monolith_override(
            "_validated_semantic_projection_as_of", _validated_semantic_projection_as_of
        )(semantic_projection_as_of)
    else:
        semantic_projection_as_of = None
    return resource_hash_contract, semantic_projection_as_of


def _last_updated_partition_parsed_rows(
    source_record: dict[str, Any],
    model: type,
    resources: tuple[dict[str, Any], ...],
    *,
    run_id: str | None,
    fetch_url: str,
) -> list[dict[str, Any]]:
    """Parse one complete partition window through the normal mapper."""

    parsed_rows: list[dict[str, Any]] = []
    for resource in resources:
        parsed = monolith_attr("parse_fhir_resource")(
            source_record["source_id"],
            resource,
            acquisition=monolith_attr("FHIRAcquisitionContext")(
                fetch_url=fetch_url,
                fetch_mode="rest_bundle",
                semantic_projection_as_of=(
                    monolith_override("_source_semantic_projection_as_of", _source_semantic_projection_as_of)(
                        source_record
                    )
                ),
            ),
            run_id=run_id,
        )
        if parsed is None or parsed[0] is not model:
            raise RuntimeError("provider_directory_last_updated_partition_resource_parse_failed")
        parsed_rows.append(parsed[1])
    return parsed_rows


def _v4_partition_candidate_proofs(
    model: type,
    parsed_rows: list[dict[str, Any]],
    dataset_id: str,
    resource_hash_contract: str,
    occurrence_ids: tuple[str, ...],
) -> tuple[dict[str, str], dict[str, list[Any]]]:
    """Build one exact proof record for every raw Organization occurrence."""

    if not (
        model is monolith_override("ProviderDirectoryOrganization", ProviderDirectoryOrganization)
        and resource_hash_contract
        == monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)
    ):
        return {}, {}
    if len(parsed_rows) != len(occurrence_ids) or len(set(occurrence_ids)) != len(occurrence_ids):
        raise RuntimeError("provider_directory_last_updated_partition_occurrence_identity_invalid")
    candidate_hashes_by_id: dict[str, str] = {}
    proof_records_by_id: dict[str, list[Any]] = {}
    for occurrence_id, parsed_row_by_field in zip(occurrence_ids, parsed_rows):
        retained_rows = monolith_attr("_endpoint_dataset_resource_rows")(
            model,
            [parsed_row_by_field],
            dataset_id=dataset_id,
            resource_hash_contract=resource_hash_contract,
        )
        if len(retained_rows) != 1:
            raise RuntimeError("provider_directory_last_updated_partition_occurrence_proof_invalid")
        proof_record = monolith_override("build_dataset_proof_record", build_dataset_proof_record)(
            retained_rows[0],
            resource_hash_contract,
        )
        candidate_hashes_by_id[occurrence_id] = proof_record[2]
        proof_records_by_id[occurrence_id] = proof_record
    return candidate_hashes_by_id, proof_records_by_id


def _assert_partition_stage_identity(
    is_v4_organization: bool,
    source_count: int,
    parsed_rows: list[dict[str, Any]],
    staged_rows: list[dict[str, Any]],
    options: LastUpdatedPartitionStageOptions,
) -> None:
    """Require exact raw, parsed, retained, and occurrence identities."""

    if is_v4_organization and set(options.source_fingerprints_by_id) != set(options.occurrence_ids):
        raise RuntimeError("provider_directory_last_updated_partition_occurrence_identity_invalid")
    if not is_v4_organization and len(staged_rows) != source_count:
        raise RuntimeError("provider_directory_last_updated_partition_stage_count_mismatch")
    parsed_resource_ids = {
        monolith_attr("_clean_text")(parsed_row_by_field.get("resource_id")) for parsed_row_by_field in parsed_rows
    }
    staged_resource_ids = {
        monolith_attr("_clean_text")(staged_row_by_field.get("resource_id")) for staged_row_by_field in staged_rows
    }
    if is_v4_organization and (None in parsed_resource_ids or parsed_resource_ids != staged_resource_ids):
        raise RuntimeError("provider_directory_last_updated_partition_stage_identity_mismatch")


def _partition_stage_proof_fields(
    context: PaginationCheckpointContext,
    model: type,
    parsed_rows: list[dict[str, Any]],
    staged_rows: list[dict[str, Any]],
    resource_hash_contract: str,
    options: LastUpdatedPartitionStageOptions,
) -> tuple[dict[str, str], dict[str, list[Any]]]:
    """Validate stage identity and return its exact candidate commitments."""

    is_v4_organization = bool(
        model is monolith_override("ProviderDirectoryOrganization", ProviderDirectoryOrganization)
        and resource_hash_contract
        == monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)
    )
    monolith_override("_assert_partition_stage_identity", _assert_partition_stage_identity)(
        is_v4_organization,
        len(parsed_rows),
        parsed_rows,
        staged_rows,
        options,
    )
    candidate_hashes_by_id, proof_records_by_id = monolith_override(
        "_v4_partition_candidate_proofs", _v4_partition_candidate_proofs
    )(
        model,
        parsed_rows,
        context.dataset_id,
        resource_hash_contract,
        options.occurrence_ids,
    )
    if not is_v4_organization:
        candidate_hashes_by_id = {staged_row["resource_id"]: staged_row["payload_hash"] for staged_row in staged_rows}
    return candidate_hashes_by_id, proof_records_by_id


async def _stage_last_updated_partition_window(
    context: PaginationCheckpointContext,
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    resources: tuple[dict[str, Any], ...],
    options: LastUpdatedPartitionStageOptions,
) -> LastUpdatedPartitionStage:
    """Parse and hash one partition window under the root contract."""

    parsed_rows = monolith_override("_last_updated_partition_parsed_rows", _last_updated_partition_parsed_rows)(
        source_record,
        model,
        resources,
        run_id=options.run_id,
        fetch_url=options.fetch_url,
    )
    resource_hash_contract, semantic_projection_as_of = monolith_override(
        "_last_updated_partition_hash_identity", _last_updated_partition_hash_identity
    )(source_record)
    monolith_attr("_assert_practitioner_semantic_projection_as_of")(
        model,
        parsed_rows,
        resource_hash_contract,
        semantic_projection_as_of,
    )
    staged_rows = monolith_attr("_endpoint_dataset_resource_rows")(
        model,
        parsed_rows,
        dataset_id=context.dataset_id,
        resource_hash_contract=resource_hash_contract,
    )
    candidate_hashes_by_id, proof_records_by_id = monolith_override(
        "_partition_stage_proof_fields", _partition_stage_proof_fields
    )(
        context,
        model,
        parsed_rows,
        staged_rows,
        resource_hash_contract,
        options,
    )
    return LastUpdatedPartitionStage(
        rows=tuple(staged_rows),
        candidate_hashes_by_id=candidate_hashes_by_id,
        resource_hash_contract=resource_hash_contract,
        semantic_projection_as_of=semantic_projection_as_of,
        candidate_proof_records_by_id=proof_records_by_id,
        occurrence_source_fingerprints_by_id=(options.source_fingerprints_by_id),
    )
