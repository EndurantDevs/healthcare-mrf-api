# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Last-updated partition candidate proof verification and staged row streaming."""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from typing import Any

from db.models import ProviderDirectoryDatasetResource, db
from process.importers.provider_directory.acquisition.last_updated_plan import (
    _last_updated_partition_fingerprint_resource_type,
)
from process.importers.provider_directory.acquisition.last_updated_staging import (
    _last_updated_partition_fingerprint_row,
    _last_updated_partition_hash_identity,
    _last_updated_partition_window_proof_hash,
    _partition_occurrence_id,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionProofCounts as LastUpdatedPartitionProofCounts,
)
from process.provider_directory_fetch_types import PaginationCheckpointContext
from process.provider_directory_proof_store import (
    ProviderDirectoryProofStoreError,
    build_dataset_proof_record,
    decode_dataset_proof_record,
    reduce_dataset_proof_records,
)
from process.provider_directory_resource_hash import SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
from process.provider_directory_time_partition import PartitionPlan

__all__ = (
    "_assert_last_updated_partition_candidate_proof",
    "_assert_partition_stream_hashes",
    "_has_invalid_occurrence_ids",
    "_last_updated_partition_candidate_proof_counts",
    "_legacy_partition_candidate_proof_counts",
    "_load_partition_output_batch",
    "_partition_counts_from_row",
    "_partition_output_rows",
    "_partition_stream_expectations",
    "_stream_last_updated_partition_staged_rows",
    "_v4_partition_candidate_hashes",
    "_v4_partition_candidate_proof_counts",
    "_v4_partition_composition_errors",
    "_v4_partition_identity_set",
    "_v4_partition_occurrence_records",
    "_v4_partition_proof_counts",
    "_v4_partition_row_identity",
    "_v4_partition_window_count_error",
)


def _v4_partition_row_identity(
    proof_row: Any,
    pass_number: int,
) -> tuple[str, str, str, str]:
    """Decode one occurrence row's durable planner and source identity."""

    proof_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(proof_row)
    resource_id, window_id, planner_fingerprint = monolith_override(
        "_last_updated_partition_fingerprint_row", _last_updated_partition_fingerprint_row
    )(proof_row)
    proof_payload = proof_row_map.get("payload_json")
    source_fingerprint = (
        monolith_attr("_clean_text")(proof_payload.get("source_fingerprint"))
        if isinstance(proof_payload, Mapping)
        else None
    )
    if not source_fingerprint:
        raise RuntimeError("provider_directory_last_updated_partition_fingerprint_row_invalid")
    if not (re.fullmatch(r"[0-9a-f]{64}", planner_fingerprint) and re.fullmatch(r"[0-9a-f]{64}", source_fingerprint)):
        raise RuntimeError("provider_directory_last_updated_partition_fingerprint_row_invalid")
    if proof_row_map.get("payload_hash") != (
        monolith_override("_last_updated_partition_window_proof_hash", _last_updated_partition_window_proof_hash)(
            "Organization",
            window_id,
            pass_number,
        )
    ):
        raise RuntimeError("provider_directory_last_updated_partition_fingerprint_row_invalid")
    return resource_id, window_id, planner_fingerprint, source_fingerprint


def _v4_partition_identity_set(
    proof_rows: list[Any],
    pass_number: int,
) -> tuple[set[tuple[str, str, str, str]], int]:
    """Return exact occurrence identities and an invalid-row count."""

    identities: set[tuple[str, str, str, str]] = set()
    invalid_count = 0
    for proof_row in proof_rows:
        try:
            identity = monolith_override("_v4_partition_row_identity", _v4_partition_row_identity)(
                proof_row, pass_number
            )
        except RuntimeError:
            invalid_count += 1
            continue
        if identity in identities:
            invalid_count += 1
        identities.add(identity)
    return identities, invalid_count


def _v4_partition_candidate_hashes(
    candidate_rows: list[Any],
) -> tuple[dict[str, str], dict[str, list[Any]], int]:
    """Decode unique retained candidate hashes without overwriting drift."""

    hashes_by_id: dict[str, str] = {}
    proof_records_by_id: dict[str, list[Any]] = {}
    invalid_count = 0
    for candidate_row in candidate_rows:
        candidate_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(candidate_row)
        resource_id = monolith_attr("_clean_text")(candidate_row_map.get("resource_id"))
        payload_hash = monolith_attr("_clean_text")(candidate_row_map.get("payload_hash"))
        payload_by_field = candidate_row_map.get("payload_json")
        if isinstance(payload_by_field, str):
            try:
                payload_by_field = json.loads(payload_by_field)
            except json.JSONDecodeError:
                payload_by_field = None
        if not resource_id or not payload_hash or resource_id in hashes_by_id or not isinstance(payload_by_field, dict):
            invalid_count += 1
            continue
        try:
            monolith_attr("_validated_semantic_dataset_payload")(
                {
                    **candidate_row_map,
                    "payload_json": payload_by_field,
                },
                "Organization",
                monolith_override(
                    "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
                ),
            )
            proof_record = monolith_override("build_dataset_proof_record", build_dataset_proof_record)(
                {
                    **candidate_row_map,
                    "payload_json": payload_by_field,
                },
                monolith_override(
                    "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
                ),
            )
        except (
            ProviderDirectoryProofStoreError,
            RuntimeError,
            ValueError,
        ):
            invalid_count += 1
            continue
        hashes_by_id[resource_id] = payload_hash
        proof_records_by_id[resource_id] = proof_record
    return hashes_by_id, proof_records_by_id, invalid_count


def _v4_partition_occurrence_records(
    proof_rows: list[Any],
) -> tuple[
    dict[str, list[list[Any]]],
    dict[tuple[str, str, str], set[str]],
    int,
]:
    """Decode candidate records and group their bound occurrence IDs."""

    records_by_candidate_id: dict[str, list[list[Any]]] = {}
    ids_by_occurrence_group: dict[tuple[str, str, str], set[str]] = {}
    invalid_count = 0
    for proof_row in proof_rows:
        proof_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(proof_row)
        proof_payload = proof_row_map.get("payload_json")
        if not isinstance(proof_payload, Mapping):
            invalid_count += 1
            continue
        try:
            occurrence_id, window_id, _planner_hash, source_hash = monolith_override(
                "_v4_partition_row_identity", _v4_partition_row_identity
            )(proof_row, 2)
            proof_record = monolith_override("decode_dataset_proof_record", decode_dataset_proof_record)(
                proof_payload.get("candidate_proof_record")
            )
        except ProviderDirectoryProofStoreError, RuntimeError:
            invalid_count += 1
            continue
        candidate_id = monolith_attr("_clean_text")(proof_payload.get("candidate_resource_id"))
        candidate_hash = monolith_attr("_clean_text")(proof_payload.get("candidate_payload_hash"))
        if (
            proof_record[0] != "Organization"
            or not candidate_id
            or proof_record[1] != candidate_id
            or proof_record[2] != candidate_hash
            or proof_record[7]
            != monolith_override(
                "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
            )
        ):
            invalid_count += 1
            continue
        records_by_candidate_id.setdefault(candidate_id, []).append(proof_record)
        ids_by_occurrence_group.setdefault(
            (window_id, candidate_id, source_hash),
            set(),
        ).add(occurrence_id)
    return records_by_candidate_id, ids_by_occurrence_group, invalid_count


def _has_invalid_occurrence_ids(
    ids_by_occurrence_group: Mapping[tuple[str, str, str], set[str]],
) -> bool:
    """Require each multiplicity group to contain exact ordinal identities."""

    for (
        window_id,
        candidate_id,
        source_fingerprint,
    ), occurrence_ids in ids_by_occurrence_group.items():
        expected_ids = {
            monolith_override("_partition_occurrence_id", _partition_occurrence_id)(
                window_id,
                candidate_id,
                source_fingerprint,
                ordinal,
            )
            for ordinal in range(len(occurrence_ids))
        }
        if occurrence_ids != expected_ids:
            return True
    return False


def _v4_partition_composition_errors(
    candidate_records_by_id: Mapping[str, list[Any]],
    records_by_candidate_id: Mapping[str, list[list[Any]]],
) -> int:
    """Count retained proof records that differ from occurrence reduction."""

    invalid_count = 0
    for candidate_id, candidate_record in candidate_records_by_id.items():
        try:
            merged_record, _diagnostics_by_name = monolith_override(
                "reduce_dataset_proof_records", reduce_dataset_proof_records
            )(records_by_candidate_id.get(candidate_id, []))
        except ProviderDirectoryProofStoreError:
            invalid_count += 1
            continue
        if merged_record != candidate_record:
            invalid_count += 1
    return invalid_count


def _v4_partition_window_count_error(
    proof_rows: list[Any],
    expected_window_counts: Mapping[str, int] | None,
) -> int:
    """Bind raw pass-two multiplicity to the exact planner leaf windows."""

    if expected_window_counts is None:
        return 0
    observed_count_by_window: dict[str, int] = {}
    for proof_row in proof_rows:
        try:
            _resource_id, window_id, _planner_hash, _source_hash = monolith_override(
                "_v4_partition_row_identity", _v4_partition_row_identity
            )(proof_row, 2)
        except RuntimeError:
            continue
        observed_count_by_window[window_id] = observed_count_by_window.get(window_id, 0) + 1
    positive_expected_count_by_window = {
        window_id: count for window_id, count in expected_window_counts.items() if count > 0
    }
    return int(observed_count_by_window != positive_expected_count_by_window)


def _v4_partition_proof_counts(
    candidate_rows: list[Any],
    pass1_rows: list[Any],
    proof_rows: list[Any],
    expected_window_counts: Mapping[str, int] | None = None,
) -> LastUpdatedPartitionProofCounts:
    """Validate occurrence proofs against unique retained Organizations."""

    (
        candidate_hashes_by_id,
        candidate_records_by_id,
        invalid_candidate_count,
    ) = monolith_override("_v4_partition_candidate_hashes", _v4_partition_candidate_hashes)(candidate_rows)
    pass1_identities, invalid_pass1_count = monolith_override("_v4_partition_identity_set", _v4_partition_identity_set)(
        pass1_rows,
        1,
    )
    pass2_identities, invalid_pass2_identity_count = monolith_override(
        "_v4_partition_identity_set", _v4_partition_identity_set
    )(proof_rows, 2)
    records_by_candidate_id, occurrence_groups, invalid_record_count = monolith_override(
        "_v4_partition_occurrence_records", _v4_partition_occurrence_records
    )(proof_rows)
    invalid_candidate_count += (
        invalid_pass1_count
        + invalid_pass2_identity_count
        + invalid_record_count
        + int(pass1_identities != pass2_identities)
        + int(monolith_override("_has_invalid_occurrence_ids", _has_invalid_occurrence_ids)(occurrence_groups))
        + monolith_override("_v4_partition_window_count_error", _v4_partition_window_count_error)(
            proof_rows,
            expected_window_counts,
        )
        + monolith_override("_v4_partition_composition_errors", _v4_partition_composition_errors)(
            candidate_records_by_id,
            records_by_candidate_id,
        )
    )
    orphan_candidate_ids = set(records_by_candidate_id) - set(candidate_hashes_by_id)
    return LastUpdatedPartitionProofCounts(
        leaf_count_sum=0,
        pass1_unique=len(pass1_rows),
        pass2_unique=len(proof_rows),
        staged_candidate_count=len(candidate_hashes_by_id),
        invalid_candidate_count=invalid_candidate_count,
        orphan_proof_count=len(orphan_candidate_ids),
        candidate_hashes_by_id=dict(candidate_hashes_by_id),
    )


async def _v4_partition_candidate_proof_counts(
    context: PaginationCheckpointContext,
    resource_type: str,
    expected_window_counts: Mapping[str, int] | None = None,
) -> LastUpdatedPartitionProofCounts:
    """Load raw occurrence proofs and unique retained Organizations."""

    pass1_resource_type = monolith_override(
        "_last_updated_partition_fingerprint_resource_type", _last_updated_partition_fingerprint_resource_type
    )(
        resource_type,
        1,
    )
    pass2_resource_type = monolith_override(
        "_last_updated_partition_fingerprint_resource_type", _last_updated_partition_fingerprint_resource_type
    )(
        resource_type,
        2,
    )
    from process.provider_directory_generic_source_policy import is_source_storage_required

    if is_source_storage_required():
        from process.provider_directory_generic_source_adapters import source_partition_rows

        retained_rows = await source_partition_rows(monolith_module(), context.dataset_id, resource_type)
    else:
        table_ref = monolith_attr("_qt")(
            monolith_attr("_schema")(),
            monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource).__tablename__,
        )
        retained_rows = await monolith_override("db", db).all(
            f"SELECT resource_type, resource_id, payload_hash, payload_json, "
            f"acquired_resource_sha256 "
            f"FROM {table_ref} WHERE dataset_id=:dataset_id "
            "AND resource_type=ANY(CAST(:resource_types AS varchar[])) "
            "ORDER BY resource_type, resource_id;",
            dataset_id=context.dataset_id,
            resource_types=[
                resource_type,
                pass1_resource_type,
                pass2_resource_type,
            ],
        )
    rows_by_resource_type: dict[str, list[Any]] = {}
    for retained_row in retained_rows:
        retained_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(retained_row)
        rows_by_resource_type.setdefault(
            str(retained_row_map.get("resource_type") or ""),
            [],
        ).append(retained_row)
    return monolith_override("_v4_partition_proof_counts", _v4_partition_proof_counts)(
        rows_by_resource_type.get(resource_type, []),
        rows_by_resource_type.get(pass1_resource_type, []),
        rows_by_resource_type.get(pass2_resource_type, []),
        expected_window_counts,
    )


def _partition_counts_from_row(count_row: Any) -> LastUpdatedPartitionProofCounts:
    """Decode one aggregate pre-v4 candidate and twin-pass count row."""

    count_map = monolith_attr("_pagination_checkpoint_row_mapping")(count_row)
    return LastUpdatedPartitionProofCounts(
        leaf_count_sum=0,
        pass1_unique=int(count_map.get("pass1_count") or 0),
        pass2_unique=int(count_map.get("pass2_count") or 0),
        staged_candidate_count=int(count_map.get("candidate_count") or 0),
        invalid_candidate_count=int(count_map.get("invalid_candidate_count") or 0),
        orphan_proof_count=int(count_map.get("orphan_proof_count") or 0),
    )


def _legacy_partition_proof_counts_sql(table_ref: str) -> str:
    return f"""
        SELECT
          (SELECT COUNT(*) FROM {table_ref}
            WHERE dataset_id = :dataset_id AND resource_type = :resource_type) AS candidate_count,
          (SELECT COUNT(*) FROM {table_ref}
            WHERE dataset_id = :dataset_id AND resource_type = :pass1_resource_type) AS pass1_count,
          (SELECT COUNT(*) FROM {table_ref}
            WHERE dataset_id = :dataset_id AND resource_type = :pass2_resource_type) AS pass2_count,
          (SELECT COUNT(*)
             FROM {table_ref} candidate
             LEFT JOIN {table_ref} proof
               ON proof.dataset_id = candidate.dataset_id
              AND proof.resource_type = :pass2_resource_type
              AND proof.resource_id = candidate.resource_id
            WHERE candidate.dataset_id = :dataset_id
              AND candidate.resource_type = :resource_type
              AND (proof.resource_id IS NULL OR
                   proof.payload_json::jsonb ->> 'candidate_payload_hash'
                   IS DISTINCT FROM candidate.payload_hash)) AS invalid_candidate_count,
          (SELECT COUNT(*)
             FROM {table_ref} proof
             LEFT JOIN {table_ref} candidate
               ON candidate.dataset_id = proof.dataset_id
              AND candidate.resource_type = :resource_type
              AND candidate.resource_id = proof.resource_id
            WHERE proof.dataset_id = :dataset_id
              AND proof.resource_type = :pass2_resource_type
              AND candidate.resource_id IS NULL) AS orphan_proof_count;
        """


async def _legacy_partition_candidate_proof_counts(
    context: PaginationCheckpointContext,
    resource_type: str,
) -> LastUpdatedPartitionProofCounts:
    """Count pre-v4 staged candidates and exact twin-pass proof rows."""
    from process.provider_directory_generic_source_policy import is_source_storage_required

    counts_from_row = monolith_override("_partition_counts_from_row", _partition_counts_from_row)
    if is_source_storage_required():
        from process.provider_directory_generic_source_adapters import source_partition_counts

        counts = await source_partition_counts(monolith_module(), context.dataset_id, resource_type)
        return counts_from_row(counts)

    fp_resource_type = monolith_override(
        "_last_updated_partition_fingerprint_resource_type", _last_updated_partition_fingerprint_resource_type
    )
    table_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(),
        monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource).__tablename__,
    )
    count_row = await monolith_override("db", db).first(
        _legacy_partition_proof_counts_sql(table_ref),
        dataset_id=context.dataset_id,
        resource_type=resource_type,
        pass1_resource_type=fp_resource_type(resource_type, 1),
        pass2_resource_type=fp_resource_type(resource_type, 2),
    )
    return counts_from_row(count_row)


async def _last_updated_partition_candidate_proof_counts(
    context: PaginationCheckpointContext,
    resource_type: str,
    resource_hash_contract: str | None = None,
    partition_plan: PartitionPlan | None = None,
) -> LastUpdatedPartitionProofCounts:
    """Count staged candidates and both immutable pass proofs."""
    if resource_type == "Organization" and resource_hash_contract == monolith_override(
        "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
    ):
        return await monolith_override("_v4_partition_candidate_proof_counts", _v4_partition_candidate_proof_counts)(
            context,
            resource_type,
            (
                {window.window_id: int(window.count or 0) for window in partition_plan.leaf_windows()}
                if partition_plan is not None
                else None
            ),
        )
    return await monolith_override(
        "_legacy_partition_candidate_proof_counts", _legacy_partition_candidate_proof_counts
    )(
        context,
        resource_type,
    )


async def _assert_last_updated_partition_candidate_proof(
    context: PaginationCheckpointContext,
    resource_type: str,
    plan: PartitionPlan,
    resource_hash_contract: str | None = None,
) -> LastUpdatedPartitionProofCounts:
    """Require exact candidate/proof counts and immutable payload hashes."""
    expected_count = sum(window.count or 0 for window in plan.leaf_windows())
    observed_counts = await monolith_override(
        "_last_updated_partition_candidate_proof_counts", _last_updated_partition_candidate_proof_counts
    )(
        context,
        resource_type,
        resource_hash_contract,
        plan,
    )
    proof_counts = replace(observed_counts, leaf_count_sum=expected_count)
    is_v4_organization = bool(
        resource_type == "Organization"
        and resource_hash_contract
        == monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)
    )
    if (
        (not is_v4_organization and proof_counts.staged_candidate_count != expected_count)
        or proof_counts.pass1_unique != expected_count
        or proof_counts.pass2_unique != expected_count
        or proof_counts.invalid_candidate_count
        or proof_counts.orphan_proof_count
    ):
        raise RuntimeError("provider_directory_last_updated_partition_staged_dataset_mismatch")
    return proof_counts


def _partition_output_rows(
    staged_row_batch: list[Any],
    source_record: dict[str, Any],
    run_id: str,
) -> list[dict[str, Any]]:
    observed_at = monolith_attr("_now")()
    output_rows: list[dict[str, Any]] = []
    for staged_row in staged_row_batch:
        staged_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(staged_row)
        current_resource_id = monolith_attr("_clean_text")(staged_row_map.get("resource_id"))
        canonical_payload = staged_row_map.get("payload_json")
        if not current_resource_id or not isinstance(canonical_payload, dict):
            raise RuntimeError("provider_directory_last_updated_partition_staged_dataset_invalid")
        output_rows.append(
            {
                **canonical_payload,
                "source_id": source_record["source_id"],
                "resource_id": current_resource_id,
                "last_seen_run_id": run_id,
                "observed_at": observed_at,
                "updated_at": observed_at,
            }
        )
    return output_rows


async def _load_partition_output_batch(
    context: PaginationCheckpointContext,
    resource_type: str,
    after_resource_id: str,
    row_batch_size: int,
) -> list[Any]:
    """Load one stable keyset batch from the verified retained dataset."""

    return await monolith_override("db", db).all(
        f"""
        SELECT resource_id, payload_hash, payload_json,
               acquired_resource_sha256
          FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource).__tablename__)}
         WHERE dataset_id = :dataset_id
           AND resource_type = :resource_type
           AND resource_id > :after_resource_id
         ORDER BY resource_id
         LIMIT :batch_size;
        """,
        dataset_id=context.dataset_id,
        resource_type=resource_type,
        after_resource_id=after_resource_id,
        batch_size=max(1, row_batch_size),
    )


def _assert_partition_stream_hashes(
    staged_row_batch: list[Any],
    expected_hash_by_id: Mapping[str, str],
    resource_type: str,
    resource_hash_contract: str,
) -> None:
    """Revalidate each retained row immediately before compatibility output."""

    for staged_row in staged_row_batch:
        staged_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(staged_row)
        resource_id = monolith_attr("_clean_text")(staged_row_map.get("resource_id"))
        try:
            monolith_attr("_validated_semantic_dataset_payload")(
                staged_row_map,
                resource_type,
                resource_hash_contract,
            )
        except (RuntimeError, ValueError) as exc:
            raise RuntimeError("provider_directory_last_updated_partition_stream_payload_mismatch") from exc
        if not resource_id or staged_row_map.get("payload_hash") != expected_hash_by_id.get(resource_id):
            raise RuntimeError("provider_directory_last_updated_partition_stream_payload_mismatch")


async def _partition_stream_expectations(
    context: PaginationCheckpointContext,
    source_record: dict[str, Any],
    resource_type: str,
    plan: PartitionPlan,
) -> tuple[str, dict[str, str] | None, int]:
    """Return the verified hash contract, candidate hashes, and row count."""

    resource_hash_contract, _semantic_projection_as_of = monolith_override(
        "_last_updated_partition_hash_identity", _last_updated_partition_hash_identity
    )(source_record)
    proof_counts = await monolith_override(
        "_assert_last_updated_partition_candidate_proof", _assert_last_updated_partition_candidate_proof
    )(
        context,
        resource_type,
        plan,
        resource_hash_contract,
    )
    expected_count = (
        proof_counts.staged_candidate_count
        if resource_type == "Organization"
        and resource_hash_contract
        == monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)
        else proof_counts.leaf_count_sum
    )
    return (
        resource_hash_contract,
        proof_counts.candidate_hashes_by_id,
        expected_count,
    )


async def _stream_last_updated_partition_staged_rows(
    context: PaginationCheckpointContext,
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    plan: PartitionPlan,
    *,
    run_id: str,
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]],
    row_batch_size: int,
) -> tuple[int, int]:
    """Verify proof, then keyset-stream staged rows to the normal writer."""
    (
        resource_hash_contract,
        candidate_hashes_by_id,
        expected_count,
    ) = await monolith_override("_partition_stream_expectations", _partition_stream_expectations)(
        context,
        source_record,
        resource_type,
        plan,
    )
    written_count = 0
    streamed_count = 0
    after_resource_id = ""
    while True:
        staged_row_batch = await monolith_override("_load_partition_output_batch", _load_partition_output_batch)(
            context,
            resource_type,
            after_resource_id,
            row_batch_size,
        )
        if not staged_row_batch:
            break
        if candidate_hashes_by_id is not None:
            monolith_override("_assert_partition_stream_hashes", _assert_partition_stream_hashes)(
                staged_row_batch,
                candidate_hashes_by_id,
                resource_type,
                resource_hash_contract,
            )
        output_rows = monolith_override("_partition_output_rows", _partition_output_rows)(
            staged_row_batch,
            source_record,
            run_id,
        )
        written_count += await row_batch_handler(model, output_rows)
        streamed_count += len(output_rows)
        after_resource_id = output_rows[-1]["resource_id"]
    if streamed_count != expected_count:
        raise RuntimeError("provider_directory_last_updated_partition_stream_count_mismatch")
    return streamed_count, written_count
