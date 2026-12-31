# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Endpoint dataset content proofs, UHC canonical summary validation, and source summaries."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from db.models import ProviderDirectoryDatasetResource, ProviderDirectoryEndpointDataset
from db.plan_release_storage import storage_relation
from process import provider_directory_import_completion as import_completion_policy
from process import provider_directory_stage2_progress as stage2_progress
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES as DEFAULT_RESOURCES
from process.importers.provider_directory.pagination import EndpointDatasetCandidate as EndpointDatasetCandidate
from process.importers.provider_directory.pagination import EndpointDatasetContentProof as EndpointDatasetContentProof
from process.importers.provider_directory.pagination import (
    _sanitized_resource_diagnostics as _sanitized_resource_diagnostics,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale as ProviderDirectoryArtifactBuildStale,
)
from process.importers.provider_directory.publication import _stable_identity_json as _stable_identity_json
from process.provider_directory_fhir_subset_completion import SERVER_ISSUED_SUBSET_REQUIRED_VERSION
from process.provider_directory_fhir_subset_completion import canonical_payload_sha256 as subset_payload_sha256
from process.provider_directory_proof_store import build_stored_dataset_proof
from process.provider_directory_resource_hash import (
    RESOURCE_HASH_CONTRACTS,
    is_resource_payload_hash_match,
    is_semantic_resource_hash_contract,
    resource_content_hash_payload,
    resource_payload_sha256_for_contract,
)
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_FIELDS,
    SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID,
    ProviderDirectorySourceSummaryBinding,
    build_source_summary,
)
from process.provider_directory_source_summary_sql import source_summary_metrics_sql
from process.uhc_canonical_proof import (
    UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY,
    UhcCanonicalProofError,
    validate_uhc_canonical_content_proof,
)
from process.uhc_provider_quarantine_contract import UhcProviderQuarantineError, provider_quarantine_rejected_totals
from process.uhc_retained_summary_contract import (
    UHC_RETAINED_SOURCE_ID,
    UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY,
    UhcRetainedDatasetError,
    validate_uhc_summary_input,
)

__all__ = (
    "_UHC_CANONICAL_COUNT_FIELDS",
    "_acquiring_uhc_metadata",
    "_assert_candidate_semantic_content_proof",
    "_assert_endpoint_dataset_resource_payload_hash",
    "_assert_uhc_canonical_summary_counts",
    "_assert_uhc_relationship_summary_counts",
    "_build_endpoint_dataset_source_summary",
    "_build_uhc_endpoint_summary",
    "_candidate_content_proof_from_stored",
    "_candidate_endpoint_dataset_content_proof",
    "_completed_endpoint_dataset_content_proof",
    "_endpoint_dataset_content_hash",
    "_endpoint_dataset_content_page",
    "_endpoint_dataset_content_proof",
    "_endpoint_dataset_hash_identity",
    "_endpoint_dataset_hash_page_sql",
    "_endpoint_dataset_publication_metadata",
    "_endpoint_dataset_source_summary",
    "_endpoint_dataset_source_summary_metrics_sql",
    "_expected_uhc_resource_count",
    "_is_endpoint_dataset_publishable",
    "_mark_endpoint_dataset_candidate",
    "_outcome_resource_count_proof",
    "_source_summary_counts",
    "_source_summary_metric_count",
    "_source_summary_relation_edge_count",
    "_stored_candidate_content_proof",
    "_subset_acquired_page_sql",
    "_subset_acquired_resource_hashes",
    "_uhc_candidate_content_proof",
    "_uhc_candidate_summary_input",
    "_uhc_endpoint_dataset_source_summary",
    "_uhc_summary_category_counts",
    "_uhc_summary_mapping",
    "_update_subset_acquired_hash",
    "_validated_uhc_canonical_counts",
    "_validated_uhc_drop_counts",
    "_validated_uhc_summary_count_inputs",
)


def _endpoint_dataset_publication_metadata(
    candidate: EndpointDatasetCandidate,
    diagnostics: dict[str, dict[str, Any]],
    **extra: Any,
) -> dict[str, Any]:
    if "network_bindings" in extra:
        raise ValueError("provider_directory_registry_network_metadata_invalid")
    stored_diagnostics = monolith_override("_sanitized_resource_diagnostics", _sanitized_resource_diagnostics)(
        diagnostics
    )
    metadata = {
        **monolith_attr("_endpoint_dataset_candidate_metadata")(candidate),
        "resource_diagnostics": stored_diagnostics,
        "reused_from_checkpoint": candidate.reused_from_checkpoint,
        **extra,
    }
    from process.provider_directory_network_snapshot_scope import publication_scope_metadata

    metadata.update(publication_scope_metadata(diagnostics))
    metadata["completion_proof_v1"] = {
        "acquisition_root_run_id": candidate.acquisition_root_run_id,
        "terminal_run_id": candidate.import_run_id,
        "source_ids": list(candidate.source_ids),
        "selected_resources": list(candidate.selected_resources),
        "resource_diagnostics": stored_diagnostics,
        **(
            {monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY"): (candidate.semantic_projection_as_of)}
            if candidate.semantic_projection_as_of is not None
            else {}
        ),
        **(
            {
                monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"): (candidate.verification_campaign_id),
                monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"): (candidate.verification_source_scope_hash),
            }
            if candidate.verification_campaign_id or candidate.verification_source_scope_hash
            else {}
        ),
    }
    return metadata


def _is_endpoint_dataset_publishable(
    candidate: EndpointDatasetCandidate,
    diagnostics: dict[str, dict[str, Any]],
) -> bool:
    return monolith_override("import_completion_policy", import_completion_policy).is_publishable(
        monolith_module(), candidate, diagnostics
    )


async def _mark_endpoint_dataset_candidate(
    candidate: EndpointDatasetCandidate,
    status: str,
    diagnostics: dict[str, dict[str, Any]],
    *,
    error: str | None = None,
) -> None:
    metadata = monolith_override("_endpoint_dataset_publication_metadata", _endpoint_dataset_publication_metadata)(
        candidate,
        diagnostics,
        **({"error": error} if error else {}),
    )
    from process.provider_directory_source_failure_control import mark_source_candidate

    await mark_source_candidate(monolith_module(), candidate, status, metadata)


def _endpoint_dataset_hash_identity(resource_row: Any) -> tuple[str, str, str]:
    resource_map = monolith_attr("_pagination_checkpoint_row_mapping")(resource_row)
    return (
        monolith_attr("_clean_text")(resource_map.get("resource_type")) or "",
        monolith_attr("_clean_text")(resource_map.get("resource_id")) or "",
        monolith_attr("_clean_text")(resource_map.get("payload_hash")) or "",
    )


def _endpoint_dataset_hash_page_sql(
    has_cursor: bool,
    *,
    include_payload_json: bool = False,
    resource_relation: tuple[str, str] | None = None,
) -> str:
    cursor_filter = ""
    if has_cursor:
        cursor_filter = """
           AND (resource_type COLLATE "C", resource_id COLLATE "C") >
               (:after_resource_type, :after_resource_id)
        """
    payload_projection = (
        ", CAST(payload_json AS text) AS payload_json_text, acquired_resource_sha256" if include_payload_json else ""
    )
    relation = (
        monolith_attr("_qt")(
            monolith_attr("_schema")(),
            monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource).__tablename__,
        )
        if resource_relation is None
        else monolith_override("storage_relation", storage_relation)(*resource_relation)
    )
    return f"""
        SELECT resource_type, resource_id, payload_hash{payload_projection}
          FROM {relation}
         WHERE dataset_id = :dataset_id
           AND resource_type NOT LIKE 'LU:%:pass:%'
           {cursor_filter}
         ORDER BY resource_type COLLATE "C", resource_id COLLATE "C"
         LIMIT :batch_size;
    """


async def _endpoint_dataset_content_proof(
    connection: Any,
    dataset_id: str,
    resource_types: tuple[str, ...] = (),
    *,
    verify_payload_hashes: bool = False,
    resource_hash_contract: str | None = None,
    resource_relation: tuple[str, str] | None = None,
) -> EndpointDatasetContentProof:
    """Hash an ordered dataset and each resource family with bounded pages."""
    from process.provider_directory_content_proof import endpoint_dataset_content_proof

    return await endpoint_dataset_content_proof(
        monolith_module(),
        connection,
        dataset_id,
        resource_types,
        verify_payload_hashes=verify_payload_hashes,
        resource_hash_contract=resource_hash_contract,
        resource_relation=resource_relation,
    )


async def _endpoint_dataset_content_page(
    connection: Any,
    dataset_id: str,
    batch_size: int,
    after_resource_type: str | None,
    after_resource_id: str | None,
    *,
    include_payload_json: bool,
    resource_relation: tuple[str, str] | None = None,
) -> list[Any]:
    """Read one stable ordered page for the immutable content proof."""
    query_params_by_name: dict[str, Any] = {
        "dataset_id": dataset_id,
        "batch_size": batch_size,
    }
    has_cursor = after_resource_type is not None
    if has_cursor:
        query_params_by_name.update(
            after_resource_type=after_resource_type,
            after_resource_id=after_resource_id,
        )
    return await connection.all(
        monolith_override("_endpoint_dataset_hash_page_sql", _endpoint_dataset_hash_page_sql)(
            has_cursor,
            include_payload_json=include_payload_json,
            resource_relation=resource_relation,
        ),
        **query_params_by_name,
    )


def _assert_endpoint_dataset_resource_payload_hash(
    resource_row: Any,
    *,
    resource_hash_contract: str | None = None,
) -> None:
    resource_map = monolith_attr("_pagination_checkpoint_row_mapping")(resource_row)
    raw_payload = resource_map.get("payload_json")
    try:
        if "payload_json_text" in resource_map:
            stored_text = resource_map["payload_json_text"]
            raw_payload = json.loads(stored_text) if isinstance(stored_text, str) else None
        if isinstance(raw_payload, str):
            raw_payload = json.loads(raw_payload)
    except json.JSONDecodeError as exc:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_endpoint_dataset_payload_invalid"
        ) from exc
    if not isinstance(raw_payload, dict):
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_endpoint_dataset_payload_invalid"
        )
    acquired_resource_sha256 = resource_map.get("acquired_resource_sha256")
    resource_type = monolith_attr("_clean_text")(resource_map.get("resource_type"))
    stored_hash = monolith_attr("_clean_text")(resource_map.get("payload_hash"))
    if acquired_resource_sha256 is not None:
        is_payload_hash_match = (
            monolith_override("subset_payload_sha256", subset_payload_sha256)(
                monolith_override("resource_content_hash_payload", resource_content_hash_payload)(raw_payload)
            )
            == stored_hash
        )
    elif resource_hash_contract is not None:
        if resource_hash_contract not in monolith_override("RESOURCE_HASH_CONTRACTS", RESOURCE_HASH_CONTRACTS):
            raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
                "provider_directory_resource_hash_contract_invalid"
            )
        is_payload_hash_match = (
            monolith_override("resource_payload_sha256_for_contract", resource_payload_sha256_for_contract)(
                raw_payload,
                resource_hash_contract,
                resource_type=resource_type,
            )
            == stored_hash
        )
    else:
        is_payload_hash_match = monolith_override("is_resource_payload_hash_match", is_resource_payload_hash_match)(
            raw_payload,
            stored_hash,
            resource_type,
        )
    if not is_payload_hash_match:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_endpoint_dataset_payload_hash_mismatch"
        )


def _completed_endpoint_dataset_content_proof(
    content_hash: Any,
    resource_count: int,
    resource_hasher_by_type: dict[str, Any],
    resource_count_by_type: dict[str, int],
) -> EndpointDatasetContentProof:
    return monolith_override("EndpointDatasetContentProof", EndpointDatasetContentProof)(
        dataset_hash=content_hash.hexdigest(),
        resource_count=resource_count,
        resource_hashes={
            resource_type: resource_hasher_by_type[resource_type].hexdigest()
            for resource_type in sorted(resource_hasher_by_type)
        },
        resource_counts={
            resource_type: resource_count_by_type[resource_type] for resource_type in sorted(resource_count_by_type)
        },
    )


async def _endpoint_dataset_content_hash(
    connection: Any,
    dataset_id: str,
) -> tuple[str, int]:
    """Retain the established aggregate-hash interface."""
    content_proof = await monolith_override("_endpoint_dataset_content_proof", _endpoint_dataset_content_proof)(
        connection, dataset_id
    )
    return content_proof.dataset_hash, content_proof.resource_count


async def _acquiring_uhc_metadata(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    metadata_record = await connection.first(
        f"""
        SELECT publication_metadata_json
          FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__)}
         WHERE dataset_id = :dataset_id
           AND endpoint_id = :endpoint_id
           AND acquisition_root_run_id IS NOT DISTINCT FROM
               :acquisition_root_run_id
           AND status = :acquiring_status
           AND is_current = false;
        """,
        dataset_id=candidate.dataset_id,
        endpoint_id=candidate.endpoint_id,
        acquisition_root_run_id=candidate.acquisition_root_run_id,
        acquiring_status=monolith_attr("ENDPOINT_DATASET_ACQUIRING"),
    )
    return monolith_attr("_json_object")(
        monolith_attr("_pagination_checkpoint_row_mapping")(metadata_record).get("publication_metadata_json")
    )


async def _uhc_candidate_content_proof(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> EndpointDatasetContentProof | None:
    """Return the retained canonical proof only for the legacy source."""

    if candidate.source_ids != (monolith_override("UHC_RETAINED_SOURCE_ID", UHC_RETAINED_SOURCE_ID),):
        return None
    metadata = await monolith_override("_acquiring_uhc_metadata", _acquiring_uhc_metadata)(connection, candidate)
    uhc_canonical_err_cls = monolith_override("UhcCanonicalProofError", UhcCanonicalProofError)
    try:
        uhc_proof = monolith_override("validate_uhc_canonical_content_proof", validate_uhc_canonical_content_proof)(
            metadata.get(
                monolith_override("UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY", UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY)
            ),
            dataset_id=candidate.dataset_id,
            endpoint_id=candidate.endpoint_id,
            acquisition_root_run_id=candidate.acquisition_root_run_id or "",
        )
    except uhc_canonical_err_cls as error:
        raise RuntimeError("provider_directory_uhc_canonical_proof_invalid") from error
    if tuple(sorted(uhc_proof["resource_counts"])) != candidate.selected_resources:
        raise RuntimeError("provider_directory_uhc_canonical_proof_scope_changed")
    return monolith_override("EndpointDatasetContentProof", EndpointDatasetContentProof)(
        dataset_hash=uhc_proof["dataset_hash"],
        resource_count=uhc_proof["resource_count"],
        resource_hashes=dict(uhc_proof["resource_hashes"]),
        resource_counts=dict(uhc_proof["resource_counts"]),
    )


async def _stored_candidate_content_proof(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    acquisition_root_run_id: str,
) -> Any:
    """Compact oversized shard sets before loading one sealed candidate proof."""
    from process.provider_directory_proof_compaction import build_compacted_stored_dataset_proof

    return await build_compacted_stored_dataset_proof(
        connection,
        monolith_attr("_schema")(),
        candidate=candidate,
        acquisition_root_run_id=acquisition_root_run_id,
        proof_resource_scope=monolith_attr("_candidate_proof_resource_scope")(candidate),
        proof_builder=monolith_override("build_stored_dataset_proof", build_stored_dataset_proof),
    )


async def _assert_candidate_semantic_content_proof(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    stored_proof: Any,
) -> None:
    """Require v3 shard and retained-row proofs to match exactly."""

    if not monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        candidate.resource_hash_contract
    ):
        return
    content_resource_scope = monolith_attr("_candidate_proof_resource_scope")(candidate) or candidate.selected_resources
    async with monolith_override("stage2_progress", stage2_progress).track_stage2_step(
        "content_proof", candidate.dataset_id, monolith_logger()
    ):
        direct_content_proof = await monolith_override(
            "_endpoint_dataset_content_proof", _endpoint_dataset_content_proof
        )(
            connection,
            candidate.dataset_id,
            content_resource_scope,
            verify_payload_hashes=True,
            resource_hash_contract=candidate.resource_hash_contract,
        )
    direct_identity = (
        direct_content_proof.dataset_hash,
        direct_content_proof.resource_count,
        direct_content_proof.resource_hashes,
        direct_content_proof.resource_counts,
    )
    stored_identity = (
        stored_proof.dataset_hash,
        stored_proof.resource_count,
        stored_proof.resource_hashes,
        stored_proof.resource_counts,
    )
    if direct_identity != stored_identity:
        raise RuntimeError("provider_directory_semantic_content_proof_mismatch")


def _candidate_content_proof_from_stored(
    stored_proof: Any,
) -> EndpointDatasetContentProof:
    """Project a sealed shard proof into the importer proof value."""

    return monolith_override("EndpointDatasetContentProof", EndpointDatasetContentProof)(
        dataset_hash=stored_proof.dataset_hash,
        resource_count=stored_proof.resource_count,
        resource_hashes=stored_proof.resource_hashes,
        resource_counts=stored_proof.resource_counts,
        source_metrics=stored_proof.source_metrics,
        proof_metadata=stored_proof.metadata,
    )


async def _candidate_endpoint_dataset_content_proof(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> EndpointDatasetContentProof:
    """Build the stored projected and raw-resource content commitments."""

    retained_content_proof = await monolith_override("_uhc_candidate_content_proof", _uhc_candidate_content_proof)(
        connection,
        candidate,
    )
    if retained_content_proof is not None:
        return retained_content_proof
    acquisition_root_run_id = monolith_attr("_clean_text")(candidate.acquisition_root_run_id)
    if acquisition_root_run_id is None:
        raise RuntimeError("provider_directory_content_proof_acquisition_root_required")
    stored_proof = await monolith_override("_stored_candidate_content_proof", _stored_candidate_content_proof)(
        connection,
        candidate,
        acquisition_root_run_id,
    )
    await monolith_override("_assert_candidate_semantic_content_proof", _assert_candidate_semantic_content_proof)(
        connection,
        candidate,
        stored_proof,
    )
    content_proof = monolith_override("_candidate_content_proof_from_stored", _candidate_content_proof_from_stored)(
        stored_proof
    )
    if candidate.completion_proof_required_version != (
        monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
    ):
        return content_proof
    acquired_resource_hashes = await monolith_override(
        "_subset_acquired_resource_hashes", _subset_acquired_resource_hashes
    )(
        connection,
        candidate,
        content_proof.resource_counts,
    )
    return replace(
        content_proof,
        acquired_resource_hashes=acquired_resource_hashes,
    )


async def _subset_acquired_resource_hashes(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    expected_count_by_type: dict[str, int],
    *,
    resource_relation: tuple[str, str] | None = None,
) -> dict[str, str]:
    """Hash ordered raw-resource digests without retaining private transport data."""

    hasher_by_type = {resource_type: hashlib.sha256(b"[") for resource_type in candidate.selected_resources}
    count_by_type = dict.fromkeys(candidate.selected_resources, 0)
    after_resource_type: str | None = None
    after_resource_id: str | None = None
    batch_size = max(1, monolith_attr("ENDPOINT_DATASET_HASH_BATCH_SIZE"))
    while True:
        query_params_by_name: dict[str, Any] = {
            "dataset_id": candidate.dataset_id,
            "resource_types": list(candidate.selected_resources),
            "batch_size": batch_size,
        }
        has_cursor = after_resource_type is not None
        if has_cursor:
            query_params_by_name.update(
                after_resource_type=after_resource_type,
                after_resource_id=after_resource_id,
            )
        acquired_resource_rows = await connection.all(
            monolith_override("_subset_acquired_page_sql", _subset_acquired_page_sql)(
                has_cursor, resource_relation=resource_relation
            ),
            **query_params_by_name,
        )
        if not acquired_resource_rows:
            break
        for row_number, acquired_resource_row in enumerate(acquired_resource_rows, 1):
            after_resource_type, after_resource_id = monolith_override(
                "_update_subset_acquired_hash", _update_subset_acquired_hash
            )(acquired_resource_row, hasher_by_type, count_by_type)
            if row_number % 256 == 0:
                await monolith_override("asyncio", asyncio).sleep(0)
        if len(acquired_resource_rows) < batch_size:
            break
    if any(
        count_by_type[resource_type] != expected_count_by_type.get(resource_type)
        for resource_type in candidate.selected_resources
    ):
        raise RuntimeError("provider_directory_subset_acquired_content_count_mismatch")
    for hasher in hasher_by_type.values():
        hasher.update(b"]")
    return {resource_type: hasher_by_type[resource_type].hexdigest() for resource_type in sorted(hasher_by_type)}


def _update_subset_acquired_hash(
    acquired_resource_row: Any,
    hasher_by_type: dict[str, Any],
    count_by_type: dict[str, int],
) -> tuple[str, str]:
    """Validate and hash one acquired digest, returning its raw cursor."""

    row_map = monolith_attr("_pagination_checkpoint_row_mapping")(acquired_resource_row)
    raw_resource_type = row_map.get("resource_type")
    raw_resource_id = row_map.get("resource_id")
    resource_type = monolith_attr("_clean_text")(raw_resource_type)
    resource_id = monolith_attr("_clean_text")(raw_resource_id)
    acquired_sha256 = monolith_attr("_clean_text")(row_map.get("acquired_resource_sha256"))
    if (
        resource_type not in hasher_by_type
        or resource_id is None
        or acquired_sha256 is None
        or re.fullmatch(r"[0-9a-f]{64}", acquired_sha256) is None
    ):
        raise RuntimeError("provider_directory_subset_acquired_content_invalid")
    hasher = hasher_by_type[resource_type]
    if count_by_type[resource_type]:
        hasher.update(b",")
    hasher.update(
        monolith_override("_stable_identity_json", _stable_identity_json)(
            {"resource_id": resource_id, "sha256": acquired_sha256}
        ).encode("utf-8")
    )
    count_by_type[resource_type] += 1
    return raw_resource_type, raw_resource_id


def _subset_acquired_page_sql(has_cursor: bool, *, resource_relation: tuple[str, str] | None = None) -> str:
    """Render one bounded composite-key page for acquired digests."""

    cursor_filter = (
        """
           AND (resource_type COLLATE "C", resource_id COLLATE "C") >
               (:after_resource_type, :after_resource_id)
        """
        if has_cursor
        else ""
    )
    relation = (
        monolith_attr("_qt")(
            monolith_attr("_schema")(),
            monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource).__tablename__,
        )
        if resource_relation is None
        else monolith_override("storage_relation", storage_relation)(*resource_relation)
    )
    return f"""
        SELECT resource_type, resource_id,
               acquired_resource_sha256
          FROM {relation}
         WHERE dataset_id = :dataset_id
           AND resource_type = ANY(CAST(:resource_types AS varchar[]))
           {cursor_filter}
         ORDER BY resource_type COLLATE "C", resource_id COLLATE "C"
         LIMIT :batch_size;
    """


def _outcome_resource_count_proof(
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
) -> dict[str, Any]:
    """Bind exact per-family counts to one immutable dataset proof."""
    selected_resources = tuple(sorted(candidate.selected_resources))
    resource_count_by_type = dict(sorted(content_proof.resource_counts.items()))
    if (
        not set(selected_resources).issubset(resource_count_by_type)
        or not set(resource_count_by_type).issubset(monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES))
        or any(
            isinstance(count, bool) or not isinstance(count, int) or count < 0
            for count in resource_count_by_type.values()
        )
        or sum(resource_count_by_type.values()) != content_proof.resource_count
    ):
        raise RuntimeError("provider_directory_outcome_resource_count_proof_invalid")
    return {
        "complete": True,
        "version": 1,
        "dataset_id": candidate.dataset_id,
        "endpoint_id": candidate.endpoint_id,
        "acquisition_root_run_id": candidate.acquisition_root_run_id,
        "dataset_hash": content_proof.dataset_hash,
        "source_ids": list(candidate.source_ids),
        "selected_resources": list(candidate.selected_resources),
        "resource_count": content_proof.resource_count,
        "resource_counts": resource_count_by_type,
    }


def _endpoint_dataset_source_summary_metrics_sql() -> str:
    """Aggregate display metrics once from the immutable dataset payload."""
    return monolith_override("source_summary_metrics_sql", source_summary_metrics_sql)(
        monolith_attr("_qt")(
            monolith_attr("_schema")(),
            monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource).__tablename__,
        )
    )


def _source_summary_metric_count(
    metric_row: dict[str, Any],
    field_name: str,
) -> int:
    metric_value = metric_row.get(field_name)
    if isinstance(metric_value, bool) or not isinstance(metric_value, int) or metric_value < 0:
        raise RuntimeError(f"provider_directory_source_summary_{field_name}_invalid")
    return metric_value


def _source_summary_relation_edge_count(
    relation_proof_by_name: dict[str, dict[str, Any]],
    metadata_key: str,
) -> int:
    relation_proof = relation_proof_by_name.get(metadata_key)
    if not isinstance(relation_proof, dict) or relation_proof.get("complete") is not True:
        raise RuntimeError("provider_directory_source_summary_relation_proof_missing")
    edge_count = relation_proof.get("edge_count")
    if isinstance(edge_count, bool) or not isinstance(edge_count, int) or edge_count < 0:
        raise RuntimeError("provider_directory_source_summary_relation_count_invalid")
    return edge_count


def _source_summary_counts(
    content_proof: EndpointDatasetContentProof,
    relation_proof_by_name: dict[str, dict[str, Any]],
    metric_row: dict[str, Any],
) -> dict[str, int]:
    return {
        "individual_practitioners": content_proof.resource_counts.get("Practitioner", 0),
        "organization_resources": content_proof.resource_counts.get("Organization", 0),
        "practitioner_role_resources": content_proof.resource_counts.get("PractitionerRole", 0),
        "network_plan_links": monolith_override(
            "_source_summary_relation_edge_count", _source_summary_relation_edge_count
        )(
            relation_proof_by_name,
            monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY"),
        ),
        "organization_affiliation_links": (
            monolith_override("_source_summary_relation_edge_count", _source_summary_relation_edge_count)(
                relation_proof_by_name,
                monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY"),
            )
        ),
        **{
            field_name: monolith_override("_source_summary_metric_count", _source_summary_metric_count)(
                metric_row, field_name
            )
            for field_name in (
                "distinct_npis",
                "address_records",
                "addressed_locations",
                "geocoded_locations",
            )
        },
    }


def _build_endpoint_dataset_source_summary(
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
    count_by_field: dict[str, int],
    acquisition_root_run_id: str,
) -> dict[str, Any]:
    return monolith_override("build_source_summary", build_source_summary)(
        binding=monolith_override("ProviderDirectorySourceSummaryBinding", ProviderDirectorySourceSummaryBinding)(
            dataset_id=candidate.dataset_id,
            endpoint_id=candidate.endpoint_id,
            acquisition_root_run_id=acquisition_root_run_id,
            dataset_hash=content_proof.dataset_hash,
        ),
        source_ids=candidate.source_ids,
        selected_resources=candidate.selected_resources,
        count_by_resource=content_proof.resource_counts,
        hash_by_resource=content_proof.resource_hashes,
        count_by_field=count_by_field,
        count_by_category={
            "intentional_drop_counts": {},
            "unknown_field_counts": {},
        },
        identity_by_field={
            "semantic_contract_id": (monolith_attr("PROVIDER_DIRECTORY_FHIR_SOURCE_SUMMARY_SEMANTIC_CONTRACT_ID"))
        },
    )


def _expected_uhc_resource_count(
    count_by_field: Mapping[str, int],
    intentional_drop_count_by_field: Mapping[str, int],
    count_field: str,
    drop_field: str,
    rejected_count: int,
) -> int:
    return count_by_field[count_field] - int(intentional_drop_count_by_field.get(drop_field, 0)) - rejected_count


def _assert_uhc_relationship_summary_counts(
    resource_count_by_type: Mapping[str, int],
    count_by_field: Mapping[str, int],
    intentional_drop_count_by_field: Mapping[str, int],
    rejected_totals: Mapping[str, int],
) -> None:
    membership_count = (
        count_by_field["raw_provider_plan_rows"]
        - rejected_totals["provider_plan_rows"]
        - int(intentional_drop_count_by_field.get("ifp_unpaired_retained_only_provider_plan_rows", 0))
    )
    role_and_affiliation_count = resource_count_by_type.get("PractitionerRole", 0) + resource_count_by_type.get(
        "OrganizationAffiliation", 0
    )
    plan_count = count_by_field["membership_plan_key_count"] + count_by_field["orphan_plan_detail_count"]
    if role_and_affiliation_count != membership_count or resource_count_by_type.get("InsurancePlan", 0) != plan_count:
        raise RuntimeError("provider_directory_uhc_canonical_relationship_counts_inconsistent")


_UHC_CANONICAL_COUNT_FIELDS = (
    "raw_individual_records",
    "raw_facility_records",
    "raw_address_rows",
    "raw_provider_plan_rows",
    "invalid_npi_count",
    "membership_plan_key_count",
    "orphan_plan_detail_count",
)


def _uhc_summary_mapping(value: Any, error_code: str) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise RuntimeError(error_code)
    try:
        return dict(value)
    except (KeyError, TypeError, ValueError) as error:
        raise RuntimeError(error_code) from error


def _validated_uhc_canonical_counts(
    count_by_field: Mapping[str, Any],
) -> dict[str, int]:
    count_map = monolith_override("_uhc_summary_mapping", _uhc_summary_mapping)(
        count_by_field,
        "provider_directory_uhc_summary_count_scope_invalid",
    )
    if any(
        isinstance(count_map.get(field_name), bool)
        or not isinstance(count_map.get(field_name), int)
        or count_map[field_name] < 0
        for field_name in monolith_override("_UHC_CANONICAL_COUNT_FIELDS", _UHC_CANONICAL_COUNT_FIELDS)
    ):
        raise RuntimeError("provider_directory_uhc_summary_count_scope_invalid")
    return count_map


def _validated_uhc_drop_counts(
    intentional_drop_counts: Mapping[str, Any],
) -> dict[str, int]:
    drop_map = monolith_override("_uhc_summary_mapping", _uhc_summary_mapping)(
        intentional_drop_counts,
        "provider_directory_uhc_summary_drop_scope_invalid",
    )
    if drop_map and set(drop_map) != set(
        monolith_override("SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_FIELDS", SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_FIELDS)
    ):
        raise RuntimeError("provider_directory_uhc_summary_drop_scope_invalid")
    if any(isinstance(count, bool) or not isinstance(count, int) or count < 0 for count in drop_map.values()):
        raise RuntimeError("provider_directory_uhc_summary_drop_scope_invalid")
    return drop_map


def _validated_uhc_summary_count_inputs(
    count_by_field: Mapping[str, Any],
    intentional_drop_counts: Mapping[str, Any],
    rejected_counts: Mapping[str, Any],
) -> tuple[dict[str, int], dict[str, Any], dict[str, int]]:
    count_map = monolith_override("_validated_uhc_canonical_counts", _validated_uhc_canonical_counts)(count_by_field)
    drop_map = monolith_override("_validated_uhc_drop_counts", _validated_uhc_drop_counts)(intentional_drop_counts)
    rejected_map = monolith_override("_uhc_summary_mapping", _uhc_summary_mapping)(
        rejected_counts,
        "provider_directory_uhc_summary_rejection_scope_invalid",
    )
    quarantine_err_cls = monolith_override("UhcProviderQuarantineError", UhcProviderQuarantineError)
    try:
        rejected_totals = monolith_override("provider_quarantine_rejected_totals", provider_quarantine_rejected_totals)(
            rejected_map,
            count_map["invalid_npi_count"],
        )
    except quarantine_err_cls as error:
        raise RuntimeError("provider_directory_uhc_summary_rejection_scope_invalid") from error
    return count_map, drop_map, rejected_totals


def _assert_uhc_canonical_summary_counts(
    content_proof: EndpointDatasetContentProof,
    count_by_field: dict[str, int],
    intentional_drop_counts: Mapping[str, int],
    rejected_counts: Mapping[str, int],
) -> None:
    """Bind retained semantic counters to the six emitted resource families."""

    count_by_field, intentional_drop_counts, rejected_totals = monolith_override(
        "_validated_uhc_summary_count_inputs", _validated_uhc_summary_count_inputs
    )(
        count_by_field,
        intentional_drop_counts,
        rejected_counts,
    )
    resource_count_by_type = content_proof.resource_counts
    exact_field_by_resource_type = {
        "Practitioner": (
            "raw_individual_records",
            "ifp_unpaired_retained_only_individual_records",
            "individual_records",
        ),
        "Organization": (
            "raw_facility_records",
            "ifp_unpaired_retained_only_facility_records",
            "facility_records",
        ),
        "Location": (
            "raw_address_rows",
            "ifp_unpaired_retained_only_address_rows",
            "address_rows",
        ),
    }
    if any(
        resource_count_by_type.get(resource_type, 0)
        != monolith_override("_expected_uhc_resource_count", _expected_uhc_resource_count)(
            count_by_field,
            intentional_drop_counts,
            field_name,
            drop_key,
            rejected_totals[rejected_key],
        )
        for resource_type, (
            field_name,
            drop_key,
            rejected_key,
        ) in exact_field_by_resource_type.items()
    ):
        raise RuntimeError("provider_directory_uhc_canonical_resource_counts_inconsistent")
    monolith_override("_assert_uhc_relationship_summary_counts", _assert_uhc_relationship_summary_counts)(
        resource_count_by_type,
        count_by_field,
        intentional_drop_counts,
        rejected_totals,
    )


async def _uhc_candidate_summary_input(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any] | None:
    """Load and validate retained semantic input for one UHC candidate."""
    metadata_record = await connection.first(
        f"""
        SELECT publication_metadata_json
          FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__)}
         WHERE dataset_id = :dataset_id
           AND endpoint_id = :endpoint_id
           AND acquisition_root_run_id IS NOT DISTINCT FROM
               :acquisition_root_run_id;
        """,
        dataset_id=candidate.dataset_id,
        endpoint_id=candidate.endpoint_id,
        acquisition_root_run_id=candidate.acquisition_root_run_id,
    )
    metadata = monolith_attr("_json_object")(
        monolith_attr("_pagination_checkpoint_row_mapping")(metadata_record).get("publication_metadata_json")
    )
    raw_summary_input = metadata.get(
        monolith_override("UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY", UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY)
    )
    if raw_summary_input is None:
        return None
    retained_err_cls = monolith_override("UhcRetainedDatasetError", UhcRetainedDatasetError)
    canonical_err_cls = monolith_override("UhcCanonicalProofError", UhcCanonicalProofError)
    try:
        summary_input = monolith_override("validate_uhc_summary_input", validate_uhc_summary_input)(raw_summary_input)
    except retained_err_cls as error:
        raise RuntimeError("provider_directory_uhc_summary_input_invalid") from error
    except canonical_err_cls as error:
        raise RuntimeError("provider_directory_uhc_final_content_proof_invalid") from error
    if (
        candidate.source_ids != (monolith_override("UHC_RETAINED_SOURCE_ID", UHC_RETAINED_SOURCE_ID),)
        or candidate.selected_resources != tuple(sorted(monolith_attr("UHC_SUPPORTED_RESOURCES")))
        or candidate.expected_resources != tuple(sorted(monolith_attr("UHC_SUPPORTED_RESOURCES")))
        or summary_input["semantic_contract_id"]
        != monolith_override("SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID", SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID)
    ):
        raise RuntimeError("provider_directory_uhc_summary_candidate_identity_invalid")
    return summary_input


def _uhc_summary_category_counts(
    summary_input: Mapping[str, Any],
) -> tuple[dict[str, int], dict[str, int], dict[str, int]]:
    summary_map = monolith_override("_uhc_summary_mapping", _uhc_summary_mapping)(
        summary_input,
        "provider_directory_uhc_summary_input_invalid",
    )
    count_by_field = monolith_override("_uhc_summary_mapping", _uhc_summary_mapping)(
        summary_map.get("count_by_field"),
        "provider_directory_uhc_summary_input_invalid",
    )
    category_map = monolith_override("_uhc_summary_mapping", _uhc_summary_mapping)(
        summary_map.get("count_by_category"),
        "provider_directory_uhc_summary_input_invalid",
    )
    intentional_drop_count_by_field = monolith_override("_validated_uhc_drop_counts", _validated_uhc_drop_counts)(
        category_map.get("intentional_drop_counts"),
    )
    rejected_count_by_field = monolith_override("_uhc_summary_mapping", _uhc_summary_mapping)(
        category_map.get("rejected_counts"),
        "provider_directory_uhc_summary_rejection_scope_invalid",
    )
    quarantine_err_cls = monolith_override("UhcProviderQuarantineError", UhcProviderQuarantineError)
    try:
        monolith_override("provider_quarantine_rejected_totals", provider_quarantine_rejected_totals)(
            rejected_count_by_field,
            count_by_field.get("invalid_npi_count", 0),
        )
    except quarantine_err_cls as error:
        raise RuntimeError("provider_directory_uhc_summary_rejection_scope_invalid") from error
    return (
        count_by_field,
        intentional_drop_count_by_field,
        rejected_count_by_field,
    )


def _build_uhc_endpoint_summary(
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
    summary_input: Mapping[str, Any],
    count_by_field: Mapping[str, int],
    acquisition_root_run_id: str,
) -> dict[str, Any]:
    return monolith_override("build_source_summary", build_source_summary)(
        binding=monolith_override("ProviderDirectorySourceSummaryBinding", ProviderDirectorySourceSummaryBinding)(
            dataset_id=candidate.dataset_id,
            endpoint_id=candidate.endpoint_id,
            acquisition_root_run_id=acquisition_root_run_id,
            dataset_hash=content_proof.dataset_hash,
        ),
        source_ids=candidate.source_ids,
        selected_resources=candidate.selected_resources,
        count_by_resource=content_proof.resource_counts,
        hash_by_resource=content_proof.resource_hashes,
        count_by_field=count_by_field,
        count_by_category=summary_input["count_by_category"],
        identity_by_field={
            "semantic_contract_id": summary_input["semantic_contract_id"],
            "input_set_sha256": summary_input["input_set_sha256"],
            "layout_set_sha256": summary_input["layout_set_sha256"],
            "encoder_digest": summary_input["encoder_digest"],
            "quarantine_proof_sha256": summary_input["quarantine_proof_sha256"],
        },
    )


async def _uhc_endpoint_dataset_source_summary(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
) -> dict[str, Any] | None:
    """Build UHC's v2 semantic summary from its durable candidate input."""

    if candidate.source_ids != (monolith_override("UHC_RETAINED_SOURCE_ID", UHC_RETAINED_SOURCE_ID),):
        return None
    summary_input = await monolith_override("_uhc_candidate_summary_input", _uhc_candidate_summary_input)(
        connection,
        candidate,
    )
    if summary_input is None:
        return None
    (
        count_by_field,
        intentional_drop_count_by_field,
        rejected_count_by_field,
    ) = monolith_override("_uhc_summary_category_counts", _uhc_summary_category_counts)(summary_input)
    monolith_override("_assert_uhc_canonical_summary_counts", _assert_uhc_canonical_summary_counts)(
        content_proof,
        count_by_field,
        intentional_drop_count_by_field,
        rejected_count_by_field,
    )
    acquisition_root_run_id = monolith_attr("_clean_text")(candidate.acquisition_root_run_id)
    if acquisition_root_run_id is None:
        raise RuntimeError("provider_directory_uhc_acquisition_root_required")
    return monolith_override("_build_uhc_endpoint_summary", _build_uhc_endpoint_summary)(
        candidate,
        content_proof,
        summary_input,
        count_by_field,
        acquisition_root_run_id,
    )


async def _endpoint_dataset_source_summary(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
    relation_proof_by_name: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    """Build one immutable source-local summary during dataset validation."""
    acquisition_root_run_id = monolith_attr("_clean_text")(candidate.acquisition_root_run_id)
    if acquisition_root_run_id is None:
        return None
    uhc_summary = await monolith_override("_uhc_endpoint_dataset_source_summary", _uhc_endpoint_dataset_source_summary)(
        connection,
        candidate,
        content_proof,
    )
    if uhc_summary is not None:
        return uhc_summary
    metric_record = content_proof.source_metrics
    if metric_record is None:
        metric_record = monolith_attr("_pagination_checkpoint_row_mapping")(
            await connection.first(
                monolith_override(
                    "_endpoint_dataset_source_summary_metrics_sql", _endpoint_dataset_source_summary_metrics_sql
                )(),
                dataset_id=candidate.dataset_id,
                summary_resource_types=[
                    "HealthcareService",
                    "Location",
                    "Organization",
                    "Practitioner",
                    "PractitionerRole",
                ],
                npi_resource_types=[
                    "HealthcareService",
                    "Organization",
                    "Practitioner",
                    "PractitionerRole",
                ],
                normalized_address_resource_types=[
                    "Location",
                    "Practitioner",
                ],
            )
        )
    count_by_field = monolith_override("_source_summary_counts", _source_summary_counts)(
        content_proof,
        relation_proof_by_name,
        metric_record,
    )
    return monolith_override("_build_endpoint_dataset_source_summary", _build_endpoint_dataset_source_summary)(
        candidate,
        content_proof,
        count_by_field,
        acquisition_root_run_id,
    )
