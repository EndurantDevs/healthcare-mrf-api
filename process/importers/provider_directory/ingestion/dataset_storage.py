# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Twin-root content proof verification, validated dataset storage, and baseline retirement."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from db.models import ProviderDirectoryEndpointDataset
from process import provider_directory_generic_source_adapters as source_adapters
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.ingestion.dataset_network_plan import (
    _build_provider_directory_dataset_affiliation_organization,
    _build_provider_directory_dataset_network_plan,
)
from process.importers.provider_directory.ingestion.dataset_preparation import _assert_candidate_hash_contract_supported
from process.importers.provider_directory.pagination import EndpointDatasetCandidate as EndpointDatasetCandidate
from process.importers.provider_directory.pagination import EndpointDatasetContentProof as EndpointDatasetContentProof
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount
from process.importers.provider_directory.publication import _json_default as _json_default
from process.provider_directory_admission_seal import (
    AdmissionSealError,
    ProviderDirectoryAdmissionSeal,
    admission_seal_from_validated_metadata,
)
from process.provider_directory_fhir_subset_completion import (
    SERVER_ISSUED_SUBSET_REQUIRED_VERSION,
    validate_subset_completion_proof_pair,
    validate_subset_replay_evidence_pair,
)
from process.provider_directory_fhir_subset_completion import canonical_sha256 as subset_canonical_sha256
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY,
    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
)
from process.provider_directory_resource_hash import (
    RESOURCE_HASH_CONTRACT_METADATA_KEY,
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    is_semantic_resource_hash_contract,
)
from process.uhc_canonical_proof import UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY

__all__ = (
    "_admission_seal_parameters",
    "_assert_endpoint_dataset_bulk_freshness",
    "_assert_locked_candidate_identity",
    "_assert_twin_root_decision_policy",
    "_base_twin_root_content_proof",
    "_baseline_retirement_identity_sql",
    "_baseline_retirement_update_sql",
    "_build_endpoint_dataset_serving_relations",
    "_compact_subset_completion_proof",
    "_compact_subset_replay_evidence",
    "_delete_matched_baseline_resource_rows",
    "_embedded_twin_hash_contract_fields",
    "_endpoint_dataset_admission_handoff",
    "_endpoint_dataset_bulk_transaction_times",
    "_endpoint_dataset_validation_summary",
    "_lock_endpoint_dataset_for_validation",
    "_lock_validated_candidate_sources",
    "_locked_current_endpoint_dataset_id",
    "_locked_endpoint_dataset_candidate_record",
    "_locked_twin_root_verification_decision",
    "_record_baseline_payload_retirement",
    "_retire_matched_twin_root_baseline_payload",
    "_serialized_artifact_selection_receipt",
    "_serialized_subset_completion_proof_pair",
    "_store_baseline_payload_retirement",
    "_store_endpoint_dataset_verification_result",
    "_store_validated_endpoint_dataset",
    "_store_validated_endpoint_dataset_sql",
    "_subset_admission_raw_metadata_sha256",
    "_subset_admission_seal_metadata",
    "_subset_admission_summary_projection",
    "_subset_twin_content_proof_fields",
    "_twin_root_content_proof",
    "_twin_root_mismatch_fields",
    "_twin_root_verification_decision",
    "_validate_endpoint_dataset_candidate",
    "_validated_endpoint_bulk_transaction_times",
)


def _embedded_twin_hash_contract_fields(
    resource_hash_contract: str,
) -> dict[str, str]:
    """Bind only v4 embedded twin proofs to an explicit hash contract."""

    if resource_hash_contract != monolith_override(
        "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
    ):
        return {}
    return {
        monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY): (
            monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)
        )
    }


def _base_twin_root_content_proof(
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
) -> dict[str, Any]:
    """Build the contract-independent portion of one twin-root proof."""

    proof_resource_scope = monolith_attr("_candidate_proof_resource_scope")(candidate)
    return {
        "endpoint_id": candidate.endpoint_id,
        "acquisition_root_run_id": candidate.acquisition_root_run_id,
        "source_ids": list(candidate.source_ids),
        "selected_resources": list(candidate.selected_resources),
        **monolith_override("_embedded_twin_hash_contract_fields", _embedded_twin_hash_contract_fields)(
            candidate.resource_hash_contract
        ),
        **(
            {
                monolith_override(
                    "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY",
                    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
                ): list(proof_resource_scope)
            }
            if proof_resource_scope is not None
            else {}
        ),
        "expected_resources": list(candidate.expected_resources),
        monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"): (candidate.verification_campaign_id),
        monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"): (candidate.verification_source_scope_hash),
        "dataset_hash": content_proof.dataset_hash,
        "resource_count": content_proof.resource_count,
        "resource_hashes": content_proof.resource_hashes,
        "resource_counts": content_proof.resource_counts,
        **(
            {monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY"): (candidate.semantic_projection_as_of)}
            if monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
                candidate.resource_hash_contract
            )
            else {}
        ),
    }


def _subset_twin_content_proof_fields(
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
) -> dict[str, Any]:
    """Validate and return the optional server-issued subset proof."""

    if candidate.completion_proof_required_version is None:
        return {}
    try:
        completion_proof, completion_sha256 = monolith_override(
            "validate_subset_completion_proof_pair", validate_subset_completion_proof_pair
        )(
            content_proof.completion_proof,
            content_proof.completion_proof_sha256,
        )
    except ValueError as exc:
        raise RuntimeError("provider_directory_subset_completion_proof_invalid") from exc
    if (
        candidate.subset_contract is None
        or completion_proof["campaign_id"] != candidate.subset_contract.campaign_id
        or completion_proof["cutoff"] != candidate.subset_contract.cutoff
        or completion_proof["page_count"] != candidate.subset_contract.page_count
    ):
        raise RuntimeError("provider_directory_subset_completion_contract_mismatch")
    return {
        "completion_proof": completion_proof,
        "completion_proof_sha256": completion_sha256,
    }


def _twin_root_content_proof(
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
) -> dict[str, Any]:
    """Seal exact dataset, contract, scope, and projection identity."""

    return {
        **monolith_override("_base_twin_root_content_proof", _base_twin_root_content_proof)(candidate, content_proof),
        **monolith_override("_subset_twin_content_proof_fields", _subset_twin_content_proof_fields)(
            candidate, content_proof
        ),
    }


def _twin_root_mismatch_fields(
    baseline_proof: dict[str, Any],
    candidate_proof: dict[str, Any],
) -> list[str]:
    return [
        field_name
        for field_name in (
            "endpoint_id",
            "source_ids",
            "selected_resources",
            monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY),
            monolith_override(
                "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY",
                PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
            ),
            "expected_resources",
            monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"),
            monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"),
            monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY"),
            "dataset_hash",
            "resource_count",
            "resource_hashes",
            "resource_counts",
            "completion_proof",
            "completion_proof_sha256",
        )
        if baseline_proof.get(field_name) != candidate_proof.get(field_name)
    ]


def _assert_twin_root_decision_policy(
    candidate: EndpointDatasetCandidate,
    baseline: dict[str, Any] | None,
) -> None:
    policy = candidate.reviewed_root_policy
    if policy is not None and (
        candidate.requires_twin_root_verification is not policy.is_twin_root_required
        or (
            not policy.is_twin_root_required
            and (
                candidate.verification_role is not None
                or candidate.verification_baseline_dataset_id is not None
                or baseline is not None
            )
        )
    ):
        raise RuntimeError("provider_directory_reviewed_root_policy_candidate_invalid")


def _twin_root_verification_decision(
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
    baseline: dict[str, Any] | None,
) -> tuple[str, dict[str, Any], list[str]]:
    monolith_override("_assert_twin_root_decision_policy", _assert_twin_root_decision_policy)(candidate, baseline)
    if not candidate.requires_twin_root_verification:
        return monolith_attr("ENDPOINT_DATASET_VALIDATED"), {}, []
    proof = monolith_override("_twin_root_content_proof", _twin_root_content_proof)(candidate, content_proof)
    mismatch_fields = (
        monolith_override("_twin_root_mismatch_fields", _twin_root_mismatch_fields)(
            monolith_attr("_twin_root_baseline_proof")(baseline), proof
        )
        if baseline
        else []
    )
    status = (
        monolith_attr("ENDPOINT_DATASET_VERIFICATION_MISMATCH")
        if mismatch_fields
        else (
            monolith_attr("ENDPOINT_DATASET_VALIDATED")
            if baseline
            else monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE")
        )
    )
    verification_metadata_map = {
        "role": "verification_candidate" if baseline else "baseline",
        "admission_role": candidate.verification_role,
        "result": ("mismatch" if mismatch_fields else ("matched" if baseline else "baseline_recorded")),
        "proof": proof,
    }
    if baseline:
        verification_metadata_map.update(
            baseline_dataset_id=baseline.get("dataset_id"),
            baseline_acquisition_root_run_id=baseline.get("acquisition_root_run_id"),
            mismatch_fields=mismatch_fields,
        )
    return (
        status,
        {monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY"): verification_metadata_map},
        mismatch_fields,
    )


async def _endpoint_dataset_bulk_transaction_times(
    connection: Any,
    dataset_id: str | None,
) -> dict[str, str]:
    if not dataset_id:
        return {}
    transaction_rows = await connection.all(
        f"""
        SELECT resource_type,
               manifest_json::jsonb ->> 'transactionTime' AS transaction_time
          FROM {monolith_attr("_bulk_acquisition_checkpoint_table_ref")()}
         WHERE dataset_id = :dataset_id
           AND state = :complete_state;
        """,
        dataset_id=dataset_id,
        complete_state=monolith_attr("BULK_EXPORT_CHECKPOINT_COMPLETE"),
    )
    return {
        resource_type: transaction_time
        for transaction_row in transaction_rows
        if (
            resource_type := monolith_attr("_clean_text")(
                monolith_attr("_pagination_checkpoint_row_mapping")(transaction_row).get("resource_type")
            )
        )
        and (
            transaction_time := monolith_attr("_clean_text")(
                monolith_attr("_pagination_checkpoint_row_mapping")(transaction_row).get("transaction_time")
            )
        )
    }


def _assert_endpoint_dataset_bulk_freshness(
    diagnostics: dict[str, dict[str, Any]],
    candidate_transaction_times: dict[str, str],
    previous_transaction_times: dict[str, str],
) -> None:
    expected_bulk_resources = {
        resource_type
        for resource_type, diagnostic in diagnostics.items()
        if diagnostic.get("fetch_mode") == "checkpointed_bulk_export"
    }
    missing_transaction_times = expected_bulk_resources - set(candidate_transaction_times)
    if missing_transaction_times:
        raise RuntimeError("provider_directory_bulk_transaction_time_missing")
    try:
        for candidate_time in candidate_transaction_times.values():
            monolith_attr("_assert_bulk_transaction_time_window")(candidate_time)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    for resource_type, candidate_time in candidate_transaction_times.items():
        previous_time = previous_transaction_times.get(resource_type)
        if previous_time and monolith_attr("_parsed_bulk_transaction_time")(candidate_time) < monolith_attr(
            "_parsed_bulk_transaction_time"
        )(previous_time):
            raise RuntimeError("provider_directory_bulk_snapshot_older_than_current")


async def _locked_endpoint_dataset_candidate_record(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    """Serialize within the configured storage scope and return the mutable candidate row."""

    return await monolith_override("source_adapters", source_adapters).locked_endpoint_dataset_candidate_record(
        monolith_module(), connection, candidate
    )


def _assert_locked_candidate_identity(
    candidate_record_map: dict[str, Any],
    candidate: EndpointDatasetCandidate,
) -> None:
    """Require a locked row to retain every mutable candidate field."""

    try:
        persisted_hash_contract = monolith_attr("_dataset_resource_hash_contract")(candidate_record_map)
        persisted_projection_as_of = monolith_attr("_dataset_semantic_projection_as_of")(
            candidate_record_map,
            persisted_hash_contract,
        )
        persisted_proof_resource_scope = monolith_attr("_dataset_proof_resource_scope")(
            candidate_record_map,
            candidate.selected_resources,
            persisted_hash_contract,
        )
    except RuntimeError as error:
        raise RuntimeError("provider_directory_endpoint_dataset_candidate_stale") from error
    is_stale = bool(
        candidate_record_map.get("is_current") is True
        or monolith_attr("_clean_text")(candidate_record_map.get("status"))
        in monolith_attr("IMMUTABLE_ENDPOINT_DATASET_STATUSES")
        or monolith_attr("_clean_text")(candidate_record_map.get("acquisition_root_run_id"))
        != candidate.acquisition_root_run_id
        or candidate_record_map.get("completion_proof_required_version") != candidate.completion_proof_required_version
        or candidate_record_map.get("completion_proof_json") is not None
        or candidate_record_map.get("completion_proof_sha256") is not None
        or persisted_hash_contract != candidate.resource_hash_contract
        or persisted_projection_as_of != candidate.semantic_projection_as_of
        or persisted_proof_resource_scope != monolith_attr("_candidate_proof_resource_scope")(candidate)
    )
    if is_stale:
        raise RuntimeError("provider_directory_endpoint_dataset_candidate_stale")


async def _locked_current_endpoint_dataset_id(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> str | None:
    """Lock and verify the incumbent expected by one candidate."""

    dataset_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(),
        monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__,
    )
    current_dataset_record = await connection.first(
        f"""
        SELECT dataset_id
          FROM {dataset_ref}
         WHERE endpoint_id = :endpoint_id
           AND is_current = true
           AND dataset_id <> :dataset_id
         FOR UPDATE;
        """,
        endpoint_id=candidate.endpoint_id,
        dataset_id=candidate.dataset_id,
    )
    current_dataset_map = monolith_attr("_pagination_checkpoint_row_mapping")(current_dataset_record)
    current_dataset_id = monolith_attr("_clean_text")(current_dataset_map.get("dataset_id"))
    if current_dataset_id != candidate.previous_dataset_id:
        raise RuntimeError("provider_directory_endpoint_dataset_current_changed")
    return current_dataset_id


async def _lock_endpoint_dataset_for_validation(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> str | None:
    """Lock and verify the complete candidate identity before validation."""

    candidate_record_map = await monolith_override(
        "_locked_endpoint_dataset_candidate_record", _locked_endpoint_dataset_candidate_record
    )(
        connection,
        candidate,
    )
    monolith_override("_assert_locked_candidate_identity", _assert_locked_candidate_identity)(
        candidate_record_map, candidate
    )
    from process.provider_directory_generic_source_policy import current_source_storage_binding

    if current_source_storage_binding() is not None:
        previous_dataset_id = candidate_record_map.get("previous_dataset_id")
        if previous_dataset_id != candidate.previous_dataset_id:
            raise RuntimeError("provider_directory_endpoint_dataset_current_changed")
        # Detached validation preserves its predecessor; protected publication checks the current pointer.
        return previous_dataset_id
    return await monolith_override("_locked_current_endpoint_dataset_id", _locked_current_endpoint_dataset_id)(
        connection, candidate
    )


def _store_validated_endpoint_dataset_sql() -> str:
    """Return the marker- and proof-guarded terminal UPDATE."""

    dataset_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(),
        monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__,
    )
    return f"""
        UPDATE {dataset_ref}
           SET previous_dataset_id = :previous_dataset_id,
               dataset_hash = :dataset_hash, status = :status,
               is_current = false, resource_count = :resource_count,
               validated_at = CASE WHEN :marks_validated THEN now() AT TIME ZONE 'UTC' ELSE NULL END,
               published_at = NULL, superseded_at = NULL,
               publication_metadata_json = CAST(:publication_metadata_json AS jsonb),
               publication_metadata_summary_json =
                   CAST(:publication_metadata_summary_json AS jsonb),
               publication_metadata_sha256 = :publication_metadata_sha256,
               content_proof_admission_version =
                   :content_proof_admission_version,
               content_proof_admission_kind = :content_proof_admission_kind,
               content_proof_admission_sha256 =
                   :content_proof_admission_sha256,
               content_proof_resource_types =
                   CAST(:content_proof_resource_types AS varchar[]),
               artifact_selection_receipt_json =
                   CAST(:artifact_selection_receipt_json AS jsonb),
               completion_proof_json = CAST(:completion_proof_json AS jsonb),
               completion_proof_sha256 = :completion_proof_sha256
         WHERE dataset_id = :dataset_id AND endpoint_id = :endpoint_id
           AND acquisition_root_run_id IS NOT DISTINCT FROM
               :acquisition_root_run_id
           AND is_current = false
           AND completion_proof_required_version IS NOT DISTINCT FROM
               :completion_proof_required_version
           AND completion_proof_json IS NULL
           AND completion_proof_sha256 IS NULL
           AND NOT status = ANY(CAST(:immutable_statuses AS varchar[]));
    """


def _admission_seal_parameters(
    admission_seal: ProviderDirectoryAdmissionSeal | None,
) -> dict[str, Any]:
    """Return nullable fixed-size receipt bind parameters."""

    if admission_seal is None:
        return {
            "publication_metadata_summary_json": None,
            "publication_metadata_sha256": None,
            "content_proof_admission_version": None,
            "content_proof_admission_kind": None,
            "content_proof_admission_sha256": None,
            "content_proof_resource_types": None,
        }
    return {
        "publication_metadata_summary_json": json.dumps(
            admission_seal.metadata_summary,
            sort_keys=True,
            ensure_ascii=False,
        ),
        "publication_metadata_sha256": admission_seal.metadata_sha256,
        "content_proof_admission_version": admission_seal.admission_version,
        "content_proof_admission_kind": admission_seal.admission_kind,
        "content_proof_admission_sha256": admission_seal.proof_sha256,
        "content_proof_resource_types": list(admission_seal.resource_types),
    }


def _serialized_artifact_selection_receipt(
    metadata: dict[str, Any],
) -> str | None:
    selection_receipt = monolith_attr("_artifact_selection_receipt")(metadata)
    if selection_receipt is None:
        return None
    return json.dumps(
        selection_receipt,
        sort_keys=True,
        default=monolith_override("_json_default", _json_default),
    )


async def _lock_validated_candidate_sources(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> None:
    """Validate the declared source set and retain legacy artifact-cutover fencing."""

    await monolith_override("source_adapters", source_adapters).lock_validated_candidate_sources(
        monolith_module(), connection, candidate
    )


async def _store_validated_endpoint_dataset(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    previous_dataset_id: str | None,
    dataset_hash: str,
    resource_count: int,
    metadata: dict[str, Any],
    *,
    status: str = "validated",
    completion_proof_pair: tuple[dict[str, Any] | None, str | None] | None = None,
) -> ProviderDirectoryAdmissionSeal | None:
    """Atomically terminalize one candidate with its immutable proof pair."""
    serialize_pair = monolith_override(
        "_serialized_subset_completion_proof_pair", _serialized_subset_completion_proof_pair
    )
    serialized_completion_proof, completion_proof_sha256 = serialize_pair(candidate, completion_proof_pair)
    seal_from_meta = monolith_override("admission_seal_from_validated_metadata", admission_seal_from_validated_metadata)
    subset_seal_meta = monolith_override("_subset_admission_seal_metadata", _subset_admission_seal_metadata)
    admission_seal_err_cls = monolith_override("AdmissionSealError", AdmissionSealError)
    try:
        admission_seal = seal_from_meta(subset_seal_meta(metadata, completion_proof_pair))
    except (admission_seal_err_cls, RuntimeError) as error:
        raise RuntimeError("provider_directory_endpoint_dataset_admission_seal_invalid") from error
    serialized_selection_receipt = monolith_override(
        "_serialized_artifact_selection_receipt", _serialized_artifact_selection_receipt
    )(metadata)
    validated_status = monolith_attr("ENDPOINT_DATASET_VALIDATED")
    if status == validated_status:
        await monolith_override("_lock_validated_candidate_sources", _lock_validated_candidate_sources)(
            connection, candidate
        )
    query_parameters_by_name = {
        "previous_dataset_id": previous_dataset_id,
        "dataset_hash": dataset_hash,
        "status": status,
        "resource_count": resource_count,
        "publication_metadata_json": json.dumps(
            metadata, sort_keys=True, default=monolith_override("_json_default", _json_default)
        ),
        **monolith_override("_admission_seal_parameters", _admission_seal_parameters)(admission_seal),
        "artifact_selection_receipt_json": serialized_selection_receipt,
        "completion_proof_json": serialized_completion_proof,
        "completion_proof_sha256": completion_proof_sha256,
        "completion_proof_required_version": candidate.completion_proof_required_version,
        "dataset_id": candidate.dataset_id,
        "endpoint_id": candidate.endpoint_id,
        "acquisition_root_run_id": candidate.acquisition_root_run_id,
        "marks_validated": status == validated_status,
        "immutable_statuses": list(monolith_attr("IMMUTABLE_ENDPOINT_DATASET_STATUSES")),
    }
    store_sql = monolith_override("_store_validated_endpoint_dataset_sql", _store_validated_endpoint_dataset_sql)()
    validated_count = await connection.status(store_sql, **query_parameters_by_name)
    if monolith_override("_coerce_rowcount", _coerce_rowcount)(validated_count) <= 0:
        raise RuntimeError("provider_directory_endpoint_dataset_validation_lost")
    return admission_seal


def _serialized_subset_completion_proof_pair(
    candidate: EndpointDatasetCandidate,
    completion_proof_pair: tuple[
        dict[str, Any] | None,
        str | None,
    ]
    | None,
) -> tuple[str | None, str | None]:
    if candidate.completion_proof_required_version is None:
        if completion_proof_pair not in (None, (None, None)):
            raise RuntimeError("provider_directory_subset_completion_proof_unexpected")
        return None, None
    if (
        candidate.completion_proof_required_version
        != monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
        or completion_proof_pair is None
    ):
        raise RuntimeError("provider_directory_subset_completion_proof_required")
    try:
        completion_proof, completion_sha256 = monolith_override(
            "validate_subset_completion_proof_pair", validate_subset_completion_proof_pair
        )(*completion_proof_pair)
    except ValueError as exc:
        raise RuntimeError("provider_directory_subset_completion_proof_invalid") from exc
    contract = candidate.subset_contract
    if (
        contract is None
        or completion_proof["campaign_id"] != contract.campaign_id
        or completion_proof["cutoff"] != contract.cutoff
        or completion_proof["page_count"] != contract.page_count
    ):
        raise RuntimeError("provider_directory_subset_completion_contract_mismatch")
    return (
        json.dumps(
            completion_proof,
            sort_keys=True,
            separators=(",", ":"),
        ),
        completion_sha256,
    )


async def _validated_endpoint_bulk_transaction_times(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    previous_dataset_id: str | None,
    diagnostics: dict[str, dict[str, Any]],
) -> dict[str, str]:
    candidate_transaction_times = await monolith_override(
        "_endpoint_dataset_bulk_transaction_times", _endpoint_dataset_bulk_transaction_times
    )(
        connection,
        candidate.dataset_id,
    )
    previous_transaction_times = await monolith_override(
        "_endpoint_dataset_bulk_transaction_times", _endpoint_dataset_bulk_transaction_times
    )(
        connection,
        previous_dataset_id,
    )
    monolith_override("_assert_endpoint_dataset_bulk_freshness", _assert_endpoint_dataset_bulk_freshness)(
        diagnostics,
        candidate_transaction_times,
        previous_transaction_times,
    )
    return candidate_transaction_times


async def _build_endpoint_dataset_serving_relations(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> dict[str, dict[str, Any]]:
    await monolith_attr("_lock_dataset_serving_relation_build")(connection, candidate.dataset_id)
    common_options_by_name = {
        "build_run_id": candidate.import_run_id,
        "expected_acquisition_root_run_id": (candidate.acquisition_root_run_id),
    }
    network_plan_proof = await monolith_override(
        "_build_provider_directory_dataset_network_plan", _build_provider_directory_dataset_network_plan
    )(
        connection,
        candidate.dataset_id,
        **common_options_by_name,
    )
    affiliation_proof = await monolith_override(
        "_build_provider_directory_dataset_affiliation_organization",
        _build_provider_directory_dataset_affiliation_organization,
    )(
        connection,
        candidate.dataset_id,
        **common_options_by_name,
    )
    return {
        monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY"): network_plan_proof,
        monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY"): (affiliation_proof),
    }


async def _locked_twin_root_verification_decision(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
) -> tuple[str, dict[str, Any], list[str]]:
    baseline_dataset_map = None
    if candidate.requires_twin_root_verification:
        locked_state = await monolith_attr("_locked_endpoint_verification_state")(connection, candidate)
        admitted_candidate = monolith_attr("_candidate_with_locked_twin_root_admission")(candidate, locked_state)
        monolith_override("_assert_candidate_hash_contract_supported", _assert_candidate_hash_contract_supported)(
            admitted_candidate
        )
        if admitted_candidate != candidate:
            raise RuntimeError("provider_directory_endpoint_dataset_verification_admission_missing")
        if candidate.verification_role == monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE"):
            baseline_dataset_map = monolith_attr("_compatible_twin_root_baseline")(
                candidate,
                locked_state,
            )
            assert baseline_dataset_map is not None
            monolith_attr("_assert_twin_root_resource_hash_contract")(
                candidate,
                baseline_dataset_map,
            )
    return monolith_override("_twin_root_verification_decision", _twin_root_verification_decision)(
        candidate, content_proof, baseline_dataset_map
    )


def _endpoint_dataset_validation_summary(
    candidate: EndpointDatasetCandidate,
    previous_dataset_id: str | None,
    content_proof: EndpointDatasetContentProof,
    relation_proof_by_name: dict[str, dict[str, Any]],
    final_status: str,
    mismatch_fields: list[str],
    baseline_payload_rows_retired: int = 0,
    admission_seal: ProviderDirectoryAdmissionSeal | None = None,
) -> dict[str, Any]:
    return {
        "dataset_id": candidate.dataset_id,
        "previous_dataset_id": previous_dataset_id,
        "dataset_hash": content_proof.dataset_hash,
        "resource_count": content_proof.resource_count,
        **relation_proof_by_name,
        "status": final_status,
        "validated": final_status == monolith_attr("ENDPOINT_DATASET_VALIDATED"),
        "published": False,
        **(
            monolith_override("_endpoint_dataset_admission_handoff", _endpoint_dataset_admission_handoff)(
                admission_seal
            )
            if final_status == monolith_attr("ENDPOINT_DATASET_VALIDATED")
            else {}
        ),
        **({"mismatch_fields": mismatch_fields} if mismatch_fields else {}),
        **(
            {"baseline_payload_rows_retired": (baseline_payload_rows_retired)}
            if final_status == monolith_attr("ENDPOINT_DATASET_VALIDATED")
            and candidate.verification_role == monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE")
            else {}
        ),
    }


def _endpoint_dataset_admission_handoff(admission_seal):
    """Expose only independently computed hashes and declared network provenance."""
    if admission_seal is None or "network_bindings" not in admission_seal.metadata_summary:
        return {}
    return {
        "admission_receipt": {
            "expected_admission_sha256": admission_seal.proof_sha256,
            "expected_metadata_sha256": admission_seal.metadata_sha256,
            "network_bindings": admission_seal.metadata_summary["network_bindings"],
            "semantic_projection_as_of": admission_seal.metadata_summary.get("semantic_projection_as_of"),
        }
    }


async def _store_endpoint_dataset_verification_result(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    previous_dataset_id: str | None,
    content_proof: EndpointDatasetContentProof,
    metadata: dict[str, Any],
    final_status: str,
) -> ProviderDirectoryAdmissionSeal | None:
    positional_arguments = (
        connection,
        candidate,
        previous_dataset_id,
        content_proof.dataset_hash,
        content_proof.resource_count,
        metadata,
    )
    completion_proof_pair = (
        content_proof.completion_proof,
        content_proof.completion_proof_sha256,
    )
    store_options_by_name: dict[str, Any] = {}
    if candidate.completion_proof_required_version == monolith_override(
        "SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION
    ):
        store_options_by_name["completion_proof_pair"] = completion_proof_pair
    return await monolith_override("_store_validated_endpoint_dataset", _store_validated_endpoint_dataset)(
        *positional_arguments,
        status=final_status,
        **store_options_by_name,
    )


async def _retire_matched_twin_root_baseline_payload(
    connection: Any, candidate: EndpointDatasetCandidate, metadata: dict[str, Any], final_status: str
) -> int:
    """Retain pinned baseline history; explicit retirement owns later reclamation."""
    return 0


async def _delete_matched_baseline_resource_rows(
    connection: Any, candidate: EndpointDatasetCandidate, baseline_dataset_id: str
) -> int:
    """Bulk publication never mutates retained immutable baseline payload."""
    raise RuntimeError("provider_directory_generic_source_explicit_retirement_required")


def _record_baseline_payload_retirement(
    metadata: dict[str, Any],
    baseline_dataset_id: str,
    deleted_count: int,
) -> None:
    verification_metadata = metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY"))
    if not isinstance(verification_metadata, dict):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_metadata_invalid")
    verification_metadata["baseline_payload_retirement"] = {
        "baseline_dataset_id": baseline_dataset_id,
        "deleted_resource_rows": deleted_count,
    }


def _baseline_retirement_identity_sql() -> str:
    """Return the exact candidate identity for baseline retirement evidence."""

    return f"""
           dataset_id = :dataset_id
           AND endpoint_id = :endpoint_id
           AND status = :validated_status
           AND is_current = false
           AND COALESCE(
                   publication_metadata_summary_json,
                   publication_metadata_json::jsonb
               ) ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")}'
               = :baseline_dataset_id
    """


def _baseline_retirement_update_sql(
    dataset_ref: str,
    metadata_identity: str,
    use_admission_seal: bool,
) -> str:
    """Return the sealed-summary or capped legacy retirement update."""

    if not use_admission_seal:
        return f"""
            UPDATE {dataset_ref}
               SET publication_metadata_json =
                       CAST(:publication_metadata_json AS jsonb)
             WHERE {metadata_identity};
        """
    return f"""
        UPDATE {dataset_ref}
           SET publication_metadata_summary_json =
                   CAST(:publication_metadata_summary_json AS jsonb),
               publication_metadata_sha256 = :publication_metadata_sha256,
               content_proof_admission_version =
                   :content_proof_admission_version,
               content_proof_admission_kind = :content_proof_admission_kind,
               content_proof_admission_sha256 =
                   :content_proof_admission_sha256,
               content_proof_resource_types =
                   CAST(:content_proof_resource_types AS varchar[])
         WHERE {metadata_identity};
    """


async def _store_baseline_payload_retirement(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    baseline_dataset_id: str,
    metadata: dict[str, Any],
) -> None:
    """Persist bounded retirement evidence on the validated candidate."""

    admission_seal_err_cls = monolith_override("AdmissionSealError", AdmissionSealError)
    try:
        admission_seal = monolith_override(
            "admission_seal_from_validated_metadata", admission_seal_from_validated_metadata
        )(monolith_override("_subset_admission_seal_metadata", _subset_admission_seal_metadata)(metadata))
    except (admission_seal_err_cls, RuntimeError) as error:
        raise RuntimeError("provider_directory_endpoint_dataset_admission_seal_invalid") from error
    dataset_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(),
        monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__,
    )
    metadata_identity = monolith_override("_baseline_retirement_identity_sql", _baseline_retirement_identity_sql)()
    query_parameters_by_name = {
        "publication_metadata_json": json.dumps(
            metadata,
            sort_keys=True,
            default=monolith_override("_json_default", _json_default),
        ),
        "dataset_id": candidate.dataset_id,
        "endpoint_id": candidate.endpoint_id,
        "validated_status": monolith_attr("ENDPOINT_DATASET_VALIDATED"),
        "baseline_dataset_id": baseline_dataset_id,
    }
    if admission_seal is not None:
        query_parameters_by_name.update(
            monolith_override("_admission_seal_parameters", _admission_seal_parameters)(admission_seal)
        )
    updated_status = await connection.status(
        monolith_override("_baseline_retirement_update_sql", _baseline_retirement_update_sql)(
            dataset_ref,
            metadata_identity,
            admission_seal is not None,
        ),
        **query_parameters_by_name,
    )
    if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_status) <= 0:
        raise RuntimeError("provider_directory_endpoint_dataset_baseline_payload_retirement_lost")


async def _validate_endpoint_dataset_candidate(
    candidate: EndpointDatasetCandidate,
    diagnostics: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Validate closed private heaps and atomically attach their finished group."""
    from process.provider_directory_stage2_parallel import validate_endpoint_dataset_candidate_staged

    return await validate_endpoint_dataset_candidate_staged(monolith_module(), candidate, diagnostics)


def _compact_subset_completion_proof(
    completion_proof: Mapping[str, Any],
    completion_sha256: str,
) -> dict[str, Any]:
    """Keep the fixed completion identity; coverage binds resource geometry."""

    return {
        **{
            key: completion_proof[key]
            for key in (
                "strategy_version",
                "completion_scopes",
                "campaign_id",
                "cutoff",
                "page_count",
            )
        },
        "proof_sha256": completion_sha256,
        "dataset": {
            key: completion_proof["dataset"][key]
            for key in (
                "hash",
                "count",
                "resource_hashes",
                "resource_counts",
            )
        },
    }


def _compact_subset_replay_evidence(
    _replay_evidence: Mapping[str, Any],
    replay_sha256: str,
) -> dict[str, Any]:
    """Keep the validated replay and completion commitments."""

    return {"proof_sha256": replay_sha256}


def _subset_admission_raw_metadata_sha256(
    metadata: Mapping[str, Any],
) -> str:
    """Bind every proof-excluded raw field without retaining its vectors."""

    raw_metadata_by_key = {
        key: metadata_value
        for key, metadata_value in metadata.items()
        if key
        not in {
            monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY"),
            monolith_override(
                "PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY
            ),
            monolith_override("UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY", UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY),
        }
    }
    return monolith_override("subset_canonical_sha256", subset_canonical_sha256)(
        {
            "contract": monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_CONTRACT"),
            "metadata": raw_metadata_by_key,
        }
    )


def _subset_admission_summary_projection(
    metadata: Mapping[str, Any],
    completion_proof: Mapping[str, Any],
    completion_sha256: str,
) -> dict[str, Any]:
    """Build one bounded selection authority after full proof validation."""

    try:
        validated_completion, validated_completion_sha256 = monolith_override(
            "validate_subset_completion_proof_pair", validate_subset_completion_proof_pair
        )(
            completion_proof,
            completion_sha256,
        )
        replay_evidence, replay_sha256 = monolith_override(
            "validate_subset_replay_evidence_pair", validate_subset_replay_evidence_pair
        )(
            metadata.get(monolith_attr("SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_KEY")),
            metadata.get(monolith_attr("SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_SHA256_KEY")),
            validated_completion,
            validated_completion_sha256,
        )
        monolith_attr("_validate_subset_dataset_coverage")(
            metadata,
            validated_completion,
            validated_completion_sha256,
        )
    except ValueError as error:
        raise RuntimeError("provider_directory_subset_admission_summary_invalid") from error
    if monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY") in metadata:
        raise RuntimeError("provider_directory_subset_admission_summary_reserved")
    return {
        "raw_metadata_sha256": monolith_override(
            "_subset_admission_raw_metadata_sha256", _subset_admission_raw_metadata_sha256
        )(metadata),
        "completion_proof": monolith_override("_compact_subset_completion_proof", _compact_subset_completion_proof)(
            validated_completion,
            validated_completion_sha256,
        ),
        "replay_evidence": monolith_override("_compact_subset_replay_evidence", _compact_subset_replay_evidence)(
            replay_evidence,
            replay_sha256,
        ),
    }


def _subset_admission_seal_metadata(
    metadata: Mapping[str, Any],
    completion_proof_pair: tuple[
        Mapping[str, Any] | None,
        str | None,
    ]
    | None = None,
) -> dict[str, Any]:
    """Return the bounded seal input while leaving raw metadata untouched."""

    if monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY") not in metadata:
        return dict(metadata)
    projection = metadata[monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY")]
    completion_proof, completion_sha256 = completion_proof_pair or (None, None)
    raw_metadata_by_key = dict(metadata)
    raw_metadata_by_key.pop(monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY"))
    if not isinstance(projection, Mapping) or not isinstance(completion_proof, Mapping) or not completion_sha256:
        raise RuntimeError("provider_directory_subset_admission_summary_invalid")
    expected_projection = monolith_override(
        "_subset_admission_summary_projection", _subset_admission_summary_projection
    )(
        raw_metadata_by_key,
        completion_proof,
        completion_sha256,
    )
    if projection != expected_projection:
        raise RuntimeError("provider_directory_subset_admission_summary_invalid")
    bounded_metadata_by_key = {
        key: metadata_value
        for key, metadata_value in raw_metadata_by_key.items()
        if key
        not in {
            "completion_proof_v1",
            "resource_diagnostics",
            monolith_attr("SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_KEY"),
        }
    }
    bounded_metadata_by_key[monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY")] = expected_projection
    return bounded_metadata_by_key
