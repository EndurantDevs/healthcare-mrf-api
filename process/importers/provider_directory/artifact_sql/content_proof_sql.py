# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for artifact content-proof validation, admission seals, and selection receipts."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from typing import Any

from db.plan_release_storage import storage_relation
from process.importers.provider_directory.artifact_sql.subset_proof_sql import (
    _artifact_normalized_resource_hash_contract_sql,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import ProviderDirectoryArtifactBuildStale, _json_default
from process.provider_directory_admission_seal import (
    ADMISSION_GENERIC_PROOF_SUMMARY_KEY,
    ADMISSION_KIND_GENERIC,
    ADMISSION_KIND_UHC_CANONICAL,
    ADMISSION_LEGACY_METADATA_MAX_BYTES,
    ADMISSION_LEGACY_SHARD_MAX_COUNT,
    ADMISSION_SEAL_VERSION,
)
from process.provider_directory_generic_source_policy import is_source_storage_required
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID,
    PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY,
    PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID,
    PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID,
)
from process.provider_directory_resource_hash import (
    LEGACY_RESOURCE_HASH_CONTRACT,
    RESOURCE_HASH_CONTRACT_METADATA_KEY,
    SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT,
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT,
)
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID,
    SOURCE_SUMMARY_METADATA_KEY,
)
from process.uhc_final_publication_contract import PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY

__all__ = (
    "_artifact_admission_seal_absent_sql",
    "_artifact_admission_seal_shape_valid_sql",
    "_artifact_admission_seal_valid_sql",
    "_artifact_candidate_metadata_admitted_sql",
    "_artifact_candidate_metadata_gate_sql",
    "_artifact_content_proof_admitted_marker_sql",
    "_artifact_content_proof_resources_sql",
    "_artifact_content_proof_valid_sql",
    "_artifact_legacy_content_proof_valid_sql",
    "_artifact_legacy_metadata_is_bounded_sql",
    "_artifact_normalized_receipt_state_sql",
    "_artifact_normalized_text_scope_sql",
    "_artifact_publication_metadata_hash_sql",
    "_artifact_resource_count_keys_sql",
    "_artifact_safe_publication_metadata_sql",
    "_artifact_seal_receipt_consistent_sql",
    "_artifact_selection_receipt",
    "_artifact_semantic_content_proof_valid_sql",
    "_artifact_semantic_legacy_proof_sql",
    "_artifact_semantic_scope_valid_sql",
    "_artifact_semantic_union_valid_sql",
    "_sealed_artifact_selection_receipt_proof",
)


def _sealed_artifact_selection_receipt_proof(
    publication_metadata: Mapping[str, Any],
    proof_sha256: str,
) -> dict[str, Any]:
    """Rebuild the proof stub from one digest-bound generic admission summary."""

    proof_summary = publication_metadata.get(
        monolith_override("ADMISSION_GENERIC_PROOF_SUMMARY_KEY", ADMISSION_GENERIC_PROOF_SUMMARY_KEY)
    )
    source_summary = publication_metadata.get(
        monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)
    )
    outcome = publication_metadata.get(
        monolith_override(
            "PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY",
            PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
        )
    )
    if (
        not isinstance(proof_summary, Mapping)
        or not isinstance(source_summary, Mapping)
        or not isinstance(outcome, Mapping)
        or monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", proof_sha256) is None
        or source_summary.get("dataset_hash") != proof_summary.get("dataset_hash")
        or source_summary.get("total_resources") != proof_summary.get("resource_count")
        or source_summary.get("resource_hashes") != proof_summary.get("resource_hashes")
        or source_summary.get("resource_counts") != proof_summary.get("resource_counts")
        or outcome.get("resource_count") != proof_summary.get("resource_count")
        or outcome.get("resource_counts") != proof_summary.get("resource_counts")
    ):
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_selection_receipt_invalid"
        )
    contract_id = {
        monolith_override("SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT): (
            monolith_override(
                "PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID",
                PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID,
            )
        ),
        monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT): (
            monolith_override(
                "PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID",
                PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID,
            )
        ),
    }.get(
        publication_metadata.get(
            monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY)
        ),
        monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID", PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID),
    )
    return {
        "complete": True,
        "contract_id": contract_id,
        "proof_sha256": proof_sha256,
    }


def _validated_artifact_selection_receipt_proof(
    publication_metadata: Mapping[str, Any],
    *,
    content_proof_key: str,
    sealed_proof_sha256: str | None,
) -> dict[str, Any] | None:
    content_proof = publication_metadata.get(content_proof_key)
    if content_proof is None and sealed_proof_sha256 is not None:
        content_proof = monolith_override(
            "_sealed_artifact_selection_receipt_proof", _sealed_artifact_selection_receipt_proof
        )(publication_metadata, sealed_proof_sha256)
    if not isinstance(content_proof, Mapping):
        return None
    contract_id = content_proof.get("contract_id")
    proof_sha256 = content_proof.get("proof_sha256")
    if (
        content_proof.get("complete") is not True
        or type(contract_id) is not str
        or contract_id != contract_id.strip()
        or not contract_id
        or type(proof_sha256) is not str
        or monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", proof_sha256) is None
    ):
        raise RuntimeError("provider_directory_artifact_selection_receipt_invalid")
    return {"complete": True, "contract_id": contract_id, "proof_sha256": proof_sha256}


def _artifact_selection_receipt(
    publication_metadata: Mapping[str, Any],
    *,
    sealed_proof_sha256: str | None = None,
) -> dict[str, Any] | None:
    """Return the compact write-validated FHIR selection receipt."""
    source_summary = publication_metadata.get(
        monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)
    )
    if not isinstance(source_summary, Mapping) or source_summary.get("semantic_contract_id") != monolith_override(
        "SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID", SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID
    ):
        return None
    outcome = publication_metadata.get(
        monolith_override(
            "PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY",
            PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
        )
    )
    if not isinstance(outcome, Mapping):
        return None
    content_proof_key = monolith_override(
        "PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY
    )
    validated_proof = _validated_artifact_selection_receipt_proof(
        publication_metadata,
        content_proof_key=content_proof_key,
        sealed_proof_sha256=sealed_proof_sha256,
    )
    if validated_proof is None:
        return None
    receipt_by_field = {
        key: publication_metadata[key]
        for key in monolith_attr("_ARTIFACT_SELECTION_RECEIPT_METADATA_KEYS")
        if key in publication_metadata
    }
    receipt_by_field[content_proof_key] = validated_proof
    encoded_bytes = (
        monolith_override("json", json)
        .dumps(receipt_by_field, sort_keys=True, default=monolith_override("_json_default", _json_default))
        .encode()
    )
    if len(encoded_bytes) > monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_SELECTION_RECEIPT_MAX_BYTES"):
        raise RuntimeError("provider_directory_artifact_selection_receipt_too_large")
    return receipt_by_field


def _artifact_content_proof_resources_sql(metadata: str) -> str:
    """Return only the bounded resource keyset from an admitted proof."""

    content_proof = f"{metadata} -> '{monolith_override('PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY', PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'"
    return monolith_override("_artifact_resource_count_keys_sql", _artifact_resource_count_keys_sql)(
        f"{content_proof} -> 'resource_counts'"
    )


def _artifact_resource_count_keys_sql(resource_counts: str) -> str:
    """Return the sorted keys of one bounded resource-count object."""

    return f"""
        CASE
            WHEN jsonb_typeof({resource_counts}) = 'object'
            THEN (
                SELECT COALESCE(
                           jsonb_agg(resource_type ORDER BY resource_type),
                           '[]'::jsonb
                       )
                  FROM jsonb_object_keys(
                           {resource_counts}
                       ) AS proof_resource(resource_type)
            )
            ELSE NULL
        END
    """


def _artifact_normalized_receipt_state_sql(metadata: str) -> str:
    """Use a write-validated, fence-bound FHIR artifact-selection receipt.

    The self-hashed source summary and exact outcome are selection authority;
    proof shards remain audit/replay evidence and are not reopened here.
    """

    return f"""
        jsonb_typeof({metadata} -> '{monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)}') = 'object'
        AND {metadata} -> '{monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)}'
                ->> 'semantic_contract_id' =
            '{monolith_override("SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID", SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID)}'
        AND jsonb_typeof(
                {metadata}
                    -> '{monolith_override("PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY", PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY)}'
            ) = 'object'
        AND jsonb_typeof(
                {metadata} -> '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
            ) = 'object'
        AND {metadata} -> '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
                -> 'complete' = 'true'::jsonb
        AND jsonb_typeof(
                {metadata} -> '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
                    -> 'contract_id'
            ) = 'string'
        AND jsonb_typeof(
                {metadata} -> '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
                    -> 'proof_sha256'
            ) = 'string'
    """


def _artifact_publication_metadata_hash_sql(metadata: str) -> str:
    """Hash one legacy publication-metadata object in PostgreSQL."""

    if monolith_override("is_source_storage_required", is_source_storage_required)():
        return "NULL::text"
    metadata_hash = monolith_override("storage_relation", storage_relation)(
        monolith_attr("_schema")(), "provider_directory_subset_payload_sha256"
    )
    return f"{metadata_hash}({metadata})"


def _artifact_legacy_content_proof_valid_sql(
    metadata: str,
    proof: str,
    evidence_run_id: str,
    *,
    selected_resources: str | None = None,
    resource_hashes: str | None = None,
    resource_counts: str | None = None,
) -> str:
    """Validate one legacy proof entirely inside PostgreSQL."""

    legacy_validator = monolith_override("storage_relation", storage_relation)(
        monolith_attr("_schema")(), "provider_directory_subset_content_proof_valid"
    )
    expected_source_ids = monolith_override("_artifact_normalized_text_scope_sql", _artifact_normalized_text_scope_sql)(
        f"{metadata} -> 'source_ids'"
    )
    expected_selected_resources = monolith_override(
        "_artifact_normalized_text_scope_sql", _artifact_normalized_text_scope_sql
    )(selected_resources or f"{metadata} -> 'selected_resources'")
    expected_resource_hashes = resource_hashes or f"{proof} -> 'resource_hashes'"
    expected_resource_counts = resource_counts or f"{proof} -> 'resource_counts'"
    return f"""
        {legacy_validator}(
            {proof},
            dataset.dataset_id::text,
            dataset.endpoint_id::text,
            ({evidence_run_id})::text,
            {expected_source_ids},
            {expected_selected_resources},
            dataset.dataset_hash::text,
            dataset.resource_count,
            {expected_resource_hashes},
            {expected_resource_counts}
        ) IS TRUE
    """


def _artifact_normalized_text_scope_sql(raw_scope: str) -> str:
    """Normalize one JSON string array like proof finalization does."""

    return f"""
        CASE
            WHEN jsonb_typeof({raw_scope}) <> 'array' THEN '[]'::jsonb
            WHEN EXISTS (
                SELECT 1
                  FROM jsonb_array_elements({raw_scope}) AS raw_scope_item(value)
                 WHERE jsonb_typeof(raw_scope_item.value) <> 'string'
            ) THEN '[]'::jsonb
            ELSE (
                SELECT COALESCE(
                           jsonb_agg(scope_value ORDER BY scope_value),
                           '[]'::jsonb
                       )
                  FROM (
                      SELECT DISTINCT btrim(raw_scope_item.value) AS scope_value
                        FROM jsonb_array_elements_text({raw_scope})
                             AS raw_scope_item(value)
                       WHERE btrim(raw_scope_item.value) <> ''
                  ) AS normalized_scope
            )
        END
    """


def _artifact_semantic_legacy_proof_sql(proof: str) -> str:
    """Project semantic proof bytes into the deployed shard validator shape."""

    canonical_sha256 = monolith_override("storage_relation", storage_relation)(
        monolith_attr("_schema")(), "provider_directory_subset_canonical_sha256"
    )
    legacy_unsigned = f"""
        (
            {proof} - ARRAY[
                'proof_resource_scope',
                'resource_hash_contract',
                'semantic_projection_as_of',
                'semantic_union',
                'proof_sha256'
            ]::text[]
            || jsonb_build_object(
                   'contract_id',
                   '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID", PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID)}',
                   'selected_resources',
                   {proof} -> 'proof_resource_scope'
               )
        )
    """
    return f"""(
        WITH legacy_unsigned AS MATERIALIZED (
            SELECT {legacy_unsigned} AS proof
        )
        SELECT legacy_unsigned.proof
               || jsonb_build_object(
                      'proof_sha256',
                      {canonical_sha256}(legacy_unsigned.proof)
                  )
          FROM legacy_unsigned
    )"""


def _artifact_semantic_union_valid_sql(proof: str) -> str:
    """Validate the bounded semantic-only aggregate fields."""

    semantic_union = f"({proof} -> 'semantic_union')"
    semantic_fields = "'added_name_count', 'collision_identities', 'observation_variants', 'union_name_count'"
    return f"""
        CASE
            WHEN jsonb_typeof({semantic_union}) = 'object' THEN
                {semantic_union} ?& ARRAY[{semantic_fields}]::text[]
                AND {semantic_union} - ARRAY[{semantic_fields}]::text[] =
                    '{{}}'::jsonb
                AND NOT EXISTS (
                    SELECT 1
                      FROM jsonb_each({semantic_union})
                           AS semantic_metric(field_name, field_value)
                     WHERE jsonb_typeof(field_value) <> 'number'
                        OR field_value #>> '{{}}' !~ '^(0|[1-9][0-9]*)$'
                )
            ELSE false
        END
    """


def _artifact_semantic_scope_valid_sql(metadata: str, proof: str) -> str:
    """Validate the canonical date and selected-resource subset."""

    projection_date = f"{proof} ->> 'semantic_projection_as_of'"
    selected_resources = monolith_override("_artifact_normalized_text_scope_sql", _artifact_normalized_text_scope_sql)(
        f"{metadata} -> 'selected_resources'"
    )
    proof_resource_scope = monolith_override(
        "_artifact_normalized_text_scope_sql", _artifact_normalized_text_scope_sql
    )(f"{proof} -> 'proof_resource_scope'")
    return f"""
        CASE
            WHEN {projection_date} ~
                 '^[0-9]{{4}}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])$'
            THEN pg_catalog.pg_input_is_valid({projection_date}, 'date')
            ELSE false
        END
        AND ({proof_resource_scope}) @> ({selected_resources})
    """


def _artifact_semantic_content_proof_valid_sql(
    metadata: str,
    proof: str,
    evidence_run_id: str,
    hash_contract: str,
) -> str:
    """Validate one semantic proof entirely inside PostgreSQL."""

    canonical_sha256 = monolith_override("storage_relation", storage_relation)(
        monolith_attr("_schema")(), "provider_directory_subset_canonical_sha256"
    )
    legacy_proof = monolith_override("_artifact_semantic_legacy_proof_sql", _artifact_semantic_legacy_proof_sql)(proof)
    full_shards_valid = monolith_override(
        "_artifact_legacy_content_proof_valid_sql", _artifact_legacy_content_proof_valid_sql
    )(
        metadata,
        legacy_proof,
        evidence_run_id,
        selected_resources=f"{proof} -> 'proof_resource_scope'",
        resource_hashes=f"{proof} -> 'resource_hashes'",
        resource_counts=f"{proof} -> 'resource_counts'",
    )
    semantic_union_valid = monolith_override("_artifact_semantic_union_valid_sql", _artifact_semantic_union_valid_sql)(
        proof
    )
    semantic_scope_valid = monolith_override("_artifact_semantic_scope_valid_sql", _artifact_semantic_scope_valid_sql)(
        metadata, proof
    )
    selected_resources = monolith_override("_artifact_normalized_text_scope_sql", _artifact_normalized_text_scope_sql)(
        f"{metadata} -> 'selected_resources'"
    )
    return f"""
        jsonb_typeof({proof}) = 'object'
        AND {proof} -> 'complete' = 'true'::jsonb
        AND {proof} ->> 'dataset_id' = dataset.dataset_id
        AND {proof} ->> 'endpoint_id' = dataset.endpoint_id
        AND {proof} ->> 'acquisition_root_run_id' = {evidence_run_id}
        AND {proof} -> 'selected_resources' = ({selected_resources})
        AND {proof} ->> 'dataset_hash' = dataset.dataset_hash
        AND {proof} -> 'resource_count' = to_jsonb(dataset.resource_count)
        AND jsonb_typeof({proof} -> 'resource_hashes') = 'object'
        AND jsonb_typeof({proof} -> 'resource_counts') = 'object'
        AND {proof} ->> 'resource_hash_contract' = ({hash_contract})
        AND {proof} -> 'semantic_projection_as_of' =
            {metadata} -> 'semantic_projection_as_of'
        AND {proof} -> 'proof_resource_scope' =
            {metadata} -> 'proof_resource_scope'
        AND ({semantic_scope_valid})
        AND ({semantic_union_valid})
        AND {proof} ->> 'proof_sha256' ~ '^[0-9a-f]{{64}}$'
        AND {canonical_sha256}({proof} - 'proof_sha256') =
            {proof} ->> 'proof_sha256'
        AND ({full_shards_valid})
    """


def _artifact_content_proof_valid_sql(
    metadata: str,
    evidence_run_id: str,
) -> str:
    """Validate one full stored proof without returning its shard array."""

    proof = f"({metadata} -> '{monolith_override('PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY', PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}')"
    hash_contract = monolith_override(
        "_artifact_normalized_resource_hash_contract_sql", _artifact_normalized_resource_hash_contract_sql
    )(metadata)
    legacy_valid = monolith_override(
        "_artifact_legacy_content_proof_valid_sql", _artifact_legacy_content_proof_valid_sql
    )(
        metadata,
        proof,
        evidence_run_id,
    )
    semantic_valid = monolith_override(
        "_artifact_semantic_content_proof_valid_sql", _artifact_semantic_content_proof_valid_sql
    )(
        metadata,
        proof,
        evidence_run_id,
        hash_contract,
    )
    return f"""
        CASE
            WHEN NOT ({metadata} ? '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}')
            THEN true
            WHEN NOT (({proof} ->> 'dataset_hash' ~ '^[0-9a-f]{{64}}$') IS TRUE)
            THEN false
            WHEN {proof} ->> 'contract_id' =
                 '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID", PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID)}'
                 AND ({hash_contract}) IN (
                     '{monolith_override("LEGACY_RESOURCE_HASH_CONTRACT", LEGACY_RESOURCE_HASH_CONTRACT)}',
                     '{monolith_override("TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT", TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT)}'
                 )
            THEN ({legacy_valid})
            WHEN (
                    ({hash_contract}) =
                        '{monolith_override("SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT)}'
                AND {proof} ->> 'contract_id' =
                    '{monolith_override("PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID", PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID)}'
            ) OR (
                    ({hash_contract}) =
                        '{monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)}'
                AND {proof} ->> 'contract_id' =
                    '{monolith_override("PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID", PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID)}'
            )
            THEN ({semantic_valid})
            ELSE false
        END
    """


def _artifact_admission_seal_shape_valid_sql(
    dataset_alias: str = "dataset",
) -> str:
    """Return the complete fixed-size receipt predicate for either kind."""

    digest_function = monolith_override("storage_relation", storage_relation)(
        monolith_attr("_schema")(),
        "provider_directory_endpoint_dataset_admission_metadata_sha256",
    )
    return f"""
        {dataset_alias}.content_proof_admission_version = {monolith_override("ADMISSION_SEAL_VERSION", ADMISSION_SEAL_VERSION)}
        AND {dataset_alias}.content_proof_admission_kind IN (
                '{monolith_override("ADMISSION_KIND_GENERIC", ADMISSION_KIND_GENERIC)}', '{monolith_override("ADMISSION_KIND_UHC_CANONICAL", ADMISSION_KIND_UHC_CANONICAL)}'
            )
        AND {dataset_alias}.content_proof_admission_sha256 ~ '^[0-9a-f]{{64}}$'
        AND jsonb_typeof({dataset_alias}.publication_metadata_summary_json) = 'object'
        AND {dataset_alias}.publication_metadata_sha256 ~ '^[0-9a-f]{{64}}$'
        AND {dataset_alias}.content_proof_resource_types IS NOT NULL
        AND {dataset_alias}.publication_metadata_sha256 = {digest_function}(
                {dataset_alias}.publication_metadata_summary_json,
                {dataset_alias}.content_proof_admission_version,
                {dataset_alias}.content_proof_admission_kind::text,
                {dataset_alias}.content_proof_admission_sha256::text,
                {dataset_alias}.content_proof_resource_types
            )
    """


def _artifact_admission_seal_valid_sql(dataset_alias: str = "dataset") -> str:
    """Return the complete fixed-size generic proof receipt predicate."""

    return f"""
        ({monolith_override("_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql)(dataset_alias)})
        AND {dataset_alias}.content_proof_admission_kind =
            '{monolith_override("ADMISSION_KIND_GENERIC", ADMISSION_KIND_GENERIC)}'
    """


def _artifact_admission_seal_absent_sql(
    dataset_alias: str = "dataset",
) -> str:
    """Require every seal field to be absent before legacy fallback."""

    return (
        "num_nonnulls("
        + ", ".join(
            f"{dataset_alias}.{field_name}"
            for field_name in (
                "publication_metadata_summary_json",
                "publication_metadata_sha256",
                "content_proof_admission_version",
                "content_proof_admission_kind",
                "content_proof_admission_sha256",
                "content_proof_resource_types",
            )
        )
        + ") = 0"
    )


def _artifact_seal_receipt_consistent_sql(
    dataset_alias: str = "dataset",
) -> str:
    """Fail closed when a compact receipt diverges from a sealed summary."""

    receipt = f"{dataset_alias}.artifact_selection_receipt_json"
    summary = f"{dataset_alias}.publication_metadata_summary_json"
    proof = f"{receipt} -> '{monolith_override('PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY', PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'"
    hash_contract = f"{summary} ->> '{monolith_override('RESOURCE_HASH_CONTRACT_METADATA_KEY', RESOURCE_HASH_CONTRACT_METADATA_KEY)}'"
    expected_contract = f"""CASE
        WHEN {hash_contract} = '{monolith_override("SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT)}'
        THEN '{monolith_override("PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID", PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID)}'
        WHEN {hash_contract} = '{monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)}'
        THEN '{monolith_override("PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID", PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID)}'
        ELSE '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID", PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID)}'
    END"""
    return f"""
        {receipt} IS NULL OR (
            {dataset_alias}.content_proof_admission_kind =
                '{monolith_override("ADMISSION_KIND_GENERIC", ADMISSION_KIND_GENERIC)}'
            AND jsonb_typeof({receipt}) = 'object'
            AND {receipt} ?& ARRAY[
                    '{monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)}',
                    '{monolith_override("PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY", PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY)}',
                    '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
                ]::text[]
            AND {proof} -> 'complete' = 'true'::jsonb
            AND {summary} @> (
                    {receipt}
                    - '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
                )
            AND {proof} ->> 'contract_id' = ({expected_contract})
            AND {proof} ->> 'proof_sha256' =
                {dataset_alias}.content_proof_admission_sha256
            AND {receipt} -> '{monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)}'
                    -> 'resource_hashes' =
                {summary} -> '{monolith_override("ADMISSION_GENERIC_PROOF_SUMMARY_KEY", ADMISSION_GENERIC_PROOF_SUMMARY_KEY)}'
                    -> 'resource_hashes'
            AND {receipt} -> '{monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)}'
                    -> 'resource_counts' =
                {summary} -> '{monolith_override("ADMISSION_GENERIC_PROOF_SUMMARY_KEY", ADMISSION_GENERIC_PROOF_SUMMARY_KEY)}'
                    -> 'resource_counts'
            AND {receipt}
                    -> '{monolith_override("PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY", PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY)}'
                    -> 'resource_counts' =
                {summary} -> '{monolith_override("ADMISSION_GENERIC_PROOF_SUMMARY_KEY", ADMISSION_GENERIC_PROOF_SUMMARY_KEY)}'
                    -> 'resource_counts'
        )
    """


def _artifact_legacy_metadata_is_bounded_sql(
    metadata: str,
    dataset_alias: str = "dataset",
) -> str:
    """Permit old raw-proof reads only below explicit byte/shard ceilings."""

    proof = f"({metadata} -> '{monolith_override('PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY', PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}')"
    return f"""
        CASE
            WHEN NOT ({monolith_override("_artifact_admission_seal_absent_sql", _artifact_admission_seal_absent_sql)(dataset_alias)})
              OR {dataset_alias}.artifact_selection_receipt_json IS NOT NULL
            THEN false
            ELSE CASE
                WHEN {metadata} IS NULL
                THEN false
                ELSE CASE
                    WHEN NOT ({metadata} ?
                              '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}')
                    THEN true
                    WHEN jsonb_typeof({proof} -> 'shards') = 'array'
                    THEN jsonb_array_length({proof} -> 'shards')
                             <= {monolith_override("ADMISSION_LEGACY_SHARD_MAX_COUNT", ADMISSION_LEGACY_SHARD_MAX_COUNT)}
                    ELSE true
                END
            END
        END
    """


def _artifact_candidate_metadata_admitted_sql(
    metadata: str,
    dataset_alias: str = "dataset",
) -> str:
    """Admit a fixed receipt or bounded legacy metadata."""

    return f"""
        ({
        monolith_override("_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql)(
            dataset_alias
        )
    })
        OR ({
        monolith_override("_artifact_legacy_metadata_is_bounded_sql", _artifact_legacy_metadata_is_bounded_sql)(
            metadata,
            dataset_alias,
        )
    })
    """


def _artifact_candidate_metadata_gate_sql(
    metadata: str,
    content_proof_admitted: str | None,
) -> str:
    """Return the candidate metadata guard when a receipt marker is present."""

    if content_proof_admitted is None:
        return ""
    return f"({monolith_override('_artifact_candidate_metadata_admitted_sql', _artifact_candidate_metadata_admitted_sql)(metadata)}) AND "


def _artifact_safe_publication_metadata_sql(
    dataset_alias: str = "dataset",
) -> str:
    """Return sealed summary, bounded legacy JSON, or SQL NULL."""

    return f"""
        CASE
            WHEN {monolith_override("_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql)(dataset_alias)}
            THEN {dataset_alias}.publication_metadata_summary_json
            WHEN {monolith_override("_artifact_admission_seal_absent_sql", _artifact_admission_seal_absent_sql)(dataset_alias)}
             AND {dataset_alias}.artifact_selection_receipt_json IS NULL
            THEN CASE
                WHEN octet_length(
                         {dataset_alias}.publication_metadata_json::text
                     ) > {monolith_override("ADMISSION_LEGACY_METADATA_MAX_BYTES", ADMISSION_LEGACY_METADATA_MAX_BYTES)}
                THEN NULL::jsonb
                ELSE CASE
                    WHEN jsonb_typeof(
                             {dataset_alias}.publication_metadata_json::jsonb
                         ) = 'object'
                    THEN {dataset_alias}.publication_metadata_json::jsonb
                    ELSE NULL::jsonb
                END
            END
            ELSE NULL::jsonb
        END
    """


def _artifact_content_proof_admitted_marker_sql(
    metadata: str,
    dataset_alias: str = "dataset",
) -> str:
    """Return true for a valid seal, NULL for safe legacy, false otherwise."""

    return f"""
        CASE
            WHEN {
        monolith_override("_artifact_admission_seal_valid_sql", _artifact_admission_seal_valid_sql)(dataset_alias)
    } THEN true
            WHEN {
        monolith_override("_artifact_legacy_metadata_is_bounded_sql", _artifact_legacy_metadata_is_bounded_sql)(
            metadata,
            dataset_alias,
        )
    } THEN NULL::boolean
            ELSE false
        END
    """
