# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL templates and builders for validated dataset publication, proofs, and receipt updates."""

from __future__ import annotations

import json
from typing import Any

from db.models import ProviderDirectoryEndpointDataset
from process import provider_directory_named_edition as named_source_editions
from process.importers.provider_directory.artifact_sql.content_proof_sql import (
    _artifact_admission_seal_shape_valid_sql,
    _artifact_legacy_metadata_is_bounded_sql,
    _artifact_safe_publication_metadata_sql,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ENDPOINT_DATASET_PUBLISHED,
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDataset,
    _json_default,
)
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_CONTRACT_ID,
    SOURCE_SUMMARY_CONTRACT_VERSION,
    SOURCE_SUMMARY_METADATA_KEY,
    SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID,
)
from process.uhc_final_publication_contract import PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY
from process.uhc_retained_summary_contract import (
    UHC_RETAINED_PUBLICATION_CONTRACT_ID,
    UHC_RETAINED_PUBLICATION_METADATA_KEY,
    UHC_RETAINED_SOURCE_ID,
    UHC_RETAINED_SUMMARY_INPUT_CONTRACT_ID,
    UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY,
)

__all__ = (
    "_PUBLISH_VALIDATED_ARTIFACT_DATASET_SQL",
    "_artifact_dataset_publication_statement",
    "_artifact_publication_identity_sql",
    "_artifact_publication_parameters",
    "_artifact_publish_eligibility_metadata_columns",
    "_artifact_selection_receipt_update_sql",
    "_artifact_source_summary_candidate_sql",
    "_legacy_publication_proof_sql",
    "_sealed_publication_proof_sql",
)


def _artifact_publish_eligibility_metadata_columns() -> str:
    """Return only metadata fields used by the final publication gate."""
    return f"""
        {monolith_override("UHC_RETAINED_PUBLICATION_METADATA_KEY", UHC_RETAINED_PUBLICATION_METADATA_KEY)} jsonb,
        source_ids jsonb,
        selected_resources jsonb,
        {monolith_override("UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY", UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY)} jsonb,
        {monolith_override("PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY", PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY)} jsonb,
        {monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)} jsonb
    """


_PUBLISH_VALIDATED_ARTIFACT_DATASET_SQL = """
            WITH artifact_publish_candidate_json AS MATERIALIZED (
            SELECT candidate.dataset_id,
                   candidate.endpoint_id,
                   __SAFE_PUBLICATION_METADATA__
                       AS full_metadata_jsonb
              FROM __ENDPOINT_DATASET_TABLE__ AS candidate
             WHERE candidate.dataset_id = :dataset_id
               AND candidate.endpoint_id = :endpoint_id
            ), artifact_publish_candidate_metadata AS MATERIALIZED (
            SELECT candidate.dataset_id AS candidate_dataset_id,
                   candidate.endpoint_id AS candidate_endpoint_id,
                   COALESCE(
                       candidate.full_metadata_jsonb
                           ? :uhc_publication_key,
                       false
                   ) AS uhc_publication_present,
                   to_jsonb(metadata_fields)
                       AS eligibility_metadata_jsonb
              FROM artifact_publish_candidate_json AS candidate
              CROSS JOIN LATERAL jsonb_to_record(
                   CASE
                       WHEN jsonb_typeof(candidate.full_metadata_jsonb)
                           = 'object'
                       THEN candidate.full_metadata_jsonb
                       ELSE '{}'::jsonb
                   END
              ) AS metadata_fields(
                   __ARTIFACT_PUBLISH_ELIGIBILITY_METADATA_COLUMNS__
              )
            )
            UPDATE __ENDPOINT_DATASET_TABLE__
               SET status = :published_status,
                   is_current = true,
                   published_at = now(),
                   superseded_at = NULL
              FROM artifact_publish_candidate_metadata AS candidate
             WHERE dataset_id = :dataset_id
               AND endpoint_id = :endpoint_id
               AND candidate.candidate_dataset_id = dataset_id
               AND candidate.candidate_endpoint_id = endpoint_id
               AND COALESCE(acquisition_root_run_id, import_run_id)
                   IS NOT DISTINCT FROM :evidence_run_id
               AND previous_dataset_id IS NOT DISTINCT FROM :incumbent_dataset_id
               AND dataset_hash IS NOT DISTINCT FROM :dataset_hash
               AND status = :validated_status
               AND is_current = false
               AND validated_at IS NOT NULL
               AND superseded_at IS NULL
               AND (
                    NOT (
                        candidate.uhc_publication_present
                        OR COALESCE(
                            candidate.eligibility_metadata_jsonb -> 'source_ids',
                            '[]'::jsonb
                        ) @> jsonb_build_array(CAST(:uhc_source_id AS text))
                    )
                    OR (
                        candidate.eligibility_metadata_jsonb
                            -> :uhc_publication_key ->> 'contract_id'
                            = :uhc_publication_contract_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :uhc_publication_key -> 'complete'
                            = 'true'::jsonb
                        AND candidate.eligibility_metadata_jsonb
                            -> :uhc_publication_key ->> 'source_id'
                            = :uhc_source_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :uhc_publication_key ->> 'dataset_id'
                            = dataset_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :uhc_publication_key
                            ->> 'acquisition_root_run_id'
                            = acquisition_root_run_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :uhc_publication_key
                            ->> 'semantic_contract_id'
                            = :uhc_semantic_contract_id
                        AND candidate.eligibility_metadata_jsonb -> 'source_ids'
                            = jsonb_build_array(CAST(:uhc_source_id AS text))
                        AND candidate.eligibility_metadata_jsonb
                            -> 'selected_resources'
                            = CAST(:uhc_selected_resources AS jsonb)
                        AND candidate.eligibility_metadata_jsonb
                            -> :uhc_summary_input_key -> 'complete'
                            = 'true'::jsonb
                        AND candidate.eligibility_metadata_jsonb
                            -> :uhc_summary_input_key ->> 'contract_id'
                            = :uhc_summary_input_contract_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :uhc_summary_input_key ->> 'source_id'
                            = :uhc_source_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :uhc_summary_input_key
                            ->> 'semantic_contract_id'
                            = :uhc_semantic_contract_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :uhc_summary_input_key ->> 'input_sha256'
                            = candidate.eligibility_metadata_jsonb
                                -> :uhc_publication_key
                                ->> 'summary_input_sha256'
                        AND candidate.eligibility_metadata_jsonb
                            -> :outcome_key -> 'complete'
                            = 'true'::jsonb
                        AND CAST(
                            candidate.eligibility_metadata_jsonb
                                -> :outcome_key ->> 'version'
                            AS integer
                        ) = 1
                        AND candidate.eligibility_metadata_jsonb
                            -> :outcome_key ->> 'dataset_id'
                            = dataset_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :outcome_key ->> 'endpoint_id'
                            = endpoint_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :outcome_key
                            ->> 'acquisition_root_run_id'
                            = acquisition_root_run_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :outcome_key ->> 'dataset_hash'
                            = dataset_hash
                        AND CAST(
                            candidate.eligibility_metadata_jsonb
                                -> :outcome_key ->> 'resource_count'
                            AS bigint
                        ) = resource_count
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key ->> 'dataset_id'
                            = dataset_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key ->> 'endpoint_id'
                            = endpoint_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key -> 'complete'
                            = 'true'::jsonb
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key ->> 'contract_id'
                            = :source_summary_contract_id
                        AND CAST(
                            candidate.eligibility_metadata_jsonb
                                -> :source_summary_key ->> 'contract_version'
                            AS integer
                        ) = :source_summary_contract_version
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key
                            ->> 'acquisition_root_run_id'
                            = acquisition_root_run_id
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key ->> 'dataset_hash'
                            = dataset_hash
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key
                            ->> 'semantic_contract_id'
                            = :uhc_semantic_contract_id
                        AND CAST(
                            candidate.eligibility_metadata_jsonb
                                -> :source_summary_key ->> 'total_resources'
                            AS bigint
                        ) = resource_count
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key -> 'resource_counts'
                            = candidate.eligibility_metadata_jsonb
                                -> :outcome_key -> 'resource_counts'
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key -> 'source_ids'
                            = candidate.eligibility_metadata_jsonb
                                -> :outcome_key -> 'source_ids'
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key -> 'source_ids'
                            = candidate.eligibility_metadata_jsonb -> 'source_ids'
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key -> 'selected_resources'
                            = candidate.eligibility_metadata_jsonb
                                -> :outcome_key -> 'selected_resources'
                        AND candidate.eligibility_metadata_jsonb
                            -> :source_summary_key -> 'selected_resources'
                            = candidate.eligibility_metadata_jsonb
                                -> 'selected_resources'
                    )
               );
"""


def _artifact_dataset_publication_params(
    dataset: ProviderDirectoryArtifactDataset,
    published_status: str,
) -> dict[str, Any]:
    return dict(
        dataset_id=dataset.dataset_id,
        endpoint_id=dataset.endpoint_id,
        evidence_run_id=dataset.evidence_run_id,
        incumbent_dataset_id=dataset.expected_incumbent_dataset_id,
        dataset_hash=dataset.dataset_hash,
        validated_status=monolith_attr("ENDPOINT_DATASET_VALIDATED"),
        published_status=published_status,
        uhc_publication_key=monolith_override(
            "UHC_RETAINED_PUBLICATION_METADATA_KEY", UHC_RETAINED_PUBLICATION_METADATA_KEY
        ),
        uhc_publication_contract_id=monolith_override(
            "UHC_RETAINED_PUBLICATION_CONTRACT_ID", UHC_RETAINED_PUBLICATION_CONTRACT_ID
        ),
        uhc_summary_input_key=monolith_override(
            "UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY", UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY
        ),
        uhc_summary_input_contract_id=(
            monolith_override("UHC_RETAINED_SUMMARY_INPUT_CONTRACT_ID", UHC_RETAINED_SUMMARY_INPUT_CONTRACT_ID)
        ),
        uhc_source_id=monolith_override("UHC_RETAINED_SOURCE_ID", UHC_RETAINED_SOURCE_ID),
        uhc_selected_resources=monolith_override("json", json).dumps(sorted(monolith_attr("UHC_SUPPORTED_RESOURCES"))),
        uhc_semantic_contract_id=monolith_override(
            "SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID", SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID
        ),
        outcome_key=monolith_override(
            "PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY",
            PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
        ),
        source_summary_key=monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY),
        source_summary_contract_id=monolith_override("SOURCE_SUMMARY_CONTRACT_ID", SOURCE_SUMMARY_CONTRACT_ID),
        source_summary_contract_version=monolith_override(
            "SOURCE_SUMMARY_CONTRACT_VERSION", SOURCE_SUMMARY_CONTRACT_VERSION
        ),
    )


def _artifact_dataset_publication_statement(
    dataset: ProviderDirectoryArtifactDataset,
) -> tuple[str, dict[str, Any]]:
    """Share the exact final eligibility predicate across original native transactions."""
    published_status = monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)
    publish_sql = (
        monolith_override("_PUBLISH_VALIDATED_ARTIFACT_DATASET_SQL", _PUBLISH_VALIDATED_ARTIFACT_DATASET_SQL)
        .replace(
            "__ENDPOINT_DATASET_TABLE__",
            monolith_attr("_qt")(
                monolith_attr("_schema")(),
                monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__,
            ),
        )
        .replace(
            "__SAFE_PUBLICATION_METADATA__",
            monolith_override("_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql)(
                "candidate"
            ),
        )
        .replace(
            "__ARTIFACT_PUBLISH_ELIGIBILITY_METADATA_COLUMNS__",
            monolith_override(
                "_artifact_publish_eligibility_metadata_columns", _artifact_publish_eligibility_metadata_columns
            )(),
        )
    )
    parameters_by_name = _artifact_dataset_publication_params(dataset, published_status)
    if dataset.source_id == "cms-npd" and dataset.status == published_status and dataset.is_current is False:
        if not dataset.published_at:
            raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
                "cms_serving_candidate_seal_required"
            )
        assignment = "SET status = :published_status,\n                   is_current = true,\n                   published_at = now(),"
        predicate = "AND status = :validated_status"
        if publish_sql.count(assignment) != 1 or publish_sql.count(predicate) != 1:
            raise RuntimeError("cms_serving_publication_template_changed")
        publish_sql = publish_sql.replace(assignment, "SET is_current = true,", 1).replace(
            predicate,
            "AND status = :published_status "
            "AND published_at=CAST(CAST(:cms_sealed_at AS text) AS timestamp) "
            "AND candidate.eligibility_metadata_jsonb->'source_ids'='[\"cms-npd\"]'::jsonb",
            1,
        )
        parameters_by_name.pop("validated_status")
        parameters_by_name["cms_sealed_at"] = dataset.published_at
    return publish_sql, parameters_by_name


def _artifact_publication_identity_sql() -> str:
    """Return the immutable dataset identity used by additive proof writes."""

    return """
           dataset.dataset_id = :dataset_id
           AND dataset.endpoint_id = :endpoint_id
           AND COALESCE(
                   dataset.acquisition_root_run_id,
                   dataset.import_run_id
               ) IS NOT DISTINCT FROM :evidence_run_id
           AND dataset.previous_dataset_id IS NOT DISTINCT FROM
               :previous_dataset_id
           AND dataset.dataset_hash IS NOT DISTINCT FROM :dataset_hash
           AND dataset.is_current = :is_current
           AND dataset.status = :expected_status
           AND dataset.superseded_at IS NULL
    """


def _artifact_publication_parameters(
    dataset: ProviderDirectoryArtifactDataset,
    proof: dict[str, Any],
) -> dict[str, Any]:
    """Return the exact identity and proof bind parameters."""

    return {
        "proof_json": monolith_override("json", json).dumps(
            proof, sort_keys=True, default=monolith_override("_json_default", _json_default)
        ),
        "dataset_id": dataset.dataset_id,
        "endpoint_id": dataset.endpoint_id,
        "evidence_run_id": dataset.evidence_run_id,
        "previous_dataset_id": dataset.previous_dataset_id,
        "dataset_hash": dataset.dataset_hash,
        "is_current": dataset.is_current,
        "expected_status": dataset.status,
    }


def _sealed_publication_proof_sql(
    dataset_ref: str,
    metadata_digest: str,
    metadata_key: str,
    identity: str,
) -> str:
    """Return the bounded sealed-summary proof update."""

    seal_valid = monolith_override(
        "_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql
    )("dataset")
    return f"""
        UPDATE {dataset_ref} AS dataset
           SET publication_metadata_summary_json = jsonb_set(
                   dataset.publication_metadata_summary_json,
                   '{{{metadata_key}}}', CAST(:proof_json AS jsonb), true
               ),
               publication_metadata_sha256 = {metadata_digest}(
                   jsonb_set(
                       dataset.publication_metadata_summary_json,
                       '{{{metadata_key}}}', CAST(:proof_json AS jsonb), true
                   ),
                   dataset.content_proof_admission_version,
                   dataset.content_proof_admission_kind::text,
                   dataset.content_proof_admission_sha256::text,
                   dataset.content_proof_resource_types
               ),
               artifact_selection_receipt_json = NULL
         WHERE {identity}
           AND ({seal_valid});
    """


def _legacy_publication_proof_sql(
    dataset_ref: str,
    metadata_key: str,
    identity: str,
) -> str:
    """Return the capped legacy raw-metadata proof update."""

    safe_metadata = monolith_override(
        "_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql
    )("dataset")
    legacy_bounded = monolith_override(
        "_artifact_legacy_metadata_is_bounded_sql", _artifact_legacy_metadata_is_bounded_sql
    )(safe_metadata, "dataset")
    return f"""
        UPDATE {dataset_ref} AS dataset
           SET publication_metadata_json = jsonb_set(
                   {safe_metadata},
                   '{{{metadata_key}}}', CAST(:proof_json AS jsonb), true
               )
         WHERE {identity}
           AND dataset.publication_metadata_summary_json IS NULL
           AND dataset.publication_metadata_sha256 IS NULL
           AND dataset.content_proof_admission_version IS NULL
           AND dataset.content_proof_admission_kind IS NULL
           AND dataset.content_proof_admission_sha256 IS NULL
           AND dataset.content_proof_resource_types IS NULL
           AND ({legacy_bounded});
    """


def _artifact_selection_receipt_update_sql(dataset_ref: str) -> str:
    return f"""
        UPDATE {dataset_ref}
           SET artifact_selection_receipt_json = CAST(:receipt_json AS jsonb)
         WHERE dataset_id = :dataset_id
           AND endpoint_id = :endpoint_id
           AND COALESCE(acquisition_root_run_id, import_run_id)
               IS NOT DISTINCT FROM :evidence_run_id
           AND previous_dataset_id IS NOT DISTINCT FROM :previous_dataset_id
           AND dataset_hash IS NOT DISTINCT FROM :dataset_hash
           AND is_current = :is_current
           AND status = :expected_status
           AND superseded_at IS NULL
           AND (
               CAST(:sealed_proof_sha256 AS varchar) IS NULL
               OR (
                   content_proof_admission_kind = :generic_admission_kind
                   AND content_proof_admission_sha256
                       = CAST(:sealed_proof_sha256 AS varchar)
               )
           );
    """


def _artifact_source_summary_candidate_sql(dataset: ProviderDirectoryArtifactDataset | None = None) -> str:
    return monolith_override("named_source_editions", named_source_editions).artifact_source_summary_candidate_sql(
        monolith_module(), dataset
    )
