# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for artifact dataset option projections and ranking CTEs."""

from __future__ import annotations

from dataclasses import replace

from process.importers.provider_directory.artifact_sql.content_proof_sql import (
    _artifact_admission_seal_shape_valid_sql,
    _artifact_admission_seal_valid_sql,
    _artifact_content_proof_admitted_marker_sql,
    _artifact_content_proof_resources_sql,
    _artifact_content_proof_valid_sql,
    _artifact_legacy_metadata_is_bounded_sql,
    _artifact_publication_metadata_hash_sql,
    _artifact_resource_count_keys_sql,
    _artifact_safe_publication_metadata_sql,
    _artifact_seal_receipt_consistent_sql,
)
from process.importers.provider_directory.artifact_sql.eligibility_sql import (
    _artifact_bounded_publication_metadata_sql,
    _artifact_reviewed_candidate_eligibility_sql,
)
from process.importers.provider_directory.artifact_sql.subset_proof_sql import (
    _artifact_subset_completion_proof_authority_sql,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import _ArtifactDatasetProjectionOptions
from process.provider_directory_cms_npd_recovery import candidate_available_sql
from process.provider_directory_generic_source_policy import is_source_storage_required
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY
from process.provider_directory_source_summary import SOURCE_SUMMARY_METADATA_KEY

__all__ = (
    "_artifact_candidate_fallback_scope_sql",
    "_artifact_candidate_option_sql",
    "_artifact_dataset_endpoint_scope_sql",
    "_artifact_dataset_id_ranking_cte",
    "_artifact_dataset_option_projection_parts",
    "_artifact_dataset_option_projection_sql",
    "_artifact_dataset_options_cte",
    "_artifact_dataset_proof_projection_sql",
)


def _artifact_dataset_proof_projection_sql(
    metadata: str,
    options: _ArtifactDatasetProjectionOptions,
    evidence_run_id: str,
) -> str:
    """Project proof authority from a seal, receipt, or bounded legacy JSON."""

    content_proof_resources = monolith_override(
        "_artifact_content_proof_resources_sql", _artifact_content_proof_resources_sql
    )(metadata)
    content_proof_valid = monolith_override("_artifact_content_proof_valid_sql", _artifact_content_proof_valid_sql)(
        metadata, evidence_run_id
    )
    receipt_state = options.normalized_receipt_state or "false"
    receipt_present = options.content_proof_present_sql or "false"
    receipt_contract = options.content_proof_contract_id_sql or "NULL::text"
    receipt_sha256 = options.content_proof_sha256_sql or "NULL::text"
    receipt_resources = monolith_override("_artifact_resource_count_keys_sql", _artifact_resource_count_keys_sql)(
        f"{metadata} -> '{monolith_override('SOURCE_SUMMARY_METADATA_KEY', SOURCE_SUMMARY_METADATA_KEY)}' -> 'resource_counts'"
    )
    return f"""        CASE
            WHEN {options.metadata_sealed} THEN false
            ELSE ({receipt_state})
        END AS normalized_receipt_present,
        CASE
            WHEN {options.metadata_sealed} THEN NULL::text
            WHEN ({receipt_state}) THEN ({receipt_contract})
            ELSE NULL::text
        END AS content_proof_contract_id,
        CASE
            WHEN {options.metadata_sealed} THEN NULL::text
            WHEN ({receipt_state}) THEN ({receipt_sha256})
            ELSE NULL::text
        END AS content_proof_sha256,
        CASE
            WHEN {options.content_proof_sealed} THEN true
            WHEN {options.metadata_sealed} THEN false
            WHEN ({receipt_state}) THEN ({receipt_present})
            WHEN {options.legacy_bounded} THEN
                {metadata} ? '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
            ELSE false
        END AS content_proof_present,
        CASE
            WHEN {options.metadata_sealed} THEN ({options.seal_consistent})
            WHEN ({receipt_state}) THEN true
            WHEN {options.legacy_bounded} THEN ({content_proof_valid})
            ELSE false
        END AS content_proof_valid,
        CASE
            WHEN {options.content_proof_sealed}
            THEN to_jsonb(dataset.content_proof_resource_types)
            WHEN {options.metadata_sealed} THEN NULL
            WHEN ({receipt_state}) THEN ({receipt_resources})
            WHEN {options.legacy_bounded} THEN ({content_proof_resources})
            ELSE NULL
        END AS content_proof_resources"""


def _artifact_dataset_option_projection_sql(
    metadata: str,
    *,
    options: _ArtifactDatasetProjectionOptions = (_ArtifactDatasetProjectionOptions()),
) -> str:
    """Return the explicit bounded dataset-option projection."""
    if monolith_override("is_source_storage_required", is_source_storage_required)():
        options = monolith_override("replace", replace)(
            options,
            metadata_sealed=f"({options.metadata_sealed}) AND ({options.seal_consistent})",
            legacy_bounded="false",
            normalized_receipt_state=None,
        )
    bounded_metadata = monolith_override(
        "_artifact_bounded_publication_metadata_sql", _artifact_bounded_publication_metadata_sql
    )(metadata)
    evidence_run_id = "COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)"
    metadata_hash = monolith_override(
        "_artifact_publication_metadata_hash_sql", _artifact_publication_metadata_hash_sql
    )(metadata)
    proof_projection = monolith_override(
        "_artifact_dataset_proof_projection_sql", _artifact_dataset_proof_projection_sql
    )(metadata, options, evidence_run_id)
    proof_authority = monolith_override(
        "_artifact_subset_completion_proof_authority_sql", _artifact_subset_completion_proof_authority_sql
    )("dataset", metadata)
    return f"""
        dataset.dataset_id,
        dataset.endpoint_id,
        {evidence_run_id} AS evidence_run_id,
        dataset.previous_dataset_id,
        dataset.dataset_hash,
        dataset.status,
        dataset.is_current,
        dataset.resource_count,
        dataset.superseded_at,
        dataset.validated_at,
        dataset.completion_proof_required_version,
        dataset.completion_proof_sha256,
        {metadata} -> 'source_ids' AS publication_source_ids,
        COALESCE({metadata} -> 'selected_resources', '[]'::jsonb) AS selected_resources,
        {metadata} -> 'expected_resources' AS recorded_expected_resources,
        ({bounded_metadata}) AS publication_metadata_fields,
        CASE
            WHEN {options.metadata_sealed} THEN dataset.publication_metadata_sha256
            WHEN {options.legacy_bounded} THEN {metadata_hash}
            ELSE NULL
        END AS publication_metadata_hash,
        dataset.content_proof_admission_sha256,
        (({options.content_proof_sealed}) AND ({options.seal_consistent})) AS generic_admission_sealed,
        dataset.artifact_selection_receipt_json IS NOT NULL AS artifact_selection_receipt_present,
        ({proof_authority}) ->> 'cutoff' AS completion_proof_cutoff,
{proof_projection}
    """


def _artifact_dataset_option_projection_parts(
    project_artifact_fields: bool,
) -> tuple[str, str]:
    """Return the projection and join needed by one resolver mode."""

    if not project_artifact_fields:
        return (
            """
        dataset.dataset_id,
        dataset.endpoint_id,
        dataset.acquisition_root_run_id AS evidence_run_id,
        dataset.status,
        dataset.is_current,
        dataset.superseded_at
        """,
            "",
        )
    metadata = "publication.full_metadata_jsonb"
    metadata_sealed = monolith_override(
        "_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql
    )()
    content_proof_sealed = monolith_override("_artifact_admission_seal_valid_sql", _artifact_admission_seal_valid_sql)()
    legacy_bounded = monolith_override(
        "_artifact_legacy_metadata_is_bounded_sql", _artifact_legacy_metadata_is_bounded_sql
    )(metadata)
    return (
        monolith_override("_artifact_dataset_option_projection_sql", _artifact_dataset_option_projection_sql)(
            metadata,
            options=monolith_override("_ArtifactDatasetProjectionOptions", _ArtifactDatasetProjectionOptions)(
                metadata_sealed=metadata_sealed,
                content_proof_sealed=content_proof_sealed,
                legacy_bounded=legacy_bounded,
                seal_consistent=monolith_override(
                    "_artifact_seal_receipt_consistent_sql", _artifact_seal_receipt_consistent_sql
                )(),
            ),
        ),
        f"""
          CROSS JOIN LATERAL (
               SELECT {monolith_override("_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql)()}
                          AS full_metadata_jsonb
          ) AS publication
        """,
    )


def _artifact_candidate_option_sql(
    dataset_ref: str,
    source_ref: str | None,
    include_validated_candidates: bool,
    use_eligible_candidate_ids: bool,
) -> tuple[str, str]:
    """Return candidate-only joins and eligibility without raw proof output."""

    if not include_validated_candidates:
        return "", ""
    if use_eligible_candidate_ids:
        return (
            "",
            " OR dataset.dataset_id IN (SELECT dataset_id FROM eligible_candidate_ids)",
        )
    candidate_metadata = "candidate_publication.full_metadata_jsonb"
    candidate_admission = monolith_override(
        "_artifact_content_proof_admitted_marker_sql", _artifact_content_proof_admitted_marker_sql
    )(candidate_metadata)
    eligibility = (
        monolith_override("_artifact_reviewed_candidate_eligibility_sql", _artifact_reviewed_candidate_eligibility_sql)(
            dataset_ref,
            source_ref,
            metadata=candidate_metadata,
            content_proof_admitted=candidate_admission,
            use_admission_seals=False,
        )
        if source_ref
        else "true"
    )
    fallback_scope = monolith_override(
        "_artifact_candidate_fallback_scope_sql", _artifact_candidate_fallback_scope_sql
    )(source_ref)
    candidate_lateral = f"""
          CROSS JOIN LATERAL (
               SELECT CASE
                    WHEN dataset.is_current = false
                    AND dataset.status = :validated_status
                    AND dataset.superseded_at IS NULL
                    AND ({fallback_scope})
                   THEN {monolith_override("_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql)()}
                   ELSE NULL::jsonb
               END AS full_metadata_jsonb
          ) AS candidate_publication
    """
    candidate_clause = f""" OR CASE
                WHEN dataset.is_current = false
                 AND dataset.status = :validated_status
                 AND dataset.superseded_at IS NULL
                THEN {candidate_metadata} IS NOT NULL
                 AND ({eligibility})
                ELSE false
            END"""
    return candidate_lateral, candidate_clause


def _artifact_candidate_fallback_scope_sql(source_ref: str | None) -> str:
    """Keep unsealed legacy candidates on serving or configured endpoints."""

    if source_ref is None:
        return "true"
    configured_endpoint = f"NULLIF(requested_source.metadata_json::jsonb ->> '{monolith_attr('PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY')}', '')"
    return f"""
        ({monolith_override("_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql)()})
        OR (
            NOT ({monolith_override("_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql)()})
            AND EXISTS (
                SELECT 1
                  FROM {source_ref} AS requested_source
                 WHERE dataset.endpoint_id IN (
                           requested_source.endpoint_id,
                           {configured_endpoint}
                       )
            )
        )
    """


def _artifact_dataset_options_cte(
    dataset_ref: str,
    source_ref: str | None = None,
    *,
    scope_endpoint_ids: bool = False,
    scope_requested_endpoint_ids: bool = False,
    include_validated_candidates: bool = True,
    use_eligible_candidate_ids: bool = False,
) -> str:
    """Select current rows and, when requested, admitted candidates."""
    candidate_lateral, validated_candidate_clause = monolith_override(
        "_artifact_candidate_option_sql", _artifact_candidate_option_sql
    )(
        dataset_ref,
        source_ref,
        include_validated_candidates,
        use_eligible_candidate_ids,
    )
    endpoint_scope = monolith_override("_artifact_dataset_endpoint_scope_sql", _artifact_dataset_endpoint_scope_sql)(
        scope_endpoint_ids=scope_endpoint_ids,
        scope_requested_endpoint_ids=scope_requested_endpoint_ids,
    )
    option_projection, publication_lateral = monolith_override(
        "_artifact_dataset_option_projection_parts", _artifact_dataset_option_projection_parts
    )(False)
    return f"""
        dataset_options AS MATERIALIZED (
        SELECT {option_projection},
               count(*) FILTER (
                   WHERE dataset.is_current = true
                     AND dataset.status = :published_status
                     AND dataset.superseded_at IS NULL
               ) OVER (PARTITION BY dataset.endpoint_id)
                   AS current_dataset_count,
               max(dataset.dataset_id) FILTER (
                   WHERE dataset.is_current = true
                     AND dataset.status = :published_status
                     AND dataset.superseded_at IS NULL
               ) OVER (PARTITION BY dataset.endpoint_id)
                   AS current_dataset_id,
               count(*) FILTER (
                   WHERE dataset.is_current = false
                     AND dataset.status = :validated_status
                     AND dataset.superseded_at IS NULL
               ) OVER (PARTITION BY dataset.endpoint_id)
                   AS validated_candidate_count
         FROM {dataset_ref} AS dataset
          {publication_lateral}
          {candidate_lateral}
         WHERE {endpoint_scope}{monolith_override("candidate_available_sql", candidate_available_sql)("dataset", monolith_attr("_schema")(), dataset_relation=dataset_ref)} AND (
            (
                    dataset.is_current = true
                AND dataset.status = :published_status
                AND dataset.superseded_at IS NULL
            ){validated_candidate_clause}
        )
        )
    """


def _artifact_dataset_endpoint_scope_sql(
    *,
    scope_endpoint_ids: bool,
    scope_requested_endpoint_ids: bool,
) -> str:
    """Return the selected endpoint predicate for dataset options."""

    if scope_endpoint_ids:
        return "dataset.endpoint_id = ANY(CAST(:endpoint_ids AS varchar[]))\n           AND "
    if scope_requested_endpoint_ids:
        return "dataset.endpoint_id IN (SELECT endpoint_id FROM requested_endpoint_ids)\n           AND "
    return ""


def _artifact_dataset_id_ranking_cte() -> str:
    """Rank eligible rows before projecting their stored proof payloads."""

    return """
        ranked_dataset_ids AS MATERIALIZED (
        SELECT dataset_options.dataset_id,
               dataset_options.endpoint_id,
               dataset_options.status,
               dataset_options.is_current,
               dataset_options.superseded_at,
               dataset_options.current_dataset_count,
               dataset_options.current_dataset_id,
               dataset_options.validated_candidate_count,
               row_number() OVER (
                   PARTITION BY dataset_options.endpoint_id
                   ORDER BY
                       CASE
                           WHEN CAST(:select_validated_candidates AS boolean)
                            AND dataset_options.is_current = false
                            AND dataset_options.status = :validated_status
                           THEN 0
                           ELSE 1
                       END,
                       dataset_options.dataset_id
               ) AS selection_rank
          FROM dataset_options
         WHERE (
                dataset_options.is_current = true
            AND dataset_options.status = :published_status
            AND dataset_options.superseded_at IS NULL
         ) OR (
                CAST(:select_validated_candidates AS boolean)
            AND dataset_options.is_current = false
            AND dataset_options.status = :validated_status
            AND dataset_options.superseded_at IS NULL
         )
        )
    """
