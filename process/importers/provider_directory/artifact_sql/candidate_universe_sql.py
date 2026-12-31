# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL CTE builders for requested endpoints and explicit artifact candidate universes."""

from __future__ import annotations

from process.importers.provider_directory.artifact_sql.content_proof_sql import (
    _artifact_admission_seal_absent_sql,
    _artifact_admission_seal_shape_valid_sql,
    _artifact_admission_seal_valid_sql,
    _artifact_content_proof_admitted_marker_sql,
    _artifact_safe_publication_metadata_sql,
    _artifact_seal_receipt_consistent_sql,
)
from process.importers.provider_directory.artifact_sql.eligibility_sql import (
    _artifact_profile_absence_sql,
    _artifact_reviewed_candidate_eligibility_sql,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.provider_directory_cms_npd_recovery import candidate_available_sql

__all__ = (
    "_artifact_candidate_universe_ctes",
    "_artifact_explicit_candidate_ids_ctes",
    "_artifact_preferred_candidate_ids_cte",
    "_artifact_requested_candidate_endpoint_ids_cte",
    "_artifact_requested_endpoint_ids_cte",
)


def _artifact_requested_endpoint_ids_cte(
    source_ref: str,
    include_candidate_endpoints: bool = False,
) -> str:
    """Select serving and configured endpoints for requested sources."""

    configured_endpoint = f"NULLIF(source.metadata_json::jsonb ->> '{monolith_attr('PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY')}', '')"
    candidate_endpoints = (
        "\n            UNION\n            SELECT endpoint_id FROM eligible_candidate_ids"
        if include_candidate_endpoints
        else ""
    )
    return f"""
        requested_endpoint_ids AS MATERIALIZED (
            SELECT source.endpoint_id
              FROM {source_ref} AS source
             WHERE source.source_id = ANY(CAST(:source_ids AS varchar[]))
               AND source.endpoint_id IS NOT NULL
            UNION
            SELECT {configured_endpoint}
              FROM {source_ref} AS source
             WHERE source.source_id = ANY(CAST(:source_ids AS varchar[]))
               AND {configured_endpoint} IS NOT NULL
            {candidate_endpoints}
        )
    """


def _artifact_explicit_candidate_ids_ctes(
    dataset_ref: str,
    source_ref: str,
) -> str:
    """Admit source-bound cross-endpoint candidates before endpoint scoping."""

    metadata = "candidate_publication.full_metadata_jsonb"
    source_ids = f"COALESCE({metadata} -> 'source_ids', 'null'::jsonb)"
    safe_source_ids = f"CASE WHEN jsonb_typeof({source_ids}) = 'array' THEN {source_ids} ELSE '[]'::jsonb END"
    admitted = monolith_override(
        "_artifact_content_proof_admitted_marker_sql", _artifact_content_proof_admitted_marker_sql
    )(metadata)
    eligibility = monolith_override(
        "_artifact_reviewed_candidate_eligibility_sql", _artifact_reviewed_candidate_eligibility_sql
    )(
        dataset_ref,
        source_ref,
        metadata=metadata,
        content_proof_admitted=admitted,
        use_admission_seals=False,
    )
    return f"""
        {
        monolith_override(
            "_artifact_requested_candidate_endpoint_ids_cte", _artifact_requested_candidate_endpoint_ids_cte
        )(source_ref)
    },
        {
        monolith_override("_artifact_candidate_universe_ctes", _artifact_candidate_universe_ctes)(
            dataset_ref,
            source_ref,
            metadata=metadata,
            source_ids=source_ids,
            safe_source_ids=safe_source_ids,
            eligibility=eligibility,
        )
    }
    """


def _artifact_candidate_universe_ctes(
    dataset_ref: str, source_ref: str, *, metadata: str, source_ids: str, safe_source_ids: str, eligibility: str
) -> str:
    """Build the bounded candidates before applying generic preference."""
    return f"""
        candidate_source_ids AS MATERIALIZED (
            SELECT dataset.dataset_id, dataset.endpoint_id
              FROM {dataset_ref} AS dataset
             WHERE dataset.is_current = false
               AND dataset.status = :validated_status
               AND dataset.superseded_at IS NULL
               AND ({monolith_override("_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql)()})
               AND (dataset.publication_metadata_summary_json -> 'source_ids')
                   ?| CAST(:source_ids AS text[])
            UNION
            SELECT dataset.dataset_id, dataset.endpoint_id
              FROM requested_candidate_endpoint_ids AS requested_endpoint
              JOIN {dataset_ref} AS dataset
                ON dataset.endpoint_id = requested_endpoint.endpoint_id
             WHERE dataset.is_current = false
               AND dataset.status = :validated_status
               AND dataset.superseded_at IS NULL
               AND NOT ({monolith_override("_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql)()})
        ), eligible_candidates AS MATERIALIZED (
            SELECT dataset.dataset_id,
                   dataset.endpoint_id,
                   ({safe_source_ids}) AS publication_source_ids,
                   ({monolith_override("_artifact_profile_absence_sql", _artifact_profile_absence_sql)(source_ref, metadata)}) AS generic_profile_absent,
                   ({monolith_override("_artifact_admission_seal_absent_sql", _artifact_admission_seal_absent_sql)()}) AS legacy_candidate,
                   (
                       ({monolith_override("_artifact_admission_seal_valid_sql", _artifact_admission_seal_valid_sql)()})
                       AND ({monolith_override("_artifact_seal_receipt_consistent_sql", _artifact_seal_receipt_consistent_sql)()})
                       AND dataset.artifact_selection_receipt_json IS NOT NULL
                   ) AS sealed_generic_authority
              FROM candidate_source_ids AS candidate
              JOIN {dataset_ref} AS dataset
                ON dataset.dataset_id = candidate.dataset_id
              CROSS JOIN LATERAL (
                   SELECT {monolith_override("_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql)()}
                              AS full_metadata_jsonb
              ) AS candidate_publication
             WHERE {metadata} IS NOT NULL
               AND {monolith_override("candidate_available_sql", candidate_available_sql)("dataset", monolith_attr("_schema")(), dataset_relation=dataset_ref)}
               AND jsonb_typeof({source_ids}) = 'array'
               AND jsonb_array_length({safe_source_ids}) > 0
               AND ({safe_source_ids}) ?| CAST(:source_ids AS text[])
               AND ({eligibility})
        ), {monolith_override("_artifact_preferred_candidate_ids_cte", _artifact_preferred_candidate_ids_cte)()}
    """


def _artifact_preferred_candidate_ids_cte() -> str:
    """Let exact sealed generic authority replace its legacy predecessor."""

    return """
        eligible_candidate_ids AS MATERIALIZED (
            SELECT candidate.dataset_id, candidate.endpoint_id
              FROM eligible_candidates AS candidate
             WHERE candidate.generic_profile_absent IS NOT TRUE
                OR candidate.sealed_generic_authority IS TRUE
                OR candidate.legacy_candidate IS NOT TRUE
                OR NOT EXISTS (
                    SELECT 1
                      FROM eligible_candidates AS sealed
                     WHERE sealed.endpoint_id = candidate.endpoint_id
                       AND sealed.generic_profile_absent IS TRUE
                       AND sealed.sealed_generic_authority IS TRUE
                       AND jsonb_array_length(
                               sealed.publication_source_ids
                           ) = jsonb_array_length(
                               candidate.publication_source_ids
                           )
                       AND sealed.publication_source_ids
                               @> candidate.publication_source_ids
                       AND candidate.publication_source_ids
                               @> sealed.publication_source_ids
                )
        )
    """


def _artifact_requested_candidate_endpoint_ids_cte(source_ref: str) -> str:
    """Return serving and configured endpoint IDs for bounded legacy lookup."""

    configured_endpoint = f"NULLIF(requested_source.metadata_json::jsonb ->> '{monolith_attr('PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY')}', '')"
    return f"""
        requested_candidate_endpoint_ids AS MATERIALIZED (
            SELECT requested_source.endpoint_id
              FROM {source_ref} AS requested_source
             WHERE requested_source.source_id = ANY(
                       CAST(:source_ids AS varchar[])
                   )
               AND requested_source.endpoint_id IS NOT NULL
            UNION
            SELECT {configured_endpoint}
              FROM {source_ref} AS requested_source
             WHERE requested_source.source_id = ANY(
                       CAST(:source_ids AS varchar[])
                   )
               AND {configured_endpoint} IS NOT NULL
        )
    """
