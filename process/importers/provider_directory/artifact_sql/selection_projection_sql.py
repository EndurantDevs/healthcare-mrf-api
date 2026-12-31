# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for artifact dataset selection, alias scope, and projection queries."""

from __future__ import annotations

from typing import Any

from db.models import ProviderDirectoryEndpointDataset, ProviderDirectorySource
from process import provider_directory_named_edition as named_source_editions
from process.importers.provider_directory.artifact_sql.candidate_universe_sql import (
    _artifact_explicit_candidate_ids_ctes,
    _artifact_requested_endpoint_ids_cte,
)
from process.importers.provider_directory.artifact_sql.content_proof_sql import (
    _artifact_admission_seal_absent_sql,
    _artifact_admission_seal_shape_valid_sql,
    _artifact_admission_seal_valid_sql,
    _artifact_content_proof_admitted_marker_sql,
    _artifact_legacy_metadata_is_bounded_sql,
    _artifact_normalized_receipt_state_sql,
    _artifact_safe_publication_metadata_sql,
    _artifact_seal_receipt_consistent_sql,
)
from process.importers.provider_directory.artifact_sql.dataset_options_sql import (
    _artifact_dataset_id_ranking_cte,
    _artifact_dataset_option_projection_parts,
    _artifact_dataset_option_projection_sql,
    _artifact_dataset_options_cte,
)
from process.importers.provider_directory.artifact_sql.eligibility_sql import (
    _artifact_reviewed_candidate_eligibility_sql,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import _ArtifactDatasetProjectionOptions
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY

__all__ = (
    "_artifact_current_selection_metadata_sql",
    "_artifact_dataset_all_source_selection_sql",
    "_artifact_dataset_explicit_selection_sql",
    "_artifact_dataset_projection_sql",
    "_artifact_dataset_relation",
    "_artifact_dataset_selection_scope_ctes",
    "_artifact_legacy_dataset_projection_sql",
    "_artifact_published_alias_reconciliation_join_sql",
    "_artifact_published_alias_scope_ctes",
    "_artifact_selected_dataset_metadata_cte",
    "_artifact_selected_dataset_projection_ctes",
    "_artifact_selected_dataset_receipt_ctes",
    "_artifact_selected_endpoint_bindings_cte",
    "_artifact_serving_alias_exclusion_sql",
    "_artifact_validated_candidate_alias_join_sql",
    "_provider_directory_artifact_dataset_selection_sql",
)


def _provider_directory_artifact_dataset_selection_sql(
    source_ids: list[str] | tuple[str, ...] | None,
    *,
    should_select_validated_candidates: bool = False,
    allow_published_replacement: bool = False,
    named_editions: tuple[Any, ...] = (),
) -> str:
    """Select one immutable dataset per endpoint with explicit fallback rules."""
    if allow_published_replacement and (not source_ids or len(source_ids) != 1 or should_select_validated_candidates):
        raise ValueError("provider_directory_published_replacement_scope_invalid")
    source_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(), monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__
    )
    dataset_ref = monolith_override("_artifact_dataset_relation", _artifact_dataset_relation)(
        monolith_attr("_schema")(), named_editions
    )
    is_explicit_selection = source_ids is not None
    preselect_candidates = is_explicit_selection and should_select_validated_candidates
    options_sql = monolith_override("_artifact_dataset_options_cte", _artifact_dataset_options_cte)(
        dataset_ref,
        source_ref,
        scope_requested_endpoint_ids=is_explicit_selection,
        include_validated_candidates=should_select_validated_candidates,
        use_eligible_candidate_ids=preselect_candidates,
    )
    ranking_sql = monolith_override("_artifact_dataset_id_ranking_cte", _artifact_dataset_id_ranking_cte)()
    scope_sql = monolith_override("_artifact_dataset_selection_scope_ctes", _artifact_dataset_selection_scope_ctes)(
        dataset_ref,
        source_ref,
        is_explicit_selection=is_explicit_selection,
        allow_published_replacement=allow_published_replacement,
    )
    selection_sql = (
        monolith_override("_artifact_dataset_explicit_selection_sql", _artifact_dataset_explicit_selection_sql)(
            dataset_ref, allow_published_replacement=allow_published_replacement
        )
        if is_explicit_selection
        else monolith_override(
            "_artifact_dataset_all_source_selection_sql", _artifact_dataset_all_source_selection_sql
        )(dataset_ref)
    )
    selected_dataset_sql = monolith_override(
        "_artifact_selected_dataset_projection_ctes", _artifact_selected_dataset_projection_ctes
    )(dataset_ref)
    projection_sql = monolith_override("_artifact_dataset_projection_sql", _artifact_dataset_projection_sql)()
    requested_endpoint_ids_sql = (
        f"{monolith_override('_artifact_requested_endpoint_ids_cte', _artifact_requested_endpoint_ids_cte)(source_ref, preselect_candidates)}, "
        if is_explicit_selection
        else ""
    )
    candidate_ids_sql = (
        f"{monolith_override('_artifact_explicit_candidate_ids_ctes', _artifact_explicit_candidate_ids_ctes)(dataset_ref, source_ref)}, "
        if preselect_candidates
        else ""
    )
    return f"""
        WITH {candidate_ids_sql}{requested_endpoint_ids_sql}{options_sql}, {ranking_sql},
             {scope_sql}, {selection_sql}, {selected_dataset_sql}
        {projection_sql}
    """


def _artifact_dataset_selection_scope_ctes(
    dataset_ref: str,
    source_ref: str,
    *,
    is_explicit_selection: bool,
    allow_published_replacement: bool = False,
) -> str:
    """Build source and alias choices without hydrating generic proofs."""

    source_filter = "WHERE source.source_id = ANY(CAST(:source_ids AS varchar[]))" if is_explicit_selection else ""
    configured_endpoint = f"NULLIF(source.metadata_json::jsonb ->> '{monolith_attr('PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY')}', '')"
    published_alias_scope = monolith_override(
        "_artifact_published_alias_scope_ctes", _artifact_published_alias_scope_ctes
    )(dataset_ref, source_ref, allow_published_replacement=allow_published_replacement)
    candidate_metadata = "candidate_publication.full_metadata_jsonb"
    return f"""
        resolver_sources AS MATERIALIZED (
            SELECT source.source_id,
                   source.endpoint_id AS serving_endpoint_id,
                   {configured_endpoint} AS configured_endpoint_id,
                   to_jsonb(source) AS source_record_json
              FROM {source_ref} AS source
              {source_filter}
        ), validated_candidate_aliases AS MATERIALIZED (
            SELECT candidate.dataset_id,
                   candidate.endpoint_id,
                   COALESCE(
                       ({candidate_metadata}) -> 'source_ids',
                       '[]'::jsonb
                   ) AS publication_source_ids
              FROM dataset_options AS candidate
              JOIN {dataset_ref} AS dataset
                ON dataset.dataset_id = candidate.dataset_id
              CROSS JOIN LATERAL (
                   SELECT {monolith_override("_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql)()}
                              AS full_metadata_jsonb
              ) AS candidate_publication
             WHERE candidate.is_current = false
               AND candidate.status = :validated_status
               AND candidate.superseded_at IS NULL
               AND {candidate_metadata} IS NOT NULL
        ), {published_alias_scope}
    """


def _artifact_current_selection_metadata_sql(
    dataset_alias: str = "dataset",
) -> str:
    """Choose sealed, receipt, or capped legacy current-row authority."""

    seal_shape = monolith_override(
        "_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql
    )(dataset_alias)
    seal_consistent = monolith_override("_artifact_seal_receipt_consistent_sql", _artifact_seal_receipt_consistent_sql)(
        dataset_alias
    )
    seal_absent = monolith_override("_artifact_admission_seal_absent_sql", _artifact_admission_seal_absent_sql)(
        dataset_alias
    )
    receipt = f"{dataset_alias}.artifact_selection_receipt_json"
    return f"""CASE
        WHEN ({seal_shape}) AND ({seal_consistent})
        THEN {dataset_alias}.publication_metadata_summary_json
        WHEN NOT ({seal_absent}) THEN NULL::jsonb
        WHEN {dataset_alias}.is_current = true
         AND {dataset_alias}.status = :published_status
         AND {receipt} IS NOT NULL
        THEN CASE
                 WHEN jsonb_typeof({receipt}) = 'object' THEN {receipt}
                 ELSE '{{}}'::jsonb
             END
        ELSE {monolith_override("_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql)(dataset_alias)}
    END"""


def _artifact_published_alias_scope_ctes(
    dataset_ref: str,
    source_ref: str,
    *,
    allow_published_replacement: bool = False,
) -> str:
    """Admit configured published aliases only inside their ID scope."""

    reviewed_metadata = "reviewed_publication.full_metadata_jsonb"
    reviewed_admitted = monolith_override(
        "_artifact_content_proof_admitted_marker_sql", _artifact_content_proof_admitted_marker_sql
    )(reviewed_metadata)
    reviewed_dataset_gate = monolith_override(
        "_artifact_reviewed_candidate_eligibility_sql", _artifact_reviewed_candidate_eligibility_sql
    )(
        dataset_ref,
        source_ref,
        metadata=reviewed_metadata,
        content_proof_admitted=reviewed_admitted,
        use_admission_seals=False,
    )
    return f"""
        published_alias_dataset_ids AS MATERIALIZED (
            SELECT DISTINCT dataset.dataset_id
              FROM resolver_sources AS source
              JOIN {dataset_ref} AS dataset
                ON dataset.endpoint_id = source.configured_endpoint_id
             WHERE source.configured_endpoint_id IS DISTINCT FROM
                       source.serving_endpoint_id
               AND dataset.is_current = true
               AND dataset.status = :published_status
               AND dataset.published_at IS NOT NULL
               AND dataset.superseded_at IS NULL
               {monolith_override("_artifact_serving_alias_exclusion_sql", _artifact_serving_alias_exclusion_sql)(dataset_ref, allow_published_replacement)}
        ), reviewed_published_aliases AS MATERIALIZED (
            SELECT dataset.dataset_id,
                   dataset.endpoint_id
              FROM {dataset_ref} AS dataset
              CROSS JOIN LATERAL (
                   SELECT {monolith_override("_artifact_current_selection_metadata_sql", _artifact_current_selection_metadata_sql)()}
                              AS full_metadata_jsonb
              ) AS reviewed_publication
             WHERE dataset.dataset_id = ANY(
                       ARRAY(
                           SELECT dataset_id
                             FROM published_alias_dataset_ids
                       )
                   )
               AND {reviewed_metadata} IS NOT NULL
               AND {reviewed_dataset_gate}
        )
    """


def _artifact_selected_dataset_receipt_ctes(dataset_ref: str) -> str:
    """Load compact receipts only after exact selected IDs are known."""

    return f"""
        selected_dataset_ids AS MATERIALIZED (
            SELECT DISTINCT ranked.dataset_id
              FROM selected_sources AS selected
              JOIN ranked_dataset_ids AS ranked
                ON ranked.endpoint_id = selected.endpoint_id
               AND ranked.selection_rank = 1
             WHERE ranked.dataset_id IS NOT NULL
        ), selected_dataset_receipts AS MATERIALIZED (
            SELECT selected.dataset_id,
                   CASE
                       WHEN jsonb_typeof(
                                dataset.artifact_selection_receipt_json
                            ) = 'object'
                       THEN dataset.artifact_selection_receipt_json
                       ELSE '{{}}'::jsonb
                   END AS receipt_jsonb,
                   dataset.artifact_selection_receipt_json IS NOT NULL
                       AS receipt_stored
              FROM selected_dataset_ids AS selected
              JOIN {dataset_ref} AS dataset
                ON dataset.dataset_id = selected.dataset_id
        )
    """


def _artifact_selected_dataset_metadata_cte(dataset_ref: str) -> str:
    """Choose seal, current-row receipt, or capped legacy authority."""

    seal_valid = monolith_override(
        "_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql
    )()
    seal_absent = monolith_override("_artifact_admission_seal_absent_sql", _artifact_admission_seal_absent_sql)()
    safe_legacy = monolith_override(
        "_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql
    )()
    return f"""
        selected_dataset_metadata AS MATERIALIZED (
            SELECT selected.dataset_id,
                   CASE
                       WHEN {seal_valid}
                       THEN dataset.publication_metadata_summary_json
                       WHEN ({seal_absent})
                        AND dataset.is_current = true
                        AND dataset.status = :published_status
                        AND selected.receipt_stored
                       THEN selected.receipt_jsonb
                       ELSE {safe_legacy}
                   END AS authority_metadata_jsonb,
                   ({seal_valid}) AS metadata_sealed,
                   ({monolith_override("_artifact_admission_seal_valid_sql", _artifact_admission_seal_valid_sql)()})
                       AS content_proof_sealed,
                   ({monolith_override("_artifact_seal_receipt_consistent_sql", _artifact_seal_receipt_consistent_sql)()})
                       AS seal_consistent,
                   (
                       ({seal_absent})
                       AND dataset.is_current = true
                       AND dataset.status = :published_status
                       AND selected.receipt_stored
                   ) AS receipt_stored
              FROM selected_dataset_receipts AS selected
              JOIN {dataset_ref} AS dataset
                ON dataset.dataset_id = selected.dataset_id
        )
    """


def _artifact_selected_dataset_projection_ctes(dataset_ref: str) -> str:
    """Project only the selected row under its authoritative proof form."""

    metadata = "selected.authority_metadata_jsonb"
    receipt_state = (
        "selected.receipt_stored AND ("
        + monolith_override("_artifact_normalized_receipt_state_sql", _artifact_normalized_receipt_state_sql)(metadata)
        + ")"
    )
    option_projection = monolith_override(
        "_artifact_dataset_option_projection_sql", _artifact_dataset_option_projection_sql
    )(
        metadata,
        options=monolith_override("_ArtifactDatasetProjectionOptions", _ArtifactDatasetProjectionOptions)(
            metadata_sealed="selected.metadata_sealed",
            content_proof_sealed="selected.content_proof_sealed",
            legacy_bounded=monolith_override(
                "_artifact_legacy_metadata_is_bounded_sql", _artifact_legacy_metadata_is_bounded_sql
            )(metadata),
            seal_consistent="selected.seal_consistent",
            normalized_receipt_state=receipt_state,
            content_proof_present_sql=(
                f"{metadata} ? '{monolith_override('PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY', PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'"
            ),
            content_proof_contract_id_sql=(
                f"{metadata} -> '{monolith_override('PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY', PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}' ->> 'contract_id'"
            ),
            content_proof_sha256_sql=(
                f"{metadata} -> '{monolith_override('PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY', PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}' ->> 'proof_sha256'"
            ),
        ),
    )
    return f"""
        {monolith_override("_artifact_selected_dataset_receipt_ctes", _artifact_selected_dataset_receipt_ctes)(dataset_ref)},
        {monolith_override("_artifact_selected_dataset_metadata_cte", _artifact_selected_dataset_metadata_cte)(dataset_ref)},
        ranked_datasets AS MATERIALIZED (
            SELECT {option_projection},
                   ranked.current_dataset_count,
                   ranked.current_dataset_id,
                   ranked.validated_candidate_count,
                   ranked.selection_rank
              FROM selected_dataset_metadata AS selected
              JOIN {dataset_ref} AS dataset
                ON dataset.dataset_id = selected.dataset_id
              JOIN ranked_dataset_ids AS ranked
                ON ranked.dataset_id = dataset.dataset_id
        )
    """


def _artifact_dataset_projection_sql() -> str:
    return """
        SELECT selected.source_id,
               selected.endpoint_id,
               selected.serving_endpoint_id,
               selected.reconcile_source_alias_on_cutover,
               selected.source_record_json,
               dataset.dataset_id,
               dataset.evidence_run_id,
               dataset.selected_resources,
               dataset.recorded_expected_resources,
               dataset.status,
               dataset.is_current,
               dataset.previous_dataset_id,
               dataset.dataset_hash,
               dataset.resource_count,
               dataset.validated_at,
               dataset.completion_proof_required_version,
               dataset.completion_proof_sha256,
               dataset.completion_proof_cutoff,
               dataset.publication_metadata_fields
                   AS publication_metadata_json,
               dataset.publication_metadata_hash,
               dataset.content_proof_admission_sha256,
               dataset.generic_admission_sealed,
               dataset.artifact_selection_receipt_present,
               dataset.content_proof_present,
               dataset.normalized_receipt_present,
               dataset.content_proof_contract_id,
               dataset.content_proof_sha256,
               dataset.content_proof_valid,
               dataset.content_proof_resources,
               dataset.current_dataset_count,
               dataset.current_dataset_id,
               dataset.validated_candidate_count,
               (
                   CAST(:select_validated_candidates AS boolean)
                   AND dataset.is_current = false
                   AND dataset.status = :validated_status
               ) AS promote_on_cutover
          FROM selected_sources AS selected
          LEFT JOIN ranked_datasets AS dataset
            ON dataset.endpoint_id = selected.endpoint_id
           AND dataset.selection_rank = 1
         ORDER BY selected.source_id, dataset.dataset_id;
    """


def _artifact_dataset_explicit_selection_sql(
    dataset_ref: str,
    *,
    allow_published_replacement: bool = False,
) -> str:
    """Select only caller-requested aliases while retaining endpoint datasets."""
    return f"""
        selected_sources AS MATERIALIZED (
            SELECT source.source_id,
                   COALESCE(
                       candidate.endpoint_id,
                       published_alias.endpoint_id,
                       source.serving_endpoint_id
                   )
                       AS endpoint_id,
                   source.serving_endpoint_id,
                   (
                       candidate.endpoint_id IS NULL
                       AND published_alias.endpoint_id IS NOT NULL
                   ) AS reconcile_source_alias_on_cutover,
                   source.source_record_json
              FROM resolver_sources AS source
              {monolith_override("_artifact_validated_candidate_alias_join_sql", _artifact_validated_candidate_alias_join_sql)()}
              {monolith_override("_artifact_published_alias_reconciliation_join_sql", _artifact_published_alias_reconciliation_join_sql)(dataset_ref, allow_published_replacement=allow_published_replacement)}
        )
    """


def _artifact_dataset_all_source_selection_sql(
    dataset_ref: str,
) -> str:
    """Select every proof-bound alias without amplifying endpoint datasets."""

    selected_endpoint_bindings = monolith_override(
        "_artifact_selected_endpoint_bindings_cte", _artifact_selected_endpoint_bindings_cte
    )(dataset_ref)
    return f"""
        eligible_source_options AS MATERIALIZED (
            SELECT source.source_id,
                   COALESCE(
                       candidate.endpoint_id,
                       published_alias.endpoint_id,
                       source.serving_endpoint_id
                   )
                       AS endpoint_id,
                   source.serving_endpoint_id,
                   (
                       candidate.endpoint_id IS NULL
                       AND published_alias.endpoint_id IS NOT NULL
                   ) AS reconcile_source_alias_on_cutover,
                   source.source_record_json
              FROM resolver_sources AS source
              {monolith_override("_artifact_validated_candidate_alias_join_sql", _artifact_validated_candidate_alias_join_sql)()}
              {monolith_override("_artifact_published_alias_reconciliation_join_sql", _artifact_published_alias_reconciliation_join_sql)(dataset_ref)}
        ), {selected_endpoint_bindings}, eligible_sources AS MATERIALIZED (
            SELECT eligible.*
              FROM eligible_source_options AS eligible
              JOIN selected_endpoints AS selected_endpoint
                ON selected_endpoint.endpoint_id = eligible.endpoint_id
        ), proof_bound_sources AS MATERIALIZED (
            SELECT eligible.*
              FROM eligible_sources AS eligible
              JOIN selected_endpoints AS selected_endpoint
                ON selected_endpoint.endpoint_id = eligible.endpoint_id
             WHERE selected_endpoint.content_proof_present = false
                OR selected_endpoint.publication_source_ids
                       @> jsonb_build_array(eligible.source_id)
        ), selected_sources AS MATERIALIZED (
            SELECT proof_bound.*
              FROM proof_bound_sources AS proof_bound
             WHERE (
                       SELECT count(DISTINCT endpoint_id)
                         FROM eligible_sources
                   ) = (
                       SELECT count(DISTINCT endpoint_id)
                         FROM proof_bound_sources
                   )
        )
    """


def _artifact_selected_endpoint_bindings_cte(dataset_ref: str) -> str:
    """Read proof-binding fields only for rank-one source endpoints."""

    seal_shape = monolith_override(
        "_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql
    )("dataset")
    selected_metadata = monolith_override(
        "_artifact_current_selection_metadata_sql", _artifact_current_selection_metadata_sql
    )("dataset")
    return f"""
        selected_endpoints AS MATERIALIZED (
            SELECT ranked.endpoint_id,
                   ranked.dataset_id,
                   publication.selection_metadata_jsonb -> 'source_ids'
                       AS publication_source_ids,
                   CASE
                       WHEN {monolith_override("_artifact_admission_seal_valid_sql", _artifact_admission_seal_valid_sql)("dataset")}
                       THEN true
                       WHEN {seal_shape} THEN false
                       ELSE publication.selection_metadata_jsonb
                           ? '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
                   END AS content_proof_present
              FROM ranked_dataset_ids AS ranked
              JOIN {dataset_ref} AS dataset
                ON dataset.dataset_id = ranked.dataset_id
              CROSS JOIN LATERAL (
                   SELECT {selected_metadata} AS selection_metadata_jsonb
              ) AS publication
             WHERE ranked.selection_rank = 1
               AND ranked.endpoint_id IN (
                    SELECT DISTINCT endpoint_id
                      FROM eligible_source_options
                     WHERE endpoint_id IS NOT NULL
               )
        )
    """


def _artifact_validated_candidate_alias_join_sql() -> str:
    """Match a validated replacement without moving the serving alias."""
    return """
        LEFT JOIN validated_candidate_aliases AS candidate
          ON CAST(:select_validated_candidates AS boolean)
         AND COALESCE(
                 candidate.publication_source_ids,
                 '[]'::jsonb
             ) @> jsonb_build_array(source.source_id)
    """


def _artifact_published_alias_reconciliation_join_sql(
    dataset_ref: str,
    *,
    allow_published_replacement: bool = False,
) -> str:
    """Match a proven publication only when its serving alias is orphaned."""
    published_metadata = monolith_override(
        "_artifact_current_selection_metadata_sql", _artifact_current_selection_metadata_sql
    )("published_dataset")
    return f"""
        LEFT JOIN reviewed_published_aliases AS published_alias
          ON published_alias.endpoint_id = source.configured_endpoint_id
         AND published_alias.endpoint_id IS DISTINCT FROM
                 source.serving_endpoint_id
         {monolith_override("_artifact_serving_alias_exclusion_sql", _artifact_serving_alias_exclusion_sql)(dataset_ref, allow_published_replacement)}
         AND EXISTS (
                SELECT 1
                  FROM {dataset_ref} AS published_dataset
                 WHERE published_dataset.endpoint_id = published_alias.endpoint_id
                   AND published_dataset.is_current = true
                   AND published_dataset.status = :published_status
                   AND published_dataset.published_at IS NOT NULL
                   AND published_dataset.superseded_at IS NULL
                   AND jsonb_typeof(
                           ({published_metadata}) -> 'source_ids'
                       ) = 'array'
                   AND ({published_metadata}) -> 'source_ids'
                       @> jsonb_build_array(source.source_id)
             )
    """


def _artifact_serving_alias_exclusion_sql(dataset_ref: str, allow_published_replacement: bool) -> str:
    from process.provider_directory_published_source_replacement import serving_alias_exclusion_sql

    return serving_alias_exclusion_sql(dataset_ref, allow_published_replacement)


def _artifact_legacy_dataset_projection_sql() -> str:
    """Hydrate full proof fields only for exact legacy dataset IDs."""

    dataset_ref = monolith_attr("_unscoped_qt")(
        monolith_attr("_schema")(),
        monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__,
    )
    option_projection, publication_lateral = monolith_override(
        "_artifact_dataset_option_projection_parts", _artifact_dataset_option_projection_parts
    )(True)
    return f"""
        SELECT {option_projection}
          FROM {dataset_ref} AS dataset
          {publication_lateral}
         WHERE dataset.dataset_id = ANY(CAST(:dataset_ids AS varchar[]))
         ORDER BY dataset.dataset_id;
    """


def _artifact_dataset_relation(schema: str, named_editions: tuple[Any, ...] = ()) -> str:
    """Select current immutable headers with explicit historical column shape."""
    return monolith_override("named_source_editions", named_source_editions).artifact_dataset_relation(
        monolith_module(), schema, named_editions
    )
