# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for locked artifact dataset fence queries and detail CTEs."""

from __future__ import annotations

from db.models import ProviderDirectoryEndpointDataset, ProviderDirectorySource
from process.importers.provider_directory.artifact_sql.content_proof_sql import (
    _artifact_admission_seal_absent_sql,
    _artifact_admission_seal_shape_valid_sql,
    _artifact_admission_seal_valid_sql,
    _artifact_legacy_metadata_is_bounded_sql,
    _artifact_normalized_receipt_state_sql,
    _artifact_publication_metadata_hash_sql,
    _artifact_safe_publication_metadata_sql,
    _artifact_seal_receipt_consistent_sql,
)
from process.importers.provider_directory.artifact_sql.eligibility_sql import _artifact_bounded_publication_metadata_sql
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.provider_directory_generic_source_policy import is_source_storage_required
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY

__all__ = (
    "_artifact_fence_dataset_base_cte",
    "_artifact_fence_dataset_detail_ctes",
    "_artifact_fence_dataset_projection_sql",
    "_artifact_fence_dataset_rows_cte",
    "_artifact_fence_dataset_rows_sql",
    "_artifact_fence_dataset_sql_parts",
    "_artifact_fence_source_endpoints_sql",
)


def _artifact_fence_dataset_sql_parts(
    dataset_ref: str,
    *,
    for_update: bool,
) -> tuple[str, str, str]:
    """Return scope, incumbent identity, and lock clauses for one fence."""

    if for_update:
        scope_sql = "dataset.dataset_id = ANY(CAST(:dataset_ids AS varchar[]))"
        current_ids_sql = f"""
               ARRAY(
                   SELECT current_dataset.dataset_id
                     FROM {dataset_ref} AS current_dataset
                    WHERE current_dataset.endpoint_id = dataset.endpoint_id
                      AND current_dataset.is_current = true
                      AND current_dataset.status = :published_status
                      AND current_dataset.superseded_at IS NULL
                    ORDER BY current_dataset.dataset_id
               )::varchar[] AS locked_current_dataset_ids,
        """
        lock_sql = "FOR UPDATE OF dataset"
    else:
        scope_sql = "dataset.endpoint_id = ANY(CAST(:endpoint_ids AS varchar[]))"
        current_ids_sql = ""
        lock_sql = ""
    return scope_sql, current_ids_sql, lock_sql


def _artifact_fence_dataset_rows_cte(
    dataset_ref: str,
    *,
    scope_sql: str,
    current_ids_sql: str,
    lock_sql: str,
) -> str:
    """Materialize the exact dataset tuple version used by both fences."""

    return f"""fence_datasets AS MATERIALIZED (
        SELECT dataset.dataset_id,
               dataset.endpoint_id,
               dataset.import_run_id,
               dataset.acquisition_root_run_id,
               dataset.previous_dataset_id,
               dataset.dataset_hash,
               dataset.status,
               dataset.is_current,
               dataset.resource_count,
               dataset.validated_at,
               dataset.published_at,
               dataset.superseded_at,
               dataset.completion_proof_required_version,
               dataset.completion_proof_sha256,
               {current_ids_sql}
               dataset.publication_metadata_json,
               dataset.artifact_selection_receipt_json,
               dataset.publication_metadata_summary_json,
               dataset.publication_metadata_sha256,
               dataset.content_proof_admission_version,
               dataset.content_proof_admission_kind,
               dataset.content_proof_admission_sha256,
               dataset.content_proof_resource_types
          FROM {dataset_ref} AS dataset
         WHERE {scope_sql}
         ORDER BY dataset.dataset_id
         {lock_sql}
        )"""


def _artifact_fence_dataset_projection_sql(
    fragments_by_name: dict[str, str],
) -> str:
    """Project bounded authority fields from the materialized fence rows."""

    seal_shape = fragments_by_name["seal_shape"]
    seal_consistent = fragments_by_name["seal_consistent"]
    legacy_bounded = fragments_by_name["legacy_bounded"]
    metadata_hash = fragments_by_name["metadata_hash"]
    source_endpoint_sql = fragments_by_name["source_endpoint_sql"]
    return f"""        SELECT dataset.dataset_id,
               dataset.endpoint_id,
               dataset.import_run_id,
               dataset.acquisition_root_run_id,
               dataset.previous_dataset_id,
               dataset.dataset_hash,
               dataset.status,
               dataset.is_current,
               dataset.resource_count,
               dataset.validated_at,
               dataset.published_at,
               dataset.superseded_at,
               dataset.completion_proof_required_version,
               dataset.completion_proof_sha256,
               {fragments_by_name["projected_current_ids"]}
               CASE WHEN ({fragments_by_name["receipt_mode"]})
                    THEN ({fragments_by_name["bounded_receipt"]}) ELSE NULL::jsonb END
                   AS publication_metadata_json,
               CASE WHEN ({fragments_by_name["receipt_mode"]})
                    THEN ({fragments_by_name["receipt_state"]}) ELSE false END
                   AS normalized_receipt_present,
               CASE WHEN ({fragments_by_name["receipt_mode"]}) THEN
                    ({fragments_by_name["receipt_json"]})
                        -> '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
                        ->> 'contract_id'
                    ELSE NULL::text END AS content_proof_contract_id,
               CASE WHEN ({fragments_by_name["receipt_mode"]}) THEN
                    ({fragments_by_name["receipt_json"]})
                        -> '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
                        ->> 'proof_sha256'
                    ELSE NULL::text END AS content_proof_sha256,
               CASE
                   WHEN ({seal_shape}) AND ({seal_consistent})
                   THEN dataset.publication_metadata_sha256
                   WHEN ({fragments_by_name["receipt_mode"]}) THEN NULL::text
                   WHEN ({legacy_bounded}) THEN ({metadata_hash})
                   ELSE NULL::text
               END AS publication_metadata_hash,
               dataset.content_proof_admission_sha256,
               (({fragments_by_name["generic_seal"]})
                    AND ({seal_consistent})) AS generic_admission_sealed,
               dataset.artifact_selection_receipt_json IS NOT NULL
                   AS artifact_selection_receipt_present,
               ({source_endpoint_sql}) AS fence_source_endpoint_tuples,
               dataset.dataset_id AS fence_dataset_id
          FROM fence_datasets AS dataset
         ORDER BY dataset.dataset_id;"""


def _artifact_fence_dataset_fragments(
    source_ref: str,
    safe_metadata: str,
    *,
    for_update: bool,
) -> dict[str, str]:
    receipt = "dataset.artifact_selection_receipt_json"
    receipt_mode = f"""
        dataset.dataset_id = ANY(CAST(:normalized_dataset_ids AS varchar[]))
        AND ({monolith_override("_artifact_admission_seal_absent_sql", _artifact_admission_seal_absent_sql)()})
        AND dataset.is_current = true
        AND dataset.status = :published_status
        AND {receipt} IS NOT NULL
    """
    receipt_json = f"""CASE
        WHEN jsonb_typeof({receipt}) = 'object' THEN {receipt}
        ELSE '{{}}'::jsonb
    END"""
    fragments_by_name = {
        "projected_current_ids": ("dataset.locked_current_dataset_ids," if for_update else ""),
        "receipt_mode": receipt_mode,
        "bounded_receipt": monolith_override(
            "_artifact_bounded_publication_metadata_sql", _artifact_bounded_publication_metadata_sql
        )(receipt_json),
        "receipt_state": monolith_override(
            "_artifact_normalized_receipt_state_sql", _artifact_normalized_receipt_state_sql
        )(receipt_json),
        "receipt_json": receipt_json,
        "seal_shape": monolith_override(
            "_artifact_admission_seal_shape_valid_sql", _artifact_admission_seal_shape_valid_sql
        )(),
        "generic_seal": monolith_override("_artifact_admission_seal_valid_sql", _artifact_admission_seal_valid_sql)(),
        "seal_consistent": monolith_override(
            "_artifact_seal_receipt_consistent_sql", _artifact_seal_receipt_consistent_sql
        )(),
        "legacy_bounded": monolith_override(
            "_artifact_legacy_metadata_is_bounded_sql", _artifact_legacy_metadata_is_bounded_sql
        )(safe_metadata),
        "metadata_hash": monolith_override(
            "_artifact_publication_metadata_hash_sql", _artifact_publication_metadata_hash_sql
        )(safe_metadata),
        "source_endpoint_sql": monolith_override(
            "_artifact_fence_source_endpoints_sql", _artifact_fence_source_endpoints_sql
        )(source_ref),
    }
    if monolith_override("is_source_storage_required", is_source_storage_required)():
        fragments_by_name.update(receipt_mode="false", legacy_bounded="false")
    return fragments_by_name


def _artifact_fence_dataset_rows_sql(
    *, for_update: bool, dataset_schema: str | None = None, lock_rows: bool = True
) -> str:
    """Return the exact dataset identity projection used by both fences."""
    dataset_ref = monolith_attr("_unscoped_qt")(
        dataset_schema or monolith_attr("_schema")(),
        monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__,
    )
    source_ref = monolith_attr("_unscoped_qt")(
        monolith_attr("_schema")(),
        monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__,
    )
    scope_sql, current_ids_sql, lock_sql = monolith_override(
        "_artifact_fence_dataset_sql_parts", _artifact_fence_dataset_sql_parts
    )(dataset_ref, for_update=for_update)
    if not lock_rows:
        lock_sql = ""
    safe_metadata = monolith_override(
        "_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql
    )()
    fragments_by_name = _artifact_fence_dataset_fragments(source_ref, safe_metadata, for_update=for_update)
    return f"""
        WITH {
        monolith_override("_artifact_fence_dataset_rows_cte", _artifact_fence_dataset_rows_cte)(
            dataset_ref,
            scope_sql=scope_sql,
            current_ids_sql=current_ids_sql,
            lock_sql=lock_sql,
        )
    }
{monolith_override("_artifact_fence_dataset_projection_sql", _artifact_fence_dataset_projection_sql)(fragments_by_name)}
    """


def _artifact_fence_dataset_base_cte(
    dataset_ref: str,
    *,
    scope_sql: str,
    current_ids_sql: str,
    lock_sql: str,
) -> str:
    """Lock and materialize one exact tuple version for all fence details."""

    return f"""
        fence_datasets AS MATERIALIZED (
            SELECT dataset.dataset_id,
                   dataset.endpoint_id,
                   dataset.import_run_id,
                   dataset.acquisition_root_run_id,
                   dataset.previous_dataset_id,
                   dataset.dataset_hash,
                   dataset.status,
                   dataset.is_current,
                   dataset.resource_count,
                   dataset.validated_at,
                   dataset.published_at,
                   dataset.superseded_at,
                   dataset.completion_proof_required_version,
                   dataset.completion_proof_sha256,
                   {current_ids_sql}
                   CASE
                       WHEN dataset.dataset_id = ANY(
                                CAST(:normalized_dataset_ids AS varchar[])
                            )
                       THEN CASE
                                WHEN jsonb_typeof(
                                    dataset.artifact_selection_receipt_json
                                ) = 'object'
                                THEN dataset.artifact_selection_receipt_json
                                ELSE '{{}}'::jsonb
                            END
                       ELSE NULL::jsonb
                   END AS selected_receipt_jsonb,
                   CASE
                       WHEN dataset.dataset_id = ANY(
                                CAST(:legacy_dataset_ids AS varchar[])
                            )
                       THEN CASE
                                WHEN jsonb_typeof(
                                    dataset.publication_metadata_json::jsonb
                                ) = 'object'
                                THEN dataset.publication_metadata_json::jsonb
                                ELSE '{{}}'::jsonb
                            END
                       ELSE NULL::jsonb
                   END AS selected_metadata_jsonb
              FROM {dataset_ref} AS dataset
             WHERE {scope_sql}
             ORDER BY dataset.dataset_id
             {lock_sql}
        )
    """


def _artifact_fence_source_endpoints_sql(source_ref: str) -> str:
    """Aggregate the exact source aliases inside the fence snapshot."""

    return f"""
        SELECT COALESCE(
                   jsonb_agg(
                       jsonb_build_array(source.source_id, source.endpoint_id)
                       ORDER BY source.source_id
                   ),
                   '[]'::jsonb
               )
          FROM {source_ref} AS source
         WHERE source.source_id = ANY(CAST(:source_ids AS varchar[]))
    """


def _artifact_fence_dataset_detail_ctes() -> str:
    """Build exact receipt and legacy details inside the fence snapshot."""

    receipt_metadata = "selected.selected_receipt_jsonb"
    compact_metadata = "receipt.bounded_source_metadata_jsonb"
    bounded_metadata = monolith_override(
        "_artifact_bounded_publication_metadata_sql", _artifact_bounded_publication_metadata_sql
    )(compact_metadata)
    receipt_state = monolith_override("_artifact_normalized_receipt_state_sql", _artifact_normalized_receipt_state_sql)(
        receipt_metadata
    )
    metadata_hash = monolith_override(
        "_artifact_publication_metadata_hash_sql", _artifact_publication_metadata_hash_sql
    )("selected.selected_metadata_jsonb")
    return f"""
        receipt_dataset_metadata AS MATERIALIZED (
            SELECT selected.dataset_id,
                   ({receipt_metadata}
                       - '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}')
                       AS bounded_source_metadata_jsonb,
                   ({receipt_state}) AS normalized_receipt_present,
                   {receipt_metadata}
                       -> '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
                       ->> 'contract_id' AS content_proof_contract_id,
                   {receipt_metadata}
                       -> '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
                       ->> 'proof_sha256' AS content_proof_sha256
              FROM fence_datasets AS selected
             WHERE selected.dataset_id = ANY(
                       CAST(:normalized_dataset_ids AS varchar[])
                   )
        ), normalized_receipts AS MATERIALIZED (
            SELECT receipt.dataset_id,
               ({bounded_metadata}) AS publication_metadata_json,
               receipt.normalized_receipt_present,
               receipt.content_proof_contract_id,
               receipt.content_proof_sha256,
               NULL::text AS publication_metadata_hash
              FROM receipt_dataset_metadata AS receipt
        ), legacy_hashes AS MATERIALIZED (
            SELECT selected.dataset_id,
                   ({metadata_hash}) AS publication_metadata_hash
              FROM fence_datasets AS selected
             WHERE selected.dataset_id = ANY(
                       CAST(:legacy_dataset_ids AS varchar[])
                   )
        )
    """
