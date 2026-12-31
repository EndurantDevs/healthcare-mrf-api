# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Locked endpoint and private verification SQL builders and state readers."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from db.models import ProviderDirectoryEndpointDataset, ProviderDirectorySource
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.endpoint_verification.checkpoint_scope import (
    _pagination_checkpoint_row_mapping,
)
from process.importers.provider_directory.endpoint_verification.subset_proofs import _validated_finalized_stored_proof
from process.importers.provider_directory.pagination import EndpointDatasetCandidate
from process.importers.provider_directory.publication import ENDPOINT_DATASET_PUBLISHED
from process.provider_directory_admission_seal import (
    ADMISSION_LEGACY_METADATA_MAX_BYTES,
    ADMISSION_LEGACY_SHARD_MAX_COUNT,
)
from process.provider_directory_cms_npd_recovery import candidate_available_sql
from process.provider_directory_fhir_root_policy import REVIEWED_ROOT_POLICY_METADATA_KEY
from process.provider_directory_fhir_subset_activation_contract import (
    ACTIVATION_METADATA_KEY as REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
)
from process.provider_directory_fhir_subset_activation_contract import (
    ACTIVATION_METADATA_KEY_V2 as REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
)
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY

__all__ = (
    "_endpoint_verification_baseline_count_sql",
    "_is_ordinary_endpoint_candidate",
    "_is_private_candidate_blocking",
    "_locked_endpoint_verification_filter_sql",
    "_locked_endpoint_verification_state",
    "_locked_endpoint_verification_state_sql",
    "_locked_private_verification_state",
    "_private_verification_state_sql",
    "_retired_partition_candidate_nonblocking_sql",
    "_retired_partition_predecessor_sql",
    "_retired_partition_source_contract_sql",
    "_retired_partition_source_profile_sql",
    "_terminal_twin_successor_filter_sql",
    "_validated_endpoint_candidate_blocks_admission_sql",
)


def _locked_endpoint_verification_state_sql(dataset_ref: str) -> str:
    """Select and lock the first state that constrains twin-root admission."""
    baseline_count_sql = monolith_override(
        "_endpoint_verification_baseline_count_sql", _endpoint_verification_baseline_count_sql
    )(dataset_ref)
    state_filter_sql = monolith_override(
        "_locked_endpoint_verification_filter_sql", _locked_endpoint_verification_filter_sql
    )(dataset_ref)
    return f"""
        SELECT dataset.dataset_id, dataset.endpoint_id,
               dataset.acquisition_root_run_id, dataset.status,
               dataset.dataset_hash, dataset.resource_count,
               CASE
                   WHEN CAST(:include_twin_states AS boolean)
                   THEN dataset.publication_metadata_json::jsonb
                   ELSE NULL::jsonb
               END AS publication_metadata_json,
               completion_proof_required_version,
               CASE
                   WHEN CAST(:include_twin_states AS boolean)
                   THEN dataset.completion_proof_json::jsonb
                   ELSE NULL::jsonb
               END AS completion_proof_json,
               completion_proof_sha256,
               CASE
                   WHEN CAST(:include_twin_states AS boolean)
                   THEN ({baseline_count_sql})
                   ELSE 0::bigint
               END AS verification_baseline_count
          FROM {dataset_ref} AS dataset
         WHERE dataset.endpoint_id = :endpoint_id
           AND dataset.dataset_id <> :dataset_id
           AND {monolith_override("candidate_available_sql", candidate_available_sql)("dataset", monolith_attr("_schema")(), dataset_relation=dataset_ref)}
           AND ({state_filter_sql})
         ORDER BY CASE
                    WHEN dataset.status = :verification_baseline_status
                    THEN 1 ELSE 0
                  END,
                  dataset.created_at
         LIMIT 1
         FOR UPDATE;
        """


def _endpoint_verification_baseline_count_sql(dataset_ref: str) -> str:
    return f"""
        SELECT count(*)
          FROM {dataset_ref} AS baseline
         WHERE baseline.endpoint_id = :endpoint_id
           AND baseline.dataset_id <> :dataset_id
           AND baseline.is_current = false
           AND baseline.status = :verification_baseline_status
           AND baseline.publication_metadata_json::jsonb
                 ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
                 = :verification_campaign_id
           AND baseline.publication_metadata_json::jsonb
                 ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
                 = :verification_source_scope_hash
    """


def _locked_endpoint_verification_filter_sql(dataset_ref: str, *, private_metadata: bool = False) -> str:
    terminal_successor_sql = monolith_override(
        "_terminal_twin_successor_filter_sql", _terminal_twin_successor_filter_sql
    )(dataset_ref)
    validated_candidate_sql = (
        "true"
        if private_metadata
        else monolith_override(
            "_validated_endpoint_candidate_blocks_admission_sql", _validated_endpoint_candidate_blocks_admission_sql
        )(dataset_ref)
    )
    return f"""
        (
            dataset.is_current = false
        AND dataset.status = ANY(CAST(:endpoint_wide_statuses AS varchar[]))
        )
        OR (
            CASE
                WHEN NOT CAST(:include_twin_states AS boolean)
                 AND dataset.is_current = false
                 AND dataset.status = ANY(
                         CAST(:non_twin_statuses AS varchar[])
                     )
                THEN ({validated_candidate_sql})
                ELSE false
            END
        )
        OR (
            CASE
                WHEN CAST(:include_twin_states AS boolean) THEN (
                    dataset.publication_metadata_json::jsonb
                        ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
                        = :verification_campaign_id
                    AND dataset.publication_metadata_json::jsonb
                        ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
                        = :verification_source_scope_hash
                    AND (
                        (
                            dataset.is_current = false
                        AND dataset.status = ANY(
                            CAST(:twin_generation_statuses AS varchar[])
                        )
                        )
                        OR ({terminal_successor_sql})
                    )
                )
                ELSE false
            END
        )
    """


def _is_ordinary_endpoint_candidate(candidate: EndpointDatasetCandidate) -> bool:
    """Require a fresh singleton candidate with no reviewed profile state."""
    return bool(
        len(candidate.source_ids) == 1
        and candidate.expected_resources
        and candidate.previous_dataset_id
        and not candidate.requires_twin_root_verification
        and not candidate.already_validated
        and not candidate.already_published
        and all(
            value is None
            for value in (
                candidate.reviewed_root_policy,
                candidate.verification_campaign_id,
                candidate.verification_source_scope_hash,
                candidate.verification_role,
                candidate.verification_baseline_dataset_id,
                candidate.verification_terminal_status,
                candidate.verification_terminal_metadata,
                candidate.validated_metadata,
                candidate.published_metadata,
                candidate.completion_proof_required_version,
                candidate.subset_contract,
            )
        )
    )


def _retired_partition_source_contract_sql(source_metadata: str) -> str:
    """Require the exact ordinary successor profile for the retired source."""
    expected_partition = monolith_attr("_sql_string_literal")(
        monolith_override("json", json).dumps(
            {
                "enabled": True,
                "resources": monolith_attr("REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES"),
            },
            sort_keys=True,
        )
    )
    expected_resources = "to_jsonb(CAST(:candidate_expected_resources AS varchar[]))"
    absent_keys = (
        "provider_directory_candidate_status",
        monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY"),
        monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY),
        monolith_override("REVIEWED_SUBSET_ACTIVATION_METADATA_KEY", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY),
        monolith_override("REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2),
    )
    resource_contract = " AND ".join(
        f"({source_metadata} -> '{key}') @> {expected_resources} AND "
        f"{expected_resources} @> ({source_metadata} -> '{key}')"
        for key in (
            "provider_directory_supported_resources",
            "provider_directory_fully_enumerable_resources",
        )
    )
    return f"""
        {source_metadata} ->> 'provider_directory_override' =
            'reviewed_candidate_acquisition'
        AND {source_metadata} -> 'provider_directory_acquisition_enabled' =
            'true'::jsonb
        AND {source_metadata} ->> 'provider_directory_coverage_mode' = 'full'
        AND {source_metadata} -> '{monolith_attr("LAST_UPDATED_PARTITION_METADATA_KEY")}' =
            {expected_partition}::jsonb
        AND {resource_contract}
        AND {" AND ".join(f"NOT ({source_metadata} ? '{key}')" for key in absent_keys)}
    """


def _retired_partition_source_profile_sql(source_ref: str, metadata: str) -> str:
    """Bind the retired evidence to one exact ordinary source alias."""
    source_metadata = "retired_source.metadata_json::jsonb"
    configured_endpoint = (
        f"NULLIF({source_metadata} ->> '{monolith_attr('PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY')}', '')"
    )
    alias_configured_endpoint = f"NULLIF(endpoint_alias.metadata_json::jsonb ->> '{monolith_attr('PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY')}', '')"
    return f"""
        EXISTS (
            SELECT 1
              FROM {source_ref} AS retired_source
             WHERE retired_source.source_id = :candidate_source_id
               AND {metadata} -> 'source_ids' = jsonb_build_array(:candidate_source_id)
               AND retired_source.endpoint_id = dataset.endpoint_id
               AND {configured_endpoint} = dataset.endpoint_id
               AND ({monolith_override("_retired_partition_source_contract_sql", _retired_partition_source_contract_sql)(source_metadata)})
               AND NOT EXISTS (
                    SELECT 1
                      FROM {source_ref} AS endpoint_alias
                     WHERE endpoint_alias.source_id <> retired_source.source_id
                       AND (
                            endpoint_alias.endpoint_id = dataset.endpoint_id
                            OR {alias_configured_endpoint} = dataset.endpoint_id
                       )
               )
        )
    """


def _retired_partition_predecessor_sql(dataset_ref: str) -> str:
    """Bind the fresh and retained candidates to valid endpoint history."""
    current_status = monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)
    return f"""
        EXISTS (
            SELECT 1 FROM {dataset_ref} AS current_incumbent
             WHERE current_incumbent.endpoint_id = dataset.endpoint_id
               AND current_incumbent.dataset_id = :expected_previous_dataset_id
               AND current_incumbent.status = '{current_status}'
               AND current_incumbent.is_current = true
               AND current_incumbent.published_at IS NOT NULL
               AND current_incumbent.superseded_at IS NULL
        )
        AND EXISTS (
            SELECT 1 FROM {dataset_ref} AS stale_predecessor
             WHERE stale_predecessor.endpoint_id = dataset.endpoint_id
               AND stale_predecessor.dataset_id = dataset.previous_dataset_id
               AND stale_predecessor.published_at IS NOT NULL
               AND (
                    (stale_predecessor.status = '{current_status}'
                     AND stale_predecessor.is_current = true
                     AND stale_predecessor.superseded_at IS NULL)
                    OR (stale_predecessor.status = '{monolith_attr("ENDPOINT_DATASET_SUPERSEDED")}'
                        AND stale_predecessor.is_current = false
                        AND stale_predecessor.superseded_at IS NOT NULL
                        AND stale_predecessor.superseded_at >= stale_predecessor.published_at)
               )
        )
    """


def _retired_partition_candidate_nonblocking_sql(dataset_ref: str) -> str:
    """Recognize one obsolete twin generation after its source reset."""
    metadata = "dataset.publication_metadata_json::jsonb"
    source_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(), monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__
    )
    return f"""
        CAST(:ordinary_candidate AS boolean)
        AND dataset.completion_proof_required_version IS NULL
        AND dataset.completion_proof_json IS NULL
        AND dataset.completion_proof_sha256 IS NULL
        AND dataset.validated_at IS NOT NULL
        AND dataset.published_at IS NULL
        AND dataset.superseded_at IS NULL
        AND {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}' =
            '{monolith_attr("LEGACY_REVIEWED_PARTITION_CAMPAIGN_ID")}'
        AND {metadata} -> 'requires_twin_root_verification' = 'true'::jsonb
        AND {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")}' =
            '{monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE")}'
        AND NULLIF(
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")}', ''
        ) IS NOT NULL
        AND NOT ({metadata} ? '{monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)}')
        AND ({monolith_override("_retired_partition_predecessor_sql", _retired_partition_predecessor_sql)(dataset_ref)})
        AND ({monolith_override("_retired_partition_source_profile_sql", _retired_partition_source_profile_sql)(source_ref, metadata)})
    """


def _validated_endpoint_candidate_blocks_admission_sql(
    dataset_ref: str | None = None,
) -> str:
    """Ignore only proven-invalid or exactly retired legacy evidence."""

    dataset_ref = dataset_ref or monolith_attr("_qt")(
        monolith_attr("_schema")(),
        monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__,
    )
    metadata = "legacy_candidate.metadata"
    proof_valid = monolith_attr("_artifact_content_proof_valid_sql")(
        metadata,
        "COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)",
    )
    retired_partition = monolith_override(
        "_retired_partition_candidate_nonblocking_sql", _retired_partition_candidate_nonblocking_sql
    )(dataset_ref)
    return f"""
        CASE
            WHEN ({retired_partition}) THEN false
            WHEN ({monolith_attr("_artifact_admission_seal_shape_valid_sql")()}) THEN true
            WHEN NOT ({monolith_attr("_artifact_admission_seal_absent_sql")()})
              OR dataset.artifact_selection_receipt_json IS NOT NULL
            THEN true
            ELSE (
                WITH legacy_candidate AS MATERIALIZED (
                    SELECT {monolith_attr("_artifact_safe_publication_metadata_sql")()}
                               AS metadata
                )
                SELECT CASE
                    WHEN legacy_candidate.metadata IS NULL THEN true
                    WHEN NOT ({monolith_attr("_artifact_legacy_metadata_is_bounded_sql")(metadata)})
                    THEN true
                    ELSE ({proof_valid}) IS TRUE
                END
                  FROM legacy_candidate
            )
        END
    """


def _terminal_twin_successor_filter_sql(dataset_ref: str) -> str:
    return f"""
        dataset.status = ANY(CAST(:terminal_successor_statuses AS varchar[]))
        AND dataset.publication_metadata_json::jsonb
                ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")}'
                = :verification_candidate_role
        AND EXISTS (
            SELECT 1
              FROM {dataset_ref} AS terminal_baseline
             WHERE terminal_baseline.dataset_id =
                   dataset.publication_metadata_json::jsonb
                     ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")}'
               AND terminal_baseline.endpoint_id = dataset.endpoint_id
               AND terminal_baseline.is_current = false
               AND terminal_baseline.status = :verification_baseline_status
               AND terminal_baseline.publication_metadata_json::jsonb
                     ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
                     = :verification_campaign_id
               AND terminal_baseline.publication_metadata_json::jsonb
                     ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
                     = :verification_source_scope_hash
        )
    """


async def _locked_endpoint_verification_state(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    """Keep canonical SQL admission and private application validation on their own actors."""
    from process.provider_directory_generic_source_policy import current_source_storage_binding

    dataset_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(),
        monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__,
    )
    parameters_by_name = dict(
        endpoint_id=candidate.endpoint_id,
        dataset_id=candidate.dataset_id,
        verification_baseline_status=monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE"),
        include_twin_states=candidate.requires_twin_root_verification,
        verification_campaign_id=candidate.verification_campaign_id or "",
        verification_source_scope_hash=(candidate.verification_source_scope_hash or ""),
        verification_candidate_role=monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE"),
        ordinary_candidate=monolith_override("_is_ordinary_endpoint_candidate", _is_ordinary_endpoint_candidate)(
            candidate
        ),
        candidate_source_id=(candidate.source_ids[0] if len(candidate.source_ids) == 1 else ""),
        candidate_expected_resources=sorted(candidate.expected_resources),
        expected_previous_dataset_id=candidate.previous_dataset_id or "",
        endpoint_wide_statuses=[
            monolith_attr("ENDPOINT_DATASET_ACQUIRING"),
            monolith_attr("ENDPOINT_DATASET_INCOMPLETE"),
        ],
        non_twin_statuses=[
            monolith_attr("ENDPOINT_DATASET_VALIDATED"),
        ],
        twin_generation_statuses=[
            monolith_attr("ENDPOINT_DATASET_VALIDATED"),
            monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE"),
            monolith_attr("ENDPOINT_DATASET_VERIFICATION_MISMATCH"),
        ],
        terminal_successor_statuses=[
            monolith_attr("ENDPOINT_DATASET_FAILED"),
            monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED),
            monolith_attr("ENDPOINT_DATASET_SUPERSEDED"),
        ],
    )
    if current_source_storage_binding() is not None:
        return await monolith_override("_locked_private_verification_state", _locked_private_verification_state)(
            connection, dataset_ref, parameters_by_name
        )
    state_record = await connection.first(
        monolith_override("_locked_endpoint_verification_state_sql", _locked_endpoint_verification_state_sql)(
            dataset_ref
        ),
        **parameters_by_name,
    )
    return monolith_override("_pagination_checkpoint_row_mapping", _pagination_checkpoint_row_mapping)(state_record)


def _private_verification_state_sql(dataset_ref: str) -> str:
    """Lock one private contender with bounded metadata and native-only predicates."""
    from process.provider_directory_source_candidate_admission import DISPOSED_PRIVATE_CANDIDATE_SQL

    receipt_present = f"NOT ({monolith_attr('_artifact_admission_seal_absent_sql')()}) OR dataset.artifact_selection_receipt_json IS NOT NULL"
    return f"""
        SELECT dataset.dataset_id, dataset.endpoint_id, dataset.import_run_id, dataset.acquisition_root_run_id,
               dataset.status, dataset.dataset_hash, dataset.resource_count,
               ({receipt_present}) AS has_admission_receipt, {DISPOSED_PRIVATE_CANDIDATE_SQL} AS disposed_candidate,
               ({monolith_override("_retired_partition_candidate_nonblocking_sql", _retired_partition_candidate_nonblocking_sql)(dataset_ref)}) AS retired_candidate,
               CASE WHEN CAST(:include_twin_states AS boolean) THEN dataset.publication_metadata_json::jsonb
                   WHEN ({receipt_present}) THEN NULL::jsonb
                   WHEN octet_length(dataset.publication_metadata_json::text)
                        <= {monolith_override("ADMISSION_LEGACY_METADATA_MAX_BYTES", ADMISSION_LEGACY_METADATA_MAX_BYTES)}
                   THEN dataset.publication_metadata_json::jsonb
                   ELSE NULL::jsonb
               END AS publication_metadata_json,
               dataset.completion_proof_required_version,
               CASE WHEN CAST(:include_twin_states AS boolean)
                    THEN dataset.completion_proof_json::jsonb ELSE NULL::jsonb
               END AS completion_proof_json,
               dataset.completion_proof_sha256,
               CASE WHEN CAST(:include_twin_states AS boolean)
                    THEN ({monolith_override("_endpoint_verification_baseline_count_sql", _endpoint_verification_baseline_count_sql)(dataset_ref)}) ELSE 0::bigint
               END AS verification_baseline_count
          FROM {dataset_ref} AS dataset
         WHERE dataset.endpoint_id = :endpoint_id
           AND dataset.dataset_id <> :dataset_id
           AND dataset.dataset_id <> ALL(CAST(:rejected_dataset_ids AS varchar[]))
           AND {monolith_override("candidate_available_sql", candidate_available_sql)("dataset", monolith_attr("_schema")(), dataset_relation=dataset_ref)}
           AND ({monolith_override("_locked_endpoint_verification_filter_sql", _locked_endpoint_verification_filter_sql)(dataset_ref, private_metadata=True)})
         ORDER BY CASE WHEN dataset.status = :verification_baseline_status THEN 1 ELSE 0 END,
                  dataset.created_at
         LIMIT 1 FOR UPDATE;
    """


def _is_private_candidate_blocking(state_by_field: dict[str, Any]) -> bool:
    """Ignore only a bounded, provably invalid unsealed private content proof."""
    if state_by_field["retired_candidate"] is True or state_by_field.get("disposed_candidate") is True:
        return False
    metadata = state_by_field["publication_metadata_json"]
    if state_by_field["has_admission_receipt"] or not isinstance(metadata, monolith_override("Mapping", Mapping)):
        return True
    if (
        monolith_override(
            "PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY
        )
        not in metadata
    ):
        return True
    proof_by_field = metadata[
        monolith_override(
            "PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY
        )
    ]
    shards = proof_by_field.get("shards") if isinstance(proof_by_field, monolith_override("Mapping", Mapping)) else None
    if isinstance(shards, list) and len(shards) > monolith_override(
        "ADMISSION_LEGACY_SHARD_MAX_COUNT", ADMISSION_LEGACY_SHARD_MAX_COUNT
    ):
        return True
    dataset_by_field = dict(state_by_field)
    dataset_by_field["acquisition_root_run_id"] = (
        state_by_field["acquisition_root_run_id"] or state_by_field["import_run_id"]
    )
    try:
        proof_by_field = monolith_override("_validated_finalized_stored_proof", _validated_finalized_stored_proof)(
            dataset_by_field, metadata
        )
    except RuntimeError, ValueError, TypeError:
        return False
    return (
        proof_by_field["dataset_hash"] == state_by_field["dataset_hash"]
        and proof_by_field["resource_count"] == state_by_field["resource_count"]
    )


async def _locked_private_verification_state(connection, dataset_ref, parameters_by_name):
    """Keep each examined contender locked while selecting the first blocking state."""

    from process.provider_directory_source_candidate_admission import locked_private_verification_state

    return await locked_private_verification_state(monolith_module(), connection, dataset_ref, parameters_by_name)
