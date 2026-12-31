# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for artifact hash identity, twin proofs, and subset parent proofs."""

from __future__ import annotations

from collections.abc import Mapping

from db.plan_release_storage import storage_relation
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.provider_directory_admission_seal import ADMISSION_GENERIC_PROOF_SUMMARY_KEY
from process.provider_directory_fhir_subset_completion import SERVER_ISSUED_SUBSET_REQUIRED_VERSION
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY
from process.provider_directory_resource_hash import (
    LEGACY_RESOURCE_HASH_CONTRACT,
    RESOURCE_HASH_CONTRACT_METADATA_KEY,
    SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT,
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT,
)

__all__ = (
    "_artifact_compact_subset_proof_sql",
    "_artifact_legacy_subset_proof_sql",
    "_artifact_matched_proof_sql",
    "_artifact_normalized_resource_hash_contract_sql",
    "_artifact_proof_hash_identity_sql",
    "_artifact_raw_completion_proof_sql",
    "_artifact_stored_content_proof_sql",
    "_artifact_subset_admission_summary_sql",
    "_artifact_subset_completion_proof_authority_sql",
    "_artifact_subset_parent_coverage_sql",
    "_artifact_subset_parent_diagnostics_sql",
    "_artifact_subset_parent_pair_sql",
    "_artifact_subset_parent_proof_sql",
    "_artifact_subset_parent_replay_sql",
    "_artifact_subset_single_root_proof_sql",
    "_artifact_twin_proof_equality_sql",
)


def _artifact_normalized_resource_hash_contract_sql(metadata: str) -> str:
    """Decode markerless legacy rows without accepting an explicit null."""

    return f"""
        CASE
            WHEN {metadata} ? '{monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY)}'
            THEN {metadata} ->> '{monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY)}'
            ELSE '{monolith_override("LEGACY_RESOURCE_HASH_CONTRACT", LEGACY_RESOURCE_HASH_CONTRACT)}'
        END
    """.strip()


def _artifact_proof_hash_identity_sql(metadata: str, proof: str) -> str:
    """Bind one twin proof to its immutable parent hash identity."""

    resource_hash_contract = monolith_override(
        "_artifact_normalized_resource_hash_contract_sql", _artifact_normalized_resource_hash_contract_sql
    )(metadata)
    proof_scope_key = monolith_override(
        "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY", PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY
    )
    projection_date_key = monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY")
    return f"""
        ({resource_hash_contract}) IN (
            '{monolith_override("LEGACY_RESOURCE_HASH_CONTRACT", LEGACY_RESOURCE_HASH_CONTRACT)}',
            '{monolith_override("TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT", TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT)}',
            '{monolith_override("SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT)}',
            '{monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)}'
        )
        AND ({proof} -> '{proof_scope_key}') IS NOT DISTINCT FROM
            ({metadata} -> '{proof_scope_key}')
        AND ({proof} -> '{projection_date_key}') IS NOT DISTINCT FROM
            ({metadata} -> '{projection_date_key}')
        AND (
            (
                ({resource_hash_contract}) =
                    '{monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)}'
                AND {proof} ->> '{monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY)}' =
                    '{monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)}'
            )
            OR (
                ({resource_hash_contract}) IN (
                    '{monolith_override("LEGACY_RESOURCE_HASH_CONTRACT", LEGACY_RESOURCE_HASH_CONTRACT)}',
                    '{monolith_override("TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT", TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT)}',
                    '{monolith_override("SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT)}'
                )
                AND NOT ({proof} ? '{monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY)}')
            )
        )
        AND (
            (
                ({resource_hash_contract}) IN (
                    '{monolith_override("SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT)}',
                    '{monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)}'
                )
                AND jsonb_typeof({metadata} -> '{proof_scope_key}') = 'array'
                AND jsonb_typeof({metadata} -> '{projection_date_key}') =
                    'string'
            )
            OR (
                ({resource_hash_contract}) IN (
                    '{monolith_override("LEGACY_RESOURCE_HASH_CONTRACT", LEGACY_RESOURCE_HASH_CONTRACT)}',
                    '{monolith_override("TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT", TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT)}'
                )
                AND NOT ({metadata} ? '{proof_scope_key}')
                AND NOT ({metadata} ? '{projection_date_key}')
            )
        )
    """


def _artifact_matched_proof_sql(
    metadata: str,
    verification: str,
    proof: str,
    dataset_alias: str = "dataset",
) -> str:
    return f"""
        COALESCE(
            {metadata} ->> 'requires_twin_root_verification', 'false'
        ) = 'true'
        AND NULLIF(
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}', ''
        ) IS NOT NULL
        AND NULLIF(
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}', ''
        ) IS NOT NULL
        AND {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")}'
            = '{monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE")}'
        AND NULLIF(
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")}', ''
        ) IS NOT NULL
        AND {verification} ->> 'role'
            = '{monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE")}'
        AND {verification} ->> 'admission_role'
            = '{monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE")}'
        AND {verification} ->> 'result' = 'matched'
        AND COALESCE(
            {verification} -> 'mismatch_fields', 'null'::jsonb
        ) = '[]'::jsonb
        AND {verification} ->> 'baseline_dataset_id'
            = {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")}'
        AND {proof} ->> 'endpoint_id' = {dataset_alias}.endpoint_id
        AND {proof} ->> 'acquisition_root_run_id'
            = {dataset_alias}.acquisition_root_run_id
        AND {proof} -> 'source_ids' = {metadata} -> 'source_ids'
        AND {proof} -> 'selected_resources'
            = {metadata} -> 'selected_resources'
        AND {proof} -> 'expected_resources'
            = {metadata} -> 'expected_resources'
        AND jsonb_typeof({proof} -> 'resource_hashes') = 'object'
        AND jsonb_typeof({proof} -> 'resource_counts') = 'object'
        AND {proof} ->> 'dataset_hash' = {dataset_alias}.dataset_hash
        AND {proof} ->> 'resource_count'
            = {dataset_alias}.resource_count::text
        AND {proof} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
            = {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
        AND {proof} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
            = {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
        AND {monolith_override("_artifact_proof_hash_identity_sql", _artifact_proof_hash_identity_sql)(metadata, proof)}
    """


def _artifact_twin_proof_equality_sql(
    candidate_proof: str,
    baseline_proof: str,
    *,
    include_subset_completion: bool = False,
) -> str:
    fields = [
        "endpoint_id",
        "source_ids",
        "selected_resources",
        "expected_resources",
        monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"),
        monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"),
        "dataset_hash",
        "resource_count",
        "resource_hashes",
        "resource_counts",
    ]
    if include_subset_completion:
        fields.extend(("completion_proof", "completion_proof_sha256"))
    required_field_sql = "\n               AND ".join(
        f"{candidate_proof} -> '{field}' = {baseline_proof} -> '{field}'" for field in fields
    )
    optional_field_sql = "\n               AND ".join(
        f"({candidate_proof} -> '{field}') IS NOT DISTINCT FROM ({baseline_proof} -> '{field}')"
        for field in (
            monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY),
            monolith_override(
                "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY",
                PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
            ),
            monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY"),
        )
    )
    return f"{required_field_sql}\n               AND {optional_field_sql}"


def _artifact_subset_admission_summary_sql(metadata: str) -> str:
    return f"{metadata} -> '{monolith_attr('PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY')}'"


def _artifact_subset_completion_proof_authority_sql(
    dataset_alias: str,
    metadata: str,
) -> str:
    """Use the sealed compact proof without detoasting the raw pair."""

    summary = monolith_override("_artifact_subset_admission_summary_sql", _artifact_subset_admission_summary_sql)(
        metadata
    )
    return (
        f"CASE WHEN {metadata} ? "
        f"'{monolith_attr('PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY')}' "
        f"THEN {summary} -> 'completion_proof' "
        f"ELSE {dataset_alias}.completion_proof_json END"
    )


def _artifact_raw_completion_proof_sql(
    dataset_alias: str,
    metadata: str,
) -> str:
    """Hide raw completion vectors once a compact authority is present."""

    return (
        f"CASE WHEN {metadata} ? "
        f"'{monolith_attr('PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY')}' "
        f"THEN NULL::jsonb ELSE {dataset_alias}.completion_proof_json END"
    )


def _artifact_subset_parent_pair_sql(sql_by_field: Mapping[str, str]) -> str:
    """Return atomic parent proof, replay, and fixed coverage predicates."""

    dataset = sql_by_field["dataset"]
    proof = sql_by_field["completion_proof"]
    proof_sha = sql_by_field["completion_sha256"]
    canonical_sha = sql_by_field["canonical_sha256_function"]
    replay = sql_by_field["replay_evidence"]
    replay_sha = sql_by_field["replay_sha256"]
    coverage = sql_by_field["coverage"]
    return f"""
        {dataset}.completion_proof_required_version =
            {monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)}
        AND jsonb_typeof({proof}) = 'object'
        AND {proof_sha} ~ '^[0-9a-f]{{64}}$'
        AND {canonical_sha}({proof}) = {proof_sha}
        AND jsonb_typeof({replay}) = 'object'
        AND {replay_sha} ~ '^[0-9a-f]{{64}}$'
        AND {canonical_sha}({replay}) = {replay_sha}
        AND {replay} ->> 'completion_proof_sha256' = {proof_sha}
        AND jsonb_typeof({coverage}) = 'object'
        AND {coverage} ->> 'scope' = 'server_issued_traversal_subset'
        AND {coverage} ->> 'cutoff' = {proof} ->> 'cutoff'
        AND {coverage} ->> 'proof_sha256' = {proof_sha}
        AND {coverage} -> 'traversal_complete' = 'true'::jsonb
        AND {coverage} ->> 'absence_semantics' = 'unknown_under_subset'
        AND {coverage} ->> 'missing_target_semantics' =
            'preserved_not_synthesized'
        AND {coverage} ->> 'publication_state_at_completion' =
            'not_published'
    """


def _artifact_subset_parent_coverage_sql(
    sql_by_field: Mapping[str, str],
    *,
    bind_embedded_completion: bool = True,
) -> str:
    """Bind safe aggregate coverage and canonical dataset proof fields."""

    dataset = sql_by_field["dataset"]
    proof = sql_by_field["completion_proof"]
    proof_sha = sql_by_field["completion_sha256"]
    embedded = sql_by_field["embedded_proof"]
    metadata = sql_by_field["metadata"]
    coverage = sql_by_field["coverage"]
    embedded_completion_sql = (
        f"""
        AND {embedded} -> 'completion_proof' = {proof}
        AND {embedded} ->> 'completion_proof_sha256' = {proof_sha}
        """
        if bind_embedded_completion
        else ""
    )
    return f"""
        {coverage} -> 'resources' = (
            SELECT jsonb_object_agg(
                       resource_type,
                       {coverage} -> 'resources' -> resource_type
                   )
              FROM jsonb_each({proof} -> 'resources')
                   AS completion_resource(resource_type, resource_proof)
        )
        AND NOT EXISTS (
            SELECT 1
              FROM (VALUES ('advertised_pre'), ('advertised_post'),
                           ('returned_unique'), ('deficit'))
                   AS count_field(field_name)
             WHERE {coverage} -> count_field.field_name IS DISTINCT FROM (
                    SELECT to_jsonb(
                               sum((resource_proof
                                   ->> count_field.field_name)::bigint)
                           )
                      FROM jsonb_each({proof} -> 'resources')
                           AS resource(resource_type, resource_proof)
             )
        )
        {embedded_completion_sql}
        AND {proof} ->> 'campaign_id' =
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
        AND {proof} -> 'dataset' ->> 'hash' = {dataset}.dataset_hash
        AND {proof} -> 'dataset' -> 'count' =
            to_jsonb({dataset}.resource_count)
        AND {proof} -> 'dataset' -> 'resource_hashes' =
            {embedded} -> 'resource_hashes'
        AND {proof} -> 'dataset' -> 'resource_counts' =
            {embedded} -> 'resource_counts'
    """


def _artifact_stored_content_proof_sql(
    dataset_alias: str,
    metadata: str,
    stored_proof: str,
    admitted_marker: str | None = None,
) -> str:
    """Bind a canonical stored content proof to one finalized subset row."""

    content_proof_valid = monolith_override("storage_relation", storage_relation)(
        monolith_attr("_schema")(), "provider_directory_subset_content_proof_valid"
    )
    completion_proof = f"{dataset_alias}.completion_proof_json"
    legacy_validation = f"""
        {content_proof_valid}(
            {stored_proof},
            {dataset_alias}.dataset_id::text,
            {dataset_alias}.endpoint_id::text,
            {dataset_alias}.acquisition_root_run_id::text,
            {metadata} -> 'source_ids',
            {metadata} -> 'selected_resources',
            {dataset_alias}.dataset_hash::text,
            {dataset_alias}.resource_count,
            {completion_proof} -> 'dataset' -> 'resource_hashes',
            {completion_proof} -> 'dataset' -> 'resource_counts'
        ) IS TRUE
    """
    if admitted_marker is None:
        return legacy_validation
    return f"""
        CASE
            WHEN {admitted_marker} IS NOT NULL
            THEN {admitted_marker} IS TRUE
            ELSE ({legacy_validation})
        END
    """


def _artifact_compact_subset_proof_sql(
    dataset_alias: str,
    metadata: str,
    stored_proof: str,
) -> str:
    """Bind one sealed compact proof without reading raw completion JSON."""

    summary = monolith_override("_artifact_subset_admission_summary_sql", _artifact_subset_admission_summary_sql)(
        metadata
    )
    proof = f"{summary} -> 'completion_proof'"
    replay = f"{summary} -> 'replay_evidence'"
    return " AND ".join(
        (
            f"{dataset_alias}.completion_proof_required_version = {monolith_override('SERVER_ISSUED_SUBSET_REQUIRED_VERSION', SERVER_ISSUED_SUBSET_REQUIRED_VERSION)}",
            f"jsonb_typeof({proof}) = 'object'",
            f"jsonb_typeof({proof} -> 'dataset') = 'object'",
            f"jsonb_typeof({replay}) = 'object'",
            f"{summary} ->> 'raw_metadata_sha256' ~ '^[0-9a-f]{{64}}$'",
            f"{proof} ->> 'proof_sha256' ~ '^[0-9a-f]{{64}}$'",
            f"{replay} ->> 'proof_sha256' ~ '^[0-9a-f]{{64}}$'",
            f"{proof} ->> 'proof_sha256' = {dataset_alias}.completion_proof_sha256",
            f"{proof} ->> 'cutoff' = {metadata} -> '{monolith_attr('SERVER_ISSUED_SUBSET_COVERAGE_KEY')}' ->> 'cutoff'",
            f"{proof} -> 'dataset' @> jsonb_build_object("
            f"'hash', {dataset_alias}.dataset_hash, "
            f"'count', {dataset_alias}.resource_count, "
            f"'resource_hashes', {stored_proof} -> 'resource_hashes', "
            f"'resource_counts', {stored_proof} -> 'resource_counts')",
            f"{replay} ->> 'proof_sha256' = {metadata} ->> '{monolith_attr('SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_SHA256_KEY')}'",
        )
    )


def _artifact_legacy_subset_proof_sql(
    dataset_alias: str,
    metadata: str,
    stored_proof: str,
    admitted_marker: str | None = None,
) -> str:
    """Bind the original direct completion/replay/content proof set."""

    sql_by_field = {
        "dataset": dataset_alias,
        "metadata": metadata,
        "embedded_proof": stored_proof,
        "completion_proof": f"{dataset_alias}.completion_proof_json",
        "completion_sha256": f"{dataset_alias}.completion_proof_sha256",
        "canonical_sha256_function": monolith_override("storage_relation", storage_relation)(
            monolith_attr("_schema")(), "provider_directory_subset_canonical_sha256"
        ),
        "replay_evidence": (f"{metadata} -> '{monolith_attr('SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_KEY')}'"),
        "replay_sha256": (f"{metadata} ->> '{monolith_attr('SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_SHA256_KEY')}'"),
        "coverage": f"{metadata} -> '{monolith_attr('SERVER_ISSUED_SUBSET_COVERAGE_KEY')}'",
    }
    fragments = (
        monolith_override("_artifact_subset_parent_pair_sql", _artifact_subset_parent_pair_sql)(sql_by_field),
        monolith_override("_artifact_subset_parent_coverage_sql", _artifact_subset_parent_coverage_sql)(
            sql_by_field,
            bind_embedded_completion=False,
        ),
        monolith_override("_artifact_subset_parent_diagnostics_sql", _artifact_subset_parent_diagnostics_sql)(
            sql_by_field
        ),
        monolith_override("_artifact_subset_parent_replay_sql", _artifact_subset_parent_replay_sql)(sql_by_field),
        monolith_override("_artifact_stored_content_proof_sql", _artifact_stored_content_proof_sql)(
            dataset_alias,
            metadata,
            stored_proof,
            admitted_marker,
        ),
    )
    return "\n        AND ".join(fragment.strip() for fragment in fragments)


def _artifact_subset_single_root_proof_sql(
    dataset_alias: str,
    metadata: str,
    stored_proof: str,
    admitted_marker: str | None = None,
) -> str:
    """Choose the compact or original single-root proof authority."""

    legacy_sql = monolith_override("_artifact_legacy_subset_proof_sql", _artifact_legacy_subset_proof_sql)(
        dataset_alias,
        metadata,
        stored_proof,
        admitted_marker,
    )
    summary = monolith_override("_artifact_subset_admission_summary_sql", _artifact_subset_admission_summary_sql)(
        metadata
    )
    compact_sql = monolith_override("_artifact_compact_subset_proof_sql", _artifact_compact_subset_proof_sql)(
        dataset_alias,
        metadata,
        f"{metadata} -> '{monolith_override('ADMISSION_GENERIC_PROOF_SUMMARY_KEY', ADMISSION_GENERIC_PROOF_SUMMARY_KEY)}'",
    )
    compact_admitted = f"{admitted_marker} IS TRUE" if admitted_marker is not None else "false"
    return f"""CASE
        WHEN {compact_admitted}
         AND jsonb_typeof({summary}) = 'object'
        THEN ({compact_sql})
        WHEN {metadata} ? '{monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY")}'
        THEN false
        ELSE ({legacy_sql})
    END"""


def _artifact_subset_parent_diagnostics_sql(
    sql_by_field: Mapping[str, str],
) -> str:
    """Bind safe per-resource diagnostics to canonical resource counts."""

    metadata = sql_by_field["metadata"]
    proof = sql_by_field["completion_proof"]
    replay = sql_by_field["replay_evidence"]
    diagnostic = f"{metadata} -> 'resource_diagnostics'"
    return f"""
        jsonb_typeof({diagnostic}) = 'object'
        AND CASE WHEN jsonb_typeof({diagnostic}) = 'object'
                 THEN (SELECT count(*) FROM jsonb_object_keys({diagnostic}))
                 ELSE 0 END = 7
        AND jsonb_typeof({replay} -> 'resources') = 'object'
        AND CASE WHEN jsonb_typeof({replay} -> 'resources') = 'object'
                 THEN (SELECT count(*)
                         FROM jsonb_object_keys({replay} -> 'resources'))
                 ELSE 0 END = 7
        AND NOT EXISTS (
            SELECT 1
              FROM jsonb_each({proof} -> 'resources')
                   AS completion_resource(resource_type, resource_proof)
             WHERE {diagnostic} -> resource_type
                       -> 'server_issued_subset_completeness' ->> 'cutoff'
                       IS DISTINCT FROM {proof} ->> 'cutoff'
                OR {diagnostic} -> resource_type
                       -> 'server_issued_subset_completeness' -> 'page_count'
                       IS DISTINCT FROM {proof} -> 'page_count'
                OR {diagnostic} -> resource_type
                       -> 'server_issued_subset_completeness' ->> 'campaign_id'
                       IS DISTINCT FROM {proof} ->> 'campaign_id'
                OR {diagnostic} -> resource_type
                       -> 'server_issued_subset_completeness' -> 'advertised_pre'
                       IS DISTINCT FROM resource_proof -> 'advertised_pre'
                OR {diagnostic} -> resource_type
                       -> 'server_issued_subset_completeness' -> 'advertised_post'
                       IS DISTINCT FROM resource_proof -> 'advertised_post'
                OR {diagnostic} -> resource_type
                       -> 'server_issued_subset_completeness' -> 'returned_unique'
                       IS DISTINCT FROM resource_proof -> 'returned_unique'
                OR {diagnostic} -> resource_type
                       -> 'server_issued_subset_completeness' -> 'deficit'
                       IS DISTINCT FROM resource_proof -> 'deficit'
        )
    """


def _artifact_subset_parent_replay_sql(
    sql_by_field: Mapping[str, str],
) -> str:
    """Bind sealed per-root replay evidence to neutral page geometry."""

    proof = sql_by_field["completion_proof"]
    replay = sql_by_field["replay_evidence"]
    canonical_sha = sql_by_field["canonical_sha256_function"]
    return f"""
        NOT EXISTS (
            SELECT 1
              FROM jsonb_each({proof} -> 'resources')
                   AS completion_resource(resource_type, resource_proof)
             WHERE {replay} -> 'resources' -> resource_type -> 'pages'
                       IS DISTINCT FROM resource_proof -> 'pages'
                OR {replay} -> 'resources' -> resource_type
                       -> 'continuation_shape_sha256'
                       IS DISTINCT FROM resource_proof
                           -> 'continuation_shape_sha256'
                OR jsonb_typeof(
                       {replay} -> 'resources' -> resource_type
                           -> 'continuation_hop_sha256'
                   ) IS DISTINCT FROM 'array'
                OR CASE
                       WHEN jsonb_typeof(
                           {replay} -> 'resources' -> resource_type
                               -> 'continuation_hop_sha256'
                       ) = 'array'
                       THEN jsonb_array_length(
                           {replay} -> 'resources' -> resource_type
                               -> 'continuation_hop_sha256'
                       )
                       ELSE -1
                   END IS DISTINCT FROM
                       (resource_proof ->> 'pages')::integer - 1
                OR {canonical_sha}(
                       {replay} -> 'resources' -> resource_type
                           -> 'continuation_hop_sha256'
                   ) IS DISTINCT FROM
                       {replay} -> 'resources' -> resource_type
                           ->> 'continuation_hop_chain_sha256'
        )
    """


def _artifact_subset_parent_proof_sql(
    dataset_alias: str,
    metadata: str,
    embedded_proof: str,
) -> str:
    """Bind one direct marker/proof pair to its row and embedded twin proof."""

    sql_by_field = {
        "dataset": dataset_alias,
        "metadata": metadata,
        "embedded_proof": embedded_proof,
        "completion_proof": f"{dataset_alias}.completion_proof_json",
        "completion_sha256": f"{dataset_alias}.completion_proof_sha256",
        "canonical_sha256_function": monolith_override("storage_relation", storage_relation)(
            monolith_attr("_schema")(), "provider_directory_subset_canonical_sha256"
        ),
        "replay_evidence": (f"{metadata} -> '{monolith_attr('SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_KEY')}'"),
        "replay_sha256": (f"{metadata} ->> '{monolith_attr('SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_SHA256_KEY')}'"),
        "coverage": f"{metadata} -> '{monolith_attr('SERVER_ISSUED_SUBSET_COVERAGE_KEY')}'",
    }
    fragments = (
        monolith_override("_artifact_subset_parent_pair_sql", _artifact_subset_parent_pair_sql)(sql_by_field),
        monolith_override("_artifact_subset_parent_coverage_sql", _artifact_subset_parent_coverage_sql)(sql_by_field),
        monolith_override("_artifact_subset_parent_diagnostics_sql", _artifact_subset_parent_diagnostics_sql)(
            sql_by_field
        ),
        monolith_override("_artifact_subset_parent_replay_sql", _artifact_subset_parent_replay_sql)(sql_by_field),
    )
    return "\n        AND ".join(fragment.strip() for fragment in fragments)
