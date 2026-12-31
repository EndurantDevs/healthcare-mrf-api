# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for artifact candidate eligibility, profile absence, and optional metadata."""

from __future__ import annotations

from process.importers.provider_directory.artifact_sql.baseline_proof_sql import (
    _artifact_baseline_proof_sql,
    _artifact_matched_anchor_sql,
)
from process.importers.provider_directory.artifact_sql.content_proof_sql import (
    _artifact_candidate_metadata_admitted_sql,
    _artifact_candidate_metadata_gate_sql,
    _artifact_content_proof_admitted_marker_sql,
    _artifact_safe_publication_metadata_sql,
)
from process.importers.provider_directory.artifact_sql.source_contract_sql import (
    _artifact_ordinary_proof_sql,
    _artifact_reviewed_root_policy_sql,
    _artifact_source_contract_sql,
)
from process.importers.provider_directory.artifact_sql.subset_proof_sql import (
    _artifact_matched_proof_sql,
    _artifact_raw_completion_proof_sql,
    _artifact_subset_completion_proof_authority_sql,
    _artifact_subset_parent_proof_sql,
    _artifact_subset_single_root_proof_sql,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import _ArtifactBaselineProofOptions
from process.provider_directory_admission_seal import ADMISSION_GENERIC_PROOF_SUMMARY_KEY
from process.provider_directory_fhir_census_contract import SERVER_ISSUED_SUBSET_RESOURCE_TYPES
from process.provider_directory_fhir_root_policy import (
    POLICY_VERIFIED_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
)
from process.provider_directory_fhir_root_policy import REVIEWED_ROOT_POLICY_METADATA_KEY
from process.provider_directory_fhir_subset_completion import SERVER_ISSUED_SUBSET_REQUIRED_VERSION
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY,
    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
)
from process.provider_directory_resource_hash import RESOURCE_HASH_CONTRACT_METADATA_KEY

__all__ = (
    "_artifact_bounded_publication_metadata_sql",
    "_artifact_campaign_is_active_sql",
    "_artifact_candidate_eligibility_ctes",
    "_artifact_candidate_eligibility_metadata_columns",
    "_artifact_candidate_proof_sqls",
    "_artifact_optional_content_proof_sql",
    "_artifact_optional_metadata_fields_sql",
    "_artifact_optional_metadata_sql",
    "_artifact_profile_absence_sql",
    "_artifact_reviewed_candidate_eligibility_sql",
    "_artifact_single_root_coverage_sql",
    "_artifact_subset_candidate_eligibility_sql",
    "_artifact_subset_single_branch_sql",
    "_artifact_subset_twin_branch_sql",
)


def _artifact_profile_absence_sql(source_ref: str, metadata: str) -> str:
    source_ids = f"COALESCE({metadata} -> 'source_ids', 'null'::jsonb)"
    return f"""
        COALESCE(
            {metadata} ->> 'requires_twin_root_verification', 'false'
        ) = 'false'
        AND NULLIF(
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}', ''
        ) IS NULL
        AND NULLIF(
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}', ''
        ) IS NULL
        AND NULLIF(
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")}', ''
        ) IS NULL
        AND NULLIF(
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")}', ''
        ) IS NULL
        AND NOT ({metadata} ? '{monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY")}')
        AND NOT ({metadata} ? '{monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)}')
        AND NOT EXISTS (
            SELECT 1
              FROM {source_ref} AS profile_source
             WHERE (
                    {source_ids} @> jsonb_build_array(profile_source.source_id)
                    OR profile_source.endpoint_id = dataset.endpoint_id
                    OR profile_source.metadata_json::jsonb
                         ->> '{monolith_attr("PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY")}'
                         = dataset.endpoint_id
               )
               AND (
                    profile_source.metadata_json::jsonb
                        ? 'provider_directory_candidate_status'
                    OR profile_source.metadata_json::jsonb
                        ? '{monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY")}'
               )
        )
    """


def _artifact_subset_twin_branch_sql(
    dataset_ref: str,
    source_ref: str,
    metadata: str,
    verification: str,
    proof: str,
    reviewed_root_count: int | None,
    use_admission_seals: bool,
) -> str:
    is_legacy = reviewed_root_count is None
    baseline_proof_sql = monolith_override("_artifact_baseline_proof_sql", _artifact_baseline_proof_sql)(
        dataset_ref,
        metadata,
        verification,
        options=monolith_override("_ArtifactBaselineProofOptions", _ArtifactBaselineProofOptions)(
            dataset_ref=dataset_ref,
            metadata=metadata,
            verification=verification,
            completion_proof_required_version=(
                monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
            ),
            reviewed_root_count=reviewed_root_count,
            require_reviewed_root_policy_absent=is_legacy,
            use_admission_seals=use_admission_seals,
        ),
    )
    matched_proof_sql = f"""
        {monolith_override("_artifact_matched_proof_sql", _artifact_matched_proof_sql)(metadata, verification, proof)}
        AND {monolith_override("_artifact_subset_parent_proof_sql", _artifact_subset_parent_proof_sql)("dataset", metadata, proof)}
    """
    policy_sql = (
        f"NOT ({metadata} ? '{monolith_override('REVIEWED_ROOT_POLICY_METADATA_KEY', REVIEWED_ROOT_POLICY_METADATA_KEY)}')"
        if is_legacy
        else monolith_override("_artifact_reviewed_root_policy_sql", _artifact_reviewed_root_policy_sql)(
            metadata, reviewed_root_count
        )
    )
    required_status = (
        monolith_attr("PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED")
        if is_legacy
        else monolith_override("PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED", PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED)
    )
    return f"""
        {policy_sql}
        AND {
        monolith_override("_artifact_source_contract_sql", _artifact_source_contract_sql)(
            source_ref,
            metadata,
            required_status,
            require_subset_identity=True,
            reviewed_root_count=reviewed_root_count,
            require_reviewed_root_policy_absent=is_legacy,
        )
    }
        AND {matched_proof_sql}
        AND {baseline_proof_sql}
    """


def _artifact_single_root_coverage_sql(metadata: str) -> str:
    """Require the exact reviewed resource map and no twin state."""

    coverage = f"{metadata} -> '{monolith_attr('SERVER_ISSUED_SUBSET_COVERAGE_KEY')}'"
    allowed_resources_sql = ", ".join(
        f"'{resource_type}'"
        for resource_type in monolith_override(
            "SERVER_ISSUED_SUBSET_RESOURCE_TYPES", SERVER_ISSUED_SUBSET_RESOURCE_TYPES
        )
    )
    return f"""
        {coverage} ->> 'twin_state' = 'not_required'
        AND CASE
                WHEN jsonb_typeof({coverage} -> 'resources') = 'object'
                THEN {coverage} -> 'resources'
                         ?& ARRAY[{allowed_resources_sql}]::text[]
                 AND (
                    SELECT count(*)
                      FROM jsonb_object_keys({coverage} -> 'resources')
                 ) = 7
                 AND NOT EXISTS (
                    SELECT 1
                      FROM jsonb_each({coverage} -> 'resources')
                           AS covered_resource(
                               resource_type,
                               resource_coverage
                           )
                     WHERE resource_coverage ->> 'twin_state'
                               <> 'not_required'
                        OR resource_coverage ->> 'twin_state' IS NULL
                )
                ELSE false
            END
    """


def _artifact_subset_single_branch_sql(
    source_ref: str,
    metadata: str,
    content_proof_admitted: str | None = None,
) -> str:
    raw_content_proof = f"{metadata} -> '{monolith_override('PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY', PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'"
    content_proof = (
        f"CASE WHEN {content_proof_admitted} IS TRUE THEN "
        f"{metadata} -> '{monolith_override('ADMISSION_GENERIC_PROOF_SUMMARY_KEY', ADMISSION_GENERIC_PROOF_SUMMARY_KEY)}' "
        f"ELSE {raw_content_proof} END"
        if content_proof_admitted is not None
        else raw_content_proof
    )
    return f"""
        {monolith_override("_artifact_reviewed_root_policy_sql", _artifact_reviewed_root_policy_sql)(metadata, 1)}
        AND {metadata} -> 'requires_twin_root_verification' = 'false'::jsonb
        AND NOT ({metadata} ? '{monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")}')
        AND NOT ({metadata} ? '{monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")}')
        AND NOT ({metadata} ? '{monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY")}')
        AND {
        monolith_override("_artifact_source_contract_sql", _artifact_source_contract_sql)(
            source_ref,
            metadata,
            monolith_override("PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED", PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED),
            require_subset_identity=True,
            reviewed_root_count=1,
            subset_completion_proof=(
                monolith_override(
                    "_artifact_subset_completion_proof_authority_sql", _artifact_subset_completion_proof_authority_sql
                )(
                    "dataset",
                    metadata,
                )
            ),
        )
    }
        AND {
        monolith_override("_artifact_subset_single_root_proof_sql", _artifact_subset_single_root_proof_sql)(
            "dataset", metadata, content_proof, content_proof_admitted
        )
    }
        AND {monolith_override("_artifact_single_root_coverage_sql", _artifact_single_root_coverage_sql)(metadata)}
    """


def _artifact_subset_candidate_eligibility_sql(
    dataset_ref: str,
    source_ref: str,
    metadata: str,
    verification: str,
    proof: str,
    content_proof_admitted: str | None = None,
    use_admission_seals: bool | None = None,
) -> str:
    """Return exact legacy-twin and policy-bound v3 eligibility branches."""

    if use_admission_seals is None:
        use_admission_seals = content_proof_admitted is not None
    legacy_twin_sql = monolith_override("_artifact_subset_twin_branch_sql", _artifact_subset_twin_branch_sql)(
        dataset_ref,
        source_ref,
        metadata,
        verification,
        proof,
        None,
        use_admission_seals,
    )
    policy_twin_sql = monolith_override("_artifact_subset_twin_branch_sql", _artifact_subset_twin_branch_sql)(
        dataset_ref,
        source_ref,
        metadata,
        verification,
        proof,
        2,
        use_admission_seals,
    )
    policy_single_sql = monolith_override("_artifact_subset_single_branch_sql", _artifact_subset_single_branch_sql)(
        source_ref,
        metadata,
        content_proof_admitted,
    )
    return f"""
        ({policy_single_sql}) OR CASE
            WHEN {metadata} ?
                 '{monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY")}'
            THEN false
            ELSE (({legacy_twin_sql}) OR ({policy_twin_sql}))
        END
    """


def _artifact_candidate_proof_sqls(
    dataset_ref: str,
    source_ref: str,
    metadata: str,
    content_proof_admitted: str | None,
    use_admission_seals: bool,
) -> tuple[str, str, str]:
    """Return matched, baseline, and subset candidate proof predicates."""

    verification = f"{metadata} -> '{monolith_attr('TWIN_ROOT_VERIFICATION_METADATA_KEY')}'"
    proof = f"{verification} -> 'proof'"
    return (
        monolith_override("_artifact_matched_proof_sql", _artifact_matched_proof_sql)(metadata, verification, proof),
        monolith_override("_artifact_baseline_proof_sql", _artifact_baseline_proof_sql)(
            dataset_ref,
            metadata,
            verification,
            options=monolith_override("_ArtifactBaselineProofOptions", _ArtifactBaselineProofOptions)(
                dataset_ref=dataset_ref,
                metadata=metadata,
                verification=verification,
                use_admission_seals=use_admission_seals,
            ),
        ),
        monolith_override("_artifact_subset_candidate_eligibility_sql", _artifact_subset_candidate_eligibility_sql)(
            dataset_ref,
            source_ref,
            metadata,
            verification,
            proof,
            content_proof_admitted,
            use_admission_seals,
        ),
    )


def _artifact_campaign_is_active_sql(metadata: str) -> str:
    """Permanently exclude the retired reviewed partition generation."""

    return (
        f"{metadata} ->> '{monolith_attr('TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY')}' "
        f"IS DISTINCT FROM '{monolith_attr('LEGACY_REVIEWED_PARTITION_CAMPAIGN_ID')}'"
    )


def _artifact_reviewed_legacy_contract_sql(
    dataset_ref: str,
    source_ref: str,
    metadata: str,
    matched_proof_sql: str,
    baseline_proof_sql: str,
    *,
    use_admission_seals: bool,
) -> str:
    source_contract_sql = monolith_override("_artifact_source_contract_sql", _artifact_source_contract_sql)(
        source_ref,
        metadata,
        monolith_attr("PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED"),
        require_reviewed_root_policy_absent=True,
    )
    ordinary_proof_sql = monolith_override("_artifact_ordinary_proof_sql", _artifact_ordinary_proof_sql)(metadata)
    matched_anchor_sql = monolith_override("_artifact_matched_anchor_sql", _artifact_matched_anchor_sql)(
        dataset_ref,
        metadata,
        use_admission_seals=use_admission_seals,
    )
    return f"""
                dataset.completion_proof_required_version IS NULL
                AND dataset.completion_proof_json IS NULL
                AND dataset.completion_proof_sha256 IS NULL
                AND NOT ({metadata} ? '{monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)}')
                AND {source_contract_sql}
                AND (
                    ({matched_proof_sql} AND {baseline_proof_sql})
                    OR ({ordinary_proof_sql} AND {matched_anchor_sql})
                )"""


def _artifact_reviewed_candidate_eligibility_sql(
    dataset_ref: str,
    source_ref: str,
    *,
    metadata: str = "dataset.publication_metadata_json::jsonb",
    content_proof_admitted: str | None = None,
    use_admission_seals: bool | None = None,
) -> str:
    """Return legacy and v3 twin-proof eligibility alternatives."""
    if use_admission_seals is None:
        use_admission_seals = content_proof_admitted is not None
    matched_proof_sql, baseline_proof_sql, subset_eligibility_sql = monolith_override(
        "_artifact_candidate_proof_sqls", _artifact_candidate_proof_sqls
    )(dataset_ref, source_ref, metadata, content_proof_admitted, use_admission_seals)
    campaign_active_sql = monolith_override("_artifact_campaign_is_active_sql", _artifact_campaign_is_active_sql)(
        metadata
    )
    metadata_gate_sql = monolith_override(
        "_artifact_candidate_metadata_gate_sql", _artifact_candidate_metadata_gate_sql
    )(metadata, content_proof_admitted)
    profile_absence_sql = monolith_override("_artifact_profile_absence_sql", _artifact_profile_absence_sql)(
        source_ref, metadata
    )
    legacy_contract_sql = _artifact_reviewed_legacy_contract_sql(
        dataset_ref,
        source_ref,
        metadata,
        matched_proof_sql,
        baseline_proof_sql,
        use_admission_seals=use_admission_seals,
    )
    return f"""
        {campaign_active_sql}
        AND {metadata_gate_sql}(
            (
                dataset.completion_proof_required_version IS NULL
                AND dataset.completion_proof_json IS NULL
                AND dataset.completion_proof_sha256 IS NULL
                AND {profile_absence_sql}
            )
            OR ({legacy_contract_sql}
            )
            OR (
                {subset_eligibility_sql}
            )
        )
    """


def _artifact_candidate_eligibility_metadata_columns() -> str:
    """Return the compact JSON record fields used by candidate admission."""
    metadata_key = monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY")
    return f"""
        requires_twin_root_verification jsonb,
        {monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")} text,
        {monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")} text,
        {monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")} text,
        {monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")} text,
        {metadata_key} jsonb,
        {monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)} jsonb,
        {monolith_override("ADMISSION_GENERIC_PROOF_SUMMARY_KEY", ADMISSION_GENERIC_PROOF_SUMMARY_KEY)} jsonb,
        source_ids jsonb,
        dataset_hash text,
        resource_count text,
        completion_proof_v1 jsonb,
        resource_diagnostics jsonb,
        {monolith_attr("SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_KEY")} jsonb,
        {monolith_attr("SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_SHA256_KEY")} text,
        {monolith_attr("SERVER_ISSUED_SUBSET_COVERAGE_KEY")} jsonb,
        {monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY")} jsonb,
        selected_resources jsonb,
        expected_resources jsonb
    """


def _artifact_optional_metadata_sql(
    metadata_key: str,
    *,
    materialize_null_record: bool = False,
) -> str:
    null_record_sql = (
        f"WHEN candidate.full_metadata_jsonb IS NULL THEN jsonb_build_object('{metadata_key}', NULL::jsonb)"
        if materialize_null_record
        else ""
    )
    return f"""
        CASE
            {null_record_sql}
            WHEN candidate.full_metadata_jsonb ? '{metadata_key}' THEN
                jsonb_build_object(
                    '{metadata_key}',
                    candidate.full_metadata_jsonb -> '{metadata_key}'
                )
            ELSE '{{}}'::jsonb
        END
    """


def _artifact_optional_metadata_fields_sql() -> str:
    return " || ".join(
        (
            monolith_override("_artifact_optional_metadata_sql", _artifact_optional_metadata_sql)(
                monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")
            ),
            monolith_override("_artifact_optional_metadata_sql", _artifact_optional_metadata_sql)(
                monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")
            ),
            monolith_override("_artifact_optional_metadata_sql", _artifact_optional_metadata_sql)(
                monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY"),
                materialize_null_record=True,
            ),
            monolith_override("_artifact_optional_metadata_sql", _artifact_optional_metadata_sql)(
                monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
            ),
            monolith_override("_artifact_optional_metadata_sql", _artifact_optional_metadata_sql)(
                monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY)
            ),
            monolith_override("_artifact_optional_metadata_sql", _artifact_optional_metadata_sql)(
                monolith_override(
                    "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY",
                    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
                )
            ),
            monolith_override("_artifact_optional_metadata_sql", _artifact_optional_metadata_sql)(
                monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY")
            ),
        )
    )


def _artifact_optional_content_proof_sql() -> str:
    """Restore legacy subset proof only when no receipt admitted it."""

    proof_key = monolith_override(
        "PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY
    )
    return f"""
        CASE
            WHEN candidate.metadata_admitted IS TRUE
             AND candidate.content_proof_admitted IS NOT TRUE
             AND candidate.completion_proof_required_version IS NOT NULL
             AND candidate.full_metadata_jsonb ? '{proof_key}'
            THEN jsonb_build_object(
                     '{proof_key}', candidate.full_metadata_jsonb -> '{proof_key}'
                 )
            ELSE '{{}}'::jsonb
        END
    """


def _artifact_candidate_eligibility_parts() -> tuple[str, str, str, str, str, str, str]:
    metadata_columns = monolith_override(
        "_artifact_candidate_eligibility_metadata_columns", _artifact_candidate_eligibility_metadata_columns
    )()
    optional_metadata_sql = monolith_override(
        "_artifact_optional_metadata_fields_sql", _artifact_optional_metadata_fields_sql
    )()
    optional_content_proof_sql = monolith_override(
        "_artifact_optional_content_proof_sql", _artifact_optional_content_proof_sql
    )()
    safe_metadata = monolith_override(
        "_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql
    )()
    content_proof_admitted = monolith_override(
        "_artifact_content_proof_admitted_marker_sql", _artifact_content_proof_admitted_marker_sql
    )(safe_metadata)
    metadata_admitted = monolith_override(
        "_artifact_candidate_metadata_admitted_sql", _artifact_candidate_metadata_admitted_sql
    )(safe_metadata)
    raw_completion_proof = monolith_override("_artifact_raw_completion_proof_sql", _artifact_raw_completion_proof_sql)(
        "dataset", "dataset.publication_metadata_summary_json"
    )
    return (
        metadata_columns,
        optional_metadata_sql,
        optional_content_proof_sql,
        safe_metadata,
        content_proof_admitted,
        metadata_admitted,
        raw_completion_proof,
    )


def _artifact_candidate_eligibility_ctes(dataset_ref: str) -> str:
    """Parse large candidate proofs once and retain only eligibility fields."""
    metadata_key = monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY")
    (
        metadata_columns,
        optional_metadata_sql,
        optional_content_proof_sql,
        safe_metadata,
        content_proof_admitted,
        metadata_admitted,
        raw_completion_proof,
    ) = _artifact_candidate_eligibility_parts()
    return f"""
        artifact_candidate_json AS MATERIALIZED (
        SELECT dataset.dataset_id,
               dataset.endpoint_id,
               dataset.acquisition_root_run_id,
               dataset.dataset_hash,
               dataset.resource_count,
               dataset.completion_proof_required_version,
               {raw_completion_proof} AS completion_proof_json,
               dataset.completion_proof_sha256,
               {safe_metadata} AS full_metadata_jsonb,
               {content_proof_admitted} AS content_proof_admitted,
               {metadata_admitted} AS metadata_admitted
          FROM {dataset_ref} AS dataset
         WHERE dataset.endpoint_id = ANY(CAST(:endpoint_ids AS varchar[]))
           AND dataset.is_current = false
           AND dataset.status = :validated_status
           AND dataset.superseded_at IS NULL
        ), artifact_candidate_metadata AS MATERIALIZED (
        SELECT candidate.dataset_id,
               candidate.endpoint_id,
               candidate.acquisition_root_run_id,
               candidate.dataset_hash,
               candidate.resource_count,
               candidate.completion_proof_required_version,
               candidate.completion_proof_json,
               candidate.completion_proof_sha256,
               candidate.content_proof_admitted,
               (
                   to_jsonb(metadata_fields)
                       - '{monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")}'
                       - '{monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")}'
                       - '{metadata_key}'
                       - '{monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)}'
                       - '{monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY)}'
               ) || {optional_metadata_sql}
                 || {optional_content_proof_sql} AS eligibility_metadata_jsonb
          FROM artifact_candidate_json AS candidate
          CROSS JOIN LATERAL jsonb_to_record(
               CASE
                   WHEN jsonb_typeof(candidate.full_metadata_jsonb) = 'object'
                   THEN candidate.full_metadata_jsonb
                   ELSE '{{}}'::jsonb
               END
          ) AS metadata_fields({metadata_columns})
        )
    """


def _artifact_bounded_publication_metadata_sql(metadata: str) -> str:
    """Project only top-level fields consumed after database admission."""

    return "\n               || ".join(
        f"""CASE
                   WHEN {metadata} ? '{metadata_key}' THEN
                       jsonb_build_object(
                           '{metadata_key}',
                           {metadata} -> '{metadata_key}'
                       )
                   ELSE '{{}}'::jsonb
               END"""
        for metadata_key in monolith_attr("_ARTIFACT_SELECTION_RECEIPT_METADATA_KEYS")
    )
