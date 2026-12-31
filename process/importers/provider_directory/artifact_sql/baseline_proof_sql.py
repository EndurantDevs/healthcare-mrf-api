# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for artifact anchor and baseline proof contracts."""

from __future__ import annotations

from process.importers.provider_directory.artifact_sql.content_proof_sql import (
    _artifact_admission_seal_valid_sql,
    _artifact_candidate_metadata_admitted_sql,
    _artifact_safe_publication_metadata_sql,
)
from process.importers.provider_directory.artifact_sql.source_contract_sql import _artifact_reviewed_root_policy_sql
from process.importers.provider_directory.artifact_sql.subset_proof_sql import (
    _artifact_matched_proof_sql,
    _artifact_normalized_resource_hash_contract_sql,
    _artifact_proof_hash_identity_sql,
    _artifact_subset_parent_proof_sql,
    _artifact_twin_proof_equality_sql,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import (
    ENDPOINT_DATASET_PUBLISHED,
    _ArtifactBaselineProofFragments,
    _ArtifactBaselineProofOptions,
)
from process.provider_directory_fhir_root_policy import REVIEWED_ROOT_POLICY_METADATA_KEY
from process.provider_directory_fhir_subset_completion import SERVER_ISSUED_SUBSET_REQUIRED_VERSION
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY

__all__ = (
    "_artifact_anchor_baseline_proof_sql",
    "_artifact_anchor_metadata",
    "_artifact_baseline_contract_sql",
    "_artifact_baseline_exists_sql",
    "_artifact_baseline_hash_identity_sql",
    "_artifact_baseline_metadata",
    "_artifact_baseline_policy_guard_sql",
    "_artifact_baseline_policy_sql",
    "_artifact_baseline_proof_fragments",
    "_artifact_baseline_proof_sql",
    "_artifact_completion_marker_sql",
    "_artifact_matched_anchor_sql",
)


def _artifact_anchor_metadata(
    use_admission_seals: bool,
) -> tuple[str, str, str]:
    """Return the matching metadata expression and admission-seal guard."""

    anchor_metadata_join = ""
    anchor_metadata = "matched_anchor.publication_metadata_summary_json"
    if not use_admission_seals:
        anchor_metadata_join = f"""
              CROSS JOIN LATERAL (
                   SELECT {monolith_override("_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql)("matched_anchor")}
                              AS full_metadata_jsonb
              ) AS matched_anchor_publication
        """
        anchor_metadata = "matched_anchor_publication.full_metadata_jsonb"
    anchor_seal = (
        f"AND ({monolith_override('_artifact_admission_seal_valid_sql', _artifact_admission_seal_valid_sql)('matched_anchor')})"
        if use_admission_seals
        else (
            "AND ("
            + monolith_override("_artifact_candidate_metadata_admitted_sql", _artifact_candidate_metadata_admitted_sql)(
                anchor_metadata,
                "matched_anchor",
            )
            + ")"
        )
    )
    return anchor_metadata_join, anchor_metadata, anchor_seal


def _artifact_anchor_baseline_proof_sql(
    dataset_ref: str,
    anchor_metadata: str,
    anchor_verification: str,
    use_admission_seals: bool,
) -> str:
    """Build the exact baseline predicate for one matching anchor."""

    return monolith_override("_artifact_baseline_proof_sql", _artifact_baseline_proof_sql)(
        dataset_ref,
        anchor_metadata,
        anchor_verification,
        options=monolith_override("_ArtifactBaselineProofOptions", _ArtifactBaselineProofOptions)(
            dataset_ref=dataset_ref,
            metadata=anchor_metadata,
            verification=anchor_verification,
            candidate_alias="matched_anchor",
            baseline_alias="anchor_baseline",
            use_admission_seals=use_admission_seals,
        ),
    )


def _artifact_matched_anchor_sql(
    dataset_ref: str,
    metadata: str,
    *,
    use_admission_seals: bool = False,
) -> str:
    """Require one matching admitted candidate and its exact baseline."""

    anchor_metadata_join, anchor_metadata, anchor_seal = monolith_override(
        "_artifact_anchor_metadata", _artifact_anchor_metadata
    )(use_admission_seals)
    anchor_verification = f"{anchor_metadata} -> '{monolith_attr('TWIN_ROOT_VERIFICATION_METADATA_KEY')}'"
    anchor_proof = f"{anchor_verification} -> 'proof'"
    matched_proof_sql = monolith_override("_artifact_matched_proof_sql", _artifact_matched_proof_sql)(
        anchor_metadata,
        anchor_verification,
        anchor_proof,
        "matched_anchor",
    )
    baseline_proof_sql = monolith_override("_artifact_anchor_baseline_proof_sql", _artifact_anchor_baseline_proof_sql)(
        dataset_ref,
        anchor_metadata,
        anchor_verification,
        use_admission_seals,
    )
    return f"""
        EXISTS (
            SELECT 1
              FROM {dataset_ref} AS matched_anchor
              {anchor_metadata_join}
             WHERE matched_anchor.dataset_id <> dataset.dataset_id
               AND matched_anchor.endpoint_id = dataset.endpoint_id
               AND matched_anchor.status IN (
                    '{monolith_attr("ENDPOINT_DATASET_VALIDATED")}',
                    '{monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)}',
                    '{monolith_attr("ENDPOINT_DATASET_SUPERSEDED")}'
               )
               {anchor_seal}
               AND COALESCE(
                    {anchor_metadata} ->> 'requires_twin_root_verification',
                    'false'
               ) = 'true'
               AND {anchor_metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
                    = {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
               AND {anchor_metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
                    = {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
               AND {anchor_metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")}'
                    = '{monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE")}'
               AND {anchor_metadata} -> 'source_ids'
                    = {metadata} -> 'source_ids'
               AND {matched_proof_sql}
               AND {baseline_proof_sql}
        )
    """


def _artifact_completion_marker_sql(
    candidate_alias: str,
    baseline_alias: str,
    completion_proof_required_version: int | None,
) -> str:
    """Return legacy-null or v3-required completion marker predicates."""

    if completion_proof_required_version == monolith_override(
        "SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION
    ):
        return f"""
               AND {candidate_alias}.completion_proof_required_version =
                   {monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)}
               AND {baseline_alias}.completion_proof_required_version =
                   {monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)}
        """
    return f"""
               AND {candidate_alias}.completion_proof_required_version IS NULL
               AND {candidate_alias}.completion_proof_json IS NULL
               AND {candidate_alias}.completion_proof_sha256 IS NULL
               AND {baseline_alias}.completion_proof_required_version IS NULL
               AND {baseline_alias}.completion_proof_json IS NULL
               AND {baseline_alias}.completion_proof_sha256 IS NULL
    """


def _artifact_baseline_policy_sql(
    baseline_metadata: str,
    reviewed_root_count: int | None,
    require_policy_absent: bool,
) -> str:
    if reviewed_root_count is not None and require_policy_absent:
        raise ValueError("provider_directory_artifact_root_policy_ambiguous")
    if reviewed_root_count is not None:
        return monolith_override("_artifact_reviewed_root_policy_sql", _artifact_reviewed_root_policy_sql)(
            baseline_metadata,
            reviewed_root_count,
        )
    if require_policy_absent:
        return f"NOT ({baseline_metadata} ? '{monolith_override('REVIEWED_ROOT_POLICY_METADATA_KEY', REVIEWED_ROOT_POLICY_METADATA_KEY)}')"
    return "true"


def _artifact_baseline_exists_sql(
    fragments: _ArtifactBaselineProofFragments,
) -> str:
    return f"""
        EXISTS (
            SELECT 1
              FROM {fragments.dataset_ref} AS {fragments.baseline_alias}
              {fragments.baseline_metadata_join}
             WHERE {fragments.baseline_alias}.dataset_id =
                   {fragments.metadata}
                     ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")}'
               AND {fragments.baseline_alias}.endpoint_id =
                   {fragments.candidate_alias}.endpoint_id
               AND {fragments.baseline_alias}.is_current = false
               AND {fragments.baseline_alias}.status =
                   '{monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE")}'
               {fragments.completion_marker_sql}
               AND {fragments.baseline_policy_sql}
               AND {fragments.baseline_contract_sql}
               AND {fragments.hash_identity_sql}
               AND {fragments.baseline_metadata}
                     ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
                     = {fragments.metadata}
                         ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
               AND {fragments.baseline_metadata}
                     ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
                     = {fragments.metadata}
                         ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
               AND {fragments.verification}
                     ->> 'baseline_acquisition_root_run_id'
                     = {fragments.baseline_alias}.acquisition_root_run_id
               AND {fragments.exact_proof_sql}
        )
    """


def _artifact_baseline_hash_identity_sql(
    metadata: str,
    baseline_metadata: str,
) -> str:
    """Require the baseline and candidate to share one hash identity."""

    candidate_hash_contract = monolith_override(
        "_artifact_normalized_resource_hash_contract_sql", _artifact_normalized_resource_hash_contract_sql
    )(metadata)
    baseline_hash_contract = monolith_override(
        "_artifact_normalized_resource_hash_contract_sql", _artifact_normalized_resource_hash_contract_sql
    )(baseline_metadata)
    return f"""
        ({baseline_hash_contract}) = ({candidate_hash_contract})
        AND ({baseline_metadata}
             -> '{monolith_override("PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY", PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY)}')
            IS NOT DISTINCT FROM
            ({metadata}
             -> '{monolith_override("PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY", PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY)}')
        AND ({baseline_metadata}
             -> '{monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY")}')
            IS NOT DISTINCT FROM
            ({metadata} -> '{monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY")}')
    """


def _artifact_baseline_metadata(
    options: _ArtifactBaselineProofOptions,
) -> tuple[str, str, str]:
    """Return baseline metadata, its optional join, and the seal guard."""

    baseline_metadata_join = ""
    baseline_metadata = f"{options.baseline_alias}.publication_metadata_summary_json"
    if not options.use_admission_seals:
        baseline_metadata_join = f"""
              CROSS JOIN LATERAL (
                   SELECT {monolith_override("_artifact_safe_publication_metadata_sql", _artifact_safe_publication_metadata_sql)(options.baseline_alias)}
                              AS full_metadata_jsonb
              ) AS {options.baseline_alias}_publication
        """
        baseline_metadata = f"{options.baseline_alias}_publication.full_metadata_jsonb"
    baseline_seal = (
        f"({monolith_override('_artifact_admission_seal_valid_sql', _artifact_admission_seal_valid_sql)(options.baseline_alias)})"
        if options.use_admission_seals
        else monolith_override("_artifact_candidate_metadata_admitted_sql", _artifact_candidate_metadata_admitted_sql)(
            baseline_metadata,
            options.baseline_alias,
        )
    )
    return baseline_metadata, baseline_metadata_join, baseline_seal


def _artifact_baseline_policy_guard_sql(
    options: _ArtifactBaselineProofOptions,
    baseline_metadata: str,
    baseline_seal: str,
) -> str:
    """Combine baseline policy with the admission seal when required."""

    baseline_policy = monolith_override("_artifact_baseline_policy_sql", _artifact_baseline_policy_sql)(
        baseline_metadata,
        options.reviewed_root_count,
        options.require_reviewed_root_policy_absent,
    )
    return f"({baseline_seal}) AND ({baseline_policy})"


def _artifact_baseline_proof_fragments(
    options: _ArtifactBaselineProofOptions,
) -> _ArtifactBaselineProofFragments:
    """Build the independently testable baseline-proof SQL fragments."""

    baseline_metadata, baseline_metadata_join, baseline_seal = monolith_override(
        "_artifact_baseline_metadata", _artifact_baseline_metadata
    )(options)
    baseline_verification = f"{baseline_metadata} -> '{monolith_attr('TWIN_ROOT_VERIFICATION_METADATA_KEY')}'"
    candidate_proof = f"{options.verification} -> 'proof'"
    baseline_proof = f"{baseline_verification} -> 'proof'"
    return monolith_override("_ArtifactBaselineProofFragments", _ArtifactBaselineProofFragments)(
        dataset_ref=options.dataset_ref,
        metadata=options.metadata,
        verification=options.verification,
        candidate_alias=options.candidate_alias,
        baseline_alias=options.baseline_alias,
        baseline_metadata=baseline_metadata,
        baseline_metadata_join=baseline_metadata_join,
        completion_marker_sql=monolith_override("_artifact_completion_marker_sql", _artifact_completion_marker_sql)(
            options.candidate_alias,
            options.baseline_alias,
            options.completion_proof_required_version,
        ),
        baseline_policy_sql=monolith_override(
            "_artifact_baseline_policy_guard_sql", _artifact_baseline_policy_guard_sql
        )(
            options,
            baseline_metadata,
            baseline_seal,
        ),
        baseline_contract_sql=monolith_override("_artifact_baseline_contract_sql", _artifact_baseline_contract_sql)(
            options.baseline_alias,
            baseline_metadata,
            baseline_verification,
            baseline_proof,
            completion_proof_required_version=(options.completion_proof_required_version),
        ),
        hash_identity_sql=monolith_override(
            "_artifact_baseline_hash_identity_sql", _artifact_baseline_hash_identity_sql
        )(
            options.metadata,
            baseline_metadata,
        ),
        exact_proof_sql=monolith_override("_artifact_twin_proof_equality_sql", _artifact_twin_proof_equality_sql)(
            candidate_proof,
            baseline_proof,
            include_subset_completion=(
                options.completion_proof_required_version
                == monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
            ),
        ),
    )


def _artifact_baseline_proof_sql(
    dataset_ref: str,
    metadata: str,
    verification: str,
    *,
    options: _ArtifactBaselineProofOptions | None = None,
) -> str:
    """Require an immutable baseline whose full proof matches the candidate."""
    proof_options = options or monolith_override("_ArtifactBaselineProofOptions", _ArtifactBaselineProofOptions)(
        dataset_ref=dataset_ref,
        metadata=metadata,
        verification=verification,
    )
    return monolith_override("_artifact_baseline_exists_sql", _artifact_baseline_exists_sql)(
        monolith_override("_artifact_baseline_proof_fragments", _artifact_baseline_proof_fragments)(proof_options)
    )


def _artifact_baseline_contract_sql(
    baseline_alias: str,
    baseline_metadata: str,
    baseline_verification: str,
    baseline_proof: str,
    *,
    completion_proof_required_version: int | None = None,
) -> str:
    """Bind baseline proof fields to the immutable baseline dataset row."""
    subset_parent_proof_sql = (
        monolith_override("_artifact_subset_parent_proof_sql", _artifact_subset_parent_proof_sql)(
            baseline_alias,
            baseline_metadata,
            baseline_proof,
        )
        if completion_proof_required_version
        == monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
        else "true"
    )
    return f"""
        {baseline_metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")}'
            = '{monolith_attr("TWIN_ROOT_BASELINE_CANDIDATE_ROLE")}'
        AND {baseline_verification} ->> 'role' = 'baseline'
        AND {baseline_verification} ->> 'admission_role'
            = '{monolith_attr("TWIN_ROOT_BASELINE_CANDIDATE_ROLE")}'
        AND {baseline_verification} ->> 'result' = 'baseline_recorded'
        AND {baseline_proof} ->> 'endpoint_id' = {baseline_alias}.endpoint_id
        AND {baseline_proof} ->> 'acquisition_root_run_id'
            = {baseline_alias}.acquisition_root_run_id
        AND {baseline_proof} -> 'source_ids'
            = {baseline_metadata} -> 'source_ids'
        AND {baseline_proof} -> 'selected_resources'
            = {baseline_metadata} -> 'selected_resources'
        AND {baseline_proof} -> 'expected_resources'
            = {baseline_metadata} -> 'expected_resources'
        AND {baseline_proof} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
            = {baseline_metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
        AND {baseline_proof} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
            = {baseline_metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
        AND {baseline_proof} ->> 'dataset_hash' = {baseline_alias}.dataset_hash
        AND {baseline_proof} ->> 'resource_count'
            = {baseline_alias}.resource_count::text
        AND {
        monolith_override("_artifact_proof_hash_identity_sql", _artifact_proof_hash_identity_sql)(
            baseline_metadata,
            baseline_proof,
        )
    }
        AND {subset_parent_proof_sql}
    """
