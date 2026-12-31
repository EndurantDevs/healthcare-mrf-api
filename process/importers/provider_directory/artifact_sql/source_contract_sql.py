# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for subset source identity, policy, and reviewed source contracts."""

from __future__ import annotations

from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD,
    CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD,
    CURRENT_VERSION_CENSUS_START_URLS_FIELD,
    CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD,
    SERVER_ISSUED_SUBSET_CANONICALIZATION_VERSION,
    SERVER_ISSUED_SUBSET_RESOURCE_TYPES,
    SERVER_ISSUED_SUBSET_SEMANTICS,
    SERVER_ISSUED_SUBSET_SMILE_CONTINUATION_STRATEGY,
    SERVER_ISSUED_SUBSET_TRAVERSAL_VERSION,
)
from process.provider_directory_fhir_root_policy import REVIEWED_ROOT_POLICY_METADATA_KEY, ReviewedRootPolicy
from process.provider_directory_fhir_subset_completion import SERVER_ISSUED_SUBSET_REQUIRED_VERSION

__all__ = (
    "_artifact_ordinary_proof_sql",
    "_artifact_reviewed_root_policy_sql",
    "_artifact_source_contract_body_sql",
    "_artifact_source_contract_sql",
    "_artifact_source_id_list_sql",
    "_artifact_source_policy_sql",
    "_artifact_subset_source_fixed_sql",
    "_artifact_subset_source_identity_sql",
    "_artifact_subset_source_resources_sql",
    "_artifact_subset_source_urls_sql",
)


def _artifact_subset_source_fixed_sql(
    source_metadata: str,
    completion_proof: str,
) -> str:
    """Bind one allowlisted reviewed-subset profile to its durable proof."""

    return f"""
        {source_metadata} -> 'provider_directory_manual_only'
            = 'true'::jsonb
        AND {source_metadata} -> '{monolith_override("CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD", CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD)}'
            = '{monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)}'::jsonb
        AND {source_metadata} ->> '{monolith_override("CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD", CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD)}'
            = '{monolith_override("SERVER_ISSUED_SUBSET_SEMANTICS", SERVER_ISSUED_SUBSET_SEMANTICS)}'
        AND {source_metadata} ->> '{monolith_override("CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD", CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD)}'
            = {completion_proof} ->> 'strategy_version'
        AND {source_metadata} ->> '{monolith_override("CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD", CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD)}'
            = '{monolith_override("SERVER_ISSUED_SUBSET_TRAVERSAL_VERSION", SERVER_ISSUED_SUBSET_TRAVERSAL_VERSION)}'
        AND {source_metadata} ->> '{monolith_override("CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD", CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD)}'
            = '{monolith_override("SERVER_ISSUED_SUBSET_CANONICALIZATION_VERSION", SERVER_ISSUED_SUBSET_CANONICALIZATION_VERSION)}'
        AND {source_metadata} -> '{monolith_override("CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD", CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD)}'
            = {completion_proof} -> 'completion_scopes'
        AND {source_metadata} ->> '{monolith_override("CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD", CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD)}'
            = '{monolith_override("SERVER_ISSUED_SUBSET_SMILE_CONTINUATION_STRATEGY", SERVER_ISSUED_SUBSET_SMILE_CONTINUATION_STRATEGY)}'
        AND {source_metadata} -> '{monolith_override("CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD", CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD)}'
            = {completion_proof} -> 'page_count'
        AND {source_metadata} ->> '{monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY")}'
            = {completion_proof} ->> 'campaign_id'
    """


def _artifact_subset_source_resources_sql(
    source_metadata: str,
    allowed_resources_sql: str,
) -> str:
    """Return exact reviewed resource-set predicates."""

    return f"""
        AND jsonb_typeof(
                {source_metadata}
                    -> 'provider_directory_server_issued_subset_resources'
            ) = 'array'
        AND jsonb_array_length(
                {source_metadata}
                    -> 'provider_directory_server_issued_subset_resources'
            ) = 7
        AND NOT EXISTS (
            SELECT 1
              FROM jsonb_array_elements_text(
                       {source_metadata}
                         -> 'provider_directory_server_issued_subset_resources'
                   ) AS subset_resource(resource_type)
             WHERE subset_resource.resource_type
                   <> ALL(ARRAY[{allowed_resources_sql}]::text[])
        )
        AND (
            SELECT count(DISTINCT subset_resource.resource_type)
              FROM jsonb_array_elements_text(
                       {source_metadata}
                         -> 'provider_directory_server_issued_subset_resources'
                   ) AS subset_resource(resource_type)
        ) = 7
    """


def _artifact_subset_source_urls_sql(
    source_metadata: str,
    allowed_resources_sql: str,
) -> str:
    """Return exact reviewed start-URL key predicates."""

    return f"""
        AND jsonb_typeof(
                {source_metadata} -> '{monolith_override("CURRENT_VERSION_CENSUS_START_URLS_FIELD", CURRENT_VERSION_CENSUS_START_URLS_FIELD)}'
            ) = 'object'
        AND CASE
                WHEN jsonb_typeof(
                    {source_metadata}
                        -> '{monolith_override("CURRENT_VERSION_CENSUS_START_URLS_FIELD", CURRENT_VERSION_CENSUS_START_URLS_FIELD)}'
                ) = 'object'
                THEN (
                    SELECT count(*)
                      FROM jsonb_object_keys(
                          {source_metadata}
                              -> '{monolith_override("CURRENT_VERSION_CENSUS_START_URLS_FIELD", CURRENT_VERSION_CENSUS_START_URLS_FIELD)}'
                      )
                )
                ELSE 0
            END = 7
        AND {source_metadata} -> '{monolith_override("CURRENT_VERSION_CENSUS_START_URLS_FIELD", CURRENT_VERSION_CENSUS_START_URLS_FIELD)}'
            ?& ARRAY[{allowed_resources_sql}]::text[]
    """


def _artifact_subset_source_identity_sql(
    source_metadata: str,
    dataset_alias: str = "dataset",
    completion_proof: str | None = None,
) -> str:
    """Bind the reviewed source's fixed v3 identity to its parent proof."""

    allowed_resources_sql = ", ".join(
        f"'{resource_type}'"
        for resource_type in monolith_override(
            "SERVER_ISSUED_SUBSET_RESOURCE_TYPES", SERVER_ISSUED_SUBSET_RESOURCE_TYPES
        )
    )
    fragments = (
        monolith_override("_artifact_subset_source_fixed_sql", _artifact_subset_source_fixed_sql)(
            source_metadata,
            completion_proof or f"{dataset_alias}.completion_proof_json",
        ),
        monolith_override("_artifact_subset_source_resources_sql", _artifact_subset_source_resources_sql)(
            source_metadata, allowed_resources_sql
        ),
        monolith_override("_artifact_subset_source_urls_sql", _artifact_subset_source_urls_sql)(
            source_metadata, allowed_resources_sql
        ),
    )
    return "\n".join(fragment.rstrip() for fragment in fragments)


def _artifact_source_id_list_sql(
    source_ids: str,
    safe_source_ids: str,
) -> str:
    """Require a nonempty, duplicate-free source-id array."""

    return f"""
        jsonb_typeof({source_ids}) = 'array'
        AND jsonb_array_length({safe_source_ids}) > 0
        AND jsonb_array_length({safe_source_ids}) = (
            SELECT count(DISTINCT attached_source.source_id)
              FROM jsonb_array_elements_text({safe_source_ids})
                   AS attached_source(source_id)
        )
    """


def _artifact_source_policy_sql(
    source_metadata: str,
    metadata: str,
    reviewed_root_count: int | None,
    require_policy_absent: bool,
) -> str:
    if reviewed_root_count is not None and require_policy_absent:
        raise ValueError("provider_directory_artifact_root_policy_ambiguous")
    if reviewed_root_count is not None:
        return f"""
                   AND {source_metadata} -> '{monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)}'
                         = {metadata} -> '{monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)}'
        """
    if require_policy_absent:
        return f"""
                   AND NOT ({source_metadata}
                         ? '{monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)}')
        """
    return ""


def _artifact_source_contract_body_sql(
    source_ref: str,
    metadata: str,
    required_status: str,
    safe_source_ids: str,
    source_id_list_sql: str,
    reviewed_root_policy_sql: str,
    subset_source_identity_sql: str,
) -> str:
    return f"""
        {source_id_list_sql}
        AND NOT EXISTS (
            SELECT 1
              FROM jsonb_array_elements_text({safe_source_ids})
                   AS attached_source(source_id)
             WHERE NOT EXISTS (
                SELECT 1
                  FROM {source_ref} AS current_source
                 WHERE current_source.source_id = attached_source.source_id
                   AND current_source.metadata_json::jsonb
                         ->> 'provider_directory_candidate_status'
                         = '{required_status}'
                   AND current_source.metadata_json::jsonb
                         ->> '{monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY")}'
                         = {metadata}
                             ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
                   AND current_source.metadata_json::jsonb
                         ->> '{monolith_attr("PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY")}'
                         = dataset.endpoint_id
                   {reviewed_root_policy_sql}
                   AND {subset_source_identity_sql}
             )
        )
        AND NOT EXISTS (
            SELECT 1
             FROM {source_ref} AS current_source
             WHERE (
                    current_source.endpoint_id = dataset.endpoint_id
                    OR current_source.metadata_json::jsonb
                         ->> '{monolith_attr("PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY")}'
                         = dataset.endpoint_id
               )
               AND NOT {safe_source_ids}
                       @> jsonb_build_array(current_source.source_id)
        )
    """


def _artifact_source_contract_sql(
    source_ref: str,
    metadata: str,
    required_status: str,
    *,
    require_subset_identity: bool = False,
    reviewed_root_count: int | None = None,
    require_reviewed_root_policy_absent: bool = False,
    subset_completion_proof: str | None = None,
) -> str:
    """Require every attached source to retain its reviewed status and scope."""

    source_ids = f"COALESCE({metadata} -> 'source_ids', 'null'::jsonb)"
    safe_source_ids = f"CASE WHEN jsonb_typeof({source_ids}) = 'array' THEN {source_ids} ELSE '[]'::jsonb END"
    subset_source_identity_sql = (
        monolith_override("_artifact_subset_source_identity_sql", _artifact_subset_source_identity_sql)(
            "current_source.metadata_json::jsonb",
            completion_proof=subset_completion_proof,
        )
        if require_subset_identity
        else "true"
    )
    source_metadata = "current_source.metadata_json::jsonb"
    reviewed_root_policy_sql = monolith_override("_artifact_source_policy_sql", _artifact_source_policy_sql)(
        source_metadata,
        metadata,
        reviewed_root_count,
        require_reviewed_root_policy_absent,
    )
    source_id_list_sql = monolith_override("_artifact_source_id_list_sql", _artifact_source_id_list_sql)(
        source_ids, safe_source_ids
    )
    return monolith_override("_artifact_source_contract_body_sql", _artifact_source_contract_body_sql)(
        source_ref,
        metadata,
        required_status,
        safe_source_ids,
        source_id_list_sql,
        reviewed_root_policy_sql,
        subset_source_identity_sql,
    )


def _artifact_reviewed_root_policy_sql(
    metadata: str,
    required_root_count: int,
) -> str:
    """Bind a dataset to one exact closed reviewed-root policy."""

    policy = monolith_override("ReviewedRootPolicy", ReviewedRootPolicy)(required_root_count)
    policy_version = str(policy.document()["policy_version"]).replace("'", "''")
    return (
        f"{metadata} -> '{monolith_override('REVIEWED_ROOT_POLICY_METADATA_KEY', REVIEWED_ROOT_POLICY_METADATA_KEY)}' "
        "= pg_catalog.jsonb_build_object("
        f"'policy_version', '{policy_version}', "
        f"'required_root_count', {policy.required_root_count})"
    )


def _artifact_ordinary_proof_sql(metadata: str) -> str:
    completion_proof = f"{metadata} -> 'completion_proof_v1'"
    return f"""
        COALESCE(
            {metadata} ->> 'requires_twin_root_verification', 'false'
        ) = 'false'
        AND NULLIF(
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}', ''
        ) IS NOT NULL
        AND NULLIF(
            {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}', ''
        ) IS NOT NULL
        AND {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")}' IS NULL
        AND {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")}'
            IS NULL
        AND {metadata} ->> 'dataset_hash' = dataset.dataset_hash
        AND {metadata} ->> 'resource_count' = dataset.resource_count::text
        AND {completion_proof} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
            = {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")}'
        AND {completion_proof} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
            = {metadata} ->> '{monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")}'
    """
