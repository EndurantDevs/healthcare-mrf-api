# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders and capability probes for provider-directory affiliation evidence."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from api.npi import npi_endpoint
from api.npi.directory_role_sql import (
    PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE,
    PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE,
    _current_typed_resource_ctes_sql,
    _dataset_plan_scalar_sql,
    _insurance_plan_active_sql,
    _provider_directory_plan_evidence_payload_sql,
    _provider_directory_plan_network_match_sql,
    _provider_directory_reference_resource_id_sql,
    _scoped_current_insurance_plan_ctes_sql,
)
from api.provider_directory_dataset_sql import (
    PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE,
    _provider_directory_current_resource_ctes_sql,
    current_resource_lookup_sql,
    named_source_data_sql,
)
from api.provider_directory_dataset_sql import (
    legacy_affiliation_candidates_sql as _legacy_affiliation_candidates_sql,
)
from api.provider_directory_dataset_sql import (
    provider_directory_network_resolution_sql as _provider_directory_network_resolution_sql,
)

_EMPTY_AFFILIATION_NETWORK_CTE_SQL = """
    affiliation_networks AS MATERIALIZED (
        SELECT role.dataset_id, role.source_id, role.role_id,
               role.dataset_network_plan_complete,
               NULL::varchar AS reference,
               NULL::varchar AS resource_id,
               'organization-affiliation-network-derived'::varchar AS plan_provenance,
               'provider_directory_organization_affiliation'::varchar AS evidence_provenance
          FROM roles AS role
         WHERE false
    )
"""


def _dataset_affiliation_network_sql(
    schema: str,
    has_dataset_affiliation_organization: bool,
) -> str:
    affiliation_network_id = _provider_directory_reference_resource_id_sql(
        "affiliation_network_ref.value",
        "Organization",
    )
    if not has_dataset_affiliation_organization:
        return """
    dataset_affiliation_networks AS MATERIALIZED (
        SELECT role_organization.dataset_id, role_organization.source_id,
               role_organization.role_id,
               role_organization.dataset_network_plan_complete,
               NULL::varchar AS reference,
               NULL::varchar AS resource_id,
               'organization-affiliation-network-derived'::varchar AS plan_provenance,
               'provider_directory_organization_affiliation'::varchar AS evidence_provenance
          FROM role_organizations AS role_organization
         WHERE false
    )
        """
    affiliation_lookup = current_resource_lookup_sql(
        "current_affiliations",
        "affiliation",
        "role_organization",
        "affiliation_locator.affiliation_resource_id",
    )
    return f"""
    dataset_affiliation_networks AS MATERIALIZED (
        SELECT DISTINCT role_organization.dataset_id,
               role_organization.source_id, role_organization.role_id,
               role_organization.dataset_network_plan_complete,
               affiliation_network_ref.value::varchar AS reference,
               {affiliation_network_id}::varchar AS resource_id,
               'organization-affiliation-network-derived'::varchar AS plan_provenance,
               'provider_directory_organization_affiliation'::varchar AS evidence_provenance
          FROM role_organizations AS role_organization
         CROSS JOIN LATERAL (
               SELECT * FROM {schema}.{PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE} AS affiliation_locator
                WHERE affiliation_locator.dataset_id = role_organization.dataset_id
                  AND affiliation_locator.participating_organization_resource_id =
                      role_organization.organization_resource_id
               OFFSET 0) AS affiliation_locator
          JOIN {affiliation_lookup} ON affiliation.active IS DISTINCT FROM false
         CROSS JOIN LATERAL jsonb_array_elements_text(
               COALESCE(affiliation.network_refs::jsonb, '[]'::jsonb)
         ) AS affiliation_network_ref(value)
         WHERE role_organization.dataset_affiliation_organization_complete
    )
    """


def _legacy_affiliation_network_sql(schema: str, has_affiliations: bool) -> str:
    if not has_affiliations:
        return """
    legacy_affiliation_networks AS MATERIALIZED (
        SELECT role_organization.dataset_id, role_organization.source_id,
               role_organization.role_id,
               role_organization.dataset_network_plan_complete,
               NULL::varchar AS reference,
               NULL::varchar AS resource_id,
               'organization-affiliation-network-derived'::varchar AS plan_provenance,
               'provider_directory_organization_affiliation'::varchar AS evidence_provenance
          FROM role_organizations AS role_organization
         WHERE false
    )
        """
    affiliation_network_id = _provider_directory_reference_resource_id_sql(
        "affiliation_network_ref.value",
        "Organization",
    )
    affiliation_lookup = current_resource_lookup_sql(
        "current_affiliations",
        "affiliation",
        "organization_candidate",
        "affiliation_locator.resource_id",
    )
    return f"""
    legacy_affiliation_networks AS MATERIALIZED (
        SELECT DISTINCT organization_candidate.dataset_id,
               organization_candidate.source_id, organization_candidate.role_id,
               organization_candidate.dataset_network_plan_complete,
               affiliation_network_ref.value::varchar AS reference,
               {affiliation_network_id}::varchar AS resource_id,
               'organization-affiliation-network-derived'::varchar AS plan_provenance,
               'provider_directory_organization_affiliation'::varchar AS evidence_provenance
          FROM affiliation_organization_candidates AS organization_candidate
          JOIN {schema}.provider_directory_organization_affiliation AS affiliation_locator
            ON affiliation_locator.source_id = organization_candidate.source_id
           AND affiliation_locator.participating_organization_ref = organization_candidate.reference
          JOIN {affiliation_lookup}
            ON affiliation.participating_organization_ref = organization_candidate.reference
           AND affiliation.active IS DISTINCT FROM false
         CROSS JOIN LATERAL jsonb_array_elements_text(
               COALESCE(affiliation.network_refs::jsonb, '[]'::jsonb)
         ) AS affiliation_network_ref(value)
    )
    """


def _provider_directory_affiliation_network_ctes_sql(
    schema: str,
    has_affiliations: bool,
    has_dataset_affiliation_organization: bool,
) -> str:
    """Build active affiliation networks from dataset relations or legacy locators."""
    if not has_affiliations and not has_dataset_affiliation_organization:
        return _EMPTY_AFFILIATION_NETWORK_CTE_SQL
    role_organization_id = _provider_directory_reference_resource_id_sql(
        "role.organization_ref",
        "Organization",
    )
    dataset_cte_sql = _dataset_affiliation_network_sql(
        schema,
        has_dataset_affiliation_organization,
    )
    legacy_candidates_sql = _legacy_affiliation_candidates_sql(
        has_affiliations,
        has_dataset_affiliation_organization,
    )
    legacy_network_sql = _legacy_affiliation_network_sql(
        schema,
        has_affiliations,
    )
    return f"""
    role_organizations AS MATERIALIZED (
        SELECT role.dataset_id, role.source_id, role.role_id,
               role.organization_ref,
               role.dataset_network_plan_complete,
               role.dataset_affiliation_organization_complete,
               role_organization.resource_id AS organization_resource_id
          FROM roles AS role
          JOIN {current_resource_lookup_sql("current_organizations", "role_organization", "role", role_organization_id)}
            ON role_organization.active IS DISTINCT FROM false
    ), {dataset_cte_sql}, {legacy_candidates_sql}, {legacy_network_sql},
    affiliation_networks AS MATERIALIZED (
        SELECT dataset_id, source_id, role_id, dataset_network_plan_complete,
               reference, resource_id,
               plan_provenance, evidence_provenance
          FROM dataset_affiliation_networks
        UNION
        SELECT dataset_id, source_id, role_id, dataset_network_plan_complete,
               reference, resource_id,
               plan_provenance, evidence_provenance
          FROM legacy_affiliation_networks
    )
    """


def _provider_directory_requested_affiliation_ctes_sql(schema: str) -> str:
    """Fence requested affiliations and their networks to current resources."""
    del schema
    network_id = _provider_directory_reference_resource_id_sql(
        "network_ref.value",
        "Organization",
    )
    return f"""
    requested_affiliations AS (
        SELECT source_id, affiliation_id
          FROM unnest(
               CAST(:source_ids AS varchar[]),
               CAST(:affiliation_ids AS varchar[])
          ) AS requested(source_id, affiliation_id)
    ), affiliations AS MATERIALIZED (
        SELECT affiliation.dataset_id, affiliation.source_id,
               affiliation.resource_id AS affiliation_id,
               affiliation.dataset_network_plan_complete,
               affiliation.network_refs::jsonb
          FROM requested_affiliations AS requested
         CROSS JOIN LATERAL (SELECT * FROM current_affiliations AS affiliation
               WHERE affiliation.source_id = requested.source_id
                 AND affiliation.resource_id = requested.affiliation_id OFFSET 0) AS affiliation
         WHERE affiliation.active IS DISTINCT FROM false
    ), affiliation_networks AS MATERIALIZED (
        SELECT DISTINCT affiliation.dataset_id, affiliation.source_id,
               affiliation.affiliation_id,
               affiliation.dataset_network_plan_complete,
               network_ref.value::varchar AS reference,
               {network_id}::varchar AS resource_id
          FROM affiliations AS affiliation
         CROSS JOIN LATERAL jsonb_array_elements_text(
               COALESCE(affiliation.network_refs, '[]'::jsonb)
         ) AS network_ref(value)
    ), valid_affiliation_networks AS MATERIALIZED (
        SELECT affiliation_network.*
          FROM affiliation_networks AS affiliation_network
          JOIN {current_resource_lookup_sql("current_organizations", "network_organization", "affiliation_network")}
            ON network_organization.active IS DISTINCT FROM false
         WHERE affiliation_network.resource_id IS NOT NULL
    )
    """


def _dataset_affiliation_plan_sql(
    schema: str,
    has_dataset_insurance_plan: bool,
    has_dataset_insurance_plan_scalars: bool,
) -> str:
    """Resolve affiliation plan edges through active immutable plan scalars."""
    insurance_plan_status = "insurance_plan.payload_json::jsonb ->> 'status'"
    insurance_plan_identifier = "insurance_plan.payload_json::jsonb ->> 'plan_identifier'"
    insurance_plan_active = f"COALESCE(NULLIF(LOWER(BTRIM({insurance_plan_status})), ''), 'active') = 'active'"
    resource_table = (
        PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE
        if has_dataset_insurance_plan
        else "provider_directory_dataset_resource"
    )
    resource_type_filter = "" if has_dataset_insurance_plan else "AND insurance_plan.resource_type = 'InsurancePlan'"
    selected_identifier, active_filter = _dataset_plan_scalar_sql(
        insurance_plan_identifier,
        insurance_plan_active,
        has_dataset_insurance_plan_scalars,
    )
    return f"""
    dataset_affiliation_plan_candidates AS MATERIALIZED (
        SELECT DISTINCT affiliation_network.dataset_id,
               affiliation_network.source_id,
               affiliation_network.affiliation_id,
               network_plan.insurance_plan_resource_id AS resource_id
          FROM valid_affiliation_networks AS affiliation_network
         CROSS JOIN LATERAL (
               SELECT * FROM {schema}.{PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE} AS network_plan
                WHERE network_plan.dataset_id = affiliation_network.dataset_id
                  AND network_plan.network_resource_id = affiliation_network.resource_id OFFSET 0) AS network_plan
         WHERE affiliation_network.dataset_network_plan_complete
    ), dataset_affiliation_plan_resource_keys AS MATERIALIZED (
        SELECT dataset_id, source_id, affiliation_id, array_agg(resource_id) AS resource_ids
          FROM dataset_affiliation_plan_candidates GROUP BY dataset_id, source_id, affiliation_id
    ), dataset_affiliation_plans AS MATERIALIZED (
        SELECT owner.source_id, owner.affiliation_id, insurance_plan.resource_id,
               NULLIF(BTRIM(insurance_plan.identifier), '')::varchar AS identifier,
               'organization-affiliation-network-derived'::varchar AS provenance
          FROM dataset_affiliation_plan_resource_keys AS owner
         CROSS JOIN LATERAL (
               SELECT insurance_plan.resource_id, {selected_identifier} AS identifier
                 FROM {schema}.{resource_table} AS insurance_plan
                WHERE insurance_plan.dataset_id = owner.dataset_id
                  AND insurance_plan.resource_id = ANY(owner.resource_ids) {resource_type_filter}
                  AND {active_filter} OFFSET 0) AS insurance_plan
    )
    """


def _legacy_affiliation_plan_sql(has_dataset_network_plan: bool) -> str:
    insurance_plan_active = _insurance_plan_active_sql("insurance_plan")
    network_match = _provider_directory_plan_network_match_sql(
        "plan_network_ref.value",
        "affiliation_network.resource_id",
        "affiliation_network.reference",
    )
    legacy_filter = "AND NOT affiliation_network.dataset_network_plan_complete" if has_dataset_network_plan else ""
    return f"""
    legacy_affiliation_plans AS MATERIALIZED (
        SELECT DISTINCT affiliation_network.source_id,
               affiliation_network.affiliation_id,
               insurance_plan.resource_id,
               NULLIF(BTRIM(insurance_plan.plan_identifier), '')::varchar AS identifier,
               'organization-affiliation-network-derived'::varchar AS provenance
          FROM valid_affiliation_networks AS affiliation_network
          JOIN legacy_affiliation_insurance_plans AS insurance_plan
            ON insurance_plan.dataset_id = affiliation_network.dataset_id
           AND insurance_plan.source_id = affiliation_network.source_id
           AND {insurance_plan_active}
         WHERE 1 = 1
           {legacy_filter}
           AND EXISTS (
               SELECT 1
                 FROM jsonb_array_elements_text(
                      COALESCE(insurance_plan.network_refs::jsonb, '[]'::jsonb)
                 ) AS plan_network_ref(value)
                WHERE {network_match}
         )
    )
    """


def _affiliation_plan_resolution_cte_sql(
    schema: str,
    has_dataset_network_plan: bool,
    has_dataset_insurance_plan: bool,
    has_dataset_insurance_plan_scalars: bool,
) -> str:
    """Resolve affiliation plans from dataset edges with a legacy fallback."""
    scoped_plan_ctes_sql = _scoped_current_insurance_plan_ctes_sql(
        "affiliations",
        "legacy_affiliation_insurance_plans",
        "WHERE NOT dataset_network_plan_complete" if has_dataset_network_plan else "",
    )
    dataset_plan_cte_sql = (
        _dataset_affiliation_plan_sql(
            schema,
            has_dataset_insurance_plan,
            has_dataset_insurance_plan_scalars,
        )
        if has_dataset_network_plan
        else """
    dataset_affiliation_plans AS MATERIALIZED (
        SELECT affiliation_network.source_id,
               affiliation_network.affiliation_id,
               NULL::varchar AS resource_id, NULL::varchar AS identifier,
               NULL::varchar AS provenance
          FROM valid_affiliation_networks AS affiliation_network
         WHERE false
    )
        """
    )
    legacy_plan_cte_sql = _legacy_affiliation_plan_sql(has_dataset_network_plan)
    return f"""
    {scoped_plan_ctes_sql}, {dataset_plan_cte_sql}, {legacy_plan_cte_sql},
    affiliation_plans AS MATERIALIZED (
        SELECT source_id, affiliation_id, resource_id, identifier, provenance
          FROM dataset_affiliation_plans
        UNION ALL
        SELECT source_id, affiliation_id, resource_id, identifier, provenance
          FROM legacy_affiliation_plans
    )
    """


def _affiliation_plan_cap_ctes_sql() -> str:
    """Cap affiliation plans and retain completeness metadata."""
    max_plans = npi_endpoint().MAX_PROVIDER_DIRECTORY_PLANS_PER_ROLE
    return f"""
    ranked_plans AS MATERIALIZED (
        SELECT affiliation_plan.*,
               ROW_NUMBER() OVER (
                   PARTITION BY source_id, affiliation_id
                   ORDER BY resource_id, identifier NULLS LAST
               ) AS plan_rank
          FROM affiliation_plans AS affiliation_plan
    ), returned_plans AS MATERIALIZED (
        SELECT source_id, affiliation_id, resource_id, identifier, provenance
          FROM ranked_plans
         WHERE plan_rank <= {max_plans}
    ), affiliation_plan_metadata AS MATERIALIZED (
        SELECT affiliation.source_id, affiliation.affiliation_id,
               LEAST(COUNT(affiliation_plan.resource_id), {max_plans})::bigint
                   AS plan_returned,
               COUNT(affiliation_plan.resource_id)::bigint AS plan_total,
               COUNT(affiliation_plan.resource_id) > {max_plans}
                   AS plan_truncated,
               TRUE::boolean AS catalog_complete
          FROM affiliations AS affiliation
          LEFT JOIN affiliation_plans AS affiliation_plan
            ON affiliation_plan.source_id = affiliation.source_id
           AND affiliation_plan.affiliation_id = affiliation.affiliation_id
      GROUP BY affiliation.source_id, affiliation.affiliation_id
    )
    """


def _provider_directory_affiliation_evidence_union_sql(
    schema: str,
    has_catalog: bool,
) -> str:
    """Project affiliation, plan, and current network evidence rows."""
    network_joins, network_name, _network_provenance = _provider_directory_network_resolution_sql(schema, has_catalog)
    return f"""
        SELECT affiliation.source_id, affiliation.affiliation_id,
               'affiliation'::varchar AS evidence_type,
               affiliation.affiliation_id::varchar AS resource_id,
               NULL::varchar AS identifier, NULL::varchar AS name,
               NULL::varchar AS reference,
               'provider_directory_organization_affiliation'::varchar AS provenance,
               plan_metadata.plan_returned, plan_metadata.plan_total,
               plan_metadata.plan_truncated, plan_metadata.catalog_complete
          FROM affiliations AS affiliation
          JOIN affiliation_plan_metadata AS plan_metadata
            ON plan_metadata.source_id = affiliation.source_id
           AND plan_metadata.affiliation_id = affiliation.affiliation_id
        UNION ALL
        SELECT returned_plan.source_id, returned_plan.affiliation_id,
               'insurance_plan'::varchar AS evidence_type,
               returned_plan.resource_id, returned_plan.identifier,
               NULL::varchar AS name, NULL::varchar AS reference,
               returned_plan.provenance,
               NULL::bigint, NULL::bigint, NULL::boolean, NULL::boolean
          FROM returned_plans AS returned_plan
        UNION ALL
        SELECT network.source_id, network.affiliation_id,
               'network'::varchar AS evidence_type,
               network.resource_id, NULL::varchar AS identifier,
               NULLIF(BTRIM({network_name}), '')::varchar AS name,
               network.reference,
               'provider_directory_organization_affiliation'::varchar AS provenance,
               NULL::bigint, NULL::bigint, NULL::boolean, NULL::boolean
          FROM valid_affiliation_networks AS network
          {network_joins}
         WHERE network.resource_id IS NOT NULL
           AND NULLIF(BTRIM({network_name}), '') IS NOT NULL
    """


def _provider_directory_affiliation_evidence_sql(
    schema: str,
    has_catalog: bool,
    has_dataset_network_plan: bool = False,
    has_dataset_insurance_plan: bool = False,
    has_dataset_insurance_plan_scalars: bool = False,
    has_dataset_readiness_indexes: bool = False,
    editions: Sequence[Any] = (),
) -> str:
    """Resolve exact affiliation network and plan evidence from current resources."""
    current_resource_ctes_sql = _provider_directory_current_resource_ctes_sql(
        schema,
        has_dataset_insurance_plan,
        has_dataset_readiness_indexes,
    )
    affiliation_ctes_sql = _provider_directory_requested_affiliation_ctes_sql(schema)
    plan_resolution_cte_sql = _affiliation_plan_resolution_cte_sql(
        schema,
        has_dataset_network_plan,
        has_dataset_insurance_plan,
        has_dataset_insurance_plan_scalars,
    )
    plan_cap_ctes_sql = _affiliation_plan_cap_ctes_sql()
    evidence_union_sql = _provider_directory_affiliation_evidence_union_sql(
        schema,
        has_catalog,
    )
    current_typed_resource_ctes_sql = _current_typed_resource_ctes_sql()
    max_evidence_rows = npi_endpoint().MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_ROWS
    return named_source_data_sql(
        f"""
    WITH {current_resource_ctes_sql}, {current_typed_resource_ctes_sql},
         {affiliation_ctes_sql},
         {plan_resolution_cte_sql}, {plan_cap_ctes_sql}, evidence AS (
        {evidence_union_sql}
    ), evidence_count AS MATERIALIZED (
        SELECT COUNT(*)::bigint AS evidence_row_total
          FROM evidence
    )
    SELECT evidence.source_id, evidence.affiliation_id, evidence.evidence_type,
           evidence.resource_id, evidence.identifier, evidence.name, evidence.reference,
           evidence.provenance, evidence.plan_returned, evidence.plan_total,
           evidence.plan_truncated, evidence.catalog_complete,
           {_provider_directory_plan_evidence_payload_sql("plan")} AS plan_payload_json,
           evidence_count.evidence_row_total
      FROM evidence
 CROSS JOIN evidence_count
 LEFT JOIN (SELECT DISTINCT source_id, dataset_id FROM affiliations) AS plan_dataset
        ON evidence.evidence_type = 'insurance_plan' AND plan_dataset.source_id = evidence.source_id
 LEFT JOIN {current_resource_lookup_sql("current_plan_resources", "plan", "plan_dataset", "evidence.resource_id")}
        ON true
  ORDER BY CASE WHEN evidence.evidence_type = 'affiliation' THEN 0 ELSE 1 END,
           evidence.source_id, evidence.affiliation_id, evidence.evidence_type, evidence.resource_id
     LIMIT {max_evidence_rows};
    """,
        schema,
        editions,
        plan_scalars=has_dataset_insurance_plan_scalars,
        parse_payload=True,
    )
