# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for provider-directory practitioner-role and plan evidence queries."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import JSON as SQLAlchemyJSON
from sqlalchemy.dialects import postgresql

from api.npi import npi_endpoint
from api.provider_directory_dataset_sql import (
    PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE,
    _provider_directory_current_resource_ctes_sql,
    current_resource_lookup_sql,
    named_source_data_sql,
)
from api.provider_directory_dataset_sql import (
    provider_directory_network_resolution_sql as _provider_directory_network_resolution_sql,
)
from db.models import (
    ProviderDirectoryEndpoint,
    ProviderDirectoryHealthcareService,
    ProviderDirectoryInsurancePlan,
    ProviderDirectoryOrganization,
    ProviderDirectoryOrganizationAffiliation,
    ProviderDirectoryPractitionerRole,
)
from db.provider_directory_readiness import READINESS_INDEXES
from process import provider_directory_profile as profile_artifact

MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_KEYS = 256
MAX_PROVIDER_DIRECTORY_PLANS_PER_ROLE = 100
MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_ROWS = 8192
MAX_PROVIDER_DIRECTORY_ROLE_REFERENCE_DETAILS = 32
MAX_PROVIDER_DIRECTORY_FHIR_PROVENANCE_VALUES = 32
MAX_PROVIDER_DIRECTORY_FHIR_PROVENANCE_TEXT_LENGTH = 2048
_PROVIDER_DIRECTORY_ROLE_JIT_DISABLED_ATTR = "_healthporta_provider_directory_role_jit_disabled"
PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE = "provider_directory_dataset_network_plan"
PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_COLUMNS = (
    "plan_identifier",
    "plan_active",
)
PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_REQUIREMENTS = tuple(
    (PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE, column_name)
    for column_name in PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_COLUMNS
)
PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE = "provider_directory_dataset_affiliation_organization"


def _provider_directory_reference_resource_id_sql(reference: str, resource_type: str) -> str:
    resource_id = profile_artifact.fhir_reference_resource_id_sql(reference, resource_type)
    # Nearly every reference is a plain "Type/id"; the shared capturing form costs about ten times more.
    return (
        f"CASE WHEN BTRIM({reference}) ~ '^{resource_type}/[A-Za-z0-9.-]+$' "
        f"AND LENGTH(BTRIM({reference})) <= {len(resource_type) + 65} "
        f"THEN SUBSTR(BTRIM({reference}), {len(resource_type) + 2}) ELSE {resource_id} END"
    )


def _provider_directory_plan_network_match_sql(
    plan_network_reference: str,
    network_resource_id: str,
    network_reference: str,
) -> str:
    """Match a small InsurancePlan network list to a normalized network row."""
    normalized_plan_network_id = _provider_directory_reference_resource_id_sql(
        plan_network_reference,
        "Organization",
    )
    return f"({plan_network_reference} = {network_reference} OR {normalized_plan_network_id} = {network_resource_id})"


def _insurance_plan_active_sql(alias: str) -> str:
    return f"COALESCE(NULLIF(LOWER(BTRIM({alias}.status)), ''), 'active') = 'active'"


_CURRENT_PROVIDER_DIRECTORY_TYPED_RESOURCE_MODELS = (
    (
        "current_insurance_plans",
        "InsurancePlan",
        ProviderDirectoryInsurancePlan,
    ),
    (
        "current_organizations",
        "Organization",
        ProviderDirectoryOrganization,
    ),
    (
        "current_healthcare_services",
        "HealthcareService",
        ProviderDirectoryHealthcareService,
    ),
    (
        "current_endpoints",
        "Endpoint",
        ProviderDirectoryEndpoint,
    ),
    (
        "current_roles",
        "PractitionerRole",
        ProviderDirectoryPractitionerRole,
    ),
    (
        "current_affiliations",
        "OrganizationAffiliation",
        ProviderDirectoryOrganizationAffiliation,
    ),
)


def _provider_directory_current_payload_column_sql(column: Any) -> str:
    """Project one normalized typed column from immutable dataset payload."""
    column_name = column.name
    if column_name in {"source_id", "resource_id"}:
        return f"resource.{column_name} AS {column_name}"
    if column_name == "last_seen_run_id":
        return "resource.run_id AS last_seen_run_id"
    if column_name in {"observed_at", "updated_at"}:
        return f"resource.dataset_published_at AS {column_name}"
    payload_expr = f"resource.payload_json -> '{column_name}'"
    if isinstance(column.type, SQLAlchemyJSON):
        return f"{payload_expr} AS {column_name}"
    column_type = column.type.compile(dialect=postgresql.dialect())
    return f"CAST(resource.payload_json ->> '{column_name}' AS {column_type}) AS {column_name}"


def _current_typed_resource_ctes_sql() -> str:
    """Expose current immutable dataset payloads with typed-table column names."""
    cte_sql_list = []
    for cte_name, resource_type, model in _CURRENT_PROVIDER_DIRECTORY_TYPED_RESOURCE_MODELS:
        selected_columns = ",\n               ".join(
            (
                "resource.dataset_id AS dataset_id",
                "resource.dataset_network_plan_complete AS dataset_network_plan_complete",
                "resource.dataset_affiliation_organization_complete AS dataset_affiliation_organization_complete",
                *(_provider_directory_current_payload_column_sql(column) for column in model.__table__.columns),
            )
        )
        cte_sql_list.append(
            f"""
    {cte_name} AS NOT MATERIALIZED (
        SELECT {selected_columns}
          FROM {"current_plan_resources" if resource_type == "InsurancePlan" else "current_resources"} AS resource
         WHERE resource.resource_type = '{resource_type}'
    )
            """.strip()
        )
    return ", ".join(cte_sql_list)


def _missing_catalog_plan_ctes_sql() -> str:
    return """
    role_catalog_status AS MATERIALIZED (
        SELECT role.dataset_id, role.source_id, role.role_id,
               NOT EXISTS (
                   SELECT 1 FROM role_networks AS role_network
                    WHERE role_network.dataset_id = role.dataset_id
                      AND role_network.source_id = role.source_id
                      AND role_network.role_id = role.role_id
               ) AS catalog_complete
          FROM roles AS role
    ), network_derived_plans AS MATERIALIZED (
        SELECT role.source_id, role.role_id, NULL::varchar AS resource_id,
               NULL::varchar AS identifier, NULL::varchar AS provenance
          FROM roles AS role
         WHERE false
    ), network_derived_plan_keys AS MATERIALIZED (
        SELECT role.source_id, role.role_id, NULL::varchar AS resource_id
          FROM roles AS role
         WHERE false
    )
    """


def _role_catalog_status_cte_sql(schema: str) -> str:
    """Require a catalog row for every role network before deriving plans."""
    return f"""
    role_catalog_status AS MATERIALIZED (
        SELECT role.dataset_id, role.source_id, role.role_id,
               BOOL_AND(
                   role_network.source_id IS NULL OR network_catalog.source_id IS NOT NULL
               ) AS catalog_complete
          FROM roles AS role
          LEFT JOIN role_networks AS role_network
            ON role_network.dataset_id = role.dataset_id
           AND role_network.source_id = role.source_id
           AND role_network.role_id = role.role_id
          LEFT JOIN {schema}.provider_directory_network_catalog AS network_catalog
            ON network_catalog.source_id = role_network.source_id
           AND network_catalog.network_resource_id = role_network.resource_id
      GROUP BY role.dataset_id, role.source_id, role.role_id
    )
    """


def _scoped_current_insurance_plan_ctes_sql(
    source_cte_name: str,
    scope_name: str,
    source_filter_sql: str = "",
) -> str:
    """Fence current InsurancePlan rows to the requested evidence sources first."""
    return f"""
    {scope_name}_sources AS MATERIALIZED (
        SELECT DISTINCT dataset_id, source_id
          FROM {source_cte_name}
          {source_filter_sql}
    ), {scope_name} AS MATERIALIZED (
        SELECT current_plan.*
          FROM {scope_name}_sources AS requested_source
          JOIN current_insurance_plans AS current_plan
            ON current_plan.dataset_id = requested_source.dataset_id
           AND current_plan.source_id = requested_source.source_id
    )
    """


def _dataset_role_plan_candidates_sql(schema: str) -> str:
    """Resolve role/network edges into distinct immutable plan candidates."""
    return f"""
    dataset_network_plan_candidates AS MATERIALIZED (
        SELECT role_network.dataset_id, role_network.source_id,
               role_network.role_id,
               network_plan.insurance_plan_resource_id AS resource_id,
               CASE WHEN BOOL_OR(role_network.plan_provenance = 'network-derived')
                    THEN 'network-derived'::varchar
                    ELSE 'organization-affiliation-network-derived'::varchar
                END AS provenance
          FROM valid_role_networks AS role_network
          JOIN role_catalog_status AS catalog_status
            ON catalog_status.dataset_id = role_network.dataset_id
           AND catalog_status.source_id = role_network.source_id
           AND catalog_status.role_id = role_network.role_id
           AND catalog_status.catalog_complete
         CROSS JOIN LATERAL (
               SELECT * FROM {schema}.{PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE} AS network_plan
                WHERE network_plan.dataset_id = role_network.dataset_id
                  AND network_plan.network_resource_id = role_network.resource_id OFFSET 0) AS network_plan
         WHERE role_network.dataset_network_plan_complete
           AND NOT EXISTS (
               SELECT 1
                 FROM direct_plans AS direct_plan
                WHERE direct_plan.dataset_id = role_network.dataset_id
                  AND direct_plan.source_id = role_network.source_id
                  AND direct_plan.role_id = role_network.role_id
                  AND direct_plan.resource_id =
                      network_plan.insurance_plan_resource_id
           )
      GROUP BY role_network.dataset_id, role_network.source_id,
               role_network.role_id,
               network_plan.insurance_plan_resource_id
    )
    """


def _dataset_plan_scalar_sql(
    identifier_sql: str,
    active_sql: str,
    has_scalar_columns: bool,
) -> tuple[str, str]:
    """Choose generated plan scalars only when both columns are available."""
    if has_scalar_columns:
        return "insurance_plan.plan_identifier", "insurance_plan.plan_active"
    return identifier_sql, active_sql


def _dataset_role_plan_resources_sql(
    schema: str,
    insurance_plan_identifier: str,
    insurance_plan_active: str,
    has_dataset_insurance_plan: bool,
    has_dataset_insurance_plan_scalars: bool,
) -> str:
    """Load only active immutable plan payloads referenced by candidates."""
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
    max_plans = npi_endpoint().MAX_PROVIDER_DIRECTORY_PLANS_PER_ROLE
    return f"""
    dataset_network_plan_resource_keys AS MATERIALIZED (
        SELECT dataset_id, source_id, role_id, provenance, array_agg(resource_id) AS resource_ids
          FROM dataset_network_plan_candidates GROUP BY dataset_id, source_id, role_id, provenance
    ), dataset_network_eligible_plan_candidates AS MATERIALIZED (
        SELECT owner.source_id, owner.role_id, insurance_plan.resource_id,
               NULLIF(BTRIM(insurance_plan.identifier), '')::varchar AS identifier, owner.provenance
          FROM dataset_network_plan_resource_keys AS owner
         CROSS JOIN LATERAL (
               SELECT insurance_plan.resource_id, {selected_identifier} AS identifier
                 FROM {schema}.{resource_table} AS insurance_plan
                WHERE insurance_plan.dataset_id = owner.dataset_id
                  AND insurance_plan.resource_id = ANY(owner.resource_ids) {resource_type_filter}
                  AND {active_filter} OFFSET 0) AS insurance_plan
    ), dataset_network_derived_plan_keys AS MATERIALIZED (
        SELECT source_id, role_id, resource_id
          FROM dataset_network_eligible_plan_candidates
    ), dataset_network_ranked_plan_candidates AS MATERIALIZED (
        SELECT candidate.*,
               ROW_NUMBER() OVER (
                   PARTITION BY candidate.source_id, candidate.role_id
                   ORDER BY candidate.resource_id,
                            candidate.identifier NULLS LAST,
                            candidate.provenance
               ) AS plan_rank
          FROM dataset_network_eligible_plan_candidates AS candidate
    ), dataset_network_derived_plans AS MATERIALIZED (
        SELECT source_id, role_id, resource_id, identifier, provenance
          FROM dataset_network_ranked_plan_candidates
         WHERE plan_rank <= {max_plans}
    )
    """


def _dataset_role_plan_sql(
    schema: str,
    has_dataset_insurance_plan: bool,
    has_dataset_insurance_plan_scalars: bool,
) -> str:
    """Build indexed immutable role-to-plan resolution CTEs."""
    insurance_plan_status = "insurance_plan.payload_json::jsonb ->> 'status'"
    insurance_plan_identifier = "insurance_plan.payload_json::jsonb ->> 'plan_identifier'"
    insurance_plan_active = f"COALESCE(NULLIF(LOWER(BTRIM({insurance_plan_status})), ''), 'active') = 'active'"
    candidate_sql = _dataset_role_plan_candidates_sql(schema)
    resource_sql = _dataset_role_plan_resources_sql(
        schema,
        insurance_plan_identifier,
        insurance_plan_active,
        has_dataset_insurance_plan,
        has_dataset_insurance_plan_scalars,
    )
    return f"""
    {candidate_sql}, {resource_sql}
    """


def _legacy_role_plan_sql(has_dataset_network_plan: bool) -> str:
    insurance_plan_active = _insurance_plan_active_sql("insurance_plan")
    network_match = _provider_directory_plan_network_match_sql(
        "plan_network_ref.value",
        "role_network.resource_id",
        "role_network.reference",
    )
    legacy_filter = "AND NOT role_network.dataset_network_plan_complete" if has_dataset_network_plan else ""
    return f"""
    legacy_network_derived_plans AS MATERIALIZED (
        SELECT role_network.source_id, role_network.role_id,
               insurance_plan.resource_id,
               NULLIF(BTRIM(insurance_plan.plan_identifier), '')::varchar AS identifier,
               CASE WHEN BOOL_OR(role_network.plan_provenance = 'network-derived')
                    THEN 'network-derived'::varchar
                    ELSE 'organization-affiliation-network-derived'::varchar
                END AS provenance
          FROM valid_role_networks AS role_network
          JOIN role_catalog_status AS catalog_status
            ON catalog_status.dataset_id = role_network.dataset_id
           AND catalog_status.source_id = role_network.source_id
           AND catalog_status.role_id = role_network.role_id
           AND catalog_status.catalog_complete
          JOIN legacy_role_insurance_plans AS insurance_plan
            ON insurance_plan.dataset_id = role_network.dataset_id
           AND insurance_plan.source_id = role_network.source_id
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
           AND NOT EXISTS (
               SELECT 1
                 FROM direct_plans AS direct_plan
                WHERE direct_plan.source_id = role_network.source_id
                  AND direct_plan.dataset_id = role_network.dataset_id
                  AND direct_plan.role_id = role_network.role_id
                  AND direct_plan.resource_id = insurance_plan.resource_id
           )
      GROUP BY role_network.source_id, role_network.role_id,
               insurance_plan.resource_id, insurance_plan.plan_identifier
    )
    """


def _network_derived_role_plans_cte_sql(
    schema: str,
    has_dataset_network_plan: bool,
    has_dataset_insurance_plan: bool,
    has_dataset_insurance_plan_scalars: bool,
) -> str:
    """Derive role plans from dataset edges with a legacy JSON fallback."""
    scoped_plan_ctes_sql = _scoped_current_insurance_plan_ctes_sql(
        "roles",
        "legacy_role_insurance_plans",
        "WHERE NOT dataset_network_plan_complete" if has_dataset_network_plan else "",
    )
    dataset_plan_cte_sql = (
        _dataset_role_plan_sql(
            schema,
            has_dataset_insurance_plan,
            has_dataset_insurance_plan_scalars,
        )
        if has_dataset_network_plan
        else """
    dataset_network_derived_plans AS MATERIALIZED (
        SELECT role_network.source_id, role_network.role_id,
               NULL::varchar AS resource_id, NULL::varchar AS identifier,
               NULL::varchar AS provenance
          FROM valid_role_networks AS role_network
         WHERE false
    ), dataset_network_derived_plan_keys AS MATERIALIZED (
        SELECT role_network.source_id, role_network.role_id,
               NULL::varchar AS resource_id
          FROM valid_role_networks AS role_network
         WHERE false
    )
        """
    )
    legacy_plan_cte_sql = _legacy_role_plan_sql(has_dataset_network_plan)
    return f"""
    {scoped_plan_ctes_sql}, {dataset_plan_cte_sql}, {legacy_plan_cte_sql},
    network_derived_plan_keys AS MATERIALIZED (
        SELECT source_id, role_id, resource_id
          FROM dataset_network_derived_plan_keys
        UNION ALL
        SELECT source_id, role_id, resource_id
          FROM legacy_network_derived_plans
    ), network_derived_plans AS MATERIALIZED (
        SELECT source_id, role_id, resource_id, identifier, provenance
          FROM dataset_network_derived_plans
        UNION ALL
        SELECT source_id, role_id, resource_id, identifier, provenance
          FROM legacy_network_derived_plans
    )
    """


def _provider_directory_catalog_plan_ctes_sql(
    schema: str,
    has_catalog: bool,
    has_dataset_network_plan: bool,
    has_dataset_insurance_plan: bool,
    has_dataset_insurance_plan_scalars: bool,
) -> str:
    """Build catalog-gated role plan CTEs without expanding catalog payloads."""
    if not has_catalog:
        return _missing_catalog_plan_ctes_sql()
    return f"""
    {_role_catalog_status_cte_sql(schema)},
    {
        _network_derived_role_plans_cte_sql(
            schema,
            has_dataset_network_plan,
            has_dataset_insurance_plan,
            has_dataset_insurance_plan_scalars,
        )
    }
    """


def _provider_directory_network_plan_ctes_sql(
    schema: str,
    has_affiliations: bool,
    has_catalog: bool,
    has_dataset_network_plan: bool,
    has_dataset_affiliation_organization: bool,
    has_dataset_insurance_plan: bool,
    has_dataset_insurance_plan_scalars: bool,
) -> str:
    """Build same-source network intersection CTEs for role plan evidence."""
    role_network_id = _provider_directory_reference_resource_id_sql("role_network_ref.value", "Organization")
    affiliation_ctes_sql = npi_endpoint()._provider_directory_affiliation_network_ctes_sql(
        schema,
        has_affiliations,
        has_dataset_affiliation_organization,
    )
    plan_ctes_sql = _provider_directory_catalog_plan_ctes_sql(
        schema,
        has_catalog,
        has_dataset_network_plan,
        has_dataset_insurance_plan,
        has_dataset_insurance_plan_scalars,
    )
    return f"""
    direct_role_networks AS MATERIALIZED (
        SELECT DISTINCT role.dataset_id, role.source_id, role.role_id,
               role.dataset_network_plan_complete,
               role_network_ref.value::varchar AS reference,
               {role_network_id}::varchar AS resource_id,
               'network-derived'::varchar AS plan_provenance,
               NULL::varchar AS evidence_provenance
          FROM roles AS role
         CROSS JOIN LATERAL jsonb_array_elements_text(
               COALESCE(role.network_refs, '[]'::jsonb)
         ) AS role_network_ref(value)
    ), {affiliation_ctes_sql}, role_networks AS MATERIALIZED (
        SELECT dataset_id, source_id, role_id, dataset_network_plan_complete,
               reference, resource_id,
               plan_provenance, evidence_provenance
          FROM direct_role_networks
        UNION
        SELECT dataset_id, source_id, role_id, dataset_network_plan_complete,
               reference, resource_id,
               plan_provenance, evidence_provenance
          FROM affiliation_networks
    ), valid_role_networks AS MATERIALIZED (
        SELECT role_network.dataset_id, role_network.source_id,
               role_network.role_id, role_network.dataset_network_plan_complete,
               role_network.reference, role_network.resource_id,
               role_network.plan_provenance, role_network.evidence_provenance
          FROM role_networks AS role_network
          JOIN {current_resource_lookup_sql("current_organizations", "role_network_organization", "role_network")}
            ON role_network_organization.active IS DISTINCT FROM false
         WHERE role_network.resource_id IS NOT NULL
    ), {plan_ctes_sql}
    """


# OFFSET 0 keeps one keyed lookup per endpoint/service reference: under the LIMIT the planner
# otherwise merge-joins every resource of that type in the dataset to find a few references.
_PROVIDER_DIRECTORY_REQUESTED_ROLE_CTES_TEMPLATE = """
    requested_roles AS (
        SELECT source_id, role_id
          FROM unnest(CAST(:source_ids AS varchar[]), CAST(:role_ids AS varchar[]))
               AS requested(source_id, role_id)
    ), roles AS MATERIALIZED (
        SELECT role.dataset_id, role.source_id, role.resource_id AS role_id,
               role.dataset_network_plan_complete,
               role.dataset_affiliation_organization_complete,
               role.organization_ref,
               role.insurance_plan_refs::jsonb, role.network_refs::jsonb,
               role.active AS role_active,
               role.identifiers::jsonb AS role_identifiers,
               role.location_refs::jsonb AS role_location_refs,
               role.healthcare_service_refs::jsonb AS role_healthcare_service_refs,
               role.endpoint_refs::jsonb AS role_endpoint_refs,
               role.specialty_codes::jsonb AS role_specialty_codes,
               role.code_codes::jsonb AS role_code_codes,
               role.telecom::jsonb AS role_telecom,
               role.period_start AS role_period_start,
               role.period_end AS role_period_end,
               role.available_time::jsonb AS role_available_time,
               role.not_available::jsonb AS role_not_available,
               role.availability_exceptions AS role_availability_exceptions,
               COALESCE(
                   role.new_patient_acceptance::jsonb,
                   role.accepting_patients::jsonb
               ) AS role_new_patient_acceptance,
               role.accepting_patients::jsonb AS role_accepting_patients,
               role.telehealth AS role_telehealth,
               role.accepting_medicaid AS role_accepting_medicaid,
               role.fhir_meta::jsonb AS role_fhir_meta,
               role.fhir_self_url AS role_fhir_self_url,
               role.fhir_fetch_url AS role_fhir_fetch_url,
               role.fhir_fetch_mode AS role_fhir_fetch_mode,
               COALESCE((
                   SELECT jsonb_agg(endpoint_detail ORDER BY endpoint_detail ->> 'resource_id')
                     FROM (
                         SELECT jsonb_strip_nulls(
                                    jsonb_build_object(
                                        'source_id', endpoint.source_id,
                                        'resource_id', endpoint.resource_id,
                                        'status', endpoint.status,
                                        'connection_type_system', endpoint.connection_type_system,
                                        'connection_type_code', endpoint.connection_type_code,
                                        'connection_type_display', endpoint.connection_type_display,
                                        'name', endpoint.name,
                                        'managing_organization_ref', endpoint.managing_organization_ref,
                                        'contact', endpoint.contact::jsonb,
                                        'period_start', endpoint.period_start,
                                        'period_end', endpoint.period_end,
                                        'payload_type_codes', endpoint.payload_type_codes::jsonb,
                                        'payload_mime_types', endpoint.payload_mime_types::jsonb,
                                        'address', endpoint.address,
                                        'fhir_meta', endpoint.fhir_meta::jsonb,
                                        'fhir_self_url', endpoint.fhir_self_url,
                                        'fhir_fetch_url', endpoint.fhir_fetch_url,
                                        'fhir_fetch_mode', endpoint.fhir_fetch_mode
                                    )
                                ) AS endpoint_detail
                           FROM (SELECT {endpoint_id} AS resource_id FROM jsonb_array_elements_text(
                                    COALESCE(role.endpoint_refs::jsonb, '[]'::jsonb)
                                ) AS endpoint_ref(value) ORDER BY 1 OFFSET 0) AS endpoint_key
                          CROSS JOIN LATERAL (SELECT * FROM current_endpoints AS endpoint
                               WHERE endpoint.dataset_id = role.dataset_id AND endpoint.source_id = role.source_id
                                 AND endpoint.resource_id = endpoint_key.resource_id OFFSET 0) AS endpoint
                          ORDER BY endpoint_key.resource_id
                          LIMIT {role_reference_limit}
                     ) AS resolved_endpoint
               ), '[]'::jsonb) AS role_endpoints,
               COALESCE((
                   SELECT jsonb_agg(service_detail ORDER BY service_detail ->> 'resource_id')
                     FROM (
                         SELECT jsonb_strip_nulls(
                                    jsonb_build_object(
                                        'source_id', service.source_id,
                                        'resource_id', service.resource_id,
                                        'active', service.active,
                                        'identifiers', service.identifiers::jsonb,
                                        'name', service.name,
                                        'type_codes', service.type_codes::jsonb,
                                        'category_codes', service.category_codes::jsonb,
                                        'specialty_codes', service.specialty_codes::jsonb,
                                        'program_codes', service.program_codes::jsonb,
                                        'communication_codes', service.communication_codes::jsonb,
                                        'appointment_required', service.appointment_required,
                                        'location_refs', service.location_refs::jsonb,
                                        'endpoint_refs', service.endpoint_refs::jsonb,
                                        'telecom', service.telecom::jsonb,
                                        'available_time', service.available_time::jsonb,
                                        'not_available', service.not_available::jsonb,
                                        'availability_exceptions', service.availability_exceptions,
                                        'accepting_patients', service.accepting_patients::jsonb,
                                        'fhir_meta', service.fhir_meta::jsonb,
                                        'fhir_self_url', service.fhir_self_url,
                                        'fhir_fetch_url', service.fhir_fetch_url,
                                        'fhir_fetch_mode', service.fhir_fetch_mode
                                    )
                                ) AS service_detail
                           FROM (SELECT {service_id} AS resource_id FROM jsonb_array_elements_text(
                                    COALESCE(role.healthcare_service_refs::jsonb, '[]'::jsonb)
                                ) AS service_ref(value) ORDER BY 1 OFFSET 0) AS service_key
                          CROSS JOIN LATERAL (SELECT * FROM current_healthcare_services AS service
                               WHERE service.dataset_id = role.dataset_id AND service.source_id = role.source_id
                                 AND service.resource_id = service_key.resource_id OFFSET 0) AS service
                          ORDER BY service_key.resource_id
                          LIMIT {role_reference_limit}
                     ) AS resolved_service
               ), '[]'::jsonb) AS role_healthcare_services
          FROM requested_roles AS requested
         CROSS JOIN LATERAL (SELECT * FROM current_roles AS role
               WHERE role.source_id = requested.source_id AND role.resource_id = requested.role_id OFFSET 0) AS role
         WHERE role.active IS DISTINCT FROM false
    ), direct_plans AS MATERIALIZED (
        SELECT role.dataset_id, role.source_id, role.role_id,
               role.dataset_network_plan_complete,
               insurance_plan.resource_id,
               NULLIF(BTRIM(insurance_plan.plan_identifier), '')::varchar AS identifier,
               COALESCE(insurance_plan.network_refs::jsonb, '[]'::jsonb) AS network_refs
          FROM roles AS role
         CROSS JOIN LATERAL jsonb_array_elements_text(
               COALESCE(role.insurance_plan_refs, '[]'::jsonb)
         ) AS plan_ref(value)
         CROSS JOIN LATERAL (SELECT * FROM current_insurance_plans AS insurance_plan
               WHERE insurance_plan.dataset_id = role.dataset_id AND insurance_plan.source_id = role.source_id
                 AND insurance_plan.resource_id = {plan_id} OFFSET 0) AS insurance_plan
         WHERE {insurance_plan_active}
    )
"""


def _provider_directory_requested_role_ctes_sql(_schema: str) -> str:
    """Build CTEs that constrain provider-directory roles requested by callers."""
    return _PROVIDER_DIRECTORY_REQUESTED_ROLE_CTES_TEMPLATE.format(
        plan_id=_provider_directory_reference_resource_id_sql("plan_ref.value", "InsurancePlan"),
        service_id=_provider_directory_reference_resource_id_sql("service_ref.value", "HealthcareService"),
        endpoint_id=_provider_directory_reference_resource_id_sql("endpoint_ref.value", "Endpoint"),
        insurance_plan_active=_insurance_plan_active_sql("insurance_plan"),
        role_reference_limit=npi_endpoint().MAX_PROVIDER_DIRECTORY_ROLE_REFERENCE_DETAILS,
    )


def _provider_directory_plan_cap_ctes_sql() -> str:
    """Cap returned payload keys while retaining exact active-plan totals."""
    max_plans = npi_endpoint().MAX_PROVIDER_DIRECTORY_PLANS_PER_ROLE
    return f"""
    all_plan_keys AS MATERIALIZED (
        SELECT direct_plan.source_id, direct_plan.role_id, direct_plan.resource_id FROM direct_plans AS direct_plan
        UNION ALL
        SELECT derived_plan.source_id, derived_plan.role_id, derived_plan.resource_id
          FROM network_derived_plan_keys AS derived_plan
    ), unique_plan_keys AS MATERIALIZED (
        SELECT DISTINCT source_id, role_id, resource_id FROM all_plan_keys
    ), plan_counts_by_role AS MATERIALIZED (
        SELECT source_id, role_id, COUNT(resource_id)::bigint AS plan_total FROM unique_plan_keys GROUP BY source_id, role_id
    ), plan_candidates AS MATERIALIZED (
        SELECT direct_plan.source_id, direct_plan.role_id, direct_plan.resource_id,
               direct_plan.identifier, 'provider_directory_insurance_plan'::varchar AS provenance
          FROM direct_plans AS direct_plan
        UNION ALL
        SELECT derived_plan.source_id, derived_plan.role_id, derived_plan.resource_id,
               derived_plan.identifier, derived_plan.provenance
          FROM network_derived_plans AS derived_plan
    ), unique_plans AS MATERIALIZED (
        SELECT DISTINCT ON (source_id, role_id, resource_id)
               source_id, role_id, resource_id, identifier, provenance
          FROM plan_candidates
      ORDER BY source_id, role_id, resource_id,
               CASE WHEN provenance = 'provider_directory_insurance_plan' THEN 0 ELSE 1 END,
               identifier, provenance
    ), ranked_plans AS MATERIALIZED (
        SELECT unique_plan.*,
               ROW_NUMBER() OVER (
                   PARTITION BY source_id, role_id
                   ORDER BY
                       CASE WHEN provenance = 'provider_directory_insurance_plan' THEN 0 ELSE 1 END,
                       resource_id, identifier NULLS LAST, provenance
               ) AS plan_rank
          FROM unique_plans AS unique_plan
    ), returned_plans AS MATERIALIZED (
        SELECT source_id, role_id, resource_id, identifier, provenance
          FROM ranked_plans WHERE plan_rank <= {max_plans}
    ), role_plan_metadata AS MATERIALIZED (
        SELECT role.source_id, role.role_id,
               LEAST(COALESCE(plan_count.plan_total, 0), {max_plans})::bigint AS plan_returned,
               CASE WHEN catalog_status.catalog_complete THEN COALESCE(plan_count.plan_total, 0) END AS plan_total,
               CASE WHEN catalog_status.catalog_complete THEN COALESCE(plan_count.plan_total, 0) > {max_plans} END AS plan_truncated,
               catalog_status.catalog_complete
          FROM roles AS role
          JOIN role_catalog_status AS catalog_status
            ON catalog_status.source_id = role.source_id AND catalog_status.role_id = role.role_id
          LEFT JOIN plan_counts_by_role AS plan_count
            ON plan_count.source_id = role.source_id AND plan_count.role_id = role.role_id
    )
    """


def _direct_plan_network_sql(
    schema: str,
    has_dataset_network_plan: bool,
) -> str:
    legacy_filter = ""
    dataset_sql = ""
    if has_dataset_network_plan:
        dataset_sql = f"""
        SELECT direct_plan.dataset_id, direct_plan.source_id,
               direct_plan.role_id,
               ('Organization/' || network_plan.network_resource_id)::varchar
                   AS reference,
               NULL::varchar AS evidence_provenance
          FROM direct_plans AS direct_plan
         CROSS JOIN LATERAL (
               SELECT * FROM {schema}.{PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE} AS network_plan
                WHERE network_plan.dataset_id = direct_plan.dataset_id
                  AND network_plan.insurance_plan_resource_id = direct_plan.resource_id OFFSET 0) AS network_plan
         WHERE direct_plan.dataset_network_plan_complete
        UNION
        """
        legacy_filter = "WHERE NOT direct_plan.dataset_network_plan_complete"
    return f"""
        {dataset_sql}
        SELECT direct_plan.dataset_id, direct_plan.source_id,
               direct_plan.role_id, network_ref.value::varchar AS reference,
               NULL::varchar AS evidence_provenance
          FROM direct_plans AS direct_plan
         CROSS JOIN LATERAL jsonb_array_elements_text(
               direct_plan.network_refs
         ) AS network_ref(value)
         {legacy_filter}
    """


def _provider_directory_role_ctes_sql(
    schema: str,
    has_affiliations: bool,
    has_catalog: bool,
    has_dataset_network_plan: bool,
    has_dataset_affiliation_organization: bool,
    has_dataset_insurance_plan: bool,
    has_dataset_insurance_plan_scalars: bool,
) -> str:
    """Compose keyed role, network, capped-plan, and network-evidence CTEs."""
    requested_role_ctes_sql = _provider_directory_requested_role_ctes_sql(schema)
    network_plan_ctes_sql = _provider_directory_network_plan_ctes_sql(
        schema,
        has_affiliations,
        has_catalog,
        has_dataset_network_plan,
        has_dataset_affiliation_organization,
        has_dataset_insurance_plan,
        has_dataset_insurance_plan_scalars,
    )
    plan_cap_ctes_sql = _provider_directory_plan_cap_ctes_sql()
    evidence_network_id = _provider_directory_reference_resource_id_sql(
        "network_ref.reference",
        "Organization",
    )
    direct_plan_network_sql = _direct_plan_network_sql(
        schema,
        has_dataset_network_plan,
    )
    return f"""
    {requested_role_ctes_sql},
    {network_plan_ctes_sql},
    {plan_cap_ctes_sql},
    network_references AS (
        SELECT role_network.dataset_id, role_network.source_id,
               role_network.role_id, role_network.reference,
               role_network.evidence_provenance
          FROM valid_role_networks AS role_network
        UNION
        {direct_plan_network_sql}
    ), networks AS (
        SELECT network_ref.dataset_id, network_ref.source_id,
               network_ref.role_id, network_ref.reference,
               network_ref.evidence_provenance,
               {evidence_network_id}::varchar AS resource_id
          FROM network_references AS network_ref
    )
    """


def _provider_directory_evidence_union_sql(schema: str, has_catalog: bool) -> str:
    network_joins, network_name, network_provenance = _provider_directory_network_resolution_sql(
        schema,
        has_catalog,
    )
    return f"""
        SELECT role.source_id, role.role_id, 'role'::varchar AS evidence_type,
               role.role_id::varchar AS resource_id, NULL::varchar AS identifier,
               NULL::varchar AS name, NULL::varchar AS reference,
               'provider_directory_practitioner_role'::varchar AS provenance,
               plan_metadata.plan_returned, plan_metadata.plan_total,
               plan_metadata.plan_truncated, plan_metadata.catalog_complete
          FROM roles AS role
          JOIN role_plan_metadata AS plan_metadata
            ON plan_metadata.source_id = role.source_id
           AND plan_metadata.role_id = role.role_id
        UNION ALL
        SELECT returned_plan.source_id, returned_plan.role_id,
               'insurance_plan'::varchar AS evidence_type,
               returned_plan.resource_id, returned_plan.identifier, NULL::varchar AS name,
               NULL::varchar AS reference, returned_plan.provenance,
               NULL::bigint, NULL::bigint, NULL::boolean, NULL::boolean
          FROM returned_plans AS returned_plan
        UNION ALL
        SELECT network.source_id, network.role_id, 'network'::varchar AS evidence_type,
               network.resource_id, NULL::varchar AS identifier,
               NULLIF(BTRIM({network_name}), '')::varchar AS name,
               network.reference,
               COALESCE(network.evidence_provenance, {network_provenance}) AS provenance,
               NULL::bigint, NULL::bigint, NULL::boolean, NULL::boolean
          FROM networks AS network
          {network_joins}
         WHERE network.resource_id IS NOT NULL AND NULLIF(BTRIM({network_name}), '') IS NOT NULL
    """


def _provider_directory_plan_evidence_payload_sql(alias: str) -> str:
    """Project response fields once without carrying large network locators."""
    return f"""
        ({alias}.payload_json::jsonb - ARRAY[
            'network_refs', 'coverage_area_refs', 'plan_json',
            'resource_id', 'resource_url', 'plan_identifier'
        ]::text[])
    """.strip()


_PROVIDER_DIRECTORY_ROLE_EVIDENCE_SQL_TEMPLATE = """
    WITH {current_resource_ctes_sql}, {current_typed_resource_ctes_sql},
         {role_ctes_sql}, evidence AS (
        {evidence_union_sql}
    ), evidence_count AS MATERIALIZED (
        SELECT COUNT(*)::bigint AS evidence_row_total
          FROM evidence
    )
    SELECT evidence.source_id, evidence.role_id, evidence.evidence_type,
           evidence.resource_id, evidence.identifier, evidence.name, evidence.reference,
           evidence.provenance, evidence.plan_returned, evidence.plan_total,
           evidence.plan_truncated, evidence.catalog_complete,
           role.role_active, role.organization_ref AS role_organization_ref,
           role.role_location_refs, role.role_healthcare_service_refs,
           role.role_endpoint_refs, role.role_endpoints,
           role.role_healthcare_services,
           role.role_specialty_codes, role.role_code_codes, role.role_telecom,
           role.role_identifiers,
           role.role_period_start, role.role_period_end, role.role_available_time,
           role.role_not_available, role.role_availability_exceptions,
           role.role_new_patient_acceptance, role.role_accepting_patients,
           role.role_telehealth,
           role.role_accepting_medicaid, role.role_fhir_meta,
           role.role_fhir_self_url, role.role_fhir_fetch_url, role.role_fhir_fetch_mode,
           {plan_payload_sql} AS plan_payload_json,
           evidence_count.evidence_row_total
      FROM evidence
 CROSS JOIN evidence_count
 LEFT JOIN roles AS role
        ON evidence.evidence_type = 'role'
       AND role.source_id = evidence.source_id
       AND role.role_id = evidence.role_id
 LEFT JOIN (SELECT DISTINCT source_id, dataset_id FROM roles) AS plan_dataset
        ON evidence.evidence_type = 'insurance_plan' AND plan_dataset.source_id = evidence.source_id
 LEFT JOIN {plan_lookup_sql} ON true
  ORDER BY CASE WHEN evidence_type = 'role' THEN 0 ELSE 1 END,
           evidence.source_id, evidence.role_id, evidence.evidence_type, evidence.resource_id
     LIMIT {max_evidence_rows};
"""


def _provider_directory_role_evidence_sql(
    schema: str,
    has_catalog: bool,
    has_affiliations: bool = True,
    has_dataset_network_plan: bool = False,
    has_dataset_affiliation_organization: bool = False,
    has_dataset_insurance_plan: bool = False,
    has_dataset_insurance_plan_scalars: bool = False,
    has_dataset_readiness_indexes: bool = False,
) -> str:
    """Build exact-key role evidence SQL with dataset-gated relation fallbacks."""
    return _PROVIDER_DIRECTORY_ROLE_EVIDENCE_SQL_TEMPLATE.format(
        current_resource_ctes_sql=_provider_directory_current_resource_ctes_sql(
            schema,
            has_dataset_insurance_plan,
            has_dataset_readiness_indexes,
        ),
        current_typed_resource_ctes_sql=_current_typed_resource_ctes_sql(),
        role_ctes_sql=_provider_directory_role_ctes_sql(
            schema,
            has_affiliations,
            has_catalog,
            has_dataset_network_plan,
            has_dataset_affiliation_organization,
            has_dataset_insurance_plan,
            has_dataset_insurance_plan_scalars,
        ),
        evidence_union_sql=_provider_directory_evidence_union_sql(
            schema,
            has_catalog,
        ),
        plan_payload_sql=_provider_directory_plan_evidence_payload_sql("plan"),
        plan_lookup_sql=current_resource_lookup_sql(
            "current_plan_resources",
            "plan",
            "plan_dataset",
            "evidence.resource_id",
        ),
        max_evidence_rows=npi_endpoint().MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_ROWS,
    )


def _named_role_evidence_sql(
    schema: str,
    table_flags: Mapping[str, bool],
    editions: Sequence[Any] = (),
) -> str:
    """Bind role evidence to the selected logical editions and capabilities."""
    ep = npi_endpoint()
    has_plan_scalars = ep._has_provider_directory_plan_scalars(table_flags)
    query = ep._provider_directory_role_evidence_sql(
        schema,
        table_flags.get("provider_directory_network_catalog", False),
        table_flags.get("provider_directory_organization_affiliation", False),
        table_flags.get(PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE, False),
        table_flags.get(PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE, False),
        table_flags.get(PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE, False),
        has_plan_scalars,
        all(table_flags.get(index_name, False) for _key, index_name in READINESS_INDEXES),
    )
    return named_source_data_sql(query, schema, editions, plan_scalars=has_plan_scalars, parse_payload=True)
