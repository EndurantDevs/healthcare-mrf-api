# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL fragments resolving direct FHIR locations before HealthcareService fallback."""

from __future__ import annotations


def overlay_location_ref_sql(
    owner_alias: str,
    healthcare_service_table: str,
    *,
    include_cms_guard: bool = False,
) -> str:
    """Return a UNION subquery using HealthcareService locations only when direct location_refs are empty."""
    cms_service_filter = (
        f"AND ({owner_alias}.source_id <> 'cms-npd' "
        "OR service_ref.value ~ '^HealthcareService/[A-Za-z0-9.-]{1,64}$')\n"
        if include_cms_guard
        else ""
    )
    return f"""
        SELECT direct_location_ref.value
          FROM jsonb_array_elements_text(
              COALESCE({owner_alias}.location_refs::jsonb, '[]'::jsonb)
          ) AS direct_location_ref(value)
        UNION
        SELECT service_location_ref.value
          FROM jsonb_array_elements_text(
              CASE
                  WHEN jsonb_typeof({owner_alias}.location_refs::jsonb) = 'array'
                   AND jsonb_array_length({owner_alias}.location_refs::jsonb) > 0
                  THEN '[]'::jsonb
                  ELSE COALESCE({owner_alias}.healthcare_service_refs::jsonb, '[]'::jsonb)
              END
          ) AS service_ref(value)
          JOIN {healthcare_service_table} AS healthcare_service
            ON healthcare_service.source_id = {owner_alias}.source_id
           {cms_service_filter}AND healthcare_service.resource_id = NULLIF(
                  regexp_replace(service_ref.value, '^.*/', ''),
                  ''
               )
          JOIN LATERAL jsonb_array_elements_text(
              COALESCE(healthcare_service.location_refs::jsonb, '[]'::jsonb)
          ) AS service_location_ref(value) ON TRUE
         WHERE jsonb_typeof({owner_alias}.location_refs::jsonb) IS DISTINCT FROM 'array'
            OR jsonb_array_length({owner_alias}.location_refs::jsonb) = 0
    """


def overlay_location_ref_context(healthcare_service_table: str) -> dict[str, str]:
    """Build template substitutions for overlay PractitionerRole and OrganizationAffiliation location joins."""
    return {
        "role_location_refs_sql": overlay_location_ref_sql("role", healthcare_service_table),
        "affiliation_location_refs_sql": overlay_location_ref_sql("affiliation", healthcare_service_table),
        "component_role_location_refs_sql": overlay_location_ref_sql(
            "role", healthcare_service_table, include_cms_guard=True
        ),
        "component_affiliation_location_refs_sql": overlay_location_ref_sql(
            "affiliation", healthcare_service_table, include_cms_guard=True
        ),
    }


def unified_location_ref_sql(db_schema: str, owner_alias: str) -> str:
    """Return a LATERAL location reference join for entity_address_unified with empty-direct fallback."""
    return f"""
                  JOIN LATERAL (
                      SELECT direct_location_ref.value
                        FROM jsonb_array_elements_text(
                              COALESCE({owner_alias}.location_refs::jsonb, '[]'::jsonb)
                        ) AS direct_location_ref(value)
                      UNION
                      SELECT service_location_ref.value
                        FROM jsonb_array_elements_text(
                              CASE
                                  WHEN jsonb_typeof({owner_alias}.location_refs::jsonb) = 'array'
                                   AND jsonb_array_length({owner_alias}.location_refs::jsonb) > 0
                                  THEN '[]'::jsonb
                                  ELSE COALESCE({owner_alias}.healthcare_service_refs::jsonb, '[]'::jsonb)
                              END
                        ) AS service_ref(value)
                        JOIN LATERAL (
                            SELECT NULLIF(regexp_replace(service_ref.value, '^.*/', ''), '') AS resource_id
                        ) AS service_ref_id ON service_ref_id.resource_id IS NOT NULL
                        JOIN {db_schema}.provider_directory_healthcare_service AS healthcare_service
                          ON healthcare_service.source_id = {owner_alias}.source_id
                         AND healthcare_service.resource_id = service_ref_id.resource_id
                       CROSS JOIN LATERAL jsonb_array_elements_text(
                              COALESCE(healthcare_service.location_refs::jsonb, '[]'::jsonb)
                       ) AS service_location_ref(value)
                       WHERE healthcare_service.active IS DISTINCT FROM false
                         AND (
                             jsonb_typeof({owner_alias}.location_refs::jsonb) IS DISTINCT FROM 'array'
                             OR jsonb_array_length({owner_alias}.location_refs::jsonb) = 0
                         )
                  ) AS location_ref(value) ON TRUE"""
