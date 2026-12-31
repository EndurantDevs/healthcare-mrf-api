# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory address overlay SQL templates and query context builders."""

from __future__ import annotations

from process import provider_directory_address_batch as overlay_batch
from process import provider_directory_address_overlay_keys as overlay_keys
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.orchestration.address_overlay_schema import _address_overlay_stage_table_name
from process.importers.provider_directory.publication import (
    _coordinate_from_location_sql as _coordinate_from_location_sql,
)
from process.importers.provider_directory.publication import (
    _provider_directory_address_overlay_source_columns as _provider_directory_address_overlay_source_columns,
)
from process.importers.provider_directory.publication import (
    _provider_directory_overlay_scope_filter as _provider_directory_overlay_scope_filter,
)
from process.provider_directory_address_overlay_components import (
    ADDRESS_OVERLAY_COMPONENT_SCOPE_TYPES,
    address_overlay_component_select_sql,
)
from process.provider_directory_location_fallback import overlay_location_ref_context
from process.telehealth_location_modality import telehealth_overlay_sql_context

__all__ = (
    "ADDRESS_OVERLAY_COMPONENT_INSERT_TEMPLATES",
    "ADDRESS_OVERLAY_INSERT_SQL_TEMPLATE",
    "_address_overlay_component_insert_sql",
    "_address_overlay_contact_sql_context",
    "_address_overlay_sql_context",
    "provider_directory_address_overlay_insert_sql",
)


ADDRESS_OVERLAY_INSERT_SQL_TEMPLATE = """
    INSERT INTO {stage_ref} ({columns})
    WITH organization_address_rows AS (
        SELECT
            ('provider_directory_fhir:organization_address:' || organization.source_id || ':' ||
                organization.resource_id || ':' || addr.ordinal::varchar)::varchar AS source_record_id,
            organization.source_id::varchar AS source_id,
            organization.last_seen_run_id::varchar AS last_seen_run_id,
            'Organization'::varchar AS resource_type,
            organization.resource_id::varchar AS resource_id,
            organization.npi::bigint AS npi,
            {qschema}.addr_key_v1(
                NULLIF(TRIM(addr.value->'line'->>0), ''),
                NULLIF(TRIM(addr.value->'line'->>1), ''),
                NULLIF(TRIM(addr.value->>'city'), ''),
                NULLIF(TRIM(addr.value->>'state'), ''),
                NULLIF(TRIM(addr.value->>'postalCode'), ''),
                {org_address_country_expr}
            ) AS address_key,
            NULLIF(TRIM(addr.value->'line'->>0), '')::varchar AS first_line,
            NULLIF(TRIM(addr.value->'line'->>1), '')::varchar AS second_line,
            NULLIF(TRIM(addr.value->>'city'), '')::varchar AS city_name,
            NULLIF(TRIM(addr.value->>'state'), '')::varchar AS state_name,
            {qschema}.addr_state_code_v1(NULLIF(TRIM(addr.value->>'state'), ''))::varchar AS state_code,
            NULLIF(TRIM(addr.value->>'postalCode'), '')::varchar AS postal_code,
            {org_address_country_expr}::varchar AS country_code,
            org_phone.telephone_number::varchar AS telephone_number,
            org_fax.fax_number::varchar AS fax_number,
            {org_phone_number_expr}::varchar AS phone_number,
            {org_fax_number_expr}::varchar AS fax_number_digits,
            NULL::numeric AS lat,
            NULL::numeric AS long,
            'street'::varchar AS address_precision,
            organization.updated_at AS source_updated_at,
            now() AS published_at,
            ({org_addr_telehealth_expr})::boolean AS is_telehealth_only
          FROM {organization_table} AS organization
          JOIN LATERAL jsonb_array_elements(
                COALESCE(organization.address_json::jsonb, '[]'::jsonb)
          ) WITH ORDINALITY AS addr(value, ordinal) ON TRUE
          LEFT JOIN LATERAL (
              SELECT telecom.value->>'value' AS telephone_number
                FROM jsonb_array_elements(COALESCE(organization.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
               WHERE telecom.value->>'system' = 'phone'
                 AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
               LIMIT 1
          ) AS org_phone ON TRUE
          LEFT JOIN LATERAL (
              SELECT telecom.value->>'value' AS fax_number
                FROM jsonb_array_elements(COALESCE(organization.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
               WHERE telecom.value->>'system' = 'fax'
                 AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
               LIMIT 1
          ) AS org_fax ON TRUE
         WHERE organization.npi BETWEEN 1000000000 AND 9999999999
           AND organization.active IS DISTINCT FROM false
           AND NULLIF(TRIM(addr.value->'line'->>0), '') IS NOT NULL
           AND NULLIF(TRIM(addr.value->>'city'), '') IS NOT NULL
           AND NULLIF(TRIM(addr.value->>'postalCode'), '') IS NOT NULL
           {org_scope}
    ), practitioner_location_rows AS (
        SELECT
            ('provider_directory_fhir:practitioner_role:' || role.source_id || ':' ||
                role.resource_id || ':' || loc.resource_id)::varchar AS source_record_id,
            role.source_id::varchar AS source_id,
            role.last_seen_run_id::varchar AS last_seen_run_id,
            'PractitionerRole'::varchar AS resource_type,
            role.resource_id::varchar AS resource_id,
            COALESCE(practitioner.npi, role.npi)::bigint AS npi,
            CASE
                WHEN loc.address_key ~* '{uuid_re}' THEN loc.address_key::uuid
                ELSE {qschema}.addr_key_v1(
                    loc.first_line,
                    loc.second_line,
                    loc.city_name,
                    COALESCE(NULLIF(loc.state_name, ''), loc.state_code),
                    loc.postal_code,
                    {location_country_expr}
                )
            END AS address_key,
            loc.first_line::varchar AS first_line,
            loc.second_line::varchar AS second_line,
            loc.city_name::varchar AS city_name,
            COALESCE(NULLIF(loc.state_name, ''), loc.state_code)::varchar AS state_name,
            loc.state_code::varchar AS state_code,
            loc.postal_code::varchar AS postal_code,
            {location_country_expr}::varchar AS country_code,
            COALESCE(
                CASE
                    WHEN loc.phone_number IS NOT NULL THEN loc.telephone_number
                END,
                role_phone.telephone_number,
                practitioner_phone.telephone_number
            )::varchar AS telephone_number,
            COALESCE(
                role_fax.fax_number,
                loc.fax_number,
                practitioner_fax.fax_number
            )::varchar AS fax_number,
            COALESCE(
                loc.phone_number,
                {role_phone_number_expr},
                {practitioner_phone_number_expr}
            )::varchar AS phone_number,
            COALESCE(
                {role_fax_number_expr},
                loc.fax_number_digits,
                {practitioner_fax_number_expr}
            )::varchar AS fax_number_digits,
            {location_lat_expr} AS lat,
            {location_long_expr} AS long,
            'street'::varchar AS address_precision,
            COALESCE(role.updated_at, loc.updated_at, practitioner.updated_at) AS source_updated_at,
            now() AS published_at,
            ({role_loc_telehealth_expr})::boolean AS is_telehealth_only
          FROM {practitioner_role_table} AS role
          JOIN {practitioner_table} AS practitioner
            ON practitioner.source_id = role.source_id
           AND practitioner.resource_id = NULLIF(regexp_replace(COALESCE(role.practitioner_ref, ''), '^.*/', ''), '')
          JOIN LATERAL (
              {role_location_refs_sql}
          ) AS location_ref ON TRUE
          JOIN {location_table} AS loc
            ON loc.source_id = role.source_id
           AND loc.resource_id = NULLIF(regexp_replace(location_ref.value, '^.*/', ''), '')
          LEFT JOIN LATERAL (
              SELECT telecom.value->>'value' AS telephone_number
                FROM jsonb_array_elements(COALESCE(role.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
               WHERE telecom.value->>'system' = 'phone'
                 AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
               LIMIT 1
          ) AS role_phone ON TRUE
          LEFT JOIN LATERAL (
              SELECT telecom.value->>'value' AS fax_number
                FROM jsonb_array_elements(COALESCE(role.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
               WHERE telecom.value->>'system' = 'fax'
                 AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
               LIMIT 1
          ) AS role_fax ON TRUE
          LEFT JOIN LATERAL (
              SELECT telecom.value->>'value' AS telephone_number
                FROM jsonb_array_elements(COALESCE(practitioner.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
               WHERE telecom.value->>'system' = 'phone'
                 AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
               LIMIT 1
          ) AS practitioner_phone ON TRUE
          LEFT JOIN LATERAL (
              SELECT telecom.value->>'value' AS fax_number
                FROM jsonb_array_elements(COALESCE(practitioner.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
               WHERE telecom.value->>'system' = 'fax'
                 AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
               LIMIT 1
          ) AS practitioner_fax ON TRUE
         WHERE COALESCE(practitioner.npi, role.npi) BETWEEN 1000000000 AND 9999999999
           AND practitioner.active IS DISTINCT FROM false
           AND role.active IS DISTINCT FROM false
           AND (loc.status IS NULL OR lower(loc.status) <> 'inactive')
           AND NULLIF(TRIM(loc.first_line), '') IS NOT NULL
           AND NULLIF(TRIM(loc.city_name), '') IS NOT NULL
           AND NULLIF(TRIM(loc.postal_code), '') IS NOT NULL
           {role_scope}
    ), affiliation_location_rows AS (
        SELECT
            ('provider_directory_fhir:organization_affiliation:' || affiliation.source_id || ':' ||
                affiliation.resource_id || ':' || loc.resource_id)::varchar AS source_record_id,
            affiliation.source_id::varchar AS source_id,
            affiliation.last_seen_run_id::varchar AS last_seen_run_id,
            'OrganizationAffiliation'::varchar AS resource_type,
            affiliation.resource_id::varchar AS resource_id,
            organization.npi::bigint AS npi,
            CASE
                WHEN loc.address_key ~* '{uuid_re}' THEN loc.address_key::uuid
                ELSE {qschema}.addr_key_v1(
                    loc.first_line,
                    loc.second_line,
                    loc.city_name,
                    COALESCE(NULLIF(loc.state_name, ''), loc.state_code),
                    loc.postal_code,
                    {location_country_expr}
                )
            END AS address_key,
            loc.first_line::varchar AS first_line,
            loc.second_line::varchar AS second_line,
            loc.city_name::varchar AS city_name,
            COALESCE(NULLIF(loc.state_name, ''), loc.state_code)::varchar AS state_name,
            loc.state_code::varchar AS state_code,
            loc.postal_code::varchar AS postal_code,
            {location_country_expr}::varchar AS country_code,
            COALESCE(
                CASE WHEN loc.phone_number IS NOT NULL THEN loc.telephone_number END,
                organization_phone.telephone_number,
                affiliation_phone.telephone_number
            )::varchar AS telephone_number,
            COALESCE(
                loc.fax_number,
                organization_fax.fax_number,
                affiliation_fax.fax_number
            )::varchar AS fax_number,
            COALESCE(
                loc.phone_number,
                {organization_phone_number_expr},
                {affiliation_phone_number_expr}
            )::varchar AS phone_number,
            COALESCE(
                loc.fax_number_digits,
                {organization_fax_number_expr},
                {affiliation_fax_number_expr}
            )::varchar AS fax_number_digits,
            {location_lat_expr} AS lat,
            {location_long_expr} AS long,
            'street'::varchar AS address_precision,
            COALESCE(affiliation.updated_at, loc.updated_at, organization.updated_at) AS source_updated_at,
            now() AS published_at,
            ({affiliation_loc_telehealth_expr})::boolean AS is_telehealth_only
          FROM {affiliation_table} AS affiliation
          JOIN LATERAL (
              SELECT DISTINCT normalized_ref AS resource_id
                FROM (
                    VALUES
                        (NULLIF(regexp_replace(COALESCE(affiliation.organization_ref, ''), '^.*/', ''), '')),
                        (NULLIF(regexp_replace(COALESCE(affiliation.participating_organization_ref, ''), '^.*/', ''), ''))
                ) AS refs(normalized_ref)
               WHERE normalized_ref IS NOT NULL
          ) AS organization_ref ON TRUE
          JOIN {organization_table} AS organization
            ON organization.source_id = affiliation.source_id
           AND organization.resource_id = organization_ref.resource_id
          JOIN LATERAL (
              {affiliation_location_refs_sql}
          ) AS location_ref ON TRUE
          JOIN {location_table} AS loc
            ON loc.source_id = affiliation.source_id
           AND loc.resource_id = NULLIF(regexp_replace(location_ref.value, '^.*/', ''), '')
          LEFT JOIN LATERAL (
              SELECT telecom.value->>'value' AS telephone_number
                FROM jsonb_array_elements(COALESCE(organization.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
               WHERE telecom.value->>'system' = 'phone'
                 AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
               LIMIT 1
          ) AS organization_phone ON TRUE
          LEFT JOIN LATERAL (
              SELECT telecom.value->>'value' AS fax_number
                FROM jsonb_array_elements(COALESCE(organization.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
               WHERE telecom.value->>'system' = 'fax'
                 AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
               LIMIT 1
          ) AS organization_fax ON TRUE
          LEFT JOIN LATERAL (
              SELECT telecom.value->>'value' AS telephone_number
                FROM jsonb_array_elements(COALESCE(affiliation.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
               WHERE telecom.value->>'system' = 'phone'
                 AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
               LIMIT 1
          ) AS affiliation_phone ON TRUE
          LEFT JOIN LATERAL (
              SELECT telecom.value->>'value' AS fax_number
                FROM jsonb_array_elements(COALESCE(affiliation.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
               WHERE telecom.value->>'system' = 'fax'
                 AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
               LIMIT 1
          ) AS affiliation_fax ON TRUE
         WHERE organization.npi BETWEEN 1000000000 AND 9999999999
           AND organization.active IS DISTINCT FROM false
           AND affiliation.active IS DISTINCT FROM false
           AND (loc.status IS NULL OR lower(loc.status) <> 'inactive')
           AND NULLIF(TRIM(loc.first_line), '') IS NOT NULL
           AND NULLIF(TRIM(loc.city_name), '') IS NOT NULL
           AND NULLIF(TRIM(loc.postal_code), '') IS NOT NULL
           {affiliation_scope}
    )
    SELECT DISTINCT ON (source_record_id)
        source_record_id,
        source_id,
        last_seen_run_id,
        resource_type,
        resource_id,
        npi,
        address_key,
        first_line,
        second_line,
        city_name,
        state_name,
        state_code,
        postal_code,
        country_code,
        telephone_number,
        fax_number,
        phone_number,
        fax_number_digits,
        lat,
        long,
        address_precision,
        source_updated_at,
        published_at,
        BOOL_AND(COALESCE(is_telehealth_only, false)) OVER (
            PARTITION BY source_id, npi, address_key
        ) AS is_telehealth_only
      FROM (
            SELECT * FROM organization_address_rows
            UNION ALL
            SELECT * FROM practitioner_location_rows
            UNION ALL
            SELECT * FROM affiliation_location_rows
      ) AS overlay_rows
     WHERE address_key IS NOT NULL
     ORDER BY source_record_id, source_updated_at DESC NULLS LAST;
    """


def _address_overlay_contact_sql_context(
    organization_prefix: str,
    organization_phone_expr: str,
    organization_fax_expr: str,
    organization_country_expr: str,
    location_country_expr: str,
) -> dict[str, str]:
    """Return all normalized contact expressions used by overlay SQL."""
    contact_sources = (
        (organization_prefix, organization_phone_expr, organization_fax_expr, organization_country_expr),
        ("role", "role_phone.telephone_number", "role_fax.fax_number", location_country_expr),
        (
            "practitioner",
            "practitioner_phone.telephone_number",
            "practitioner_fax.fax_number",
            location_country_expr,
        ),
        (
            "organization",
            "organization_phone.telephone_number",
            "organization_fax.fax_number",
            location_country_expr,
        ),
        (
            "affiliation",
            "affiliation_phone.telephone_number",
            "affiliation_fax.fax_number",
            location_country_expr,
        ),
    )
    contact_sql_by_name: dict[str, str] = {}
    for context_prefix, telephone_expr, fax_expr, country_expr in contact_sources:
        contact_sql_by_name.update(
            monolith_attr("_contact_pair_sql_context")(context_prefix, telephone_expr, fax_expr, country_expr)
        )
    return contact_sql_by_name


def _address_overlay_common_context(
    schema: str,
    stage_table: str | None,
    run_id: str | None,
    location_country_expr: str,
) -> dict[str, str]:
    qt = monolith_attr("_qt")
    coord_fn = monolith_override("_coordinate_from_location_sql", _coordinate_from_location_sql)
    stage_name = stage_table or monolith_override(
        "_address_overlay_stage_table_name", _address_overlay_stage_table_name
    )(run_id)
    source_cols = monolith_override(
        "_provider_directory_address_overlay_source_columns", _provider_directory_address_overlay_source_columns
    )()
    return {
        "stage_ref": qt(schema, stage_name),
        "columns": ", ".join(source_cols),
        "qschema": monolith_attr("_q")(schema),
        "location_country_expr": location_country_expr,
        "location_lat_expr": coord_fn("loc.latitude", "loc.longitude", location_country_expr, axis="lat"),
        "location_long_expr": coord_fn("loc.latitude", "loc.longitude", location_country_expr, axis="long"),
        "uuid_re": r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
        "organization_table": qt(schema, "provider_directory_organization"),
        "practitioner_table": qt(schema, "provider_directory_practitioner"),
        "location_table": qt(schema, "provider_directory_location"),
        "healthcare_service_table": qt(schema, "provider_directory_healthcare_service"),
        "practitioner_role_table": qt(schema, "provider_directory_practitioner_role"),
        "affiliation_table": qt(schema, "provider_directory_organization_affiliation"),
        **monolith_override("overlay_location_ref_context", overlay_location_ref_context)(
            qt(schema, "provider_directory_healthcare_service")
        ),
        **telehealth_overlay_sql_context(),
    }


def provider_directory_address_overlay_insert_sql(
    db_schema: str | None = None,
    stage_table: str | None = None,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
) -> str:
    """Build the scoped insert for the compact Provider Directory address overlay."""
    schema = db_schema if db_schema is not None else monolith_attr("_schema")()
    country_sql = monolith_attr("_country_restore_default_us_sql")
    location_country_expr = country_sql("loc.country_code")
    org_address_country_expr = country_sql("addr.value->>'country'")
    contact_sql_by_name = monolith_override(
        "_address_overlay_contact_sql_context", _address_overlay_contact_sql_context
    )("org", "org_phone.telephone_number", "org_fax.fax_number", org_address_country_expr, location_country_expr)
    scope_filter = monolith_override(
        "_provider_directory_overlay_scope_filter", _provider_directory_overlay_scope_filter
    )
    return monolith_override("ADDRESS_OVERLAY_INSERT_SQL_TEMPLATE", ADDRESS_OVERLAY_INSERT_SQL_TEMPLATE).format(
        **_address_overlay_common_context(schema, stage_table, run_id, location_country_expr),
        org_address_country_expr=org_address_country_expr,
        **contact_sql_by_name,
        org_scope=scope_filter("organization", run_id=run_id, source_ids=source_ids),
        role_scope=scope_filter("role", run_id=run_id, source_ids=source_ids),
        affiliation_scope=scope_filter("affiliation", run_id=run_id, source_ids=source_ids),
    )


ADDRESS_OVERLAY_COMPONENT_INSERT_TEMPLATES = {
    "organization_address": """
        INSERT INTO {stage_ref} ({columns})
        WITH organization_rows AS MATERIALIZED (
            SELECT
                organization.source_id::varchar AS source_id,
                organization.last_seen_run_id::varchar AS last_seen_run_id,
                organization.resource_id::varchar AS resource_id,
                organization.npi::bigint AS npi,
                organization.address_json::jsonb AS address_json,
                organization.updated_at AS updated_at,
                (
                    SELECT telecom.value->>'value'
                      FROM jsonb_array_elements(COALESCE(organization.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                     WHERE telecom.value->>'system' = 'phone'
                       AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                     LIMIT 1
                )::varchar AS telephone_number,
                (
                    SELECT telecom.value->>'value'
                      FROM jsonb_array_elements(COALESCE(organization.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                     WHERE telecom.value->>'system' = 'fax'
                       AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                     LIMIT 1
                )::varchar AS fax_number
              FROM {organization_table} AS organization
             WHERE organization.npi BETWEEN 1000000000 AND 9999999999
               AND organization.active IS DISTINCT FROM false
               {component_scope}
        ), raw_org_addresses AS MATERIALIZED (
            SELECT
                ('provider_directory_fhir:organization_address:' || organization_rows.source_id || ':' ||
                    organization_rows.resource_id || ':' || addr.ordinal::varchar)::varchar AS source_record_id,
                organization_rows.source_id,
                organization_rows.last_seen_run_id,
                'Organization'::varchar AS resource_type,
                organization_rows.resource_id,
                organization_rows.npi,
                jsonb_build_array(
                    NULLIF(TRIM(addr.value->'line'->>0), ''),
                    NULLIF(TRIM(addr.value->'line'->>1), ''),
                    NULLIF(TRIM(addr.value->>'city'), ''),
                    NULLIF(TRIM(addr.value->>'state'), ''),
                    NULLIF(TRIM(addr.value->>'postalCode'), ''),
                    {org_address_country_expr}
                )::text::varchar AS address_lookup_key,
                NULLIF(TRIM(addr.value->'line'->>0), '')::varchar AS first_line,
                NULLIF(TRIM(addr.value->'line'->>1), '')::varchar AS second_line,
                NULLIF(TRIM(addr.value->>'city'), '')::varchar AS city_name,
                NULLIF(TRIM(addr.value->>'state'), '')::varchar AS state_name,
                NULLIF(TRIM(addr.value->>'postalCode'), '')::varchar AS postal_code,
                {org_address_country_expr}::varchar AS country_code,
                organization_rows.telephone_number,
                organization_rows.fax_number,
                organization_rows.updated_at AS source_updated_at
              FROM organization_rows
              JOIN LATERAL jsonb_array_elements(
                    COALESCE(organization_rows.address_json, '[]'::jsonb)
              ) WITH ORDINALITY AS addr(value, ordinal) ON TRUE
             WHERE NULLIF(TRIM(addr.value->'line'->>0), '') IS NOT NULL
               AND NULLIF(TRIM(addr.value->>'city'), '') IS NOT NULL
               AND NULLIF(TRIM(addr.value->>'postalCode'), '') IS NOT NULL
               AND ((organization_rows.source_id = 'cms-npd' AND lower(addr.value->>'use') = 'work'
                    AND lower(addr.value->>'type') IN ('physical', 'both'))
                    OR (organization_rows.source_id <> 'cms-npd' AND COALESCE(lower(addr.value->>'use'), '') NOT IN ('billing', 'home', 'old')
                        AND COALESCE(lower(addr.value->>'type'), '') <> 'postal'))
        ), org_address_keys AS MATERIALIZED (
            SELECT
                key_parts.address_lookup_key,
                key_parts.first_line,
                key_parts.second_line,
                key_parts.city_name,
                key_parts.state_name,
                key_parts.postal_code,
                key_parts.country_code,
                {batch_address_key} AS address_key,
                {batch_state_code} AS state_code
              FROM (
                    SELECT DISTINCT
                        address_lookup_key,
                        first_line,
                        second_line,
                        city_name,
                        state_name,
                        postal_code,
                        country_code
                      FROM raw_org_addresses
              ) AS key_parts
              LEFT JOIN {address_fields_table} AS batch_fields
                ON batch_fields.lookup_key=key_parts.address_lookup_key
        )
        SELECT
            raw.source_record_id,
            raw.source_id,
            raw.last_seen_run_id,
            raw.resource_type,
            raw.resource_id,
            raw.npi,
            keys.address_key,
            raw.first_line,
            raw.second_line,
            raw.city_name,
            raw.state_name,
            keys.state_code,
            raw.postal_code,
            raw.country_code,
            raw.telephone_number,
            raw.fax_number,
            {raw_org_phone_number_expr}::varchar AS phone_number,
            {raw_org_fax_number_expr}::varchar AS fax_number_digits,
            NULL::numeric AS lat,
            NULL::numeric AS long,
            'street'::varchar AS address_precision,
            raw.source_updated_at,
            now() AS published_at,
            ({raw_addr_telehealth_expr})::boolean AS is_telehealth_only
          FROM raw_org_addresses AS raw
          JOIN org_address_keys AS keys
            ON keys.address_lookup_key = raw.address_lookup_key
         WHERE keys.address_key IS NOT NULL;
    """,
    "practitioner_address": """
        INSERT INTO {stage_ref} ({columns})
        WITH practitioner_rows AS MATERIALIZED (
            SELECT
                practitioner.source_id::varchar AS source_id,
                practitioner.last_seen_run_id::varchar AS last_seen_run_id,
                practitioner.resource_id::varchar AS resource_id,
                practitioner.npi::bigint AS npi,
                practitioner.addresses::jsonb AS addresses,
                practitioner.updated_at AS updated_at,
                (
                    SELECT telecom.value->>'value'
                      FROM jsonb_array_elements(COALESCE(practitioner.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                     WHERE telecom.value->>'system' = 'phone'
                       AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                     LIMIT 1
                )::varchar AS telephone_number,
                (
                    SELECT telecom.value->>'value'
                      FROM jsonb_array_elements(COALESCE(practitioner.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                     WHERE telecom.value->>'system' = 'fax'
                       AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                     LIMIT 1
                )::varchar AS fax_number
              FROM {practitioner_table} AS practitioner
             WHERE practitioner.npi BETWEEN 1000000000 AND 9999999999
               AND practitioner.active IS DISTINCT FROM false
               {component_scope}
        ), raw_practitioner_addresses AS MATERIALIZED (
            SELECT
                ('provider_directory_fhir:practitioner_address:' || practitioner_rows.source_id || ':' ||
                    practitioner_rows.resource_id || ':' || addr.ordinal::varchar)::varchar AS source_record_id,
                practitioner_rows.source_id,
                practitioner_rows.last_seen_run_id,
                'Practitioner'::varchar AS resource_type,
                practitioner_rows.resource_id,
                practitioner_rows.npi,
                jsonb_build_array(
                    NULLIF(TRIM(addr.value->'line'->>0), ''),
                    NULLIF(TRIM(addr.value->'line'->>1), ''),
                    NULLIF(TRIM(addr.value->>'city'), ''),
                    NULLIF(TRIM(addr.value->>'state'), ''),
                    {practitioner_address_postal_code_expr},
                    {practitioner_address_country_expr}
                )::text::varchar AS address_lookup_key,
                NULLIF(TRIM(addr.value->'line'->>0), '')::varchar AS first_line,
                NULLIF(TRIM(addr.value->'line'->>1), '')::varchar AS second_line,
                NULLIF(TRIM(addr.value->>'city'), '')::varchar AS city_name,
                NULLIF(TRIM(addr.value->>'state'), '')::varchar AS state_name,
                {practitioner_address_postal_code_expr}::varchar AS postal_code,
                {practitioner_address_country_expr}::varchar AS country_code,
                practitioner_rows.telephone_number,
                practitioner_rows.fax_number,
                practitioner_rows.updated_at AS source_updated_at
              FROM practitioner_rows
              JOIN LATERAL jsonb_array_elements(
                    COALESCE(practitioner_rows.addresses, '[]'::jsonb)
              ) WITH ORDINALITY AS addr(value, ordinal) ON TRUE
             WHERE NULLIF(TRIM(addr.value->'line'->>0), '') IS NOT NULL
               AND NULLIF(TRIM(addr.value->>'city'), '') IS NOT NULL
               AND {practitioner_address_postal_code_expr} IS NOT NULL
               AND ((practitioner_rows.source_id = 'cms-npd' AND lower(addr.value->>'use') = 'work'
                    AND lower(addr.value->>'type') IN ('physical', 'both'))
                    OR (practitioner_rows.source_id <> 'cms-npd' AND COALESCE(lower(addr.value->>'use'), '') NOT IN ('billing', 'home', 'old')
                        AND COALESCE(lower(addr.value->>'type'), '') <> 'postal'))
        ), practitioner_address_keys AS MATERIALIZED (
            SELECT
                key_parts.address_lookup_key,
                {batch_address_key} AS address_key,
                {batch_state_code} AS state_code
              FROM (
                    SELECT DISTINCT
                        address_lookup_key,
                        first_line,
                        second_line,
                        city_name,
                        state_name,
                        postal_code,
                        country_code
                      FROM raw_practitioner_addresses
              ) AS key_parts
              LEFT JOIN {address_fields_table} AS batch_fields
                ON batch_fields.lookup_key=key_parts.address_lookup_key
        )
        SELECT
            raw.source_record_id,
            raw.source_id,
            raw.last_seen_run_id,
            raw.resource_type,
            raw.resource_id,
            raw.npi,
            keys.address_key,
            raw.first_line,
            raw.second_line,
            raw.city_name,
            raw.state_name,
            keys.state_code,
            raw.postal_code,
            raw.country_code,
            raw.telephone_number,
            raw.fax_number,
            {raw_practitioner_phone_number_expr}::varchar AS phone_number,
            {raw_practitioner_fax_number_expr}::varchar AS fax_number_digits,
            NULL::numeric AS lat,
            NULL::numeric AS long,
            'street'::varchar AS address_precision,
            raw.source_updated_at,
            now() AS published_at,
            ({raw_addr_telehealth_expr})::boolean AS is_telehealth_only
          FROM raw_practitioner_addresses AS raw
          JOIN practitioner_address_keys AS keys
            ON keys.address_lookup_key = raw.address_lookup_key
         WHERE keys.address_key IS NOT NULL;
    """,
    "practitioner_role": """
        INSERT INTO {stage_ref} ({columns})
        SELECT {columns}
          FROM (
            SELECT
                ('provider_directory_fhir:practitioner_role:' || role.source_id || ':' ||
                    role.resource_id || ':' || loc.resource_id)::varchar AS source_record_id,
                role.source_id::varchar AS source_id,
                role.last_seen_run_id::varchar AS last_seen_run_id,
                'PractitionerRole'::varchar AS resource_type,
                role.resource_id::varchar AS resource_id,
                COALESCE(practitioner.npi, role.npi)::bigint AS npi,
                CASE
                    WHEN loc.address_key ~* '{uuid_re}' THEN loc.address_key::uuid
                    WHEN keyed.address_key IS NOT NULL THEN keyed.address_key::uuid
                    ELSE {qschema}.addr_key_v1(
                        loc.first_line,
                        loc.second_line,
                        loc.city_name,
                        COALESCE(NULLIF(loc.state_name, ''), loc.state_code),
                        loc.postal_code,
                        {location_country_expr}
                    )
                END AS address_key,
                loc.first_line::varchar AS first_line,
                loc.second_line::varchar AS second_line,
                loc.city_name::varchar AS city_name,
                COALESCE(NULLIF(loc.state_name, ''), loc.state_code)::varchar AS state_name,
                loc.state_code::varchar AS state_code,
                loc.postal_code::varchar AS postal_code,
                {location_country_expr}::varchar AS country_code,
                COALESCE(
                    CASE
                        WHEN loc.phone_number IS NOT NULL THEN loc.telephone_number
                    END,
                    role_phone.telephone_number,
                    practitioner_phone.telephone_number
                )::varchar AS telephone_number,
                COALESCE(
                    role_fax.fax_number,
                    loc.fax_number,
                    practitioner_fax.fax_number
                )::varchar AS fax_number,
                COALESCE(
                    loc.phone_number,
                    {role_phone_number_expr},
                    {practitioner_phone_number_expr}
                )::varchar AS phone_number,
                COALESCE(
                    {role_fax_number_expr},
                    loc.fax_number_digits,
                    {practitioner_fax_number_expr}
                )::varchar AS fax_number_digits,
                {location_lat_expr} AS lat,
                {location_long_expr} AS long,
                'street'::varchar AS address_precision,
                COALESCE(role.updated_at, loc.updated_at, practitioner.updated_at) AS source_updated_at,
                now() AS published_at,
                ({role_loc_telehealth_expr})::boolean AS is_telehealth_only
              FROM {practitioner_role_table} AS role
              JOIN {practitioner_table} AS practitioner
                ON practitioner.source_id = role.source_id
               AND practitioner.resource_id = NULLIF(regexp_replace(COALESCE(role.practitioner_ref, ''), '^.*/', ''), '')
               AND (role.source_id <> 'cms-npd' OR role.practitioner_ref ~ '^Practitioner/[A-Za-z0-9.-]{{1,64}}$')
              JOIN LATERAL (
                  {component_role_location_refs_sql}
              ) AS location_ref ON TRUE
              JOIN {location_table} AS loc
                ON loc.source_id = role.source_id
               AND (role.source_id <> 'cms-npd' OR location_ref.value ~ '^Location/[A-Za-z0-9.-]{{1,64}}$')
               AND loc.resource_id = NULLIF(regexp_replace(location_ref.value, '^.*/', ''), '')
              LEFT JOIN {location_key_table} AS keyed
                ON keyed.source_id = loc.source_id AND keyed.resource_id = loc.resource_id
               {loc_key_row_version}
              LEFT JOIN LATERAL (
                  SELECT telecom.value->>'value' AS telephone_number
                    FROM jsonb_array_elements(COALESCE(role.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                   WHERE telecom.value->>'system' = 'phone'
                     AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                   LIMIT 1
              ) AS role_phone ON TRUE
              LEFT JOIN LATERAL (
                  SELECT telecom.value->>'value' AS fax_number
                    FROM jsonb_array_elements(COALESCE(role.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                   WHERE telecom.value->>'system' = 'fax'
                     AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                   LIMIT 1
              ) AS role_fax ON TRUE
              LEFT JOIN LATERAL (
                  SELECT telecom.value->>'value' AS telephone_number
                    FROM jsonb_array_elements(COALESCE(practitioner.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                   WHERE telecom.value->>'system' = 'phone'
                     AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                   LIMIT 1
              ) AS practitioner_phone ON TRUE
              LEFT JOIN LATERAL (
                  SELECT telecom.value->>'value' AS fax_number
                    FROM jsonb_array_elements(COALESCE(practitioner.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                   WHERE telecom.value->>'system' = 'fax'
                     AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                   LIMIT 1
              ) AS practitioner_fax ON TRUE
             WHERE COALESCE(practitioner.npi, role.npi) BETWEEN 1000000000 AND 9999999999
               AND practitioner.active IS DISTINCT FROM false
               AND role.active IS DISTINCT FROM false
               AND (loc.status IS NULL OR lower(loc.status) <> 'inactive')
               AND NULLIF(TRIM(loc.first_line), '') IS NOT NULL
               AND NULLIF(TRIM(loc.city_name), '') IS NOT NULL
               AND NULLIF(TRIM(loc.postal_code), '') IS NOT NULL
               AND (role.source_id <> 'cms-npd' OR (
                    lower(COALESCE(loc.mode, '')) <> 'kind' AND EXISTS (
                    SELECT 1 FROM jsonb_array_elements(COALESCE(loc.addresses::jsonb, '[]'::jsonb)) AS physical_address(value)
                     WHERE lower(physical_address.value->>'use') = 'work'
                       AND lower(physical_address.value->>'type') IN ('physical', 'both')
                    )
               ))
               {component_scope}
          ) AS overlay_rows
         WHERE address_key IS NOT NULL;
    """,
    "organization_affiliation": """
        INSERT INTO {stage_ref} ({columns})
        WITH overlay_rows AS MATERIALIZED (
            SELECT
                ('provider_directory_fhir:organization_affiliation:' || affiliation.source_id || ':' ||
                    affiliation.resource_id || ':' || loc.resource_id)::varchar AS source_record_id,
                affiliation.source_id::varchar AS source_id,
                affiliation.last_seen_run_id::varchar AS last_seen_run_id,
                'OrganizationAffiliation'::varchar AS resource_type,
                affiliation.resource_id::varchar AS resource_id,
                organization.npi::bigint AS npi,
                CASE
                    WHEN loc.address_key ~* '{uuid_re}' THEN loc.address_key::uuid
                    ELSE {qschema}.addr_key_v1(
                        loc.first_line,
                        loc.second_line,
                        loc.city_name,
                        COALESCE(NULLIF(loc.state_name, ''), loc.state_code),
                        loc.postal_code,
                        {location_country_expr}
                    )
                END AS address_key,
                loc.first_line::varchar AS first_line,
                loc.second_line::varchar AS second_line,
                loc.city_name::varchar AS city_name,
                COALESCE(NULLIF(loc.state_name, ''), loc.state_code)::varchar AS state_name,
                loc.state_code::varchar AS state_code,
                loc.postal_code::varchar AS postal_code,
                {location_country_expr}::varchar AS country_code,
                COALESCE(
                    CASE WHEN loc.phone_number IS NOT NULL THEN loc.telephone_number END,
                    organization_phone.telephone_number,
                    affiliation_phone.telephone_number
                )::varchar AS telephone_number,
                COALESCE(
                    loc.fax_number,
                    organization_fax.fax_number,
                    affiliation_fax.fax_number
                )::varchar AS fax_number,
                COALESCE(
                    loc.phone_number,
                    {organization_phone_number_expr},
                    {affiliation_phone_number_expr}
                )::varchar AS phone_number,
                COALESCE(
                    loc.fax_number_digits,
                    {organization_fax_number_expr},
                    {affiliation_fax_number_expr}
                )::varchar AS fax_number_digits,
                {location_lat_expr} AS lat,
                {location_long_expr} AS long,
                'street'::varchar AS address_precision,
                COALESCE(affiliation.updated_at, loc.updated_at, organization.updated_at) AS source_updated_at,
                now() AS published_at,
                COALESCE(loc.is_telehealth_only, false)::boolean AS is_telehealth_only
              FROM {affiliation_table} AS affiliation
              JOIN LATERAL (
                  SELECT DISTINCT NULLIF(regexp_replace(COALESCE(refs.raw_ref, ''), '^.*/', ''), '') AS resource_id
                    FROM (VALUES (affiliation.organization_ref),
                                 (affiliation.participating_organization_ref)) AS refs(raw_ref)
                   WHERE NULLIF(regexp_replace(COALESCE(refs.raw_ref, ''), '^.*/', ''), '') IS NOT NULL
                     AND (affiliation.source_id <> 'cms-npd' OR refs.raw_ref ~ '^Organization/[A-Za-z0-9.-]{{1,64}}$')
              ) AS organization_ref ON TRUE
              JOIN {organization_table} AS organization
                ON organization.source_id = affiliation.source_id
               AND organization.resource_id = organization_ref.resource_id
              JOIN LATERAL (
                  WITH direct_locations AS MATERIALIZED (
                      SELECT
                          location.resource_id::varchar AS resource_id,
                          -- Scalar subquery keeps PG on an index probe instead of a repeated hash join.
                          CASE WHEN location.address_key ~* '{uuid_re}' THEN location.address_key
                               ELSE (SELECT keyed.address_key FROM {location_key_table} AS keyed
                                      WHERE keyed.source_id = location.source_id AND keyed.resource_id = location.resource_id
                                        {location_key_row_version} AND keyed.address_key ~* '{uuid_re}' ORDER BY keyed.address_key::uuid LIMIT 1) END::varchar AS address_key,
                          location.first_line::varchar AS first_line,
                          location.second_line::varchar AS second_line,
                          location.city_name::varchar AS city_name,
                          location.state_name::varchar AS state_name,
                          location.state_code::varchar AS state_code,
                          location.postal_code::varchar AS postal_code,
                          location.country_code::varchar AS country_code,
                          location.telephone_number::varchar AS telephone_number,
                          location.fax_number::varchar AS fax_number,
                          location.phone_number::varchar AS phone_number,
                          location.fax_number_digits::varchar AS fax_number_digits,
                          location.latitude::varchar AS latitude,
                          location.longitude::varchar AS longitude,
                          location.updated_at AS updated_at,
                          ({direct_loc_telehealth_expr})::boolean AS is_telehealth_only
                        FROM (
                            {component_affiliation_location_refs_sql}
                        ) AS location_ref
                        JOIN {location_table} AS location
                          ON location.source_id = affiliation.source_id
                         AND (affiliation.source_id <> 'cms-npd' OR location_ref.value ~ '^Location/[A-Za-z0-9.-]{{1,64}}$')
                         AND location.resource_id = NULLIF(
                                regexp_replace(location_ref.value, '^.*/', ''),
                                ''
                             )
                       WHERE (location.status IS NULL OR lower(location.status) <> 'inactive')
                         AND NULLIF(TRIM(location.first_line), '') IS NOT NULL
                         AND NULLIF(TRIM(location.city_name), '') IS NOT NULL
                         AND NULLIF(TRIM(location.postal_code), '') IS NOT NULL
                         AND (affiliation.source_id <> 'cms-npd' OR (
                              lower(COALESCE(location.mode, '')) <> 'kind' AND EXISTS (
                              SELECT 1 FROM jsonb_array_elements(COALESCE(location.addresses::jsonb, '[]'::jsonb)) AS physical_address(value)
                               WHERE lower(physical_address.value->>'use') = 'work'
                                 AND lower(physical_address.value->>'type') IN ('physical', 'both')
                              )
                         ))
                  ), organization_addresses AS (
                      SELECT
                          ('organization-' || organization.resource_id || '-address-' ||
                              addr.ordinal::varchar)::varchar AS resource_id,
                          NULL::varchar AS address_key,
                          NULLIF(TRIM(addr.value->'line'->>0), '')::varchar AS first_line,
                          NULLIF(TRIM(addr.value->'line'->>1), '')::varchar AS second_line,
                          NULLIF(TRIM(addr.value->>'city'), '')::varchar AS city_name,
                          NULLIF(TRIM(addr.value->>'state'), '')::varchar AS state_name,
                          {qschema}.addr_state_code_v1(
                              NULLIF(TRIM(addr.value->>'state'), '')
                          )::varchar AS state_code,
                          NULLIF(TRIM(addr.value->>'postalCode'), '')::varchar AS postal_code,
                          {org_address_country_expr}::varchar AS country_code,
                          NULL::varchar AS telephone_number,
                          NULL::varchar AS fax_number,
                          NULL::varchar AS phone_number,
                          NULL::varchar AS fax_number_digits,
                          NULL::varchar AS latitude,
                          NULL::varchar AS longitude,
                          organization.updated_at AS updated_at,
                          ({org_addr_telehealth_expr})::boolean AS is_telehealth_only
                        FROM jsonb_array_elements(
                            COALESCE(organization.address_json::jsonb, '[]'::jsonb)
                        ) WITH ORDINALITY AS addr(value, ordinal)
                       WHERE NULLIF(TRIM(addr.value->'line'->>0), '') IS NOT NULL
                         AND NULLIF(TRIM(addr.value->>'city'), '') IS NOT NULL
                         AND NULLIF(TRIM(addr.value->>'postalCode'), '') IS NOT NULL
                         AND (affiliation.source_id <> 'cms-npd' OR (
                              lower(addr.value->>'use') = 'work'
                              AND lower(addr.value->>'type') IN ('physical', 'both')
                         ))
                  )
                  SELECT * FROM direct_locations
                  UNION ALL
                  SELECT * FROM organization_addresses
                   WHERE NOT EXISTS (SELECT 1 FROM direct_locations)
                  -- Keep the lookup correlated so PostgreSQL uses the location primary key.
                  OFFSET 0
              ) AS loc ON TRUE
              LEFT JOIN LATERAL (
                  SELECT telecom.value->>'value' AS telephone_number
                    FROM jsonb_array_elements(COALESCE(organization.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                   WHERE telecom.value->>'system' = 'phone'
                     AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                   LIMIT 1
              ) AS organization_phone ON TRUE
              LEFT JOIN LATERAL (
                  SELECT telecom.value->>'value' AS fax_number
                    FROM jsonb_array_elements(COALESCE(organization.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                   WHERE telecom.value->>'system' = 'fax'
                     AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                   LIMIT 1
              ) AS organization_fax ON TRUE
              LEFT JOIN LATERAL (
                  SELECT telecom.value->>'value' AS telephone_number
                    FROM jsonb_array_elements(COALESCE(affiliation.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                   WHERE telecom.value->>'system' = 'phone'
                     AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                   LIMIT 1
              ) AS affiliation_phone ON TRUE
              LEFT JOIN LATERAL (
                  SELECT telecom.value->>'value' AS fax_number
                    FROM jsonb_array_elements(COALESCE(affiliation.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                   WHERE telecom.value->>'system' = 'fax'
                     AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                   LIMIT 1
              ) AS affiliation_fax ON TRUE
             WHERE organization.npi BETWEEN 1000000000 AND 9999999999
               AND organization.active IS DISTINCT FROM false
               AND affiliation.active IS DISTINCT FROM false
               {component_scope}
        )
        SELECT {columns}
          FROM overlay_rows
         WHERE address_key IS NOT NULL;
    """,
}


def _address_overlay_sql_context(schema: str, stage_table: str | None, run_id: str | None) -> dict[str, str]:
    """Return shared SQL template parameters for Provider Directory overlay inserts."""
    country_sql = monolith_attr("_country_restore_default_us_sql")
    location_country_expr = country_sql("loc.country_code")
    raw_org_country_expr = country_sql("raw.country_code")
    contact_sql_by_name = monolith_override(
        "_address_overlay_contact_sql_context", _address_overlay_contact_sql_context
    )("raw_org", "raw.telephone_number", "raw.fax_number", raw_org_country_expr, location_country_expr)
    contact_sql_by_name.update(
        monolith_attr("_contact_pair_sql_context")(
            "raw_practitioner", "raw.telephone_number", "raw.fax_number", country_sql("raw.country_code")
        )
    )
    keys_mod = monolith_override("overlay_keys", overlay_keys)
    return {
        **_address_overlay_common_context(schema, stage_table, run_id, location_country_expr),
        "org_address_country_expr": country_sql("addr.value->>'country'"),
        "practitioner_address_country_expr": country_sql("addr.value->>'country'"),
        "practitioner_address_postal_code_expr": (
            "COALESCE(CASE WHEN practitioner_rows.source_id='cms-npd' "
            "THEN NULLIF(TRIM(addr.value->>'postal_code'), '') END, "
            "NULLIF(TRIM(addr.value->>'postalCode'), ''))"
        ),
        **contact_sql_by_name,
        "location_key_table": keys_mod.EMPTY_LOCATION_KEYS_SQL,
        **monolith_override("overlay_batch", overlay_batch).key_fields_context(monolith_attr("_q")(schema)),
        **keys_mod.NO_ROW_VERSION_MATCH_SQL_BY_NAME,
    }


def _address_overlay_component_insert_sql(
    db_schema: str | None = None,
    stage_table: str | None = None,
    *,
    component: str,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    location_key_table: str | None = None,
) -> str:
    """Build one bounded insert for a Provider Directory overlay component."""
    template = monolith_override(
        "ADDRESS_OVERLAY_COMPONENT_INSERT_TEMPLATES", ADDRESS_OVERLAY_COMPONENT_INSERT_TEMPLATES
    ).get(component)
    scope_type = monolith_override("ADDRESS_OVERLAY_COMPONENT_SCOPE_TYPES", ADDRESS_OVERLAY_COMPONENT_SCOPE_TYPES).get(
        component
    )
    if template is None or scope_type is None:
        raise ValueError(f"unknown Provider Directory address overlay component: {component}")
    schema = db_schema if db_schema is not None else monolith_attr("_schema")()
    context = monolith_override("_address_overlay_sql_context", _address_overlay_sql_context)(
        schema, stage_table, run_id
    )
    if location_key_table:
        context["location_key_table"] = monolith_attr("_unscoped_qt")(schema, location_key_table)
        context.update(monolith_override("overlay_keys", overlay_keys).ROW_VERSION_MATCH_SQL_BY_NAME)
    context["component_scope"] = monolith_override(
        "_provider_directory_overlay_scope_filter", _provider_directory_overlay_scope_filter
    )(
        scope_type,
        run_id=run_id,
        source_ids=source_ids,
    )
    select_sql = monolith_override("address_overlay_component_select_sql", address_overlay_component_select_sql)(
        template, context
    )
    return monolith_override("overlay_batch", overlay_batch).component_insert_sql(
        monolith_module(), context, select_sql
    )
