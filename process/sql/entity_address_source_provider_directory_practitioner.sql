            WITH provider_directory_practitioner_locations AS (
                SELECT
                    practitioner.npi::bigint AS provider_npi,
                    practitioner.full_name::varchar AS provider_name,
                    practitioner.updated_at AS provider_updated_at,
                    role.source_id,
                    role.resource_id AS role_resource_id,
                    role.updated_at AS role_updated_at,
                    plan_network_evidence.plan_identifiers,
                    plan_network_evidence.network_names,
                    loc.resource_id AS location_resource_id,
                    loc.name::varchar AS location_name,
                    loc.first_line::varchar AS first_line,
                    loc.second_line::varchar AS second_line,
                    loc.city_name::varchar AS city_name,
                    COALESCE(NULLIF(loc.state_name, ''), loc.state_code)::varchar AS state_name,
                    loc.postal_code::varchar AS postal_code,
                    COALESCE(NULLIF(loc.country_code, ''), 'US')::varchar AS country_code,
                    COALESCE(
                        CASE
                            WHEN loc.phone_number IS NOT NULL THEN loc.telephone_number
                        END,
                        role_phone.telephone_number
                    )::varchar AS telephone_number,
                    loc.fax_number::varchar AS fax_number,
                    loc.latitude::varchar AS latitude,
                    loc.longitude::varchar AS longitude,
                    loc.updated_at AS location_updated_at,
                    {{ADDRESS_KEY_SQL}} AS address_key,
                    ({{IS_TELEHEALTH_ONLY_SQL}})::boolean AS is_telehealth_only
                  FROM {{DB_SCHEMA}}.provider_directory_practitioner_role AS role
                  JOIN {{DB_SCHEMA}}.provider_directory_practitioner AS practitioner
                    ON practitioner.source_id = role.source_id
                   AND practitioner.resource_id = NULLIF(
                        regexp_replace(COALESCE(role.practitioner_ref, ''), '^.*/', ''),
                        ''
                   )
                  {{PLAN_NETWORK_JOIN_SQL}}
                  {{LOCATION_REFS_SQL}}
                  JOIN LATERAL (
                      SELECT NULLIF(regexp_replace(location_ref.value, '^.*/', ''), '') AS resource_id
                  ) AS location_ref_id ON location_ref_id.resource_id IS NOT NULL
                  JOIN {{DB_SCHEMA}}.provider_directory_location AS loc
                    ON loc.source_id = role.source_id
                   AND loc.resource_id = location_ref_id.resource_id
                  LEFT JOIN LATERAL (
                      SELECT telecom.value->>'value' AS telephone_number
                        FROM jsonb_array_elements(COALESCE(role.telecom::jsonb, '[]'::jsonb)) AS telecom(value)
                       WHERE telecom.value->>'system' = 'phone'
                         AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL
                       LIMIT 1
                  ) AS role_phone ON TRUE
                 WHERE practitioner.npi IS NOT NULL
                   AND practitioner.npi BETWEEN 1000000000 AND 9999999999
                   AND practitioner.active IS DISTINCT FROM false
                   AND role.active IS DISTINCT FROM false
                   AND (loc.status IS NULL OR lower(loc.status) <> 'inactive')
                   AND {{ADDRESS_PREDICATE_SQL}}
                   {{SCOPE_FILTER_SQL}}
            )
            {{PA_CTE_SQL}}
            SELECT
                'npi'::varchar AS entity_type,
                pd.provider_npi::varchar AS entity_id,
                pd.provider_npi::bigint AS npi,
                NULL::bigint AS inferred_npi,
                NULL::float8 AS inference_confidence,
                NULL::varchar AS inference_method,
                pd.provider_name::varchar AS entity_name,
                'provider_directory_practitioner'::varchar AS entity_subtype,
                'practice'::varchar AS type,
                {{TAXONOMY_ARRAY_SQL}} AS taxonomy_array,
                {{PLANS_NETWORK_ARRAY_SQL}} AS plans_network_array,
                {{PROCEDURES_ARRAY_SQL}} AS procedures_array,
                {{MEDICATIONS_ARRAY_SQL}} AS medications_array,
                COALESCE(pd.plan_identifiers, ARRAY[]::varchar[])::varchar[] AS aca_plan_array,
                COALESCE(pd.network_names, ARRAY[]::varchar[])::varchar[] AS aca_network_array,
                ARRAY[]::varchar[] AS ptg_plan_array,
                ARRAY[]::varchar[] AS ptg_source_array,
                ARRAY[]::varchar[] AS group_plan_array,
                '{{BASE_ADDRESS_VERSION}}'::varchar AS base_address_version,
                pd.first_line::varchar AS first_line,
                pd.second_line::varchar AS second_line,
                pd.city_name::varchar AS city_name,
                pd.state_name::varchar AS state_name,
                pd.postal_code::varchar AS postal_code,
                pd.country_code::varchar AS country_code,
                pd.telephone_number::varchar AS telephone_number,
                pd.fax_number::varchar AS fax_number,
                NULL::varchar AS formatted_address,
                {{LAT_SQL}} AS lat,
                {{LONG_SQL}} AS long,
                NULL::date AS date_added,
                NULL::varchar AS place_id,
                pd.address_key AS address_key,
                COALESCE(pd.role_updated_at, pd.location_updated_at, pd.provider_updated_at)::timestamp AS updated_at,
                'provider_directory_fhir'::varchar AS address_source,
                (
                    'provider_directory_fhir:practitioner_role:'
                    || pd.source_id || ':' || pd.role_resource_id || ':' || pd.location_resource_id
                )::varchar AS source_record_id,
                pd.is_telehealth_only::boolean AS is_telehealth_only
              FROM provider_directory_practitioner_locations AS pd
              {{PA_FROM_SQL}}
