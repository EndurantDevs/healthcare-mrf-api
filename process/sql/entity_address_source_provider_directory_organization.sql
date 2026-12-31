            WITH provider_directory_organization_addresses AS (
                SELECT
                    organization.npi::bigint AS provider_npi,
                    organization.name::varchar AS provider_name,
                    organization.source_id,
                    organization.resource_id AS organization_resource_id,
                    organization.updated_at AS organization_updated_at,
                    addr.ordinal::bigint AS address_ordinal,
                    NULLIF(TRIM(addr.value->'line'->>0), '')::varchar AS first_line,
                    NULLIF(TRIM(addr.value->'line'->>1), '')::varchar AS second_line,
                    NULLIF(TRIM(addr.value->>'city'), '')::varchar AS city_name,
                    NULLIF(TRIM(addr.value->>'state'), '')::varchar AS state_name,
                    NULLIF(TRIM(addr.value->>'postalCode'), '')::varchar AS postal_code,
                    CASE
                        WHEN UPPER(REGEXP_REPLACE(TRIM(COALESCE(addr.value->>'country', '')), '[^A-Za-z]+', '', 'g'))
                             IN ('', 'US', 'USA', 'UNITEDSTATES', 'UNITEDSTATESOFAMERICA')
                            THEN 'US'
                        ELSE NULLIF(TRIM(addr.value->>'country'), '')
                    END::varchar AS country_code,
                    org_phone.telephone_number::varchar AS telephone_number,
                    org_fax.fax_number::varchar AS fax_number
                  FROM {{DB_SCHEMA}}.provider_directory_organization AS organization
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
                 WHERE organization.npi IS NOT NULL
                   AND organization.npi BETWEEN 1000000000 AND 9999999999
                   AND organization.active IS DISTINCT FROM false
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
                'provider_directory_organization'::varchar AS entity_subtype,
                'practice'::varchar AS type,
                {{TAXONOMY_ARRAY_SQL}} AS taxonomy_array,
                {{PLANS_NETWORK_ARRAY_SQL}} AS plans_network_array,
                {{PROCEDURES_ARRAY_SQL}} AS procedures_array,
                {{MEDICATIONS_ARRAY_SQL}} AS medications_array,
                ARRAY[]::varchar[] AS aca_plan_array,
                ARRAY[]::varchar[] AS aca_network_array,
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
                NULL::numeric AS lat,
                NULL::numeric AS long,
                NULL::date AS date_added,
                NULL::varchar AS place_id,
                {{ADDRESS_KEY_SQL}} AS address_key,
                COALESCE(pd.organization_updated_at, {{SEMANTIC_NOW_SQL}})::timestamp AS updated_at,
                'provider_directory_fhir'::varchar AS address_source,
                (
                    'provider_directory_fhir:organization_address:'
                    || pd.source_id || ':' || pd.organization_resource_id || ':' || pd.address_ordinal::varchar
                )::varchar AS source_record_id,
                ({{IS_TELEHEALTH_ONLY_SQL}})::boolean AS is_telehealth_only
              FROM provider_directory_organization_addresses AS pd
              {{PA_FROM_SQL}}
             WHERE {{ADDRESS_PREDICATE_SQL}}
