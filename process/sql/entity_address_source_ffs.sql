            SELECT
                'npi'::varchar AS entity_type,
                f.npi::varchar AS entity_id,
                f.npi::bigint AS npi,
                NULL::bigint AS inferred_npi,
                NULL::float8 AS inference_confidence,
                NULL::varchar AS inference_method,
                {{ENTITY_NAME_SQL}} AS entity_name,
                {{ENTITY_SUBTYPE_SQL}} AS entity_subtype,
                'secondary'::varchar AS type,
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
                NULL::varchar AS first_line,
                NULL::varchar AS second_line,
                fa.city::varchar AS city_name,
                fa.state::varchar AS state_name,
                LEFT(fa.zip_code, 5)::varchar AS postal_code,
                'US'::varchar AS country_code,
                NULL::varchar AS telephone_number,
                NULL::varchar AS fax_number,
                NULL::varchar AS formatted_address,
                NULL::numeric AS lat,
                NULL::numeric AS long,
                fa.reporting_period_end::date AS date_added,
                NULL::varchar AS place_id,
                {{ADDRESS_KEY_SQL}} AS address_key,
                COALESCE(f.imported_at, {{SEMANTIC_NOW_SQL}})::timestamp AS updated_at,
                'provider_enrollment_ffs_address'::varchar AS address_source,
                ('provider_enrollment_ffs_address:' || COALESCE(fa.enrollment_id, fa.record_hash::varchar))::varchar AS source_record_id,
                false::boolean AS is_telehealth_only
              FROM {{DB_SCHEMA}}.provider_enrollment_ffs_address AS fa
              JOIN {{DB_SCHEMA}}.provider_enrollment_ffs AS f
                ON f.enrollment_id = fa.enrollment_id
              {{NPI_JOIN_SQL}}
              {{PA_FROM_SQL}}
             WHERE f.npi IS NOT NULL
               AND {{ADDRESS_PREDICATE_SQL}}
