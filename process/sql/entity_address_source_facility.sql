            WITH facility_ccn_npi_candidates AS (
                {{FACILITY_CCN_CANDIDATES_SQL}}
            ),
            facility_ccn_unique_npi AS (
                SELECT
                    facility_type,
                    ccn_key,
                    MIN(candidate_npi)::bigint AS npi,
                    MAX(confidence)::float8 AS confidence,
                    CASE
                        WHEN COUNT(DISTINCT candidate_method) = 1 THEN MIN(candidate_method)
                        WHEN facility_type = 'FQHC' THEN 'fqhc_pecos_ccn_unique'
                        ELSE 'hospital_pecos_ccn_unique'
                    END::varchar AS inference_method
                  FROM facility_ccn_npi_candidates
                 WHERE candidate_npi IS NOT NULL
                   AND COALESCE(ccn_key, '') <> ''
              GROUP BY facility_type, ccn_key
                HAVING COUNT(DISTINCT candidate_npi) = 1
            ){{FACILITY_TAXONOMY_CTES_SQL}}
            SELECT
                'facility_anchor'::varchar AS entity_type,
                fa.id::varchar AS entity_id,
                fa.npi::bigint AS npi,
                CASE WHEN fa.npi IS NULL THEN ccn_npi.npi ELSE NULL::bigint END AS inferred_npi,
                CASE WHEN fa.npi IS NULL AND ccn_npi.npi IS NOT NULL THEN ccn_npi.confidence ELSE NULL::float8 END AS inference_confidence,
                CASE WHEN fa.npi IS NULL AND ccn_npi.npi IS NOT NULL THEN ccn_npi.inference_method ELSE NULL::varchar END AS inference_method,
                fa.name::varchar AS entity_name,
                fa.facility_type::varchar AS entity_subtype,
                'site'::varchar AS type,
                ARRAY[0]::int[] AS taxonomy_array,
                ARRAY[0]::int[] AS plans_network_array,
                ARRAY[0]::int[] AS procedures_array,
                ARRAY[0]::int[] AS medications_array,
                ARRAY[]::varchar[] AS aca_plan_array,
                ARRAY[]::varchar[] AS aca_network_array,
                ARRAY[]::varchar[] AS ptg_plan_array,
                ARRAY[]::varchar[] AS ptg_source_array,
                ARRAY[]::varchar[] AS group_plan_array,
                '{{BASE_ADDRESS_VERSION}}'::varchar AS base_address_version,
                fa.address_line1::varchar AS first_line,
                NULL::varchar AS second_line,
                fa.city::varchar AS city_name,
                fa.state::varchar AS state_name,
                LEFT(fa.zip_code, 5)::varchar AS postal_code,
                'US'::varchar AS country_code,
                fa.telephone_number::varchar AS telephone_number,
                NULL::varchar AS fax_number,
                NULL::varchar AS formatted_address,
                fa.latitude::numeric AS lat,
                fa.longitude::numeric AS long,
                NULL::date AS date_added,
                NULL::varchar AS place_id,
                {{ADDRESS_KEY_SQL}} AS address_key,
                COALESCE(fa.updated_at, {{SEMANTIC_NOW_SQL}})::timestamp AS updated_at,
                ('facility_anchor:' || LOWER(COALESCE(fa.source_dataset, 'unknown')))::varchar AS address_source,
                ('facility_anchor:' || COALESCE(fa.id, 'unknown'))::varchar AS source_record_id,
                false::boolean AS is_telehealth_only
              FROM {{DB_SCHEMA}}.facility_anchor AS fa
              LEFT JOIN {{FACILITY_CCN_RELATION}} AS ccn_npi
                ON ccn_npi.facility_type = fa.facility_type
               AND ccn_npi.ccn_key = {{CCN_KEY_SQL}}
