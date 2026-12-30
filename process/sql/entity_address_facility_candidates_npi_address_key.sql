        SELECT
            target.location_key,
            target.address_key,
            target.facility_anchor_id,
            target.facility_type,
            target.entity_name,
            target.first_line,
            target.city_name,
            target.state_name,
            target.postal_code,
            target.telephone_number,
            a.npi::bigint AS candidate_npi,
            CASE
                WHEN target.facility_type = 'Hospital' THEN 'hospital_nppes_address_key'
                ELSE 'fqhc_nppes_address_key'
            END::varchar AS candidate_method,
            CASE WHEN target.facility_type = 'Hospital' THEN 55 ELSE 75 END::int AS candidate_priority,
            CASE WHEN target.facility_type = 'Hospital' THEN 0.93 ELSE 0.925 END::double precision AS match_confidence,
            jsonb_build_object('source', 'nppes', 'matched_on', 'address_key', 'address_type', a.type) AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.address_key = target.address_key
           AND a.npi IS NOT NULL
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.npi = a.npi
           AND n.entity_type_code = 2
          JOIN {{DB_SCHEMA}}.npi_taxonomy AS nt
            ON nt.npi = a.npi
           AND nt.healthcare_provider_primary_taxonomy_switch = 'Y'
           AND (
                (
                    target.facility_type = 'FQHC'
                    AND nt.healthcare_provider_taxonomy_code = '261QF0400X'
                )
                OR (
                    target.facility_type = 'Hospital'
                    AND nt.healthcare_provider_taxonomy_code IN (
                {{HOSPITAL_TAXONOMY_CODES_SQL}}
                    )
                )
           )
         WHERE target.address_key IS NOT NULL

        UNION ALL

        SELECT
            target.location_key,
            target.address_key,
            target.facility_anchor_id,
            target.facility_type,
            target.entity_name,
            target.first_line,
            target.city_name,
            target.state_name,
            target.postal_code,
            target.telephone_number,
            a.npi::bigint AS candidate_npi,
            'fqhc_nppes_dba_phone_zip'::varchar AS candidate_method,
            68::int AS candidate_priority,
            0.91::double precision AS match_confidence,
            jsonb_build_object(
                'source', 'nppes',
                'matched_on', 'dba_phone_zip',
                'address_type', a.type,
                'taxonomy_code', nt.healthcare_provider_taxonomy_code,
                'do_business_as_text', n.do_business_as_text
            ) AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.entity_type_code = 2
           AND regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.entity_name, '')), '[^a-z0-9]', '', 'g')
           AND regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g') <> ''
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi = n.npi
           AND a.type = 'primary'
           AND a.npi IS NOT NULL
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(target.postal_code, ''), 5)
           AND regexp_replace(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g') = regexp_replace(COALESCE(target.telephone_number, ''), '[^0-9]', '', 'g')
           AND LENGTH(regexp_replace(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g')) = 10
           AND LENGTH(regexp_replace(COALESCE(target.telephone_number, ''), '[^0-9]', '', 'g')) = 10
          JOIN {{DB_SCHEMA}}.npi_taxonomy AS nt
            ON nt.npi = n.npi
           AND nt.healthcare_provider_primary_taxonomy_switch = 'Y'
           AND nt.healthcare_provider_taxonomy_code = '261QF0400X'
         WHERE target.facility_type = 'FQHC'

        UNION ALL

        SELECT
            target.location_key,
            target.address_key,
            target.facility_anchor_id,
            target.facility_type,
            target.entity_name,
            target.first_line,
            target.city_name,
            target.state_name,
            target.postal_code,
            target.telephone_number,
            a.npi::bigint AS candidate_npi,
            'hospital_nppes_dba_zip_state'::varchar AS candidate_method,
            82::int AS candidate_priority,
            0.84::double precision AS match_confidence,
            jsonb_build_object(
                'source', 'nppes',
                'matched_on', 'hospital_dba_zip_state',
                'address_type', a.type,
                'taxonomy_code', nt.healthcare_provider_taxonomy_code,
                'do_business_as_text', n.do_business_as_text
            ) AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.entity_type_code = 2
           AND regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.entity_name, '')), '[^a-z0-9]', '', 'g')
           AND regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g') <> ''
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi = n.npi
           AND a.npi IS NOT NULL
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(target.postal_code, ''), 5)
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(target.state_name, ''))
          JOIN {{DB_SCHEMA}}.npi_taxonomy AS nt
            ON nt.npi = n.npi
           AND nt.healthcare_provider_primary_taxonomy_switch = 'Y'
           AND nt.healthcare_provider_taxonomy_code IN (
                {{HOSPITAL_TAXONOMY_CODES_SQL}}
           )
         WHERE target.facility_type = 'Hospital'
