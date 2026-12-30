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
            'fqhc_clinic_center_address_key'::varchar AS candidate_method,
            78::int AS candidate_priority,
            0.89::double precision AS match_confidence,
            jsonb_build_object(
                'source', 'nppes',
                'matched_on', 'address_key_clinic_center',
                'address_type', a.type,
                'taxonomy_code', nt.healthcare_provider_taxonomy_code
            ) AS evidence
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
           AND nt.healthcare_provider_taxonomy_code <> '261QF0400X'
          JOIN {{DB_SCHEMA}}.nucc_taxonomy AS nu
            ON nu.code = nt.healthcare_provider_taxonomy_code
           AND COALESCE(nu.classification, '') = 'Clinic/Center'
         WHERE target.address_key IS NOT NULL
           AND target.facility_type = 'FQHC'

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
            'fqhc_clinic_center_phone_zip'::varchar AS candidate_method,
            88::int AS candidate_priority,
            0.86::double precision AS match_confidence,
            jsonb_build_object(
                'source', 'nppes',
                'matched_on', 'phone_zip_clinic_center',
                'address_type', a.type,
                'taxonomy_code', nt.healthcare_provider_taxonomy_code
            ) AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.type = 'primary'
           AND a.npi IS NOT NULL
           AND LEFT(COALESCE(a.postal_code, ''), 5) = target.postal_code
           AND regexp_replace(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g') = regexp_replace(COALESCE(target.telephone_number, ''), '[^0-9]', '', 'g')
           AND LENGTH(regexp_replace(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g')) = 10
           AND LENGTH(regexp_replace(COALESCE(target.telephone_number, ''), '[^0-9]', '', 'g')) = 10
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.npi = a.npi
           AND n.entity_type_code = 2
          JOIN {{DB_SCHEMA}}.npi_taxonomy AS nt
            ON nt.npi = a.npi
           AND nt.healthcare_provider_primary_taxonomy_switch = 'Y'
           AND nt.healthcare_provider_taxonomy_code <> '261QF0400X'
          JOIN {{DB_SCHEMA}}.nucc_taxonomy AS nu
            ON nu.code = nt.healthcare_provider_taxonomy_code
           AND COALESCE(nu.classification, '') = 'Clinic/Center'
         WHERE target.facility_type = 'FQHC'
