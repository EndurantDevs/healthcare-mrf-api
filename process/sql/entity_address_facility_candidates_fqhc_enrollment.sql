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
            f.npi::bigint AS candidate_npi,
            'fqhc_ccn_match'::varchar AS candidate_method,
            20::int AS candidate_priority,
            0.965::double precision AS match_confidence,
            jsonb_build_object('source', 'provider_enrollment_fqhc', 'matched_on', 'ccn') AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND regexp_replace(UPPER(COALESCE(f.ccn, '')), '[^A-Z0-9]', '', 'g') = regexp_replace(UPPER(COALESCE(target.medicare_ccn, '')), '[^A-Z0-9]', '', 'g')
         WHERE target.facility_type = 'FQHC'
           AND COALESCE(target.medicare_ccn, '') <> ''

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
            f.npi::bigint AS candidate_npi,
            'fqhc_enrollment_exact_match'::varchar AS candidate_method,
            30::int AS candidate_priority,
            0.97::double precision AS match_confidence,
            jsonb_build_object('source', 'provider_enrollment_fqhc', 'matched_on', 'site_name_address') AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND LEFT(COALESCE(f.zip_code, ''), 5) = LEFT(COALESCE(target.postal_code, ''), 5)
           AND UPPER(COALESCE(f.state, '')) = UPPER(COALESCE(target.state_name, ''))
           AND regexp_replace(LOWER(COALESCE(f.address_line_1, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.first_line, '')), '[^a-z0-9]', '', 'g')
           AND (
                regexp_replace(LOWER(COALESCE(f.organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.entity_name, '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(f.doing_business_as_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.entity_name, '')), '[^a-z0-9]', '', 'g')
           )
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
            f.npi::bigint AS candidate_npi,
            'fqhc_parent_enrollment_exact_address'::varchar AS candidate_method,
            35::int AS candidate_priority,
            0.94::double precision AS match_confidence,
            jsonb_build_object('source', 'provider_enrollment_fqhc', 'matched_on', 'hrsa_parent_name_address') AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND LEFT(COALESCE(f.zip_code, ''), 5) = LEFT(COALESCE(target.health_center_organization_zip_code, ''), 5)
           AND UPPER(COALESCE(f.state, '')) = UPPER(COALESCE(target.health_center_organization_state, ''))
           AND regexp_replace(LOWER(COALESCE(f.address_line_1, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.health_center_organization_address_line1, '')), '[^a-z0-9]', '', 'g')
           AND (
                regexp_replace(LOWER(COALESCE(f.organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.health_center_name, '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(f.doing_business_as_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.health_center_name, '')), '[^a-z0-9]', '', 'g')
           )
         WHERE target.facility_type = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(target.health_center_name, '')), '[^a-z0-9]', '', 'g') <> ''
           AND regexp_replace(LOWER(COALESCE(target.health_center_organization_address_line1, '')), '[^a-z0-9]', '', 'g') <> ''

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
            f.npi::bigint AS candidate_npi,
            'fqhc_enrollment_phone_zip'::varchar AS candidate_method,
            40::int AS candidate_priority,
            0.93::double precision AS match_confidence,
            jsonb_build_object('source', 'provider_enrollment_fqhc', 'matched_on', 'phone_zip') AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND LEFT(COALESCE(f.zip_code, ''), 5) = LEFT(COALESCE(target.postal_code, ''), 5)
           AND regexp_replace(COALESCE(f.telephone_number, ''), '[^0-9]', '', 'g') = regexp_replace(COALESCE(target.telephone_number, ''), '[^0-9]', '', 'g')
           AND LENGTH(regexp_replace(COALESCE(f.telephone_number, ''), '[^0-9]', '', 'g')) = 10
           AND LENGTH(regexp_replace(COALESCE(target.telephone_number, ''), '[^0-9]', '', 'g')) = 10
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
            f.npi::bigint AS candidate_npi,
            'fqhc_parent_enrollment_address'::varchar AS candidate_method,
            50::int AS candidate_priority,
            0.90::double precision AS match_confidence,
            jsonb_build_object('source', 'provider_enrollment_fqhc', 'matched_on', 'hrsa_parent_address') AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND LEFT(COALESCE(f.zip_code, ''), 5) = LEFT(COALESCE(target.health_center_organization_zip_code, ''), 5)
           AND UPPER(COALESCE(f.state, '')) = UPPER(COALESCE(target.health_center_organization_state, ''))
           AND regexp_replace(LOWER(COALESCE(f.address_line_1, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.health_center_organization_address_line1, '')), '[^a-z0-9]', '', 'g')
         WHERE target.facility_type = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(target.health_center_organization_address_line1, '')), '[^a-z0-9]', '', 'g') <> ''
