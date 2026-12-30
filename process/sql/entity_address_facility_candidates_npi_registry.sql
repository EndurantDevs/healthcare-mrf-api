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
            n.npi::bigint AS candidate_npi,
            'hospital_nppes_name_address'::varchar AS candidate_method,
            60::int AS candidate_priority,
            0.94::double precision AS match_confidence,
            jsonb_build_object('source', 'nppes', 'matched_on', 'hospital_name_address') AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.entity_type_code = 2
           AND (
                regexp_replace(LOWER(COALESCE(n.provider_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.entity_name, '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.provider_other_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.entity_name, '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.entity_name, '')), '[^a-z0-9]', '', 'g')
           )
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi = n.npi
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(target.postal_code, ''), 5)
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(target.state_name, ''))
           AND regexp_replace(LOWER(COALESCE(a.first_line, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.first_line, '')), '[^a-z0-9]', '', 'g')
          JOIN {{DB_SCHEMA}}.npi_taxonomy AS nt
            ON nt.npi = n.npi
           AND nt.healthcare_provider_primary_taxonomy_switch = 'Y'
           AND nt.healthcare_provider_taxonomy_code IN (
                {{HOSPITAL_TAXONOMY_CODES_SQL}}
           )
         WHERE target.facility_type = 'Hospital'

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
            n.npi::bigint AS candidate_npi,
            CASE WHEN a.type = 'primary'
                THEN 'fqhc_parent_nppes_exact_address_primary'
                ELSE 'fqhc_parent_nppes_exact_address'
            END::varchar AS candidate_method,
            CASE WHEN a.type = 'primary' THEN 70 ELSE 90 END::int AS candidate_priority,
            CASE WHEN a.type = 'primary' THEN 0.885 ELSE 0.865 END::double precision AS match_confidence,
            jsonb_build_object('source', 'nppes', 'matched_on', 'hrsa_parent_name_address', 'address_type', a.type) AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.entity_type_code = 2
           AND (
                regexp_replace(LOWER(COALESCE(n.provider_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.health_center_name, '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.provider_other_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.health_center_name, '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.health_center_name, '')), '[^a-z0-9]', '', 'g')
           )
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi = n.npi
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(target.health_center_organization_zip_code, ''), 5)
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(target.health_center_organization_state, ''))
           AND regexp_replace(LOWER(COALESCE(a.first_line, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.health_center_organization_address_line1, '')), '[^a-z0-9]', '', 'g')
          JOIN {{DB_SCHEMA}}.npi_taxonomy AS nt
            ON nt.npi = n.npi
           AND nt.healthcare_provider_primary_taxonomy_switch = 'Y'
           AND nt.healthcare_provider_taxonomy_code = '261QF0400X'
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
            a.npi::bigint AS candidate_npi,
            'npi_fqhc_exact_address'::varchar AS candidate_method,
            80::int AS candidate_priority,
            0.945::double precision AS match_confidence,
            jsonb_build_object('source', 'nppes', 'matched_on', 'site_address') AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi IS NOT NULL
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(target.postal_code, ''), 5)
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(target.state_name, ''))
           AND regexp_replace(LOWER(COALESCE(a.first_line, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(target.first_line, '')), '[^a-z0-9]', '', 'g')
          JOIN {{DB_SCHEMA}}.npi_taxonomy AS nt
            ON nt.npi = a.npi
           AND nt.healthcare_provider_primary_taxonomy_switch = 'Y'
           AND nt.healthcare_provider_taxonomy_code = '261QF0400X'
         WHERE target.facility_type = 'FQHC'
