    fqhc_exact_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(f.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT f.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND LEFT(COALESCE(f.zip_code, ''), 5) = LEFT(COALESCE(t.postal_code, ''), 5)
           AND UPPER(COALESCE(f.state, '')) = UPPER(COALESCE(t.state_name, ''))
           AND regexp_replace(LOWER(COALESCE(f.address_line_1, '')), '[^a-z0-9]', '', 'g')
               = regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g')
           AND (
                regexp_replace(LOWER(COALESCE(f.organization_name, '')), '[^a-z0-9]', '', 'g')
                    = regexp_replace(LOWER(COALESCE(t.entity_name, '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(f.doing_business_as_name, '')), '[^a-z0-9]', '', 'g')
                    = regexp_replace(LOWER(COALESCE(t.entity_name, '')), '[^a-z0-9]', '', 'g')
           )
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_exact_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            20::int AS winner_priority,
            0.97::double precision AS winner_confidence,
            'fqhc_enrollment_exact_match'::varchar AS winner_method
          FROM fqhc_exact_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_ccn_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(f.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT f.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
           AND COALESCE(fa.medicare_ccn, '') <> ''
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.ccn = fa.medicare_ccn
           AND f.npi IS NOT NULL
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_ccn_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            10::int AS winner_priority,
            0.965::double precision AS winner_confidence,
            'fqhc_ccn_match'::varchar AS winner_method
          FROM fqhc_ccn_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_parent_exact_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(f.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT f.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND LEFT(COALESCE(f.zip_code, ''), 5) = LEFT(COALESCE(to_jsonb(fa)->>'health_center_organization_zip_code', ''), 5)
           AND UPPER(COALESCE(f.state, '')) = UPPER(COALESCE(to_jsonb(fa)->>'health_center_organization_state', ''))
           AND regexp_replace(LOWER(COALESCE(f.address_line_1, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g')
           AND (
                regexp_replace(LOWER(COALESCE(f.organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(f.doing_business_as_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
           )
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g') <> ''
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_parent_exact_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            25::int AS winner_priority,
            0.94::double precision AS winner_confidence,
            'fqhc_parent_enrollment_exact_address'::varchar AS winner_method
          FROM fqhc_parent_exact_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_parent_name_state_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(f.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT f.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND UPPER(COALESCE(f.state, '')) = UPPER(COALESCE(to_jsonb(fa)->>'health_center_organization_state', fa.state, ''))
           AND (
                regexp_replace(LOWER(COALESCE(f.organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(f.doing_business_as_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
           )
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_parent_name_state_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            37::int AS winner_priority,
            0.91::double precision AS winner_confidence,
            'fqhc_parent_enrollment_name_state'::varchar AS winner_method
          FROM fqhc_parent_name_state_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_parent_address_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(f.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT f.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND LEFT(COALESCE(f.zip_code, ''), 5) = LEFT(COALESCE(to_jsonb(fa)->>'health_center_organization_zip_code', ''), 5)
           AND UPPER(COALESCE(f.state, '')) = UPPER(COALESCE(to_jsonb(fa)->>'health_center_organization_state', ''))
           AND regexp_replace(LOWER(COALESCE(f.address_line_1, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g')
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_parent_address_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            38::int AS winner_priority,
            0.90::double precision AS winner_confidence,
            'fqhc_parent_enrollment_address'::varchar AS winner_method
          FROM fqhc_parent_address_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_enrollment_address_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(f.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT f.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND LEFT(COALESCE(f.zip_code, ''), 5) = LEFT(COALESCE(t.postal_code, ''), 5)
           AND UPPER(COALESCE(f.state, '')) = UPPER(COALESCE(t.state_name, ''))
           AND regexp_replace(LOWER(COALESCE(f.address_line_1, '')), '[^a-z0-9]', '', 'g')
               = regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g')
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_enrollment_address_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            30::int AS winner_priority,
            0.955::double precision AS winner_confidence,
            'fqhc_enrollment_exact_address'::varchar AS winner_method
          FROM fqhc_enrollment_address_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_enrollment_phone_zip_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(f.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT f.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND LEFT(COALESCE(f.zip_code, ''), 5) = LEFT(COALESCE(t.postal_code, ''), 5)
           AND regexp_replace(COALESCE(f.telephone_number, ''), '[^0-9]', '', 'g')
               = regexp_replace(COALESCE(t.telephone_number, ''), '[^0-9]', '', 'g')
           AND LENGTH(regexp_replace(COALESCE(f.telephone_number, ''), '[^0-9]', '', 'g')) = 10
           AND LENGTH(regexp_replace(COALESCE(t.telephone_number, ''), '[^0-9]', '', 'g')) = 10
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_enrollment_phone_zip_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            35::int AS winner_priority,
            0.93::double precision AS winner_confidence,
            'fqhc_enrollment_phone_zip'::varchar AS winner_method
          FROM fqhc_enrollment_phone_zip_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_enrollment_phone_name_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(f.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT f.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.provider_enrollment_fqhc AS f
            ON f.npi IS NOT NULL
           AND UPPER(COALESCE(f.state, '')) = UPPER(COALESCE(t.state_name, ''))
           AND regexp_replace(COALESCE(f.telephone_number, ''), '[^0-9]', '', 'g')
               = regexp_replace(COALESCE(t.telephone_number, ''), '[^0-9]', '', 'g')
           AND LENGTH(regexp_replace(COALESCE(f.telephone_number, ''), '[^0-9]', '', 'g')) = 10
           AND LENGTH(regexp_replace(COALESCE(t.telephone_number, ''), '[^0-9]', '', 'g')) = 10
           AND (
                regexp_replace(LOWER(COALESCE(f.organization_name, '')), '[^a-z0-9]', '', 'g')
                    = regexp_replace(LOWER(COALESCE(t.entity_name, '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(f.doing_business_as_name, '')), '[^a-z0-9]', '', 'g')
                    = regexp_replace(LOWER(COALESCE(t.entity_name, '')), '[^a-z0-9]', '', 'g')
           )
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(t.entity_name, '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_enrollment_phone_name_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            36::int AS winner_priority,
            0.94::double precision AS winner_confidence,
            'fqhc_enrollment_phone_name'::varchar AS winner_method
          FROM fqhc_enrollment_phone_name_candidates
         WHERE candidate_npi_count = 1
    )
