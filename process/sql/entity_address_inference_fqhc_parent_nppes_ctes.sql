    fqhc_parent_nppes_exact_primary_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(n.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT n.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.entity_type_code = 2
           AND (
                regexp_replace(LOWER(COALESCE(n.provider_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.provider_other_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
           )
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi = n.npi
           AND a.type = 'primary'
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(to_jsonb(fa)->>'health_center_organization_zip_code', ''), 5)
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(to_jsonb(fa)->>'health_center_organization_state', ''))
           AND regexp_replace(LOWER(COALESCE(a.first_line, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g')
          JOIN primary_taxonomy AS pt
            ON pt.npi = n.npi
           AND pt.taxonomy_code = '261QF0400X'
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g') <> ''
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_parent_nppes_exact_primary_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            41::int AS winner_priority,
            0.885::double precision AS winner_confidence,
            'fqhc_parent_nppes_exact_address_primary'::varchar AS winner_method
          FROM fqhc_parent_nppes_exact_primary_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_parent_nppes_exact_all_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(n.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT n.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.entity_type_code = 2
           AND (
                regexp_replace(LOWER(COALESCE(n.provider_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.provider_other_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
           )
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi = n.npi
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(to_jsonb(fa)->>'health_center_organization_zip_code', ''), 5)
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(to_jsonb(fa)->>'health_center_organization_state', ''))
           AND regexp_replace(LOWER(COALESCE(a.first_line, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g')
          JOIN primary_taxonomy AS pt
            ON pt.npi = n.npi
           AND pt.taxonomy_code = '261QF0400X'
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g') <> ''
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_parent_nppes_exact_all_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            44::int AS winner_priority,
            0.865::double precision AS winner_confidence,
            'fqhc_parent_nppes_exact_address'::varchar AS winner_method
          FROM fqhc_parent_nppes_exact_all_candidates AS all_candidates
         WHERE candidate_npi_count = 1
           AND NOT EXISTS (
                SELECT 1
                  FROM fqhc_parent_nppes_exact_primary_candidates AS primary_candidates
                 WHERE primary_candidates.entity_type = all_candidates.entity_type
                   AND primary_candidates.entity_id = all_candidates.entity_id
                   AND primary_candidates.type = all_candidates.type
                   AND primary_candidates.checksum = all_candidates.checksum
           )
    ),
    fqhc_parent_nppes_name_state_primary_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(n.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT n.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.entity_type_code = 2
           AND (
                regexp_replace(LOWER(COALESCE(n.provider_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.provider_other_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
           )
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi = n.npi
           AND a.type = 'primary'
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(to_jsonb(fa)->>'health_center_organization_state', fa.state, ''))
          JOIN primary_taxonomy AS pt
            ON pt.npi = n.npi
           AND pt.taxonomy_code = '261QF0400X'
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_parent_nppes_name_state_primary_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            42::int AS winner_priority,
            0.875::double precision AS winner_confidence,
            'fqhc_parent_nppes_name_state_primary'::varchar AS winner_method
          FROM fqhc_parent_nppes_name_state_primary_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_parent_nppes_name_state_all_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(n.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT n.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.entity_type_code = 2
           AND (
                regexp_replace(LOWER(COALESCE(n.provider_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.provider_other_organization_name, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g')
           )
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi = n.npi
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(to_jsonb(fa)->>'health_center_organization_state', fa.state, ''))
          JOIN primary_taxonomy AS pt
            ON pt.npi = n.npi
           AND pt.taxonomy_code = '261QF0400X'
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_name', '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_parent_nppes_name_state_all_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            45::int AS winner_priority,
            0.86::double precision AS winner_confidence,
            'fqhc_parent_nppes_name_state'::varchar AS winner_method
          FROM fqhc_parent_nppes_name_state_all_candidates AS all_candidates
         WHERE candidate_npi_count = 1
           AND NOT EXISTS (
                SELECT 1
                  FROM fqhc_parent_nppes_name_state_primary_candidates AS primary_candidates
                 WHERE primary_candidates.entity_type = all_candidates.entity_type
                   AND primary_candidates.entity_id = all_candidates.entity_id
                   AND primary_candidates.type = all_candidates.type
                   AND primary_candidates.checksum = all_candidates.checksum
           )
    ),
    fqhc_parent_nppes_address_primary_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(n.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT n.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(to_jsonb(fa)->>'health_center_organization_zip_code', ''), 5)
           AND a.type = 'primary'
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(to_jsonb(fa)->>'health_center_organization_state', ''))
           AND regexp_replace(LOWER(COALESCE(a.first_line, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g')
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.npi = a.npi
           AND n.entity_type_code = 2
          JOIN primary_taxonomy AS pt
            ON pt.npi = n.npi
           AND pt.taxonomy_code = '261QF0400X'
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_parent_nppes_address_primary_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            43::int AS winner_priority,
            0.87::double precision AS winner_confidence,
            'fqhc_parent_nppes_address_primary'::varchar AS winner_method
          FROM fqhc_parent_nppes_address_primary_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_parent_nppes_address_all_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(n.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT n.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(to_jsonb(fa)->>'health_center_organization_zip_code', ''), 5)
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(to_jsonb(fa)->>'health_center_organization_state', ''))
           AND regexp_replace(LOWER(COALESCE(a.first_line, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g')
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.npi = a.npi
           AND n.entity_type_code = 2
          JOIN primary_taxonomy AS pt
            ON pt.npi = n.npi
           AND pt.taxonomy_code = '261QF0400X'
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(to_jsonb(fa)->>'health_center_organization_address_line1', '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_parent_nppes_address_all_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            46::int AS winner_priority,
            0.855::double precision AS winner_confidence,
            'fqhc_parent_nppes_address'::varchar AS winner_method
          FROM fqhc_parent_nppes_address_all_candidates AS all_candidates
         WHERE candidate_npi_count = 1
           AND NOT EXISTS (
                SELECT 1
                  FROM fqhc_parent_nppes_address_primary_candidates AS primary_candidates
                 WHERE primary_candidates.entity_type = all_candidates.entity_type
                   AND primary_candidates.entity_id = all_candidates.entity_id
                   AND primary_candidates.type = all_candidates.type
                   AND primary_candidates.checksum = all_candidates.checksum
           )
    )
