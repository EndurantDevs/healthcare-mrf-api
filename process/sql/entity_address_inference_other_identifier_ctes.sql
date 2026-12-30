    hospital_other_identifier_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(oi.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT oi.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.npi_other_identifier AS oi
            ON oi.npi IS NOT NULL
           AND regexp_replace(COALESCE(oi.other_provider_identifier, ''), '[^A-Za-z0-9]', '', 'g')
               = regexp_replace(COALESCE(t.entity_id, ''), '[^A-Za-z0-9]', '', 'g')
           AND (
                UPPER(COALESCE(oi.other_provider_identifier_state, '')) = UPPER(COALESCE(t.state_name, ''))
                OR COALESCE(oi.other_provider_identifier_state, '') = ''
           )
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'Hospital'
           AND COALESCE(t.entity_id, '') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    hospital_other_identifier_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            3::int AS winner_priority,
            0.96::double precision AS winner_confidence,
            'hospital_nppes_other_identifier'::varchar AS winner_method
          FROM hospital_other_identifier_candidates
         WHERE candidate_npi_count = 1
    ),
    fqhc_other_identifier_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(oi.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT oi.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
           AND COALESCE(fa.medicare_ccn, '') <> ''
          JOIN {{DB_SCHEMA}}.npi_other_identifier AS oi
            ON oi.npi IS NOT NULL
           AND regexp_replace(COALESCE(oi.other_provider_identifier, ''), '[^A-Za-z0-9]', '', 'g')
               = regexp_replace(COALESCE(fa.medicare_ccn, ''), '[^A-Za-z0-9]', '', 'g')
           AND (
                UPPER(COALESCE(oi.other_provider_identifier_state, '')) = UPPER(COALESCE(t.state_name, ''))
                OR COALESCE(oi.other_provider_identifier_state, '') = ''
           )
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_other_identifier_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            15::int AS winner_priority,
            0.96::double precision AS winner_confidence,
            'fqhc_nppes_other_identifier'::varchar AS winner_method
          FROM fqhc_other_identifier_candidates
         WHERE candidate_npi_count = 1
    )
