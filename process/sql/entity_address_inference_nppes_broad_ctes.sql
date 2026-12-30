    npi_fqhc_exact_address_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(a.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT a.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi IS NOT NULL
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(t.postal_code, ''), 5)
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(t.state_name, ''))
           AND regexp_replace(LOWER(COALESCE(a.first_line, '')), '[^a-z0-9]', '', 'g')
               = regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g')
          JOIN fqhc_npis AS fq
            ON fq.npi = a.npi
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    npi_fqhc_exact_address_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            40::int AS winner_priority,
            0.945::double precision AS winner_confidence,
            'npi_fqhc_exact_address'::varchar AS winner_method
          FROM npi_fqhc_exact_address_candidates
         WHERE candidate_npi_count = 1
    ),
    npi_fqhc_phone_zip_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(a.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT a.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi IS NOT NULL
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(t.postal_code, ''), 5)
           AND regexp_replace(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g')
               = regexp_replace(COALESCE(t.telephone_number, ''), '[^0-9]', '', 'g')
           AND LENGTH(regexp_replace(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g')) = 10
           AND LENGTH(regexp_replace(COALESCE(t.telephone_number, ''), '[^0-9]', '', 'g')) = 10
          JOIN fqhc_npis AS fq
            ON fq.npi = a.npi
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    npi_fqhc_phone_zip_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            50::int AS winner_priority,
            0.90::double precision AS winner_confidence,
            'npi_fqhc_phone_zip'::varchar AS winner_method
          FROM npi_fqhc_phone_zip_candidates
         WHERE candidate_npi_count = 1
    ),
    npi_fqhc_clinic_phone_zip_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(a.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT a.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.type = 'primary'
           AND a.npi IS NOT NULL
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(t.postal_code, ''), 5)
           AND regexp_replace(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g')
               = regexp_replace(COALESCE(t.telephone_number, ''), '[^0-9]', '', 'g')
           AND LENGTH(regexp_replace(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g')) = 10
           AND LENGTH(regexp_replace(COALESCE(t.telephone_number, ''), '[^0-9]', '', 'g')) = 10
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.npi = a.npi
           AND n.entity_type_code = 2
          JOIN primary_taxonomy AS pt
            ON pt.npi = a.npi
           AND pt.taxonomy_code <> '261QF0400X'
          JOIN {{DB_SCHEMA}}.nucc_taxonomy AS nu
            ON nu.code = pt.taxonomy_code
           AND COALESCE(nu.classification, '') = 'Clinic/Center'
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    npi_fqhc_clinic_phone_zip_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            52::int AS winner_priority,
            0.87::double precision AS winner_confidence,
            'npi_fqhc_clinic_phone_zip'::varchar AS winner_method
          FROM npi_fqhc_clinic_phone_zip_candidates
         WHERE candidate_npi_count = 1
    )
