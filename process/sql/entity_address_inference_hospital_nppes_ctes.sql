    hospital_nppes_name_address_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(n.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT n.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.entity_type_code = 2
           AND (
                regexp_replace(LOWER(COALESCE(n.provider_organization_name, '')), '[^a-z0-9]', '', 'g')
                    = regexp_replace(LOWER(COALESCE(t.entity_name, '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.provider_other_organization_name, '')), '[^a-z0-9]', '', 'g')
                    = regexp_replace(LOWER(COALESCE(t.entity_name, '')), '[^a-z0-9]', '', 'g')
                OR regexp_replace(LOWER(COALESCE(n.do_business_as_text, '')), '[^a-z0-9]', '', 'g')
                    = regexp_replace(LOWER(COALESCE(t.entity_name, '')), '[^a-z0-9]', '', 'g')
           )
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.npi = n.npi
           AND LEFT(COALESCE(a.postal_code, ''), 5) = LEFT(COALESCE(t.postal_code, ''), 5)
           AND UPPER(COALESCE(a.state_name, '')) = UPPER(COALESCE(t.state_name, ''))
           AND regexp_replace(LOWER(COALESCE(a.first_line, '')), '[^a-z0-9]', '', 'g') = regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g')
          JOIN {{DB_SCHEMA}}.npi_taxonomy AS nt
            ON nt.npi = n.npi
           AND nt.healthcare_provider_primary_taxonomy_switch = 'Y'
           AND nt.healthcare_provider_taxonomy_code IN (
                {{HOSPITAL_TAXONOMY_CODES_SQL}}
           )
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'Hospital'
           AND regexp_replace(LOWER(COALESCE(t.entity_name, '')), '[^a-z0-9]', '', 'g') <> ''
           AND regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g') <> ''
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    hospital_nppes_name_address_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            5::int AS winner_priority,
            0.94::double precision AS winner_confidence,
            'hospital_nppes_name_address'::varchar AS winner_method
          FROM hospital_nppes_name_address_candidates
         WHERE candidate_npi_count = 1
    )
