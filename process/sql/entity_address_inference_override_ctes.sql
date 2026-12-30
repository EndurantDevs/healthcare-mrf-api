    facility_override_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(o.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT o.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor_npi_override AS o
            ON o.facility_anchor_id = t.entity_id
           AND o.npi IS NOT NULL
           AND LOWER(COALESCE(o.status, '')) = 'approved'
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    facility_override_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            0::int AS winner_priority,
            1.0::double precision AS winner_confidence,
            'facility_anchor_npi_override'::varchar AS winner_method
          FROM facility_override_candidates
         WHERE candidate_npi_count = 1
    )
