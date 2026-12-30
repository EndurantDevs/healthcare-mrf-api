    INSERT INTO {{DB_SCHEMA}}.{{CANDIDATE_STAGE_TABLE}} (
        candidate_id,
        location_key,
        address_key,
        facility_anchor_id,
        facility_type,
        entity_name,
        first_line,
        city_name,
        state_name,
        postal_code,
        telephone_number,
        candidate_npi,
        candidate_method,
        candidate_priority,
        candidate_rank,
        candidate_count,
        candidate_status,
        review_status,
        match_confidence,
        evidence,
        source_run_id,
        updated_at
    )
    WITH target AS (
        SELECT
            t.location_key::varchar AS location_key,
            t.address_key AS address_key,
            t.entity_id::varchar AS facility_anchor_id,
            COALESCE(t.entity_subtype, '')::varchar AS facility_type,
            t.entity_name::varchar AS entity_name,
            t.first_line::varchar AS first_line,
            t.city_name::varchar AS city_name,
            t.state_name::varchar AS state_name,
            LEFT(COALESCE(t.postal_code, ''), 5)::varchar AS postal_code,
            t.telephone_number::varchar AS telephone_number,
            fa.medicare_ccn::varchar AS medicare_ccn,
            to_jsonb(fa)->>'health_center_number' AS health_center_number,
            to_jsonb(fa)->>'health_center_organization_id' AS health_center_organization_id,
            to_jsonb(fa)->>'health_center_name' AS health_center_name,
            to_jsonb(fa)->>'health_center_organization_address_line1' AS health_center_organization_address_line1,
            to_jsonb(fa)->>'health_center_organization_state' AS health_center_organization_state,
            to_jsonb(fa)->>'health_center_organization_zip_code' AS health_center_organization_zip_code
          FROM {{DB_SCHEMA}}.{{STAGE_TABLE}} AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
         WHERE t.location_key IS NOT NULL
           AND t.entity_type = 'facility_anchor'
           AND t.npi IS NULL
           AND t.inferred_npi IS NULL
           {{SHARD_FILTER_SQL}}
    ),
    candidate_sources AS (
        {{CANDIDATE_SOURCES_SQL}}
    ),
    dedup_candidates AS (
        SELECT
            location_key,
            address_key,
            facility_anchor_id,
            facility_type,
            entity_name,
            first_line,
            city_name,
            state_name,
            postal_code,
            telephone_number,
            candidate_npi,
            candidate_method,
            MIN(candidate_priority)::int AS candidate_priority,
            MAX(match_confidence)::double precision AS match_confidence,
            jsonb_build_object('matches', jsonb_agg(evidence ORDER BY candidate_priority, candidate_method)) AS evidence
          FROM candidate_sources
         WHERE candidate_npi IS NOT NULL
      GROUP BY
            location_key,
            address_key,
            facility_anchor_id,
            facility_type,
            entity_name,
            first_line,
            city_name,
            state_name,
            postal_code,
            telephone_number,
            candidate_npi,
            candidate_method
    ),
    candidate_counts AS (
        SELECT
            location_key,
            COUNT(DISTINCT candidate_npi)::int AS candidate_count
          FROM dedup_candidates
      GROUP BY location_key
    ),
    ranked_candidates AS (
        SELECT
            d.*,
            c.candidate_count,
            ROW_NUMBER() OVER (
                PARTITION BY d.location_key
                ORDER BY d.candidate_priority ASC, d.candidate_npi ASC, d.candidate_method ASC
            )::int AS candidate_rank
          FROM dedup_candidates AS d
          JOIN candidate_counts AS c
            ON c.location_key = d.location_key
    ),
    limited_candidates AS (
        SELECT
            md5(concat_ws('|', {{SOURCE_RUN_ID_SQL}}, location_key, candidate_npi::text, candidate_method))::varchar AS candidate_id,
            location_key,
            address_key,
            facility_anchor_id,
            facility_type,
            entity_name,
            first_line,
            city_name,
            state_name,
            postal_code,
            telephone_number,
            candidate_npi,
            candidate_method,
            candidate_priority,
            candidate_rank,
            candidate_count,
            CASE WHEN candidate_count = 1 THEN 'single_candidate' ELSE 'conflict' END::varchar AS candidate_status,
            'needs_review'::varchar AS review_status,
            match_confidence,
            evidence,
            {{SOURCE_RUN_ID_SQL}}::varchar AS source_run_id,
            NOW()::timestamp AS updated_at
          FROM ranked_candidates
         WHERE candidate_rank <= {{CANDIDATE_LIMIT}}
    ),
    no_candidate AS (
        SELECT
            md5(concat_ws('|', {{SOURCE_RUN_ID_SQL}}, target.location_key, 'no_candidate'))::varchar AS candidate_id,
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
            NULL::bigint AS candidate_npi,
            NULL::varchar AS candidate_method,
            NULL::int AS candidate_priority,
            1::int AS candidate_rank,
            0::int AS candidate_count,
            'no_candidate'::varchar AS candidate_status,
            'no_candidate'::varchar AS review_status,
            NULL::double precision AS match_confidence,
            jsonb_build_object('reason', 'no_candidate_after_inference') AS evidence,
            {{SOURCE_RUN_ID_SQL}}::varchar AS source_run_id,
            NOW()::timestamp AS updated_at
          FROM target
         WHERE NOT EXISTS (
                SELECT 1
                  FROM dedup_candidates AS d
                 WHERE d.location_key = target.location_key
           )
    )
    SELECT
            candidate_id,
            location_key,
            address_key,
            facility_anchor_id,
            facility_type,
            entity_name,
            first_line,
            city_name,
            state_name,
            postal_code,
            telephone_number,
            candidate_npi,
            candidate_method,
            candidate_priority,
            candidate_rank,
            candidate_count,
            candidate_status,
            review_status,
            match_confidence,
            evidence,
            source_run_id,
            updated_at

      FROM limited_candidates
    UNION ALL
    SELECT
            candidate_id,
            location_key,
            address_key,
            facility_anchor_id,
            facility_type,
            entity_name,
            first_line,
            city_name,
            state_name,
            postal_code,
            telephone_number,
            candidate_npi,
            candidate_method,
            candidate_priority,
            candidate_rank,
            candidate_count,
            candidate_status,
            review_status,
            match_confidence,
            evidence,
            source_run_id,
            updated_at

      FROM no_candidate;
