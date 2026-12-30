    WITH unresolved_facility AS MATERIALIZED (
        SELECT *
          FROM {{DB_SCHEMA}}.{{STAGE_TABLE}}
         WHERE npi IS NULL
           AND inferred_npi IS NULL
           AND entity_type = 'facility_anchor'
    ),
{{OVERRIDE_CTES_SQL}},
{{HOSPITAL_CCN_CTES_SQL}},
{{HOSPITAL_NPPES_CTES_SQL}},
{{OTHER_IDENTIFIER_CTES_SQL}},
    hospital_address_key_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(a.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT a.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.address_key = t.address_key
           AND a.npi IS NOT NULL
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.npi = a.npi
           AND n.entity_type_code = 2
          JOIN {{DB_SCHEMA}}.npi_taxonomy AS nt
            ON nt.npi = a.npi
           AND nt.healthcare_provider_primary_taxonomy_switch = 'Y'
           AND nt.healthcare_provider_taxonomy_code IN (
                {{HOSPITAL_TAXONOMY_CODES_SQL}}
           )
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'Hospital'
           AND t.address_key IS NOT NULL
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    hospital_address_key_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            6::int AS winner_priority,
            0.93::double precision AS winner_confidence,
            'hospital_nppes_address_key'::varchar AS winner_method
          FROM hospital_address_key_candidates
         WHERE candidate_npi_count = 1
    ),
{{FQHC_ENROLLMENT_CTES_SQL}},
    fqhc_sibling_source_npi_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(source_fa.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT source_fa.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.facility_anchor AS fa
            ON fa.id = t.entity_id
          JOIN {{DB_SCHEMA}}.facility_anchor AS source_fa
            ON source_fa.npi IS NOT NULL
           AND source_fa.id <> fa.id
           AND source_fa.facility_type = 'FQHC'
           AND (
                (
                    COALESCE(to_jsonb(fa)->>'health_center_number', '') <> ''
                    AND to_jsonb(source_fa)->>'health_center_number' = to_jsonb(fa)->>'health_center_number'
                )
                OR (
                    COALESCE(to_jsonb(fa)->>'health_center_organization_id', '') <> ''
                    AND to_jsonb(source_fa)->>'health_center_organization_id' = to_jsonb(fa)->>'health_center_organization_id'
                )
           )
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    fqhc_sibling_source_npi_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            39::int AS winner_priority,
            0.88::double precision AS winner_confidence,
            'fqhc_sibling_source_npi'::varchar AS winner_method
          FROM fqhc_sibling_source_npi_candidates
         WHERE candidate_npi_count = 1
    ),
    primary_taxonomy AS (
        SELECT
            npi::bigint AS npi,
            healthcare_provider_taxonomy_code AS taxonomy_code
          FROM {{DB_SCHEMA}}.npi_taxonomy
         WHERE healthcare_provider_primary_taxonomy_switch = 'Y'
    ),
    fqhc_npis AS (
        {{FQHC_PROVIDER_NPIS_SQL}}
        UNION
        SELECT DISTINCT pt.npi
          FROM primary_taxonomy AS pt
          JOIN {{DB_SCHEMA}}.nucc_taxonomy AS nu
            ON nu.code = pt.taxonomy_code
         WHERE pt.taxonomy_code = '261QF0400X'
            OR (
                COALESCE(nu.classification, '') = 'Clinic/Center'
                AND COALESCE(nu.specialization, '') ILIKE '%federally qualified health center%'
            )
    ),
{{FQHC_PARENT_NPPES_CTES_SQL}},
    npi_fqhc_address_key_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(a.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT a.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.address_key = t.address_key
           AND a.npi IS NOT NULL
          JOIN {{DB_SCHEMA}}.npi AS n
            ON n.npi = a.npi
           AND n.entity_type_code = 2
          JOIN primary_taxonomy AS pt
            ON pt.npi = a.npi
           AND pt.taxonomy_code = '261QF0400X'
         WHERE t.npi IS NULL
           AND t.inferred_npi IS NULL
           AND t.entity_type = 'facility_anchor'
           AND COALESCE(t.entity_subtype, '') = 'FQHC'
           AND t.address_key IS NOT NULL
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    npi_fqhc_address_key_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            32::int AS winner_priority,
            0.94::double precision AS winner_confidence,
            'npi_fqhc_address_key'::varchar AS winner_method
          FROM npi_fqhc_address_key_candidates
         WHERE candidate_npi_count = 1
    ),
    npi_fqhc_clinic_address_key_candidates AS (

        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            MIN(a.npi)::bigint AS candidate_npi,
            COUNT(DISTINCT a.npi)::int AS candidate_npi_count
          FROM unresolved_facility AS t
          JOIN {{DB_SCHEMA}}.npi_address AS a
            ON a.address_key = t.address_key
           AND a.npi IS NOT NULL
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
           AND t.address_key IS NOT NULL
         GROUP BY t.entity_type, t.entity_id, t.type, t.checksum

    ),
    npi_fqhc_clinic_address_key_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            34::int AS winner_priority,
            0.90::double precision AS winner_confidence,
            'npi_fqhc_clinic_address_key'::varchar AS winner_method
          FROM npi_fqhc_clinic_address_key_candidates
         WHERE candidate_npi_count = 1
    ),
{{NPPES_BROAD_CTES_SQL}},
    strong_preselected_candidates AS (
        SELECT * FROM facility_override_winners
        UNION ALL
        SELECT * FROM hospital_ccn_winners
        UNION ALL
        SELECT * FROM hospital_other_identifier_winners
        UNION ALL
        SELECT * FROM hospital_nppes_name_address_winners
        UNION ALL
        SELECT * FROM hospital_address_key_winners
        UNION ALL
        SELECT * FROM fqhc_exact_winners
        UNION ALL
        SELECT * FROM fqhc_ccn_winners
        UNION ALL
        SELECT * FROM fqhc_other_identifier_winners
        UNION ALL
        SELECT * FROM fqhc_parent_exact_winners
        UNION ALL
        SELECT * FROM fqhc_enrollment_address_winners
        UNION ALL
        SELECT * FROM npi_fqhc_address_key_winners
        UNION ALL
        SELECT * FROM npi_fqhc_clinic_address_key_winners
        UNION ALL
        SELECT * FROM fqhc_enrollment_phone_zip_winners
        UNION ALL
        SELECT * FROM fqhc_enrollment_phone_name_winners
        UNION ALL
        SELECT * FROM fqhc_parent_name_state_winners
        UNION ALL
        SELECT * FROM fqhc_parent_address_winners
        UNION ALL
        SELECT * FROM npi_fqhc_exact_address_winners
        UNION ALL
        SELECT * FROM npi_fqhc_phone_zip_winners
        UNION ALL
        SELECT * FROM npi_fqhc_clinic_phone_zip_winners
    ),
    preselected_min_priorities AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            MIN(winner_priority)::int AS best_priority
          FROM strong_preselected_candidates
      GROUP BY entity_type, entity_id, type, checksum
    ),
    preselected_candidate_counts AS (
        SELECT
            candidates.entity_type,
            candidates.entity_id,
            candidates.type,
            candidates.checksum,
            priorities.best_priority,
            COUNT(DISTINCT candidate_npi)::int AS distinct_candidate_count
          FROM strong_preselected_candidates AS candidates
          JOIN preselected_min_priorities AS priorities
            ON priorities.entity_type = candidates.entity_type
           AND priorities.entity_id = candidates.entity_id
           AND priorities.type = candidates.type
           AND priorities.checksum = candidates.checksum
           AND priorities.best_priority = candidates.winner_priority
      GROUP BY candidates.entity_type, candidates.entity_id, candidates.type, candidates.checksum, priorities.best_priority
    ),
    preselected_ranked AS (
        SELECT
            pc.*,
            pcc.best_priority,
            pcc.distinct_candidate_count,
            ROW_NUMBER() OVER (
                PARTITION BY pc.entity_type, pc.entity_id, pc.type, pc.checksum
                ORDER BY winner_priority ASC, candidate_npi ASC
            ) AS preselected_rank
          FROM strong_preselected_candidates AS pc
          JOIN preselected_candidate_counts AS pcc
            ON pcc.entity_type = pc.entity_type
           AND pcc.entity_id = pc.entity_id
           AND pcc.type = pc.type
           AND pcc.checksum = pc.checksum
    ),
    strong_preselected_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            winner_confidence,
            winner_method
          FROM preselected_ranked
         WHERE winner_priority = best_priority
           AND distinct_candidate_count = 1
           AND preselected_rank = 1
    ),
    fallback_preselected_candidates AS (
        SELECT * FROM fqhc_parent_nppes_exact_primary_winners
        UNION ALL
        SELECT * FROM fqhc_parent_nppes_name_state_primary_winners
        UNION ALL
        SELECT * FROM fqhc_parent_nppes_address_primary_winners
        UNION ALL
        SELECT * FROM fqhc_parent_nppes_exact_all_winners
        UNION ALL
        SELECT * FROM fqhc_parent_nppes_name_state_all_winners
        UNION ALL
        SELECT * FROM fqhc_parent_nppes_address_all_winners
        UNION ALL
        SELECT * FROM fqhc_sibling_source_npi_winners
    ),
    fallback_preselected_candidate_counts AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            COUNT(DISTINCT candidate_npi)::int AS distinct_candidate_count
          FROM fallback_preselected_candidates
      GROUP BY entity_type, entity_id, type, checksum
    ),
    fallback_preselected_ranked AS (
        SELECT
            fallback.*,
            counts.distinct_candidate_count,
            ROW_NUMBER() OVER (
                PARTITION BY fallback.entity_type, fallback.entity_id, fallback.type, fallback.checksum
                ORDER BY winner_priority ASC, candidate_npi ASC
            ) AS fallback_rank
          FROM fallback_preselected_candidates AS fallback
          JOIN fallback_preselected_candidate_counts AS counts
            ON counts.entity_type = fallback.entity_type
           AND counts.entity_id = fallback.entity_id
           AND counts.type = fallback.type
           AND counts.checksum = fallback.checksum
    ),
    fallback_preselected_winners AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            candidate_npi,
            winner_confidence,
            winner_method
          FROM fallback_preselected_ranked AS fallback
         WHERE distinct_candidate_count = 1
           AND fallback_rank = 1
           AND NOT EXISTS (
                SELECT 1
                  FROM strong_preselected_candidates AS strong
                 WHERE strong.entity_type = fallback.entity_type
                   AND strong.entity_id = fallback.entity_id
                   AND strong.type = fallback.type
                   AND strong.checksum = fallback.checksum
           )
    ),
    preselected_winners AS (
        SELECT * FROM strong_preselected_winners
        UNION ALL
        SELECT * FROM fallback_preselected_winners
    ),
    target AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            entity_subtype AS facility_type,
            entity_name,
            first_line,
            state_name,
            LEFT(COALESCE(postal_code, ''), 5) AS zip5
          FROM {{DB_SCHEMA}}.{{STAGE_TABLE}}
         {{NAME_FALLBACK_TARGET_FILTER_SQL}}
    ),
    candidates AS (
        SELECT
            t.entity_type,
            t.entity_id,
            t.type,
            t.checksum,
            t.facility_type,
            t.entity_name AS source_entity_name,
            p.npi::bigint AS candidate_npi,
            CASE
                WHEN p.type = 'primary' THEN 0
                WHEN p.type = 'secondary' THEN 1
                WHEN p.type = 'practice' THEN 2
                ELSE 3
            END::int AS addr_type_rank,
            (
                CASE
                    WHEN regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g') <> ''
                     AND regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g')
                         = regexp_replace(LOWER(COALESCE(p.first_line, '')), '[^a-z0-9]', '', 'g')
                    THEN 1 ELSE 0
                END
            )::int AS street_exact,
            (
                CASE
                    WHEN regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g') <> ''
                     AND regexp_replace(LOWER(COALESCE(t.first_line, '')), '[^a-z0-9]', '', 'g')
                         = regexp_replace(LOWER(COALESCE(p.first_line, '')), '[^a-z0-9]', '', 'g')
                    THEN 2 ELSE 0
                END
                +
                CASE
                    WHEN t.zip5 <> ''
                     AND t.zip5 = LEFT(COALESCE(p.postal_code, ''), 5)
                    THEN 1 ELSE 0
                END
                +
                CASE
                    WHEN COALESCE(t.state_name, '') <> ''
                     AND UPPER(t.state_name) = UPPER(COALESCE(p.state_name, ''))
                    THEN 1 ELSE 0
                END
            )::int AS match_score
          FROM target AS t
          JOIN {{DB_SCHEMA}}.npi AS n
            ON regexp_replace(LOWER(COALESCE(t.entity_name, '')), '[^a-z0-9]', '', 'g')
               = regexp_replace(
                    LOWER(
                        COALESCE(NULLIF(n.provider_organization_name, ''), '')
                        || ' ' || COALESCE(NULLIF(n.provider_other_organization_name, ''), '')
                    ),
                    '[^a-z0-9]',
                    '',
                    'g'
               )
          JOIN {{DB_SCHEMA}}.npi_address AS p
            ON p.npi = n.npi
           AND p.type IN ('primary', 'secondary', 'practice')
           AND (
                (t.zip5 <> '' AND t.zip5 = LEFT(COALESCE(p.postal_code, ''), 5))
                OR (
                    COALESCE(t.state_name, '') <> ''
                    AND UPPER(t.state_name) = UPPER(COALESCE(p.state_name, ''))
                )
           )
    ),
    candidates_ranked_per_npi AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            facility_type,
            source_entity_name,
            candidate_npi,
            match_score,
            street_exact,
            addr_type_rank,
            ROW_NUMBER() OVER (
                PARTITION BY entity_type, entity_id, type, checksum, candidate_npi
                ORDER BY street_exact DESC, match_score DESC, addr_type_rank ASC, candidate_npi
            ) AS candidate_row_rank
          FROM candidates
         WHERE match_score >= 2
    ),
    candidates_by_npi AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            facility_type,
            source_entity_name,
            candidate_npi,
            match_score,
            street_exact,
            addr_type_rank
          FROM candidates_ranked_per_npi
         WHERE candidate_row_rank = 1
    ),
    candidate_enriched AS (
        SELECT
            c.entity_type,
            c.entity_id,
            c.type,
            c.checksum,
            c.facility_type,
            c.candidate_npi,
            COALESCE(np.provider_organization_name, '') AS candidate_org_name,
            COALESCE(np.do_business_as_text, '') AS candidate_dba_name,
            COALESCE(np.entity_type_code, 0)::int AS candidate_entity_type_code,
            np.provider_enumeration_date AS candidate_enumeration_date,
            np.npi_deactivation_date AS candidate_deactivation_date,
            c.match_score,
            c.street_exact,
            c.addr_type_rank,
            COALESCE(pes.has_hospital_enrollment, FALSE) AS has_hospital_enrollment,
            COALESCE(pes.has_fqhc_enrollment, FALSE) AS has_fqhc_enrollment,
            pt.taxonomy_code,
            COALESCE(nu.classification, '') AS taxonomy_classification,
            COALESCE(nu.specialization, '') AS taxonomy_specialization,
            CASE
                WHEN c.entity_type = 'facility_anchor'
                 AND COALESCE(c.facility_type, '') = 'Hospital'
                THEN CASE
                    WHEN COALESCE(pes.has_hospital_enrollment, FALSE) THEN 3
                    WHEN pt.taxonomy_code = '282N00000X'
                      OR COALESCE(nu.classification, '') = 'General Acute Care Hospital' THEN 2
                    ELSE 1
                END
                WHEN c.entity_type = 'facility_anchor'
                 AND COALESCE(c.facility_type, '') = 'FQHC'
                THEN CASE
                    WHEN COALESCE(pes.has_fqhc_enrollment, FALSE) THEN 3
                    WHEN pt.taxonomy_code = '261QF0400X'
                      OR (
                          COALESCE(nu.classification, '') = 'Clinic/Center'
                          AND COALESCE(nu.specialization, '') ILIKE '%federally qualified health center%'
                      ) THEN 2
                    ELSE 1
                END
                ELSE 0
            END::int AS facility_tier,
            CASE
                WHEN c.entity_type = 'facility_anchor'
                 AND COALESCE(c.facility_type, '') = 'Hospital'
                THEN CASE
                    WHEN pt.taxonomy_code = '282N00000X'
                      OR COALESCE(nu.classification, '') = 'General Acute Care Hospital' THEN 4
                    WHEN COALESCE(nu.classification, '') ILIKE '%hospital%' THEN 3
                    WHEN COALESCE(nu.classification, '') ILIKE '%unit%' THEN 1
                    ELSE 0
                END
                WHEN c.entity_type = 'facility_anchor'
                 AND COALESCE(c.facility_type, '') = 'FQHC'
                THEN CASE
                    WHEN pt.taxonomy_code = '261QF0400X'
                      OR (
                          COALESCE(nu.classification, '') = 'Clinic/Center'
                          AND COALESCE(nu.specialization, '') ILIKE '%federally qualified health center%'
                      ) THEN 2
                    ELSE 0
                END
                ELSE 0
            END::int AS facility_subtype_rank
          FROM candidates_by_npi AS c
          LEFT JOIN {{DB_SCHEMA}}.npi AS np
            ON np.npi = c.candidate_npi
          LEFT JOIN {{DB_SCHEMA}}.provider_enrichment_summary AS pes
            ON pes.npi = c.candidate_npi
          LEFT JOIN primary_taxonomy AS pt
            ON pt.npi = c.candidate_npi
          LEFT JOIN {{DB_SCHEMA}}.nucc_taxonomy AS nu
            ON nu.code = pt.taxonomy_code
    ),
    ranked AS (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY entity_type, entity_id, type, checksum
                ORDER BY match_score DESC, candidate_npi
            ) AS rn,
            COUNT(*) OVER (
                PARTITION BY entity_type, entity_id, type, checksum
            ) AS candidate_count,
            DENSE_RANK() OVER (
                PARTITION BY entity_type, entity_id, type, checksum
                ORDER BY facility_tier DESC, facility_subtype_rank DESC, street_exact DESC, match_score DESC, addr_type_rank ASC
            ) AS facility_rank
          FROM candidate_enriched
    ),
    ranked_with_tie_count AS (
        SELECT
            *,
            COUNT(*) OVER (
                PARTITION BY entity_type, entity_id, type, checksum, facility_rank
            ) AS facility_rank_count,
            ROW_NUMBER() OVER (
                PARTITION BY entity_type, entity_id, type, checksum, facility_rank
                ORDER BY
                    CASE WHEN candidate_entity_type_code = 2 THEN 1 ELSE 0 END DESC,
                    CASE WHEN candidate_deactivation_date IS NULL THEN 1 ELSE 0 END DESC,
                    candidate_enumeration_date ASC NULLS LAST,
                    candidate_npi ASC
            ) AS facility_deterministic_rank
          FROM ranked
    ),
    ranked_org_counts AS (
        SELECT
            entity_type,
            entity_id,
            type,
            checksum,
            facility_rank,
            COUNT(DISTINCT regexp_replace(LOWER(COALESCE(candidate_org_name, '')), '[^a-z0-9]', '', 'g')) AS facility_rank_org_count
          FROM ranked_with_tie_count
         GROUP BY entity_type, entity_id, type, checksum, facility_rank
    ),
    ranked_with_org_count AS (
        SELECT
            r.*,
            COALESCE(o.facility_rank_org_count, 0)::int AS facility_rank_org_count
          FROM ranked_with_tie_count AS r
          LEFT JOIN ranked_org_counts AS o
            ON o.entity_type = r.entity_type
           AND o.entity_id = r.entity_id
           AND o.type = r.type
           AND o.checksum = r.checksum
           AND o.facility_rank = r.facility_rank
    ),
    ranked_winners AS (
        SELECT
            r.entity_type,
            r.entity_id,
            r.type,
            r.checksum,
            r.candidate_npi,
            CASE
                WHEN r.candidate_count = 1 AND r.match_score >= 3 THEN 0.95
                WHEN r.candidate_count = 1 THEN 0.85
                WHEN r.entity_type = 'facility_anchor'
                 AND r.facility_rank = 1
                 AND r.facility_rank_count = 1
                 AND r.facility_tier >= 3
                 AND r.match_score >= 4 THEN 0.96
                WHEN r.entity_type = 'facility_anchor'
                 AND r.facility_rank = 1
                 AND r.facility_rank_count = 1
                 AND r.facility_tier >= 3
                 AND r.match_score >= 3 THEN 0.94
                WHEN r.entity_type = 'facility_anchor'
                 AND r.facility_rank = 1
                 AND r.facility_rank_count = 1
                 AND r.facility_tier >= 2 THEN 0.90
                WHEN r.entity_type = 'facility_anchor'
                 AND COALESCE(r.facility_type, '') = 'FQHC'
                 AND r.facility_rank = 1
                 AND r.facility_rank_count > 1
                 AND r.facility_rank_org_count = 1
                 AND r.facility_tier >= 3
                 AND r.facility_deterministic_rank = 1 THEN 0.88
                WHEN r.entity_type = 'facility_anchor'
                 AND COALESCE(r.facility_type, '') = 'Hospital'
                 AND r.facility_rank = 1
                 AND r.facility_rank_count > 1
                 AND r.facility_rank_org_count = 1
                 AND r.facility_tier >= 3
                 AND r.facility_deterministic_rank = 1 THEN 0.89
                ELSE 0.85
            END::double precision AS winner_confidence,
            CASE
                WHEN r.candidate_count = 1 THEN 'name_zip_street_match'
                WHEN r.entity_type = 'facility_anchor'
                 AND COALESCE(r.facility_type, '') = 'FQHC'
                 AND r.facility_rank = 1
                 AND r.facility_rank_count > 1
                 AND r.facility_rank_org_count = 1
                 AND r.facility_tier >= 3
                 AND r.facility_deterministic_rank = 1 THEN 'name_zip_street_facility_rank_deterministic'
                WHEN r.entity_type = 'facility_anchor'
                 AND COALESCE(r.facility_type, '') = 'Hospital'
                 AND r.facility_rank = 1
                 AND r.facility_rank_count > 1
                 AND r.facility_rank_org_count = 1
                 AND r.facility_tier >= 3
                 AND r.facility_deterministic_rank = 1 THEN 'name_zip_street_facility_rank_deterministic'
                ELSE 'name_zip_street_facility_rank'
            END::varchar AS winner_method
          FROM ranked_with_org_count AS r
         WHERE (
                 (r.rn = 1 AND r.candidate_count = 1)
                 OR (
                     r.entity_type = 'facility_anchor'
                     AND r.facility_rank = 1
                     AND r.facility_rank_count = 1
                     AND r.facility_tier >= 2
                 )
                 OR (
                     r.entity_type = 'facility_anchor'
                     AND COALESCE(r.facility_type, '') = 'FQHC'
                     AND r.facility_rank = 1
                     AND r.facility_rank_count > 1
                     AND r.facility_rank_org_count = 1
                     AND r.facility_tier >= 3
                     AND r.facility_deterministic_rank = 1
                 )
                 OR (
                     r.entity_type = 'facility_anchor'
                     AND COALESCE(r.facility_type, '') = 'Hospital'
                     AND r.facility_rank = 1
                     AND r.facility_rank_count > 1
                     AND r.facility_rank_org_count = 1
                     AND r.facility_tier >= 3
                     AND r.facility_deterministic_rank = 1
                 )
               )
    ),
    inference_winners AS (
        SELECT * FROM preselected_winners
        UNION ALL
        SELECT * FROM ranked_winners
    )
    UPDATE {{DB_SCHEMA}}.{{STAGE_TABLE}} AS t
       SET inferred_npi = w.candidate_npi,
           inference_confidence = w.winner_confidence,
           inference_method = w.winner_method
      FROM inference_winners AS w
     WHERE t.entity_type = w.entity_type
       AND t.entity_id = w.entity_id
       AND t.type = w.type
       AND t.checksum = w.checksum
       AND t.npi IS NULL
       AND t.inferred_npi IS NULL;
