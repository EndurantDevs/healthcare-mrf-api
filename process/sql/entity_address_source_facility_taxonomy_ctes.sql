,
            facility_ccn_npi_stats AS (
                SELECT facility_type, ccn_key, COUNT(DISTINCT candidate_npi) AS n_distinct_npi
                  FROM facility_ccn_npi_candidates
                 WHERE candidate_npi IS NOT NULL
                   AND COALESCE(ccn_key, '') <> ''
              GROUP BY facility_type, ccn_key
            ),
            facility_ccn_conflict_taxonomy AS (
                SELECT DISTINCT
                    c.facility_type,
                    c.ccn_key,
                    c.candidate_npi,
                    (EXISTS (
                        SELECT 1
                          FROM {{DB_SCHEMA}}.npi_taxonomy AS nt
                         WHERE nt.npi = c.candidate_npi
                           AND nt.healthcare_provider_primary_taxonomy_switch = 'Y'
                           AND ({{FACILITY_TAX_COND_SQL}})
                    )) AS tax_primary_match,
                    (EXISTS (
                        SELECT 1
                          FROM {{DB_SCHEMA}}.npi_taxonomy AS nt
                         WHERE nt.npi = c.candidate_npi
                           AND ({{FACILITY_TAX_COND_SQL}})
                    )) AS tax_any_match
                  FROM facility_ccn_npi_candidates AS c
                  JOIN facility_ccn_npi_stats AS s
                    ON s.facility_type = c.facility_type
                   AND s.ccn_key = c.ccn_key
                 WHERE c.candidate_npi IS NOT NULL
                   AND COALESCE(c.ccn_key, '') <> ''
                   AND s.n_distinct_npi > 1
            ),
            facility_ccn_taxonomy_npi AS (
                SELECT
                    facility_type,
                    ccn_key,
                    (CASE
                        WHEN COUNT(*) FILTER (WHERE tax_primary_match) = 1
                            THEN MIN(candidate_npi) FILTER (WHERE tax_primary_match)
                        WHEN COUNT(*) FILTER (WHERE tax_any_match) = 1
                            THEN MIN(candidate_npi) FILTER (WHERE tax_any_match)
                    END)::bigint AS npi,
                    0.95::float8 AS confidence,
                    (CASE
                        WHEN facility_type = 'FQHC' THEN 'fqhc_pecos_ccn_taxonomy'
                        ELSE 'hospital_pecos_ccn_taxonomy'
                    END)::varchar AS inference_method
                  FROM facility_ccn_conflict_taxonomy
              GROUP BY facility_type, ccn_key
                HAVING COUNT(*) FILTER (WHERE tax_primary_match) = 1
                    OR COUNT(*) FILTER (WHERE tax_any_match) = 1
            ),
            facility_ccn_resolved_npi AS (
                SELECT facility_type, ccn_key, npi, confidence, inference_method
                  FROM facility_ccn_unique_npi
                 UNION ALL
                SELECT facility_type, ccn_key, npi, confidence, inference_method
                  FROM facility_ccn_taxonomy_npi
                 WHERE npi IS NOT NULL
            )
