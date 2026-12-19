# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for Provider Quality v5.0: org/ACO resolution, ADMIN signals, Option B OLS, episodes & affiliations."""

from __future__ import annotations

from typing import Any

from db.models import (
    CMSCareCompareFacility,
    PricingProviderProcedureLocation,
)
from db.models.provider_profile import CMSDoctorGroupSite
from process.provider_quality_parts.scoring_math import (
    ADMIN_EC_COMPOSITE_VAR_FLOOR_V50,
    ADMIN_GRP_COMPOSITE_VAR_FLOOR_V50,
    ADMIN_MEASURE_MIN_UNITS_V50,
    ADMIN_MEASURE_Z_CAP_V50,
    ADMIN_VAR_BASE_INDIV_V50,
    ADMIN_VAR_COUNT_FLOOR_V50,
    ADMIN_VAR_COUNT_NUM_V50,
    ADMIN_VAR_GROUP_BASE_ADD_V50,
    ADMIN_VAR_GROUP_ORG_SCALE_V50,
    COST_LEVEL_1_MAX,
    COST_LEVEL_2_MAX,
    COST_LEVEL_3_MAX,
    COST_LEVEL_4_MAX,
    LOGISTIC_K,
    QPP_IQR_TO_SD,
    QPP_ORG_SIZE_VAR_PIVOT,
    QPP_SCALE_LOG_PER_SD,
    QPP_TAU_SQ,
)
from process.provider_quality_parts.v50_catalog import (
    EPISODE_DEFINITIONS,
    ORTHO_JOINT_SPECS,
    PCP_CHRONIC_SPECS,
    SUFFIX_TO_SPECS,
    procedural_episode_code_pairs,
    sql_string_set,
)

_V50_SQL_CONSTANTS: dict[str, Any] = {
    "QPP_IQR_TO_SD": QPP_IQR_TO_SD,
    "ADMIN_MEASURE_MIN_UNITS_V50": ADMIN_MEASURE_MIN_UNITS_V50,
    "ADMIN_VAR_COUNT_FLOOR_V50": ADMIN_VAR_COUNT_FLOOR_V50,
    "ADMIN_MEASURE_Z_CAP_V50": ADMIN_MEASURE_Z_CAP_V50,
    "QPP_SCALE_LOG_PER_SD": QPP_SCALE_LOG_PER_SD,
    "ADMIN_VAR_BASE_INDIV_V50": ADMIN_VAR_BASE_INDIV_V50,
    "ADMIN_VAR_COUNT_NUM_V50": ADMIN_VAR_COUNT_NUM_V50,
    "QPP_TAU_SQ": QPP_TAU_SQ,
    "ADMIN_EC_COMPOSITE_VAR_FLOOR_V50": ADMIN_EC_COMPOSITE_VAR_FLOOR_V50,
    "ADMIN_VAR_GROUP_BASE_ADD_V50": ADMIN_VAR_GROUP_BASE_ADD_V50,
    "ADMIN_VAR_GROUP_ORG_SCALE_V50": ADMIN_VAR_GROUP_ORG_SCALE_V50,
    "QPP_ORG_SIZE_VAR_PIVOT": QPP_ORG_SIZE_VAR_PIVOT,
    "ADMIN_GRP_COMPOSITE_VAR_FLOOR_V50": ADMIN_GRP_COMPOSITE_VAR_FLOOR_V50,
    "LOGISTIC_K": LOGISTIC_K,
    "COST_LEVEL_1_MAX": COST_LEVEL_1_MAX,
    "COST_LEVEL_2_MAX": COST_LEVEL_2_MAX,
    "COST_LEVEL_3_MAX": COST_LEVEL_3_MAX,
    "COST_LEVEL_4_MAX": COST_LEVEL_4_MAX,
}

_V50_DAC_PRIMARY_CTE = """
        dac_primary AS (
            SELECT DISTINCT ON (npi)
                npi::bigint AS npi,
                BTRIM(org_pac_id)::varchar(64) AS org_pac_id,
                GREATEST(COALESCE(num_org_mem, 1), 1)::int AS dac_members
            FROM {schema}.{dac_table}
            WHERE npi IS NOT NULL
              AND NULLIF(BTRIM(COALESCE(org_pac_id, '')), '') IS NOT NULL
            ORDER BY npi, COALESCE(num_org_mem, 0) DESC, BTRIM(org_pac_id) ASC
        ),
        """

_V50_DAC_EMPTY_CTE = """
        dac_primary AS (
            SELECT NULL::bigint AS npi, NULL::varchar(64) AS org_pac_id, 1::int AS dac_members WHERE FALSE
        ),
        """

_V50_ORG_ACO_CTE = """
        org_aco_map AS (
            SELECT
                year,
                BTRIM(entity_id)::varchar(64) AS org_pac_id,
                MIN(NULLIF(BTRIM(COALESCE(aco_id, '')), ''))::varchar(64) AS aco_id
            FROM {schema}.{cms_measure_table}
            WHERE year IN ({years_csv})
              AND entity_type IN ('grp', 'org_aco')
              AND NULLIF(BTRIM(COALESCE(entity_id, '')), '') IS NOT NULL
              AND NULLIF(BTRIM(COALESCE(aco_id, '')), '') IS NOT NULL
            GROUP BY year, BTRIM(entity_id)
            HAVING COUNT(DISTINCT NULLIF(BTRIM(COALESCE(aco_id, '')), '')) = 1
        ),
        """

_V50_ORG_ACO_EMPTY_CTE = """
        org_aco_map AS (
            SELECT NULL::int AS year, NULL::varchar(64) AS org_pac_id, NULL::varchar(64) AS aco_id WHERE FALSE
        ),
        """

_V50_RESOLVE_ORGS_SQL = """
        WITH {dac_cte}
        {aco_cte}
        base_links AS (
            SELECT
                f.npi,
                f.year,
                COALESCE({qpp_org_expr}, dp.org_pac_id)::varchar(64) AS resolved_org_pac_id,
                CASE
                    WHEN {qpp_org_expr} IS NOT NULL THEN 'qpp_performance_year'
                    WHEN dp.org_pac_id IS NOT NULL THEN 'dac_current_snapshot'
                    ELSE NULL
                END::varchar(32) AS org_link_source,
                CASE
                    WHEN {qpp_org_expr} IS NOT NULL THEN
                        GREATEST(
                            {qpp_mem_expr},
                            CASE WHEN dp.org_pac_id = {qpp_org_expr} THEN dp.dac_members ELSE 1 END
                        )
                    WHEN dp.org_pac_id IS NOT NULL THEN dp.dac_members
                    ELSE 1
                END::int AS base_member_count
            FROM {schema}.{feature_table} f
            LEFT JOIN {schema}.{qpp_table} q
              ON q.npi = f.npi AND q.year = f.year
            LEFT JOIN dac_primary dp
              ON dp.npi = f.npi
            WHERE f.year IN ({years_csv})
        ),
        with_aco AS (
            SELECT
                bl.npi,
                bl.year,
                bl.resolved_org_pac_id,
                oa.aco_id AS resolved_aco_id,
                bl.org_link_source,
                bl.base_member_count,
                CASE
                    WHEN oa.aco_id IS NOT NULL THEN 'aco:' || oa.aco_id
                    WHEN bl.resolved_org_pac_id IS NOT NULL THEN 'org:' || bl.resolved_org_pac_id
                    ELSE NULL
                END AS unit_key
            FROM base_links bl
            LEFT JOIN org_aco_map oa
              ON oa.year = bl.year AND oa.org_pac_id = bl.resolved_org_pac_id
        ),
        unit_counts AS (
            SELECT
                year,
                unit_key,
                COUNT(*)::int AS unit_member_count
            FROM with_aco
            WHERE unit_key IS NOT NULL
            GROUP BY year, unit_key
        ),
        final_orgs AS (
            SELECT
                wa.npi,
                wa.year,
                wa.resolved_org_pac_id,
                wa.resolved_aco_id,
                wa.org_link_source,
                CASE
                    WHEN wa.unit_key IS NULL THEN NULL
                    ELSE GREATEST(wa.base_member_count, COALESCE(uc.unit_member_count, 1), 1)
                END::int AS resolved_org_member_count
            FROM with_aco wa
            LEFT JOIN unit_counts uc
              ON uc.year = wa.year AND uc.unit_key = wa.unit_key
        )
        UPDATE {schema}.{feature_table} AS f
        SET
            resolved_org_pac_id = fo.resolved_org_pac_id,
            resolved_aco_id = fo.resolved_aco_id,
            resolved_org_member_count = fo.resolved_org_member_count,
            org_link_source = fo.org_link_source
        FROM final_orgs fo
        WHERE f.npi = fo.npi
          AND f.year = fo.year;
    """

_V50_CC_JOIN_SQL = """
        LEFT JOIN {schema}.{cc_table} cf
          ON cf.facility_type = d.facility_type
         AND cf.medicare_ccn = d.medicare_ccn
        """

_V50_CC_EMPTY_JOIN_SQL = """
        LEFT JOIN (
            SELECT NULL::varchar AS facility_type, NULL::varchar AS medicare_ccn,
                   NULL::varchar AS facility_name, NULL::varchar AS city, NULL::varchar AS state,
                   NULL::float8 AS overall_star_rating, NULL::int AS measures_better,
                   NULL::int AS measures_same, NULL::int AS measures_worse
            WHERE FALSE
        ) cf ON FALSE
        """

_V50_FACILITY_AFFIL_INSERT_SQL = """
        INSERT INTO {schema}.{affil_table} (
            npi, year, medicare_ccn, facility_type, affiliation_rank,
            facility_name, city, state, overall_star_rating,
            measures_better, measures_same, measures_worse, source, updated_at
        )
        WITH dedup_raw AS (
            SELECT DISTINCT
                r.npi::bigint AS npi,
                r.year::int AS year,
                BTRIM(r.medicare_ccn)::varchar(16) AS medicare_ccn,
                BTRIM(r.facility_type)::varchar(32) AS facility_type
            FROM {schema}.{raw_affil_table} r
            WHERE r.year IN ({years_csv})
              AND r.npi IS NOT NULL
              AND COALESCE(r.chunk_id, '') NOT LIKE '__attempt:%'
        ),
        enriched AS (
            SELECT
                d.npi,
                d.year,
                d.medicare_ccn,
                d.facility_type,
                cf.facility_name,
                cf.city,
                cf.state,
                cf.overall_star_rating::float8 AS overall_star_rating,
                cf.measures_better::int AS measures_better,
                cf.measures_same::int AS measures_same,
                cf.measures_worse::int AS measures_worse,
                ROW_NUMBER() OVER (
                    PARTITION BY d.npi, d.year
                    ORDER BY
                        (d.facility_type = 'hospital') DESC,
                        (cf.overall_star_rating IS NOT NULL) DESC,
                        cf.overall_star_rating DESC NULLS LAST,
                        (cf.facility_name IS NOT NULL) DESC,
                        d.facility_type ASC,
                        d.medicare_ccn ASC
                )::int AS affiliation_rank
            FROM dedup_raw d
            {cc_join}
        )
        SELECT
            npi, year, medicare_ccn, facility_type, affiliation_rank,
            LEFT(facility_name, 256), LEFT(city, 128), LEFT(state, 2),
            overall_star_rating, measures_better, measures_same, measures_worse,
            'cms_27ea-46a8'::varchar(128), NOW()
        FROM enriched
        WHERE affiliation_rank <= 5;
        """

_V50_SHARED_TEMP_TABLES: tuple[str, ...] = (
    "pq_v50_code_map",
    "pq_v50_own_partb_ep",
    "pq_v50_feat_base",
    "pq_v50_org_aco",
    "pq_v50_org_cov",
    "pq_v50_ec_bench",
    "pq_v50_grp_bench",
    "pq_v50_grp_clin_adj",
    "pq_v50_grp_clin_bench",
)

_V50_SMALL_CATALOG_CTES_SQL = """
        episode_catalog(episode_key, episode_label, episode_category, measure_suffix, is_procedural, comp_ec_cd, comp_grp_cd) AS (
            VALUES
                {episode_values}
        ),
        suffix_spec_gate(measure_suffix, specialty_key) AS (
            VALUES
                {suffix_spec_values}
        ),
        episode_util_map(episode_key, util_category, priority_rank) AS (
            VALUES
                {episode_util_values}
        ),
        util_by_ep AS (
            SELECT DISTINCT ON (m.entity_id, m.year, um.episode_key)
                m.entity_id::bigint AS npi,
                m.year::int AS year,
                um.episode_key,
                m.count_display,
                m.prf_rate::float8 AS util_percentile
            FROM {schema}.{cms_table} m
            JOIN episode_util_map um
              ON um.util_category = m.measure_cd
            WHERE m.year IN ({years_csv})
              AND m.entity_type = 'util'
              AND m.entity_id ~ '^[0-9]{{10}}$'
            ORDER BY m.entity_id, m.year, um.episode_key, m.prf_rate DESC NULLS LAST, um.priority_rank ASC
        ),
        own_ep_vol AS (
            SELECT
                COALESCE(p.npi, u.npi) AS npi,
                COALESCE(p.year, u.year) AS year,
                COALESCE(p.episode_key, u.episode_key) AS episode_key,
                p.partb_service_count,
                p.partb_non_facility_share,
                u.count_display AS cms_volume_count_display,
                u.util_percentile AS cms_volume_percentile
            FROM pg_temp.pq_v50_own_partb_ep p
            FULL OUTER JOIN util_by_ep u
              ON u.npi = p.npi AND u.year = p.year AND u.episode_key = p.episode_key
        )
    """

_V50_TEMP_FEAT_BASE_SQL = """
        CREATE TEMP TABLE pq_v50_feat_base ON COMMIT DROP AS
        SELECT
            f.npi::bigint AS npi,
            f.year::int AS year,
            LOWER(BTRIM(COALESCE(f.specialty_key, '')))::varchar(128) AS spec_key,
            f.bene_avg_risk_score::float8 AS hcc,
            f.dual_eligible_share::float8 AS dual_share,
            s.svi_overall::float8 AS svi_overall,
            {org_pac_col}::varchar(64) AS org_pac_id,
            {aco_col}::varchar(64) AS aco_id,
            {org_mem_col} AS org_member_count,
            {org_src_col}::varchar(32) AS org_link_source
        FROM {schema}.{feature_table} f
        LEFT JOIN {schema}.{svi_table} s
          ON s.zcta = f.zip5 AND s.year = f.year
        WHERE f.year IN ({years_csv});
    """

_V50_TEMP_ORG_ACO_SQL = """
        CREATE TEMP TABLE pq_v50_org_aco ON COMMIT DROP AS
        SELECT
            year,
            BTRIM(entity_id)::varchar(64) AS org_pac_id,
            MIN(NULLIF(BTRIM(COALESCE(aco_id, '')), ''))::varchar(64) AS aco_id
        FROM {schema}.{cms_table}
        WHERE year IN ({years_csv})
          AND entity_type IN ('grp', 'org_aco')
          AND NULLIF(BTRIM(COALESCE(aco_id, '')), '') IS NOT NULL
        GROUP BY year, BTRIM(entity_id)
        HAVING COUNT(DISTINCT NULLIF(BTRIM(COALESCE(aco_id, '')), '')) = 1;
    """

_V50_TEMP_ORG_COV_SQL = """
        CREATE TEMP TABLE pq_v50_org_cov ON COMMIT DROP AS
        SELECT
            year,
            org_pac_id,
            AVG(dual_share) FILTER (WHERE dual_share IS NOT NULL AND dual_share <> 'NaN'::float8)::float8 AS org_dual,
            AVG(svi_overall) FILTER (WHERE svi_overall IS NOT NULL AND svi_overall <> 'NaN'::float8)::float8 AS org_svi,
            AVG(hcc) FILTER (WHERE hcc IS NOT NULL AND hcc <> 'NaN'::float8)::float8 AS org_hcc
        FROM pg_temp.pq_v50_feat_base
        WHERE org_pac_id IS NOT NULL
        GROUP BY year, org_pac_id;
    """

_V50_TEMP_EC_BENCH_SQL = """
        CREATE TEMP TABLE pq_v50_ec_bench ON COMMIT DROP AS
        SELECT
            year,
            measure_cd,
            COUNT(*)::int AS unit_n,
            PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY metric_val)::float8 AS med_val,
            GREATEST(
                (
                    PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY metric_val)
                    - PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY metric_val)
                ) / {QPP_IQR_TO_SD},
                0.08 * ABS(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY metric_val)),
                1e-6
            )::float8 AS rsd_val
        FROM (
            SELECT
                year,
                measure_cd,
                CASE
                    WHEN measure_cd LIKE 'COST_EC_%' AND prf_rate > 0.0 THEN LN(prf_rate::float8)
                    WHEN measure_cd = 'MIPS_EC_480_overall' AND prf_rate >= 0.0 THEN prf_rate::float8
                    ELSE NULL
                END AS metric_val
            FROM {schema}.{cms_table}
            WHERE year IN ({years_csv})
              AND entity_type = 'ec'
              AND collection_type = 'ADMIN'
              AND prf_rate IS NOT NULL
              AND prf_rate <> 'NaN'::float8
        ) raw_ec
        WHERE metric_val IS NOT NULL
        GROUP BY year, measure_cd
        HAVING COUNT(*) >= {ADMIN_MEASURE_MIN_UNITS_V50};
    """

_V50_TEMP_GRP_BENCH_SQL = """
        CREATE TEMP TABLE pq_v50_grp_bench ON COMMIT DROP AS
        WITH grp_unit_raw AS (
            SELECT
                m.year,
                m.measure_cd,
                COALESCE('aco:' || oa.aco_id, 'org:' || BTRIM(m.entity_id)) AS unit_key,
                PERCENTILE_CONT(0.50) WITHIN GROUP (
                    ORDER BY CASE
                        WHEN m.measure_cd LIKE 'COST_GRP_%' AND m.prf_rate > 0.0 THEN LN(m.prf_rate::float8)
                        WHEN m.measure_cd IN ('MIPS_GRP_479_overall', 'MIPS_GRP_484_overall', 'MIPS_GRP_480_overall')
                         AND m.prf_rate >= 0.0 THEN m.prf_rate::float8
                        ELSE NULL
                    END
                )::float8 AS unit_val
            FROM {schema}.{cms_table} m
            LEFT JOIN pg_temp.pq_v50_org_aco oa
              ON oa.year = m.year AND oa.org_pac_id = BTRIM(m.entity_id)
            WHERE m.year IN ({years_csv})
              AND m.entity_type = 'grp'
              AND m.collection_type = 'ADMIN'
              AND m.prf_rate IS NOT NULL
              AND m.prf_rate <> 'NaN'::float8
              AND (
                  (m.measure_cd LIKE 'COST_GRP_%' AND m.prf_rate > 0.0)
                  OR (m.measure_cd IN ('MIPS_GRP_479_overall', 'MIPS_GRP_484_overall', 'MIPS_GRP_480_overall') AND m.prf_rate >= 0.0)
              )
            GROUP BY m.year, m.measure_cd, COALESCE('aco:' || oa.aco_id, 'org:' || BTRIM(m.entity_id))
        )
        SELECT
            year,
            measure_cd,
            COUNT(*)::int AS unit_n,
            PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY unit_val)::float8 AS med_val,
            GREATEST(
                (
                    PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY unit_val)
                    - PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY unit_val)
                ) / {QPP_IQR_TO_SD},
                0.08 * ABS(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY unit_val)),
                1e-6
            )::float8 AS rsd_val
        FROM grp_unit_raw
        WHERE unit_val IS NOT NULL
        GROUP BY year, measure_cd
        HAVING COUNT(*) >= {ADMIN_MEASURE_MIN_UNITS_V50};
    """

_V50_TEMP_GRP_CLIN_ADJ_SQL = """
        CREATE TEMP TABLE pq_v50_grp_clin_adj ON COMMIT DROP AS
        WITH optb_unit_pts AS (
            SELECT
                m.year,
                m.measure_cd,
                COALESCE('aco:' || oa.aco_id, 'org:' || BTRIM(m.entity_id)) AS unit_key,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY m.prf_rate::float8)::float8 AS y_val,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY oc.org_dual)::float8 AS x1_dual,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY oc.org_svi)::float8 AS x2_svi,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY oc.org_hcc)::float8 AS raw_hcc
            FROM {schema}.{cms_table} m
            LEFT JOIN pg_temp.pq_v50_org_aco oa
              ON oa.year = m.year AND oa.org_pac_id = BTRIM(m.entity_id)
            JOIN pg_temp.pq_v50_org_cov oc
              ON oc.year = m.year AND oc.org_pac_id = BTRIM(m.entity_id)
            WHERE m.year IN ({years_csv})
              AND m.entity_type = 'grp'
              AND m.collection_type = 'ADMIN'
              AND m.measure_cd IN ('MIPS_GRP_479_overall', 'MIPS_GRP_484_overall')
              AND m.prf_rate IS NOT NULL AND m.prf_rate <> 'NaN'::float8 AND m.prf_rate >= 0.0
              AND oc.org_dual IS NOT NULL AND oc.org_svi IS NOT NULL AND oc.org_hcc IS NOT NULL
            GROUP BY m.year, m.measure_cd, COALESCE('aco:' || oa.aco_id, 'org:' || BTRIM(m.entity_id))
        ),
        optb_medians AS (
            SELECT
                year,
                measure_cd,
                COUNT(*)::int AS n_obs,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY x1_dual)::float8 AS med_dual,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY x2_svi)::float8 AS med_svi,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY raw_hcc)::float8 AS med_hcc
            FROM optb_unit_pts
            GROUP BY year, measure_cd
        ),
        optb_centered AS (
            SELECT
                p.year,
                p.measure_cd,
                p.y_val - AVG(p.y_val) OVER (PARTITION BY p.year, p.measure_cd) AS yc,
                p.x1_dual - AVG(p.x1_dual) OVER (PARTITION BY p.year, p.measure_cd) AS x1c,
                p.x2_svi - AVG(p.x2_svi) OVER (PARTITION BY p.year, p.measure_cd) AS x2c,
                GREATEST(p.raw_hcc - md.med_hcc, 0.0)
                    - AVG(GREATEST(p.raw_hcc - md.med_hcc, 0.0)) OVER (PARTITION BY p.year, p.measure_cd) AS x3c,
                md.n_obs,
                md.med_dual,
                md.med_svi,
                md.med_hcc
            FROM optb_unit_pts p
            JOIN optb_medians md ON md.year = p.year AND md.measure_cd = p.measure_cd
        ),
        optb_gram AS (
            SELECT
                year,
                measure_cd,
                MAX(n_obs)::int AS n_obs,
                MAX(med_dual)::float8 AS med_dual,
                MAX(med_svi)::float8 AS med_svi,
                MAX(med_hcc)::float8 AS med_hcc,
                (SUM(x1c * x1c) + 1e-8)::float8 AS g11,
                SUM(x1c * x2c)::float8 AS g12,
                SUM(x1c * x3c)::float8 AS g13,
                (SUM(x2c * x2c) + 1e-8)::float8 AS g22,
                SUM(x2c * x3c)::float8 AS g23,
                (SUM(x3c * x3c) + 1e-8)::float8 AS g33,
                SUM(x1c * yc)::float8 AS r1,
                SUM(x2c * yc)::float8 AS r2,
                SUM(x3c * yc)::float8 AS r3
            FROM optb_centered
            GROUP BY year, measure_cd
        ),
        optb_cofactors AS (
            SELECT
                *,
                (g22 * g33 - g23 * g23) AS c11,
                (g13 * g23 - g12 * g33) AS c12,
                (g12 * g23 - g13 * g22) AS c13,
                (g11 * g33 - g13 * g13) AS c22,
                (g12 * g13 - g11 * g23) AS c23,
                (g11 * g22 - g12 * g12) AS c33
            FROM optb_gram
        ),
        optb_slopes AS (
            SELECT
                year,
                measure_cd,
                med_dual,
                med_svi,
                med_hcc,
                CASE
                    WHEN n_obs >= {ADMIN_MEASURE_MIN_UNITS_V50}
                     AND ABS(g11 * c11 + g12 * c12 + g13 * c13) > 1e-12
                    THEN GREATEST(0.0, (c11 * r1 + c12 * r2 + c13 * r3) / (g11 * c11 + g12 * c12 + g13 * c13))
                    ELSE 0.0
                END::float8 AS b_dual,
                CASE
                    WHEN n_obs >= {ADMIN_MEASURE_MIN_UNITS_V50}
                     AND ABS(g11 * c11 + g12 * c12 + g13 * c13) > 1e-12
                    THEN GREATEST(0.0, (c12 * r1 + c22 * r2 + c23 * r3) / (g11 * c11 + g12 * c12 + g13 * c13))
                    ELSE 0.0
                END::float8 AS b_svi,
                CASE
                    WHEN n_obs >= {ADMIN_MEASURE_MIN_UNITS_V50}
                     AND ABS(g11 * c11 + g12 * c12 + g13 * c13) > 1e-12
                    THEN GREATEST(0.0, (c13 * r1 + c23 * r2 + c33 * r3) / (g11 * c11 + g12 * c12 + g13 * c13))
                    ELSE 0.0
                END::float8 AS b_hcc
            FROM optb_cofactors
        )
        SELECT
            m.year,
            m.measure_cd,
            BTRIM(m.entity_id)::varchar(64) AS org_pac_id,
            COALESCE('aco:' || oa.aco_id, 'org:' || BTRIM(m.entity_id)) AS unit_key,
            m.prf_rate::float8 AS raw_rate,
            m.patient_count,
            CASE
                WHEN m.measure_cd IN ('MIPS_GRP_479_overall', 'MIPS_GRP_484_overall') AND os.b_dual IS NOT NULL
                THEN (
                    m.prf_rate::float8
                    - os.b_dual * COALESCE(oc.org_dual, os.med_dual)
                    - os.b_svi * COALESCE(oc.org_svi, os.med_svi)
                    - os.b_hcc * GREATEST(COALESCE(oc.org_hcc, os.med_hcc) - os.med_hcc, 0.0)
                )
                ELSE m.prf_rate::float8
            END::float8 AS adj_rate
        FROM {schema}.{cms_table} m
        LEFT JOIN pg_temp.pq_v50_org_aco oa
          ON oa.year = m.year AND oa.org_pac_id = BTRIM(m.entity_id)
        LEFT JOIN pg_temp.pq_v50_org_cov oc
          ON oc.year = m.year AND oc.org_pac_id = BTRIM(m.entity_id)
        LEFT JOIN optb_slopes os
          ON os.year = m.year AND os.measure_cd = m.measure_cd
        WHERE m.year IN ({years_csv})
          AND m.entity_type = 'grp'
          AND m.collection_type = 'ADMIN'
          AND m.measure_cd IN ('MIPS_GRP_479_overall', 'MIPS_GRP_484_overall', 'MIPS_GRP_480_overall')
          AND m.prf_rate IS NOT NULL AND m.prf_rate <> 'NaN'::float8 AND m.prf_rate >= 0.0;
    """

_V50_TEMP_GRP_CLIN_BENCH_SQL = """
        CREATE TEMP TABLE pq_v50_grp_clin_bench ON COMMIT DROP AS
        SELECT
            year,
            measure_cd,
            COUNT(*)::int AS unit_n,
            PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY unit_adj)::float8 AS med_val,
            GREATEST(
                (
                    PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY unit_adj)
                    - PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY unit_adj)
                ) / {QPP_IQR_TO_SD},
                0.08 * ABS(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY unit_adj)),
                1e-6
            )::float8 AS rsd_val
        FROM (
            SELECT
                year,
                measure_cd,
                unit_key,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY adj_rate)::float8 AS unit_adj
            FROM pg_temp.pq_v50_grp_clin_adj
            GROUP BY year, measure_cd, unit_key
        ) u_adj
        GROUP BY year, measure_cd
        HAVING COUNT(*) >= {ADMIN_MEASURE_MIN_UNITS_V50};
    """

_V50_ADMIN_SIGNALS_CREATE_DDL = """
        CREATE TABLE {schema}.{signals_table} (
            npi BIGINT NOT NULL,
            year INTEGER NOT NULL,
            cost_admin_ec_log_rr DOUBLE PRECISION,
            cost_admin_ec_log_var DOUBLE PRECISION,
            cost_admin_ec_rel DOUBLE PRECISION,
            cost_admin_ec_ev_n DOUBLE PRECISION,
            cost_admin_ec_peer_n DOUBLE PRECISION,
            cost_admin_ec_obs DOUBLE PRECISION,
            cost_admin_ec_tgt DOUBLE PRECISION,
            cost_admin_grp_log_rr DOUBLE PRECISION,
            cost_admin_grp_log_var DOUBLE PRECISION,
            cost_admin_grp_rel DOUBLE PRECISION,
            cost_admin_grp_ev_n DOUBLE PRECISION,
            cost_admin_grp_peer_n DOUBLE PRECISION,
            cost_admin_grp_obs DOUBLE PRECISION,
            cost_admin_grp_tgt DOUBLE PRECISION,
            clin_ec_480_log_rr DOUBLE PRECISION,
            clin_ec_480_log_var DOUBLE PRECISION,
            clin_ec_480_rel DOUBLE PRECISION,
            clin_ec_480_ev_n DOUBLE PRECISION,
            clin_ec_480_peer_n DOUBLE PRECISION,
            clin_ec_480_obs DOUBLE PRECISION,
            clin_ec_480_tgt DOUBLE PRECISION,
            clin_grp_admin_log_rr DOUBLE PRECISION,
            clin_grp_admin_log_var DOUBLE PRECISION,
            clin_grp_admin_rel DOUBLE PRECISION,
            clin_grp_admin_ev_n DOUBLE PRECISION,
            clin_grp_admin_peer_n DOUBLE PRECISION,
            clin_grp_admin_obs DOUBLE PRECISION,
            clin_grp_admin_tgt DOUBLE PRECISION,
            clin_grp_admin_raw_rate DOUBLE PRECISION,
            PRIMARY KEY (npi, year)
        );
    """

_V50_ADMIN_SIGNALS_INSERT_SQL = """
        INSERT INTO {schema}.{signals_table} (
            npi, year,
            cost_admin_ec_log_rr, cost_admin_ec_log_var, cost_admin_ec_rel,
            cost_admin_ec_ev_n, cost_admin_ec_peer_n, cost_admin_ec_obs, cost_admin_ec_tgt,
            cost_admin_grp_log_rr, cost_admin_grp_log_var, cost_admin_grp_rel,
            cost_admin_grp_ev_n, cost_admin_grp_peer_n, cost_admin_grp_obs, cost_admin_grp_tgt,
            clin_ec_480_log_rr, clin_ec_480_log_var, clin_ec_480_rel,
            clin_ec_480_ev_n, clin_ec_480_peer_n, clin_ec_480_obs, clin_ec_480_tgt,
            clin_grp_admin_log_rr, clin_grp_admin_log_var, clin_grp_admin_rel,
            clin_grp_admin_ev_n, clin_grp_admin_peer_n, clin_grp_admin_obs, clin_grp_admin_tgt,
            clin_grp_admin_raw_rate
        )
        WITH {shared_ctes},
        ec_cost_scored AS (
            SELECT
                m.entity_id::bigint AS npi,
                m.year::int AS year,
                SUBSTRING(m.measure_cd FROM 9) AS suffix,
                m.prf_rate::float8 AS obs_rate,
                EXP(b.med_val)::float8 AS tgt_rate,
                GREATEST(COALESCE(m.patient_count, 15), {ADMIN_VAR_COUNT_FLOOR_V50})::float8 AS n_eff,
                b.unit_n::float8 AS unit_n,
                (
                    LEAST({ADMIN_MEASURE_Z_CAP_V50}, GREATEST(-{ADMIN_MEASURE_Z_CAP_V50}, (LN(m.prf_rate::float8) - b.med_val) / b.rsd_val))
                    * {QPP_SCALE_LOG_PER_SD}
                )::float8 AS raw_lr,
                (
                    {ADMIN_VAR_BASE_INDIV_V50}
                    + ({ADMIN_VAR_COUNT_NUM_V50} / GREATEST(COALESCE(m.patient_count, 15)::float8, {ADMIN_VAR_COUNT_FLOOR_V50}))
                    + ({QPP_TAU_SQ} / GREATEST(b.unit_n::float8, 1.0))
                )::float8 AS tot_v
            FROM {schema}.{cms_table} m
            JOIN pg_temp.pq_v50_ec_bench b ON b.year = m.year AND b.measure_cd = m.measure_cd
            WHERE m.year IN ({years_csv})
              AND m.entity_type = 'ec'
              AND m.collection_type = 'ADMIN'
              AND m.measure_cd LIKE 'COST_EC_%'
              AND m.entity_id ~ '^[0-9]{{10}}$'
              AND m.prf_rate IS NOT NULL AND m.prf_rate > 0.0 AND m.prf_rate <> 'NaN'::float8
        ),
        ec_cost_eb AS (
            SELECT
                npi, year, suffix, obs_rate, tgt_rate, n_eff, unit_n,
                ({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v))::float8 AS rel,
                (({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v)) * raw_lr)::float8 AS log_rr,
                GREATEST(({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v)) * tot_v, 1e-6)::float8 AS post_var
            FROM ec_cost_scored
        ),
        ec_cost_agg AS (
            SELECT
                npi,
                year,
                (SUM(log_rr / post_var) / SUM(1.0 / post_var))::float8 AS log_rr,
                GREATEST(1.0 / SUM(1.0 / post_var), {ADMIN_EC_COMPOSITE_VAR_FLOOR_V50})::float8 AS log_var,
                (SUM(rel / post_var) / SUM(1.0 / post_var))::float8 AS rel,
                SUM(n_eff)::float8 AS ev_n,
                MAX(unit_n)::float8 AS peer_n,
                EXP(SUM(LN(obs_rate) / post_var) / SUM(1.0 / post_var))::float8 AS obs_val,
                EXP(SUM(LN(tgt_rate) / post_var) / SUM(1.0 / post_var))::float8 AS tgt_val
            FROM ec_cost_eb
            GROUP BY npi, year
        ),
        grp_cost_scored AS (
            SELECT
                fb.npi,
                fb.year,
                SUBSTRING(m.measure_cd FROM 10) AS suffix,
                m.prf_rate::float8 AS obs_rate,
                EXP(b.med_val)::float8 AS tgt_rate,
                GREATEST(COALESCE(m.patient_count, 15), {ADMIN_VAR_COUNT_FLOOR_V50})::float8 AS n_eff,
                b.unit_n::float8 AS unit_n,
                (
                    LEAST({ADMIN_MEASURE_Z_CAP_V50}, GREATEST(-{ADMIN_MEASURE_Z_CAP_V50}, (LN(m.prf_rate::float8) - b.med_val) / b.rsd_val))
                    * {QPP_SCALE_LOG_PER_SD}
                )::float8 AS raw_lr,
                (
                    {ADMIN_VAR_BASE_INDIV_V50}
                    + ({ADMIN_VAR_COUNT_NUM_V50} / GREATEST(COALESCE(m.patient_count, 15)::float8, {ADMIN_VAR_COUNT_FLOOR_V50}))
                    + {ADMIN_VAR_GROUP_BASE_ADD_V50}
                    + {ADMIN_VAR_GROUP_ORG_SCALE_V50} * LN(1.0 + fb.org_member_count::float8 / {QPP_ORG_SIZE_VAR_PIVOT})
                    + ({QPP_TAU_SQ} / GREATEST(b.unit_n::float8, 1.0))
                )::float8 AS tot_v
            FROM pg_temp.pq_v50_feat_base fb
            JOIN {schema}.{cms_table} m
              ON m.year = fb.year AND m.entity_type = 'grp' AND BTRIM(m.entity_id) = fb.org_pac_id
             AND m.collection_type = 'ADMIN' AND m.measure_cd LIKE 'COST_GRP_%'
             AND m.prf_rate IS NOT NULL AND m.prf_rate > 0.0 AND m.prf_rate <> 'NaN'::float8
            JOIN pg_temp.pq_v50_grp_bench b ON b.year = m.year AND b.measure_cd = m.measure_cd
            JOIN suffix_spec_gate sg
              ON sg.measure_suffix = SUBSTRING(m.measure_cd FROM 10) AND sg.specialty_key = fb.spec_key
            LEFT JOIN episode_catalog ec ON ec.measure_suffix = SUBSTRING(m.measure_cd FROM 10)
            LEFT JOIN pg_temp.pq_v50_own_partb_ep opb
              ON opb.npi = fb.npi AND opb.year = fb.year AND opb.episode_key = ec.episode_key
            LEFT JOIN ec_cost_scored dup
              ON dup.npi = fb.npi AND dup.year = fb.year AND dup.suffix = SUBSTRING(m.measure_cd FROM 10)
            WHERE fb.org_pac_id IS NOT NULL
              AND fb.org_link_source = 'qpp_performance_year'
              AND dup.npi IS NULL
              AND (NOT COALESCE(ec.is_procedural, FALSE) OR opb.npi IS NOT NULL)
        ),
        grp_cost_eb AS (
            SELECT
                npi, year, obs_rate, tgt_rate, n_eff, unit_n,
                ({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v))::float8 AS rel,
                (({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v)) * raw_lr)::float8 AS log_rr,
                GREATEST(({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v)) * tot_v, 1e-6)::float8 AS post_var
            FROM grp_cost_scored
        ),
        grp_cost_agg AS (
            SELECT
                npi,
                year,
                (SUM(log_rr / post_var) / SUM(1.0 / post_var))::float8 AS log_rr,
                GREATEST(1.0 / SUM(1.0 / post_var), {ADMIN_GRP_COMPOSITE_VAR_FLOOR_V50})::float8 AS log_var,
                (SUM(rel / post_var) / SUM(1.0 / post_var))::float8 AS rel,
                SUM(n_eff)::float8 AS ev_n,
                MAX(unit_n)::float8 AS peer_n,
                EXP(SUM(LN(obs_rate) / post_var) / SUM(1.0 / post_var))::float8 AS obs_val,
                EXP(SUM(LN(tgt_rate) / post_var) / SUM(1.0 / post_var))::float8 AS tgt_val
            FROM grp_cost_eb
            GROUP BY npi, year
        ),
        ec_480_eb AS (
            SELECT
                npi, year, obs_val, tgt_val, ev_n, peer_n,
                ({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v))::float8 AS rel,
                (({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v)) * raw_lr)::float8 AS log_rr,
                GREATEST(({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v)) * tot_v, 1e-6)::float8 AS log_var
            FROM (
                SELECT
                    m.entity_id::bigint AS npi,
                    m.year::int AS year,
                    m.prf_rate::float8 AS obs_val,
                    b.med_val::float8 AS tgt_val,
                    GREATEST(COALESCE(NULLIF(m.patient_count, 0), 25)::float8, {ADMIN_VAR_COUNT_FLOOR_V50}) AS ev_n,
                    b.unit_n::float8 AS peer_n,
                    (
                        LEAST({ADMIN_MEASURE_Z_CAP_V50}, GREATEST(-{ADMIN_MEASURE_Z_CAP_V50}, (m.prf_rate::float8 - b.med_val) / b.rsd_val))
                        * {QPP_SCALE_LOG_PER_SD}
                    )::float8 AS raw_lr,
                    (
                        {ADMIN_VAR_BASE_INDIV_V50}
                        + ({ADMIN_VAR_COUNT_NUM_V50} / GREATEST(COALESCE(NULLIF(m.patient_count, 0), 25)::float8, {ADMIN_VAR_COUNT_FLOOR_V50}))
                        + ({QPP_TAU_SQ} / GREATEST(b.unit_n::float8, 1.0))
                    )::float8 AS tot_v
                FROM {schema}.{cms_table} m
                JOIN pg_temp.pq_v50_ec_bench b ON b.year = m.year AND b.measure_cd = m.measure_cd
                WHERE m.year IN ({years_csv})
                  AND m.entity_type = 'ec'
                  AND m.collection_type = 'ADMIN'
                  AND m.measure_cd = 'MIPS_EC_480_overall'
                  AND m.entity_id ~ '^[0-9]{{10}}$'
                  AND m.prf_rate IS NOT NULL AND m.prf_rate >= 0.0 AND m.prf_rate <> 'NaN'::float8
            ) s480
        ),
        grp_clin_scored AS (
            SELECT
                fb.npi,
                fb.year,
                ga.measure_cd,
                ga.adj_rate AS obs_adj,
                ga.raw_rate AS obs_raw,
                gb.med_val AS tgt_val,
                GREATEST(
                    COALESCE(
                        NULLIF(ga.patient_count, 0),
                        CASE ga.measure_cd
                            WHEN 'MIPS_GRP_479_overall' THEN 200
                            WHEN 'MIPS_GRP_484_overall' THEN 50
                            ELSE 25
                        END
                    )::float8,
                    {ADMIN_VAR_COUNT_FLOOR_V50}
                ) AS n_eff,
                gb.unit_n::float8 AS unit_n,
                (
                    LEAST({ADMIN_MEASURE_Z_CAP_V50}, GREATEST(-{ADMIN_MEASURE_Z_CAP_V50}, (ga.adj_rate - gb.med_val) / gb.rsd_val))
                    * {QPP_SCALE_LOG_PER_SD}
                )::float8 AS raw_lr,
                (
                    {ADMIN_VAR_BASE_INDIV_V50}
                    + (
                        {ADMIN_VAR_COUNT_NUM_V50}
                        / GREATEST(
                            COALESCE(
                                NULLIF(ga.patient_count, 0),
                                CASE ga.measure_cd
                                    WHEN 'MIPS_GRP_479_overall' THEN 200
                                    WHEN 'MIPS_GRP_484_overall' THEN 50
                                    ELSE 25
                                END
                            )::float8,
                            {ADMIN_VAR_COUNT_FLOOR_V50}
                        )
                    )
                    + {ADMIN_VAR_GROUP_BASE_ADD_V50}
                    + {ADMIN_VAR_GROUP_ORG_SCALE_V50} * LN(1.0 + fb.org_member_count::float8 / {QPP_ORG_SIZE_VAR_PIVOT})
                    + ({QPP_TAU_SQ} / GREATEST(gb.unit_n::float8, 1.0))
                )::float8 AS tot_v
            FROM pg_temp.pq_v50_feat_base fb
            JOIN pg_temp.pq_v50_grp_clin_adj ga
              ON ga.year = fb.year AND ga.org_pac_id = fb.org_pac_id
            JOIN pg_temp.pq_v50_grp_clin_bench gb
              ON gb.year = ga.year AND gb.measure_cd = ga.measure_cd
            LEFT JOIN ec_480_eb e480
              ON e480.npi = fb.npi AND e480.year = fb.year
            LEFT JOIN pg_temp.pq_v50_own_partb_ep opb_j
              ON opb_j.npi = fb.npi AND opb_j.year = fb.year
             AND opb_j.episode_key IN ('knee_arthroplasty', 'hip_arthroplasty')
            WHERE fb.org_pac_id IS NOT NULL
              AND fb.org_link_source = 'qpp_performance_year'
              AND (
                  (ga.measure_cd IN ('MIPS_GRP_479_overall', 'MIPS_GRP_484_overall') AND fb.spec_key IN ({pcp_sql}))
                  OR (
                      ga.measure_cd = 'MIPS_GRP_480_overall'
                      AND fb.spec_key IN ({ortho_sql})
                      AND e480.npi IS NULL
                      AND opb_j.npi IS NOT NULL
                  )
              )
        ),
        grp_clin_dedup AS (
            SELECT DISTINCT ON (npi, year, measure_cd) *
            FROM grp_clin_scored
            ORDER BY npi, year, measure_cd
        ),
        grp_clin_eb AS (
            SELECT
                npi, year, obs_adj, obs_raw, tgt_val, n_eff, unit_n,
                ({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v))::float8 AS rel,
                (({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v)) * raw_lr)::float8 AS log_rr,
                GREATEST(({QPP_TAU_SQ} / ({QPP_TAU_SQ} + tot_v)) * tot_v, 1e-6)::float8 AS post_var
            FROM grp_clin_dedup
        ),
        grp_clin_agg AS (
            SELECT
                npi,
                year,
                (SUM(log_rr / post_var) / SUM(1.0 / post_var))::float8 AS log_rr,
                GREATEST(1.0 / SUM(1.0 / post_var), {ADMIN_GRP_COMPOSITE_VAR_FLOOR_V50})::float8 AS log_var,
                (SUM(rel / post_var) / SUM(1.0 / post_var))::float8 AS rel,
                SUM(n_eff)::float8 AS ev_n,
                MAX(unit_n)::float8 AS peer_n,
                (SUM(obs_adj / post_var) / SUM(1.0 / post_var))::float8 AS obs_val,
                (SUM(tgt_val / post_var) / SUM(1.0 / post_var))::float8 AS tgt_val,
                (SUM(obs_raw / post_var) / SUM(1.0 / post_var))::float8 AS raw_rate
            FROM grp_clin_eb
            GROUP BY npi, year
        ),
        all_keys AS (
            SELECT npi, year FROM ec_cost_agg
            UNION
            SELECT npi, year FROM grp_cost_agg
            UNION
            SELECT npi, year FROM ec_480_eb
            UNION
            SELECT npi, year FROM grp_clin_agg
        )
        SELECT
            k.npi, k.year,
            ec.log_rr, ec.log_var, ec.rel, ec.ev_n, ec.peer_n, ec.obs_val, ec.tgt_val,
            gc.log_rr, gc.log_var, gc.rel, gc.ev_n, gc.peer_n, gc.obs_val, gc.tgt_val,
            e4.log_rr, e4.log_var, e4.rel, e4.ev_n, e4.peer_n, e4.obs_val, e4.tgt_val,
            gq.log_rr, gq.log_var, gq.rel, gq.ev_n, gq.peer_n, gq.obs_val, gq.tgt_val, gq.raw_rate
        FROM all_keys k
        LEFT JOIN ec_cost_agg ec ON ec.npi = k.npi AND ec.year = k.year
        LEFT JOIN grp_cost_agg gc ON gc.npi = k.npi AND gc.year = k.year
        LEFT JOIN ec_480_eb e4 ON e4.npi = k.npi AND e4.year = k.year
        LEFT JOIN grp_clin_agg gq ON gq.npi = k.npi AND gq.year = k.year;
    """

_V50_EPISODE_PROFILES_INSERT_SQL = """
        INSERT INTO {schema}.{ep_table} (
            npi, year, episode_key, episode_label, episode_category, attribution_scope,
            cost_score_0_100, cost_level, cost_risk_ratio, cost_patient_count,
            complication_score_0_100, complication_rate, complication_patient_count,
            cms_volume_count_display, cms_volume_percentile,
            partb_service_count, partb_non_facility_share,
            org_pac_id, org_member_count, performance_year, updated_at
        )
        WITH {shared_ctes},
        ec_ep_cost AS (
            SELECT
                m.entity_id::bigint AS npi,
                m.year::int AS year,
                cat.episode_key,
                m.patient_count,
                EXP(
                    ({QPP_TAU_SQ} / ({QPP_TAU_SQ} + ({ADMIN_VAR_BASE_INDIV_V50} + ({ADMIN_VAR_COUNT_NUM_V50} / GREATEST(COALESCE(m.patient_count, 15)::float8, {ADMIN_VAR_COUNT_FLOOR_V50})) + ({QPP_TAU_SQ} / GREATEST(b.unit_n::float8, 1.0)))))
                    * LEAST({ADMIN_MEASURE_Z_CAP_V50}, GREATEST(-{ADMIN_MEASURE_Z_CAP_V50}, (LN(m.prf_rate::float8) - b.med_val) / b.rsd_val))
                    * {QPP_SCALE_LOG_PER_SD}
                )::float8 AS cost_rr
            FROM {schema}.{cms_table} m
            JOIN episode_catalog cat ON m.measure_cd = 'COST_EC_' || cat.measure_suffix
            JOIN pg_temp.pq_v50_ec_bench b ON b.year = m.year AND b.measure_cd = m.measure_cd
            WHERE m.year IN ({years_csv})
              AND m.entity_type = 'ec' AND m.collection_type = 'ADMIN'
              AND m.entity_id ~ '^[0-9]{{10}}$'
              AND m.prf_rate IS NOT NULL AND m.prf_rate > 0.0 AND m.prf_rate <> 'NaN'::float8
        ),
        grp_ep_cost AS (
            SELECT
                fb.npi,
                fb.year,
                cat.episode_key,
                m.patient_count,
                fb.org_pac_id,
                fb.org_member_count,
                EXP(
                    (
                        {QPP_TAU_SQ}
                        / (
                            {QPP_TAU_SQ}
                            + {ADMIN_VAR_BASE_INDIV_V50}
                            + ({ADMIN_VAR_COUNT_NUM_V50} / GREATEST(COALESCE(m.patient_count, 15)::float8, {ADMIN_VAR_COUNT_FLOOR_V50}))
                            + {ADMIN_VAR_GROUP_BASE_ADD_V50}
                            + {ADMIN_VAR_GROUP_ORG_SCALE_V50} * LN(1.0 + fb.org_member_count::float8 / {QPP_ORG_SIZE_VAR_PIVOT})
                            + ({QPP_TAU_SQ} / GREATEST(b.unit_n::float8, 1.0))
                        )
                    )
                    * LEAST({ADMIN_MEASURE_Z_CAP_V50}, GREATEST(-{ADMIN_MEASURE_Z_CAP_V50}, (LN(m.prf_rate::float8) - b.med_val) / b.rsd_val))
                    * {QPP_SCALE_LOG_PER_SD}
                )::float8 AS cost_rr
            FROM pg_temp.pq_v50_feat_base fb
            JOIN {schema}.{cms_table} m
              ON m.year = fb.year AND m.entity_type = 'grp' AND BTRIM(m.entity_id) = fb.org_pac_id
             AND m.collection_type = 'ADMIN' AND m.prf_rate IS NOT NULL AND m.prf_rate > 0.0 AND m.prf_rate <> 'NaN'::float8
            JOIN episode_catalog cat ON m.measure_cd = 'COST_GRP_' || cat.measure_suffix
            JOIN pg_temp.pq_v50_grp_bench b ON b.year = m.year AND b.measure_cd = m.measure_cd
            JOIN suffix_spec_gate sg ON sg.measure_suffix = cat.measure_suffix AND sg.specialty_key = fb.spec_key
            LEFT JOIN pg_temp.pq_v50_own_partb_ep opb ON opb.npi = fb.npi AND opb.year = fb.year AND opb.episode_key = cat.episode_key
            WHERE fb.org_pac_id IS NOT NULL
              AND fb.org_link_source = 'qpp_performance_year'
              AND (NOT cat.is_procedural OR opb.npi IS NOT NULL)
        ),
        ec_comp AS (
            SELECT
                m.entity_id::bigint AS npi,
                m.year::int AS year,
                m.measure_cd,
                m.prf_rate::float8 AS comp_rate,
                m.patient_count AS comp_pc,
                EXP(
                    ({QPP_TAU_SQ} / ({QPP_TAU_SQ} + ({ADMIN_VAR_BASE_INDIV_V50} + ({ADMIN_VAR_COUNT_NUM_V50} / GREATEST(COALESCE(NULLIF(m.patient_count, 0), 25)::float8, {ADMIN_VAR_COUNT_FLOOR_V50})) + ({QPP_TAU_SQ} / GREATEST(b.unit_n::float8, 1.0)))))
                    * LEAST({ADMIN_MEASURE_Z_CAP_V50}, GREATEST(-{ADMIN_MEASURE_Z_CAP_V50}, (m.prf_rate::float8 - b.med_val) / b.rsd_val))
                    * {QPP_SCALE_LOG_PER_SD}
                )::float8 AS comp_rr
            FROM {schema}.{cms_table} m
            JOIN pg_temp.pq_v50_ec_bench b ON b.year = m.year AND b.measure_cd = m.measure_cd
            WHERE m.year IN ({years_csv})
              AND m.entity_type = 'ec' AND m.collection_type = 'ADMIN'
              AND m.measure_cd = 'MIPS_EC_480_overall'
              AND m.entity_id ~ '^[0-9]{{10}}$'
              AND m.prf_rate IS NOT NULL AND m.prf_rate >= 0.0 AND m.prf_rate <> 'NaN'::float8
        ),
        grp_comp AS (
            SELECT
                fb.npi,
                fb.year,
                m.measure_cd,
                m.prf_rate::float8 AS comp_rate,
                m.patient_count AS comp_pc,
                EXP(
                    (
                        {QPP_TAU_SQ}
                        / (
                            {QPP_TAU_SQ}
                            + {ADMIN_VAR_BASE_INDIV_V50}
                            + ({ADMIN_VAR_COUNT_NUM_V50} / GREATEST(COALESCE(NULLIF(m.patient_count, 0), 25)::float8, {ADMIN_VAR_COUNT_FLOOR_V50}))
                            + {ADMIN_VAR_GROUP_BASE_ADD_V50}
                            + {ADMIN_VAR_GROUP_ORG_SCALE_V50} * LN(1.0 + fb.org_member_count::float8 / {QPP_ORG_SIZE_VAR_PIVOT})
                            + ({QPP_TAU_SQ} / GREATEST(b.unit_n::float8, 1.0))
                        )
                    )
                    * LEAST({ADMIN_MEASURE_Z_CAP_V50}, GREATEST(-{ADMIN_MEASURE_Z_CAP_V50}, (m.prf_rate::float8 - b.med_val) / b.rsd_val))
                    * {QPP_SCALE_LOG_PER_SD}
                )::float8 AS comp_rr
            FROM pg_temp.pq_v50_feat_base fb
            JOIN {schema}.{cms_table} m
              ON m.year = fb.year AND m.entity_type = 'grp' AND BTRIM(m.entity_id) = fb.org_pac_id
             AND m.collection_type = 'ADMIN' AND m.measure_cd = 'MIPS_GRP_480_overall'
             AND m.prf_rate IS NOT NULL AND m.prf_rate >= 0.0 AND m.prf_rate <> 'NaN'::float8
            JOIN pg_temp.pq_v50_grp_bench b ON b.year = m.year AND b.measure_cd = m.measure_cd
            WHERE fb.org_pac_id IS NOT NULL
              AND fb.org_link_source = 'qpp_performance_year'
        ),
        ep_keys AS (
            SELECT npi, year, episode_key FROM ec_ep_cost
            UNION
            SELECT npi, year, episode_key FROM grp_ep_cost
            UNION
            SELECT npi, year, episode_key FROM util_by_ep
        ),
        assembled AS (
            SELECT
                ek.npi,
                ek.year,
                ek.episode_key,
                cat.episode_label,
                cat.episode_category,
                CASE
                    WHEN eic.npi IS NOT NULL THEN 'individual'
                    WHEN gic.npi IS NOT NULL THEN 'group_practice'
                    WHEN ecomp.npi IS NOT NULL THEN 'individual'
                    WHEN gcomp.npi IS NOT NULL AND opb.npi IS NOT NULL THEN 'group_practice'
                    ELSE 'experience_only'
                END::varchar(32) AS attribution_scope,
                (eic.npi IS NOT NULL) AS has_indiv_cost,
                COALESCE(eic.cost_rr, gic.cost_rr) AS cost_rr,
                CASE
                    WHEN eic.npi IS NOT NULL THEN eic.patient_count
                    WHEN gic.npi IS NOT NULL THEN gic.patient_count
                    ELSE NULL
                END AS cost_patient_count,
                CASE
                    WHEN ecomp.npi IS NOT NULL THEN ecomp.comp_rr
                    WHEN eic.npi IS NULL AND gcomp.npi IS NOT NULL AND (gic.npi IS NOT NULL OR opb.npi IS NOT NULL) THEN gcomp.comp_rr
                    ELSE NULL
                END AS comp_rr,
                CASE
                    WHEN ecomp.npi IS NOT NULL THEN ecomp.comp_rate
                    WHEN eic.npi IS NULL AND gcomp.npi IS NOT NULL AND (gic.npi IS NOT NULL OR opb.npi IS NOT NULL) THEN gcomp.comp_rate
                    ELSE NULL
                END AS comp_rate,
                CASE
                    WHEN ecomp.npi IS NOT NULL THEN ecomp.comp_pc
                    WHEN eic.npi IS NULL AND gcomp.npi IS NOT NULL AND (gic.npi IS NOT NULL OR opb.npi IS NOT NULL) THEN gcomp.comp_pc
                    ELSE NULL
                END AS comp_pc,
                ov.cms_volume_count_display,
                ov.cms_volume_percentile,
                ov.partb_service_count,
                ov.partb_non_facility_share,
                COALESCE(gic.org_pac_id, fb.org_pac_id) AS org_pac_id,
                COALESCE(gic.org_member_count, fb.org_member_count) AS org_member_count
            FROM ep_keys ek
            JOIN episode_catalog cat ON cat.episode_key = ek.episode_key
            LEFT JOIN pg_temp.pq_v50_feat_base fb ON fb.npi = ek.npi AND fb.year = ek.year
            LEFT JOIN ec_ep_cost eic ON eic.npi = ek.npi AND eic.year = ek.year AND eic.episode_key = ek.episode_key
            LEFT JOIN grp_ep_cost gic ON gic.npi = ek.npi AND gic.year = ek.year AND gic.episode_key = ek.episode_key
            LEFT JOIN pg_temp.pq_v50_own_partb_ep opb ON opb.npi = ek.npi AND opb.year = ek.year AND opb.episode_key = ek.episode_key
            LEFT JOIN own_ep_vol ov ON ov.npi = ek.npi AND ov.year = ek.year AND ov.episode_key = ek.episode_key
            LEFT JOIN ec_comp ecomp ON ecomp.npi = ek.npi AND ecomp.year = ek.year AND ecomp.measure_cd = cat.comp_ec_cd
            LEFT JOIN grp_comp gcomp ON gcomp.npi = ek.npi AND gcomp.year = ek.year AND gcomp.measure_cd = cat.comp_grp_cd
        )
        SELECT
            a.npi,
            a.year,
            a.episode_key,
            a.episode_label,
            a.episode_category,
            a.attribution_scope,
            CASE
                WHEN a.cost_rr IS NOT NULL AND a.cost_rr > 0.0
                THEN ROUND((100.0 / (1.0 + POWER(a.cost_rr, {LOGISTIC_K})))::numeric, 2)::float8
                ELSE NULL
            END AS cost_score_0_100,
            CASE
                WHEN a.has_indiv_cost AND a.attribution_scope = 'individual' AND a.cost_rr IS NOT NULL AND a.cost_rr > 0.0 THEN
                    CASE
                        WHEN a.cost_rr < {COST_LEVEL_1_MAX} THEN '$'
                        WHEN a.cost_rr < {COST_LEVEL_2_MAX} THEN '$$'
                        WHEN a.cost_rr <= {COST_LEVEL_3_MAX} THEN '$$$'
                        WHEN a.cost_rr <= {COST_LEVEL_4_MAX} THEN '$$$$'
                        ELSE '$$$$$'
                    END
                ELSE NULL
            END::varchar(5) AS cost_level,
            a.cost_rr AS cost_risk_ratio,
            a.cost_patient_count,
            CASE
                WHEN a.comp_rr IS NOT NULL AND a.comp_rr > 0.0
                THEN ROUND((100.0 / (1.0 + POWER(a.comp_rr, {LOGISTIC_K})))::numeric, 2)::float8
                ELSE NULL
            END AS complication_score_0_100,
            a.comp_rate AS complication_rate,
            a.comp_pc AS complication_patient_count,
            a.cms_volume_count_display,
            a.cms_volume_percentile,
            a.partb_service_count,
            a.partb_non_facility_share,
            a.org_pac_id,
            a.org_member_count,
            a.year AS performance_year,
            NOW()
        FROM assembled a;
    """


def provider_quality_v50_signals_table(classes: dict[str, type]) -> str:
    """Return run-scoped temporary table name for pre-aggregated v5.0 CMS ADMIN signals."""
    feat_model = classes.get("PricingProviderQualityFeature")
    feat_table = str(getattr(feat_model, "__tablename__", "") or "")
    if feat_table.startswith("pricing_provider_quality_feature_"):
        return feat_table.replace("pricing_provider_quality_feature_", "pricing_pq_v50_signals_", 1)
    return "pricing_pq_v50_signals"


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _episode_values_sql() -> str:
    rows: list[str] = []
    for ep in EPISODE_DEFINITIONS:
        rows.append(
            "("
            f"{_sql_quote(ep.episode_key)}::varchar(48), "
            f"{_sql_quote(ep.episode_label)}::varchar(128), "
            f"{_sql_quote(ep.episode_category)}::varchar(32), "
            f"{_sql_quote(ep.measure_suffix)}::varchar(128), "
            f"{'TRUE' if ep.is_procedural else 'FALSE'}::boolean, "
            f"{_sql_quote(ep.complication_ec_measure) if ep.complication_ec_measure else 'NULL'}::varchar(128), "
            f"{_sql_quote(ep.complication_grp_measure) if ep.complication_grp_measure else 'NULL'}::varchar(128)"
            ")"
        )
    return ",\n                ".join(rows)


def _suffix_spec_values_sql() -> str:
    rows: list[str] = []
    for suf, specs in sorted(SUFFIX_TO_SPECS.items()):
        for spec in sorted(specs):
            rows.append(f"({_sql_quote(suf)}::varchar(128), {_sql_quote(spec)}::varchar(128))")
    return ",\n                ".join(rows)


def _episode_util_values_sql() -> str:
    rows: list[str] = []
    for ep in EPISODE_DEFINITIONS:
        for idx, cat in enumerate(ep.util_categories, start=1):
            rows.append(f"({_sql_quote(ep.episode_key)}::varchar(48), {_sql_quote(cat)}::varchar(128), {idx}::int)")
    if not rows:
        return "(NULL::varchar(48), NULL::varchar(128), 0::int)"
    return ",\n                ".join(rows)


def v50_resolve_feature_orgs_sql(ctx: dict[str, Any]) -> str | None:
    """Populate performance-year org, ACO, and dedup-unit member counts on staged feature rows."""
    if not ctx.get("feature_has_v50_org_cols"):
        return None
    schema = ctx["schema"]
    cms_measure_table = ctx.get("cms_public_measure_table")
    years_csv = ", ".join(str(int(yr)) for yr in sorted({int(year) for year in ctx.get("reporting_years") or ()}))
    if not years_csv:
        return None
    dac_cte = (
        _V50_DAC_PRIMARY_CTE.format(schema=schema, dac_table=CMSDoctorGroupSite.__tablename__)
        if ctx.get("dac_group_site_exists")
        else _V50_DAC_EMPTY_CTE
    )
    aco_cte = (
        _V50_ORG_ACO_CTE.format(schema=schema, cms_measure_table=cms_measure_table, years_csv=years_csv)
        if cms_measure_table
        else _V50_ORG_ACO_EMPTY_CTE
    )
    qpp_org_expr = "NULLIF(BTRIM(COALESCE(q.org_pac_id, '')), '')" if ctx.get("qpp_has_org_cols") else "NULL::varchar"
    qpp_mem_expr = "GREATEST(COALESCE(q.org_member_count, 1), 1)" if ctx.get("qpp_has_org_cols") else "1"
    return _V50_RESOLVE_ORGS_SQL.format(
        dac_cte=dac_cte,
        aco_cte=aco_cte,
        qpp_org_expr=qpp_org_expr,
        qpp_mem_expr=qpp_mem_expr,
        schema=schema,
        feature_table=ctx["feature_table"],
        qpp_table=ctx["qpp_table"],
        years_csv=years_csv,
    )


def v50_materialize_facility_affiliations_sql(ctx: dict[str, Any], raw_affil_table: str | None) -> tuple[str, ...]:
    """Rank top-5 affiliated facilities per NPI joined to cms_care_compare_facility (context only)."""
    affil_table = ctx.get("facility_affiliation_table")
    if not affil_table:
        return ()
    schema = ctx["schema"]
    if not raw_affil_table:
        return (f"TRUNCATE TABLE {schema}.{affil_table};",)
    years_csv = ", ".join(str(int(yr)) for yr in sorted({int(year) for year in ctx.get("reporting_years") or ()}))
    if not years_csv:
        return ()
    cc_join = (
        _V50_CC_JOIN_SQL.format(schema=schema, cc_table=CMSCareCompareFacility.__tablename__)
        if ctx.get("care_compare_facility_exists")
        else _V50_CC_EMPTY_JOIN_SQL
    )
    insert_sql = _V50_FACILITY_AFFIL_INSERT_SQL.format(
        schema=schema,
        affil_table=affil_table,
        raw_affil_table=raw_affil_table,
        years_csv=years_csv,
        cc_join=cc_join,
    )
    return (f"TRUNCATE TABLE {schema}.{affil_table};", insert_sql)


def _own_partb_episode_temp_sql(ctx: dict[str, Any], years_csv: str) -> tuple[str, ...]:
    if not (ctx.get("procedure_location_exists") and ctx.get("procedure_location_has_metrics")):
        return (
            """
            CREATE TEMP TABLE pq_v50_own_partb_ep (
                npi BIGINT NOT NULL,
                year INTEGER NOT NULL,
                episode_key VARCHAR(48) NOT NULL,
                partb_service_count DOUBLE PRECISION,
                partb_non_facility_share DOUBLE PRECISION
            ) ON COMMIT DROP;
            """,
        )
    code_col = (
        "UPPER(BTRIM(COALESCE(NULLIF(BTRIM(COALESCE(l.reported_code, '')), ''), l.procedure_code::text, '')))"
        if ctx.get("procedure_location_has_reported_code")
        else "UPPER(BTRIM(COALESCE(l.procedure_code::text, '')))"
    )
    code_values = ",\n                ".join(
        f"({_sql_quote(code)}, {_sql_quote(ep_key)})" for code, ep_key in procedural_episode_code_pairs()
    )
    return (
        """
        CREATE TEMP TABLE pq_v50_code_map (
            ep_code VARCHAR(16) PRIMARY KEY,
            episode_key VARCHAR(48) NOT NULL
        ) ON COMMIT DROP;
        """,
        f"INSERT INTO pg_temp.pq_v50_code_map (ep_code, episode_key) VALUES\n                {code_values};",
        "ANALYZE pg_temp.pq_v50_code_map;",
        f"""
        CREATE TEMP TABLE pq_v50_own_partb_ep ON COMMIT DROP AS
        SELECT
            l.npi::bigint AS npi,
            l.year::int AS year,
            cm.episode_key::varchar(48) AS episode_key,
            SUM(COALESCE(l.total_services::float8, 0.0))::float8 AS partb_service_count,
            CASE
                WHEN SUM(COALESCE(l.total_services::float8, 0.0)) > 0.0
                THEN (
                    SUM(COALESCE(l.total_services::float8, 0.0))
                    FILTER (WHERE UPPER(BTRIM(COALESCE(l.place_of_service, ''))) = 'O')
                    / SUM(COALESCE(l.total_services::float8, 0.0))
                )::float8
                ELSE NULL
            END AS partb_non_facility_share
        FROM {ctx["schema"]}.{PricingProviderProcedureLocation.__tablename__} l
        JOIN pg_temp.pq_v50_code_map cm
          ON cm.ep_code = {code_col}
        WHERE l.year IN ({years_csv})
          AND l.total_services IS NOT NULL
          AND l.total_services <> 'NaN'::float8
          AND l.total_services > 0.0
        GROUP BY l.npi, l.year, cm.episode_key;
        """,
        "ANALYZE pg_temp.pq_v50_own_partb_ep;",
    )


def v50_prepare_shared_temp_sql(ctx: dict[str, Any]) -> tuple[str, ...]:
    """Build and ANALYZE transaction-scoped v5.0 shared temp tables once for signals and episodes."""
    cms_table = ctx.get("cms_public_measure_table")
    years_csv = ", ".join(str(int(yr)) for yr in sorted({int(year) for year in ctx.get("reporting_years") or ()}))
    if not cms_table or not years_csv:
        return ()
    org_pac_col = "f.resolved_org_pac_id" if ctx.get("feature_has_v50_org_cols") else "NULL::varchar(64)"
    aco_col = "f.resolved_aco_id" if ctx.get("feature_has_v50_org_cols") else "NULL::varchar(64)"
    org_mem_col = (
        "GREATEST(COALESCE(f.resolved_org_member_count, 1), 1)::int"
        if ctx.get("feature_has_v50_org_cols")
        else "1::int"
    )
    org_src_col = "f.org_link_source" if ctx.get("feature_has_v50_org_cols") else "NULL::varchar(32)"
    sql_param_map = {
        "schema": ctx["schema"],
        "feature_table": ctx["feature_table"],
        "svi_table": ctx["svi_table"],
        "cms_table": cms_table,
        "years_csv": years_csv,
        "org_pac_col": org_pac_col,
        "aco_col": aco_col,
        "org_mem_col": org_mem_col,
        "org_src_col": org_src_col,
        **_V50_SQL_CONSTANTS,
    }
    drops = tuple(f"DROP TABLE IF EXISTS pg_temp.{tbl};" for tbl in reversed(_V50_SHARED_TEMP_TABLES))
    return (
        *drops,
        *_own_partb_episode_temp_sql(ctx, years_csv),
        _V50_TEMP_FEAT_BASE_SQL.format(**sql_param_map),
        "ANALYZE pg_temp.pq_v50_feat_base;",
        _V50_TEMP_ORG_ACO_SQL.format(**sql_param_map),
        "ANALYZE pg_temp.pq_v50_org_aco;",
        _V50_TEMP_ORG_COV_SQL.format(**sql_param_map),
        "ANALYZE pg_temp.pq_v50_org_cov;",
        _V50_TEMP_EC_BENCH_SQL.format(**sql_param_map),
        "ANALYZE pg_temp.pq_v50_ec_bench;",
        _V50_TEMP_GRP_BENCH_SQL.format(**sql_param_map),
        "ANALYZE pg_temp.pq_v50_grp_bench;",
        _V50_TEMP_GRP_CLIN_ADJ_SQL.format(**sql_param_map),
        "ANALYZE pg_temp.pq_v50_grp_clin_adj;",
        _V50_TEMP_GRP_CLIN_BENCH_SQL.format(**sql_param_map),
        "ANALYZE pg_temp.pq_v50_grp_clin_bench;",
    )


def _shared_v50_catalog_ctes_sql(ctx: dict[str, Any], years_csv: str) -> str:
    return _V50_SMALL_CATALOG_CTES_SQL.format(
        episode_values=_episode_values_sql(),
        suffix_spec_values=_suffix_spec_values_sql(),
        episode_util_values=_episode_util_values_sql(),
        schema=ctx["schema"],
        cms_table=ctx["cms_public_measure_table"],
        years_csv=years_csv,
    )


def v50_build_admin_signals_sql(
    ctx: dict[str, Any], signals_table: str, *, shared_temp_ready: bool = False
) -> tuple[str, ...]:
    """Create and populate run-scoped v5.0 CMS ADMIN composite signal table (cost & clinical outcomes)."""
    schema = ctx["schema"]
    cms_table = ctx.get("cms_public_measure_table")
    years_csv = ", ".join(str(int(yr)) for yr in sorted({int(year) for year in ctx.get("reporting_years") or ()}))
    drop_ddl = f"DROP TABLE IF EXISTS {schema}.{signals_table};"
    create_ddl = _V50_ADMIN_SIGNALS_CREATE_DDL.format(schema=schema, signals_table=signals_table)
    if not cms_table or not years_csv:
        return (drop_ddl, create_ddl)
    prep = () if shared_temp_ready else v50_prepare_shared_temp_sql(ctx)
    insert_sql = _V50_ADMIN_SIGNALS_INSERT_SQL.format(
        schema=schema,
        signals_table=signals_table,
        shared_ctes=_shared_v50_catalog_ctes_sql(ctx, years_csv),
        cms_table=cms_table,
        years_csv=years_csv,
        pcp_sql=sql_string_set(PCP_CHRONIC_SPECS),
        ortho_sql=sql_string_set(ORTHO_JOINT_SPECS),
        **_V50_SQL_CONSTANTS,
    )
    return (*prep, drop_ddl, create_ddl, insert_sql, f"ANALYZE {schema}.{signals_table};")


def v50_materialize_episode_profiles_sql(ctx: dict[str, Any], *, shared_temp_ready: bool = False) -> tuple[str, ...]:
    """Materialize canonical 20-episode profiles with mandatory procedural own-volume gate."""
    ep_table = ctx.get("episode_profile_table")
    cms_table = ctx.get("cms_public_measure_table")
    if not ep_table:
        return ()
    schema = ctx["schema"]
    years_csv = ", ".join(str(int(yr)) for yr in sorted({int(year) for year in ctx.get("reporting_years") or ()}))
    if not cms_table or not years_csv:
        return (f"TRUNCATE TABLE {schema}.{ep_table};",)
    prep = () if shared_temp_ready else v50_prepare_shared_temp_sql(ctx)
    insert_sql = _V50_EPISODE_PROFILES_INSERT_SQL.format(
        schema=schema,
        ep_table=ep_table,
        shared_ctes=_shared_v50_catalog_ctes_sql(ctx, years_csv),
        cms_table=cms_table,
        years_csv=years_csv,
        **_V50_SQL_CONSTANTS,
    )
    return (*prep, f"TRUNCATE TABLE {schema}.{ep_table};", insert_sql, f"ANALYZE {schema}.{ep_table};")
