# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Phase 7 composite score shard SQL templates and builder."""

from __future__ import annotations

from typing import Any

from process.provider_quality_parts.lifecycle import _npi_shard_filter_sql
from process.provider_quality_parts.scoring_math import (
    CONFIDENCE_COVERAGE_FLOOR,
    CONFIDENCE_COVERAGE_SCALE,
    CONFIDENCE_RELIABILITY_FLOOR,
    CONFIDENCE_RELIABILITY_SCALE,
    CONFIDENCE_SE_SLOPE,
    COST_LEVEL_1_MAX,
    COST_LEVEL_2_MAX,
    COST_LEVEL_3_MAX,
    COST_LEVEL_4_MAX,
    DEFAULT_COST_APPROP_CORR,
    HIGH_CONFIDENCE_BAND_MIN,
    HIGH_TIER_RR_MAX,
    LOGISTIC_K,
    LOW_TIER_RR_MIN,
    MAX_COST_APPROP_CORR,
    MEDIUM_CONFIDENCE_BAND_MIN,
    MIN_TIER_CONFIDENCE,
    QPP_CONFLICT_SPREAD_THRESHOLD,
    QPP_LOW_VETO_ABS_MAX,
    QPP_LOW_VETO_MIN_TARGET,
    QPP_LOW_VETO_REL_RATIO,
    WEIGHT_APPROPRIATENESS,
    WEIGHT_COST,
    WEIGHT_EFFECTIVENESS,
    Z_75,
    Z_90,
)


def _phase7_rx_cte_sql(ctx: dict[str, Any], use_range: bool) -> str:
    """Render the Phase 7 Rx-presence CTE for the available prescription source table."""
    schema = ctx["schema"]
    rx_pred = _npi_shard_filter_sql("r.npi", use_npi_range=use_range)
    if ctx.get("rx_agg_table_exists"):
        return f"""
        rx_flags AS (
            SELECT DISTINCT r.npi, r.year, TRUE AS has_rx
            FROM {schema}.{ctx["rx_agg_table"]} r
            WHERE r.year = :year
              AND {rx_pred}
              AND COALESCE(r.total_rx_claims, 0.0) > 0.0
        ),
        """
    if ctx.get("rx_table_exists") and ctx.get("rx_table"):
        return f"""
        rx_flags AS (
            SELECT DISTINCT r.npi, r.year, TRUE AS has_rx
            FROM {schema}.{ctx["rx_table"]} r
            WHERE r.year = :year
              AND {rx_pred}
              AND COALESCE(r.total_claims, 0.0) > 0.0
        ),
        """
    return """
        rx_flags AS (
            SELECT NULL::bigint AS npi, NULL::int AS year, FALSE AS has_rx WHERE FALSE
        ),
    """


_PHASE7_COV_CTE_TEMPLATE = """
        cohort_cov AS (
            SELECT
                mp.npi,
                mp.year,
                mp.benchmark_mode,
                LEAST(
                    {max_cost_approp_corr},
                    GREATEST(0.0, COALESCE(t.cov_cost_approp, {default_cost_approp_corr}))
                )::float8 AS cov_cost_approp
            FROM cohort_meta mp
            LEFT JOIN {schema}.{peer_target_table} t
              ON t.{peer_target_year_col} = mp.year
             AND {peer_benchmark_mode_expr} = mp.benchmark_mode
             AND {peer_scope_expr} = mp.cost_g_scope
             AND {peer_geo_value_expr} = mp.cost_g_val
             AND {peer_cohort_level_expr} = mp.cost_c_lvl
             AND {peer_specialty_expr} = mp.cost_c_spec
             AND {peer_taxonomy_expr} = mp.cost_c_tax
             AND {peer_procedure_bucket_expr} = mp.cost_c_bkt
            WHERE mp.has_cost_meta
              AND mp.has_approp_meta
              AND mp.cost_g_scope = mp.approp_g_scope
              AND mp.cost_g_val = mp.approp_g_val
              AND mp.cost_c_lvl = mp.approp_c_lvl
              AND mp.cost_c_spec = mp.approp_c_spec
              AND mp.cost_c_tax = mp.approp_c_tax
              AND mp.cost_c_bkt = mp.approp_c_bkt
        ),
        """

_PHASE7_EMPTY_COV_CTE = """
        cohort_cov AS (
            SELECT NULL::bigint AS npi, NULL::int AS year, NULL::varchar AS benchmark_mode,
                   0.35::float8 AS cov_cost_approp WHERE FALSE
        ),
        """

_PHASE7_COHORT_META_TEMPLATE = """
        measure_ranked AS (
            SELECT
                m.npi,
                m.year,
                m.benchmark_mode,
                m.domain,
                m.measure_id,
                m.observed::float8 AS obs_val,
                m.target::float8 AS tgt_val
                {meta_select_sql},
                ROW_NUMBER() OVER (
                    PARTITION BY m.npi, m.year, m.benchmark_mode
                    ORDER BY
                        CASE m.domain WHEN 'cost' THEN 1 WHEN 'appropriateness' THEN 2 WHEN 'effectiveness' THEN 3 ELSE 4 END ASC,
                        CASE
                            WHEN m.measure_id IN ('cost_med_per_bene_v50', 'cost_med_per_bene_v41', 'cost_med_per_bene_v4', 'qpp_quality_score_v50', 'qpp_quality_score_v41')
                            THEN 0 ELSE 1
                        END ASC,
                        m.measure_id ASC
                )::int AS meta_rn,
                ROW_NUMBER() OVER (
                    PARTITION BY m.npi, m.year, m.benchmark_mode, m.domain
                    ORDER BY
                        CASE
                            WHEN m.measure_id IN ('cost_med_per_bene_v50', 'cost_med_per_bene_v41', 'cost_med_per_bene_v4', 'qpp_quality_score_v50', 'qpp_quality_score_v41')
                            THEN 0 ELSE 1
                        END ASC,
                        m.measure_id ASC
                )::int AS dom_rn
            FROM {schema}.{measure_table} m
            WHERE m.year = :year
              AND {shard_pred_m}
              AND m.domain IN ('cost', 'appropriateness', 'effectiveness')
        ),
        cohort_meta AS MATERIALIZED (
            SELECT
                npi,
                year,
                benchmark_mode,
                BOOL_OR(
                    domain = 'effectiveness'
                    AND measure_id IN ('qpp_quality_score_v50', 'qpp_quality_score_v41', 'qpp_quality_score_v4', 'qpp_quality_score_v3')
                ) AS has_qpp_measure,
                MAX(obs_val) FILTER (
                    WHERE domain = 'effectiveness'
                      AND measure_id IN ('qpp_quality_score_v50', 'qpp_quality_score_v41', 'qpp_quality_score_v4', 'qpp_quality_score_v3')
                ) AS qpp_observed,
                MAX(tgt_val) FILTER (
                    WHERE domain = 'effectiveness'
                      AND measure_id IN ('qpp_quality_score_v50', 'qpp_quality_score_v41', 'qpp_quality_score_v4', 'qpp_quality_score_v3')
                ) AS qpp_target
                {meta_pivot_sql}
                {cov_pivot_sql}
            FROM measure_ranked
            WHERE meta_rn = 1
               OR (domain IN ('cost', 'appropriateness', 'effectiveness') AND dom_rn = 1)
            GROUP BY npi, year, benchmark_mode
        ),
        {cov_cte}
    """

_PHASE7_COV_PIVOT_SQL = """,
                BOOL_OR(domain = 'cost' AND dom_rn = 1) AS has_cost_meta,
                BOOL_OR(domain = 'appropriateness' AND dom_rn = 1) AS has_approp_meta,
                MAX(selected_geography_scope) FILTER (WHERE domain = 'cost' AND dom_rn = 1) AS cost_g_scope,
                MAX(selected_geography_value) FILTER (WHERE domain = 'cost' AND dom_rn = 1) AS cost_g_val,
                MAX(selected_cohort_level) FILTER (WHERE domain = 'cost' AND dom_rn = 1) AS cost_c_lvl,
                MAX(selected_specialty) FILTER (WHERE domain = 'cost' AND dom_rn = 1) AS cost_c_spec,
                MAX(selected_taxonomy) FILTER (WHERE domain = 'cost' AND dom_rn = 1) AS cost_c_tax,
                MAX(selected_procedure_bucket) FILTER (WHERE domain = 'cost' AND dom_rn = 1) AS cost_c_bkt,
                MAX(selected_geography_scope) FILTER (WHERE domain = 'appropriateness' AND dom_rn = 1) AS approp_g_scope,
                MAX(selected_geography_value) FILTER (WHERE domain = 'appropriateness' AND dom_rn = 1) AS approp_g_val,
                MAX(selected_cohort_level) FILTER (WHERE domain = 'appropriateness' AND dom_rn = 1) AS approp_c_lvl,
                MAX(selected_specialty) FILTER (WHERE domain = 'appropriateness' AND dom_rn = 1) AS approp_c_spec,
                MAX(selected_taxonomy) FILTER (WHERE domain = 'appropriateness' AND dom_rn = 1) AS approp_c_tax,
                MAX(selected_procedure_bucket) FILTER (WHERE domain = 'appropriateness' AND dom_rn = 1) AS approp_c_bkt"""


def _phase7_cohort_meta_ctes_sql(ctx: dict[str, Any], shard_pred_m: str) -> str:
    """Render single-scan Phase 7 cohort metadata and same-cohort cost/appropriateness covariance CTEs."""
    meta_sources = ctx["measure_meta_sources"]
    meta_selects = ",\n                ".join(f"m.{col} AS {alias}" for alias, col in meta_sources.items())
    meta_select_sql = f",\n                {meta_selects}" if meta_selects else ""
    meta_pivots = ",\n                ".join(
        f"MAX({alias}) FILTER (WHERE meta_rn = 1) AS {alias}" for alias in meta_sources
    )
    meta_pivot_sql = f",\n                {meta_pivots}" if meta_pivots else ""
    required_keys = (
        "selected_geography_scope",
        "selected_geography_value",
        "selected_cohort_level",
        "selected_specialty",
        "selected_taxonomy",
        "selected_procedure_bucket",
    )
    has_cov_keys = bool(ctx.get("peer_target_has_v3_cols")) and all(key in meta_sources for key in required_keys)
    if has_cov_keys:
        cov_cte = _PHASE7_COV_CTE_TEMPLATE.format(
            **ctx,
            max_cost_approp_corr=MAX_COST_APPROP_CORR,
            default_cost_approp_corr=DEFAULT_COST_APPROP_CORR,
        )
        cov_pivot_sql = _PHASE7_COV_PIVOT_SQL
    else:
        cov_cte = _PHASE7_EMPTY_COV_CTE
        cov_pivot_sql = ""
    return _PHASE7_COHORT_META_TEMPLATE.format(
        schema=ctx["schema"],
        measure_table=ctx["measure_table"],
        meta_select_sql=meta_select_sql,
        meta_pivot_sql=meta_pivot_sql,
        cov_pivot_sql=cov_pivot_sql,
        shard_pred_m=shard_pred_m,
        cov_cte=cov_cte,
    )


_PHASE7_SCORE_SQL_TEMPLATE = """
        INSERT INTO {schema}.{score_table} ({score_insert_cols_sql})
        WITH benchmark_modes(benchmark_mode) AS (
            VALUES
                {benchmark_mode_values}
        ),
        feature_grid AS (
            SELECT
                f.{feature_npi_col} AS npi,
                f.{feature_year_col} AS year,
                bm.benchmark_mode,
                {feature_provider_class_expr} AS provider_class,
                {feature_location_source_expr} AS location_source,
                {feature_has_enrollment_expr} AS has_enrollment,
                {feature_has_medicare_claims_expr} AS has_medicare_claims,
                {qpp_attr_col}::varchar(32) AS qpp_attribution_type,
                ({qpp_conflict_expr})::boolean AS qpp_conflict_flag
            FROM {schema}.{feature_table} f
            CROSS JOIN benchmark_modes bm
            LEFT JOIN {schema}.{qpp_table} q
              ON q.npi = f.{feature_npi_col}
             AND q.year = f.{feature_year_col}
            WHERE f.{feature_year_col} = :year
              AND {shard_pred_f}
        ),
        {rx_cte}
        {cohort_meta_ctes}
        domain_pivot AS (
            SELECT
                d.npi,
                d.year,
                d.benchmark_mode,
                MAX(d.log_risk_ratio::float8) FILTER (WHERE d.domain = 'cost') AS log_rr_cost,
                MAX(d.log_variance::float8) FILTER (WHERE d.domain = 'cost') AS var_cost,
                MAX(COALESCE(d.shrinkage_reliability, 0.0)::float8) FILTER (WHERE d.domain = 'cost') AS rel_cost,
                MAX(d.risk_ratio::float8) FILTER (WHERE d.domain = 'cost') AS rr_cost,
                MAX(d.log_risk_ratio::float8) FILTER (WHERE d.domain = 'appropriateness') AS log_rr_approp,
                MAX(d.log_variance::float8) FILTER (WHERE d.domain = 'appropriateness') AS var_approp,
                MAX(COALESCE(d.shrinkage_reliability, 0.0)::float8) FILTER (WHERE d.domain = 'appropriateness') AS rel_approp,
                MAX(d.log_risk_ratio::float8) FILTER (WHERE d.domain = 'effectiveness') AS log_rr_effect,
                MAX(d.log_variance::float8) FILTER (WHERE d.domain = 'effectiveness') AS var_effect,
                MAX(COALESCE(d.shrinkage_reliability, 0.0)::float8) FILTER (WHERE d.domain = 'effectiveness') AS rel_effect
            FROM {schema}.{domain_table} d
            WHERE d.year = :year
              AND {shard_pred_d}
              AND d.domain IN ('cost', 'appropriateness', 'effectiveness')
              AND d.log_risk_ratio IS NOT NULL
              AND d.log_risk_ratio <> 'NaN'::float8
              AND d.log_variance IS NOT NULL
              AND d.log_variance <> 'NaN'::float8
              AND d.log_variance > 0.0
            GROUP BY d.npi, d.year, d.benchmark_mode
        ),
        composite_base AS (
            SELECT
                fg.npi,
                fg.year,
                fg.benchmark_mode,
                fg.provider_class,
                fg.location_source,
                fg.has_enrollment,
                fg.has_medicare_claims,
                fg.qpp_attribution_type,
                fg.qpp_conflict_flag,
                COALESCE(rf.has_rx, FALSE) AS has_rx,
                (dp.log_rr_cost IS NOT NULL AND dp.var_cost IS NOT NULL) AS has_cost,
                (dp.log_rr_approp IS NOT NULL AND dp.var_approp IS NOT NULL) AS has_approp,
                (dp.log_rr_effect IS NOT NULL AND dp.var_effect IS NOT NULL) AS has_effect,
                dp.log_rr_cost,
                dp.var_cost,
                dp.rel_cost,
                dp.rr_cost,
                dp.log_rr_approp,
                dp.var_approp,
                dp.rel_approp,
                dp.log_rr_effect,
                dp.var_effect,
                dp.rel_effect,
                COALESCE(cc.cov_cost_approp, {default_cost_approp_corr})::float8 AS cov_cost_approp,
                COALESCE(cm_qpp.has_qpp_measure, FALSE) AS has_qpp_measure,
                cm_qpp.qpp_observed,
                cm_qpp.qpp_target,
                (
                    CASE WHEN dp.log_rr_cost IS NOT NULL AND dp.var_cost IS NOT NULL THEN {weight_cost} ELSE 0.0 END
                    + CASE WHEN dp.log_rr_approp IS NOT NULL AND dp.var_approp IS NOT NULL THEN {weight_approp} ELSE 0.0 END
                    + CASE WHEN dp.log_rr_effect IS NOT NULL AND dp.var_effect IS NOT NULL THEN {weight_effect} ELSE 0.0 END
                )::float8 AS active_weight_sum,
                (
                    CASE WHEN dp.log_rr_cost IS NOT NULL AND dp.var_cost IS NOT NULL THEN 1 ELSE 0 END
                    + CASE WHEN dp.log_rr_approp IS NOT NULL AND dp.var_approp IS NOT NULL THEN 1 ELSE 0 END
                    + CASE WHEN dp.log_rr_effect IS NOT NULL AND dp.var_effect IS NOT NULL THEN 1 ELSE 0 END
                )::int AS active_domain_count
            FROM feature_grid fg
            LEFT JOIN rx_flags rf ON rf.npi = fg.npi AND rf.year = fg.year
            LEFT JOIN domain_pivot dp
              ON dp.npi = fg.npi AND dp.year = fg.year AND dp.benchmark_mode = fg.benchmark_mode
            LEFT JOIN cohort_cov cc
              ON cc.npi = fg.npi AND cc.year = fg.year AND cc.benchmark_mode = fg.benchmark_mode
            LEFT JOIN cohort_meta cm_qpp
              ON cm_qpp.npi = fg.npi AND cm_qpp.year = fg.year AND cm_qpp.benchmark_mode = fg.benchmark_mode
        ),
        composite_weights AS (
            SELECT
                cb.*,
                CASE WHEN cb.has_cost AND cb.active_weight_sum > 0.0 THEN ({weight_cost} / cb.active_weight_sum) ELSE 0.0 END::float8 AS w_cost,
                CASE WHEN cb.has_approp AND cb.active_weight_sum > 0.0 THEN ({weight_approp} / cb.active_weight_sum) ELSE 0.0 END::float8 AS w_approp,
                CASE WHEN cb.has_effect AND cb.active_weight_sum > 0.0 THEN ({weight_effect} / cb.active_weight_sum) ELSE 0.0 END::float8 AS w_effect
            FROM composite_base cb
        ),
        composite_stats AS (
            SELECT
                cw.*,
                CASE
                    WHEN cw.active_domain_count > 0
                    THEN (
                        cw.w_cost * COALESCE(cw.log_rr_cost, 0.0)
                        + cw.w_approp * COALESCE(cw.log_rr_approp, 0.0)
                        + cw.w_effect * COALESCE(cw.log_rr_effect, 0.0)
                    )::float8
                    ELSE NULL
                END AS overall_log_rr,
                CASE
                    WHEN cw.active_domain_count > 0
                    THEN GREATEST(
                        (
                            POWER(cw.w_cost, 2) * COALESCE(cw.var_cost, 0.0)
                            + POWER(cw.w_approp, 2) * COALESCE(cw.var_approp, 0.0)
                            + POWER(cw.w_effect, 2) * COALESCE(cw.var_effect, 0.0)
                            + CASE
                                WHEN cw.has_cost AND cw.has_approp
                                THEN 2.0 * cw.w_cost * cw.w_approp * cw.cov_cost_approp * SQRT(cw.var_cost * cw.var_approp)
                                ELSE 0.0
                              END
                        ),
                        1e-9
                    )::float8
                    ELSE NULL
                END AS overall_var,
                CASE
                    WHEN cw.active_domain_count > 0
                    THEN LEAST(
                        1.0,
                        GREATEST(
                            0.0,
                            cw.w_cost * LEAST(1.0, GREATEST(0.0, COALESCE(cw.rel_cost, 0.0)))
                            + cw.w_approp * LEAST(1.0, GREATEST(0.0, COALESCE(cw.rel_approp, 0.0)))
                            + cw.w_effect * LEAST(1.0, GREATEST(0.0, COALESCE(cw.rel_effect, 0.0)))
                        )
                    )::float8
                    ELSE 0.0::float8
                END AS mean_reliability,
                CASE
                    WHEN cw.has_cost AND cw.has_approp
                    THEN EXP((({weight_cost} / {w_claims_sum}) * cw.log_rr_cost) + (({weight_approp} / {w_claims_sum}) * cw.log_rr_approp))::float8
                    WHEN cw.has_cost THEN EXP(cw.log_rr_cost)::float8
                    WHEN cw.has_approp THEN EXP(cw.log_rr_approp)::float8
                    ELSE NULL
                END AS claims_only_rr_point
            FROM composite_weights cw
        ),
        composite_metrics AS (
            SELECT
                cs.*,
                CASE WHEN cs.overall_log_rr IS NOT NULL THEN EXP(cs.overall_log_rr)::float8 ELSE NULL END AS rr_overall,
                CASE WHEN cs.overall_log_rr IS NOT NULL THEN EXP(cs.overall_log_rr - {z_75} * SQRT(cs.overall_var))::float8 ELSE NULL END AS ci75_low,
                CASE WHEN cs.overall_log_rr IS NOT NULL THEN EXP(cs.overall_log_rr + {z_75} * SQRT(cs.overall_var))::float8 ELSE NULL END AS ci75_high,
                CASE WHEN cs.overall_log_rr IS NOT NULL THEN EXP(cs.overall_log_rr - {z_90} * SQRT(cs.overall_var))::float8 ELSE NULL END AS ci90_low,
                CASE WHEN cs.overall_log_rr IS NOT NULL THEN EXP(cs.overall_log_rr + {z_90} * SQRT(cs.overall_var))::float8 ELSE NULL END AS ci90_high,
                CASE
                    WHEN cs.overall_log_rr IS NOT NULL
                    THEN ROUND((100.0 / (1.0 + POWER(EXP(cs.overall_log_rr), {logistic_k})))::numeric, 2)::float8
                    ELSE NULL
                END AS score_0_100,
                CASE
                    WHEN cs.claims_only_rr_point IS NOT NULL
                    THEN ROUND((100.0 / (1.0 + POWER(cs.claims_only_rr_point, {logistic_k})))::numeric, 2)::float8
                    ELSE NULL
                END AS claims_only_score_0_100,
                CASE
                    WHEN cs.overall_var IS NOT NULL
                    THEN ROUND(
                        LEAST(
                            100.0,
                            GREATEST(
                                0.0,
                                (
                                    100.0
                                    * EXP(-{confidence_se_slope} * SQRT(cs.overall_var))
                                    * ({confidence_rel_floor} + {confidence_rel_scale} * SQRT(cs.mean_reliability))
                                    * ({confidence_cov_floor} + {confidence_cov_scale} * cs.active_weight_sum)
                                )
                            )
                        )::numeric,
                        2
                    )::float8
                    ELSE 0.0::float8
                END AS confidence_0_100,
                ROUND((100.0 * cs.active_weight_sum)::numeric, 2)::float8 AS data_coverage_0_100,
                (cs.has_cost OR cs.has_approp) AS has_claims,
                (cs.has_effect AND cs.has_qpp_measure) AS has_qpp,
                CASE
                    WHEN cs.has_cost OR cs.has_approp THEN 'direct'
                    WHEN cs.has_effect THEN 'mixed'
                    ELSE 'unavailable'
                END::varchar AS score_method,
                CASE WHEN cs.has_cost THEN 'medicare_claims' ELSE 'unavailable' END::varchar AS cost_source,
                CASE
                    WHEN cs.has_cost AND cs.rr_cost IS NOT NULL AND cs.rr_cost > 0.0 THEN
                        CASE
                            WHEN cs.rr_cost < {cost_lvl_1_max} THEN '$'
                            WHEN cs.rr_cost < {cost_lvl_2_max} THEN '$$'
                            WHEN cs.rr_cost <= {cost_lvl_3_max} THEN '$$$'
                            WHEN cs.rr_cost <= {cost_lvl_4_max} THEN '$$$$'
                            ELSE '$$$$$'
                        END
                    ELSE NULL
                END::varchar AS estimated_cost_level
            FROM composite_stats cs
        ),
        composite_tiers AS (
            SELECT
                m.*,
                (m.rr_overall IS NOT NULL AND m.rr_overall >= {low_tier_rr_min}) AS low_score_check,
                (m.ci90_low IS NOT NULL AND m.ci90_low > 1.0) AS low_confidence_check,
                (m.rr_overall IS NOT NULL AND m.rr_overall <= {high_tier_rr_max}) AS high_score_check,
                (m.ci90_high IS NOT NULL AND m.ci90_high < 1.0) AS high_confidence_check,
                (
                    m.has_qpp
                    AND m.qpp_observed IS NOT NULL
                    AND m.qpp_target IS NOT NULL
                    AND m.qpp_observed <> 'NaN'::float8
                    AND m.qpp_target <> 'NaN'::float8
                    AND m.qpp_observed >= 0.0
                    AND (
                        (m.qpp_observed = 0.0 AND m.qpp_target > 0.0)
                        OR (
                            m.qpp_target >= {qpp_low_veto_min_target}
                            AND m.qpp_observed < LEAST({qpp_low_veto_abs_max}, {qpp_low_veto_rel_ratio} * m.qpp_target)
                        )
                    )
                ) AS low_qpp_veto,
                CASE
                    WHEN m.confidence_0_100 >= {high_conf_band_min} THEN 'high'
                    WHEN m.confidence_0_100 >= {med_conf_band_min} THEN 'medium'
                    WHEN m.confidence_0_100 > 0.0 THEN 'low'
                    ELSE 'none'
                END::varchar AS confidence_band
            FROM composite_metrics m
        ),
        composite AS (
            SELECT
                t.*,
                CASE
                    WHEN t.rr_overall IS NULL THEN NULL
                    WHEN t.confidence_0_100 >= {min_tier_conf} AND t.low_score_check AND t.low_confidence_check THEN 'low'
                    WHEN t.confidence_0_100 >= {min_tier_conf} AND t.high_score_check AND t.high_confidence_check AND NOT t.low_qpp_veto THEN 'high'
                    ELSE 'acceptable'
                END::varchar AS final_tier,
                CASE
                    WHEN t.rr_overall IS NULL THEN FALSE
                    WHEN (t.confidence_0_100 >= {min_tier_conf} AND t.low_score_check AND t.low_confidence_check)
                      OR (t.confidence_0_100 >= {min_tier_conf} AND t.high_score_check AND t.high_confidence_check)
                    THEN FALSE
                    ELSE (
                        (t.low_score_check <> t.low_confidence_check)
                        OR (t.high_score_check <> t.high_confidence_check)
                        OR (
                            t.confidence_0_100 < {min_tier_conf}
                            AND ((t.low_score_check AND t.low_confidence_check) OR (t.high_score_check AND t.high_confidence_check))
                        )
                    )
                END::boolean AS borderline_status
            FROM composite_tiers t
        )
        SELECT
            {score_select_cols_sql}
        FROM composite c
        LEFT JOIN cohort_meta cm
          ON cm.npi = c.npi
         AND cm.year = c.year
         AND cm.benchmark_mode = c.benchmark_mode;
    """


def _cohort_sql_phase_7_score_shard(ctx: dict[str, Any]) -> str:
    """Combine active domains into v3.0 scores with reliability-aware confidence and symmetric tiers."""
    use_range = bool(ctx.get("use_npi_range_shard"))
    shard_pred_m = _npi_shard_filter_sql("m.npi", use_npi_range=use_range)
    qpp_conflict_expr = (
        f"(COALESCE(q.quality_score_spread, 0.0) > {QPP_CONFLICT_SPREAD_THRESHOLD})"
        if ctx.get("qpp_has_attribution_cols")
        else "FALSE"
    )
    return _PHASE7_SCORE_SQL_TEMPLATE.format(
        **ctx,
        shard_pred_f=_npi_shard_filter_sql(f"f.{ctx['feature_npi_col']}", use_npi_range=use_range),
        shard_pred_d=_npi_shard_filter_sql("d.npi", use_npi_range=use_range),
        qpp_attr_col="q.attribution_type" if ctx.get("qpp_has_attribution_cols") else "NULL::varchar",
        qpp_conflict_expr=qpp_conflict_expr,
        rx_cte=_phase7_rx_cte_sql(ctx, use_range),
        cohort_meta_ctes=_phase7_cohort_meta_ctes_sql(ctx, shard_pred_m),
        default_cost_approp_corr=DEFAULT_COST_APPROP_CORR,
        weight_cost=WEIGHT_COST,
        weight_approp=WEIGHT_APPROPRIATENESS,
        weight_effect=WEIGHT_EFFECTIVENESS,
        w_claims_sum=WEIGHT_COST + WEIGHT_APPROPRIATENESS,
        z_75=Z_75,
        z_90=Z_90,
        logistic_k=LOGISTIC_K,
        confidence_se_slope=CONFIDENCE_SE_SLOPE,
        confidence_rel_floor=CONFIDENCE_RELIABILITY_FLOOR,
        confidence_rel_scale=CONFIDENCE_RELIABILITY_SCALE,
        confidence_cov_floor=CONFIDENCE_COVERAGE_FLOOR,
        confidence_cov_scale=CONFIDENCE_COVERAGE_SCALE,
        cost_lvl_1_max=COST_LEVEL_1_MAX,
        cost_lvl_2_max=COST_LEVEL_2_MAX,
        cost_lvl_3_max=COST_LEVEL_3_MAX,
        cost_lvl_4_max=COST_LEVEL_4_MAX,
        low_tier_rr_min=LOW_TIER_RR_MIN,
        high_tier_rr_max=HIGH_TIER_RR_MAX,
        high_conf_band_min=HIGH_CONFIDENCE_BAND_MIN,
        med_conf_band_min=MEDIUM_CONFIDENCE_BAND_MIN,
        min_tier_conf=MIN_TIER_CONFIDENCE,
        qpp_low_veto_min_target=QPP_LOW_VETO_MIN_TARGET,
        qpp_low_veto_abs_max=QPP_LOW_VETO_ABS_MAX,
        qpp_low_veto_rel_ratio=QPP_LOW_VETO_REL_RATIO,
    )
