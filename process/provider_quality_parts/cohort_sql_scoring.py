# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Phase 5, 6, and 7 shard scoring SQL builders for provider-quality v3.0."""

from __future__ import annotations

from typing import Any

from process.provider_quality_parts.cohort_sql_v41 import (
    _loo_qpp_cost_expressions,
    _qpp_sampling_var_sql_v41,
    _valid_qpp_cost_sql_v41,
    _valid_qpp_quality_sql_v41,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_MIN_STATE_PEER_N,
    PROVIDER_QUALITY_NATIONAL_MIN_PEER_N,
    PROVIDER_QUALITY_ZIP_MIN_PEER_N,
)
from process.provider_quality_parts.lifecycle import _npi_shard_filter_sql
from process.provider_quality_parts.scoring.loo_sql import _loo_moment_expressions as _loo_moment_expressions
from process.provider_quality_parts.scoring.loo_sql import _loo_qpp_expressions as _loo_qpp_expressions
from process.provider_quality_parts.scoring.loo_sql import _loo_qpp_single_quantile_sql as _loo_qpp_single_quantile_sql
from process.provider_quality_parts.scoring.loo_sql import _LooMomentSpec as _LooMomentSpec
from process.provider_quality_parts.scoring.phase6_sql import _PHASE6_DOMAIN_SQL_TEMPLATE as _PHASE6_DOMAIN_SQL_TEMPLATE
from process.provider_quality_parts.scoring.phase6_sql import (
    _cohort_sql_phase_6_domain_shard as _cohort_sql_phase_6_domain_shard,
)
from process.provider_quality_parts.scoring.phase7_sql import (
    _PHASE7_COHORT_META_TEMPLATE as _PHASE7_COHORT_META_TEMPLATE,
)
from process.provider_quality_parts.scoring.phase7_sql import _PHASE7_COV_CTE_TEMPLATE as _PHASE7_COV_CTE_TEMPLATE
from process.provider_quality_parts.scoring.phase7_sql import _PHASE7_COV_PIVOT_SQL as _PHASE7_COV_PIVOT_SQL
from process.provider_quality_parts.scoring.phase7_sql import _PHASE7_EMPTY_COV_CTE as _PHASE7_EMPTY_COV_CTE
from process.provider_quality_parts.scoring.phase7_sql import _PHASE7_SCORE_SQL_TEMPLATE as _PHASE7_SCORE_SQL_TEMPLATE
from process.provider_quality_parts.scoring.phase7_sql import (
    _cohort_sql_phase_7_score_shard as _cohort_sql_phase_7_score_shard,
)
from process.provider_quality_parts.scoring.phase7_sql import (
    _phase7_cohort_meta_ctes_sql as _phase7_cohort_meta_ctes_sql,
)
from process.provider_quality_parts.scoring.phase7_sql import _phase7_rx_cte_sql as _phase7_rx_cte_sql
from process.provider_quality_parts.scoring_math import (
    APPROP_DEADBAND_LOG,
    APPROP_DEFAULT_TAU_SQ,
    APPROP_LOG_CAP,
    APPROP_VAR_FLOOR,
    APPROP_VAR_NUM,
    CLIN_EC_480_MEASURE_ID_V50,
    CLIN_GRP_ADMIN_MEASURE_ID_V50,
    COST_ADMIN_EC_MEASURE_ID_V50,
    COST_ADMIN_GRP_MEASURE_ID_V50,
    COST_BENE_DEFAULT_TAU_SQ,
    COST_BENE_LOG_CAP_V4,
    COST_BENE_LOG_MAX,
    COST_BENE_LOG_MIN,
    COST_BENE_MEASURE_ID_V41,
    COST_BENE_MEASURE_ID_V50,
    COST_BENE_MIN_BENES,
    COST_BENE_TAU_SQ_V4,
    COST_BENE_VAR_FLOOR,
    COST_BENE_VAR_NUM,
    COST_OE_LOG_MAX,
    COST_OE_LOG_MIN,
    COST_OE_TAU_SQ,
    COST_OE_VAR_FLOOR,
    COST_OE_VAR_NUM,
    COST_PROC_OE_MIN_ALLOWED_SHARE,
    COST_PROC_OE_MIN_BENES,
    COST_PROC_OE_MIN_SERVICE_SHARE,
    COST_QPP_MEASURE_ID_V41,
    COST_QPP_MEASURE_ID_V50,
    COST_SCALE_LOG_PER_SD,
    QPP_CONFLICT_SPREAD_THRESHOLD,
    QPP_IQR_TO_SD,
    QPP_LOG_CAP,
    QPP_MEASURE_ID_V41,
    QPP_MEASURE_ID_V50,
    QPP_ORG_SIZE_VAR_SCALE_COST,
    QPP_ORG_SIZE_VAR_SCALE_QUAL,
    QPP_SCALE_LOG_PER_SD,
    QPP_SD_FLOOR,
    QPP_TAU_SQ,
    QPP_VAR_CONFLICT_ADD,
    QPP_VAR_GROUP,
    QPP_VAR_INDIVIDUAL,
)


def _cohort_sql_shard_delete(schema: str, table_name: str, *, use_npi_range: bool = False) -> str:
    """Return a standalone DELETE statement for one shard partition before INSERT."""
    shard_pred = _npi_shard_filter_sql("npi", use_npi_range=use_npi_range)
    return f"""
        DELETE FROM {schema}.{table_name}
        WHERE year = :year
          AND {shard_pred};
    """


def _phase5_mode_priority_values_sql(benchmark_modes: tuple[str, ...]) -> str:
    rows: list[str] = []
    if "zip" in benchmark_modes:
        rows.extend(
            (
                "('zip'::varchar, 'zip'::varchar, 'L1'::varchar, 1)",
                "('zip'::varchar, 'state'::varchar, 'L1'::varchar, 2)",
                "('zip'::varchar, 'national'::varchar, 'L1'::varchar, 3)",
                "('zip'::varchar, 'state'::varchar, 'L2'::varchar, 4)",
                "('zip'::varchar, 'national'::varchar, 'L2'::varchar, 5)",
            )
        )
    if "state" in benchmark_modes:
        rows.extend(
            (
                "('state'::varchar, 'state'::varchar, 'L1'::varchar, 1)",
                "('state'::varchar, 'national'::varchar, 'L1'::varchar, 2)",
                "('state'::varchar, 'state'::varchar, 'L2'::varchar, 3)",
                "('state'::varchar, 'national'::varchar, 'L2'::varchar, 4)",
            )
        )
    if "national" in benchmark_modes:
        rows.extend(
            (
                "('national'::varchar, 'national'::varchar, 'L1'::varchar, 1)",
                "('national'::varchar, 'national'::varchar, 'L2'::varchar, 2)",
            )
        )
    return ",\n                ".join(rows)


_PHASE5_MEASURE_SQL_TEMPLATE = """
        INSERT INTO {schema}.{measure_table} ({measure_insert_cols_sql})
        WITH provider_featured AS (
            SELECT
                f.{feature_npi_col} AS npi,
                f.{feature_year_col} AS year,
                {feature_provider_class_expr} AS provider_class,
                {feature_specialty_expr} AS specialty,
                {feature_taxonomy_expr} AS taxonomy,
                {feature_classification_expr} AS classification,
                {feature_state_expr} AS state,
                {feature_zip_expr} AS zip5,
                ('class:' || {feature_provider_class_expr})::varchar AS class_bucket,
                f.cost_proc_oe::float8 AS cost_proc_oe,
                ({feature_cost_expr})::float8 AS cost_med_per_bene,
                f.cost_matched_allowed_share::float8 AS cost_matched_allowed_share,
                f.cost_matched_service_share::float8 AS cost_matched_service_share,
                f.utilization_day_rate::float8 AS utilization_day_rate,
                f.effective_bene_n::float8 AS effective_bene_n,
                ({feature_cost_bene_expr})::float8 AS cost_effective_bene_n,
                CASE
                    WHEN f.utilization_day_rate IS NOT NULL
                     AND f.utilization_day_rate <> 'NaN'::float8
                     AND f.utilization_day_rate > 0.0
                     AND f.utilization_day_rate < 'Infinity'::float8
                     AND f.effective_bene_n IS NOT NULL
                     AND f.effective_bene_n <> 'NaN'::float8
                     AND f.effective_bene_n > 0.0
                     AND f.effective_bene_n < 'Infinity'::float8
                    THEN LN(f.utilization_day_rate::float8)
                    ELSE NULL
                END AS self_log_approp,
                CASE
                    WHEN ({feature_cost_expr}) IS NOT NULL
                     AND ({feature_cost_expr}) <> 'NaN'::float8
                     AND ({feature_cost_expr}) > 0.0
                     AND ({feature_cost_expr}) < 'Infinity'::float8
                     AND ({feature_cost_bene_expr}) IS NOT NULL
                     AND ({feature_cost_bene_expr}) <> 'NaN'::float8
                     AND ({feature_cost_bene_expr}) >= {cost_bene_min_benes}
                     AND ({feature_cost_bene_expr}) < 'Infinity'::float8
                    THEN LN(({feature_cost_expr})::float8)
                    ELSE NULL
                END AS self_log_cost,
                CASE WHEN {qpp_valid_pred} THEN q.quality_score::float8 ELSE NULL END AS qpp_quality_valid,
                CASE WHEN {qpp_cost_valid_pred} THEN q.cost_score::float8 ELSE NULL END AS qpp_cost_valid,
                COALESCE({qpp_attr_col}, 'unknown')::varchar(32) AS qpp_attribution_type,
                {qpp_spread_col} AS qpp_quality_spread,
                {qpp_row_cnt_col} AS qpp_evidence_n,
                {qpp_org_cnt_col} AS qpp_org_member_count,
                sig.cost_admin_ec_log_rr,
                sig.cost_admin_ec_log_var,
                sig.cost_admin_ec_rel,
                sig.cost_admin_ec_ev_n,
                sig.cost_admin_ec_peer_n,
                sig.cost_admin_ec_obs,
                sig.cost_admin_ec_tgt,
                sig.cost_admin_grp_log_rr,
                sig.cost_admin_grp_log_var,
                sig.cost_admin_grp_rel,
                sig.cost_admin_grp_ev_n,
                sig.cost_admin_grp_peer_n,
                sig.cost_admin_grp_obs,
                sig.cost_admin_grp_tgt,
                sig.clin_ec_480_log_rr,
                sig.clin_ec_480_log_var,
                sig.clin_ec_480_rel,
                sig.clin_ec_480_ev_n,
                sig.clin_ec_480_peer_n,
                sig.clin_ec_480_obs,
                sig.clin_ec_480_tgt,
                sig.clin_grp_admin_log_rr,
                sig.clin_grp_admin_log_var,
                sig.clin_grp_admin_rel,
                sig.clin_grp_admin_ev_n,
                sig.clin_grp_admin_peer_n,
                sig.clin_grp_admin_obs,
                sig.clin_grp_admin_tgt,
                sig.clin_grp_admin_raw_rate
            FROM {schema}.{feature_table} f
            LEFT JOIN {schema}.{qpp_table} q
              ON q.npi = f.{feature_npi_col}
             AND q.year = f.{feature_year_col}
            {v50_signals_join}
            WHERE f.{feature_year_col} = :year
              AND {shard_pred}
        ),
        unique_scope_levels(geography_scope, cohort_level, canonical_mode, min_peer_n) AS (
            VALUES
                ('zip'::varchar, 'L1'::varchar, 'zip'::varchar, {zip_min_peer_n}),
                ('state'::varchar, 'L1'::varchar, '{canonical_state_mode}'::varchar, {state_min_peer_n}),
                ('national'::varchar, 'L1'::varchar, '{canonical_nat_mode}'::varchar, {nat_min_peer_n}),
                ('state'::varchar, 'L2'::varchar, '{canonical_state_mode}'::varchar, {state_min_peer_n}),
                ('national'::varchar, 'L2'::varchar, '{canonical_nat_mode}'::varchar, {nat_min_peer_n})
        ),
        unique_candidates AS MATERIALIZED (
            SELECT
                pf.*,
                sl.geography_scope,
                sl.cohort_level,
                sl.canonical_mode,
                sl.min_peer_n,
                CASE sl.geography_scope
                    WHEN 'zip' THEN CASE WHEN pf.zip5 IS NOT NULL THEN 'zip:' || pf.zip5 ELSE NULL END
                    WHEN 'state' THEN CASE WHEN pf.state IS NOT NULL THEN 'state:' || pf.state ELSE NULL END
                    ELSE 'national'
                END::varchar AS geography_value,
                CASE sl.cohort_level
                    WHEN 'L1' THEN pf.taxonomy
                    ELSE 'all'::varchar
                END::varchar AS target_taxonomy
            FROM provider_featured pf
            CROSS JOIN unique_scope_levels sl
            WHERE pf.provider_class <> 'unknown'
              AND pf.specialty <> 'unknown'
              AND (sl.cohort_level <> 'L1' OR pf.taxonomy <> 'unknown')
              AND (sl.geography_scope <> 'zip' OR ('zip' IN ({benchmark_mode_list_sql}) AND pf.zip5 IS NOT NULL))
              AND (sl.geography_scope <> 'state' OR (('state' IN ({benchmark_mode_list_sql}) OR 'zip' IN ({benchmark_mode_list_sql})) AND pf.state IS NOT NULL))
        ),
        evaluated_unique AS (
            SELECT
                u.npi,
                u.year,
                u.geography_scope AS selected_geography_scope,
                u.geography_value AS selected_geography_value,
                u.cohort_level AS selected_cohort_level,
                u.specialty AS selected_specialty,
                u.target_taxonomy AS selected_taxonomy,
                u.classification AS selected_classification,
                u.class_bucket AS selected_procedure_bucket,
                u.min_peer_n,
                u.cost_proc_oe,
                u.cost_med_per_bene,
                u.cost_matched_allowed_share,
                u.cost_matched_service_share,
                u.utilization_day_rate,
                u.effective_bene_n,
                u.cost_effective_bene_n,
                u.qpp_quality_valid,
                u.qpp_cost_valid,
                u.qpp_attribution_type,
                u.qpp_quality_spread,
                u.qpp_evidence_n,
                u.qpp_org_member_count,
                (
                    u.cost_admin_ec_log_rr IS NOT NULL
                    AND u.cost_admin_ec_log_rr <> 'NaN'::float8
                    AND ABS(u.cost_admin_ec_log_rr) < 'Infinity'::float8
                    AND u.cost_admin_ec_log_var IS NOT NULL
                    AND u.cost_admin_ec_log_var <> 'NaN'::float8
                    AND u.cost_admin_ec_log_var > 0.0
                    AND u.cost_admin_ec_log_var < 'Infinity'::float8
                ) AS has_admin_ec_cost,
                (
                    u.cost_admin_grp_log_rr IS NOT NULL
                    AND u.cost_admin_grp_log_rr <> 'NaN'::float8
                    AND ABS(u.cost_admin_grp_log_rr) < 'Infinity'::float8
                    AND u.cost_admin_grp_log_var IS NOT NULL
                    AND u.cost_admin_grp_log_var <> 'NaN'::float8
                    AND u.cost_admin_grp_log_var > 0.0
                    AND u.cost_admin_grp_log_var < 'Infinity'::float8
                ) AS has_admin_grp_cost,
                COALESCE(t.selected_ring, 0)::int AS selected_ring,
                COALESCE({peer_peer_n_expr}, 0)::int AS selected_peer_n,
                {cost_obs_log_expr} AS cost_obs_log,
                {approp_loo_sql},
                {cost_loo_sql},
                {qpp_loo_sql},
                {qpp_cost_loo_sql}
            FROM unique_candidates u
            JOIN {schema}.{peer_target_table} t
              ON t.{peer_target_year_col} = u.year
             AND {peer_benchmark_mode_expr} = u.canonical_mode
             AND {peer_scope_expr} = u.geography_scope
             AND {peer_geo_value_expr} = u.geography_value
             AND {peer_cohort_level_expr} = u.cohort_level
             AND {peer_specialty_expr} = u.specialty
             AND {peer_taxonomy_expr} = u.target_taxonomy
             AND {peer_procedure_bucket_expr} = u.class_bucket
        ),
        mode_priorities(benchmark_mode, geography_scope, cohort_level, priority_rank) AS (
            VALUES
                {mode_priority_values}
        ),
        mode_candidates AS (
            SELECT
                mp.benchmark_mode,
                mp.priority_rank,
                eu.*,
                (
                    eu.utilization_day_rate IS NOT NULL
                    AND eu.utilization_day_rate <> 'NaN'::float8
                    AND eu.utilization_day_rate > 0.0
                    AND eu.utilization_day_rate < 'Infinity'::float8
                    AND eu.effective_bene_n IS NOT NULL
                    AND eu.effective_bene_n <> 'NaN'::float8
                    AND eu.effective_bene_n > 0.0
                    AND eu.effective_bene_n < 'Infinity'::float8
                    AND eu.approp_loo_n >= eu.min_peer_n
                    AND eu.approp_loo_mean IS NOT NULL
                ) AS is_approp_eligible,
                (
                    eu.cost_med_per_bene IS NOT NULL
                    AND eu.cost_med_per_bene <> 'NaN'::float8
                    AND eu.cost_med_per_bene > 0.0
                    AND eu.cost_med_per_bene < 'Infinity'::float8
                    AND eu.cost_effective_bene_n IS NOT NULL
                    AND eu.cost_effective_bene_n <> 'NaN'::float8
                    AND eu.cost_effective_bene_n >= {cost_bene_min_benes}
                    AND eu.cost_effective_bene_n < 'Infinity'::float8
                    AND eu.cost_loo_n >= eu.min_peer_n
                    AND eu.cost_loo_mean IS NOT NULL
                ) AS is_cost_eligible,
                (
                    eu.qpp_cost_valid IS NOT NULL
                    AND eu.qpp_cost_loo_n >= eu.min_peer_n
                    AND eu.qpp_cost_loo_median IS NOT NULL
                ) AS is_qpp_cost_raw_eligible,
                (
                    eu.cost_proc_oe IS NOT NULL
                    AND eu.cost_proc_oe <> 'NaN'::float8
                    AND eu.cost_proc_oe > 0.0
                    AND eu.cost_proc_oe < 'Infinity'::float8
                    AND eu.effective_bene_n IS NOT NULL
                    AND eu.effective_bene_n <> 'NaN'::float8
                    AND eu.effective_bene_n >= {cost_proc_oe_min_benes}
                    AND eu.effective_bene_n < 'Infinity'::float8
                    AND eu.cost_matched_allowed_share IS NOT NULL
                    AND eu.cost_matched_allowed_share <> 'NaN'::float8
                    AND eu.cost_matched_allowed_share >= {cost_proc_oe_min_allowed_share}
                    AND eu.cost_matched_allowed_share < 'Infinity'::float8
                    AND eu.cost_matched_service_share IS NOT NULL
                    AND eu.cost_matched_service_share <> 'NaN'::float8
                    AND eu.cost_matched_service_share >= {cost_proc_oe_min_service_share}
                    AND eu.cost_matched_service_share < 'Infinity'::float8
                ) AS is_cost_oe_eligible,
                (
                    eu.qpp_quality_valid IS NOT NULL
                    AND eu.qpp_loo_n >= eu.min_peer_n
                    AND eu.qpp_loo_median IS NOT NULL
                ) AS is_qpp_eligible
            FROM evaluated_unique eu
            JOIN mode_priorities mp
              ON mp.geography_scope = eu.selected_geography_scope
             AND mp.cohort_level = eu.selected_cohort_level
        ),
        winning_ranks AS (
            SELECT
                c.*,
                MIN(c.priority_rank) FILTER (WHERE c.is_approp_eligible) OVER w AS approp_rank,
                MIN(c.priority_rank) FILTER (WHERE c.is_cost_eligible) OVER w AS cost_rank,
                BOOL_OR(c.is_cost_eligible) OVER w AS has_partb_cost,
                MIN(c.priority_rank) FILTER (WHERE c.is_qpp_cost_raw_eligible) OVER w AS qpp_cost_rank,
                MIN(c.priority_rank) FILTER (WHERE c.is_qpp_eligible) OVER w AS qpp_rank
            FROM mode_candidates c
            WINDOW w AS (PARTITION BY c.npi, c.year, c.benchmark_mode)
        ),
        raw_measures AS (
            SELECT
                c.npi,
                c.year,
                c.benchmark_mode,
                m.measure_id,
                m.domain,
                m.observed_value,
                m.target_value,
                m.raw_log_rr,
                m.sampling_var,
                m.tau_sq,
                m.measure_peer_n,
                m.evidence_n,
                {peer_group_expr} AS peer_group,
                c.selected_cohort_level,
                c.selected_geography_scope,
                c.selected_geography_value,
                c.selected_specialty,
                c.selected_taxonomy,
                c.selected_classification,
                c.selected_procedure_bucket,
                c.selected_peer_n,
                m.direction,
                m.source,
                m.attribution_scope,
                NULL::float8 AS raw_cms_rate
            FROM winning_ranks c
            CROSS JOIN LATERAL (
                VALUES
                    (
                        c.priority_rank = c.approp_rank AND c.is_approp_eligible,
                        'utilization_excess_day_rate_v3'::varchar,
                        'appropriateness'::varchar,
                        c.utilization_day_rate::float8,
                        CASE WHEN c.is_approp_eligible THEN EXP(c.approp_loo_mean)::float8 ELSE NULL END,
                        CASE
                            WHEN c.is_approp_eligible
                            THEN LEAST({approp_log_cap}, GREATEST(0.0, LN(c.utilization_day_rate) - c.approp_loo_mean - {approp_deadband_log}))::float8
                            ELSE NULL
                        END,
                        CASE
                            WHEN c.is_approp_eligible
                            THEN (({approp_var_num} / GREATEST(c.effective_bene_n, 1.0)) + {approp_var_floor})::float8
                            ELSE NULL
                        END,
                        c.approp_loo_tau_sq::float8,
                        c.approp_loo_n::float8,
                        c.effective_bene_n::float8,
                        'lower_is_better'::varchar,
                        'claims_pricing_v50'::varchar,
                        'individual'::varchar(32)
                    ),
                    (
                        c.priority_rank = c.cost_rank AND c.is_cost_eligible,
                        '{cost_measure_id_v50}'::varchar,
                        'cost'::varchar,
                        c.cost_med_per_bene::float8,
                        CASE WHEN c.is_cost_eligible THEN EXP(c.cost_loo_mean)::float8 ELSE NULL END,
                        CASE
                            WHEN c.is_cost_eligible
                            THEN LEAST(
                                {cost_bene_log_cap_v4},
                                GREATEST(
                                    -{cost_bene_log_cap_v4},
                                    ((c.cost_obs_log - c.cost_loo_mean) / c.cost_loo_sd_eff) * {cost_scale_log_per_sd}
                                )
                            )::float8
                            ELSE NULL
                        END,
                        CASE
                            WHEN c.is_cost_eligible
                            THEN (
                                GREATEST({cost_bene_var_num} / GREATEST(c.cost_effective_bene_n, 1.0), {cost_bene_var_floor})
                                * POWER({cost_scale_log_per_sd} / c.cost_loo_sd_eff, 2)
                            )::float8
                            ELSE NULL
                        END,
                        {cost_bene_tau_sq_v4}::float8,
                        c.cost_loo_n::float8,
                        c.cost_effective_bene_n::float8,
                        'lower_is_better'::varchar,
                        'claims_pricing_v50'::varchar,
                        'individual'::varchar(32)
                    ),
                    (
                        c.priority_rank = c.qpp_cost_rank
                        AND c.is_qpp_cost_raw_eligible
                        AND NOT c.has_admin_ec_cost
                        AND NOT (c.has_admin_grp_cost AND c.has_partb_cost)
                        AND (
                            c.has_partb_cost
                            OR LOWER(BTRIM(COALESCE(c.qpp_attribution_type, ''))) = 'individual'
                        ),
                        '{cost_qpp_measure_id_v50}'::varchar,
                        'cost'::varchar,
                        c.qpp_cost_valid::float8,
                        c.qpp_cost_loo_median::float8,
                        CASE
                            WHEN c.is_qpp_cost_raw_eligible
                            THEN LEAST(
                                {qpp_log_cap},
                                GREATEST(
                                    -{qpp_log_cap},
                                    ((c.qpp_cost_loo_median - c.qpp_cost_valid) / GREATEST(c.qpp_cost_loo_iqr / {qpp_iqr_to_sd}, {qpp_sd_floor})) * {qpp_scale_log_per_sd}
                                )
                            )::float8
                            ELSE NULL
                        END,
                        {qpp_cost_var_sql},
                        {qpp_tau_sq}::float8,
                        c.qpp_cost_loo_n::float8,
                        c.qpp_evidence_n::float8,
                        'higher_is_better'::varchar,
                        'cms_qpp_v50'::varchar,
                        CASE
                            WHEN LOWER(BTRIM(COALESCE(c.qpp_attribution_type, ''))) = 'individual' THEN 'individual'
                            ELSE 'group_practice'
                        END::varchar(32)
                    ),
                    (
                        c.priority_rank = c.qpp_rank AND c.is_qpp_eligible,
                        '{qpp_measure_id_v50}'::varchar,
                        'effectiveness'::varchar,
                        c.qpp_quality_valid::float8,
                        c.qpp_loo_median::float8,
                        CASE
                            WHEN c.is_qpp_eligible
                            THEN LEAST(
                                {qpp_log_cap},
                                GREATEST(
                                    -{qpp_log_cap},
                                    ((c.qpp_loo_median - c.qpp_quality_valid) / GREATEST(c.qpp_loo_iqr / {qpp_iqr_to_sd}, {qpp_sd_floor})) * {qpp_scale_log_per_sd}
                                )
                            )::float8
                            ELSE NULL
                        END,
                        {qpp_qual_var_sql},
                        {qpp_tau_sq}::float8,
                        c.qpp_loo_n::float8,
                        c.qpp_evidence_n::float8,
                        'higher_is_better'::varchar,
                        'cms_qpp_v50'::varchar,
                        CASE
                            WHEN LOWER(BTRIM(COALESCE(c.qpp_attribution_type, ''))) = 'individual' THEN 'individual'
                            ELSE 'group_practice'
                        END::varchar(32)
                    )
            ) AS m(
                emit_row,
                measure_id,
                domain,
                observed_value,
                target_value,
                raw_log_rr,
                sampling_var,
                tau_sq,
                measure_peer_n,
                evidence_n,
                direction,
                source,
                attribution_scope
            )
            WHERE (
                (c.priority_rank = c.approp_rank AND c.is_approp_eligible)
                OR (c.priority_rank = c.cost_rank AND c.is_cost_eligible)
                OR (
                    c.priority_rank = c.qpp_cost_rank
                    AND c.is_qpp_cost_raw_eligible
                    AND (
                        c.has_partb_cost
                        OR c.has_admin_ec_cost
                        OR LOWER(BTRIM(COALESCE(c.qpp_attribution_type, ''))) = 'individual'
                    )
                )
                OR (c.priority_rank = c.qpp_rank AND c.is_qpp_eligible)
            )
              AND m.emit_row
        ),
        shrunk AS (
            SELECT
                rm.*,
                (GREATEST(rm.sampling_var, 1e-6) + (GREATEST(rm.tau_sq, 1e-6) / GREATEST(rm.measure_peer_n, 1.0)))::float8 AS total_obs_var
            FROM raw_measures rm
        ),
        posterior AS (
            SELECT
                sh.*,
                (GREATEST(sh.tau_sq, 1e-6) / (GREATEST(sh.tau_sq, 1e-6) + sh.total_obs_var))::float8 AS shrinkage_reliability,
                ((GREATEST(sh.tau_sq, 1e-6) / (GREATEST(sh.tau_sq, 1e-6) + sh.total_obs_var)) * sh.raw_log_rr)::float8 AS log_risk_ratio,
                GREATEST(
                    (GREATEST(sh.tau_sq, 1e-6) / (GREATEST(sh.tau_sq, 1e-6) + sh.total_obs_var)) * sh.total_obs_var,
                    1e-6
                )::float8 AS log_variance
            FROM shrunk sh
        ),
        winning_flags AS (
            SELECT
                npi,
                year,
                benchmark_mode,
                BOOL_OR(is_cost_eligible) AS has_partb_cost,
                BOOL_OR(is_qpp_eligible) AS has_qpp_qual
            FROM winning_ranks
            GROUP BY npi, year, benchmark_mode
        ),
        v50_modes(benchmark_mode) AS (
            VALUES
                {benchmark_mode_values}
        ),
        v50_admin_posterior AS (
            SELECT
                pf.npi,
                pf.year,
                bm.benchmark_mode,
                am.measure_id,
                am.domain,
                am.observed_value,
                am.target_value,
                am.log_risk_ratio,
                am.log_variance,
                am.shrinkage_reliability,
                am.measure_peer_n,
                am.evidence_n,
                'national|cms_admin'::varchar(128) AS peer_group,
                'L2'::varchar(32) AS selected_cohort_level,
                'national'::varchar(16) AS selected_geography_scope,
                'national'::varchar(128) AS selected_geography_value,
                pf.specialty AS selected_specialty,
                'all'::varchar(32) AS selected_taxonomy,
                pf.classification AS selected_classification,
                pf.class_bucket AS selected_procedure_bucket,
                am.measure_peer_n AS selected_peer_n,
                'lower_is_better'::varchar(16) AS direction,
                am.source,
                am.attribution_scope,
                am.raw_cms_rate
            FROM provider_featured pf
            CROSS JOIN v50_modes bm
            LEFT JOIN winning_flags wf
              ON wf.npi = pf.npi AND wf.year = pf.year AND wf.benchmark_mode = bm.benchmark_mode
            CROSS JOIN LATERAL (
                VALUES
                    (
                        pf.cost_admin_ec_log_rr IS NOT NULL
                        AND pf.cost_admin_ec_log_rr <> 'NaN'::float8
                        AND ABS(pf.cost_admin_ec_log_rr) < 'Infinity'::float8
                        AND pf.cost_admin_ec_log_var IS NOT NULL
                        AND pf.cost_admin_ec_log_var <> 'NaN'::float8
                        AND pf.cost_admin_ec_log_var > 0.0
                        AND pf.cost_admin_ec_log_var < 'Infinity'::float8,
                        '{cost_admin_ec_measure_id_v50}'::varchar,
                        'cost'::varchar,
                        pf.cost_admin_ec_obs::float8,
                        pf.cost_admin_ec_tgt::float8,
                        pf.cost_admin_ec_log_rr::float8,
                        pf.cost_admin_ec_log_var::float8,
                        pf.cost_admin_ec_rel::float8,
                        pf.cost_admin_ec_peer_n::float8,
                        pf.cost_admin_ec_ev_n::float8,
                        'cms_admin_ec_v50'::varchar,
                        'individual'::varchar(32),
                        NULL::float8
                    ),
                    (
                        pf.cost_admin_grp_log_rr IS NOT NULL
                        AND pf.cost_admin_grp_log_rr <> 'NaN'::float8
                        AND ABS(pf.cost_admin_grp_log_rr) < 'Infinity'::float8
                        AND pf.cost_admin_grp_log_var IS NOT NULL
                        AND pf.cost_admin_grp_log_var <> 'NaN'::float8
                        AND pf.cost_admin_grp_log_var > 0.0
                        AND pf.cost_admin_grp_log_var < 'Infinity'::float8
                        AND (
                            COALESCE(wf.has_partb_cost, FALSE)
                            OR (
                                pf.cost_admin_ec_log_rr IS NOT NULL
                                AND pf.cost_admin_ec_log_rr <> 'NaN'::float8
                                AND ABS(pf.cost_admin_ec_log_rr) < 'Infinity'::float8
                                AND pf.cost_admin_ec_log_var IS NOT NULL
                                AND pf.cost_admin_ec_log_var <> 'NaN'::float8
                                AND pf.cost_admin_ec_log_var > 0.0
                                AND pf.cost_admin_ec_log_var < 'Infinity'::float8
                            )
                        ),
                        '{cost_admin_grp_measure_id_v50}'::varchar,
                        'cost'::varchar,
                        pf.cost_admin_grp_obs::float8,
                        pf.cost_admin_grp_tgt::float8,
                        pf.cost_admin_grp_log_rr::float8,
                        pf.cost_admin_grp_log_var::float8,
                        pf.cost_admin_grp_rel::float8,
                        pf.cost_admin_grp_peer_n::float8,
                        pf.cost_admin_grp_ev_n::float8,
                        'cms_admin_grp_v50'::varchar,
                        'group_practice'::varchar(32),
                        NULL::float8
                    ),
                    (
                        pf.clin_ec_480_log_rr IS NOT NULL
                        AND pf.clin_ec_480_log_rr <> 'NaN'::float8
                        AND ABS(pf.clin_ec_480_log_rr) < 'Infinity'::float8
                        AND pf.clin_ec_480_log_var IS NOT NULL
                        AND pf.clin_ec_480_log_var <> 'NaN'::float8
                        AND pf.clin_ec_480_log_var > 0.0
                        AND pf.clin_ec_480_log_var < 'Infinity'::float8,
                        '{clin_ec_480_measure_id_v50}'::varchar,
                        'effectiveness'::varchar,
                        pf.clin_ec_480_obs::float8,
                        pf.clin_ec_480_tgt::float8,
                        pf.clin_ec_480_log_rr::float8,
                        pf.clin_ec_480_log_var::float8,
                        pf.clin_ec_480_rel::float8,
                        pf.clin_ec_480_peer_n::float8,
                        pf.clin_ec_480_ev_n::float8,
                        'cms_admin_ec_v50'::varchar,
                        'individual'::varchar(32),
                        pf.clin_ec_480_obs::float8
                    ),
                    (
                        pf.clin_grp_admin_log_rr IS NOT NULL
                        AND pf.clin_grp_admin_log_rr <> 'NaN'::float8
                        AND ABS(pf.clin_grp_admin_log_rr) < 'Infinity'::float8
                        AND pf.clin_grp_admin_log_var IS NOT NULL
                        AND pf.clin_grp_admin_log_var <> 'NaN'::float8
                        AND pf.clin_grp_admin_log_var > 0.0
                        AND pf.clin_grp_admin_log_var < 'Infinity'::float8
                        AND NOT COALESCE(wf.has_qpp_qual, FALSE)
                        AND NOT (
                            pf.clin_ec_480_log_rr IS NOT NULL
                            AND pf.clin_ec_480_log_rr <> 'NaN'::float8
                            AND ABS(pf.clin_ec_480_log_rr) < 'Infinity'::float8
                            AND pf.clin_ec_480_log_var IS NOT NULL
                            AND pf.clin_ec_480_log_var <> 'NaN'::float8
                            AND pf.clin_ec_480_log_var > 0.0
                            AND pf.clin_ec_480_log_var < 'Infinity'::float8
                        ),
                        '{clin_grp_admin_measure_id_v50}'::varchar,
                        'effectiveness_group'::varchar,
                        pf.clin_grp_admin_obs::float8,
                        pf.clin_grp_admin_tgt::float8,
                        pf.clin_grp_admin_log_rr::float8,
                        pf.clin_grp_admin_log_var::float8,
                        pf.clin_grp_admin_rel::float8,
                        pf.clin_grp_admin_peer_n::float8,
                        pf.clin_grp_admin_ev_n::float8,
                        'cms_admin_grp_v50'::varchar,
                        'group_practice'::varchar(32),
                        pf.clin_grp_admin_raw_rate::float8
                    )
            ) AS am(
                emit_row,
                measure_id,
                domain,
                observed_value,
                target_value,
                log_risk_ratio,
                log_variance,
                shrinkage_reliability,
                measure_peer_n,
                evidence_n,
                source,
                attribution_scope,
                raw_cms_rate
            )
            WHERE (
                pf.cost_admin_ec_log_rr IS NOT NULL
                OR pf.cost_admin_grp_log_rr IS NOT NULL
                OR pf.clin_ec_480_log_rr IS NOT NULL
                OR pf.clin_grp_admin_log_rr IS NOT NULL
            )
              AND am.emit_row
        )
        SELECT
            {measure_select_cols_sql}
        FROM posterior s
        UNION ALL
        SELECT
            {measure_select_cols_sql}
        FROM v50_admin_posterior s;
    """


_PHASE5_STATIC_PARAMS: dict[str, Any] = {
    "peer_group_expr": (
        "LEFT(CONCAT_WS('|', c.selected_geography_value"
        " || CASE WHEN c.selected_geography_scope = 'zip' AND COALESCE(c.selected_ring, 0) > 0"
        " THEN ':' || 'r' || c.selected_ring::varchar ELSE '' END,"
        " c.selected_cohort_level, c.selected_specialty, c.selected_taxonomy, c.selected_procedure_bucket), 128)::varchar(128)"
    ),
    "zip_min_peer_n": PROVIDER_QUALITY_ZIP_MIN_PEER_N,
    "state_min_peer_n": PROVIDER_QUALITY_MIN_STATE_PEER_N,
    "nat_min_peer_n": PROVIDER_QUALITY_NATIONAL_MIN_PEER_N,
    "cost_bene_min_benes": COST_BENE_MIN_BENES,
    "approp_log_cap": APPROP_LOG_CAP,
    "approp_deadband_log": APPROP_DEADBAND_LOG,
    "approp_var_num": APPROP_VAR_NUM,
    "approp_var_floor": APPROP_VAR_FLOOR,
    "cost_bene_log_max": COST_BENE_LOG_MAX,
    "cost_bene_log_min": COST_BENE_LOG_MIN,
    "cost_bene_log_cap_v4": COST_BENE_LOG_CAP_V4,
    "cost_scale_log_per_sd": COST_SCALE_LOG_PER_SD,
    "cost_bene_tau_sq_v4": COST_BENE_TAU_SQ_V4,
    "cost_measure_id_v41": COST_BENE_MEASURE_ID_V41,
    "cost_measure_id_v50": COST_BENE_MEASURE_ID_V50,
    "cost_qpp_measure_id_v41": COST_QPP_MEASURE_ID_V41,
    "cost_qpp_measure_id_v50": COST_QPP_MEASURE_ID_V50,
    "cost_admin_ec_measure_id_v50": COST_ADMIN_EC_MEASURE_ID_V50,
    "cost_admin_grp_measure_id_v50": COST_ADMIN_GRP_MEASURE_ID_V50,
    "clin_ec_480_measure_id_v50": CLIN_EC_480_MEASURE_ID_V50,
    "clin_grp_admin_measure_id_v50": CLIN_GRP_ADMIN_MEASURE_ID_V50,
    "cost_bene_var_num": COST_BENE_VAR_NUM,
    "cost_bene_var_floor": COST_BENE_VAR_FLOOR,
    "cost_oe_log_max": COST_OE_LOG_MAX,
    "cost_oe_log_min": COST_OE_LOG_MIN,
    "cost_oe_var_num": COST_OE_VAR_NUM,
    "cost_oe_var_floor": COST_OE_VAR_FLOOR,
    "cost_oe_tau_sq": COST_OE_TAU_SQ,
    "cost_proc_oe_min_benes": COST_PROC_OE_MIN_BENES,
    "cost_proc_oe_min_allowed_share": COST_PROC_OE_MIN_ALLOWED_SHARE,
    "cost_proc_oe_min_service_share": COST_PROC_OE_MIN_SERVICE_SHARE,
    "qpp_measure_id_v41": QPP_MEASURE_ID_V41,
    "qpp_measure_id_v50": QPP_MEASURE_ID_V50,
    "qpp_log_cap": QPP_LOG_CAP,
    "qpp_iqr_to_sd": QPP_IQR_TO_SD,
    "qpp_sd_floor": QPP_SD_FLOOR,
    "qpp_scale_log_per_sd": QPP_SCALE_LOG_PER_SD,
    "qpp_var_individual": QPP_VAR_INDIVIDUAL,
    "qpp_var_group": QPP_VAR_GROUP,
    "qpp_conflict_spread_threshold": QPP_CONFLICT_SPREAD_THRESHOLD,
    "qpp_var_conflict_add": QPP_VAR_CONFLICT_ADD,
    "qpp_tau_sq": QPP_TAU_SQ,
    "qpp_qual_var_sql": _qpp_sampling_var_sql_v41(
        "c.qpp_attribution_type",
        "c.qpp_org_member_count",
        org_var_scale=QPP_ORG_SIZE_VAR_SCALE_QUAL,
        spread_expr="c.qpp_quality_spread",
    ),
    "qpp_cost_var_sql": _qpp_sampling_var_sql_v41(
        "c.qpp_attribution_type",
        "c.qpp_org_member_count",
        org_var_scale=QPP_ORG_SIZE_VAR_SCALE_COST,
    ),
}


def _phase5_cost_obs_log_expr(has_loo_bounds: bool) -> str:
    """Return winsorized log-cost observation SQL matching Phase 4 P01/P99 bounds."""
    if not has_loo_bounds:
        return "u.self_log_cost::float8"
    return (
        "(CASE WHEN t.cost_p01 IS NOT NULL AND t.cost_p99 IS NOT NULL AND t.cost_p01 <= t.cost_p99"
        " AND u.self_log_cost IS NOT NULL"
        " THEN LEAST(t.cost_p99, GREATEST(t.cost_p01, u.self_log_cost))"
        " ELSE u.self_log_cost END)::float8"
    )


def _phase5_qpp_param_map(ctx: dict[str, Any], is_member_expr: str) -> dict[str, Any]:
    qpp_attr_col = "q.attribution_type" if ctx.get("qpp_has_attribution_cols") else "'unknown'::varchar"
    has_attr = bool(ctx.get("qpp_has_attribution_cols"))
    if ctx.get("feature_has_v50_org_cols") and ctx.get("qpp_has_org_cols"):
        org_cnt_col = "GREATEST(COALESCE(f.resolved_org_member_count, q.org_member_count, 1), 1)::int"
    elif ctx.get("feature_has_v50_org_cols"):
        org_cnt_col = "GREATEST(COALESCE(f.resolved_org_member_count, 1), 1)::int"
    elif ctx.get("qpp_has_org_cols"):
        org_cnt_col = "GREATEST(COALESCE(q.org_member_count, 1), 1)::int"
    else:
        org_cnt_col = "1::int"
    if ctx.get("v50_signals_table_exists") and ctx.get("v50_signals_table"):
        v50_sig_join = (
            f"LEFT JOIN {ctx['schema']}.{ctx['v50_signals_table']} sig "
            f"ON sig.npi = f.{ctx['feature_npi_col']} AND sig.year = f.{ctx['feature_year_col']}"
        )
    else:
        v50_sig_join = (
            "LEFT JOIN (SELECT NULL::bigint AS npi, NULL::int AS year,"
            " NULL::float8 AS cost_admin_ec_log_rr, NULL::float8 AS cost_admin_ec_log_var,"
            " NULL::float8 AS cost_admin_ec_rel, NULL::float8 AS cost_admin_ec_ev_n,"
            " NULL::float8 AS cost_admin_ec_peer_n, NULL::float8 AS cost_admin_ec_obs,"
            " NULL::float8 AS cost_admin_ec_tgt, NULL::float8 AS cost_admin_grp_log_rr,"
            " NULL::float8 AS cost_admin_grp_log_var, NULL::float8 AS cost_admin_grp_rel,"
            " NULL::float8 AS cost_admin_grp_ev_n, NULL::float8 AS cost_admin_grp_peer_n,"
            " NULL::float8 AS cost_admin_grp_obs, NULL::float8 AS cost_admin_grp_tgt,"
            " NULL::float8 AS clin_ec_480_log_rr, NULL::float8 AS clin_ec_480_log_var,"
            " NULL::float8 AS clin_ec_480_rel, NULL::float8 AS clin_ec_480_ev_n,"
            " NULL::float8 AS clin_ec_480_peer_n, NULL::float8 AS clin_ec_480_obs,"
            " NULL::float8 AS clin_ec_480_tgt, NULL::float8 AS clin_grp_admin_log_rr,"
            " NULL::float8 AS clin_grp_admin_log_var, NULL::float8 AS clin_grp_admin_rel,"
            " NULL::float8 AS clin_grp_admin_ev_n, NULL::float8 AS clin_grp_admin_peer_n,"
            " NULL::float8 AS clin_grp_admin_obs, NULL::float8 AS clin_grp_admin_tgt,"
            " NULL::float8 AS clin_grp_admin_raw_rate WHERE FALSE) sig ON FALSE"
        )
    return {
        "qpp_attr_col": qpp_attr_col,
        "qpp_spread_col": "COALESCE(q.quality_score_spread, 0.0)::float8" if has_attr else "0.0::float8",
        "qpp_row_cnt_col": "COALESCE(NULLIF(q.reporting_row_count, 0), 1)::float8" if has_attr else "1.0::float8",
        "qpp_org_cnt_col": org_cnt_col,
        "v50_signals_join": v50_sig_join,
        "qpp_valid_pred": _valid_qpp_quality_sql_v41("q.quality_score", qpp_attr_col, "q.final_score", "q.cost_score"),
        "qpp_cost_valid_pred": _valid_qpp_cost_sql_v41("q.cost_score"),
        "qpp_loo_sql": _loo_qpp_expressions(ctx, is_member_expr),
        "qpp_cost_loo_sql": _loo_qpp_cost_expressions(ctx, is_member_expr),
    }


def _phase5_format_params(ctx: dict[str, Any]) -> dict[str, Any]:
    """Assemble template parameters for Phase 5 measure shard SQL generation."""
    use_range = bool(ctx.get("use_npi_range_shard"))
    has_loo_bounds = bool(ctx.get("peer_target_has_loo_bounds"))
    is_member_expr = (
        "(u.geography_scope = 'national'"
        " OR (u.geography_scope = 'state' AND u.state IS NOT NULL AND u.geography_value = 'state:' || u.state)"
        " OR (u.geography_scope = 'zip' AND u.zip5 IS NOT NULL AND u.geography_value = 'zip:' || u.zip5))"
    )
    modes = tuple(ctx["benchmark_modes"])
    canonical_state_mode = "state" if "state" in modes else ("zip" if "zip" in modes else "national")
    canonical_nat_mode = "national" if "national" in modes else canonical_state_mode
    approp_spec = _LooMomentSpec(
        "approp",
        "t.peer_n_appropriateness",
        "t.target_log_appropriateness_sum",
        "t.target_log_appropriateness_sq_sum",
        "u.self_log_approp",
        "t.approp_p01" if has_loo_bounds else None,
        "t.approp_p99" if has_loo_bounds else None,
        APPROP_DEFAULT_TAU_SQ,
    )
    cost_spec = _LooMomentSpec(
        "cost",
        "t.peer_n_cost",
        "t.target_log_cost_sum",
        "t.target_log_cost_sq_sum",
        "u.self_log_cost",
        "t.cost_p01" if has_loo_bounds else None,
        "t.cost_p99" if has_loo_bounds else None,
        COST_BENE_DEFAULT_TAU_SQ,
        emit_sd_eff=True,
    )
    cost_bene_expr = (
        "COALESCE(f.cost_effective_bene_n, f.effective_bene_n)"
        if ctx.get("feature_has_v41_cost_bene")
        else "f.effective_bene_n"
    )
    return {
        **ctx,
        **_PHASE5_STATIC_PARAMS,
        **_phase5_qpp_param_map(ctx, is_member_expr),
        "feature_cost_expr": "f.cost_med_per_bene",
        "feature_cost_bene_expr": cost_bene_expr,
        "cost_obs_log_expr": _phase5_cost_obs_log_expr(has_loo_bounds),
        "shard_pred": _npi_shard_filter_sql(f"f.{ctx['feature_npi_col']}", use_npi_range=use_range),
        "approp_loo_sql": _loo_moment_expressions(approp_spec, is_member_expr),
        "cost_loo_sql": _loo_moment_expressions(cost_spec, is_member_expr),
        "canonical_state_mode": canonical_state_mode,
        "canonical_nat_mode": canonical_nat_mode,
        "mode_priority_values": _phase5_mode_priority_values_sql(modes),
    }


def _cohort_sql_phase_5_measure_shard(ctx: dict[str, Any]) -> str:
    """Build v3.0 measure shard using 5-candidate deduplicated LOO lookup and EB shrinkage."""
    return _PHASE5_MEASURE_SQL_TEMPLATE.format(**_phase5_format_params(ctx))


__all__ = [
    "_LooMomentSpec",
    "_PHASE5_MEASURE_SQL_TEMPLATE",
    "_PHASE5_STATIC_PARAMS",
    "_PHASE6_DOMAIN_SQL_TEMPLATE",
    "_PHASE7_COHORT_META_TEMPLATE",
    "_PHASE7_COV_CTE_TEMPLATE",
    "_PHASE7_COV_PIVOT_SQL",
    "_PHASE7_EMPTY_COV_CTE",
    "_PHASE7_SCORE_SQL_TEMPLATE",
    "_cohort_sql_phase_5_measure_shard",
    "_cohort_sql_phase_6_domain_shard",
    "_cohort_sql_phase_7_score_shard",
    "_cohort_sql_shard_delete",
    "_loo_moment_expressions",
    "_loo_qpp_expressions",
    "_loo_qpp_single_quantile_sql",
    "_phase5_cost_obs_log_expr",
    "_phase5_format_params",
    "_phase5_mode_priority_values_sql",
    "_phase5_qpp_param_map",
    "_phase7_cohort_meta_ctes_sql",
    "_phase7_rx_cte_sql",
]
