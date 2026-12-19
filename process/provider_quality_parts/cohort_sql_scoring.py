# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Phase 5, 6, and 7 shard scoring SQL builders for provider-quality v3.0."""

from __future__ import annotations

from dataclasses import dataclass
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
from process.provider_quality_parts.scoring_math import (
    APPROP_DEADBAND_LOG,
    APPROP_DEFAULT_TAU_SQ,
    APPROP_LOG_CAP,
    APPROP_VAR_FLOOR,
    APPROP_VAR_NUM,
    CLIN_EC_480_MEASURE_ID_V50,
    CLIN_GRP_ADMIN_MEASURE_ID_V50,
    CONFIDENCE_COVERAGE_FLOOR,
    CONFIDENCE_COVERAGE_SCALE,
    CONFIDENCE_RELIABILITY_FLOOR,
    CONFIDENCE_RELIABILITY_SCALE,
    CONFIDENCE_SE_SLOPE,
    COST_ADMIN_EC_MEASURE_ID_V50,
    COST_ADMIN_EC_PRIOR_SCALE_V50,
    COST_ADMIN_GRP_MEASURE_ID_V50,
    COST_ADMIN_GRP_PRIOR_SCALE_V50,
    COST_BENE_DEFAULT_SD_V4,
    COST_BENE_DEFAULT_TAU_SQ,
    COST_BENE_LOG_CAP_V4,
    COST_BENE_LOG_MAX,
    COST_BENE_LOG_MIN,
    COST_BENE_MEASURE_ID_V41,
    COST_BENE_MEASURE_ID_V50,
    COST_BENE_MIN_BENES,
    COST_BENE_PRIOR_SCALE_V41,
    COST_BENE_PRIOR_SCALE_V50,
    COST_BENE_SD_CEIL,
    COST_BENE_SD_FLOOR,
    COST_BENE_TAU_SQ_V4,
    COST_BENE_VAR_FLOOR,
    COST_BENE_VAR_NUM,
    COST_INTRA_DOMAIN_CORR,
    COST_INTRA_DOMAIN_CORR_V41,
    COST_INTRA_DOMAIN_CORR_V50,
    COST_LEVEL_1_MAX,
    COST_LEVEL_2_MAX,
    COST_LEVEL_3_MAX,
    COST_LEVEL_4_MAX,
    COST_OE_LOG_MAX,
    COST_OE_LOG_MIN,
    COST_OE_TAU_SQ,
    COST_OE_VAR_FLOOR,
    COST_OE_VAR_NUM,
    COST_PER_DAY_WEIGHT,
    COST_PROC_OE_MIN_ALLOWED_SHARE,
    COST_PROC_OE_MIN_BENES,
    COST_PROC_OE_MIN_SERVICE_SHARE,
    COST_PROC_OE_WEIGHT,
    COST_QPP_MEASURE_ID_V41,
    COST_QPP_MEASURE_ID_V50,
    COST_QPP_PRIOR_SCALE_V41,
    COST_QPP_PRIOR_SCALE_V50_ALONE,
    COST_QPP_PRIOR_SCALE_V50_WITH_ADMIN,
    COST_SCALE_LOG_PER_SD,
    DEFAULT_COST_APPROP_CORR,
    HIGH_CONFIDENCE_BAND_MIN,
    HIGH_TIER_RR_MAX,
    LOGISTIC_K,
    LOO_TAU_SQ_MAX,
    LOO_TAU_SQ_MIN,
    LOW_TIER_RR_MIN,
    MAX_COST_APPROP_CORR,
    MEDIUM_CONFIDENCE_BAND_MIN,
    MIN_NATIONAL_PEER_N,
    MIN_TIER_CONFIDENCE,
    QPP_CONFLICT_SPREAD_THRESHOLD,
    QPP_IQR_TO_SD,
    QPP_LOG_CAP,
    QPP_LOW_VETO_ABS_MAX,
    QPP_LOW_VETO_MIN_TARGET,
    QPP_LOW_VETO_REL_RATIO,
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
    WEIGHT_APPROPRIATENESS,
    WEIGHT_COST,
    WEIGHT_EFFECTIVENESS,
    Z_75,
    Z_90,
)


def _cohort_sql_shard_delete(schema: str, table_name: str, *, use_npi_range: bool = False) -> str:
    """Return a standalone DELETE statement for one shard partition before INSERT."""
    shard_pred = _npi_shard_filter_sql("npi", use_npi_range=use_npi_range)
    return f"""
        DELETE FROM {schema}.{table_name}
        WHERE year = :year
          AND {shard_pred};
    """


@dataclass(frozen=True)
class _LooMomentSpec:
    """Column specification for winsorized leave-one-out moment SQL generation."""

    prefix: str
    peer_n_col: str
    log_sum_col: str
    log_sq_sum_col: str
    self_log_col: str
    p01_col: str | None
    p99_col: str | None
    default_tau_sq: float
    emit_sd_eff: bool = False
    sd_floor: float = COST_BENE_SD_FLOOR
    sd_ceil: float = COST_BENE_SD_CEIL
    default_sd: float = COST_BENE_DEFAULT_SD_V4


def _loo_moment_expressions(spec: _LooMomentSpec, is_member_expr: str) -> str:
    """Render exact winsorized LOO peer count, log-mean, bounded tau^2, and optional unclamped LOO SD SQL."""
    remove_cond = f"({is_member_expr} AND {spec.self_log_col} IS NOT NULL)"
    if spec.p01_col and spec.p99_col:
        contrib = (
            f"CASE WHEN {spec.p01_col} IS NOT NULL AND {spec.p99_col} IS NOT NULL AND {spec.p01_col} <= {spec.p99_col}"
            f" THEN LEAST({spec.p99_col}, GREATEST({spec.p01_col}, {spec.self_log_col}))"
            f" ELSE {spec.self_log_col} END"
        )
    else:
        contrib = spec.self_log_col

    loo_n = f"GREATEST(0, COALESCE({spec.peer_n_col}, 0) - CASE WHEN {remove_cond} THEN 1 ELSE 0 END)"
    loo_sum = f"({spec.log_sum_col} - CASE WHEN {remove_cond} THEN ({contrib}) ELSE 0.0 END)"
    loo_sq = f"({spec.log_sq_sum_col} - CASE WHEN {remove_cond} THEN POWER(({contrib}), 2) ELSE 0.0 END)"
    raw_var_expr = f"((({loo_sq}) - POWER(({loo_sum}), 2) / ({loo_n})::float8) / (({loo_n}) - 1)::float8)"
    sd_eff_sql = ""
    if spec.emit_sd_eff:
        sd_eff_sql = f""",
                CASE
                    WHEN ({loo_n}) > 1 AND {spec.log_sum_col} IS NOT NULL AND {spec.log_sq_sum_col} IS NOT NULL
                    THEN LEAST(
                        {spec.sd_ceil},
                        GREATEST({spec.sd_floor}, SQRT(GREATEST({raw_var_expr}, 0.0)))
                    )::float8
                    ELSE LEAST({spec.sd_ceil}, GREATEST({spec.sd_floor}, {spec.default_sd}))::float8
                END AS {spec.prefix}_loo_sd_eff"""
    return f"""
                ({loo_n})::int AS {spec.prefix}_loo_n,
                CASE
                    WHEN ({loo_n}) > 0 AND {spec.log_sum_col} IS NOT NULL
                    THEN (({loo_sum}) / ({loo_n})::float8)::float8
                    ELSE NULL
                END AS {spec.prefix}_loo_mean,
                CASE
                    WHEN ({loo_n}) > 1 AND {spec.log_sum_col} IS NOT NULL AND {spec.log_sq_sum_col} IS NOT NULL
                    THEN LEAST(
                        {LOO_TAU_SQ_MAX},
                        GREATEST(
                            {LOO_TAU_SQ_MIN},
                            {raw_var_expr}
                        )
                    )::float8
                    ELSE {spec.default_tau_sq}::float8
                END AS {spec.prefix}_loo_tau_sq{sd_eff_sql}
    """


def _loo_qpp_single_quantile_sql(
    *,
    peer_n_col: str,
    self_qpp_col: str,
    p_val: float,
    q0_col: str,
    q1_col: str,
    q2_col: str,
) -> str:
    h_expr = f"(({peer_n_col} - 2) * {p_val})"
    u0 = f"(CASE WHEN {self_qpp_col} <= {q0_col} THEN {q1_col} ELSE {q0_col} END)"
    u1 = (
        f"(CASE WHEN CEIL({h_expr}) = FLOOR({h_expr}) THEN {u0}"
        f" WHEN {self_qpp_col} <= {q1_col} THEN {q2_col} ELSE {q1_col} END)"
    )
    return f"({u0} + ({h_expr} - FLOOR({h_expr})) * ({u1} - {u0}))::float8"


def _loo_qpp_expressions(ctx: dict[str, Any], is_member_expr: str) -> str:
    remove_cond = f"({is_member_expr} AND u.qpp_quality_valid IS NOT NULL)"
    loo_n = f"GREATEST(0, COALESCE(t.peer_n_effectiveness, 0) - CASE WHEN {remove_cond} THEN 1 ELSE 0 END)"
    if ctx.get("peer_target_has_qpp_order_cols"):
        loo_q25 = _loo_qpp_single_quantile_sql(
            peer_n_col="t.peer_n_effectiveness",
            self_qpp_col="u.qpp_quality_valid",
            p_val=0.25,
            q0_col="t.qpp_q25_0",
            q1_col="t.qpp_q25_1",
            q2_col="t.qpp_q25_2",
        )
        loo_q50 = _loo_qpp_single_quantile_sql(
            peer_n_col="t.peer_n_effectiveness",
            self_qpp_col="u.qpp_quality_valid",
            p_val=0.50,
            q0_col="t.qpp_q50_0",
            q1_col="t.qpp_q50_1",
            q2_col="t.qpp_q50_2",
        )
        loo_q75 = _loo_qpp_single_quantile_sql(
            peer_n_col="t.peer_n_effectiveness",
            self_qpp_col="u.qpp_quality_valid",
            p_val=0.75,
            q0_col="t.qpp_q75_0",
            q1_col="t.qpp_q75_1",
            q2_col="t.qpp_q75_2",
        )
        median_expr = f"""
                CASE
                    WHEN ({loo_n}) <= 0 THEN NULL
                    WHEN ({remove_cond}) AND t.peer_n_effectiveness >= 3 AND t.qpp_q50_0 IS NOT NULL
                    THEN {loo_q50}
                    ELSE t.{ctx["peer_target_effect_col"]}::float8
                END AS qpp_loo_median
        """
        iqr_expr = f"""
                CASE
                    WHEN ({loo_n}) <= 0 THEN 0.0::float8
                    WHEN ({remove_cond}) AND t.peer_n_effectiveness >= 3
                     AND t.qpp_q25_0 IS NOT NULL AND t.qpp_q75_0 IS NOT NULL
                    THEN GREATEST(0.0, ({loo_q75}) - ({loo_q25}))::float8
                    ELSE GREATEST(0.0, COALESCE(t.target_effectiveness_iqr, 0.0))::float8
                END AS qpp_loo_iqr
        """
    else:
        median_expr = (
            f"CASE WHEN ({loo_n}) > 0 THEN t.{ctx['peer_target_effect_col']}::float8 ELSE NULL END AS qpp_loo_median"
        )
        iqr_expr = "GREATEST(0.0, COALESCE(t.target_effectiveness_iqr, 0.0))::float8 AS qpp_loo_iqr"
    return f"""
                ({loo_n})::int AS qpp_loo_n,
                {median_expr},
                {iqr_expr}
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


_PHASE6_DOMAIN_SQL_TEMPLATE = """
        INSERT INTO {schema}.{domain_table} ({domain_insert_cols_sql})
        WITH raw_valid AS (
            SELECT
                m.npi,
                m.year,
                m.benchmark_mode,
                m.domain,
                m.measure_id,
                m.log_risk_ratio::float8 AS log_rr,
                m.log_variance::float8 AS log_var,
                COALESCE(m.shrinkage_reliability, 0.0)::float8 AS reliability,
                COALESCE(m.evidence_n, 1)::float8 AS evidence_n,
                BOOL_OR(
                    m.measure_id IN ('{cost_admin_ec_measure_id_v50}', '{cost_admin_grp_measure_id_v50}')
                ) OVER (PARTITION BY m.npi, m.year, m.benchmark_mode) AS has_admin_cost
            FROM {schema}.{measure_table} m
            WHERE m.year = :year
              AND {shard_pred}
              AND m.domain IN ('cost', 'appropriateness', 'effectiveness')
              AND m.log_risk_ratio IS NOT NULL
              AND m.log_risk_ratio <> 'NaN'::float8
              AND m.log_variance IS NOT NULL
              AND m.log_variance <> 'NaN'::float8
              AND m.log_variance > 0.0
        ),
        valid_measures AS (
            SELECT
                npi,
                year,
                benchmark_mode,
                domain,
                log_rr,
                log_var,
                reliability,
                evidence_n,
                CASE
                    WHEN domain = 'cost' AND measure_id = '{cost_measure_id_v50}'
                        THEN ({cost_bene_prior_v50} / GREATEST(log_var, 1e-6))
                    WHEN domain = 'cost' AND measure_id = '{cost_admin_ec_measure_id_v50}'
                        THEN ({cost_admin_ec_prior_v50} / GREATEST(log_var, 1e-6))
                    WHEN domain = 'cost' AND measure_id = '{cost_admin_grp_measure_id_v50}'
                        THEN ({cost_admin_grp_prior_v50} / GREATEST(log_var, 1e-6))
                    WHEN domain = 'cost' AND measure_id = '{cost_qpp_measure_id_v50}'
                        THEN (
                            (CASE WHEN has_admin_cost THEN {cost_qpp_prior_v50_admin} ELSE {cost_qpp_prior_v50_alone} END)
                            / GREATEST(log_var, 1e-6)
                        )
                    WHEN domain = 'cost' AND measure_id = '{cost_measure_id_v41}'
                        THEN ({cost_bene_prior_v41} / GREATEST(log_var, 1e-6))
                    WHEN domain = 'cost' AND measure_id = '{cost_qpp_measure_id_v41}'
                        THEN ({cost_qpp_prior_v41} / GREATEST(log_var, 1e-6))
                    WHEN domain = 'cost' AND measure_id = 'cost_proc_oe_v3' THEN {cost_proc_oe_weight}
                    WHEN domain = 'cost' THEN {cost_per_day_weight}
                    WHEN domain = 'effectiveness' THEN (1.0 / GREATEST(log_var, 1e-6))
                    ELSE 0.5
                END::float8 AS raw_weight,
                (
                    measure_id IN (
                        '{cost_measure_id_v50}',
                        '{cost_admin_ec_measure_id_v50}',
                        '{cost_admin_grp_measure_id_v50}',
                        '{cost_qpp_measure_id_v50}',
                        '{cost_measure_id_v41}',
                        '{cost_qpp_measure_id_v41}'
                    )
                )::boolean AS is_modern_cost
            FROM raw_valid
        ),
        domain_agg AS (
            SELECT
                npi,
                year,
                benchmark_mode,
                domain,
                COUNT(*)::int AS measure_count,
                CASE
                    WHEN COUNT(*) = 1 THEN MAX(log_rr)
                    WHEN SUM(raw_weight) > 0.0 THEN (SUM(raw_weight * log_rr) / SUM(raw_weight))
                    ELSE AVG(log_rr)
                END::float8 AS log_risk_ratio,
                CASE
                    WHEN COUNT(*) = 1 THEN MAX(log_var)
                    WHEN SUM(raw_weight) > 0.0 THEN GREATEST(
                        (
                            (
                                1.0 - CASE
                                    WHEN domain = 'cost' AND BOOL_AND(is_modern_cost) THEN {cost_intra_domain_corr_v50}
                                    WHEN domain = 'cost' THEN {cost_intra_domain_corr}
                                    ELSE 0.0
                                END
                            ) * (SUM(POWER(raw_weight, 2) * log_var) / POWER(SUM(raw_weight), 2))
                        ) + (
                            (
                                CASE
                                    WHEN domain = 'cost' AND BOOL_AND(is_modern_cost) THEN {cost_intra_domain_corr_v50}
                                    WHEN domain = 'cost' THEN {cost_intra_domain_corr}
                                    ELSE 0.0
                                END
                            ) * POWER(SUM(raw_weight * SQRT(log_var)) / SUM(raw_weight), 2)
                        ),
                        1e-9
                    )
                    ELSE AVG(log_var)
                END::float8 AS log_variance,
                CASE
                    WHEN COUNT(*) = 1 THEN MAX(reliability)
                    WHEN SUM(raw_weight) > 0.0 THEN (SUM(raw_weight * reliability) / SUM(raw_weight))
                    ELSE AVG(reliability)
                END::float8 AS shrinkage_reliability,
                MAX(evidence_n)::float8 AS evidence_n
            FROM valid_measures
            GROUP BY npi, year, benchmark_mode, domain
        )
        SELECT
            {domain_select_cols_sql}
        FROM domain_agg d;
    """


def _cohort_sql_phase_6_domain_shard(ctx: dict[str, Any]) -> str:
    """Aggregate v5.0 domains with exact N-measure correlated intra-cost variance and zero group clinical leak."""
    use_range = bool(ctx.get("use_npi_range_shard"))
    return _PHASE6_DOMAIN_SQL_TEMPLATE.format(
        schema=ctx["schema"],
        measure_table=ctx["measure_table"],
        domain_table=ctx["domain_table"],
        domain_insert_cols_sql=ctx["domain_insert_cols_sql"],
        domain_select_cols_sql=ctx["domain_select_cols_sql"],
        shard_pred=_npi_shard_filter_sql("m.npi", use_npi_range=use_range),
        cost_proc_oe_weight=COST_PROC_OE_WEIGHT,
        cost_per_day_weight=COST_PER_DAY_WEIGHT,
        cost_intra_domain_corr=COST_INTRA_DOMAIN_CORR,
        cost_measure_id_v41=COST_BENE_MEASURE_ID_V41,
        cost_qpp_measure_id_v41=COST_QPP_MEASURE_ID_V41,
        cost_bene_prior_v41=COST_BENE_PRIOR_SCALE_V41,
        cost_qpp_prior_v41=COST_QPP_PRIOR_SCALE_V41,
        cost_measure_id_v50=COST_BENE_MEASURE_ID_V50,
        cost_admin_ec_measure_id_v50=COST_ADMIN_EC_MEASURE_ID_V50,
        cost_admin_grp_measure_id_v50=COST_ADMIN_GRP_MEASURE_ID_V50,
        cost_qpp_measure_id_v50=COST_QPP_MEASURE_ID_V50,
        cost_bene_prior_v50=COST_BENE_PRIOR_SCALE_V50,
        cost_admin_ec_prior_v50=COST_ADMIN_EC_PRIOR_SCALE_V50,
        cost_admin_grp_prior_v50=COST_ADMIN_GRP_PRIOR_SCALE_V50,
        cost_qpp_prior_v50_admin=COST_QPP_PRIOR_SCALE_V50_WITH_ADMIN,
        cost_qpp_prior_v50_alone=COST_QPP_PRIOR_SCALE_V50_ALONE,
        cost_intra_domain_corr_v50=COST_INTRA_DOMAIN_CORR_V50,
    )


def _phase7_rx_cte_sql(ctx: dict[str, Any], use_range: bool) -> str:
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
