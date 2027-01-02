# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Leave-one-out moment and QPP quantile SQL builders for Phase 5 scoring."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from process.provider_quality_parts.scoring_math import (
    COST_BENE_DEFAULT_SD_V4,
    COST_BENE_SD_CEIL,
    COST_BENE_SD_FLOOR,
    LOO_TAU_SQ_MAX,
    LOO_TAU_SQ_MIN,
)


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
    """Render linear interpolation SQL for one leave-one-out QPP order-statistic quantile."""
    h_expr = f"(({peer_n_col} - 2) * {p_val})"
    u0 = f"(CASE WHEN {self_qpp_col} <= {q0_col} THEN {q1_col} ELSE {q0_col} END)"
    u1 = (
        f"(CASE WHEN CEIL({h_expr}) = FLOOR({h_expr}) THEN {u0}"
        f" WHEN {self_qpp_col} <= {q1_col} THEN {q2_col} ELSE {q1_col} END)"
    )
    return f"({u0} + ({h_expr} - FLOOR({h_expr})) * ({u1} - {u0}))::float8"


def _loo_qpp_expressions(ctx: dict[str, Any], is_member_expr: str) -> str:
    """Render leave-one-out QPP quality count, median, and IQR SQL expressions."""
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
