# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Phase 6 domain aggregation shard SQL template and builder."""

from __future__ import annotations

from typing import Any

from process.provider_quality_parts.lifecycle import _npi_shard_filter_sql
from process.provider_quality_parts.scoring_math import (
    COST_ADMIN_EC_MEASURE_ID_V50,
    COST_ADMIN_EC_PRIOR_SCALE_V50,
    COST_ADMIN_GRP_MEASURE_ID_V50,
    COST_ADMIN_GRP_PRIOR_SCALE_V50,
    COST_BENE_MEASURE_ID_V41,
    COST_BENE_MEASURE_ID_V50,
    COST_BENE_PRIOR_SCALE_V41,
    COST_BENE_PRIOR_SCALE_V50,
    COST_INTRA_DOMAIN_CORR,
    COST_INTRA_DOMAIN_CORR_V50,
    COST_PER_DAY_WEIGHT,
    COST_PROC_OE_WEIGHT,
    COST_QPP_MEASURE_ID_V41,
    COST_QPP_MEASURE_ID_V50,
    COST_QPP_PRIOR_SCALE_V41,
    COST_QPP_PRIOR_SCALE_V50_ALONE,
    COST_QPP_PRIOR_SCALE_V50_WITH_ADMIN,
)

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
