# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for provider-quality v4.1 calibration (2-year pooling, carve-out, QPP org-dedup & cost_score)."""

from __future__ import annotations

from typing import Any

from db.models import NPIData, PricingProvider, PricingProviderProcedureLocation
from db.models.provider_profile import CMSDoctorGroupSite
from process.provider_quality_parts.config import PROVIDER_QUALITY_YEAR_WINDOW
from process.provider_quality_parts.scoring_math import (
    COST_BENE_MIN_BENES,
    COST_BENE_VAR_FLOOR,
    COST_BENE_VAR_NUM,
    COST_POOL_CARRYFORWARD_MAX_BENES,
    COST_POOL_PANEL_OVERLAP_WEIGHT,
    COST_POOL_PRIOR_WEIGHT,
    FACILITY_NET_EXP_MAX_V41,
    FACILITY_NET_EXP_MIN_V41,
    FACILITY_OLS_COST_SLOPE_MAX_V4,
    FACILITY_OLS_COST_SLOPE_MIN_V4,
    FACILITY_OLS_MIN_N,
    FACILITY_OLS_MIN_VAR,
    FACILITY_SITE_LOG_SURCHARGE_V41,
    FACILITY_SITE_MAX_MEAN_SHARE,
    FACILITY_SITE_MIN_MEAN_SHARE,
    HCC_COST_BETA_V41,
    HCC_RISK_MAX,
    HCC_RISK_MIN,
    INPT_EM_MIN_SERVICES,
    INPT_EM_TAPER_END,
    INPT_EM_TAPER_START,
    PREV_CARVEOUT_FLOOR_SHARE,
    QPP_APM_ZERO_FINAL_FLOOR,
    QPP_CONFLICT_SPREAD_THRESHOLD,
    QPP_INDIVIDUAL_ZERO_FINAL_CEIL,
    QPP_ORG_SIZE_VAR_PIVOT,
    QPP_VAR_CONFLICT_ADD,
    QPP_VAR_GROUP,
    QPP_VAR_INDIVIDUAL,
)
from process.provider_quality_parts.sql_helpers import _provider_class_case_sql, _state_code_sql

_PREV_TCM_CODES_SQL = (
    "'G0402','G0438','G0439','99495','99496','99490','99491','99487','99489',"
    "'G0101','Q0091','G0442','G0443','G0444','G0445','G0446','G0447'"
)


def _valid_qpp_quality_sql_v41(
    quality_expr: str,
    attribution_expr: str,
    final_expr: str,
    cost_expr: str,
) -> str:
    """Return SQL predicate for valid v4.1 QPP quality_score excluding administrative non-submission zeros."""
    fin_finite = (
        f"({final_expr} IS NOT NULL AND {final_expr} <> 'NaN'::float8"
        f" AND {final_expr} > '-Infinity'::float8 AND {final_expr} < 'Infinity'::float8)"
    )
    cost_finite = (
        f"({cost_expr} IS NOT NULL AND {cost_expr} <> 'NaN'::float8"
        f" AND {cost_expr} > '-Infinity'::float8 AND {cost_expr} < 'Infinity'::float8)"
    )
    return (
        f"({quality_expr} IS NOT NULL"
        f" AND {quality_expr} <> 'NaN'::float8"
        f" AND {quality_expr} >= 0.0 AND {quality_expr} <= 100.0"
        f" AND NOT ({quality_expr} = 0.0"
        f" AND LOWER(COALESCE({attribution_expr}, '')) LIKE '%apm%'"
        f" AND {fin_finite} AND {final_expr} >= {QPP_APM_ZERO_FINAL_FLOOR})"
        f" AND NOT ({quality_expr} = 0.0"
        f" AND {fin_finite} AND {final_expr} = 0.0)"
        f" AND NOT ({quality_expr} = 0.0"
        f" AND LOWER(BTRIM(COALESCE({attribution_expr}, ''))) = 'individual'"
        f" AND {cost_finite} AND {cost_expr} > 0.0"
        f" AND {fin_finite} AND {final_expr} < {QPP_INDIVIDUAL_ZERO_FINAL_CEIL}))"
    )


def _valid_qpp_cost_sql_v41(cost_expr: str) -> str:
    """Return SQL predicate for valid positive v4.1 CMS MIPS cost_score in (0, 100]."""
    return f"({cost_expr} IS NOT NULL AND {cost_expr} <> 'NaN'::float8 AND {cost_expr} > 0.0 AND {cost_expr} <= 100.0)"


def _qpp_org_unit_expr(
    npi_expr: str,
    attr_expr: str,
    org_pac_expr: str,
    org_cnt_expr: str | None = None,
    row_cnt_expr: str | None = None,
    aco_id_expr: str | None = None,
) -> str:
    """Return canonical ACO/org-dedup unit key (1 per individual/multi-org NPI, 1 per ACO or org for groups)."""
    single_org_cond = ""
    if org_cnt_expr and row_cnt_expr:
        single_org_cond = (
            f" AND (COALESCE({org_cnt_expr}, 0) = 1"
            f" OR (COALESCE({org_cnt_expr}, 0) = 0 AND COALESCE({row_cnt_expr}, 1) <= 1))"
        )
    elif org_cnt_expr:
        single_org_cond = f" AND COALESCE({org_cnt_expr}, 1) <= 1"
    aco_branch = (
        f"WHEN LOWER(BTRIM(COALESCE({attr_expr}, ''))) LIKE '%apm%'"
        f"{single_org_cond}"
        f" AND NULLIF(BTRIM(COALESCE({aco_id_expr}, '')), '') IS NOT NULL"
        f" THEN 'aco:' || BTRIM({aco_id_expr}) "
        if aco_id_expr
        else ""
    )
    return (
        f"(CASE {aco_branch}"
        f"WHEN LOWER(BTRIM(COALESCE({attr_expr}, ''))) <> 'individual'"
        f"{single_org_cond}"
        f" AND NULLIF(BTRIM(COALESCE({org_pac_expr}, '')), '') IS NOT NULL"
        f" THEN 'org:' || BTRIM({org_pac_expr})"
        f" ELSE 'npi:' || ({npi_expr})::varchar END)::varchar"
    )


def _qpp_sampling_var_sql_v41(
    attr_expr: str,
    org_cnt_expr: str,
    *,
    org_var_scale: float,
    spread_expr: str | None = None,
) -> str:
    """Return SQL expression matching scoring_math.qpp_sampling_var_v41."""
    base = (
        f"CASE WHEN LOWER(BTRIM(COALESCE({attr_expr}, ''))) = 'individual'"
        f" THEN {QPP_VAR_INDIVIDUAL}"
        f" ELSE ({QPP_VAR_GROUP} + {org_var_scale}"
        f" * LN(1.0 + GREATEST(COALESCE({org_cnt_expr}, 1)::float8, 1.0) / {QPP_ORG_SIZE_VAR_PIVOT}))"
        " END"
    )
    if spread_expr is None:
        return f"({base})::float8"
    return (
        f"({base} + CASE WHEN {spread_expr} IS NOT NULL AND {spread_expr} <> 'NaN'::float8"
        f" AND {spread_expr} < 'Infinity'::float8 AND {spread_expr} > {QPP_CONFLICT_SPREAD_THRESHOLD}"
        f" THEN {QPP_VAR_CONFLICT_ADD} ELSE 0.0 END)::float8"
    )


def _pool_years_list(ctx: dict[str, Any]) -> tuple[int, ...]:
    raw_years = ctx.get("reporting_years") or PROVIDER_QUALITY_YEAR_WINDOW
    base_years = {int(yr) for yr in raw_years}
    expanded = base_years | {yr - 1 for yr in base_years if yr > 2013}
    return tuple(sorted(expanded))


def _pool_years_filter_sql(ctx: dict[str, Any], column_expr: str) -> str:
    years_csv = ", ".join(str(yr) for yr in _pool_years_list(ctx))
    return f"{column_expr} IN ({years_csv})"


def _prior_year_universe_union_sql(ctx: dict[str, Any]) -> str:
    """Return UNION SQL carrying prior-year active Medicare clinicians into target reporting years."""
    raw_years = sorted({int(yr) for yr in (ctx.get("reporting_years") or PROVIDER_QUALITY_YEAR_WINDOW)})
    prior_csv = ", ".join(str(yr - 1) for yr in raw_years if yr > 2013)
    if not prior_csv:
        return ""
    bene_col = (
        "COALESCE(p.med_tot_benes, p.total_beneficiaries, 0.0)"
        if ctx.get("pricing_provider_has_med_cols")
        else "COALESCE(p.total_beneficiaries, 0.0)"
    )
    deact_guard = (
        "nd.npi_deactivation_date IS NOT NULL "
        "AND (nd.npi_reactivation_date IS NULL OR nd.npi_reactivation_date < nd.npi_deactivation_date)"
        if ctx.get("npi_table_has_reactivation_date")
        else "nd.npi_deactivation_date IS NOT NULL"
    )
    deact_pred = (
        f"\n          AND NOT EXISTS ("
        f"SELECT 1 FROM {ctx['schema']}.{NPIData.__tablename__} nd "
        f"WHERE nd.npi = p.npi AND {deact_guard})"
        if ctx.get("npi_table_has_deactivation_date")
        else ""
    )
    return (
        f"\n        UNION\n"
        f"        SELECT DISTINCT p.npi::bigint AS npi, (p.year + 1)::int AS year\n"
        f"        FROM {ctx['schema']}.{PricingProvider.__tablename__} p\n"
        f"        WHERE p.year IN ({prior_csv})\n"
        f"          AND p.npi IS NOT NULL\n"
        f"          AND {bene_col} >= {COST_BENE_MIN_BENES}"
        f"{deact_pred}"
    )


def _code_expr_for_loc(ctx: dict[str, Any]) -> str:
    if ctx.get("procedure_location_has_reported_code"):
        return "UPPER(BTRIM(COALESCE(NULLIF(BTRIM(COALESCE(l.reported_code, '')), ''), l.procedure_code::text, '')))"
    return "UPPER(BTRIM(COALESCE(l.procedure_code::text, '')))"


_EMPTY_V41_LOC_CTE = """
        v41_loc_summary AS (
            SELECT
                NULL::bigint AS npi, NULL::int AS year,
                0::int AS drug_line_count,
                0::int AS non_drug_line_count,
                0.0::float8 AS prev_tcm_std_amt,
                0.0::float8 AS prev_tcm_allow_amt,
                0.0::float8 AS inpt_acute_em_srvcs,
                0.0::float8 AS tot_em_srvcs,
                NULL::float8 AS loc_fac_share
            WHERE FALSE
        ),
        """

_V41_LOC_SUMMARY_TEMPLATE = """
        v41_loc_summary AS (
            SELECT
                l.npi,
                l.year,
                COUNT(*) FILTER (WHERE NOT ({drug_cond}))::int AS drug_line_count,
                COUNT(*) FILTER (WHERE ({drug_cond}))::int AS non_drug_line_count,
                COALESCE(SUM(({amount_expr})) FILTER (WHERE {valid_non_drug} AND {prev_pred}), 0.0)::float8 AS prev_tcm_std_amt,
                COALESCE(SUM(l.total_allowed_amount::float8) FILTER (WHERE {valid_non_drug} AND {prev_pred} AND l.total_allowed_amount IS NOT NULL AND l.total_allowed_amount::float8 <> 'NaN'::float8 AND l.total_allowed_amount::float8 > 0.0 AND l.total_allowed_amount::float8 < 'Infinity'::float8), 0.0)::float8 AS prev_tcm_allow_amt,
                COALESCE(SUM(l.total_services::float8) FILTER (WHERE {valid_non_drug} AND {inpt_em_pred}), 0.0)::float8 AS inpt_acute_em_srvcs,
                COALESCE(SUM(l.total_services::float8) FILTER (WHERE {valid_non_drug} AND {tot_em_pred}), 0.0)::float8 AS tot_em_srvcs,
                CASE
                    WHEN COALESCE(SUM(l.total_services::float8) FILTER (WHERE {valid_non_drug}), 0.0) > 0.0
                    THEN LEAST(
                        1.0,
                        GREATEST(
                            0.0,
                            COALESCE(
                                SUM(l.total_services::float8)
                                    FILTER (WHERE {valid_non_drug} AND UPPER(BTRIM(COALESCE(l.place_of_service, ''))) = 'F'),
                                0.0
                            ) / SUM(l.total_services::float8) FILTER (WHERE {valid_non_drug})
                        )
                    )::float8
                    ELSE NULL
                END AS loc_fac_share
            FROM {schema}.{table_name} l
            {proc_code_join}
            WHERE {pool_years_filter}
            GROUP BY l.npi, l.year
        ),
        """


def _v41_loc_cte_sql(
    ctx: dict[str, Any],
    drug_cond: str,
    amount_expr: str,
    proc_code_join: str,
) -> str:
    """Single-pass location CTE for drug/non-drug counts, preventive/TCM carve-out, inpatient E&M, and facility share."""
    if not (ctx.get("procedure_location_exists") and ctx.get("procedure_location_has_metrics")):
        return _EMPTY_V41_LOC_CTE
    code_expr = _code_expr_for_loc(ctx)
    inpt_em_pred = (
        f"(({code_expr} BETWEEN '99221' AND '99239')"
        f" OR ({code_expr} BETWEEN '99281' AND '99285')"
        f" OR ({code_expr} IN ('99291', '99292'))"
        f" OR ({code_expr} BETWEEN '99304' AND '99310'))"
    )
    tot_em_pred = f"(({code_expr} BETWEEN '99202' AND '99215') OR {inpt_em_pred})"
    prev_pred = f"(({code_expr} IN ({_PREV_TCM_CODES_SQL})) OR ({code_expr} BETWEEN '99381' AND '99397'))"
    valid_non_drug = (
        f"(({drug_cond})"
        " AND l.total_services IS NOT NULL AND l.total_services <> 'NaN'::float8"
        " AND l.total_services > 0.0 AND l.total_services < 'Infinity'::float8"
        f" AND ({amount_expr}) IS NOT NULL AND ({amount_expr}) <> 'NaN'::float8"
        f" AND ({amount_expr}) > 0.0 AND ({amount_expr}) < 'Infinity'::float8)"
    )
    return _V41_LOC_SUMMARY_TEMPLATE.format(
        schema=ctx["schema"],
        table_name=PricingProviderProcedureLocation.__tablename__,
        proc_code_join=proc_code_join,
        pool_years_filter=_pool_years_filter_sql(ctx, "l.year"),
        drug_cond=drug_cond,
        valid_non_drug=valid_non_drug,
        amount_expr=amount_expr,
        prev_pred=prev_pred,
        inpt_em_pred=inpt_em_pred,
        tot_em_pred=tot_em_pred,
    )


def _v41_legacy_guard_sql(ctx: dict[str, Any]) -> str:
    """Gate v4.1 legacy total_allowed/total_beneficiaries fallback identically to Phase 1 drug/suppression guards."""
    not_drug_only = (
        "NOT (COALESCE(vl.drug_line_count, 0) > 0 AND COALESCE(vl.non_drug_line_count, 0) = 0)"
        " AND NOT (COALESCE(pc.pp_drug_count, 0) > 0 AND COALESCE(pc.pp_non_drug_count, 0) = 0)"
    )
    if not ctx.get("pricing_provider_has_med_cols"):
        return f"({not_drug_only})"
    checks = [
        not_drug_only,
        "p.med_tot_benes IS NULL",
        "p.med_tot_srvcs IS NULL",
        "p.med_tot_allowed_amount IS NULL",
        "p.bene_avg_risk_score IS NULL",
    ]
    if ctx.get("pricing_provider_has_std_col"):
        checks.append("p.med_tot_standardized_amount IS NULL")
    if ctx.get("pricing_provider_has_drug_col"):
        checks.append("p.drug_tot_allowed_amount IS NULL")
    if ctx.get("pricing_provider_has_age_col"):
        checks.append("p.bene_avg_age IS NULL")
    if ctx.get("pricing_provider_has_dual_col"):
        checks.append("p.bene_dual_count IS NULL")
    if ctx.get("pricing_provider_has_age_lt65_col"):
        checks.append("p.bene_age_lt65_count IS NULL")
    return "(" + " AND ".join(checks) + ")"


def _v41_yearly_med_exprs(ctx: dict[str, Any]) -> tuple[str, str, str]:
    """Return (med_allowed_expr, eff_benes_expr, hcc_expr) for multi-year v4.1 Part B pooling."""
    has_med = bool(ctx.get("pricing_provider_has_med_cols"))
    has_std = bool(ctx.get("pricing_provider_has_std_col"))
    has_drug = bool(ctx.get("pricing_provider_has_drug_col"))
    legacy_cond = _v41_legacy_guard_sql(ctx)
    if has_med:
        std_part = (
            "WHEN p.med_tot_standardized_amount IS NOT NULL AND p.med_tot_standardized_amount::float8 <> 'NaN'::float8"
            " AND p.med_tot_standardized_amount::float8 < 'Infinity'::float8"
            " THEN NULLIF(GREATEST(p.med_tot_standardized_amount::float8, 0.0), 0.0) "
            if has_std
            else ""
        )
        drug_part = (
            "WHEN p.drug_tot_allowed_amount IS NOT NULL AND p.total_allowed_amount IS NOT NULL"
            " AND p.drug_tot_allowed_amount::float8 <> 'NaN'::float8 AND p.total_allowed_amount::float8 <> 'NaN'::float8"
            " AND p.drug_tot_allowed_amount::float8 < 'Infinity'::float8 AND p.total_allowed_amount::float8 < 'Infinity'::float8"
            " THEN NULLIF(GREATEST(p.total_allowed_amount::float8 - p.drug_tot_allowed_amount::float8, 0.0), 0.0) "
            if has_drug
            else ""
        )
        med_allowed = (
            f"CASE {std_part}"
            "WHEN p.med_tot_allowed_amount IS NOT NULL AND p.med_tot_allowed_amount::float8 <> 'NaN'::float8"
            " AND p.med_tot_allowed_amount::float8 < 'Infinity'::float8"
            " THEN NULLIF(GREATEST(p.med_tot_allowed_amount::float8, 0.0), 0.0) "
            f"{drug_part}"
            f"WHEN {legacy_cond} AND p.total_allowed_amount IS NOT NULL AND p.total_allowed_amount::float8 <> 'NaN'::float8"
            " AND p.total_allowed_amount::float8 < 'Infinity'::float8"
            " THEN NULLIF(GREATEST(p.total_allowed_amount::float8, 0.0), 0.0) "
            "ELSE NULL END::float8"
        )
        eff_benes = (
            "CASE WHEN p.med_tot_benes IS NOT NULL AND p.med_tot_benes <> 'NaN'::float8"
            " AND p.med_tot_benes::float8 < 'Infinity'::float8"
            " THEN NULLIF(GREATEST(p.med_tot_benes::float8, 0.0), 0.0) "
            f"WHEN {legacy_cond} AND p.total_beneficiaries IS NOT NULL AND p.total_beneficiaries <> 'NaN'::float8"
            " AND p.total_beneficiaries::float8 < 'Infinity'::float8"
            " THEN NULLIF(GREATEST(p.total_beneficiaries::float8, 0.0), 0.0) "
            "ELSE NULL END::float8"
        )
        hcc_expr = (
            f"CASE WHEN p.bene_avg_risk_score IS NOT NULL AND p.bene_avg_risk_score <> 'NaN'::float8"
            f" AND p.bene_avg_risk_score > 0.0 AND p.bene_avg_risk_score < 'Infinity'::float8"
            f" THEN LEAST({HCC_RISK_MAX}, GREATEST({HCC_RISK_MIN}, p.bene_avg_risk_score::float8)) ELSE NULL END"
        )
        return med_allowed, eff_benes, hcc_expr
    med_allowed = (
        f"CASE WHEN {legacy_cond} AND p.total_allowed_amount IS NOT NULL AND p.total_allowed_amount::float8 <> 'NaN'::float8"
        " AND p.total_allowed_amount::float8 < 'Infinity'::float8"
        " THEN NULLIF(GREATEST(p.total_allowed_amount::float8, 0.0), 0.0) ELSE NULL END::float8"
    )
    eff_benes = (
        f"CASE WHEN {legacy_cond} AND p.total_beneficiaries IS NOT NULL AND p.total_beneficiaries <> 'NaN'::float8"
        " AND p.total_beneficiaries::float8 < 'Infinity'::float8"
        " THEN NULLIF(GREATEST(p.total_beneficiaries::float8, 0.0), 0.0) ELSE NULL END::float8"
    )
    return med_allowed, eff_benes, "NULL::float8"


_V41_COST_POOL_TEMPLATE = """
        v41_yearly_provider AS (
            SELECT
                p.npi::bigint AS npi,
                p.year::int AS year,
                COALESCE(
                    NULLIF(LOWER(BTRIM(COALESCE(p.provider_type, ''))), ''),
                    NULLIF(LOWER(BTRIM(COALESCE(u.classification, ''))), ''),
                    'unknown'
                )::varchar AS specialty,
                ({provider_class_expr})::varchar AS provider_class,
                ({p_state_expr})::varchar AS prov_state,
                ({p_zip_expr})::varchar AS prov_zip5,
                ({eff_benes_expr})::float8 AS eff_bene,
                ({med_allowed_expr})::float8 AS med_allowed_total,
                ({hcc_expr})::float8 AS hcc_val,
                CASE
                    WHEN ({uses_std_expr}) THEN COALESCE(vl.prev_tcm_std_amt, 0.0)
                    ELSE COALESCE(vl.prev_tcm_allow_amt, 0.0)
                END::float8 AS prev_tcm_std_amt,
                COALESCE(vl.inpt_acute_em_srvcs, 0.0)::float8 AS inpt_acute_em_srvcs,
                COALESCE(vl.tot_em_srvcs, 0.0)::float8 AS tot_em_srvcs,
                vl.loc_fac_share::float8 AS fac_share
            FROM {schema}.{provider_table} p
            JOIN pg_temp.pq_p1_active_npis an ON an.npi = p.npi
            LEFT JOIN pg_temp.pq_p1_npi_base nb ON nb.npi = p.npi
            LEFT JOIN taxonomy_ranked t ON t.npi = p.npi
            LEFT JOIN nucc_dedup u ON u.code_upper = t.taxonomy_code
            LEFT JOIN pg_temp.pq_p1_enrichment pe ON pe.npi = p.npi
            LEFT JOIN procedure_counts pc ON pc.npi = p.npi AND pc.year = p.year
            LEFT JOIN v41_loc_summary vl ON vl.npi = p.npi AND vl.year = p.year
            WHERE {pool_years_filter}
        ),
        v41_yearly_hcc_med AS (
            SELECT
                year, provider_class, specialty,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY hcc_val) AS median_hcc
            FROM v41_yearly_provider
            WHERE hcc_val IS NOT NULL
            GROUP BY year, provider_class, specialty
        ),
        v41_yearly_raw AS (
            SELECT
                yp.npi,
                yp.year,
                yp.provider_class,
                yp.specialty,
                yp.prov_state,
                yp.prov_zip5,
                yp.eff_bene,
                yp.fac_share,
                CASE
                    WHEN yp.tot_em_srvcs >= {inpt_min_srvcs}
                    THEN LEAST(
                        1.0,
                        GREATEST(
                            0.0,
                            ({inpt_taper_end} - (yp.inpt_acute_em_srvcs / yp.tot_em_srvcs)) / {inpt_taper_span}
                        )
                    )::float8
                    ELSE 1.0::float8
                END AS site_gamma_taper,
                CASE
                    WHEN yp.med_allowed_total > 0.0 AND yp.eff_bene > 0.0
                    THEN (
                        (
                            CASE
                                WHEN yp.provider_class = 'clinician' AND yp.prev_tcm_std_amt > 0.0
                                THEN GREATEST(
                                    yp.med_allowed_total - yp.prev_tcm_std_amt,
                                    {prev_floor} * yp.med_allowed_total
                                )
                                ELSE yp.med_allowed_total
                            END / yp.eff_bene
                        ) / POWER(
                            LEAST({hcc_max}, GREATEST({hcc_min}, COALESCE(yp.hcc_val, hm.median_hcc, 1.0))),
                            {hcc_beta_v41}
                        )
                    )::float8
                    ELSE NULL
                END AS raw_cost_per_bene
            FROM v41_yearly_provider yp
            LEFT JOIN v41_yearly_hcc_med hm
              ON hm.year = yp.year
             AND hm.provider_class = yp.provider_class
             AND hm.specialty = yp.specialty
        ),
        v41_yearly_ols AS (
            SELECT
                year, provider_class, specialty,
                AVG(fac_share) FILTER (WHERE {ols_valid}) AS mean_fac,
                CASE
                    WHEN COUNT(*) FILTER (WHERE {ols_valid}) >= {ols_min_n}
                     AND COALESCE(VAR_POP(fac_share) FILTER (WHERE {ols_valid}), 0.0) >= {ols_min_var}
                    THEN LEAST(
                        {ols_slope_max},
                        GREATEST(
                            {ols_slope_min},
                            (COVAR_POP(LN(raw_cost_per_bene), fac_share) FILTER (WHERE {ols_valid}))
                            / (VAR_POP(fac_share) FILTER (WHERE {ols_valid}))
                        )
                    )
                    ELSE 0.0
                END::float8 AS beta_fac,
                CASE
                    WHEN provider_class = 'clinician'
                     AND COUNT(*) FILTER (WHERE {ols_valid}) >= {ols_min_n}
                     AND COALESCE(VAR_POP(fac_share) FILTER (WHERE {ols_valid}), 0.0) >= {ols_min_var}
                     AND AVG(fac_share) FILTER (WHERE {ols_valid}) BETWEEN {site_min_mean} AND {site_max_mean}
                    THEN {site_gamma_v41}::float8
                    ELSE 0.0::float8
                END AS gamma_site
            FROM v41_yearly_raw
            GROUP BY year, provider_class, specialty
        ),
        v41_yearly_adj AS (
            SELECT
                yr.npi,
                yr.year,
                yr.provider_class,
                yr.specialty,
                yr.prov_state,
                yr.prov_zip5,
                yr.eff_bene,
                CASE
                    WHEN yr.raw_cost_per_bene IS NULL OR yr.raw_cost_per_bene <= 0.0 THEN NULL
                    WHEN yr.fac_share IS NOT NULL AND yr.fac_share BETWEEN 0.0 AND 1.0
                     AND yo.mean_fac IS NOT NULL AND yo.beta_fac IS NOT NULL
                    THEN (
                        yr.raw_cost_per_bene * EXP(
                            LEAST(
                                {net_exp_max},
                                GREATEST(
                                    {net_exp_min},
                                    (-yo.beta_fac + (COALESCE(yo.gamma_site, 0.0) * yr.site_gamma_taper))
                                    * (yr.fac_share - yo.mean_fac)
                                )
                            )
                        )
                    )::float8
                    ELSE yr.raw_cost_per_bene
                END AS cost_adj
            FROM v41_yearly_raw yr
            LEFT JOIN v41_yearly_ols yo
              ON yo.year = yr.year
             AND yo.provider_class = yr.provider_class
             AND yo.specialty = yr.specialty
        ),
        v41_spec_year_bounds AS (
            SELECT
                year, provider_class, specialty,
                COUNT(*)::int AS spec_n,
                PERCENTILE_CONT(ARRAY[0.01, 0.99]::float8[]) WITHIN GROUP (ORDER BY LN(cost_adj)) AS bounds
            FROM v41_yearly_adj
            WHERE cost_adj IS NOT NULL AND cost_adj <> 'NaN'::float8 AND cost_adj > 0.0
              AND cost_adj < 'Infinity'::float8 AND eff_bene >= {min_benes}
            GROUP BY year, provider_class, specialty
        ),
        v41_spec_year_moments AS (
            SELECT
                a.year, a.provider_class, a.specialty,
                b.spec_n,
                AVG(LEAST(b.bounds[2], GREATEST(b.bounds[1], LN(a.cost_adj))))::float8 AS spec_mean,
                GREATEST(
                    0.25,
                    COALESCE(STDDEV_SAMP(LEAST(b.bounds[2], GREATEST(b.bounds[1], LN(a.cost_adj)))), 0.25)
                )::float8 AS spec_sd
            FROM v41_yearly_adj a
            JOIN v41_spec_year_bounds b
              ON b.year = a.year
             AND b.provider_class = a.provider_class
             AND b.specialty = a.specialty
            WHERE a.cost_adj IS NOT NULL AND a.cost_adj <> 'NaN'::float8 AND a.cost_adj > 0.0
              AND a.cost_adj < 'Infinity'::float8 AND a.eff_bene >= {min_benes}
            GROUP BY a.year, a.provider_class, a.specialty, b.spec_n
        ),
        v41_cost_pooled_prep AS (
            SELECT
                pu.npi,
                pu.year,
                curr.cost_adj AS curr_cost,
                curr.eff_bene AS curr_bene,
                prev.eff_bene AS prev_bene,
                prev.specialty AS prev_specialty,
                prev.prov_state AS prev_state,
                prev.prov_zip5 AS prev_zip5,
                COALESCE(({npi_deact_expr}), FALSE)::boolean AS is_npi_deactivated,
                CASE
                    WHEN prev.cost_adj IS NOT NULL AND prev.cost_adj <> 'NaN'::float8 AND prev.cost_adj > 0.0
                     AND prev.cost_adj < 'Infinity'::float8 AND prev.eff_bene >= {min_benes}
                     AND (curr.npi IS NULL OR (prev.specialty = curr.specialty AND prev.provider_class = curr.provider_class))
                     AND sc.spec_n >= {ols_min_n} AND sp.spec_n >= {ols_min_n}
                    THEN (sc.spec_mean + (sc.spec_sd / sp.spec_sd) * (LN(prev.cost_adj) - sp.spec_mean))::float8
                    ELSE NULL
                END AS aligned_prev_log,
                CASE
                    WHEN curr.cost_adj IS NOT NULL AND curr.cost_adj <> 'NaN'::float8 AND curr.cost_adj > 0.0
                     AND curr.cost_adj < 'Infinity'::float8 AND curr.eff_bene >= {min_benes}
                    THEN (1.0 / GREATEST({var_num} / GREATEST(curr.eff_bene, 1.0), {var_floor}))::float8
                    ELSE 0.0::float8
                END AS prec_curr,
                CASE
                    WHEN prev.cost_adj IS NOT NULL AND prev.cost_adj <> 'NaN'::float8 AND prev.cost_adj > 0.0
                     AND prev.cost_adj < 'Infinity'::float8 AND prev.eff_bene >= {min_benes}
                     AND (curr.npi IS NULL OR (prev.specialty = curr.specialty AND prev.provider_class = curr.provider_class))
                     AND sc.spec_n >= {ols_min_n} AND sp.spec_n >= {ols_min_n}
                    THEN (
                        {prior_wt}
                        / (
                            GREATEST({var_num} / GREATEST(prev.eff_bene, 1.0), {var_floor})
                            * POWER(sc.spec_sd / sp.spec_sd, 2)
                        )
                    )::float8
                    ELSE 0.0::float8
                END AS prec_prev
            FROM pg_temp.pq_p1_provider_universe pu
            LEFT JOIN v41_yearly_adj curr ON curr.npi = pu.npi AND curr.year = pu.year
            LEFT JOIN v41_yearly_adj prev ON prev.npi = pu.npi AND prev.year = (pu.year - 1)
            {npi_deact_join}
            LEFT JOIN v41_spec_year_moments sc
              ON sc.year = pu.year
             AND sc.provider_class = COALESCE(curr.provider_class, prev.provider_class)
             AND sc.specialty = COALESCE(curr.specialty, prev.specialty)
            LEFT JOIN v41_spec_year_moments sp
              ON sp.year = (pu.year - 1)
             AND sp.provider_class = prev.provider_class
             AND sp.specialty = prev.specialty
        ),
        v41_cost_pooled AS (
            SELECT
                npi,
                year,
                prev_specialty,
                prev_state,
                prev_zip5,
                CASE
                    WHEN prec_curr > 0.0 AND prec_prev > 0.0 AND aligned_prev_log IS NOT NULL
                    THEN EXP((prec_curr * LN(curr_cost) + prec_prev * aligned_prev_log) / (prec_curr + prec_prev))::float8
                    WHEN curr_cost IS NOT NULL AND curr_cost > 0.0 AND curr_bene >= {min_benes}
                    THEN curr_cost::float8
                    WHEN NOT is_npi_deactivated
                     AND aligned_prev_log IS NOT NULL
                     AND LEAST(prev_bene * {overlap_wt}, {cf_max_benes}) >= {min_benes}
                    THEN EXP(aligned_prev_log)::float8
                    WHEN curr_cost IS NOT NULL AND curr_cost > 0.0
                    THEN curr_cost::float8
                    ELSE NULL
                END AS pooled_cost_med_per_bene,
                CASE
                    WHEN prec_curr > 0.0 AND prec_prev > 0.0 AND aligned_prev_log IS NOT NULL
                    THEN (curr_bene + {overlap_wt} * prev_bene)::float8
                    WHEN curr_cost IS NOT NULL AND curr_cost > 0.0 AND curr_bene >= {min_benes}
                    THEN curr_bene::float8
                    WHEN NOT is_npi_deactivated
                     AND aligned_prev_log IS NOT NULL
                     AND LEAST(prev_bene * {overlap_wt}, {cf_max_benes}) >= {min_benes}
                    THEN LEAST(prev_bene * {overlap_wt}, {cf_max_benes})::float8
                    WHEN curr_cost IS NOT NULL AND curr_cost > 0.0
                    THEN curr_bene::float8
                    ELSE NULL
                END AS cost_effective_bene_n,
                CASE
                    WHEN prec_curr > 0.0 AND prec_prev > 0.0 AND aligned_prev_log IS NOT NULL
                    THEN FALSE
                    WHEN curr_cost IS NOT NULL AND curr_cost > 0.0 AND curr_bene >= {min_benes}
                    THEN FALSE
                    WHEN NOT COALESCE(is_npi_deactivated, FALSE)
                     AND aligned_prev_log IS NOT NULL
                     AND LEAST(prev_bene * {overlap_wt}, {cf_max_benes}) >= {min_benes}
                    THEN TRUE
                    ELSE FALSE
                END::boolean AS is_prior_year_carry_forward
            FROM v41_cost_pooled_prep
        ),
        """


_V41_OLS_VALID_SQL = (
    "raw_cost_per_bene > 0.0 AND raw_cost_per_bene <> 'NaN'::float8 AND raw_cost_per_bene < 'Infinity'::float8 "
    "AND fac_share IS NOT NULL AND fac_share <> 'NaN'::float8 AND fac_share BETWEEN 0.0 AND 1.0"
)
_V41_P_ZIP_EXPR = (
    "CASE WHEN p.zip5 ~ '^[0-9]{5}' THEN LEFT(p.zip5, 5)"
    " ELSE CASE WHEN LENGTH(REGEXP_REPLACE(COALESCE(p.zip5, ''), '[^0-9]', '', 'g')) >= 5"
    " THEN LEFT(REGEXP_REPLACE(COALESCE(p.zip5, ''), '[^0-9]', '', 'g'), 5) ELSE NULL END END"
)
_V41_USES_STD_EXPR = (
    "p.med_tot_standardized_amount IS NOT NULL AND p.med_tot_standardized_amount::float8 <> 'NaN'::float8"
    " AND p.med_tot_standardized_amount::float8 > 0.0 AND p.med_tot_standardized_amount::float8 < 'Infinity'::float8"
)


def _v41_npi_deact_sql(ctx: dict[str, Any]) -> tuple[str, str]:
    if not ctx.get("npi_table_has_deactivation_date"):
        return "", "FALSE"
    join_sql = f"LEFT JOIN {ctx['schema']}.{NPIData.__tablename__} nd ON nd.npi = pu.npi"
    if ctx.get("npi_table_has_reactivation_date"):
        expr = (
            "(nd.npi_deactivation_date IS NOT NULL "
            "AND (nd.npi_reactivation_date IS NULL OR nd.npi_reactivation_date < nd.npi_deactivation_date))"
        )
        return join_sql, expr
    return join_sql, "nd.npi_deactivation_date IS NOT NULL"


def _v41_cost_pool_ctes_sql(ctx: dict[str, Any]) -> str:
    """Render Phase 1 v4.1 year-aligned 2-year EB cost pooling CTEs."""
    med_allowed, eff_benes, hcc_expr = _v41_yearly_med_exprs(ctx)
    has_std = bool(ctx.get("pricing_provider_has_med_cols") and ctx.get("pricing_provider_has_std_col"))
    npi_deact_join, npi_deact_expr = _v41_npi_deact_sql(ctx)
    return _V41_COST_POOL_TEMPLATE.format(
        schema=ctx["schema"],
        provider_table=PricingProvider.__tablename__,
        npi_deact_join=npi_deact_join,
        npi_deact_expr=npi_deact_expr,
        provider_class_expr=_provider_class_case_sql("COALESCE(nb.entity_type_code, 0)", "pe"),
        p_state_expr=_state_code_sql("p.state"),
        p_zip_expr=_V41_P_ZIP_EXPR,
        eff_benes_expr=eff_benes,
        med_allowed_expr=med_allowed,
        uses_std_expr=_V41_USES_STD_EXPR if has_std else "FALSE",
        hcc_expr=hcc_expr,
        pool_years_filter=_pool_years_filter_sql(ctx, "p.year"),
        inpt_min_srvcs=INPT_EM_MIN_SERVICES,
        inpt_taper_end=INPT_EM_TAPER_END,
        inpt_taper_span=max(INPT_EM_TAPER_END - INPT_EM_TAPER_START, 1e-6),
        prev_floor=PREV_CARVEOUT_FLOOR_SHARE,
        hcc_min=HCC_RISK_MIN,
        hcc_max=HCC_RISK_MAX,
        hcc_beta_v41=HCC_COST_BETA_V41,
        ols_valid=_V41_OLS_VALID_SQL,
        ols_min_n=FACILITY_OLS_MIN_N,
        ols_min_var=FACILITY_OLS_MIN_VAR,
        ols_slope_min=FACILITY_OLS_COST_SLOPE_MIN_V4,
        ols_slope_max=FACILITY_OLS_COST_SLOPE_MAX_V4,
        site_min_mean=FACILITY_SITE_MIN_MEAN_SHARE,
        site_max_mean=FACILITY_SITE_MAX_MEAN_SHARE,
        site_gamma_v41=FACILITY_SITE_LOG_SURCHARGE_V41,
        net_exp_min=FACILITY_NET_EXP_MIN_V41,
        net_exp_max=FACILITY_NET_EXP_MAX_V41,
        min_benes=COST_BENE_MIN_BENES,
        var_num=COST_BENE_VAR_NUM,
        var_floor=COST_BENE_VAR_FLOOR,
        prior_wt=COST_POOL_PRIOR_WEIGHT,
        overlap_wt=COST_POOL_PANEL_OVERLAP_WEIGHT,
        cf_max_benes=COST_POOL_CARRYFORWARD_MAX_BENES,
    )


_QPP_DEDUP_ORG_STATIC_CTES = """
        selected_rep_org AS (
            SELECT DISTINCT ON (po.npi, po.year)
                po.npi,
                po.year,
                po.raw_org_pac_id AS selected_org_pac_id
            FROM per_org po
            JOIN selected_agg sa ON sa.npi = po.npi AND sa.year = po.year
            WHERE po.raw_org_pac_id IS NOT NULL
            ORDER BY
                po.npi,
                po.year,
                ABS(po.org_quality_score - sa.quality_score) ASC NULLS LAST,
                po.is_individual_org DESC,
                po.is_group_org DESC,
                po.raw_org_pac_id ASC
        ),
        qpp_org_sizes AS (
            SELECT
                year,
                raw_org_pac_id AS org_pac_id,
                COUNT(DISTINCT npi)::int AS qpp_org_members
            FROM normalized
            WHERE raw_org_pac_id IS NOT NULL
            GROUP BY year, raw_org_pac_id
        ),
        """

_QPP_DEDUP_ORG_JOINS = """
        LEFT JOIN selected_rep_org sro
          ON sro.npi = r.npi AND sro.year = r.year
        LEFT JOIN qpp_org_sizes qos
          ON qos.year = r.year AND qos.org_pac_id = COALESCE(sro.selected_org_pac_id, rp.rep_org_pac_id)
        LEFT JOIN dac_org_sizes dos
          ON dos.org_pac_id = COALESCE(sro.selected_org_pac_id, rp.rep_org_pac_id)
    """

_QPP_DEDUP_ORG_SELECT = (
    ",\n            COALESCE(sro.selected_org_pac_id, rp.rep_org_pac_id)::varchar(64) AS org_pac_id,\n"
    "            CASE\n"
    "                WHEN COALESCE(sro.selected_org_pac_id, rp.rep_org_pac_id) IS NULL THEN 1\n"
    "                ELSE GREATEST(COALESCE(dos.dac_org_members, 1), COALESCE(qos.qpp_org_members, 1), 1)\n"
    "            END::int AS org_member_count"
)


def _qpp_dedup_org_ctes_sql(schema: str, dac_group_site_exists: bool) -> tuple[str, str, str]:
    """Return (org_ctes_sql, org_joins_sql, org_select_cols_sql) for v4.1 QPP deduplication."""
    dac_cte = (
        f"""
        dac_org_sizes AS (
            SELECT
                BTRIM(org_pac_id)::varchar(64) AS org_pac_id,
                MAX(COALESCE(num_org_mem, 1))::int AS dac_org_members
            FROM {schema}.{CMSDoctorGroupSite.__tablename__}
            WHERE NULLIF(BTRIM(COALESCE(org_pac_id, '')), '') IS NOT NULL
            GROUP BY BTRIM(org_pac_id)
        ),
        """
        if dac_group_site_exists
        else """
        dac_org_sizes AS (
            SELECT NULL::varchar(64) AS org_pac_id, 1::int AS dac_org_members WHERE FALSE
        ),
        """
    )
    return dac_cte + _QPP_DEDUP_ORG_STATIC_CTES, _QPP_DEDUP_ORG_JOINS, _QPP_DEDUP_ORG_SELECT


def _qpp_cost_quantile_agg_sql(val_expr: str, rn_expr: str, cnt_expr: str) -> str:
    """Compute inclusive Q25/Q50/Q75 and 9 exact LOO order stats for CMS MIPS cost_score."""

    def _inc_q(p_val: str, alias: str) -> str:
        c_max = f"MAX({cnt_expr})"
        return (
            f"((MAX({val_expr}) FILTER (WHERE {rn_expr} = FLOOR(({cnt_expr} - 1) * {p_val})::int + 1))"
            f" + ((({c_max} - 1) * {p_val}) - FLOOR(({c_max} - 1) * {p_val}))"
            f" * ((MAX({val_expr}) FILTER (WHERE {rn_expr} = CEIL(({cnt_expr} - 1) * {p_val})::int + 1))"
            f" - (MAX({val_expr}) FILTER (WHERE {rn_expr} = FLOOR(({cnt_expr} - 1) * {p_val})::int + 1))))::float8 AS {alias}"
        )

    def _loo_triplet(p_val: str, prefix: str) -> str:
        j0 = f"(FLOOR(({cnt_expr} - 2) * {p_val})::int + 1)"
        return (
            f"CASE WHEN MAX({cnt_expr}) >= 3 THEN MAX({val_expr}) FILTER (WHERE {rn_expr} = {j0}) END::float8 AS {prefix}_0,\n"
            f"                CASE WHEN MAX({cnt_expr}) >= 3 THEN MAX({val_expr}) FILTER (WHERE {rn_expr} = LEAST({cnt_expr}, {j0} + 1)) END::float8 AS {prefix}_1,\n"
            f"                CASE WHEN MAX({cnt_expr}) >= 3 THEN MAX({val_expr}) FILTER (WHERE {rn_expr} = LEAST({cnt_expr}, {j0} + 2)) END::float8 AS {prefix}_2"
        )

    return ",\n                ".join(
        (
            _inc_q("0.25", "qpp_cost_q25"),
            _inc_q("0.50", "qpp_cost_q50"),
            _inc_q("0.75", "qpp_cost_q75"),
            _loo_triplet("0.25", "qpp_cost_q25"),
            _loo_triplet("0.50", "qpp_cost_q50"),
            _loo_triplet("0.75", "qpp_cost_q75"),
        )
    )


def _loo_qpp_cost_expressions(ctx: dict[str, Any], is_member_expr: str) -> str:
    """Render exact O(1) LOO median/IQR SQL for CMS MIPS cost_score matching scoring_math."""
    if not ctx.get("peer_target_has_qpp_cost_order_cols"):
        return """
                0::int AS qpp_cost_loo_n,
                NULL::float8 AS qpp_cost_loo_median,
                0.0::float8 AS qpp_cost_loo_iqr
        """

    def _single(p_val: float, q0: str, q1: str, q2: str) -> str:
        h_expr = f"((t.peer_n_qpp_cost - 2) * {p_val})"
        u0 = f"(CASE WHEN u.qpp_cost_valid <= {q0} THEN {q1} ELSE {q0} END)"
        u1 = (
            f"(CASE WHEN CEIL({h_expr}) = FLOOR({h_expr}) THEN {u0}"
            f" WHEN u.qpp_cost_valid <= {q1} THEN {q2} ELSE {q1} END)"
        )
        return f"({u0} + ({h_expr} - FLOOR({h_expr})) * ({u1} - {u0}))::float8"

    rem = f"({is_member_expr} AND u.qpp_cost_valid IS NOT NULL)"
    loo_n = f"GREATEST(0, COALESCE(t.peer_n_qpp_cost, 0) - CASE WHEN {rem} THEN 1 ELSE 0 END)"
    q25 = _single(0.25, "t.qpp_cost_q25_0", "t.qpp_cost_q25_1", "t.qpp_cost_q25_2")
    q50 = _single(0.50, "t.qpp_cost_q50_0", "t.qpp_cost_q50_1", "t.qpp_cost_q50_2")
    q75 = _single(0.75, "t.qpp_cost_q75_0", "t.qpp_cost_q75_1", "t.qpp_cost_q75_2")
    return f"""
                ({loo_n})::int AS qpp_cost_loo_n,
                CASE
                    WHEN ({loo_n}) <= 0 THEN NULL
                    WHEN ({rem}) AND COALESCE(t.peer_n_qpp_cost, 0) >= 3 AND t.qpp_cost_q50_0 IS NOT NULL
                    THEN {q50}
                    ELSE t.target_qpp_cost::float8
                END AS qpp_cost_loo_median,
                CASE
                    WHEN ({loo_n}) <= 0 THEN 0.0
                    WHEN ({rem}) AND COALESCE(t.peer_n_qpp_cost, 0) >= 3
                     AND t.qpp_cost_q25_0 IS NOT NULL AND t.qpp_cost_q75_0 IS NOT NULL
                    THEN GREATEST(0.0, ({q75}) - ({q25}))::float8
                    ELSE GREATEST(0.0, COALESCE(t.target_qpp_cost_iqr, 0.0))::float8
                END AS qpp_cost_loo_iqr
    """
