# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Phase 4 peer-target and Phase 7b precomputed-estimate SQL builders for provider-quality v3.0."""

from __future__ import annotations

from typing import Any

from db.models import GeoZipLookup
from process.provider_quality_parts.cohort_sql_features import (
    _valid_qpp_quality_sql,
    _years_filter_sql,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_MIN_STATE_PEER_N,
    PROVIDER_QUALITY_NATIONAL_MIN_PEER_N,
    PROVIDER_QUALITY_ZIP_MAX_RADIUS_MILES,
    PROVIDER_QUALITY_ZIP_MIN_PEER_N,
    PROVIDER_QUALITY_ZIP_RADIUS_STEP_MILES,
)
from process.provider_quality_parts.scoring_math import (
    COST_BENE_MIN_BENES,
    DEFAULT_COST_APPROP_CORR,
    LOGISTIC_K,
    MAX_COST_APPROP_CORR,
    QPP_APM_ZERO_FINAL_FLOOR,
)
from process.provider_quality_parts.table_helpers import _index_name_for_table


def _qpp_quantile_agg_sql(val_expr: str, rn_expr: str, cnt_expr: str) -> str:
    """Compute inclusive Q25/Q50/Q75 and 9 exact LOO order stats in one ROW_NUMBER pass."""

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
            _inc_q("0.25", "qpp_q25"),
            _inc_q("0.50", "qpp_q50"),
            _inc_q("0.75", "qpp_q75"),
            _loo_triplet("0.25", "qpp_q25"),
            _loo_triplet("0.50", "qpp_q50"),
            _loo_triplet("0.75", "qpp_q75"),
        )
    )


def _safe_corr_sql(cost_col: str, approp_col: str) -> str:
    return (
        f"LEAST({MAX_COST_APPROP_CORR}, GREATEST(0.0, COALESCE("
        f"CASE WHEN COUNT(*) FILTER (WHERE {cost_col} IS NOT NULL AND {approp_col} IS NOT NULL) >= 10 "
        f"THEN CORR({cost_col}, {approp_col}) END, {DEFAULT_COST_APPROP_CORR})))::float8"
    )


_ZIP_RING_CREATE_SQL_TEMPLATE = """
        CREATE TABLE {schema}.{zip_ring_table} AS
        WITH active_features AS (
            SELECT
                f.{feature_year_col} AS year,
                {feature_provider_class_expr} AS provider_class,
                {feature_specialty_expr} AS specialty,
                {feature_taxonomy_expr} AS taxonomy,
                {feature_zip_expr} AS zip5,
                (f.utilization_day_rate IS NOT NULL AND f.utilization_day_rate > 0.0
                 AND f.utilization_day_rate <> 'NaN'::float8 AND f.utilization_day_rate < 'Infinity'::float8
                 AND f.effective_bene_n IS NOT NULL AND f.effective_bene_n <> 'NaN'::float8
                 AND f.effective_bene_n > 0.0 AND f.effective_bene_n < 'Infinity'::float8) AS has_approp,
                (f.cost_med_per_bene IS NOT NULL AND f.cost_med_per_bene > 0.0
                 AND f.cost_med_per_bene <> 'NaN'::float8 AND f.cost_med_per_bene < 'Infinity'::float8
                 AND f.effective_bene_n IS NOT NULL AND f.effective_bene_n <> 'NaN'::float8
                 AND f.effective_bene_n >= {cost_bene_min_benes}
                 AND f.effective_bene_n < 'Infinity'::float8) AS has_cost,
                (q.quality_score IS NOT NULL AND q.quality_score <> 'NaN'::float8
                 AND NOT (
                     q.attribution_type = 'apm'
                     AND q.quality_score = 0.0
                     AND COALESCE(q.final_score, 0.0) >= {qpp_apm_zero_floor}
                 )) AS has_effect
            FROM {schema}.{feature_table} f
            LEFT JOIN {schema}.{qpp_table} q ON q.npi = f.npi AND q.year = f.{feature_year_col}
            WHERE {years_filter}
              AND {feature_zip_expr} IS NOT NULL
              AND {feature_provider_class_expr} <> 'unknown'
              AND {feature_specialty_expr} <> 'unknown'
              AND {feature_taxonomy_expr} <> 'unknown'
        ),
        eligible_strata AS (
            SELECT year, provider_class, specialty, taxonomy
            FROM active_features
            GROUP BY year, provider_class, specialty, taxonomy
            HAVING COUNT(*) FILTER (WHERE has_cost) >= {zip_min_peer_n}
                OR COUNT(*) FILTER (WHERE has_approp) >= {zip_min_peer_n}
                OR COUNT(*) FILTER (WHERE has_effect) >= {zip_min_peer_n}
        ),
        zip_coords AS (
            SELECT DISTINCT ON (LEFT(BTRIM(z.zip_code), 5))
                LEFT(BTRIM(z.zip_code), 5) AS zip5,
                z.latitude::float8 AS lat,
                z.longitude::float8 AS lon,
                FLOOR(z.latitude::float8 / {lat_step})::int AS lat_bin,
                ({max_radius} / (69.0 * GREATEST(COS(RADIANS(LEAST(ABS(z.latitude::float8) + {lat_step}, 85.0))), 0.087)))::float8 AS lon_delta
            FROM {schema}.{geo_zip_table} z
            WHERE z.zip_code IS NOT NULL
              AND LENGTH(BTRIM(z.zip_code)) >= 5
              AND z.latitude IS NOT NULL AND z.longitude IS NOT NULL
            ORDER BY LEFT(BTRIM(z.zip_code), 5), z.population DESC NULLS LAST
        ),
        zip_cells AS (
            SELECT
                af.year,
                af.provider_class,
                af.specialty,
                af.taxonomy,
                af.zip5,
                zc.lat,
                zc.lon,
                zc.lat_bin,
                zc.lon_delta,
                COUNT(*) FILTER (WHERE af.has_cost)::int AS cell_n_cost,
                COUNT(*) FILTER (WHERE af.has_approp)::int AS cell_n_approp,
                COUNT(*) FILTER (WHERE af.has_effect)::int AS cell_n_effect
            FROM active_features af
            JOIN eligible_strata es
              ON es.year = af.year
             AND es.provider_class = af.provider_class
             AND es.specialty = af.specialty
             AND es.taxonomy = af.taxonomy
            JOIN zip_coords zc ON zc.zip5 = af.zip5
            GROUP BY
                af.year, af.provider_class, af.specialty, af.taxonomy,
                af.zip5, zc.lat, zc.lon, zc.lat_bin, zc.lon_delta
        ),
        exact_ready_anchors AS (
            SELECT
                year,
                provider_class,
                specialty,
                taxonomy,
                zip5 AS anchor_zip5,
                0::int AS selected_ring,
                zip5 AS neighbor_zip5
            FROM zip_cells
            WHERE cell_n_cost >= {zip_min_with_self}
              AND cell_n_approp >= {zip_min_with_self}
              AND cell_n_effect >= {zip_min_with_self}
        ),
        need_expand_anchors AS (
            SELECT *
            FROM zip_cells
            WHERE NOT (
                cell_n_cost >= {zip_min_with_self}
                AND cell_n_approp >= {zip_min_with_self}
                AND cell_n_effect >= {zip_min_with_self}
            )
        ),
        lat_offsets(dlat) AS (VALUES (-1), (0), (1)),
        candidate_pairs AS (
            SELECT
                a.year,
                a.provider_class,
                a.specialty,
                a.taxonomy,
                a.zip5 AS anchor_zip5,
                b.zip5 AS neighbor_zip5,
                b.cell_n_cost,
                b.cell_n_approp,
                b.cell_n_effect,
                CASE
                    WHEN a.zip5 = b.zip5 THEN 0
                    ELSE CEIL(
                        (
                            3958.7613 * ACOS(
                                LEAST(
                                    1.0,
                                    GREATEST(
                                        -1.0,
                                        SIN(RADIANS(a.lat)) * SIN(RADIANS(b.lat))
                                        + COS(RADIANS(a.lat)) * COS(RADIANS(b.lat))
                                          * COS(RADIANS(b.lon - a.lon))
                                    )
                                )
                            )
                        ) / {radius_step}
                    )::int
                END AS ring
            FROM need_expand_anchors a
            CROSS JOIN lat_offsets o
            JOIN zip_cells b
              ON b.year = a.year
             AND b.provider_class = a.provider_class
             AND b.specialty = a.specialty
             AND b.taxonomy = a.taxonomy
             AND b.lat_bin = a.lat_bin + o.dlat
             AND b.lat BETWEEN a.lat - {lat_step} AND a.lat + {lat_step}
             AND (
                 b.lon BETWEEN a.lon - a.lon_delta AND a.lon + a.lon_delta
                 OR ABS(b.lon - a.lon) >= 360.0 - a.lon_delta
             )
            WHERE a.zip5 = b.zip5
               OR (
                   3958.7613 * ACOS(
                       LEAST(
                           1.0,
                           GREATEST(
                               -1.0,
                               SIN(RADIANS(a.lat)) * SIN(RADIANS(b.lat))
                               + COS(RADIANS(a.lat)) * COS(RADIANS(b.lat))
                                 * COS(RADIANS(b.lon - a.lon))
                           )
                       )
                   )
               ) <= {max_radius}
        ),
        ring_totals AS (
            SELECT
                year,
                provider_class,
                specialty,
                taxonomy,
                anchor_zip5,
                ring,
                SUM(cell_n_cost)::int AS ring_n_cost,
                SUM(cell_n_approp)::int AS ring_n_approp,
                SUM(cell_n_effect)::int AS ring_n_effect
            FROM candidate_pairs
            GROUP BY year, provider_class, specialty, taxonomy, anchor_zip5, ring
        ),
        ring_cum AS (
            SELECT
                year,
                provider_class,
                specialty,
                taxonomy,
                anchor_zip5,
                ring,
                SUM(ring_n_cost) OVER (
                    PARTITION BY year, provider_class, specialty, taxonomy, anchor_zip5
                    ORDER BY ring
                )::int AS cum_n_cost,
                SUM(ring_n_approp) OVER (
                    PARTITION BY year, provider_class, specialty, taxonomy, anchor_zip5
                    ORDER BY ring
                )::int AS cum_n_approp,
                SUM(ring_n_effect) OVER (
                    PARTITION BY year, provider_class, specialty, taxonomy, anchor_zip5
                    ORDER BY ring
                )::int AS cum_n_effect
            FROM ring_totals
        ),
        chosen_ring AS (
            SELECT DISTINCT ON (year, provider_class, specialty, taxonomy, anchor_zip5)
                year,
                provider_class,
                specialty,
                taxonomy,
                anchor_zip5,
                ring AS selected_ring
            FROM ring_cum
            WHERE GREATEST(cum_n_cost, cum_n_approp, cum_n_effect) >= {zip_min_peer_n}
            ORDER BY
                year,
                provider_class,
                specialty,
                taxonomy,
                anchor_zip5,
                (
                    (cum_n_cost >= {zip_min_with_self})::int
                    + (cum_n_approp >= {zip_min_with_self})::int
                    + (cum_n_effect >= {zip_min_with_self})::int
                ) DESC,
                (
                    (cum_n_cost >= {zip_min_peer_n})::int
                    + (cum_n_approp >= {zip_min_peer_n})::int
                    + (cum_n_effect >= {zip_min_peer_n})::int
                ) DESC,
                (LEAST(cum_n_cost, cum_n_approp) >= {zip_min_with_self}) DESC,
                ring ASC
        ),
        expanded_members AS (
            SELECT
                cr.year,
                cr.provider_class,
                cr.specialty,
                cr.taxonomy,
                cr.anchor_zip5,
                cr.selected_ring,
                cp.neighbor_zip5
            FROM chosen_ring cr
            JOIN candidate_pairs cp
              ON cp.year = cr.year
             AND cp.provider_class = cr.provider_class
             AND cp.specialty = cr.specialty
             AND cp.taxonomy = cr.taxonomy
             AND cp.anchor_zip5 = cr.anchor_zip5
             AND cp.ring <= cr.selected_ring
        )
        SELECT * FROM exact_ready_anchors
        UNION ALL
        SELECT * FROM expanded_members
    """


def _zip_ring_build_sql(ctx: dict[str, Any]) -> tuple[str, str, str]:
    """Build run-scoped ZIP ring membership table via latitude-binned spatial equijoin."""
    schema = ctx["schema"]
    zip_ring_table = ctx["zip_ring_table"]
    max_radius = float(PROVIDER_QUALITY_ZIP_MAX_RADIUS_MILES)
    radius_step = max(float(PROVIDER_QUALITY_ZIP_RADIUS_STEP_MILES), 1.0)
    lat_step = max(max_radius / 69.0, 0.05)
    drop_sql = f"DROP TABLE IF EXISTS {schema}.{zip_ring_table}"
    create_sql = _ZIP_RING_CREATE_SQL_TEMPLATE.format(
        schema=schema,
        zip_ring_table=zip_ring_table,
        feature_table=ctx["feature_table"],
        qpp_table=ctx["qpp_table"],
        qpp_apm_zero_floor=QPP_APM_ZERO_FINAL_FLOOR,
        geo_zip_table=GeoZipLookup.__tablename__,
        feature_year_col=ctx["feature_year_col"],
        feature_provider_class_expr=ctx["feature_provider_class_expr"],
        feature_specialty_expr=ctx["feature_specialty_expr"],
        feature_taxonomy_expr=ctx["feature_taxonomy_expr"],
        feature_zip_expr=ctx["feature_zip_expr"],
        years_filter=_years_filter_sql(ctx, f"f.{ctx['feature_year_col']}"),
        cost_bene_min_benes=COST_BENE_MIN_BENES,
        zip_min_peer_n=PROVIDER_QUALITY_ZIP_MIN_PEER_N,
        zip_min_with_self=PROVIDER_QUALITY_ZIP_MIN_PEER_N + 1,
        max_radius=max_radius,
        radius_step=radius_step,
        lat_step=lat_step,
    )
    index_name = _index_name_for_table(zip_ring_table, f"{zip_ring_table}_lookup_idx")
    index_sql = (
        f"CREATE INDEX {index_name} ON {schema}.{zip_ring_table} "
        f"(year, provider_class, specialty, taxonomy, neighbor_zip5)"
    )
    return drop_sql, create_sql, index_sql


def _state_nat_cohort_expansion_sql(benchmark_modes: tuple[str, ...]) -> str:
    branches: list[str] = []
    include_state = "state" in benchmark_modes or "zip" in benchmark_modes
    if include_state:
        branches.extend(
            (
                """
                SELECT
                    year, provider_class, 'state'::varchar AS geography_scope,
                    ('state:' || state)::varchar AS geography_value,
                    'L1'::varchar AS cohort_level, specialty, taxonomy,
                    ('class:' || provider_class)::varchar AS procedure_bucket,
                    npi, w_log_approp, w_log_cost, qpp_quality_valid,
                    cost_p01, cost_p99, approp_p01, approp_p99
                FROM provider_winsor
                WHERE state IS NOT NULL AND specialty <> 'unknown' AND taxonomy <> 'unknown'
                """,
                """
                SELECT
                    year, provider_class, 'state'::varchar AS geography_scope,
                    ('state:' || state)::varchar AS geography_value,
                    'L2'::varchar AS cohort_level, specialty, 'all'::varchar AS taxonomy,
                    ('class:' || provider_class)::varchar AS procedure_bucket,
                    npi, w_log_approp, w_log_cost, qpp_quality_valid,
                    cost_p01, cost_p99, approp_p01, approp_p99
                FROM provider_winsor
                WHERE state IS NOT NULL AND specialty <> 'unknown'
                """,
            )
        )
    branches.extend(
        (
            """
            SELECT
                year, provider_class, 'national'::varchar AS geography_scope,
                'national'::varchar AS geography_value,
                'L1'::varchar AS cohort_level, specialty, taxonomy,
                ('class:' || provider_class)::varchar AS procedure_bucket,
                npi, w_log_approp, w_log_cost, qpp_quality_valid,
                cost_p01, cost_p99, approp_p01, approp_p99
            FROM provider_winsor
            WHERE specialty <> 'unknown' AND taxonomy <> 'unknown'
            """,
            """
            SELECT
                year, provider_class, 'national'::varchar AS geography_scope,
                'national'::varchar AS geography_value,
                'L2'::varchar AS cohort_level, specialty, 'all'::varchar AS taxonomy,
                ('class:' || provider_class)::varchar AS procedure_bucket,
                npi, w_log_approp, w_log_cost, qpp_quality_valid,
                cost_p01, cost_p99, approp_p01, approp_p99
            FROM provider_winsor
            WHERE specialty <> 'unknown'
            """,
        )
    )
    return "\n            UNION ALL\n".join(branches)


_EMPTY_ZIP_TARGETS_CTE = """
        zip_targets AS (
            SELECT
                NULL::int AS year, NULL::varchar AS provider_class,
                NULL::varchar AS geography_scope, NULL::varchar AS geography_value,
                NULL::varchar AS cohort_level, NULL::varchar AS specialty,
                NULL::varchar AS taxonomy, NULL::varchar AS procedure_bucket,
                NULL::int AS selected_ring, NULL::int AS peer_n,
                NULL::int AS peer_n_appropriateness, NULL::int AS peer_n_cost,
                NULL::int AS peer_n_effectiveness,
                NULL::float8 AS target_appropriateness, NULL::float8 AS target_cost,
                NULL::float8 AS target_effectiveness, NULL::float8 AS target_qpp_cost,
                NULL::float8 AS target_rx_appropriateness,
                NULL::float8 AS target_log_appropriateness_sum,
                NULL::float8 AS target_log_appropriateness_sq_sum,
                NULL::float8 AS target_log_cost_sum,
                NULL::float8 AS target_log_cost_sq_sum,
                NULL::float8 AS target_effectiveness_iqr,
                NULL::float8 AS cov_cost_approp,
                NULL::float8 AS cost_p01, NULL::float8 AS cost_p99,
                NULL::float8 AS approp_p01, NULL::float8 AS approp_p99,
                NULL::float8 AS qpp_q25_0, NULL::float8 AS qpp_q25_1, NULL::float8 AS qpp_q25_2,
                NULL::float8 AS qpp_q50_0, NULL::float8 AS qpp_q50_1, NULL::float8 AS qpp_q50_2,
                NULL::float8 AS qpp_q75_0, NULL::float8 AS qpp_q75_1, NULL::float8 AS qpp_q75_2
            WHERE FALSE
        ),
        """

_ZIP_MEMBERS_CTE_TEMPLATE = """
        zip_member_rows AS (
            SELECT
                zr.year,
                zr.provider_class,
                zr.specialty,
                zr.taxonomy,
                zr.anchor_zip5,
                zr.selected_ring,
                pw.npi,
                pw.w_log_approp,
                pw.w_log_cost,
                pw.qpp_quality_valid,
                pw.cost_p01,
                pw.cost_p99,
                pw.approp_p01,
                pw.approp_p99
            FROM {schema}.{zip_ring_table} zr
            JOIN provider_winsor pw
              ON pw.year = zr.year
             AND pw.provider_class = zr.provider_class
             AND pw.specialty = zr.specialty
             AND pw.taxonomy = zr.taxonomy
             AND pw.zip5 = zr.neighbor_zip5
        ),
        zip_qpp_ranked AS (
            SELECT
                year,
                provider_class,
                specialty,
                taxonomy,
                anchor_zip5,
                qpp_quality_valid,
                ROW_NUMBER() OVER (
                    PARTITION BY year, provider_class, specialty, taxonomy, anchor_zip5
                    ORDER BY qpp_quality_valid ASC, npi ASC
                )::int AS qpp_rn,
                COUNT(*) OVER (
                    PARTITION BY year, provider_class, specialty, taxonomy, anchor_zip5
                )::int AS qpp_cnt
            FROM zip_member_rows
            WHERE qpp_quality_valid IS NOT NULL
        ),
        zip_qpp_stats AS (
            SELECT
                year,
                provider_class,
                specialty,
                taxonomy,
                anchor_zip5,
                COUNT(*)::int AS peer_n_effectiveness,
                {qpp_agg}
            FROM zip_qpp_ranked
            GROUP BY year, provider_class, specialty, taxonomy, anchor_zip5
        ),
        zip_base_stats AS (
            SELECT
                year,
                provider_class,
                specialty,
                taxonomy,
                anchor_zip5,
                MIN(selected_ring)::int AS selected_ring,
                COUNT(*)::int AS peer_n,
                COUNT(w_log_approp)::int AS peer_n_appropriateness,
                COUNT(w_log_cost)::int AS peer_n_cost,
                SUM(w_log_approp)::float8 AS target_log_appropriateness_sum,
                SUM(w_log_approp * w_log_approp)::float8 AS target_log_appropriateness_sq_sum,
                SUM(w_log_cost)::float8 AS target_log_cost_sum,
                SUM(w_log_cost * w_log_cost)::float8 AS target_log_cost_sq_sum,
                {corr_sql} AS cov_cost_approp,
                MIN(cost_p01)::float8 AS cost_p01,
                MAX(cost_p99)::float8 AS cost_p99,
                MIN(approp_p01)::float8 AS approp_p01,
                MAX(approp_p99)::float8 AS approp_p99
            FROM zip_member_rows
            GROUP BY year, provider_class, specialty, taxonomy, anchor_zip5
        ),
        zip_targets AS (
            SELECT
                zb.year,
                zb.provider_class,
                'zip'::varchar AS geography_scope,
                ('zip:' || zb.anchor_zip5)::varchar AS geography_value,
                'L1'::varchar AS cohort_level,
                zb.specialty,
                zb.taxonomy,
                ('class:' || zb.provider_class)::varchar AS procedure_bucket,
                zb.selected_ring,
                zb.peer_n,
                zb.peer_n_appropriateness,
                zb.peer_n_cost,
                COALESCE(zq.peer_n_effectiveness, 0)::int AS peer_n_effectiveness,
                CASE WHEN zb.peer_n_appropriateness > 0
                    THEN EXP(zb.target_log_appropriateness_sum / zb.peer_n_appropriateness)::float8
                    ELSE NULL END AS target_appropriateness,
                CASE WHEN zb.peer_n_cost > 0
                    THEN EXP(zb.target_log_cost_sum / zb.peer_n_cost)::float8
                    ELSE NULL END AS target_cost,
                zq.qpp_q50::float8 AS target_effectiveness,
                NULL::float8 AS target_qpp_cost,
                NULL::float8 AS target_rx_appropriateness,
                zb.target_log_appropriateness_sum,
                zb.target_log_appropriateness_sq_sum,
                zb.target_log_cost_sum,
                zb.target_log_cost_sq_sum,
                GREATEST(0.0, COALESCE(zq.qpp_q75 - zq.qpp_q25, 0.0))::float8 AS target_effectiveness_iqr,
                zb.cov_cost_approp,
                zb.cost_p01,
                zb.cost_p99,
                zb.approp_p01,
                zb.approp_p99,
                zq.qpp_q25_0,
                zq.qpp_q25_1,
                zq.qpp_q25_2,
                zq.qpp_q50_0,
                zq.qpp_q50_1,
                zq.qpp_q50_2,
                zq.qpp_q75_0,
                zq.qpp_q75_1,
                zq.qpp_q75_2
            FROM zip_base_stats zb
            LEFT JOIN zip_qpp_stats zq
              ON zq.year = zb.year
             AND zq.provider_class = zb.provider_class
             AND zq.specialty = zb.specialty
             AND zq.taxonomy = zb.taxonomy
             AND zq.anchor_zip5 = zb.anchor_zip5
        ),
    """


def _zip_members_cte_sql(ctx: dict[str, Any]) -> str:
    """Render ZIP-level peer target CTEs joining the run-scoped ZIP ring membership table."""
    if "zip" not in ctx["benchmark_modes"] or not ctx["geo_zip_exists"]:
        return _EMPTY_ZIP_TARGETS_CTE
    return _ZIP_MEMBERS_CTE_TEMPLATE.format(
        schema=ctx["schema"],
        zip_ring_table=ctx["zip_ring_table"],
        qpp_agg=_qpp_quantile_agg_sql("qpp_quality_valid", "qpp_rn", "qpp_cnt"),
        corr_sql=_safe_corr_sql("w_log_cost", "w_log_approp"),
    )


_PEER_TARGET_INSERT_SQL_TEMPLATE = """
        INSERT INTO {schema}.{peer_target_table} ({peer_target_insert_cols_sql})
        WITH provider_raw AS (
            SELECT
                f.{feature_npi_col} AS npi,
                f.{feature_year_col} AS year,
                {feature_provider_class_expr} AS provider_class,
                {feature_specialty_expr} AS specialty,
                {feature_taxonomy_expr} AS taxonomy,
                {feature_state_expr} AS state,
                {feature_zip_expr} AS zip5,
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
                END AS log_approp,
                CASE
                    WHEN f.cost_med_per_bene IS NOT NULL
                     AND f.cost_med_per_bene <> 'NaN'::float8
                     AND f.cost_med_per_bene > 0.0
                     AND f.cost_med_per_bene < 'Infinity'::float8
                     AND f.effective_bene_n IS NOT NULL
                     AND f.effective_bene_n <> 'NaN'::float8
                     AND f.effective_bene_n >= {cost_bene_min_benes}
                     AND f.effective_bene_n < 'Infinity'::float8
                    THEN LN(f.cost_med_per_bene::float8)
                    ELSE NULL
                END AS log_cost,
                CASE WHEN {qpp_valid_pred} THEN q.quality_score::float8 ELSE NULL END AS qpp_quality_valid
            FROM {schema}.{feature_table} f
            LEFT JOIN {schema}.{qpp_table} q
              ON q.npi = f.{feature_npi_col}
             AND q.year = f.{feature_year_col}
            WHERE {years_filter}
        ),
        specialty_percentiles AS (
            SELECT
                year,
                provider_class,
                specialty,
                PERCENTILE_CONT(ARRAY[0.01, 0.99]::float8[]) WITHIN GROUP (ORDER BY log_approp)
                    FILTER (WHERE log_approp IS NOT NULL) AS approp_bounds,
                PERCENTILE_CONT(ARRAY[0.01, 0.99]::float8[]) WITHIN GROUP (ORDER BY log_cost)
                    FILTER (WHERE log_cost IS NOT NULL) AS cost_bounds
            FROM provider_raw
            GROUP BY year, provider_class, specialty
        ),
        specialty_bounds AS (
            SELECT
                year,
                provider_class,
                specialty,
                approp_bounds[1]::float8 AS approp_p01,
                approp_bounds[2]::float8 AS approp_p99,
                cost_bounds[1]::float8 AS cost_p01,
                cost_bounds[2]::float8 AS cost_p99
            FROM specialty_percentiles
        ),
        provider_winsor AS (
            SELECT
                p.npi,
                p.year,
                p.provider_class,
                p.specialty,
                p.taxonomy,
                p.state,
                p.zip5,
                CASE
                    WHEN p.log_approp IS NULL THEN NULL
                    WHEN b.approp_p01 IS NOT NULL AND b.approp_p99 IS NOT NULL
                    THEN LEAST(b.approp_p99, GREATEST(b.approp_p01, p.log_approp))
                    ELSE p.log_approp
                END::float8 AS w_log_approp,
                CASE
                    WHEN p.log_cost IS NULL THEN NULL
                    WHEN b.cost_p01 IS NOT NULL AND b.cost_p99 IS NOT NULL
                    THEN LEAST(b.cost_p99, GREATEST(b.cost_p01, p.log_cost))
                    ELSE p.log_cost
                END::float8 AS w_log_cost,
                p.qpp_quality_valid,
                b.cost_p01,
                b.cost_p99,
                b.approp_p01,
                b.approp_p99
            FROM provider_raw p
            LEFT JOIN specialty_bounds b
              ON b.year = p.year
             AND b.provider_class = p.provider_class
             AND b.specialty = p.specialty
        ),
        {zip_members_cte}
        state_nat_expanded AS (
            {state_nat_union}
        ),
        state_nat_qpp_ranked AS (
            SELECT
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket,
                qpp_quality_valid,
                ROW_NUMBER() OVER (
                    PARTITION BY year, provider_class, geography_scope, geography_value,
                                 cohort_level, specialty, taxonomy, procedure_bucket
                    ORDER BY qpp_quality_valid ASC, npi ASC
                )::int AS qpp_rn,
                COUNT(*) OVER (
                    PARTITION BY year, provider_class, geography_scope, geography_value,
                                 cohort_level, specialty, taxonomy, procedure_bucket
                )::int AS qpp_cnt
            FROM state_nat_expanded
            WHERE qpp_quality_valid IS NOT NULL
        ),
        state_nat_qpp_stats AS (
            SELECT
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket,
                COUNT(*)::int AS peer_n_effectiveness,
                {qpp_agg}
            FROM state_nat_qpp_ranked
            GROUP BY
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket
        ),
        state_nat_base AS (
            SELECT
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket,
                COUNT(*)::int AS peer_n,
                COUNT(w_log_approp)::int AS peer_n_appropriateness,
                COUNT(w_log_cost)::int AS peer_n_cost,
                SUM(w_log_approp)::float8 AS target_log_appropriateness_sum,
                SUM(w_log_approp * w_log_approp)::float8 AS target_log_appropriateness_sq_sum,
                SUM(w_log_cost)::float8 AS target_log_cost_sum,
                SUM(w_log_cost * w_log_cost)::float8 AS target_log_cost_sq_sum,
                {corr_sql} AS cov_cost_approp,
                MIN(cost_p01)::float8 AS cost_p01,
                MAX(cost_p99)::float8 AS cost_p99,
                MIN(approp_p01)::float8 AS approp_p01,
                MAX(approp_p99)::float8 AS approp_p99
            FROM state_nat_expanded
            GROUP BY
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket
        ),
        state_nat_targets AS (
            SELECT
                sb.year,
                sb.provider_class,
                sb.geography_scope,
                sb.geography_value,
                sb.cohort_level,
                sb.specialty,
                sb.taxonomy,
                sb.procedure_bucket,
                0::int AS selected_ring,
                sb.peer_n,
                sb.peer_n_appropriateness,
                sb.peer_n_cost,
                COALESCE(sq.peer_n_effectiveness, 0)::int AS peer_n_effectiveness,
                CASE WHEN sb.peer_n_appropriateness > 0
                    THEN EXP(sb.target_log_appropriateness_sum / sb.peer_n_appropriateness)::float8
                    ELSE NULL END AS target_appropriateness,
                CASE WHEN sb.peer_n_cost > 0
                    THEN EXP(sb.target_log_cost_sum / sb.peer_n_cost)::float8
                    ELSE NULL END AS target_cost,
                sq.qpp_q50::float8 AS target_effectiveness,
                NULL::float8 AS target_qpp_cost,
                NULL::float8 AS target_rx_appropriateness,
                sb.target_log_appropriateness_sum,
                sb.target_log_appropriateness_sq_sum,
                sb.target_log_cost_sum,
                sb.target_log_cost_sq_sum,
                GREATEST(0.0, COALESCE(sq.qpp_q75 - sq.qpp_q25, 0.0))::float8 AS target_effectiveness_iqr,
                sb.cov_cost_approp,
                sb.cost_p01,
                sb.cost_p99,
                sb.approp_p01,
                sb.approp_p99,
                sq.qpp_q25_0,
                sq.qpp_q25_1,
                sq.qpp_q25_2,
                sq.qpp_q50_0,
                sq.qpp_q50_1,
                sq.qpp_q50_2,
                sq.qpp_q75_0,
                sq.qpp_q75_1,
                sq.qpp_q75_2
            FROM state_nat_base sb
            LEFT JOIN state_nat_qpp_stats sq
              ON sq.year = sb.year
             AND sq.provider_class = sb.provider_class
             AND sq.geography_scope = sb.geography_scope
             AND sq.geography_value = sb.geography_value
             AND sq.cohort_level = sb.cohort_level
             AND sq.specialty = sb.specialty
             AND sq.taxonomy = sb.taxonomy
             AND sq.procedure_bucket = sb.procedure_bucket
        ),
        canonical_targets AS (
            SELECT * FROM zip_targets
            UNION ALL
            SELECT * FROM state_nat_targets
        ),
        mode_map(benchmark_mode, geography_scope) AS (
            VALUES
                ('national'::varchar, 'national'::varchar),
                ('state'::varchar, 'state'::varchar),
                ('state'::varchar, 'national'::varchar),
                ('zip'::varchar, 'zip'::varchar),
                ('zip'::varchar, 'state'::varchar),
                ('zip'::varchar, 'national'::varchar)
        ),
        target_rows AS (
            SELECT
                c.year,
                m.benchmark_mode,
                c.geography_scope,
                c.geography_value,
                c.cohort_level,
                c.specialty,
                c.taxonomy,
                'unknown'::varchar AS classification,
                c.procedure_bucket,
                c.provider_class,
                c.selected_ring,
                c.peer_n,
                c.peer_n_appropriateness,
                c.peer_n_cost,
                c.peer_n_effectiveness,
                c.target_appropriateness,
                c.target_cost,
                c.target_effectiveness,
                c.target_qpp_cost,
                c.target_rx_appropriateness,
                c.target_log_appropriateness_sum,
                c.target_log_appropriateness_sq_sum,
                c.target_log_cost_sum,
                c.target_log_cost_sq_sum,
                c.target_effectiveness_iqr,
                c.cov_cost_approp,
                c.cost_p01,
                c.cost_p99,
                c.approp_p01,
                c.approp_p99,
                c.qpp_q25_0,
                c.qpp_q25_1,
                c.qpp_q25_2,
                c.qpp_q50_0,
                c.qpp_q50_1,
                c.qpp_q50_2,
                c.qpp_q75_0,
                c.qpp_q75_1,
                c.qpp_q75_2,
                'claims_pricing_v3'::varchar AS source,
                NOW() AS updated_at
            FROM canonical_targets c
            JOIN mode_map m
              ON m.geography_scope = c.geography_scope
             AND m.benchmark_mode IN ({benchmark_mode_list_sql})
        )
        SELECT
            {peer_target_select_cols_sql}
        FROM target_rows t;
    """


def _peer_target_insert_sql(ctx: dict[str, Any]) -> str:
    """Render Phase 4 peer-target INSERT SQL with winsorized bounds and exact LOO QPP quantiles."""
    qpp_attr_col = "q.attribution_type" if ctx.get("qpp_has_attribution_cols") else "'unknown'::varchar"
    return _PEER_TARGET_INSERT_SQL_TEMPLATE.format(
        schema=ctx["schema"],
        feature_table=ctx["feature_table"],
        qpp_table=ctx["qpp_table"],
        peer_target_table=ctx["peer_target_table"],
        peer_target_insert_cols_sql=ctx["peer_target_insert_cols_sql"],
        peer_target_select_cols_sql=ctx["peer_target_select_cols_sql"],
        feature_npi_col=ctx["feature_npi_col"],
        feature_year_col=ctx["feature_year_col"],
        feature_provider_class_expr=ctx["feature_provider_class_expr"],
        feature_specialty_expr=ctx["feature_specialty_expr"],
        feature_taxonomy_expr=ctx["feature_taxonomy_expr"],
        feature_state_expr=ctx["feature_state_expr"],
        feature_zip_expr=ctx["feature_zip_expr"],
        years_filter=_years_filter_sql(ctx, f"f.{ctx['feature_year_col']}"),
        cost_bene_min_benes=COST_BENE_MIN_BENES,
        qpp_valid_pred=_valid_qpp_quality_sql("q.quality_score", qpp_attr_col, "q.final_score"),
        zip_members_cte=_zip_members_cte_sql(ctx),
        state_nat_union=_state_nat_cohort_expansion_sql(tuple(ctx["benchmark_modes"])),
        qpp_agg=_qpp_quantile_agg_sql("qpp_quality_valid", "qpp_rn", "qpp_cnt"),
        corr_sql=_safe_corr_sql("w_log_cost", "w_log_approp"),
        benchmark_mode_list_sql=ctx["benchmark_mode_list_sql"],
    )


def _cohort_sql_phase_4_peer_targets(ctx: dict[str, Any]) -> tuple[str, ...]:
    """Return transactional statements to rebuild Phase 4 peer targets idempotently."""
    schema = ctx["schema"]
    peer_target_table = ctx["peer_target_table"]
    statements: list[str] = []
    if "zip" in ctx["benchmark_modes"] and ctx["geo_zip_exists"]:
        statements.extend(_zip_ring_build_sql(ctx))
    statements.append(f"TRUNCATE TABLE {schema}.{peer_target_table}")
    statements.append(_peer_target_insert_sql(ctx))
    return tuple(statements)


def _est_zip_expansion_sql(ctx: dict[str, Any]) -> str:
    schema = ctx["schema"]
    zip_ring_table = ctx["zip_ring_table"]
    if "zip" in ctx["benchmark_modes"] and ctx["geo_zip_exists"]:
        return f"""
            SELECT
                obs.year, obs.benchmark_mode, 'zip'::varchar AS geography_scope,
                ('zip:' || zr.anchor_zip5)::varchar AS geography_value,
                'L1'::varchar AS cohort_level, obs.specialty, obs.taxonomy,
                ('class:' || obs.provider_class)::varchar AS procedure_bucket,
                obs.risk_ratio_point, obs.rr_cost, obs.rr_approp, obs.rr_effect
            FROM observed obs
            JOIN {schema}.{zip_ring_table} zr
              ON zr.year = obs.year
             AND zr.provider_class = obs.provider_class
             AND zr.specialty = obs.specialty
             AND zr.taxonomy = obs.taxonomy
             AND zr.neighbor_zip5 = obs.zip5
            WHERE obs.benchmark_mode = 'zip'
        """
    return """
        SELECT
            year, benchmark_mode, 'zip'::varchar AS geography_scope,
            ('zip:' || zip5)::varchar AS geography_value,
            'L1'::varchar AS cohort_level, specialty, taxonomy,
            ('class:' || provider_class)::varchar AS procedure_bucket,
            risk_ratio_point, rr_cost, rr_approp, rr_effect
        FROM observed
        WHERE FALSE
    """


_PRECOMPUTE_PEER_ESTIMATES_TEMPLATE = """
        WITH dom_pivot AS (
            SELECT
                npi,
                year,
                benchmark_mode,
                MAX(risk_ratio) FILTER (WHERE domain = 'cost' AND risk_ratio > 0.0)::float8 AS rr_cost,
                MAX(risk_ratio) FILTER (WHERE domain = 'appropriateness' AND risk_ratio > 0.0)::float8 AS rr_approp,
                MAX(risk_ratio) FILTER (WHERE domain = 'effectiveness' AND risk_ratio > 0.0)::float8 AS rr_effect
            FROM {schema}.{domain_table}
            WHERE {years_filter_d}
            GROUP BY npi, year, benchmark_mode
        ),
        observed AS (
            SELECT
                s.npi,
                s.year,
                s.benchmark_mode,
                {feature_provider_class_expr} AS provider_class,
                {feature_specialty_expr} AS specialty,
                {feature_taxonomy_expr} AS taxonomy,
                {feature_state_expr} AS state,
                {feature_zip_expr} AS zip5,
                s.risk_ratio_point::float8 AS risk_ratio_point,
                dp.rr_cost,
                dp.rr_approp,
                dp.rr_effect
            FROM {schema}.{score_table} s
            JOIN {schema}.{feature_table} f
              ON f.{feature_npi_col} = s.npi
             AND f.{feature_year_col} = s.year
            LEFT JOIN dom_pivot dp
              ON dp.npi = s.npi
             AND dp.year = s.year
             AND dp.benchmark_mode = s.benchmark_mode
            WHERE {years_filter_s}
              AND s.score_method IN ('direct', 'mixed')
              AND s.risk_ratio_point IS NOT NULL
              AND s.risk_ratio_point > 0.0
              AND s.risk_ratio_point <> 'NaN'::float8
        ),
        expanded AS (
            {zip_branch}
            UNION ALL
            SELECT
                year, benchmark_mode, 'state'::varchar, ('state:' || state)::varchar,
                'L1'::varchar, specialty, taxonomy, ('class:' || provider_class)::varchar,
                risk_ratio_point, rr_cost, rr_approp, rr_effect
            FROM observed
            WHERE benchmark_mode IN ('zip', 'state')
              AND state IS NOT NULL AND specialty <> 'unknown' AND taxonomy <> 'unknown'
            UNION ALL
            SELECT
                year, benchmark_mode, 'state'::varchar, ('state:' || state)::varchar,
                'L2'::varchar, specialty, 'all'::varchar, ('class:' || provider_class)::varchar,
                risk_ratio_point, rr_cost, rr_approp, rr_effect
            FROM observed
            WHERE benchmark_mode IN ('zip', 'state')
              AND state IS NOT NULL AND specialty <> 'unknown'
            UNION ALL
            SELECT
                year, benchmark_mode, 'national'::varchar, 'national'::varchar,
                'L1'::varchar, specialty, taxonomy, ('class:' || provider_class)::varchar,
                risk_ratio_point, rr_cost, rr_approp, rr_effect
            FROM observed
            WHERE specialty <> 'unknown' AND taxonomy <> 'unknown'
            UNION ALL
            SELECT
                year, benchmark_mode, 'national'::varchar, 'national'::varchar,
                'L2'::varchar, specialty, 'all'::varchar, ('class:' || provider_class)::varchar,
                risk_ratio_point, rr_cost, rr_approp, rr_effect
            FROM observed
            WHERE specialty <> 'unknown'
        ),
        agg_raw AS (
            SELECT
                year,
                benchmark_mode,
                geography_scope,
                geography_value,
                cohort_level,
                specialty,
                taxonomy,
                procedure_bucket,
                COUNT(*)::int AS est_peer_n,
                PERCENTILE_CONT(ARRAY[0.10, 0.25, 0.50, 0.75, 0.90]::float8[])
                    WITHIN GROUP (ORDER BY risk_ratio_point) AS rr_q,
                COUNT(rr_cost)::int AS cost_n,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY rr_cost)
                    FILTER (WHERE rr_cost IS NOT NULL) AS est_rr_cost_raw,
                COUNT(rr_approp)::int AS approp_n,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY rr_approp)
                    FILTER (WHERE rr_approp IS NOT NULL) AS est_rr_approp_raw,
                COUNT(rr_effect)::int AS effect_n,
                PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY rr_effect)
                    FILTER (WHERE rr_effect IS NOT NULL) AS est_rr_effect_raw
            FROM expanded
            GROUP BY
                year, benchmark_mode, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket
            HAVING COUNT(*) >= ({min_peer_case})
        ),
        agg AS (
            SELECT
                year,
                benchmark_mode,
                geography_scope,
                geography_value,
                cohort_level,
                specialty,
                taxonomy,
                procedure_bucket,
                est_peer_n,
                rr_q[3]::float8 AS est_rr_point,
                rr_q[1]::float8 AS est_rr_p10,
                rr_q[2]::float8 AS est_rr_p25,
                rr_q[4]::float8 AS est_rr_p75,
                rr_q[5]::float8 AS est_rr_p90,
                ROUND((100.0 / (1.0 + POWER(rr_q[3]::float8, {logistic_k})))::numeric, 2)::float8 AS est_score_0_100,
                CASE WHEN cost_n >= ({min_peer_case}) THEN est_rr_cost_raw::float8 ELSE NULL END AS est_rr_cost,
                CASE WHEN approp_n >= ({min_peer_case}) THEN est_rr_approp_raw::float8 ELSE NULL END AS est_rr_approp,
                CASE WHEN effect_n >= ({min_peer_case}) THEN est_rr_effect_raw::float8 ELSE NULL END AS est_rr_effect
            FROM agg_raw
        ),
        target_updates AS (
            SELECT
                t.year,
                t.benchmark_mode,
                t.geography_scope,
                t.geography_value,
                t.cohort_level,
                t.specialty_key,
                t.taxonomy_code,
                t.procedure_bucket,
                a.est_peer_n,
                a.est_rr_point,
                a.est_rr_p10,
                a.est_rr_p25,
                a.est_rr_p75,
                a.est_rr_p90,
                a.est_score_0_100,
                a.est_rr_cost,
                a.est_rr_approp,
                a.est_rr_effect
            FROM {schema}.{peer_target_table} t
            LEFT JOIN agg a
              ON a.year = t.year
             AND a.benchmark_mode = t.benchmark_mode
             AND a.geography_scope = t.geography_scope
             AND a.geography_value = t.geography_value
             AND a.cohort_level = t.cohort_level
             AND a.specialty = t.specialty_key
             AND a.taxonomy = t.taxonomy_code
             AND a.procedure_bucket = t.procedure_bucket
            WHERE {years_filter_t}
        )
        UPDATE {schema}.{peer_target_table} t
        SET
            est_peer_n = u.est_peer_n,
            est_rr_point = u.est_rr_point,
            est_rr_p10 = u.est_rr_p10,
            est_rr_p25 = u.est_rr_p25,
            est_rr_p75 = u.est_rr_p75,
            est_rr_p90 = u.est_rr_p90,
            est_score_0_100 = u.est_score_0_100,
            est_rr_cost = u.est_rr_cost,
            est_rr_approp = u.est_rr_approp,
            est_rr_effect = u.est_rr_effect
        FROM target_updates u
        WHERE t.year = u.year
          AND t.benchmark_mode = u.benchmark_mode
          AND t.geography_scope = u.geography_scope
          AND t.geography_value = u.geography_value
          AND t.cohort_level = u.cohort_level
          AND t.specialty_key = u.specialty_key
          AND t.taxonomy_code = u.taxonomy_code
          AND t.procedure_bucket = u.procedure_bucket
          AND (
              t.est_peer_n IS DISTINCT FROM u.est_peer_n
              OR t.est_rr_point IS DISTINCT FROM u.est_rr_point
              OR t.est_rr_p10 IS DISTINCT FROM u.est_rr_p10
              OR t.est_rr_p25 IS DISTINCT FROM u.est_rr_p25
              OR t.est_rr_p75 IS DISTINCT FROM u.est_rr_p75
              OR t.est_rr_p90 IS DISTINCT FROM u.est_rr_p90
              OR t.est_score_0_100 IS DISTINCT FROM u.est_score_0_100
              OR t.est_rr_cost IS DISTINCT FROM u.est_rr_cost
              OR t.est_rr_approp IS DISTINCT FROM u.est_rr_approp
              OR t.est_rr_effect IS DISTINCT FROM u.est_rr_effect
          );
    """


def _precompute_peer_estimates_sql(ctx: dict[str, Any]) -> str | None:
    """Phase 7b: populate O(1) predictive peer estimates with exact ZIP-ring reuse and stale clearing."""
    if not ctx.get("peer_target_has_est_cols"):
        return None
    min_peer_case = (
        f"CASE geography_scope"
        f" WHEN 'national' THEN {PROVIDER_QUALITY_NATIONAL_MIN_PEER_N}"
        f" WHEN 'state' THEN {PROVIDER_QUALITY_MIN_STATE_PEER_N}"
        f" ELSE {PROVIDER_QUALITY_ZIP_MIN_PEER_N} END"
    )
    return _PRECOMPUTE_PEER_ESTIMATES_TEMPLATE.format(
        schema=ctx["schema"],
        peer_target_table=ctx["peer_target_table"],
        feature_table=ctx["feature_table"],
        score_table=ctx["score_table"],
        domain_table=ctx["domain_table"],
        feature_npi_col=ctx["feature_npi_col"],
        feature_year_col=ctx["feature_year_col"],
        feature_provider_class_expr=ctx["feature_provider_class_expr"],
        feature_specialty_expr=ctx["feature_specialty_expr"],
        feature_taxonomy_expr=ctx["feature_taxonomy_expr"],
        feature_state_expr=ctx["feature_state_expr"],
        feature_zip_expr=ctx["feature_zip_expr"],
        years_filter_d=_years_filter_sql(ctx, "year"),
        years_filter_s=_years_filter_sql(ctx, "s.year"),
        years_filter_t=_years_filter_sql(ctx, "t.year"),
        min_peer_case=min_peer_case,
        zip_branch=_est_zip_expansion_sql(ctx),
        logistic_k=LOGISTIC_K,
    )
