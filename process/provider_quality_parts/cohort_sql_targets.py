# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Phase 4 peer-target and Phase 7b precomputed-estimate SQL builders for provider-quality v3.0."""

from __future__ import annotations

from typing import Any

from db.models import GeoZipLookup
from process.provider_quality_parts.cohort_sql_features import (
    _years_filter_sql,
)
from process.provider_quality_parts.cohort_sql_v41 import (
    _qpp_cost_quantile_agg_sql,
    _qpp_org_unit_expr,
    _valid_qpp_cost_sql_v41,
    _valid_qpp_quality_sql_v41,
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


_PROVIDER_WINSOR_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p4_provider_winsor ON COMMIT DROP AS
        WITH provider_raw AS (
            SELECT
                f.{feature_npi_col}::bigint AS npi,
                f.{feature_year_col}::int AS year,
                ({feature_provider_class_expr})::varchar AS provider_class,
                ({feature_specialty_expr})::varchar AS specialty,
                ({feature_taxonomy_expr})::varchar AS taxonomy,
                ({feature_state_expr})::varchar AS state,
                ({feature_zip_expr})::varchar AS zip5,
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
                END::float8 AS log_approp,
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
                END::float8 AS log_cost,
                CASE WHEN {qpp_valid_pred} THEN q.quality_score::float8 ELSE NULL END::float8 AS qpp_quality_valid,
                CASE WHEN {qpp_cost_valid_pred} THEN q.cost_score::float8 ELSE NULL END::float8 AS qpp_cost_valid,
                {qpp_org_unit_expr} AS qpp_org_unit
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
        )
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
            p.qpp_cost_valid,
            p.qpp_org_unit,
            b.cost_p01,
            b.cost_p99,
            b.approp_p01,
            b.approp_p99
        FROM provider_raw p
        LEFT JOIN specialty_bounds b
          ON b.year = p.year
         AND b.provider_class = p.provider_class
         AND b.specialty = p.specialty;
    """

_ZIP_CELLS_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p4_zip_cells ON COMMIT DROP AS
        WITH eligible_strata AS (
            SELECT year, provider_class, specialty, taxonomy
            FROM pg_temp.pq_p4_provider_winsor
            WHERE zip5 IS NOT NULL
              AND provider_class <> 'unknown'
              AND specialty <> 'unknown'
              AND taxonomy <> 'unknown'
            GROUP BY year, provider_class, specialty, taxonomy
            HAVING COUNT(w_log_cost) >= {zip_min_peer_n}
                OR COUNT(w_log_approp) >= {zip_min_peer_n}
                OR COUNT(qpp_quality_valid) >= {zip_min_peer_n}
        ),
        zip_coords AS (
            SELECT DISTINCT ON (LEFT(BTRIM(z.zip_code), 5))
                LEFT(BTRIM(z.zip_code), 5)::varchar AS zip5,
                z.latitude::float8 AS lat,
                z.longitude::float8 AS lon,
                SIN(RADIANS(z.latitude::float8))::float8 AS sin_lat,
                COS(RADIANS(z.latitude::float8))::float8 AS cos_lat,
                FLOOR(z.latitude::float8 / {lat_step})::int AS lat_bin,
                LEAST(
                    180.0,
                    ({max_radius} / (69.0 * GREATEST(COS(RADIANS(LEAST(ABS(z.latitude::float8) + {lat_step}, 85.0))), 0.087)))
                )::float8 AS lon_delta
            FROM {schema}.{geo_zip_table} z
            WHERE z.zip_code IS NOT NULL
              AND LENGTH(BTRIM(z.zip_code)) >= 5
              AND z.latitude IS NOT NULL AND z.longitude IS NOT NULL
            ORDER BY LEFT(BTRIM(z.zip_code), 5), z.population DESC NULLS LAST
        )
        SELECT
            pw.year,
            pw.provider_class,
            pw.specialty,
            pw.taxonomy,
            pw.zip5,
            zc.lat,
            zc.lon,
            zc.sin_lat,
            zc.cos_lat,
            zc.lat_bin,
            zc.lon_delta,
            COUNT(*)::int AS cell_n,
            COUNT(pw.w_log_cost)::int AS cell_n_cost,
            COUNT(pw.w_log_approp)::int AS cell_n_approp,
            COUNT(pw.qpp_quality_valid)::int AS cell_n_effect,
            SUM(pw.w_log_approp)::float8 AS sum_approp,
            SUM(pw.w_log_approp * pw.w_log_approp)::float8 AS sq_approp,
            SUM(pw.w_log_cost)::float8 AS sum_cost,
            SUM(pw.w_log_cost * pw.w_log_cost)::float8 AS sq_cost,
            COUNT(*) FILTER (WHERE pw.w_log_cost IS NOT NULL AND pw.w_log_approp IS NOT NULL)::int AS pair_n,
            SUM(pw.w_log_cost - COALESCE(pw.cost_p01, 0.0))
                FILTER (WHERE pw.w_log_cost IS NOT NULL AND pw.w_log_approp IS NOT NULL)::float8 AS pair_sx,
            SUM(pw.w_log_approp - COALESCE(pw.approp_p01, 0.0))
                FILTER (WHERE pw.w_log_cost IS NOT NULL AND pw.w_log_approp IS NOT NULL)::float8 AS pair_sy,
            SUM(POWER(pw.w_log_cost - COALESCE(pw.cost_p01, 0.0), 2))
                FILTER (WHERE pw.w_log_cost IS NOT NULL AND pw.w_log_approp IS NOT NULL)::float8 AS pair_sxx,
            SUM(POWER(pw.w_log_approp - COALESCE(pw.approp_p01, 0.0), 2))
                FILTER (WHERE pw.w_log_cost IS NOT NULL AND pw.w_log_approp IS NOT NULL)::float8 AS pair_syy,
            SUM((pw.w_log_cost - COALESCE(pw.cost_p01, 0.0)) * (pw.w_log_approp - COALESCE(pw.approp_p01, 0.0)))
                FILTER (WHERE pw.w_log_cost IS NOT NULL AND pw.w_log_approp IS NOT NULL)::float8 AS pair_sxy,
            MIN(pw.w_log_cost)
                FILTER (WHERE pw.w_log_cost IS NOT NULL AND pw.w_log_approp IS NOT NULL)::float8 AS pair_min_x,
            MAX(pw.w_log_cost)
                FILTER (WHERE pw.w_log_cost IS NOT NULL AND pw.w_log_approp IS NOT NULL)::float8 AS pair_max_x,
            MIN(pw.w_log_approp)
                FILTER (WHERE pw.w_log_cost IS NOT NULL AND pw.w_log_approp IS NOT NULL)::float8 AS pair_min_y,
            MAX(pw.w_log_approp)
                FILTER (WHERE pw.w_log_cost IS NOT NULL AND pw.w_log_approp IS NOT NULL)::float8 AS pair_max_y,
            MIN(pw.cost_p01)::float8 AS cost_p01,
            MAX(pw.cost_p99)::float8 AS cost_p99,
            MIN(pw.approp_p01)::float8 AS approp_p01,
            MAX(pw.approp_p99)::float8 AS approp_p99
        FROM pg_temp.pq_p4_provider_winsor pw
        JOIN eligible_strata es
          ON es.year = pw.year
         AND es.provider_class = pw.provider_class
         AND es.specialty = pw.specialty
         AND es.taxonomy = pw.taxonomy
        JOIN zip_coords zc ON zc.zip5 = pw.zip5
        GROUP BY
            pw.year, pw.provider_class, pw.specialty, pw.taxonomy, pw.zip5,
            zc.lat, zc.lon, zc.sin_lat, zc.cos_lat, zc.lat_bin, zc.lon_delta;
    """

_ZIP_CANDIDATE_PAIRS_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p4_candidate_pairs ON COMMIT DROP AS
        WITH lat_offsets(dlat) AS (VALUES (-1), (0), (1)),
        anchor_bands AS (
            SELECT
                a.year,
                a.provider_class,
                a.specialty,
                a.taxonomy,
                a.zip5 AS anchor_zip5,
                a.lat,
                a.lon,
                a.sin_lat,
                a.cos_lat,
                a.lon_delta,
                (a.lat_bin + o.dlat)::int AS target_lat_bin
            FROM pg_temp.pq_p4_zip_cells a
            CROSS JOIN lat_offsets o
            WHERE NOT (
                a.cell_n_cost >= {zip_min_with_self}
                AND a.cell_n_approp >= {zip_min_with_self}
                AND a.cell_n_effect >= {zip_min_with_self}
            )
        ),
        raw_pairs AS (
            SELECT
                ab.year, ab.provider_class, ab.specialty, ab.taxonomy,
                ab.anchor_zip5, b.zip5 AS neighbor_zip5,
                b.cell_n_cost, b.cell_n_approp, b.cell_n_effect,
                CASE
                    WHEN ab.anchor_zip5 = b.zip5 THEN 1.0::float8
                    ELSE LEAST(1.0, GREATEST(-1.0, ab.sin_lat * b.sin_lat + ab.cos_lat * b.cos_lat * COS(RADIANS(b.lon - ab.lon))))::float8
                END AS cos_dist
            FROM anchor_bands ab
            JOIN pg_temp.pq_p4_zip_cells b
              ON b.year = ab.year AND b.provider_class = ab.provider_class
             AND b.specialty = ab.specialty AND b.taxonomy = ab.taxonomy
             AND b.lat_bin = ab.target_lat_bin
             AND b.lon >= ab.lon - ab.lon_delta AND b.lon <= ab.lon + ab.lon_delta
             AND b.lat >= ab.lat - {lat_step} AND b.lat <= ab.lat + {lat_step}
            WHERE ab.lon_delta < 180.0
            UNION ALL
            SELECT
                ab.year, ab.provider_class, ab.specialty, ab.taxonomy,
                ab.anchor_zip5, b.zip5 AS neighbor_zip5,
                b.cell_n_cost, b.cell_n_approp, b.cell_n_effect,
                LEAST(1.0, GREATEST(-1.0, ab.sin_lat * b.sin_lat + ab.cos_lat * b.cos_lat * COS(RADIANS(b.lon - ab.lon))))::float8 AS cos_dist
            FROM anchor_bands ab
            JOIN pg_temp.pq_p4_zip_cells b
              ON b.year = ab.year AND b.provider_class = ab.provider_class
             AND b.specialty = ab.specialty AND b.taxonomy = ab.taxonomy
             AND b.lat_bin = ab.target_lat_bin
             AND b.lon <= ab.lon + ab.lon_delta - 360.0
             AND b.lon < ab.lon - ab.lon_delta
             AND b.lat >= ab.lat - {lat_step} AND b.lat <= ab.lat + {lat_step}
            WHERE ab.lon_delta < 180.0
              AND ab.lon >= 180.0 - ab.lon_delta
            UNION ALL
            SELECT
                ab.year, ab.provider_class, ab.specialty, ab.taxonomy,
                ab.anchor_zip5, b.zip5 AS neighbor_zip5,
                b.cell_n_cost, b.cell_n_approp, b.cell_n_effect,
                LEAST(1.0, GREATEST(-1.0, ab.sin_lat * b.sin_lat + ab.cos_lat * b.cos_lat * COS(RADIANS(b.lon - ab.lon))))::float8 AS cos_dist
            FROM anchor_bands ab
            JOIN pg_temp.pq_p4_zip_cells b
              ON b.year = ab.year AND b.provider_class = ab.provider_class
             AND b.specialty = ab.specialty AND b.taxonomy = ab.taxonomy
             AND b.lat_bin = ab.target_lat_bin
             AND b.lon >= ab.lon - ab.lon_delta + 360.0
             AND b.lon > ab.lon + ab.lon_delta
             AND b.lat >= ab.lat - {lat_step} AND b.lat <= ab.lat + {lat_step}
            WHERE ab.lon_delta < 180.0
              AND ab.lon <= -180.0 + ab.lon_delta
            UNION ALL
            SELECT
                ab.year, ab.provider_class, ab.specialty, ab.taxonomy,
                ab.anchor_zip5, b.zip5 AS neighbor_zip5,
                b.cell_n_cost, b.cell_n_approp, b.cell_n_effect,
                CASE
                    WHEN ab.anchor_zip5 = b.zip5 THEN 1.0::float8
                    ELSE LEAST(1.0, GREATEST(-1.0, ab.sin_lat * b.sin_lat + ab.cos_lat * b.cos_lat * COS(RADIANS(b.lon - ab.lon))))::float8
                END AS cos_dist
            FROM anchor_bands ab
            JOIN pg_temp.pq_p4_zip_cells b
              ON b.year = ab.year AND b.provider_class = ab.provider_class
             AND b.specialty = ab.specialty AND b.taxonomy = ab.taxonomy
             AND b.lat_bin = ab.target_lat_bin
             AND b.lat >= ab.lat - {lat_step} AND b.lat <= ab.lat + {lat_step}
            WHERE ab.lon_delta >= 180.0
        ),
        measured_pairs AS (
            SELECT
                year, provider_class, specialty, taxonomy, anchor_zip5, neighbor_zip5,
                cell_n_cost, cell_n_approp, cell_n_effect,
                CASE
                    WHEN anchor_zip5 = neighbor_zip5 THEN 0.0::float8
                    ELSE (3958.7613 * ACOS(cos_dist))::float8
                END AS dist_miles
            FROM raw_pairs
            WHERE anchor_zip5 = neighbor_zip5
               OR cos_dist >= (COS(LEAST(PI(), ({max_radius} / 3958.7613))) - 1e-12)
        )
        SELECT
            year, provider_class, specialty, taxonomy, anchor_zip5, neighbor_zip5,
            cell_n_cost, cell_n_approp, cell_n_effect,
            CASE
                WHEN anchor_zip5 = neighbor_zip5 THEN 0
                ELSE CEIL(dist_miles / {radius_step})::int
            END AS ring
        FROM measured_pairs
        WHERE anchor_zip5 = neighbor_zip5
           OR dist_miles <= {max_radius};
    """

_ZIP_RING_CREATE_SQL_TEMPLATE = """
        CREATE TABLE {schema}.{zip_ring_table} AS
        WITH exact_ready_anchors AS (
            SELECT
                year,
                provider_class,
                specialty,
                taxonomy,
                zip5 AS anchor_zip5,
                0::int AS selected_ring,
                zip5 AS neighbor_zip5
            FROM pg_temp.pq_p4_zip_cells
            WHERE cell_n_cost >= {zip_min_with_self}
              AND cell_n_approp >= {zip_min_with_self}
              AND cell_n_effect >= {zip_min_with_self}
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
            FROM pg_temp.pq_p4_candidate_pairs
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
            JOIN pg_temp.pq_p4_candidate_pairs cp
              ON cp.year = cr.year
             AND cp.provider_class = cr.provider_class
             AND cp.specialty = cr.specialty
             AND cp.taxonomy = cr.taxonomy
             AND cp.anchor_zip5 = cr.anchor_zip5
             AND cp.ring <= cr.selected_ring
        )
        SELECT * FROM exact_ready_anchors
        UNION ALL
        SELECT * FROM expanded_members;
    """

_ZIP_BASE_STATS_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p4_zip_base_stats ON COMMIT DROP AS
        WITH grouped AS (
            SELECT
                zr.year,
                zr.provider_class,
                zr.specialty,
                zr.taxonomy,
                zr.anchor_zip5,
                MIN(zr.selected_ring)::int AS selected_ring,
                SUM(zc.cell_n)::int AS peer_n,
                SUM(zc.cell_n_approp)::int AS peer_n_appropriateness,
                SUM(zc.cell_n_cost)::int AS peer_n_cost,
                SUM(zc.sum_approp)::float8 AS target_log_appropriateness_sum,
                SUM(zc.sq_approp)::float8 AS target_log_appropriateness_sq_sum,
                SUM(zc.sum_cost)::float8 AS target_log_cost_sum,
                SUM(zc.sq_cost)::float8 AS target_log_cost_sq_sum,
                COALESCE(SUM(zc.pair_n), 0)::int AS pair_n,
                COALESCE(SUM(zc.pair_sx), 0.0)::float8 AS pair_sx,
                COALESCE(SUM(zc.pair_sy), 0.0)::float8 AS pair_sy,
                COALESCE(SUM(zc.pair_sxx), 0.0)::float8 AS pair_sxx,
                COALESCE(SUM(zc.pair_syy), 0.0)::float8 AS pair_syy,
                COALESCE(SUM(zc.pair_sxy), 0.0)::float8 AS pair_sxy,
                MIN(zc.pair_min_x)::float8 AS pair_min_x,
                MAX(zc.pair_max_x)::float8 AS pair_max_x,
                MIN(zc.pair_min_y)::float8 AS pair_min_y,
                MAX(zc.pair_max_y)::float8 AS pair_max_y,
                MIN(zc.cost_p01)::float8 AS cost_p01,
                MAX(zc.cost_p99)::float8 AS cost_p99,
                MIN(zc.approp_p01)::float8 AS approp_p01,
                MAX(zc.approp_p99)::float8 AS approp_p99
            FROM {schema}.{zip_ring_table} zr
            JOIN pg_temp.pq_p4_zip_cells zc
              ON zc.year = zr.year
             AND zc.provider_class = zr.provider_class
             AND zc.specialty = zr.specialty
             AND zc.taxonomy = zr.taxonomy
             AND zc.zip5 = zr.neighbor_zip5
            GROUP BY zr.year, zr.provider_class, zr.specialty, zr.taxonomy, zr.anchor_zip5
        ),
        with_var AS (
            SELECT
                g.*,
                GREATEST(0.0, (g.pair_n::float8 * g.pair_sxx) - (g.pair_sx * g.pair_sx))::float8 AS var_x,
                GREATEST(0.0, (g.pair_n::float8 * g.pair_syy) - (g.pair_sy * g.pair_sy))::float8 AS var_y,
                ((g.pair_n::float8 * g.pair_sxy) - (g.pair_sx * g.pair_sy))::float8 AS cov_xy
            FROM grouped g
        )
        SELECT
            ROW_NUMBER() OVER (ORDER BY year, provider_class, specialty, taxonomy, anchor_zip5)::int AS anchor_id,
            year,
            provider_class,
            specialty,
            taxonomy,
            anchor_zip5,
            selected_ring,
            peer_n,
            peer_n_appropriateness,
            peer_n_cost,
            target_log_appropriateness_sum,
            target_log_appropriateness_sq_sum,
            target_log_cost_sum,
            target_log_cost_sq_sum,
            LEAST(
                {max_cost_approp_corr},
                GREATEST(
                    0.0,
                    CASE
                        WHEN pair_n >= 10
                         AND pair_min_x < pair_max_x
                         AND pair_min_y < pair_max_y
                         AND var_x > 0.0
                         AND var_y > 0.0
                        THEN cov_xy / SQRT(var_x * var_y)
                        ELSE {default_cost_approp_corr}
                    END
                )
            )::float8 AS cov_cost_approp,
            cost_p01,
            cost_p99,
            approp_p01,
            approp_p99
        FROM with_var;
    """

_ZIP_QPP_STATS_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p4_zip_qpp_stats ON COMMIT DROP AS
        WITH zip_qpp_org AS (
            SELECT DISTINCT
                zb.anchor_id,
                q.qpp_org_unit,
                q.qpp_quality_valid::float8 AS org_qpp_val
            FROM {schema}.{zip_ring_table} zr
            JOIN pg_temp.pq_p4_zip_base_stats zb
              ON zb.year = zr.year
             AND zb.provider_class = zr.provider_class
             AND zb.specialty = zr.specialty
             AND zb.taxonomy = zr.taxonomy
             AND zb.anchor_zip5 = zr.anchor_zip5
            JOIN pg_temp.pq_p4_pw_qpp q
              ON q.year = zr.year
             AND q.provider_class = zr.provider_class
             AND q.specialty = zr.specialty
             AND q.taxonomy = zr.taxonomy
             AND q.zip5 = zr.neighbor_zip5
            WHERE q.qpp_quality_valid IS NOT NULL
        ),
        zip_qpp_ranked AS (
            SELECT
                anchor_id,
                org_qpp_val AS qpp_quality_valid,
                ROW_NUMBER() OVER (PARTITION BY anchor_id ORDER BY org_qpp_val ASC, qpp_org_unit ASC)::int AS qpp_rn,
                COUNT(*) OVER (PARTITION BY anchor_id)::int AS qpp_cnt
            FROM zip_qpp_org
        ),
        zip_qpp_qual_agg AS (
            SELECT anchor_id, COUNT(*)::int AS peer_n_effectiveness, {qpp_agg}
            FROM zip_qpp_ranked
            GROUP BY anchor_id
        ),
        zip_qpp_cost_org AS (
            SELECT DISTINCT
                zb.anchor_id,
                q.qpp_org_unit,
                q.qpp_cost_valid::float8 AS org_qpp_cost
            FROM {schema}.{zip_ring_table} zr
            JOIN pg_temp.pq_p4_zip_base_stats zb
              ON zb.year = zr.year
             AND zb.provider_class = zr.provider_class
             AND zb.specialty = zr.specialty
             AND zb.taxonomy = zr.taxonomy
             AND zb.anchor_zip5 = zr.anchor_zip5
            JOIN pg_temp.pq_p4_pw_qpp q
              ON q.year = zr.year
             AND q.provider_class = zr.provider_class
             AND q.specialty = zr.specialty
             AND q.taxonomy = zr.taxonomy
             AND q.zip5 = zr.neighbor_zip5
            WHERE q.qpp_cost_valid IS NOT NULL
        ),
        zip_qpp_cost_ranked AS (
            SELECT
                anchor_id,
                org_qpp_cost AS qpp_cost_valid,
                ROW_NUMBER() OVER (PARTITION BY anchor_id ORDER BY org_qpp_cost ASC, qpp_org_unit ASC)::int AS qpp_cost_rn,
                COUNT(*) OVER (PARTITION BY anchor_id)::int AS qpp_cost_cnt
            FROM zip_qpp_cost_org
        ),
        zip_qpp_cost_agg AS (
            SELECT anchor_id, COUNT(*)::int AS peer_n_qpp_cost, {qpp_cost_agg}
            FROM zip_qpp_cost_ranked
            GROUP BY anchor_id
        )
        SELECT
            COALESCE(qa.anchor_id, qc.anchor_id)::int AS anchor_id,
            COALESCE(qa.peer_n_effectiveness, 0)::int AS peer_n_effectiveness,
            qa.qpp_q25, qa.qpp_q50, qa.qpp_q75,
            qa.qpp_q25_0, qa.qpp_q25_1, qa.qpp_q25_2,
            qa.qpp_q50_0, qa.qpp_q50_1, qa.qpp_q50_2,
            qa.qpp_q75_0, qa.qpp_q75_1, qa.qpp_q75_2,
            COALESCE(qc.peer_n_qpp_cost, 0)::int AS peer_n_qpp_cost,
            qc.qpp_cost_q25, qc.qpp_cost_q50, qc.qpp_cost_q75,
            qc.qpp_cost_q25_0, qc.qpp_cost_q25_1, qc.qpp_cost_q25_2,
            qc.qpp_cost_q50_0, qc.qpp_cost_q50_1, qc.qpp_cost_q50_2,
            qc.qpp_cost_q75_0, qc.qpp_cost_q75_1, qc.qpp_cost_q75_2
        FROM zip_qpp_qual_agg qa
        FULL OUTER JOIN zip_qpp_cost_agg qc ON qc.anchor_id = qa.anchor_id;
    """


def _provider_winsor_temp_statements(ctx: dict[str, Any]) -> tuple[str, ...]:
    """Materialize and analyze winsorized provider inputs once for Phase 4."""
    qpp_attr_col = "q.attribution_type" if ctx.get("qpp_has_attribution_cols") else "'unknown'::varchar"
    qpp_org_col = "q.org_pac_id" if ctx.get("qpp_has_org_cols") else "NULL::varchar"
    feature_cost_expr = "f.cost_med_per_bene"
    feature_cost_bene_expr = (
        "COALESCE(f.cost_effective_bene_n, f.effective_bene_n)"
        if ctx.get("feature_has_v41_cost_bene")
        else "f.effective_bene_n"
    )
    create_sql = _PROVIDER_WINSOR_TEMP_SQL_TEMPLATE.format(
        schema=ctx["schema"],
        feature_table=ctx["feature_table"],
        qpp_table=ctx["qpp_table"],
        feature_npi_col=ctx["feature_npi_col"],
        feature_year_col=ctx["feature_year_col"],
        feature_provider_class_expr=ctx["feature_provider_class_expr"],
        feature_specialty_expr=ctx["feature_specialty_expr"],
        feature_taxonomy_expr=ctx["feature_taxonomy_expr"],
        feature_state_expr=ctx["feature_state_expr"],
        feature_zip_expr=ctx["feature_zip_expr"],
        feature_cost_expr=feature_cost_expr,
        feature_cost_bene_expr=feature_cost_bene_expr,
        years_filter=_years_filter_sql(ctx, f"f.{ctx['feature_year_col']}"),
        cost_bene_min_benes=COST_BENE_MIN_BENES,
        qpp_valid_pred=_valid_qpp_quality_sql_v41("q.quality_score", qpp_attr_col, "q.final_score", "q.cost_score"),
        qpp_cost_valid_pred=_valid_qpp_cost_sql_v41("q.cost_score"),
        qpp_org_unit_expr=_qpp_org_unit_expr(
            f"f.{ctx['feature_npi_col']}",
            qpp_attr_col,
            f"COALESCE(f.resolved_org_pac_id, {qpp_org_col})" if ctx.get("feature_has_v50_org_cols") else qpp_org_col,
            "q.reporting_org_count" if ctx.get("qpp_has_attribution_cols") else None,
            "q.reporting_row_count" if ctx.get("qpp_has_attribution_cols") else None,
            aco_id_expr="f.resolved_aco_id" if ctx.get("feature_has_v50_org_cols") else None,
        ),
    )
    return (
        "DROP TABLE IF EXISTS pg_temp.pq_p4_provider_winsor;",
        create_sql,
        "ANALYZE pg_temp.pq_p4_provider_winsor;",
    )


def _zip_ring_build_sql(ctx: dict[str, Any]) -> tuple[str, ...]:
    """Build analyzed spatial ZIP cells, candidate pairs, run-scoped ZIP rings, and ZIP target stats."""
    schema = ctx["schema"]
    zip_ring_table = ctx["zip_ring_table"]
    max_radius = float(PROVIDER_QUALITY_ZIP_MAX_RADIUS_MILES)
    radius_step = max(float(PROVIDER_QUALITY_ZIP_RADIUS_STEP_MILES), 1.0)
    lat_step = max(max_radius / 69.0, 0.05)
    zip_param_map = {
        "schema": schema,
        "zip_ring_table": zip_ring_table,
        "geo_zip_table": GeoZipLookup.__tablename__,
        "zip_min_peer_n": PROVIDER_QUALITY_ZIP_MIN_PEER_N,
        "zip_min_with_self": PROVIDER_QUALITY_ZIP_MIN_PEER_N + 1,
        "max_radius": max_radius,
        "radius_step": radius_step,
        "lat_step": lat_step,
        "max_cost_approp_corr": MAX_COST_APPROP_CORR,
        "default_cost_approp_corr": DEFAULT_COST_APPROP_CORR,
        "qpp_agg": _qpp_quantile_agg_sql("qpp_quality_valid", "qpp_rn", "qpp_cnt"),
        "qpp_cost_agg": _qpp_cost_quantile_agg_sql("qpp_cost_valid", "qpp_cost_rn", "qpp_cost_cnt"),
    }
    index_name = _index_name_for_table(zip_ring_table, f"{zip_ring_table}_lookup_idx")
    pw_qpp_sql = """
        CREATE TEMP TABLE pq_p4_pw_qpp ON COMMIT DROP AS
        SELECT year, provider_class, specialty, taxonomy, zip5, npi, qpp_org_unit, qpp_quality_valid, qpp_cost_valid
        FROM pg_temp.pq_p4_provider_winsor
        WHERE (qpp_quality_valid IS NOT NULL OR qpp_cost_valid IS NOT NULL)
          AND zip5 IS NOT NULL;
    """
    return (
        "DROP TABLE IF EXISTS pg_temp.pq_p4_zip_cells;",
        _ZIP_CELLS_TEMP_SQL_TEMPLATE.format(**zip_param_map),
        "CREATE INDEX pq_p4_zip_cells_spatial_idx ON pg_temp.pq_p4_zip_cells (year, provider_class, specialty, taxonomy, lat_bin, lon);",
        "CREATE INDEX pq_p4_zip_cells_zip_idx ON pg_temp.pq_p4_zip_cells (year, provider_class, specialty, taxonomy, zip5);",
        "ANALYZE pg_temp.pq_p4_zip_cells;",
        "DROP TABLE IF EXISTS pg_temp.pq_p4_candidate_pairs;",
        _ZIP_CANDIDATE_PAIRS_TEMP_SQL_TEMPLATE.format(**zip_param_map),
        "ANALYZE pg_temp.pq_p4_candidate_pairs;",
        f"DROP TABLE IF EXISTS {schema}.{zip_ring_table};",
        _ZIP_RING_CREATE_SQL_TEMPLATE.format(**zip_param_map),
        f"CREATE INDEX {index_name} ON {schema}.{zip_ring_table} (year, provider_class, specialty, taxonomy, neighbor_zip5);",
        f"ANALYZE {schema}.{zip_ring_table};",
        "DROP TABLE IF EXISTS pg_temp.pq_p4_candidate_pairs;",
        "DROP TABLE IF EXISTS pg_temp.pq_p4_zip_base_stats;",
        _ZIP_BASE_STATS_TEMP_SQL_TEMPLATE.format(**zip_param_map),
        "CREATE UNIQUE INDEX pq_p4_zip_base_stats_key_idx ON pg_temp.pq_p4_zip_base_stats (year, provider_class, specialty, taxonomy, anchor_zip5);",
        "ALTER TABLE pg_temp.pq_p4_zip_base_stats ADD PRIMARY KEY (anchor_id);",
        "ANALYZE pg_temp.pq_p4_zip_base_stats;",
        "DROP TABLE IF EXISTS pg_temp.pq_p4_zip_cells;",
        "DROP TABLE IF EXISTS pg_temp.pq_p4_pw_qpp;",
        pw_qpp_sql,
        "CREATE INDEX pq_p4_pw_qpp_zip_idx ON pg_temp.pq_p4_pw_qpp (year, provider_class, specialty, taxonomy, zip5);",
        "ANALYZE pg_temp.pq_p4_pw_qpp;",
        "DROP TABLE IF EXISTS pg_temp.pq_p4_zip_qpp_stats;",
        _ZIP_QPP_STATS_TEMP_SQL_TEMPLATE.format(**zip_param_map),
        "ALTER TABLE pg_temp.pq_p4_zip_qpp_stats ADD PRIMARY KEY (anchor_id);",
        "ANALYZE pg_temp.pq_p4_zip_qpp_stats;",
        "DROP TABLE IF EXISTS pg_temp.pq_p4_pw_qpp;",
    )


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
                    npi, qpp_org_unit, w_log_approp, w_log_cost, qpp_quality_valid, qpp_cost_valid,
                    cost_p01, cost_p99, approp_p01, approp_p99
                FROM pg_temp.pq_p4_provider_winsor
                WHERE state IS NOT NULL AND specialty <> 'unknown' AND taxonomy <> 'unknown'
                """,
                """
                SELECT
                    year, provider_class, 'state'::varchar AS geography_scope,
                    ('state:' || state)::varchar AS geography_value,
                    'L2'::varchar AS cohort_level, specialty, 'all'::varchar AS taxonomy,
                    ('class:' || provider_class)::varchar AS procedure_bucket,
                    npi, qpp_org_unit, w_log_approp, w_log_cost, qpp_quality_valid, qpp_cost_valid,
                    cost_p01, cost_p99, approp_p01, approp_p99
                FROM pg_temp.pq_p4_provider_winsor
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
                npi, qpp_org_unit, w_log_approp, w_log_cost, qpp_quality_valid, qpp_cost_valid,
                cost_p01, cost_p99, approp_p01, approp_p99
            FROM pg_temp.pq_p4_provider_winsor
            WHERE specialty <> 'unknown' AND taxonomy <> 'unknown'
            """,
            """
            SELECT
                year, provider_class, 'national'::varchar AS geography_scope,
                'national'::varchar AS geography_value,
                'L2'::varchar AS cohort_level, specialty, 'all'::varchar AS taxonomy,
                ('class:' || provider_class)::varchar AS procedure_bucket,
                npi, qpp_org_unit, w_log_approp, w_log_cost, qpp_quality_valid, qpp_cost_valid,
                cost_p01, cost_p99, approp_p01, approp_p99
            FROM pg_temp.pq_p4_provider_winsor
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
                NULL::float8 AS qpp_q75_0, NULL::float8 AS qpp_q75_1, NULL::float8 AS qpp_q75_2,
                NULL::int AS peer_n_qpp_cost, NULL::float8 AS target_qpp_cost_iqr,
                NULL::float8 AS qpp_cost_q25_0, NULL::float8 AS qpp_cost_q25_1, NULL::float8 AS qpp_cost_q25_2,
                NULL::float8 AS qpp_cost_q50_0, NULL::float8 AS qpp_cost_q50_1, NULL::float8 AS qpp_cost_q50_2,
                NULL::float8 AS qpp_cost_q75_0, NULL::float8 AS qpp_cost_q75_1, NULL::float8 AS qpp_cost_q75_2
            WHERE FALSE
        ),
        """

_ZIP_MEMBERS_CTE_TEMPLATE = """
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
                zq.qpp_cost_q50::float8 AS target_qpp_cost,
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
                zq.qpp_q75_2,
                COALESCE(zq.peer_n_qpp_cost, 0)::int AS peer_n_qpp_cost,
                GREATEST(0.0, COALESCE(zq.qpp_cost_q75 - zq.qpp_cost_q25, 0.0))::float8 AS target_qpp_cost_iqr,
                zq.qpp_cost_q25_0, zq.qpp_cost_q25_1, zq.qpp_cost_q25_2,
                zq.qpp_cost_q50_0, zq.qpp_cost_q50_1, zq.qpp_cost_q50_2,
                zq.qpp_cost_q75_0, zq.qpp_cost_q75_1, zq.qpp_cost_q75_2
            FROM pg_temp.pq_p4_zip_base_stats zb
            LEFT JOIN pg_temp.pq_p4_zip_qpp_stats zq
              ON zq.anchor_id = zb.anchor_id
        ),
    """


def _zip_members_cte_sql(ctx: dict[str, Any]) -> str:
    """Render ZIP-level peer target CTE backed by analyzed Phase 4 temp stats tables."""
    if "zip" not in ctx["benchmark_modes"] or not ctx["geo_zip_exists"]:
        return _EMPTY_ZIP_TARGETS_CTE
    return _ZIP_MEMBERS_CTE_TEMPLATE


_PEER_TARGET_INSERT_SQL_TEMPLATE = """
        INSERT INTO {schema}.{peer_target_table} ({peer_target_insert_cols_sql})
        WITH
        {zip_members_cte}
        state_nat_expanded AS (
            {state_nat_union}
        ),
        state_nat_qpp_org AS (
            SELECT DISTINCT
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket, qpp_org_unit,
                qpp_quality_valid::float8 AS qpp_quality_valid
            FROM state_nat_expanded
            WHERE qpp_quality_valid IS NOT NULL
        ),
        state_nat_qpp_ranked AS (
            SELECT
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket,
                qpp_quality_valid,
                ROW_NUMBER() OVER (
                    PARTITION BY year, provider_class, geography_scope, geography_value,
                                 cohort_level, specialty, taxonomy, procedure_bucket
                    ORDER BY qpp_quality_valid ASC, qpp_org_unit ASC
                )::int AS qpp_rn,
                COUNT(*) OVER (
                    PARTITION BY year, provider_class, geography_scope, geography_value,
                                 cohort_level, specialty, taxonomy, procedure_bucket
                )::int AS qpp_cnt
            FROM state_nat_qpp_org
        ),
        state_nat_qpp_stats AS MATERIALIZED (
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
        state_nat_qpp_cost_org AS (
            SELECT DISTINCT
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket, qpp_org_unit,
                qpp_cost_valid::float8 AS qpp_cost_valid
            FROM state_nat_expanded
            WHERE qpp_cost_valid IS NOT NULL
        ),
        state_nat_qpp_cost_ranked AS (
            SELECT
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket,
                qpp_cost_valid,
                ROW_NUMBER() OVER (
                    PARTITION BY year, provider_class, geography_scope, geography_value,
                                 cohort_level, specialty, taxonomy, procedure_bucket
                    ORDER BY qpp_cost_valid ASC, qpp_org_unit ASC
                )::int AS qpp_cost_rn,
                COUNT(*) OVER (
                    PARTITION BY year, provider_class, geography_scope, geography_value,
                                 cohort_level, specialty, taxonomy, procedure_bucket
                )::int AS qpp_cost_cnt
            FROM state_nat_qpp_cost_org
        ),
        state_nat_qpp_cost_stats AS MATERIALIZED (
            SELECT
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket,
                COUNT(*)::int AS peer_n_qpp_cost,
                {qpp_cost_agg}
            FROM state_nat_qpp_cost_ranked
            GROUP BY
                year, provider_class, geography_scope, geography_value,
                cohort_level, specialty, taxonomy, procedure_bucket
        ),
        state_nat_base AS MATERIALIZED (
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
                sqc.qpp_cost_q50::float8 AS target_qpp_cost,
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
                sq.qpp_q75_2,
                COALESCE(sqc.peer_n_qpp_cost, 0)::int AS peer_n_qpp_cost,
                GREATEST(0.0, COALESCE(sqc.qpp_cost_q75 - sqc.qpp_cost_q25, 0.0))::float8 AS target_qpp_cost_iqr,
                sqc.qpp_cost_q25_0, sqc.qpp_cost_q25_1, sqc.qpp_cost_q25_2,
                sqc.qpp_cost_q50_0, sqc.qpp_cost_q50_1, sqc.qpp_cost_q50_2,
                sqc.qpp_cost_q75_0, sqc.qpp_cost_q75_1, sqc.qpp_cost_q75_2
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
            LEFT JOIN state_nat_qpp_cost_stats sqc
              ON sqc.year = sb.year
             AND sqc.provider_class = sb.provider_class
             AND sqc.geography_scope = sb.geography_scope
             AND sqc.geography_value = sb.geography_value
             AND sqc.cohort_level = sb.cohort_level
             AND sqc.specialty = sb.specialty
             AND sqc.taxonomy = sb.taxonomy
             AND sqc.procedure_bucket = sb.procedure_bucket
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
                c.peer_n_qpp_cost,
                c.target_qpp_cost_iqr,
                c.qpp_cost_q25_0, c.qpp_cost_q25_1, c.qpp_cost_q25_2,
                c.qpp_cost_q50_0, c.qpp_cost_q50_1, c.qpp_cost_q50_2,
                c.qpp_cost_q75_0, c.qpp_cost_q75_1, c.qpp_cost_q75_2,
                'claims_pricing_v41'::varchar AS source,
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
    """Render Phase 4 peer-target INSERT SQL from analyzed temp tables and state/national rollups."""
    return _PEER_TARGET_INSERT_SQL_TEMPLATE.format(
        schema=ctx["schema"],
        peer_target_table=ctx["peer_target_table"],
        peer_target_insert_cols_sql=ctx["peer_target_insert_cols_sql"],
        peer_target_select_cols_sql=ctx["peer_target_select_cols_sql"],
        zip_members_cte=_zip_members_cte_sql(ctx),
        state_nat_union=_state_nat_cohort_expansion_sql(tuple(ctx["benchmark_modes"])),
        qpp_agg=_qpp_quantile_agg_sql("qpp_quality_valid", "qpp_rn", "qpp_cnt"),
        qpp_cost_agg=_qpp_cost_quantile_agg_sql("qpp_cost_valid", "qpp_cost_rn", "qpp_cost_cnt"),
        corr_sql=_safe_corr_sql("w_log_cost", "w_log_approp"),
        benchmark_mode_list_sql=ctx["benchmark_mode_list_sql"],
    )


def _cohort_sql_phase_4_peer_targets(ctx: dict[str, Any]) -> tuple[str, ...]:
    """Return transactional statements to rebuild Phase 4 peer targets via analyzed temp tables."""
    schema = ctx["schema"]
    peer_target_table = ctx["peer_target_table"]
    statements: list[str] = list(_provider_winsor_temp_statements(ctx))
    if "zip" in ctx["benchmark_modes"] and ctx["geo_zip_exists"]:
        statements.extend(_zip_ring_build_sql(ctx))
    statements.append(f"TRUNCATE TABLE {schema}.{peer_target_table};")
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
            FROM pg_temp.pq_p7b_observed obs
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
        FROM pg_temp.pq_p7b_observed
        WHERE FALSE
    """


_PRECOMPUTE_OBSERVED_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p7b_observed ON COMMIT DROP AS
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
        )
        SELECT
            s.npi::bigint AS npi,
            s.year::int AS year,
            s.benchmark_mode::varchar AS benchmark_mode,
            ({feature_provider_class_expr})::varchar AS provider_class,
            ({feature_specialty_expr})::varchar AS specialty,
            ({feature_taxonomy_expr})::varchar AS taxonomy,
            ({feature_state_expr})::varchar AS state,
            ({feature_zip_expr})::varchar AS zip5,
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
          AND s.risk_ratio_point <> 'NaN'::float8;
    """

_PRECOMPUTE_AGG_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p7b_agg ON COMMIT DROP AS
        WITH expanded AS (
            {zip_branch}
            UNION ALL
            SELECT
                year, benchmark_mode, 'state'::varchar, ('state:' || state)::varchar,
                'L1'::varchar, specialty, taxonomy, ('class:' || provider_class)::varchar,
                risk_ratio_point, rr_cost, rr_approp, rr_effect
            FROM pg_temp.pq_p7b_observed
            WHERE benchmark_mode IN ('zip', 'state')
              AND state IS NOT NULL AND specialty <> 'unknown' AND taxonomy <> 'unknown'
            UNION ALL
            SELECT
                year, benchmark_mode, 'state'::varchar, ('state:' || state)::varchar,
                'L2'::varchar, specialty, 'all'::varchar, ('class:' || provider_class)::varchar,
                risk_ratio_point, rr_cost, rr_approp, rr_effect
            FROM pg_temp.pq_p7b_observed
            WHERE benchmark_mode IN ('zip', 'state')
              AND state IS NOT NULL AND specialty <> 'unknown'
            UNION ALL
            SELECT
                year, benchmark_mode, 'national'::varchar, 'national'::varchar,
                'L1'::varchar, specialty, taxonomy, ('class:' || provider_class)::varchar,
                risk_ratio_point, rr_cost, rr_approp, rr_effect
            FROM pg_temp.pq_p7b_observed
            WHERE specialty <> 'unknown' AND taxonomy <> 'unknown'
            UNION ALL
            SELECT
                year, benchmark_mode, 'national'::varchar, 'national'::varchar,
                'L2'::varchar, specialty, 'all'::varchar, ('class:' || provider_class)::varchar,
                risk_ratio_point, rr_cost, rr_approp, rr_effect
            FROM pg_temp.pq_p7b_observed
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
        )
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
        FROM agg_raw;
    """

_PRECOMPUTE_UPDATE_MATCHED_SQL_TEMPLATE = """
        UPDATE {schema}.{peer_target_table} t
        SET
            est_peer_n = a.est_peer_n,
            est_rr_point = a.est_rr_point,
            est_rr_p10 = a.est_rr_p10,
            est_rr_p25 = a.est_rr_p25,
            est_rr_p75 = a.est_rr_p75,
            est_rr_p90 = a.est_rr_p90,
            est_score_0_100 = a.est_score_0_100,
            est_rr_cost = a.est_rr_cost,
            est_rr_approp = a.est_rr_approp,
            est_rr_effect = a.est_rr_effect
        FROM pg_temp.pq_p7b_agg a
        WHERE {years_filter_t}
          AND t.year = a.year
          AND t.benchmark_mode = a.benchmark_mode
          AND t.geography_scope = a.geography_scope
          AND t.geography_value = a.geography_value
          AND t.cohort_level = a.cohort_level
          AND t.specialty_key = a.specialty
          AND t.taxonomy_code = a.taxonomy
          AND t.procedure_bucket = a.procedure_bucket
          AND (
              t.est_peer_n IS DISTINCT FROM a.est_peer_n
              OR t.est_rr_point IS DISTINCT FROM a.est_rr_point
              OR t.est_rr_p10 IS DISTINCT FROM a.est_rr_p10
              OR t.est_rr_p25 IS DISTINCT FROM a.est_rr_p25
              OR t.est_rr_p75 IS DISTINCT FROM a.est_rr_p75
              OR t.est_rr_p90 IS DISTINCT FROM a.est_rr_p90
              OR t.est_score_0_100 IS DISTINCT FROM a.est_score_0_100
              OR t.est_rr_cost IS DISTINCT FROM a.est_rr_cost
              OR t.est_rr_approp IS DISTINCT FROM a.est_rr_approp
              OR t.est_rr_effect IS DISTINCT FROM a.est_rr_effect
          );
    """

_PRECOMPUTE_CLEAR_STALE_SQL_TEMPLATE = """
        UPDATE {schema}.{peer_target_table} t
        SET
            est_peer_n = NULL,
            est_rr_point = NULL,
            est_rr_p10 = NULL,
            est_rr_p25 = NULL,
            est_rr_p75 = NULL,
            est_rr_p90 = NULL,
            est_score_0_100 = NULL,
            est_rr_cost = NULL,
            est_rr_approp = NULL,
            est_rr_effect = NULL
        WHERE {years_filter_t}
          AND (
              t.est_peer_n IS NOT NULL
              OR t.est_rr_point IS NOT NULL
              OR t.est_rr_p10 IS NOT NULL
              OR t.est_rr_p25 IS NOT NULL
              OR t.est_rr_p75 IS NOT NULL
              OR t.est_rr_p90 IS NOT NULL
              OR t.est_score_0_100 IS NOT NULL
              OR t.est_rr_cost IS NOT NULL
              OR t.est_rr_approp IS NOT NULL
              OR t.est_rr_effect IS NOT NULL
          )
          AND NOT EXISTS (
              SELECT 1
              FROM pg_temp.pq_p7b_agg a
              WHERE a.year = t.year
                AND a.benchmark_mode = t.benchmark_mode
                AND a.geography_scope = t.geography_scope
                AND a.geography_value = t.geography_value
                AND a.cohort_level = t.cohort_level
                AND a.specialty = t.specialty_key
                AND a.taxonomy = t.taxonomy_code
                AND a.procedure_bucket = t.procedure_bucket
          );
    """


def _precompute_peer_estimates_sql(ctx: dict[str, Any]) -> tuple[str, ...] | None:
    """Phase 7b: populate O(1) predictive peer estimates via analyzed temp tables and stale clearing."""
    if not ctx.get("peer_target_has_est_cols"):
        return None
    min_peer_case = (
        f"CASE geography_scope"
        f" WHEN 'national' THEN {PROVIDER_QUALITY_NATIONAL_MIN_PEER_N}"
        f" WHEN 'state' THEN {PROVIDER_QUALITY_MIN_STATE_PEER_N}"
        f" ELSE {PROVIDER_QUALITY_ZIP_MIN_PEER_N} END"
    )
    est_param_map = {
        "schema": ctx["schema"],
        "peer_target_table": ctx["peer_target_table"],
        "feature_table": ctx["feature_table"],
        "score_table": ctx["score_table"],
        "domain_table": ctx["domain_table"],
        "feature_npi_col": ctx["feature_npi_col"],
        "feature_year_col": ctx["feature_year_col"],
        "feature_provider_class_expr": ctx["feature_provider_class_expr"],
        "feature_specialty_expr": ctx["feature_specialty_expr"],
        "feature_taxonomy_expr": ctx["feature_taxonomy_expr"],
        "feature_state_expr": ctx["feature_state_expr"],
        "feature_zip_expr": ctx["feature_zip_expr"],
        "years_filter_d": _years_filter_sql(ctx, "year"),
        "years_filter_s": _years_filter_sql(ctx, "s.year"),
        "years_filter_t": _years_filter_sql(ctx, "t.year"),
        "min_peer_case": min_peer_case,
        "zip_branch": _est_zip_expansion_sql(ctx),
        "logistic_k": LOGISTIC_K,
    }
    return (
        "DROP TABLE IF EXISTS pg_temp.pq_p7b_observed;",
        _PRECOMPUTE_OBSERVED_TEMP_SQL_TEMPLATE.format(**est_param_map),
        "CREATE INDEX pq_p7b_observed_zip_idx ON pg_temp.pq_p7b_observed (year, provider_class, specialty, taxonomy, zip5);",
        "ANALYZE pg_temp.pq_p7b_observed;",
        "DROP TABLE IF EXISTS pg_temp.pq_p7b_agg;",
        _PRECOMPUTE_AGG_TEMP_SQL_TEMPLATE.format(**est_param_map),
        "CREATE UNIQUE INDEX pq_p7b_agg_pk_idx ON pg_temp.pq_p7b_agg (year, benchmark_mode, geography_scope, geography_value, cohort_level, specialty, taxonomy, procedure_bucket);",
        "ANALYZE pg_temp.pq_p7b_agg;",
        "DROP TABLE IF EXISTS pg_temp.pq_p7b_observed;",
        _PRECOMPUTE_UPDATE_MATCHED_SQL_TEMPLATE.format(**est_param_map),
        _PRECOMPUTE_CLEAR_STALE_SQL_TEMPLATE.format(**est_param_map),
    )
