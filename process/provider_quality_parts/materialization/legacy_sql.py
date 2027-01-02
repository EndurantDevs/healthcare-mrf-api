# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cohort and legacy geo-only provider-quality materialization SQL and orchestration."""

from __future__ import annotations

from typing import Any

from db.models import GeoZipLookup, PricingProvider, PricingProviderPrescription
from process.provider_quality_parts.materialization.compat import (
    facade_logger,
    provider_quality_facade,
)

_LEGACY_MEASURE_SQL_TEMPLATE = """
        INSERT INTO {schema}.{measure_table}
        (
            npi,
            year,
            benchmark_mode,
            measure_id,
            domain,
            observed,
            target,
            risk_ratio,
            ci75_low,
            ci75_high,
            ci90_low,
            ci90_high,
            evidence_n,
            peer_group,
            direction,
            source,
            updated_at
        )
        WITH provider_base AS (
            SELECT
                p.npi,
                p.year,
                p.zip5,
                UPPER(NULLIF(TRIM(COALESCE(p.state, '')), ''))::varchar AS state_key,
                COALESCE(p.total_services, 0.0)::float8 AS total_services,
                COALESCE(p.total_beneficiaries, 0.0)::float8 AS total_beneficiaries,
                COALESCE(p.total_allowed_amount, 0.0)::float8 AS total_allowed_amount,
                CASE
                    WHEN COALESCE(p.total_beneficiaries, 0.0) > 0
                    THEN COALESCE(p.total_services, 0.0)::float8 / NULLIF(COALESCE(p.total_beneficiaries, 0.0), 0.0)
                    ELSE NULL
                END AS utilization_rate
            FROM {schema}.{pricing_provider_table} p
            WHERE p.year IN ({year_list_sql})
        ),
        {provider_rx_cte}
        {geo_zip_cte}
        provider_plus AS (
            SELECT
                b.npi,
                b.year,
                NULLIF(TRIM(COALESCE(b.zip5, '')), '')::varchar AS zip5,
                b.state_key,
                b.total_services,
                b.total_beneficiaries,
                b.total_allowed_amount,
                b.utilization_rate,
                COALESCE(q.quality_score, NULL) AS qpp_quality_score,
                COALESCE(q.cost_score, NULL) AS qpp_cost_score,
                COALESCE(rx.total_rx_claims, 0.0)::float8 AS total_rx_claims,
                COALESCE(rx.total_rx_beneficiaries, 0.0)::float8 AS total_rx_beneficiaries,
                CASE
                    WHEN s.svi_overall BETWEEN 0.0 AND 1.0 THEN s.svi_overall
                    ELSE {default_svi}
                END AS svi_overall,
                b.utilization_rate AS utilization_adjusted,
                CASE
                    WHEN b.total_beneficiaries > 0
                    THEN b.total_allowed_amount / NULLIF(b.total_beneficiaries, 0.0)
                    ELSE NULL
                END AS cost_adjusted,
                CASE
                    WHEN COALESCE(rx.total_rx_beneficiaries, 0.0) > 0
                    THEN COALESCE(rx.total_rx_claims, 0.0)::float8 / NULLIF(COALESCE(rx.total_rx_beneficiaries, 0.0), 0.0)
                    ELSE NULL
                END AS rx_claim_rate
            FROM provider_base b
            LEFT JOIN {schema}.{qpp_table} q
              ON q.npi = b.npi
             AND q.year = b.year
            LEFT JOIN provider_rx rx
              ON rx.npi = b.npi
             AND rx.year = b.year
            LEFT JOIN {schema}.{svi_table} s
              ON s.zcta = b.zip5
             AND s.year = b.year
        ),
        peers_national AS (
            SELECT
                year,
                COUNT(*)::int AS peer_n,
                AVG(NULLIF(utilization_adjusted, 0.0)) AS target_appropriateness,
                AVG(NULLIF(cost_adjusted, 0.0)) AS target_cost,
                AVG(NULLIF(qpp_quality_score, 0.0)) AS target_effectiveness,
                AVG(NULLIF(qpp_cost_score, 0.0)) AS target_qpp_cost,
                AVG(NULLIF(rx_claim_rate, 0.0)) AS target_rx_appropriateness
            FROM provider_plus
            GROUP BY year
        ),
        peers_state AS (
            SELECT
                year,
                state_key,
                COUNT(*)::int AS peer_n,
                AVG(NULLIF(utilization_adjusted, 0.0)) AS target_appropriateness,
                AVG(NULLIF(cost_adjusted, 0.0)) AS target_cost,
                AVG(NULLIF(qpp_quality_score, 0.0)) AS target_effectiveness,
                AVG(NULLIF(qpp_cost_score, 0.0)) AS target_qpp_cost,
                AVG(NULLIF(rx_claim_rate, 0.0)) AS target_rx_appropriateness
            FROM provider_plus
            WHERE state_key IS NOT NULL
            GROUP BY year, state_key
        ),
        peers_zip_exact AS (
            SELECT
                year,
                zip5,
                state_key,
                COUNT(*)::int AS peer_n,
                AVG(NULLIF(utilization_adjusted, 0.0)) AS target_appropriateness,
                AVG(NULLIF(cost_adjusted, 0.0)) AS target_cost,
                AVG(NULLIF(qpp_quality_score, 0.0)) AS target_effectiveness,
                AVG(NULLIF(qpp_cost_score, 0.0)) AS target_qpp_cost,
                AVG(NULLIF(rx_claim_rate, 0.0)) AS target_rx_appropriateness
            FROM provider_plus
            WHERE zip5 IS NOT NULL
              AND state_key IS NOT NULL
            GROUP BY year, zip5, state_key
        ),
        zip_neighbor_candidates AS (
            SELECT
                a.year,
                a.zip5 AS anchor_zip5,
                a.state_key AS anchor_state_key,
                b.zip5 AS neighbor_zip5,
                b.peer_n,
                b.target_appropriateness,
                b.target_cost,
                b.target_effectiveness,
                b.target_qpp_cost,
                b.target_rx_appropriateness,
                (
                    69.0 * SQRT(
                        POWER(za.latitude - zb.latitude, 2)
                        + POWER(
                            (za.longitude - zb.longitude) * COS(RADIANS((za.latitude + zb.latitude) / 2.0)),
                            2
                        )
                    )
                )::float8 AS distance_miles
            FROM peers_zip_exact a
            JOIN peers_zip_exact b
              ON b.year = a.year
             AND b.state_key = a.state_key
            JOIN geo_zip_coords za
              ON za.zip5 = a.zip5
            JOIN geo_zip_coords zb
              ON zb.zip5 = b.zip5
             AND ABS(za.latitude - zb.latitude) <= ({zip_max_radius_miles} / 69.0)
        ),
        zip_neighbor_filtered AS (
            SELECT
                year,
                anchor_zip5,
                anchor_state_key,
                neighbor_zip5,
                peer_n,
                target_appropriateness,
                target_cost,
                target_effectiveness,
                target_qpp_cost,
                target_rx_appropriateness,
                CASE
                    WHEN anchor_zip5 = neighbor_zip5 THEN 0
                    ELSE LEAST(
                        {zip_max_ring},
                        GREATEST(
                            1,
                            CEIL(distance_miles / {zip_radius_step_miles})::int
                        )
                    )
                END AS ring
            FROM zip_neighbor_candidates
            WHERE distance_miles <= {zip_max_radius_miles}
        ),
        zip_ring_rollup AS (
            SELECT
                year,
                anchor_zip5,
                anchor_state_key,
                ring,
                SUM(peer_n)::int AS ring_peer_n,
                SUM(COALESCE(target_appropriateness, 1.0) * peer_n)::float8 AS ring_appropr_weighted,
                SUM(COALESCE(target_cost, 1.0) * peer_n)::float8 AS ring_cost_weighted,
                SUM(COALESCE(target_effectiveness, 1.0) * peer_n)::float8 AS ring_effect_weighted,
                SUM(COALESCE(target_qpp_cost, 1.0) * peer_n)::float8 AS ring_qpp_cost_weighted,
                SUM(COALESCE(target_rx_appropriateness, 1.0) * peer_n)::float8 AS ring_rx_appropr_weighted
            FROM zip_neighbor_filtered
            GROUP BY year, anchor_zip5, anchor_state_key, ring
        ),
        zip_cumulative AS (
            SELECT
                year,
                anchor_zip5,
                anchor_state_key,
                ring,
                SUM(ring_peer_n) OVER w::int AS cum_peer_n,
                SUM(ring_appropr_weighted) OVER w::float8 AS cum_appropr_weighted,
                SUM(ring_cost_weighted) OVER w::float8 AS cum_cost_weighted,
                SUM(ring_effect_weighted) OVER w::float8 AS cum_effect_weighted,
                SUM(ring_qpp_cost_weighted) OVER w::float8 AS cum_qpp_cost_weighted,
                SUM(ring_rx_appropr_weighted) OVER w::float8 AS cum_rx_appropr_weighted
            FROM zip_ring_rollup
            WINDOW w AS (
                PARTITION BY year, anchor_zip5
                ORDER BY ring
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
        ),
        zip_choice AS (
            SELECT DISTINCT ON (year, anchor_zip5)
                year,
                anchor_zip5 AS zip5,
                anchor_state_key AS state_key,
                ring AS selected_ring,
                cum_peer_n AS peer_n,
                (cum_appropr_weighted / NULLIF(cum_peer_n, 0))::float8 AS target_appropriateness,
                (cum_cost_weighted / NULLIF(cum_peer_n, 0))::float8 AS target_cost,
                (cum_effect_weighted / NULLIF(cum_peer_n, 0))::float8 AS target_effectiveness,
                (cum_qpp_cost_weighted / NULLIF(cum_peer_n, 0))::float8 AS target_qpp_cost,
                (cum_rx_appropr_weighted / NULLIF(cum_peer_n, 0))::float8 AS target_rx_appropriateness
            FROM zip_cumulative
            WHERE cum_peer_n >= {zip_min_peer_n}
            ORDER BY year, anchor_zip5, ring
        ),
        benchmark_modes AS (
            SELECT v.benchmark_mode
            FROM (
                VALUES
                {benchmark_mode_values}
            ) AS v(benchmark_mode)
        ),
        measure_inputs AS (
            SELECT
                p.npi,
                p.year,
                bm.benchmark_mode,
                p.total_services,
                p.total_beneficiaries,
                p.utilization_adjusted,
                p.cost_adjusted,
                p.qpp_quality_score,
                p.qpp_cost_score,
                p.rx_claim_rate,
                CASE
                    WHEN bm.benchmark_mode = 'zip' AND COALESCE(zc.peer_n, 0) >= {zip_min_peer_n}
                    THEN zc.target_appropriateness
                    WHEN bm.benchmark_mode IN ('state', 'zip') AND COALESCE(ps.peer_n, 0) >= {min_state_peer_n}
                    THEN ps.target_appropriateness
                    ELSE pn.target_appropriateness
                END AS target_appropriateness,
                CASE
                    WHEN bm.benchmark_mode = 'zip' AND COALESCE(zc.peer_n, 0) >= {zip_min_peer_n}
                    THEN zc.target_cost
                    WHEN bm.benchmark_mode IN ('state', 'zip') AND COALESCE(ps.peer_n, 0) >= {min_state_peer_n}
                    THEN ps.target_cost
                    ELSE pn.target_cost
                END AS target_cost,
                CASE
                    WHEN bm.benchmark_mode = 'zip' AND COALESCE(zc.peer_n, 0) >= {zip_min_peer_n}
                    THEN zc.target_effectiveness
                    WHEN bm.benchmark_mode IN ('state', 'zip') AND COALESCE(ps.peer_n, 0) >= {min_state_peer_n}
                    THEN ps.target_effectiveness
                    ELSE pn.target_effectiveness
                END AS target_effectiveness,
                CASE
                    WHEN bm.benchmark_mode = 'zip' AND COALESCE(zc.peer_n, 0) >= {zip_min_peer_n}
                    THEN zc.target_qpp_cost
                    WHEN bm.benchmark_mode IN ('state', 'zip') AND COALESCE(ps.peer_n, 0) >= {min_state_peer_n}
                    THEN ps.target_qpp_cost
                    ELSE pn.target_qpp_cost
                END AS target_qpp_cost,
                CASE
                    WHEN bm.benchmark_mode = 'zip' AND COALESCE(zc.peer_n, 0) >= {zip_min_peer_n}
                    THEN zc.target_rx_appropriateness
                    WHEN bm.benchmark_mode IN ('state', 'zip') AND COALESCE(ps.peer_n, 0) >= {min_state_peer_n}
                    THEN ps.target_rx_appropriateness
                    ELSE pn.target_rx_appropriateness
                END AS target_rx_appropriateness,
                CASE
                    WHEN bm.benchmark_mode = 'zip'
                         AND COALESCE(zc.peer_n, 0) >= {zip_min_peer_n}
                         AND p.zip5 IS NOT NULL
                         AND COALESCE(zc.selected_ring, 0) = 0
                    THEN ('zip:' || p.zip5)
                    WHEN bm.benchmark_mode = 'zip'
                         AND COALESCE(zc.peer_n, 0) >= {zip_min_peer_n}
                         AND p.zip5 IS NOT NULL
                    THEN ('zip_ring:' || p.zip5 || ':' || 'r' || zc.selected_ring::varchar)
                    WHEN bm.benchmark_mode IN ('state', 'zip')
                         AND COALESCE(ps.peer_n, 0) >= {min_state_peer_n}
                         AND p.state_key IS NOT NULL
                    THEN ('state:' || p.state_key)
                    ELSE 'national'
                END::varchar AS peer_group,
                GREATEST(COALESCE(p.total_beneficiaries, 0.0), 1.0) AS evidence_n_claims,
                GREATEST(COALESCE(p.total_rx_beneficiaries, 0.0), 1.0) AS evidence_n_rx
            FROM provider_plus p
            CROSS JOIN benchmark_modes bm
            JOIN peers_national pn ON pn.year = p.year
            LEFT JOIN peers_state ps ON ps.year = p.year AND ps.state_key = p.state_key
            LEFT JOIN zip_choice zc ON zc.year = p.year AND zc.zip5 = p.zip5
        ),
        expanded AS (
            SELECT
                npi, year, benchmark_mode,
                'appropriateness_utilization'::varchar AS measure_id,
                'appropriateness'::varchar AS domain,
                utilization_adjusted::float8 AS observed_value,
                target_appropriateness::float8 AS target_value,
                CASE
                    WHEN target_appropriateness IS NULL OR target_appropriateness <= 0 THEN 1.0
                    WHEN utilization_adjusted IS NULL OR utilization_adjusted <= 0 THEN 1.0
                    ELSE utilization_adjusted / target_appropriateness
                END AS rr_raw,
                evidence_n_claims AS evidence_n,
                peer_group,
                'higher_worse'::varchar AS direction,
                'claims_pricing'::varchar AS source
            FROM measure_inputs
            UNION ALL
            SELECT
                npi, year, benchmark_mode,
                'appropriateness_drug_proxy'::varchar AS measure_id,
                'appropriateness'::varchar AS domain,
                rx_claim_rate::float8 AS observed_value,
                target_rx_appropriateness::float8 AS target_value,
                CASE
                    WHEN target_rx_appropriateness IS NULL OR target_rx_appropriateness <= 0 THEN 1.0
                    WHEN rx_claim_rate IS NULL OR rx_claim_rate <= 0 THEN 1.0
                    ELSE rx_claim_rate / target_rx_appropriateness
                END AS rr_raw,
                evidence_n_rx AS evidence_n,
                peer_group,
                'higher_worse'::varchar AS direction,
                'drug_claims'::varchar AS source
            FROM measure_inputs
            UNION ALL
            SELECT
                npi, year, benchmark_mode,
                'effectiveness_qpp_quality'::varchar AS measure_id,
                'effectiveness'::varchar AS domain,
                qpp_quality_score::float8 AS observed_value,
                target_effectiveness::float8 AS target_value,
                CASE
                    WHEN qpp_quality_score IS NULL OR qpp_quality_score <= 0 THEN 1.0
                    WHEN target_effectiveness IS NULL OR target_effectiveness <= 0 THEN 1.0
                    ELSE target_effectiveness / qpp_quality_score
                END AS rr_raw,
                evidence_n_claims AS evidence_n,
                peer_group,
                'lower_worse'::varchar AS direction,
                'qpp'::varchar AS source
            FROM measure_inputs
            UNION ALL
            SELECT
                npi, year, benchmark_mode,
                'cost_qpp_component'::varchar AS measure_id,
                'cost'::varchar AS domain,
                qpp_cost_score::float8 AS observed_value,
                target_qpp_cost::float8 AS target_value,
                CASE
                    WHEN qpp_cost_score IS NULL OR qpp_cost_score <= 0 THEN 1.0
                    WHEN target_qpp_cost IS NULL OR target_qpp_cost <= 0 THEN 1.0
                    ELSE target_qpp_cost / qpp_cost_score
                END AS rr_raw,
                evidence_n_claims AS evidence_n,
                peer_group,
                'lower_worse'::varchar AS direction,
                'qpp'::varchar AS source
            FROM measure_inputs
            UNION ALL
            SELECT
                npi, year, benchmark_mode,
                'cost_allowed_amount'::varchar AS measure_id,
                'cost'::varchar AS domain,
                cost_adjusted::float8 AS observed_value,
                target_cost::float8 AS target_value,
                CASE
                    WHEN target_cost IS NULL OR target_cost <= 0 THEN 1.0
                    WHEN cost_adjusted IS NULL OR cost_adjusted <= 0 THEN 1.0
                    ELSE cost_adjusted / target_cost
                END AS rr_raw,
                evidence_n_claims AS evidence_n,
                peer_group,
                'higher_worse'::varchar AS direction,
                'claims_pricing'::varchar AS source
            FROM measure_inputs
        ),
        shrunk AS (
            SELECT
                e.*,
                LEAST(1.0, GREATEST(0.0, e.evidence_n / NULLIF(e.evidence_n + {shrinkage_alpha}, 0.0))) AS shrink_weight,
                GREATEST(0.0001, SQRT(1.0 / NULLIF(e.evidence_n + 1.0, 0.0))) AS stderr
            FROM expanded e
        )
        SELECT
            s.npi, s.year, s.benchmark_mode, s.measure_id, s.domain,
            s.observed_value, s.target_value,
            (1.0 + (s.rr_raw - 1.0) * s.shrink_weight)::float8 AS risk_ratio,
            GREATEST(0.01, (1.0 + (s.rr_raw - 1.0) * s.shrink_weight) - 1.15 * s.stderr)::float8 AS ci75_low,
            ((1.0 + (s.rr_raw - 1.0) * s.shrink_weight) + 1.15 * s.stderr)::float8 AS ci75_high,
            GREATEST(0.01, (1.0 + (s.rr_raw - 1.0) * s.shrink_weight) - 1.64 * s.stderr)::float8 AS ci90_low,
            ((1.0 + (s.rr_raw - 1.0) * s.shrink_weight) + 1.64 * s.stderr)::float8 AS ci90_high,
            ROUND(s.evidence_n)::int,
            s.peer_group, s.direction, s.source, NOW() AS updated_at
        FROM shrunk s;
        """

_LEGACY_DOMAIN_SQL_TEMPLATE = """
        INSERT INTO {schema}.{domain_table}
        (
            npi, year, benchmark_mode, domain, risk_ratio, score_0_100,
            ci75_low, ci75_high, ci90_low, ci90_high, evidence_n, measure_count, updated_at
        )
        SELECT
            m.npi, m.year, m.benchmark_mode, m.domain,
            EXP(AVG(LN(GREATEST(m.risk_ratio, 0.0001))))::float8 AS risk_ratio,
            ROUND((100.0 / (1.0 + POWER(EXP(AVG(LN(GREATEST(m.risk_ratio, 0.0001)))), 3.75)))::numeric, 2)::float8 AS score_0_100,
            EXP(AVG(LN(GREATEST(m.ci75_low, 0.0001))))::float8 AS ci75_low,
            EXP(AVG(LN(GREATEST(m.ci75_high, 0.0001))))::float8 AS ci75_high,
            EXP(AVG(LN(GREATEST(m.ci90_low, 0.0001))))::float8 AS ci90_low,
            EXP(AVG(LN(GREATEST(m.ci90_high, 0.0001))))::float8 AS ci90_high,
            SUM(COALESCE(m.evidence_n, 0))::int AS evidence_n,
            COUNT(*)::int AS measure_count,
            NOW() AS updated_at
        FROM {schema}.{measure_table} m
        GROUP BY m.npi, m.year, m.benchmark_mode, m.domain;
        """

_LEGACY_SCORE_SQL_TEMPLATE = """
        INSERT INTO {schema}.{score_table}
        (
            npi, year, model_version, benchmark_mode, risk_ratio_point,
            ci75_low, ci75_high, ci90_low, ci90_high, score_0_100, tier,
            borderline_status, low_score_threshold_failed, low_confidence_threshold_failed,
            high_score_threshold_passed, high_confidence_threshold_passed,
            estimated_cost_level, run_id, updated_at
        )
        WITH domain_pivot AS (
            SELECT
                d.npi, d.year, d.benchmark_mode,
                MAX(CASE WHEN d.domain = 'appropriateness' THEN d.risk_ratio END) AS rr_appropr,
                MAX(CASE WHEN d.domain = 'effectiveness' THEN d.risk_ratio END) AS rr_effect,
                MAX(CASE WHEN d.domain = 'cost' THEN d.risk_ratio END) AS rr_cost,
                MAX(CASE WHEN d.domain = 'appropriateness' THEN d.ci75_low END) AS ci75_appropr_low,
                MAX(CASE WHEN d.domain = 'effectiveness' THEN d.ci75_low END) AS ci75_effect_low,
                MAX(CASE WHEN d.domain = 'cost' THEN d.ci75_low END) AS ci75_cost_low,
                MAX(CASE WHEN d.domain = 'appropriateness' THEN d.ci75_high END) AS ci75_appropr_high,
                MAX(CASE WHEN d.domain = 'effectiveness' THEN d.ci75_high END) AS ci75_effect_high,
                MAX(CASE WHEN d.domain = 'cost' THEN d.ci75_high END) AS ci75_cost_high,
                MAX(CASE WHEN d.domain = 'appropriateness' THEN d.ci90_low END) AS ci90_appropr_low,
                MAX(CASE WHEN d.domain = 'effectiveness' THEN d.ci90_low END) AS ci90_effect_low,
                MAX(CASE WHEN d.domain = 'cost' THEN d.ci90_low END) AS ci90_cost_low,
                MAX(CASE WHEN d.domain = 'appropriateness' THEN d.ci90_high END) AS ci90_appropr_high,
                MAX(CASE WHEN d.domain = 'effectiveness' THEN d.ci90_high END) AS ci90_effect_high,
                MAX(CASE WHEN d.domain = 'cost' THEN d.ci90_high END) AS ci90_cost_high
            FROM {schema}.{domain_table} d
            GROUP BY d.npi, d.year, d.benchmark_mode
        ),
        blended AS (
            SELECT
                p.npi, p.year, p.benchmark_mode,
                COALESCE(p.rr_cost, 1.0) AS rr_cost,
                EXP(
                    0.30 * LN(GREATEST(COALESCE(p.rr_appropr, 1.0), 0.0001))
                    + 0.40 * LN(GREATEST(COALESCE(p.rr_effect, 1.0), 0.0001))
                    + 0.30 * LN(GREATEST(COALESCE(p.rr_cost, 1.0), 0.0001))
                ) AS rr_overall,
                EXP(
                    0.30 * LN(GREATEST(COALESCE(p.ci75_appropr_low, 1.0), 0.0001))
                    + 0.40 * LN(GREATEST(COALESCE(p.ci75_effect_low, 1.0), 0.0001))
                    + 0.30 * LN(GREATEST(COALESCE(p.ci75_cost_low, 1.0), 0.0001))
                ) AS ci75_low,
                EXP(
                    0.30 * LN(GREATEST(COALESCE(p.ci75_appropr_high, 1.0), 0.0001))
                    + 0.40 * LN(GREATEST(COALESCE(p.ci75_effect_high, 1.0), 0.0001))
                    + 0.30 * LN(GREATEST(COALESCE(p.ci75_cost_high, 1.0), 0.0001))
                ) AS ci75_high,
                EXP(
                    0.30 * LN(GREATEST(COALESCE(p.ci90_appropr_low, 1.0), 0.0001))
                    + 0.40 * LN(GREATEST(COALESCE(p.ci90_effect_low, 1.0), 0.0001))
                    + 0.30 * LN(GREATEST(COALESCE(p.ci90_cost_low, 1.0), 0.0001))
                ) AS ci90_low,
                EXP(
                    0.30 * LN(GREATEST(COALESCE(p.ci90_appropr_high, 1.0), 0.0001))
                    + 0.40 * LN(GREATEST(COALESCE(p.ci90_effect_high, 1.0), 0.0001))
                    + 0.30 * LN(GREATEST(COALESCE(p.ci90_cost_high, 1.0), 0.0001))
                ) AS ci90_high
            FROM domain_pivot p
        ),
        checks AS (
            SELECT
                b.*,
                (b.rr_overall >= 1.15)::boolean AS low_score_check,
                (b.ci90_low > 1.0)::boolean AS low_confidence_check,
                (b.rr_overall <= (1.0 / 1.15))::boolean AS high_score_check,
                (b.ci90_high < 1.0)::boolean AS high_confidence_check
            FROM blended b
        )
        SELECT
            c.npi, c.year,
            'v2.0_legacy'::varchar AS model_version,
            c.benchmark_mode::varchar AS benchmark_mode,
            c.rr_overall::float8 AS risk_ratio_point,
            c.ci75_low::float8, c.ci75_high::float8, c.ci90_low::float8, c.ci90_high::float8,
            ROUND((100.0 / (1.0 + POWER(c.rr_overall, 3.75)))::numeric, 2)::float8 AS score_0_100,
            CASE
                WHEN c.low_score_check AND c.low_confidence_check THEN 'low'
                WHEN c.high_score_check AND c.high_confidence_check THEN 'high'
                ELSE 'acceptable'
            END::varchar AS tier,
            (
                ((c.low_score_check::int + c.low_confidence_check::int) = 1)
                OR ((c.high_score_check::int + c.high_confidence_check::int) = 1)
            )::boolean AS borderline_status,
            c.low_score_check, c.low_confidence_check, c.high_score_check, c.high_confidence_check,
            CASE
                WHEN c.rr_cost < 0.80 THEN '$'
                WHEN c.rr_cost < (1.0 / 1.10) THEN '$$'
                WHEN c.rr_cost <= 1.10 THEN '$$$'
                WHEN c.rr_cost <= 1.25 THEN '$$$$'
                ELSE '$$$$$'
            END::varchar AS estimated_cost_level,
            CAST(:run_id AS varchar) AS run_id,
            NOW() AS updated_at
        FROM checks c;
        """


def _legacy_rx_cte_sql(schema: str, rx_table: str, year_list_sql: str, *, is_rx_available: bool) -> str:
    """Render the legacy provider_rx CTE using prescription rows when available."""
    if is_rx_available:
        return f"""
        provider_rx AS (
            SELECT
                r.npi,
                r.year,
                COALESCE(SUM(COALESCE(r.total_claims, 0.0)), 0.0)::float8 AS total_rx_claims,
                COALESCE(SUM(COALESCE(r.total_benes, 0.0)), 0.0)::float8 AS total_rx_beneficiaries
            FROM {schema}.{rx_table} r
            WHERE r.year IN ({year_list_sql})
            GROUP BY r.npi, r.year
        ),
        """
    return """
        provider_rx AS (
            SELECT
                NULL::bigint AS npi,
                NULL::int AS year,
                0.0::float8 AS total_rx_claims,
                0.0::float8 AS total_rx_beneficiaries
            WHERE FALSE
        ),
        """


def _legacy_geo_zip_cte_sql(schema: str, geo_zip_table: str, *, is_geo_zip_available: bool) -> str:
    """Render the legacy geo_zip_coords CTE using ZIP lookup coordinates when available."""
    if is_geo_zip_available:
        return f"""
        geo_zip_coords AS (
            SELECT
                z.zip_code::varchar AS zip5,
                z.latitude::float8 AS latitude,
                z.longitude::float8 AS longitude
            FROM {schema}.{geo_zip_table} z
            WHERE z.latitude IS NOT NULL
              AND z.longitude IS NOT NULL
        ),
        """
    return """
        geo_zip_coords AS (
            SELECT
                NULL::varchar AS zip5,
                NULL::float8 AS latitude,
                NULL::float8 AS longitude
            WHERE FALSE
        ),
        """


def _build_legacy_measure_sql(
    schema: str,
    classes: dict[str, Any],
    year_list_sql: str,
    *,
    is_rx_available: bool,
    is_geo_zip_available: bool,
) -> str:
    """Render the legacy geo-only measure INSERT statement from configured thresholds."""
    pq = provider_quality_facade()
    benchmark_modes = pq._benchmark_modes_for_materialization(pq.PROVIDER_QUALITY_BENCHMARK_MODE)
    benchmark_mode_values = ",\n                ".join(f"('{mode}'::varchar)" for mode in benchmark_modes)
    return _LEGACY_MEASURE_SQL_TEMPLATE.format(
        schema=schema,
        measure_table=classes["PricingProviderQualityMeasure"].__tablename__,
        pricing_provider_table=PricingProvider.__tablename__,
        year_list_sql=year_list_sql,
        provider_rx_cte=_legacy_rx_cte_sql(
            schema, PricingProviderPrescription.__tablename__, year_list_sql, is_rx_available=is_rx_available
        ),
        geo_zip_cte=_legacy_geo_zip_cte_sql(
            schema, GeoZipLookup.__tablename__, is_geo_zip_available=is_geo_zip_available
        ),
        default_svi=pq.PROVIDER_QUALITY_DEFAULT_SVI,
        qpp_table=classes["PricingQppProvider"].__tablename__,
        svi_table=classes["PricingSviZcta"].__tablename__,
        zip_max_radius_miles=pq.PROVIDER_QUALITY_ZIP_MAX_RADIUS_MILES,
        zip_max_ring=pq.PROVIDER_QUALITY_ZIP_MAX_RING,
        zip_radius_step_miles=pq.PROVIDER_QUALITY_ZIP_RADIUS_STEP_MILES,
        zip_min_peer_n=pq.PROVIDER_QUALITY_ZIP_MIN_PEER_N,
        benchmark_mode_values=benchmark_mode_values,
        min_state_peer_n=pq.PROVIDER_QUALITY_MIN_STATE_PEER_N,
        shrinkage_alpha=pq.PROVIDER_QUALITY_SHRINKAGE_ALPHA,
    )


async def _materialize_quality_rows_legacy(
    classes: dict[str, Any],
    schema: str,
    run_id: str,
    target_years: tuple[int, ...],
) -> None:
    """Execute legacy geo-only measure, domain, and score materialization statements."""
    pq = provider_quality_facade()
    year_list_sql = ", ".join(str(int(year)) for year in target_years)
    measure_table = classes["PricingProviderQualityMeasure"].__tablename__
    domain_table = classes["PricingProviderQualityDomain"].__tablename__
    score_table = classes["PricingProviderQualityScore"].__tablename__
    is_rx_available = await pq._is_table_available(schema, PricingProviderPrescription.__tablename__)
    is_geo_zip_available = await pq._is_table_available(schema, GeoZipLookup.__tablename__)

    await pq.db.status(f"TRUNCATE TABLE {schema}.{measure_table};")
    await pq.db.status(f"TRUNCATE TABLE {schema}.{domain_table};")
    await pq.db.status(f"TRUNCATE TABLE {schema}.{score_table};")

    await pq.db.status(
        _build_legacy_measure_sql(
            schema,
            classes,
            year_list_sql,
            is_rx_available=is_rx_available,
            is_geo_zip_available=is_geo_zip_available,
        )
    )
    await pq.db.status(
        _LEGACY_DOMAIN_SQL_TEMPLATE.format(schema=schema, domain_table=domain_table, measure_table=measure_table)
    )
    await pq.db.status(
        _LEGACY_SCORE_SQL_TEMPLATE.format(schema=schema, score_table=score_table, domain_table=domain_table),
        run_id=run_id,
    )


async def _materialize_quality_rows_cohort(
    classes: dict[str, Any],
    schema: str,
    run_id: str,
    *,
    reporting_years: tuple[int, ...] | None = None,
) -> None:
    """Execute single-process cohort materialization across all phases and years."""
    pq = provider_quality_facade()
    years = tuple(reporting_years) if reporting_years else tuple(pq.PROVIDER_QUALITY_YEAR_WINDOW)
    await pq._ensure_provider_quality_rx_agg_table(classes, schema, years)
    await pq._deduplicate_qpp_stage_if_present(classes, schema)
    ctx = await pq._build_cohort_materialization_context(classes, schema)
    ctx["reporting_years"] = years

    for table_key in (
        "feature_table",
        "lsh_table",
        "peer_target_table",
        "measure_table",
        "domain_table",
        "score_table",
    ):
        await pq.db.status(f"TRUNCATE TABLE {schema}.{ctx[table_key]};")

    await pq._execute_shard_sql(pq._cohort_sql_phase_1_build_features(ctx))
    await pq.db.status(f"ANALYZE {schema}.{ctx['feature_table']};")
    await pq._execute_shard_sql(pq._cohort_sql_phase_4_peer_targets(ctx))
    await pq.db.status(f"ANALYZE {schema}.{ctx['peer_target_table']};")
    await pq._materialize_v50_enrichment(classes, schema, ctx)

    for year in years:
        shard_parameter_map = {"year": year, "shard_id": 0, "shard_count": 1}
        await pq._execute_shard_sql(
            (pq._cohort_sql_shard_delete(schema, ctx["measure_table"]), pq._cohort_sql_phase_5_measure_shard(ctx)),
            **shard_parameter_map,
        )
        await pq._execute_shard_sql(
            (pq._cohort_sql_shard_delete(schema, ctx["domain_table"]), pq._cohort_sql_phase_6_domain_shard(ctx)),
            **shard_parameter_map,
        )
        await pq._execute_shard_sql(
            (pq._cohort_sql_shard_delete(schema, ctx["score_table"]), pq._cohort_sql_phase_7_score_shard(ctx)),
            run_id=run_id,
            **shard_parameter_map,
        )

    precompute_est_sql = pq._precompute_peer_estimates_sql(ctx)
    if precompute_est_sql:
        await pq._execute_shard_sql(precompute_est_sql)
        await pq.db.status(f"ANALYZE {schema}.{ctx['peer_target_table']};")


async def _materialize_quality_rows(
    classes: dict[str, Any],
    schema: str,
    run_id: str,
    *,
    reporting_years: tuple[int, ...] | None = None,
) -> None:
    """Materialize provider-quality rows using the configured cohort mode."""
    pq = provider_quality_facade()
    logger = facade_logger()
    target_years = tuple(reporting_years) if reporting_years else tuple(pq.PROVIDER_QUALITY_YEAR_WINDOW)
    if pq.PROVIDER_QUALITY_COHORT_ENABLED and pq._cohort_models_present(classes):
        await pq._materialize_quality_rows_cohort(classes, schema, run_id, reporting_years=target_years)
        return
    await pq._deduplicate_qpp_stage_if_present(classes, schema)
    if pq.PROVIDER_QUALITY_COHORT_ENABLED and not pq._cohort_models_present(classes):
        logger.warning(
            "Provider-quality cohort mode requested, but cohort models are unavailable; using legacy geo-only materialization",
        )
    await _materialize_quality_rows_legacy(classes, schema, run_id, target_years)
