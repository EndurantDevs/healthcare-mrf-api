# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Scoring Version 11 (V11 Two-Level GLS) Python reference, PyO3 wrapper, and PG18 SQL CTE builders.

Implements scale-invariant Two-Level GLS correlated-evidence scoring (`1' R^{-1} e`),
family-based hardened stale-primary revocation, continuous soft competition gap,
and exact O(1) Sherman-Morrison monotonic leave-one-payer-out (LOO) debits
matching the compiled Rust scorer in ``address_corroboration_v11.rs``.
"""

from __future__ import annotations

import importlib
import json
import math
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

from process import address_corroboration_v8_sql as v8_sql
from process import address_corroboration_v10 as v10

GLS_RHO0 = 0.15
GLS_RHO1 = 0.50
COMPETITION_GAMMA = 0.50
COMPETITION_M0 = 1.25

_GLS_D_BASE = 1.0 - GLS_RHO1
_GLS_D_STEP = GLS_RHO1 - GLS_RHO0

STALE_PRIMARY_LOOKBACK_MONTHS = v10.STALE_PRIMARY_LOOKBACK_MONTHS
STALE_PRIMARY_REVOKE_MAX_PAYERS = v10.STALE_PRIMARY_REVOKE_MAX_PAYERS
STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS = v10.STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS
STALE_PRIMARY_REVOKE_MIN_CONTRADICTING = v10.STALE_PRIMARY_REVOKE_MIN_CONTRADICTING
STALE_PRIMARY_REVOKE_LOCAL_ZERO_MIN_CONTRADICTING = v10.STALE_PRIMARY_REVOKE_LOCAL_ZERO_MIN_CONTRADICTING
STALE_PRIMARY_REVOKE_FAR_MILES = v10.STALE_PRIMARY_REVOKE_FAR_MILES
GEO_NEAR_MILES = v10.GEO_NEAR_MILES
validate_iso_date_literal = v10.validate_iso_date_literal
quantize_f32_for_storage = v10.quantize_f32_for_storage


def gls_family_denom(n_c: int) -> float:
    """Closed-form Two-Level GLS intra-family denominator ``d_c = (1 - rho1) + (rho1 - rho0) * n_c``."""
    return _GLS_D_BASE + _GLS_D_STEP * float(n_c)


def _clamp_logit_sql(expr: str, clamp: float) -> str:
    return f"LEAST({clamp:.1f}::double precision, GREATEST(({-clamp:.1f})::double precision, ({expr})))"


def _d_c_sql(nc_expr: str) -> str:
    return (
        f"({_GLS_D_BASE:.4f}::double precision + {_GLS_D_STEP:.4f}::double precision * ({nc_expr})::double precision)"
    )


def _bldg_payer_votes_ctes_sql() -> str:
    """Aggregate per-building channel counts, distinct positive families, credits, and min fan-out."""
    return """
    bldg_payer_votes AS MATERIALIZED (
        SELECT npi, building_key,
               COUNT(*)::int AS distinct_payer_count,
               COUNT(*) FILTER (WHERE ch = 'f')::int AS distinct_fhir_payer_count,
               COUNT(*) FILTER (WHERE ch = 'm')::int AS distinct_mrf_only_payer_count,
               COUNT(*) FILTER (WHERE is_informative)::int AS present_informative_count,
               COUNT(DISTINCT family_key) FILTER (WHERE is_informative)::int AS positive_family_count,
               LEAST(9999.99, ROUND(COALESCE(SUM(unit_credit ORDER BY unit_credit ASC, parent_key COLLATE "C" ASC) FILTER (WHERE ch = 'f'), 0)::numeric, 2))::numeric(6, 2) AS fhir_payer_credit,
               LEAST(9999.99, ROUND(COALESCE(SUM(unit_credit ORDER BY unit_credit ASC, parent_key COLLATE "C" ASC) FILTER (WHERE ch = 'm'), 0)::numeric, 2))::numeric(6, 2) AS mrf_only_payer_credit,
               MIN(n_locs)::int AS min_payer_npi_location_count
          FROM stage_payer_presence
         GROUP BY npi, building_key
    ),
    bldg_payer_counts AS MATERIALIZED (
        SELECT sb.npi, sb.building_key,
               COALESCE(bpv.distinct_payer_count, 0)::int AS distinct_payer_count,
               COALESCE(bpv.distinct_fhir_payer_count, 0)::int AS distinct_fhir_payer_count,
               COALESCE(bpv.distinct_mrf_only_payer_count, 0)::int AS distinct_mrf_only_payer_count,
               COALESCE(bpv.present_informative_count, 0)::int AS present_informative_count,
               COALESCE(bpv.positive_family_count, 0)::int AS positive_family_count,
               COALESCE(bpv.fhir_payer_credit, 0::numeric)::numeric(6, 2) AS fhir_payer_credit,
               COALESCE(bpv.mrf_only_payer_credit, 0::numeric)::numeric(6, 2) AS mrf_only_payer_credit,
               bpv.min_payer_npi_location_count
          FROM stage_buildings_raw AS sb
          LEFT JOIN bldg_payer_votes AS bpv ON bpv.npi = sb.npi AND bpv.building_key = sb.building_key
    ),"""


def active_and_stage_payer_ctes_sql() -> str:
    """Materialize active canonical payers with echo-family keys, stage presence, and family counts."""
    return """
    npi_active_payers AS MATERIALIZED (
        SELECT DISTINCT ON (u.npi, u.ch, u.parent_key)
               u.npi, u.ch, u.parent_key, u.family_key,
               (u.raw_llr_pos > 0.0::double precision) AS is_informative,
               u.neg_logit, u.covered_states, u.source_n_npis
          FROM (
              SELECT npi, 'f'::char(1) AS ch, parent_key, family_key, raw_llr_pos, neg_logit, covered_states, source_n_npis
                FROM fhir_weighted
              UNION ALL
              SELECT npi, 'm'::char(1) AS ch, parent_key, family_key, raw_llr_pos, neg_logit, covered_states, source_n_npis
                FROM mrf_weighted
          ) AS u
         ORDER BY u.npi, u.ch, u.parent_key
    ),
    stage_payer_presence AS MATERIALIZED (
        SELECT u.npi, u.building_key, u.ch, u.parent_key, u.family_key, u.n_locs, u.unit_credit,
               u.pos_logit, u.neg_logit,
               (u.raw_llr_pos > 0.0::double precision) AS is_informative,
               (u.pos_logit > 0.0::double precision) AS is_pos
          FROM (
              SELECT npi, building_key, 'f'::char(1) AS ch, parent_key, family_key, n_locs, unit_credit,
                     pos_logit, raw_llr_pos, neg_logit
                FROM fhir_weighted
              UNION ALL
              SELECT npi, building_key, 'm'::char(1) AS ch, parent_key, family_key, n_locs, unit_credit,
                     pos_logit, raw_llr_pos, neg_logit
                FROM mrf_weighted
          ) AS u
          JOIN stage_buildings_raw AS sb ON sb.npi = u.npi AND sb.building_key = u.building_key
    ),
    npi_payer_states AS MATERIALIZED (
        SELECT DISTINCT sp.npi, sp.ch, sp.parent_key, sb.bldg_state
          FROM stage_payer_presence AS sp
          JOIN stage_buildings_raw AS sb ON sb.npi = sp.npi AND sb.building_key = sp.building_key
         WHERE sb.bldg_state IS NOT NULL
    ),""" + _bldg_payer_votes_ctes_sql()


def _npi_primary_summary_cte_sql() -> str:
    """Summarize per-NPI primary, medical anchor, and stage-building counts using distinct echo families."""
    min_families = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
    return f"""
    npi_primary_summary AS MATERIALIZED (
        SELECT sb.npi,
               COUNT(*)::int AS n_stage_bldgs,
               COUNT(*) FILTER (WHERE sb.has_cms_doctors)::int AS n_doc_bldgs,
               COUNT(*) FILTER (WHERE sb.has_pecos_ffs)::int AS n_pecos_bldgs,
               bool_or(sb.has_nppes_primary) AS has_pri_any,
               bool_or(sb.has_nppes_primary AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL) AS has_pri_geo,
               bool_or(sb.has_recent_nppes_primary) AS has_recent_pri_any,
               bool_or(sb.has_nppes_primary AND (sb.has_cms_doctors OR sb.has_pecos_ffs)) AS any_pri_has_med,
               COALESCE(MAX(bpc.positive_family_count) FILTER (WHERE sb.has_nppes_primary), 0)::int AS best_pri_families,
               bool_or(sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL) AS has_doc_geo,
               bool_or(sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_family_count >= {min_families}) AS has_corr_doc_geo,
               bool_or(sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_family_count >= {min_families}) AS has_corr_pecos_geo,
               bool_or(sb.has_cms_doctors AND bpc.positive_family_count >= {min_families}) AS has_corr_doc_any,
               bool_or(sb.has_pecos_ffs AND bpc.positive_family_count >= {min_families}) AS has_corr_pecos_any,
               bool_or(sb.is_org) AS is_org
          FROM stage_buildings_raw AS sb
          JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
         GROUP BY sb.npi
    ),"""


def _revoke_candidate_npis_cte_sql(
    db_schema: str,
    consts: v8_sql.V8ScoreConstants,
    *,
    has_npi_registry_dates: bool,
    stale_cutoff_iso: str | None,
) -> str:
    """Filter candidate NPIs eligible for V11 family-based stale-primary revocation."""
    recent_iso = validate_iso_date_literal(consts.recent_cutoff_iso, "recent_cutoff_iso")
    stale_iso = validate_iso_date_literal(stale_cutoff_iso, "stale_primary_cutoff_iso")
    recent_expr = (
        f"DATE '{recent_iso}'" if recent_iso else f"(CURRENT_DATE - INTERVAL '{consts.recent_months} months')::date"
    )
    stale_expr = f"DATE '{stale_iso}'" if stale_iso else f"({recent_expr} - INTERVAL '36 months')::date"
    npi_join = f"LEFT JOIN {db_schema}.npi AS n ON n.npi = ps.npi" if has_npi_registry_dates else ""
    reg_date_expr = "GREATEST(n.last_update_date, n.certification_date)" if has_npi_registry_dates else "NULL::date"
    near_dist = v10._haversine_expr("p.lat", "p.lon", "m.lat", "m.lon")
    return f"""
    revoke_pre_candidates AS MATERIALIZED (
        SELECT ps.npi, ps.has_pri_geo, ps.best_pri_families,
               (({reg_date_expr}) <= {stale_expr}) IS TRUE AS is_stale_60m_registry
          FROM npi_primary_summary AS ps
          {npi_join}
         WHERE NOT ps.is_org
           AND ps.has_pri_any
           AND NOT ps.has_recent_pri_any
           AND NOT ps.any_pri_has_med
           AND ps.best_pri_families <= {STALE_PRIMARY_REVOKE_MAX_PAYERS}
           AND (ps.has_corr_doc_any OR ps.has_corr_pecos_any)
           AND (({reg_date_expr}) >= {recent_expr}) IS NOT TRUE
    ),
    revoke_nearby_med_npis AS (
        SELECT DISTINCT p.npi
          FROM revoke_pre_candidates AS pc
          JOIN stage_buildings_raw AS p ON p.npi = pc.npi
          JOIN stage_buildings_raw AS m ON m.npi = pc.npi
         WHERE p.has_nppes_primary AND p.lat IS NOT NULL AND p.lon IS NOT NULL
           AND (m.has_cms_doctors OR m.has_pecos_ffs) AND m.lat IS NOT NULL AND m.lon IS NOT NULL
           AND ({near_dist}) <= {GEO_NEAR_MILES:.1f}::double precision
    ),
    revoke_candidate_npis AS MATERIALIZED (
        SELECT pc.npi, pc.has_pri_geo, pc.best_pri_families, pc.is_stale_60m_registry
          FROM revoke_pre_candidates AS pc
          LEFT JOIN revoke_nearby_med_npis AS rnm ON rnm.npi = pc.npi
         WHERE rnm.npi IS NULL
    ),"""


def _revoke_sites_ctes_sql() -> str:
    """Build revocation primary sites, qualifying medical anchors, and pair stats CTEs."""
    min_families = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
    dist_pm = v10._haversine_expr("p.lat", "p.lon", "m.lat", "m.lon")
    return f"""
    revoke_pri_sites AS MATERIALIZED (
        SELECT sb.npi, sb.building_key, sb.bldg_state, sb.lat, sb.lon
          FROM stage_buildings_raw AS sb
          JOIN revoke_candidate_npis AS rc ON rc.npi = sb.npi
         WHERE sb.has_nppes_primary
    ),
    revoke_med_qual AS MATERIALIZED (
        SELECT sb.npi, sb.building_key, sb.has_cms_doctors, sb.bldg_state, sb.lat, sb.lon,
               bpc.positive_family_count
          FROM stage_buildings_raw AS sb
          JOIN revoke_candidate_npis AS rc ON rc.npi = sb.npi
          JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
         WHERE (sb.has_cms_doctors OR sb.has_pecos_ffs)
           AND bpc.positive_family_count >= {min_families}
           AND ((sb.lat IS NOT NULL AND sb.lon IS NOT NULL) OR NOT rc.has_pri_geo)
           AND (rc.best_pri_families = 0 OR sb.has_cms_doctors)
    ),
    revoke_pri_families AS MATERIALIZED (
        SELECT sp.npi, sp.family_key, bool_or(sp.is_informative) AS has_pos
          FROM stage_payer_presence AS sp
          JOIN revoke_pri_sites AS ps ON ps.npi = sp.npi AND ps.building_key = sp.building_key
         GROUP BY sp.npi, sp.family_key
    ),
    revoke_med_agg AS (
        SELECT npi, COUNT(*)::int AS med_cnt,
               COALESCE(MAX(positive_family_count) FILTER (WHERE has_cms_doctors), 0)::int AS max_med_doc_families
          FROM revoke_med_qual
         GROUP BY npi
    ),
    revoke_pair_stats AS (
        SELECT p.npi,
               MIN({dist_pm}) FILTER (
                   WHERE p.lat IS NOT NULL AND p.lon IS NOT NULL AND m.lat IS NOT NULL AND m.lon IS NOT NULL
               ) AS min_d,
               (bool_or(p.bldg_state IS NOT NULL)
                AND bool_or(m.bldg_state IS NOT NULL)
                AND NOT bool_or(
                    p.bldg_state IS NOT NULL AND m.bldg_state IS NOT NULL AND p.bldg_state = m.bldg_state
                )) AS disjoint_states
          FROM revoke_pri_sites AS p
          JOIN revoke_med_qual AS m ON m.npi = p.npi
         GROUP BY p.npi
    ),"""


def _revoke_contradiction_ctes_sql() -> str:
    """Build contradicting-family count, overlap, and aggregate revocation stats CTEs."""
    skip_pred = v10._regional_skip_join_pred_sql("pb.bldg_state", "ap", "ps")
    return f"""
    revoke_u_pri AS (
        SELECT sp.npi, COUNT(DISTINCT sp.family_key)::int AS u_pri
          FROM revoke_med_qual AS m
          JOIN stage_payer_presence AS sp
            ON sp.npi = m.npi AND sp.building_key = m.building_key AND sp.is_informative
          LEFT JOIN revoke_pri_families AS rf
            ON rf.npi = sp.npi AND rf.family_key = sp.family_key
          JOIN npi_active_payers AS ap
            ON ap.npi = sp.npi AND ap.ch = sp.ch AND ap.parent_key = sp.parent_key
          JOIN revoke_pri_sites AS pb ON pb.npi = sp.npi
          LEFT JOIN npi_payer_states AS ps
            ON ps.npi = pb.npi AND ps.ch = ap.ch AND ps.parent_key = ap.parent_key AND ps.bldg_state = pb.bldg_state
         WHERE rf.npi IS NULL AND NOT ({skip_pred})
         GROUP BY sp.npi
    ),
    revoke_med_doc_pos_families AS (
        SELECT DISTINCT m.npi, sp.family_key
          FROM revoke_med_qual AS m
          JOIN stage_payer_presence AS sp
            ON sp.npi = m.npi AND sp.building_key = m.building_key AND sp.is_informative
         WHERE m.has_cms_doctors
    ),
    revoke_pri_overlap AS (
        SELECT rf.npi, (COUNT(*) > 0 AND bool_and(mf.npi IS NOT NULL)) AS all_pri_pos_in_med_doc
          FROM revoke_pri_families AS rf
          LEFT JOIN revoke_med_doc_pos_families AS mf
            ON mf.npi = rf.npi AND mf.family_key = rf.family_key
         WHERE rf.has_pos
         GROUP BY rf.npi
    ),
    revoke_med_stats AS (
        SELECT rc.npi, rc.best_pri_families, rc.is_stale_60m_registry,
               COALESCE(rma.med_cnt, 0)::int AS med_cnt,
               COALESCE(rma.max_med_doc_families, 0)::int AS max_med_doc_families,
               rps.min_d,
               COALESCE(rps.disjoint_states, false) AS disjoint_states,
               COALESCE(rup.u_pri, 0)::int AS u_pri,
               COALESCE(rpo.all_pri_pos_in_med_doc, false) AS all_pri_pos_in_med_doc
          FROM revoke_candidate_npis AS rc
          LEFT JOIN revoke_med_agg AS rma ON rma.npi = rc.npi
          LEFT JOIN revoke_pair_stats AS rps ON rps.npi = rc.npi
          LEFT JOIN revoke_u_pri AS rup ON rup.npi = rc.npi
          LEFT JOIN revoke_pri_overlap AS rpo ON rpo.npi = rc.npi
    ),"""


def _revoke_eval_and_mode_ctes_sql() -> str:
    """Build final ``npi_revoke_eval`` and ``npi_anchor_mode`` CTEs."""
    return f"""
    npi_revoke_eval AS MATERIALIZED (
        SELECT rms.npi,
               CASE WHEN rms.med_cnt = 0 THEN false
                    WHEN rms.best_pri_families = 0 THEN (
                        rms.u_pri >= {STALE_PRIMARY_REVOKE_LOCAL_ZERO_MIN_CONTRADICTING}
                        OR (rms.u_pri >= {STALE_PRIMARY_REVOKE_MIN_CONTRADICTING}
                            AND ((rms.disjoint_states AND (rms.min_d IS NULL OR rms.min_d > {GEO_NEAR_MILES:.1f}))
                                 OR (rms.min_d IS NOT NULL AND rms.min_d > {GEO_NEAR_MILES:.1f})))
                    )
                    ELSE (
                        rms.is_stale_60m_registry
                        AND rms.max_med_doc_families >= {STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS}
                        AND rms.u_pri >= {STALE_PRIMARY_REVOKE_MIN_CONTRADICTING}
                        AND ((rms.min_d IS NOT NULL AND rms.min_d > {STALE_PRIMARY_REVOKE_FAR_MILES:.1f})
                             OR (rms.disjoint_states
                                 AND (rms.min_d IS NULL OR rms.min_d > {GEO_NEAR_MILES:.1f})
                                 AND rms.all_pri_pos_in_med_doc))
                    )
               END AS revoke_stale_pri
          FROM revoke_med_stats AS rms
    ),
    npi_anchor_mode AS MATERIALIZED (
        SELECT ps.*,
               COALESCE(re.revoke_stale_pri, false) AS revoke_stale_pri,
               COALESCE(re.revoke_stale_pri, false) AS drop_stale_pri,
               (ps.has_pri_any AND NOT COALESCE(re.revoke_stale_pri, false)) AS eff_has_pri_any
          FROM npi_primary_summary AS ps
          LEFT JOIN npi_revoke_eval AS re ON re.npi = ps.npi
    ),"""


def _revoke_sites_and_stats_ctes_sql() -> str:
    """Set-based family-level revocation sites, distances, disjoint states, and contradicting families."""
    return _revoke_sites_ctes_sql() + _revoke_contradiction_ctes_sql() + _revoke_eval_and_mode_ctes_sql()


def _anchor_geos_and_distances_sql(consts: v8_sql.V8ScoreConstants, haversine_sql: str) -> str:
    """Build ``office_anchors``, ``anchor_geos``, and ``building_distances`` CTEs."""
    min_families = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
    anchor_bits = consts.cms_bit | v8_sql.V8_PECOS_SOURCE_BIT
    return f"""
    office_anchors AS MATERIALIZED (
        SELECT DISTINCT sr.npi, sr.building_key, sr.street_address_key
          FROM stage_rows AS sr
          LEFT JOIN npi_anchor_mode AS am ON am.npi = sr.npi
         WHERE NOT sr.is_mail AND sr.street_address_key IS NOT NULL
           AND ((sr.address_source_mask & {anchor_bits}) <> 0
                OR ((sr.address_source_mask & {consts.nppes_bit}) <> 0
                    AND LOWER(sr.type) = 'primary'
                    AND NOT COALESCE(am.revoke_stale_pri, false)))
    ),
    anchor_geos AS (
        SELECT s.npi, s.lat AS alat, s.lon AS alon
          FROM stage_buildings_raw AS s
          JOIN bldg_payer_counts AS bpc ON bpc.npi = s.npi AND bpc.building_key = s.building_key
          JOIN npi_anchor_mode AS am ON am.npi = s.npi
         WHERE s.lat IS NOT NULL AND s.lon IS NOT NULL
           AND (
                (am.drop_stale_pri AND am.has_corr_doc_geo AND s.has_cms_doctors AND bpc.positive_family_count >= {min_families})
                OR (am.drop_stale_pri AND NOT am.has_corr_doc_geo AND am.has_corr_pecos_geo AND s.has_pecos_ffs AND bpc.positive_family_count >= {min_families})
                OR (NOT am.drop_stale_pri AND am.has_pri_geo AND (s.has_nppes_primary OR (s.has_cms_doctors AND bpc.positive_family_count >= {min_families})))
                OR (NOT am.drop_stale_pri AND NOT am.has_pri_geo AND am.has_doc_geo AND s.has_cms_doctors)
                OR (NOT am.drop_stale_pri AND NOT am.has_pri_geo AND NOT am.has_doc_geo AND s.has_pecos_ffs)
           )
    ),
    building_distances AS (
        SELECT sb.npi, sb.building_key, MIN({haversine_sql}) AS min_dist_mi
          FROM stage_buildings_raw AS sb
          JOIN anchor_geos AS ag ON ag.npi = sb.npi
         WHERE sb.lat IS NOT NULL AND sb.lon IS NOT NULL
         GROUP BY sb.npi, sb.building_key
    ),"""


def _stage_buildings_and_states_sql() -> str:
    """Build ``stage_buildings`` and ``npi_primary_states`` CTEs."""
    min_families = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
    return f"""
    stage_buildings AS MATERIALIZED (
        SELECT
            sb.*,
            (sb.has_nppes_primary AND NOT COALESCE(am.revoke_stale_pri, false)) AS eff_has_nppes_primary,
            CASE WHEN COALESCE(am.drop_stale_pri, false) AND COALESCE(am.has_corr_doc_geo, false)
                      THEN (sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_family_count >= {min_families})
                 WHEN COALESCE(am.drop_stale_pri, false) AND COALESCE(am.has_corr_pecos_geo, false)
                      THEN (sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_family_count >= {min_families})
                 WHEN COALESCE(am.drop_stale_pri, false)
                      THEN false
                 WHEN COALESCE(am.has_pri_geo, false)
                      THEN (sb.has_nppes_primary OR (sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_family_count >= {min_families}))
                 WHEN COALESCE(am.has_doc_geo, false)
                      THEN (sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL)
                 ELSE (sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL)
            END AS is_anchor,
            bd.min_dist_mi
          FROM stage_buildings_raw AS sb
          LEFT JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
          LEFT JOIN npi_anchor_mode AS am ON am.npi = sb.npi
          LEFT JOIN building_distances AS bd ON bd.npi = sb.npi AND bd.building_key = sb.building_key
    ),
    npi_primary_states AS (
        SELECT
            sb.npi,
            COALESCE(
                NULLIF(
                    ARRAY_AGG(DISTINCT sb.bldg_state) FILTER (
                        WHERE sb.bldg_state IS NOT NULL
                          AND CASE WHEN COALESCE(am.drop_stale_pri, false) THEN sb.is_anchor ELSE sb.has_nppes_primary END
                    ),
                    ARRAY[]::varchar(2)[]
                ),
                ARRAY_AGG(DISTINCT sb.bldg_state) FILTER (
                    WHERE sb.bldg_state IS NOT NULL
                      AND COALESCE(am.drop_stale_pri, false)
                      AND bpc.positive_family_count >= {min_families}
                      AND CASE WHEN COALESCE(am.has_corr_doc_any, false) THEN sb.has_cms_doctors ELSE sb.has_pecos_ffs END
                )
            ) AS primary_states
          FROM stage_buildings AS sb
          LEFT JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
          LEFT JOIN npi_anchor_mode AS am ON am.npi = sb.npi
         GROUP BY sb.npi
    ),"""


def _post_revocation_anchor_ctes_sql(consts: v8_sql.V8ScoreConstants, haversine_sql: str) -> str:
    """Build post-revocation ``office_anchors``, ``anchor_geos``, ``building_distances``, and ``npi_primary_states``."""
    return _anchor_geos_and_distances_sql(consts, haversine_sql) + _stage_buildings_and_states_sql()


def revocation_and_anchors_ctes_sql(
    db_schema: str,
    consts: v8_sql.V8ScoreConstants,
    haversine_sql: str,
    *,
    has_npi_registry_dates: bool = False,
    stale_cutoff_iso: str | None = None,
) -> str:
    """Build V11 family-based revocation, post-revocation ``office_anchors``, and anchor distances."""
    return (
        _npi_primary_summary_cte_sql()
        + _revoke_candidate_npis_cte_sql(
            db_schema,
            consts,
            has_npi_registry_dates=has_npi_registry_dates,
            stale_cutoff_iso=stale_cutoff_iso,
        )
        + _revoke_sites_and_stats_ctes_sql()
        + _post_revocation_anchor_ctes_sql(consts, haversine_sql)
    )


def _base_no_zero_ev_sql(geo_logit_sql: str, consts: v8_sql.V8ScoreConstants) -> str:
    return (
        f"({consts.bias:.4f}::double precision "
        f"+ CASE WHEN sb.has_cms_doctors THEN {consts.w_doc:.4f}::double precision / power(GREATEST(1, am.n_doc_bldgs)::double precision, {consts.doc_exp:.2f}) "
        f"+ CASE WHEN sb.has_pecos_ffs THEN {v8_sql.V8_W_PECOS_FFS_CO_BONUS:.4f}::double precision ELSE 0.0::double precision END "
        f"WHEN sb.has_pecos_ffs THEN {v8_sql.V8_W_PECOS_FFS:.4f}::double precision / power(GREATEST(1, am.n_pecos_bldgs)::double precision, {v8_sql.V8_PECOS_FANOUT_EXP:.2f}) "
        f"WHEN COALESCE(am.n_doc_bldgs, 0) > 0 THEN ({consts.w_doc_abs:.4f})::double precision ELSE 0.0::double precision END "
        f"+ CASE WHEN sb.eff_has_nppes_primary THEN {consts.w_pri:.4f}::double precision + CASE WHEN sb.has_recent_nppes_primary THEN {consts.w_rec:.4f}::double precision ELSE 0.0::double precision END "
        f"WHEN COALESCE(am.eff_has_pri_any, false) THEN ({consts.w_pri_abs:.4f})::double precision ELSE 0.0::double precision END "
        f"+ CASE WHEN COALESCE(am.is_org, false) THEN 0.0::double precision ELSE ({geo_logit_sql}) END)"
    )


def _gls_family_totals_ctes_sql() -> str:
    """Build eligible-payer, family GLS, and per-building GLS total CTEs."""
    skip_pred = v10._regional_skip_join_pred_sql("sb.bldg_state", "ap", "ps")
    dc_expr = _d_c_sql("COUNT(*)")
    return f"""
    bldg_elig_payers AS MATERIALIZED (
        SELECT sb.npi, sb.building_key, ap.ch, ap.parent_key, ap.family_key,
               (sp.npi IS NOT NULL) AS is_present,
               COALESCE(sp.pos_logit, ap.neg_logit)::double precision AS e_j
          FROM stage_buildings_raw AS sb
          JOIN npi_active_payers AS ap ON ap.npi = sb.npi AND ap.is_informative
          LEFT JOIN stage_payer_presence AS sp
            ON sp.npi = sb.npi AND sp.building_key = sb.building_key
           AND sp.ch = ap.ch AND sp.parent_key = ap.parent_key
          LEFT JOIN npi_payer_states AS ps
            ON ps.npi = sb.npi AND ps.ch = ap.ch
           AND ps.parent_key = ap.parent_key AND ps.bldg_state = sb.bldg_state
         WHERE sp.npi IS NOT NULL OR NOT ({skip_pred})
    ),
    bldg_family_gls AS MATERIALIZED (
        SELECT npi, building_key, family_key,
               COUNT(*)::int AS n_c,
               SUM(e_j)::double precision AS s_c,
               ({dc_expr}) AS d_c
          FROM bldg_elig_payers
         GROUP BY npi, building_key, family_key
    ),
    bldg_gls_totals AS MATERIALIZED (
        SELECT npi, building_key,
               SUM(n_c::double precision / d_c)::double precision AS h_sum,
               SUM(s_c / d_c)::double precision AS num_sum
          FROM bldg_family_gls
         GROUP BY npi, building_key
    ),"""


def _gls_base_and_raw_ctes_sql(geo_logit_sql: str, consts: v8_sql.V8ScoreConstants) -> str:
    """Build ``bldg_v11_base``, ``bldg_with_best``, and ``bldg_raw`` pre-suite CTEs."""
    base_no_zev = _base_no_zero_ev_sql(geo_logit_sql, consts)
    pre_suite_expr = _clamp_logit_sql(
        f"b.guard_logit - CASE WHEN b.apply_gap "
        f"THEN {COMPETITION_GAMMA:.4f}::double precision * GREATEST(0.0::double precision, b.best_guard_logit - b.guard_logit - {COMPETITION_M0:.4f}::double precision) "
        "ELSE 0.0::double precision END",
        consts.logit_clamp,
    )
    return f"""
    bldg_v11_base AS MATERIALIZED (
        SELECT sb.npi, sb.building_key, sb.bldg_state, sb.has_street_row, sb.has_nppes_primary,
               COALESCE(am.is_org, false) AS is_org,
               COALESCE(am.n_stage_bldgs, 0)::int AS n_stage_bldgs,
               (sb.has_cms_doctors OR sb.eff_has_nppes_primary OR sb.has_pecos_ffs) AS eff_is_anchored,
               (NOT (sb.has_cms_doctors OR sb.eff_has_nppes_primary OR sb.has_pecos_ffs) AND sb.has_nppes_primary) AS emit_unanchored_zero,
               bpc.distinct_fhir_payer_count, bpc.distinct_mrf_only_payer_count, bpc.distinct_payer_count,
               bpc.present_informative_count, bpc.fhir_payer_credit, bpc.mrf_only_payer_credit,
               bpc.min_payer_npi_location_count, ({base_no_zev}) AS base_no_zero_ev,
               (({base_no_zev})
                + CASE WHEN bpc.present_informative_count = 0
                        AND NOT (sb.has_cms_doctors OR sb.eff_has_nppes_primary OR sb.has_pecos_ffs)
                       THEN ({consts.zero_ev:.4f})::double precision ELSE 0.0::double precision END
                + CASE WHEN COALESCE(bgt.h_sum, 0.0::double precision) > 0.0::double precision
                       THEN bgt.num_sum / (1.0::double precision + {GLS_RHO0:.4f}::double precision * bgt.h_sum)
                       ELSE 0.0::double precision END) AS guard_logit
          FROM stage_buildings AS sb
          JOIN npi_anchor_mode AS am ON am.npi = sb.npi
          JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
          LEFT JOIN npi_primary_states AS nps ON nps.npi = sb.npi
          LEFT JOIN bldg_gls_totals AS bgt ON bgt.npi = sb.npi AND bgt.building_key = sb.building_key
    ),
    bldg_with_best AS (
        SELECT base.*,
               MAX(base.guard_logit) FILTER (WHERE base.has_street_row) OVER (PARTITION BY base.npi) AS best_guard_logit,
               (NOT base.is_org AND base.n_stage_bldgs >= 2
                AND MAX(base.guard_logit) FILTER (WHERE base.has_street_row) OVER (PARTITION BY base.npi) IS NOT NULL) AS apply_gap
          FROM bldg_v11_base AS base
    ),
    bldg_raw AS MATERIALIZED (
        SELECT b.*, ({pre_suite_expr}) AS pre_suite_logit
          FROM bldg_with_best AS b
    ),"""


def _gls_loo_guard_ctes_sql(consts: v8_sql.V8ScoreConstants) -> str:
    """Build O(1) Sherman-Morrison per-payer leave-one-out guard CTEs."""
    dc_wo_expr = _d_c_sql("bfg.n_c - 1")
    h_wo_expr = (
        "CASE WHEN bfg.n_c <= 1 THEN GREATEST(0.0::double precision, bgt.h_sum - 1.0::double precision / bfg.d_c) "
        f"ELSE GREATEST(0.0::double precision, bgt.h_sum - bfg.n_c::double precision / bfg.d_c + (bfg.n_c - 1)::double precision / ({dc_wo_expr})) END"
    )
    num_wo_expr = (
        "CASE WHEN bfg.n_c <= 1 THEN bgt.num_sum - bfg.s_c / bfg.d_c "
        f"ELSE bgt.num_sum - bfg.s_c / bfg.d_c + (bfg.s_c - bep.e_j) / ({dc_wo_expr}) END"
    )
    z_pay_wo_expr = (
        f"CASE WHEN ({h_wo_expr}) > 0.0::double precision "
        f"THEN ({num_wo_expr}) / (1.0::double precision + {GLS_RHO0:.4f}::double precision * ({h_wo_expr})) "
        "ELSE 0.0::double precision END"
    )
    return f"""
    bldg_guard_wo_elig AS MATERIALIZED (
        SELECT bep.npi, bep.building_key, bep.ch, bep.parent_key,
               (br.base_no_zero_ev
                + CASE WHEN (br.present_informative_count - CASE WHEN bep.is_present THEN 1 ELSE 0 END) = 0
                        AND NOT br.eff_is_anchored
                       THEN ({consts.zero_ev:.4f})::double precision ELSE 0.0::double precision END
                + ({z_pay_wo_expr})) AS guard_wo
          FROM bldg_elig_payers AS bep
          JOIN bldg_raw AS br ON br.npi = bep.npi AND br.building_key = bep.building_key
          JOIN bldg_gls_totals AS bgt ON bgt.npi = bep.npi AND bgt.building_key = bep.building_key
          JOIN bldg_family_gls AS bfg
            ON bfg.npi = bep.npi AND bfg.building_key = bep.building_key AND bfg.family_key = bep.family_key
         WHERE bep.is_present OR (br.apply_gap AND br.has_street_row)
    ),
    best_guard_wo_payer AS MATERIALIZED (
        SELECT cand.npi, cand.ch, cand.parent_key,
               MAX(COALESCE(bgw.guard_wo, ob.guard_logit))::double precision AS best_guard_wo_p
          FROM (
              SELECT DISTINCT sp.npi, sp.ch, sp.parent_key
                FROM stage_payer_presence AS sp
                JOIN bldg_raw AS br ON br.npi = sp.npi AND br.building_key = sp.building_key
               WHERE sp.is_informative AND br.apply_gap
          ) AS cand
          JOIN bldg_raw AS ob ON ob.npi = cand.npi AND ob.has_street_row
          LEFT JOIN bldg_guard_wo_elig AS bgw
            ON bgw.npi = ob.npi AND bgw.building_key = ob.building_key
           AND bgw.ch = cand.ch AND bgw.parent_key = cand.parent_key
         GROUP BY cand.npi, cand.ch, cand.parent_key
    ),"""


def _gls_loo_debits_json_ctes_sql(consts: v8_sql.V8ScoreConstants) -> str:
    """Build conservative 6-decimal complete LOO debit and ``bldg_base_logits_json`` CTEs."""
    z_wo_expr = _clamp_logit_sql(
        f"COALESCE(bgw.guard_wo, br.guard_logit) - CASE WHEN br.apply_gap AND bwo.best_guard_wo_p IS NOT NULL "
        f"THEN {COMPETITION_GAMMA:.4f}::double precision * GREATEST(0.0::double precision, bwo.best_guard_wo_p - COALESCE(bgw.guard_wo, br.guard_logit) - {COMPETITION_M0:.4f}::double precision) "
        "ELSE 0.0::double precision END",
        consts.logit_clamp,
    )
    return f"""
    bldg_payer_complete_debits_raw AS (
        SELECT sp.npi, sp.building_key, sp.ch, sp.parent_key, sp.is_informative,
               br.pre_suite_logit::real::double precision AS gl_f32,
               ({z_wo_expr}) AS z_wo,
               CASE WHEN NOT sp.is_informative OR br.pre_suite_logit <= ({z_wo_expr}) THEN 0.0::double precision
                    ELSE CEIL(GREATEST(0.0::double precision, (br.pre_suite_logit::real::double precision - ({z_wo_expr})) - 1e-11::double precision) * 1000000.0::double precision) / 1000000.0::double precision
               END AS d_ceil
          FROM stage_payer_presence AS sp
          JOIN bldg_raw AS br ON br.npi = sp.npi AND br.building_key = sp.building_key
          LEFT JOIN bldg_guard_wo_elig AS bgw
            ON bgw.npi = sp.npi AND bgw.building_key = sp.building_key
           AND bgw.ch = sp.ch AND bgw.parent_key = sp.parent_key
          LEFT JOIN best_guard_wo_payer AS bwo
            ON bwo.npi = sp.npi AND bwo.ch = sp.ch AND bwo.parent_key = sp.parent_key
    ),
    bldg_payer_complete_debits AS MATERIALIZED (
        SELECT npi, building_key, ch, parent_key,
               CASE WHEN NOT is_informative OR d_ceil <= 0.0::double precision THEN 0.0::double precision
                    WHEN FLOOR(100.0::double precision / (1.0::double precision + exp(-(gl_f32 - d_ceil))) + 0.5::double precision)::int
                       > FLOOR(100.0::double precision / (1.0::double precision + exp(-z_wo)) + 0.5::double precision)::int
                    THEN ROUND((d_ceil + 0.000001::double precision)::numeric, 6)::double precision
                    ELSE ROUND(d_ceil::numeric, 6)::double precision
               END AS complete_debit
          FROM bldg_payer_complete_debits_raw
    ),
    bldg_base_logits_json AS MATERIALIZED (
        SELECT npi, building_key,
               jsonb_object_agg(parent_key, complete_debit) AS payer_positive_logits
          FROM bldg_payer_complete_debits
         GROUP BY npi, building_key
    ),"""


def gls_scoring_and_loo_ctes_sql(geo_logit_sql: str, consts: v8_sql.V8ScoreConstants) -> str:
    """Build Two-Level GLS scoring, continuous soft competition gap, and O(1) Sherman-Morrison LOO CTEs."""
    return (
        _gls_family_totals_ctes_sql()
        + _gls_base_and_raw_ctes_sql(geo_logit_sql, consts)
        + _gls_loo_guard_ctes_sql(consts)
        + _gls_loo_debits_json_ctes_sql(consts)
    )


def _office_pre_json_cte_sql(
    consts: v8_sql.V8ScoreConstants,
    *,
    hospital_exists_expr: str,
    hospital_cte_sql: str,
    hospital_join_sql: str,
) -> str:
    """Build ``office_pre_json`` per-row suite-conflict dampening CTE."""
    return f"""{hospital_cte_sql}
    office_pre_json AS MATERIALIZED (
        SELECT sr.location_key, sr.npi, sr.building_key, sr.is_mail,
               COALESCE(br.eff_is_anchored, false) AS is_anchored,
               COALESCE(br.emit_unanchored_zero, false) AS emit_unanchored_zero,
               br.pre_suite_logit,
               COALESCE(scd.should_dampen, false) AS should_dampen,
               CASE WHEN sr.is_mail THEN NULL::varchar(128) ELSE scd.suite_pivotal_parent END AS suite_pivotal_parent,
               COALESCE(blj.payer_positive_logits, '{{}}'::jsonb) AS base_payer_logits,
               CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(br.distinct_payer_count, 0) END AS distinct_payer_count,
               CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(br.distinct_fhir_payer_count, 0) END AS distinct_fhir_payer_count,
               CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(br.distinct_mrf_only_payer_count, 0) END AS distinct_mrf_only_payer_count,
               CASE WHEN sr.is_mail THEN 0::numeric(6,2) ELSE COALESCE(br.fhir_payer_credit, 0::numeric(6,2)) END AS fhir_payer_credit,
               CASE WHEN sr.is_mail THEN 0::numeric(6,2) ELSE COALESCE(br.mrf_only_payer_credit, 0::numeric(6,2)) END AS mrf_only_payer_credit,
               CASE WHEN sr.is_mail THEN false ELSE ({hospital_exists_expr}) END AS is_hospital_facility,
               CASE WHEN sr.is_mail THEN NULL::int ELSE br.min_payer_npi_location_count END AS min_payer_npi_location_count,
               CASE WHEN sr.is_mail THEN ({-consts.logit_clamp:.1f})::double precision
                    WHEN COALESCE(scd.should_dampen, false)
                    THEN LEAST(COALESCE(br.pre_suite_logit, ({-consts.logit_clamp:.1f})::double precision), ({consts.below_default_logit:.4f})::double precision)
                    ELSE COALESCE(br.pre_suite_logit, ({-consts.logit_clamp:.1f})::double precision)
               END AS v5_logit
          FROM stage_rows AS sr
          LEFT JOIN bldg_raw AS br ON NOT sr.is_mail AND br.npi = sr.npi AND br.building_key = sr.building_key
          LEFT JOIN bldg_base_logits_json AS blj
            ON NOT sr.is_mail AND blj.npi = sr.npi AND blj.building_key = sr.building_key
          LEFT JOIN suite_conflict_decisions AS scd
            ON NOT sr.is_mail AND scd.npi = sr.npi AND scd.building_key = sr.building_key AND scd.address_key = sr.street_address_key{hospital_join_sql}
    ),"""


def _office_logits_and_scored_cte_sql() -> str:
    """Build final ``office_logits`` and ``scored`` CTEs with ``_complete_debit: 1``."""
    return """
    office_logits AS (
        SELECT op.location_key, op.building_key, op.is_mail,
               CASE WHEN op.is_mail OR (op.distinct_payer_count = 0 AND NOT op.emit_unanchored_zero) THEN '{}'::jsonb
                    WHEN op.distinct_payer_count = 0 AND op.emit_unanchored_zero THEN jsonb_build_object('_anchored', 0)
                    ELSE op.base_payer_logits
                         || jsonb_build_object('_complete_debit', 1)
                         || CASE WHEN op.is_anchored THEN jsonb_build_object('_anchored', 1)
                                 WHEN op.emit_unanchored_zero THEN jsonb_build_object('_anchored', 0)
                                 ELSE '{}'::jsonb END
                         || CASE WHEN op.pre_suite_logit IS NOT NULL AND op.v5_logit < op.pre_suite_logit
                                 THEN jsonb_build_object(
                                     '_raw_logit',
                                     ROUND((FLOOR((op.pre_suite_logit::real::double precision + 1e-11::double precision) * 1000000.0::double precision) / 1000000.0::double precision)::numeric, 6)::double precision
                                 )
                                 ELSE '{}'::jsonb END
                         || CASE WHEN op.suite_pivotal_parent IS NOT NULL
                                 THEN jsonb_build_object('_suite_pivotal_parent', op.suite_pivotal_parent)
                                 ELSE '{}'::jsonb END
               END AS payer_positive_logits,
               op.distinct_payer_count, op.distinct_fhir_payer_count, op.distinct_mrf_only_payer_count,
               op.fhir_payer_credit, op.mrf_only_payer_credit, op.is_hospital_facility,
               op.min_payer_npi_location_count, op.v5_logit
          FROM office_pre_json AS op
    ),
    scored AS (
        SELECT ol.*, FLOOR(100.0 / (1.0 + exp(-ol.v5_logit)) + 0.5)::smallint AS v5_score
          FROM office_logits AS ol
    )"""


def office_v11_scored_ctes_sql(
    consts: v8_sql.V8ScoreConstants,
    *,
    hospital_exists_expr: str = "false",
    hospital_cte_sql: str = "",
    hospital_join_sql: str = "",
) -> str:
    """Build V11 per-row suite-conflict dampening and final ``payer_positive_logits`` JSONB with ``_complete_debit: 1``."""
    return (
        _office_pre_json_cte_sql(
            consts,
            hospital_exists_expr=hospital_exists_expr,
            hospital_cte_sql=hospital_cte_sql,
            hospital_join_sql=hospital_join_sql,
        )
        + _office_logits_and_scored_cte_sql()
    )


# ---------------------------------------------------------------------------
# Pure Python V11 reference oracle + PyO3 compiled Rust bridge
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PyV11ActivePayer:
    """Canonical active payer for Python/PyO3 V11 Two-Level GLS scoring."""

    channel: str
    parent_key: str
    family_key: str
    n_locs: int
    p: float
    q: float
    llr_pos: float
    llr_neg: float
    n_npis: int = 0
    covered_states: tuple[str, ...] = ()
    npi_states: tuple[str, ...] = ()

    @property
    def is_informative(self) -> bool:
        """Return True when this source carries positive log-likelihood evidence."""
        return self.llr_pos > 0.0


@dataclass(frozen=True)
class PyV11BuildingInput:
    """Per-building input for Python/PyO3 V11 Two-Level GLS scoring."""

    has_cms_doctors: bool
    has_pecos_ffs: bool
    eff_has_nppes_primary: bool
    has_recent_nppes_primary: bool
    has_street_row: bool
    state: str | None
    distance_to_anchor_miles: float | None
    is_distance_anchor: bool
    moved_out_of_state: bool
    present_payer_indices: tuple[int, ...]


@dataclass(frozen=True)
class PyV11BuildingOutput:
    """Per-building output from Python/PyO3 V11 Two-Level GLS scoring."""

    guard_logit: float
    pre_suite_logit: float
    eff_is_anchored: bool
    complete_debits: dict[str, float]


def _extreme_fanout_mult(n_locs: int, is_organization: bool) -> float:
    if is_organization or n_locs <= v8_sql.V8_EXTREME_FANOUT_FREE_LOCS:
        return 1.0
    nl = float(n_locs)
    return min(
        (float(v8_sql.V8_EXTREME_FANOUT_FREE_LOCS) / nl) ** v8_sql.V8_EXTREME_FANOUT_EXP,
        float(v8_sql.V8_EXTREME_FANOUT_TAIL_CAP_LOCS) / nl,
    )


def _geo_logit(dist: float | None, *, is_anchor: bool, moved_oos: bool) -> float:
    if is_anchor:
        return 0.0
    if dist is None:
        return -0.95 if moved_oos else 0.0
    if dist <= 20.0:
        return 0.15
    if dist <= 60.0:
        return 0.0
    if dist <= 150.0:
        return -0.60
    return -1.05


def _normalize_state_code(state: str | None) -> str | None:
    if not state:
        return None
    cleaned = state.strip()
    if len(cleaned) == 2 and cleaned.isascii() and cleaned.isalpha():
        return cleaned.upper()
    return None


def _should_skip_regional(payer: PyV11ActivePayer, state: str | None) -> bool:
    st = _normalize_state_code(state)
    if st is None or payer.n_npis < v8_sql.V8_REGIONAL_SILENCE_MIN_NPIS or not payer.covered_states:
        return False
    covered_states = {code for raw in payer.covered_states if (code := _normalize_state_code(raw)) is not None}
    observed_states = {code for raw in payer.npi_states if (code := _normalize_state_code(raw)) is not None}
    return bool(covered_states) and st not in covered_states and st not in observed_states


def _base_no_zero_ev_py(
    bldg: PyV11BuildingInput,
    *,
    n_doc_bldgs: int,
    n_pecos_bldgs: int,
    eff_has_pri_any: bool,
    is_organization: bool,
) -> float:
    base = -1.20
    if bldg.has_cms_doctors:
        base += 1.35 / (max(1, n_doc_bldgs) ** 0.25)
        if bldg.has_pecos_ffs:
            base += 0.20
    elif bldg.has_pecos_ffs:
        base += 0.90 / (max(1, n_pecos_bldgs) ** 0.25)
    elif n_doc_bldgs > 0:
        base -= 0.30
    if bldg.eff_has_nppes_primary:
        base += 1.55 + (0.50 if bldg.has_recent_nppes_primary else 0.0)
    elif eff_has_pri_any:
        base -= 0.25
    if not is_organization:
        base += _geo_logit(
            bldg.distance_to_anchor_miles,
            is_anchor=bldg.is_distance_anchor,
            moved_oos=bldg.moved_out_of_state,
        )
    return base


@dataclass(frozen=True)
class _BuildingGlsState:
    bldg: PyV11BuildingInput
    present_indices: frozenset[int]
    e_by_payer: dict[int, float]
    fam_sum_by_key: dict[str, float]
    num: float
    base_no_zev: float
    eff_anc: bool
    n_pres_inf: int
    guard: float


def _enrich_payers_with_present_states(
    buildings: Sequence[PyV11BuildingInput],
    active_payers: Sequence[PyV11ActivePayer],
) -> list[PyV11ActivePayer]:
    """Auto-union present building states into each payer's observed ``npi_states``."""
    observed_by_idx: dict[int, set[str]] = defaultdict(set)
    for bldg in buildings:
        st = _normalize_state_code(bldg.state)
        if st is None:
            continue
        for idx in bldg.present_payer_indices:
            if 0 <= idx < len(active_payers):
                observed_by_idx[idx].add(st)
    enriched_payers: list[PyV11ActivePayer] = []
    for idx, payer in enumerate(active_payers):
        merged_states = {code for raw in payer.npi_states if (code := _normalize_state_code(raw)) is not None}
        merged_states |= observed_by_idx.get(idx, set())
        enriched_payers.append(
            PyV11ActivePayer(
                channel=payer.channel,
                parent_key=payer.parent_key,
                family_key=payer.family_key,
                n_locs=payer.n_locs,
                p=payer.p,
                q=payer.q,
                llr_pos=payer.llr_pos,
                llr_neg=payer.llr_neg,
                n_npis=payer.n_npis,
                covered_states=payer.covered_states,
                npi_states=tuple(sorted(merged_states)),
            )
        )
    return enriched_payers


def _build_state_gls_map(
    buildings: Sequence[PyV11BuildingInput],
    active_payers: Sequence[PyV11ActivePayer],
    is_regionally_skipped: Callable[[PyV11ActivePayer, str | None], bool],
) -> dict[str | None, tuple[list[int], dict[str, int], float]]:
    """Compute per-state eligible informative payers, family counts, and GLS total H."""
    gls_by_state: dict[str | None, tuple[list[int], dict[str, int], float]] = {}
    for bldg in buildings:
        norm_st = _normalize_state_code(bldg.state)
        if norm_st in gls_by_state:
            continue
        eligible_indices = [
            idx
            for idx, payer in enumerate(active_payers)
            if payer.is_informative and not is_regionally_skipped(payer, norm_st)
        ]
        count_by_family: dict[str, int] = defaultdict(int)
        for idx in eligible_indices:
            count_by_family[active_payers[idx].family_key] += 1
        h_sum = sum(nc / gls_family_denom(nc) for nc in count_by_family.values())
        gls_by_state[norm_st] = (eligible_indices, dict(count_by_family), h_sum)
    return gls_by_state


def _evaluate_building_gls_state(
    bldg: PyV11BuildingInput,
    active_payers: Sequence[PyV11ActivePayer],
    state_entry: tuple[list[int], dict[str, int], float],
    *,
    n_doc_bldgs: int,
    n_pecos_bldgs: int,
    eff_has_pri_any: bool,
    is_organization: bool,
) -> _BuildingGlsState:
    """Evaluate one building's Two-Level GLS guard logit and cached family sums."""
    eligible_indices, count_by_family, h_sum = state_entry
    present_indices = frozenset(bldg.present_payer_indices)
    fam_sum_by_key: dict[str, float] = defaultdict(float)
    e_by_payer: dict[int, float] = {}
    n_pres_inf = 0
    for idx in eligible_indices:
        payer = active_payers[idx]
        if idx in present_indices:
            n_pres_inf += 1
            ej_val = payer.llr_pos * _extreme_fanout_mult(payer.n_locs, is_organization)
        else:
            ej_val = payer.llr_neg
        e_by_payer[idx] = ej_val
        fam_sum_by_key[payer.family_key] += ej_val
    num = sum(fam_sum_by_key[fam_key] / gls_family_denom(nc) for fam_key, nc in count_by_family.items())
    z_pay = (num / (1.0 + GLS_RHO0 * h_sum)) if h_sum > 0.0 else 0.0
    base_no_zev = _base_no_zero_ev_py(
        bldg,
        n_doc_bldgs=n_doc_bldgs,
        n_pecos_bldgs=n_pecos_bldgs,
        eff_has_pri_any=eff_has_pri_any,
        is_organization=is_organization,
    )
    eff_anc = bldg.has_cms_doctors or bldg.has_pecos_ffs or bldg.eff_has_nppes_primary
    zero_ev = -1.50 if (n_pres_inf == 0 and not eff_anc) else 0.0
    return _BuildingGlsState(
        bldg=bldg,
        present_indices=present_indices,
        e_by_payer=e_by_payer,
        fam_sum_by_key=dict(fam_sum_by_key),
        num=num,
        base_no_zev=base_no_zev,
        eff_anc=eff_anc,
        n_pres_inf=n_pres_inf,
        guard=base_no_zev + zero_ev + z_pay,
    )


def _guard_without_payer(
    state: _BuildingGlsState,
    p_idx: int,
    active_payers: Sequence[PyV11ActivePayer],
    gls_by_state: Mapping[str | None, tuple[list[int], dict[str, int], float]],
) -> float:
    """Compute exact Sherman-Morrison guard logit after removing ``p_idx``."""
    if p_idx not in state.e_by_payer:
        return state.guard
    _, count_by_family, h_sum = gls_by_state[_normalize_state_code(state.bldg.state)]
    fam = active_payers[p_idx].family_key
    nc = count_by_family[fam]
    dc = gls_family_denom(nc)
    sc = state.fam_sum_by_key[fam]
    if nc <= 1:
        h_wo = max(0.0, h_sum - 1.0 / dc)
        num_wo = state.num - sc / dc
    else:
        dc_wo = gls_family_denom(nc - 1)
        h_wo = max(0.0, h_sum - nc / dc + (nc - 1) / dc_wo)
        num_wo = state.num - sc / dc + (sc - state.e_by_payer[p_idx]) / dc_wo
    z_wo = (num_wo / (1.0 + GLS_RHO0 * h_wo)) if h_wo > 0.0 else 0.0
    rem_pres = state.n_pres_inf - (1 if p_idx in state.present_indices else 0)
    zev_wo = -1.50 if (rem_pres == 0 and not state.eff_anc) else 0.0
    return state.base_no_zev + zev_wo + z_wo


def _compute_building_complete_debits(
    bidx: int,
    states: Sequence[_BuildingGlsState],
    pre_suite_logits: Sequence[float],
    active_payers: Sequence[PyV11ActivePayer],
    gls_by_state: Mapping[str | None, tuple[list[int], dict[str, int], float]],
    *,
    apply_gap: bool,
    best_wo_by_payer: dict[int, float],
) -> dict[str, float]:
    """Compute per-payer complete monotonic LOO debits for one building."""
    state = states[bidx]
    debit_by_parent: dict[str, float] = {}
    for p_idx in state.bldg.present_payer_indices:
        payer = active_payers[p_idx]
        if not payer.is_informative:
            debit_by_parent[payer.parent_key] = 0.0
            continue
        g_wo = _guard_without_payer(state, p_idx, active_payers, gls_by_state)
        gap_wo = 0.0
        if apply_gap:
            if p_idx not in best_wo_by_payer:
                street_vals = [
                    _guard_without_payer(other, p_idx, active_payers, gls_by_state)
                    for other in states
                    if other.bldg.has_street_row
                ]
                best_wo_by_payer[p_idx] = max(street_vals) if street_vals else float("-inf")
            best_wo = best_wo_by_payer[p_idx]
            if math.isfinite(best_wo):
                gap_wo = COMPETITION_GAMMA * max(0.0, best_wo - g_wo - COMPETITION_M0)
        z_wo = max(-15.0, min(15.0, g_wo - gap_wo))
        debit_by_parent[payer.parent_key] = max(0.0, pre_suite_logits[bidx] - z_wo)
    return debit_by_parent


_U32_MAX = 0xFFFF_FFFF
_U64_MAX = 0xFFFF_FFFF_FFFF_FFFF


def _require_uint(value: int, *, upper: int, label: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value > upper:
        raise ValueError(f"{label} must be an unsigned integer in 0..={upper}, got {value!r}")


def _validate_v11_py_inputs(
    buildings: Sequence[PyV11BuildingInput],
    active_payers: Sequence[PyV11ActivePayer],
    *,
    n_doc_bldgs: int = 0,
    n_pecos_bldgs: int = 0,
) -> None:
    """Validate building distances, payer indices, and unsigned counts for strict parity with PyO3."""
    _require_uint(n_doc_bldgs, upper=_U32_MAX, label="n_doc_bldgs")
    _require_uint(n_pecos_bldgs, upper=_U32_MAX, label="n_pecos_bldgs")
    for payer in active_payers:
        _require_uint(payer.n_locs, upper=_U32_MAX, label="n_locs")
        _require_uint(payer.n_npis, upper=_U64_MAX, label="n_npis")
    payer_count = len(active_payers)
    for bldg in buildings:
        if bldg.distance_to_anchor_miles is not None and not math.isfinite(bldg.distance_to_anchor_miles):
            raise ValueError("distance_to_anchor_miles must be finite")
        for p_idx in bldg.present_payer_indices:
            if isinstance(p_idx, bool) or not isinstance(p_idx, int) or p_idx < 0 or p_idx >= payer_count:
                raise ValueError(f"present_payer_indices element {p_idx} out of range for {payer_count} active payers")


def score_npi_v11_py(
    buildings: Sequence[PyV11BuildingInput],
    active_payers: Sequence[PyV11ActivePayer],
    *,
    n_doc_bldgs: int,
    n_pecos_bldgs: int,
    eff_has_pri_any: bool,
    is_organization: bool,
    is_regionally_skipped: Callable[[PyV11ActivePayer, str | None], bool] = _should_skip_regional,
) -> list[PyV11BuildingOutput]:
    """Pure-Python reference oracle for V11 Two-Level GLS scoring and O(1) Sherman-Morrison LOO."""
    _validate_v11_py_inputs(buildings, active_payers, n_doc_bldgs=n_doc_bldgs, n_pecos_bldgs=n_pecos_bldgs)
    if not buildings:
        return []
    enriched_payers = _enrich_payers_with_present_states(buildings, active_payers)
    gls_by_state = _build_state_gls_map(buildings, enriched_payers, is_regionally_skipped)
    states = [
        _evaluate_building_gls_state(
            bldg,
            enriched_payers,
            gls_by_state[_normalize_state_code(bldg.state)],
            n_doc_bldgs=n_doc_bldgs,
            n_pecos_bldgs=n_pecos_bldgs,
            eff_has_pri_any=eff_has_pri_any,
            is_organization=is_organization,
        )
        for bldg in buildings
    ]
    street_guards = [st.guard for st in states if st.bldg.has_street_row]
    best_guard = max(street_guards) if street_guards else float("-inf")
    apply_gap = (not is_organization) and len(buildings) >= 2 and math.isfinite(best_guard)
    pre_suite_logits = [
        max(
            -15.0,
            min(
                15.0,
                st.guard - (COMPETITION_GAMMA * max(0.0, best_guard - st.guard - COMPETITION_M0) if apply_gap else 0.0),
            ),
        )
        for st in states
    ]
    best_wo_by_payer: dict[int, float] = {}
    return [
        PyV11BuildingOutput(
            guard_logit=st.guard,
            pre_suite_logit=pre_suite_logits[bidx],
            eff_is_anchored=st.eff_anc,
            complete_debits=_compute_building_complete_debits(
                bidx,
                states,
                pre_suite_logits,
                enriched_payers,
                gls_by_state,
                apply_gap=apply_gap,
                best_wo_by_payer=best_wo_by_payer,
            ),
        )
        for bidx, st in enumerate(states)
    ]


def _serialize_v11_native_request(
    buildings: Sequence[PyV11BuildingInput],
    active_payers: Sequence[PyV11ActivePayer],
    *,
    n_doc_bldgs: int,
    n_pecos_bldgs: int,
    eff_has_pri_any: bool,
    is_organization: bool,
) -> str:
    """Serialize V11 building and payer inputs to JSON for the PyO3 Rust scorer."""
    request_by_field = {
        "buildings": [
            {
                "has_cms_doctors": bldg.has_cms_doctors,
                "has_pecos_ffs": bldg.has_pecos_ffs,
                "eff_has_nppes_primary": bldg.eff_has_nppes_primary,
                "has_recent_nppes_primary": bldg.has_recent_nppes_primary,
                "has_street_row": bldg.has_street_row,
                "state": bldg.state,
                "distance_to_anchor_miles": bldg.distance_to_anchor_miles,
                "is_distance_anchor": bldg.is_distance_anchor,
                "moved_out_of_state": bldg.moved_out_of_state,
                "present_payer_indices": list(bldg.present_payer_indices),
            }
            for bldg in buildings
        ],
        "active_payers": [
            {
                "channel": payer.channel,
                "parent_key": payer.parent_key,
                "family_key": payer.family_key,
                "n_locs": payer.n_locs,
                "p": payer.p,
                "q": payer.q,
                "llr_pos": payer.llr_pos,
                "llr_neg": payer.llr_neg,
                "n_npis": payer.n_npis,
                "covered_states": list(payer.covered_states),
                "npi_states": list(payer.npi_states),
            }
            for payer in active_payers
        ],
        "n_doc_bldgs": int(n_doc_bldgs),
        "n_pecos_bldgs": int(n_pecos_bldgs),
        "eff_has_pri_any": bool(eff_has_pri_any),
        "is_organization": bool(is_organization),
    }
    return json.dumps(request_by_field, allow_nan=False)


def score_npi_v11_native(
    buildings: Sequence[PyV11BuildingInput],
    active_payers: Sequence[PyV11ActivePayer],
    *,
    n_doc_bldgs: int,
    n_pecos_bldgs: int,
    eff_has_pri_any: bool,
    is_organization: bool,
) -> list[PyV11BuildingOutput]:
    """Run compiled Rust V11 Two-Level GLS via PyO3 ``ptg2_address_canon`` with Python fallback."""
    _validate_v11_py_inputs(buildings, active_payers, n_doc_bldgs=n_doc_bldgs, n_pecos_bldgs=n_pecos_bldgs)
    try:
        native = importlib.import_module("ptg2_address_canon")
        version_fn = getattr(native, "address_corroboration_scoring_version", None)
        native_version = int(version_fn()) if callable(version_fn) else None
        scorer = getattr(native, "v11_score_npi_gls_json", None) if native_version == v8_sql.SCORING_VERSION else None
    except ImportError:
        scorer = None
    if scorer is None:
        return score_npi_v11_py(
            buildings,
            active_payers,
            n_doc_bldgs=n_doc_bldgs,
            n_pecos_bldgs=n_pecos_bldgs,
            eff_has_pri_any=eff_has_pri_any,
            is_organization=is_organization,
        )
    serialized = _serialize_v11_native_request(
        buildings,
        active_payers,
        n_doc_bldgs=n_doc_bldgs,
        n_pecos_bldgs=n_pecos_bldgs,
        eff_has_pri_any=eff_has_pri_any,
        is_organization=is_organization,
    )
    decoded_entries = json.loads(scorer(serialized))
    return [
        PyV11BuildingOutput(
            guard_logit=float(entry["guard_logit"]),
            pre_suite_logit=float(entry["pre_suite_logit"]),
            eff_is_anchored=bool(entry["eff_is_anchored"]),
            complete_debits={
                str(parent_key): float(debit_val) for parent_key, debit_val in entry["complete_debits"].items()
            },
        )
        for entry in decoded_entries
    ]


def _family_set(pairs: frozenset[tuple[str, str]], family_by_parent: Mapping[str, str]) -> set[str]:
    return {family_by_parent.get(parent, parent) for _, parent in pairs}


def _count_contradicting_families(
    med_buildings: Sequence[v10.PyRevokeBuilding],
    pri_buildings: Sequence[v10.PyRevokeBuilding],
    pri_present_families: set[str],
    family_by_parent: Mapping[str, str],
    is_regionally_skipped: Callable[[str, str, str | None], bool],
) -> int:
    """Count distinct echo families supporting medical anchors while contradicting all primary sites."""
    contradicting_families: set[str] = set()
    for med_bldg in med_buildings:
        for ch, parent in med_bldg.positive_payers:
            fam = family_by_parent.get(parent, parent)
            if fam in pri_present_families:
                continue
            if any(not is_regionally_skipped(ch, parent, pri_bldg.state) for pri_bldg in pri_buildings):
                contradicting_families.add(fam)
    return len(contradicting_families)


def _has_nearby_medical_anchor(
    pri_buildings: Sequence[v10.PyRevokeBuilding],
    med_buildings: Sequence[v10.PyRevokeBuilding],
) -> bool:
    return any(
        v10._haversine_py(pg, mg) <= GEO_NEAR_MILES
        for pri_bldg in pri_buildings
        for med_bldg in med_buildings
        if (pg := v10._normalize_geo_py(pri_bldg.geo)) is not None
        and (mg := v10._normalize_geo_py(med_bldg.geo)) is not None
    )


def _has_disjoint_states(
    pri_states: set[str],
    med_buildings: Sequence[v10.PyRevokeBuilding],
) -> bool:
    med_states = {bldg.state for bldg in med_buildings if bldg.state}
    return bool(pri_states) and bool(med_states) and not (pri_states & med_states)


def _should_revoke_zero_pri(
    pri_buildings: Sequence[v10.PyRevokeBuilding],
    med_buildings: Sequence[v10.PyRevokeBuilding],
    pri_states: set[str],
    pri_present_families: set[str],
    family_by_parent: Mapping[str, str],
    is_regionally_skipped: Callable[[str, str, str | None], bool],
) -> bool:
    if not med_buildings:
        return False
    u_pri = _count_contradicting_families(
        med_buildings, pri_buildings, pri_present_families, family_by_parent, is_regionally_skipped
    )
    if u_pri >= STALE_PRIMARY_REVOKE_LOCAL_ZERO_MIN_CONTRADICTING:
        return True
    if u_pri < STALE_PRIMARY_REVOKE_MIN_CONTRADICTING:
        return False
    min_d = v10._min_distance_py(pri_buildings, med_buildings)
    is_disjoint = _has_disjoint_states(pri_states, med_buildings)
    return (is_disjoint and (min_d is None or min_d > GEO_NEAR_MILES)) or (min_d is not None and min_d > GEO_NEAR_MILES)


def _should_revoke_one_pri(
    pri_buildings: Sequence[v10.PyRevokeBuilding],
    med_buildings: Sequence[v10.PyRevokeBuilding],
    pri_states: set[str],
    pri_present_families: set[str],
    family_by_parent: Mapping[str, str],
    is_regionally_skipped: Callable[[str, str, str | None], bool],
) -> bool:
    med_doc_buildings = [bldg for bldg in med_buildings if bldg.has_doc]
    if (
        not med_doc_buildings
        or max(len(_family_set(bldg.positive_payers, family_by_parent)) for bldg in med_doc_buildings)
        < STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS
    ):
        return False
    u_pri = _count_contradicting_families(
        med_doc_buildings, pri_buildings, pri_present_families, family_by_parent, is_regionally_skipped
    )
    if u_pri < STALE_PRIMARY_REVOKE_MIN_CONTRADICTING:
        return False
    min_d = v10._min_distance_py(pri_buildings, med_doc_buildings)
    if min_d is not None and min_d > STALE_PRIMARY_REVOKE_FAR_MILES:
        return True
    pri_pos_families = set().union(*(_family_set(bldg.positive_payers, family_by_parent) for bldg in pri_buildings))
    med_doc_pos_families = set().union(
        *(_family_set(bldg.positive_payers, family_by_parent) for bldg in med_doc_buildings)
    )
    return (
        bool(pri_pos_families)
        and _has_disjoint_states(pri_states, med_doc_buildings)
        and (min_d is None or min_d > GEO_NEAR_MILES)
        and pri_pos_families.issubset(med_doc_pos_families)
    )


def should_revoke_primary_v11(
    buildings: Sequence[v10.PyRevokeBuilding],
    family_by_parent: Mapping[str, str],
    *,
    is_organization: bool = False,
    has_recent_registry_activity: bool = False,
    is_stale_60m_registry: bool = False,
    is_regionally_skipped: Callable[[str, str, str | None], bool] = lambda _c, _p, _s: False,
) -> bool:
    """Pure-Python V11 family-based hardened stale-primary revocation matching Rust and SQL."""
    pri_buildings = [bldg for bldg in buildings if bldg.has_pri]
    if is_organization or has_recent_registry_activity or not pri_buildings:
        return False
    if any(bldg.has_recent_pri or bldg.has_doc or bldg.has_pecos for bldg in pri_buildings):
        return False
    med_raw_buildings = [bldg for bldg in buildings if bldg.has_doc or bldg.has_pecos]
    if _has_nearby_medical_anchor(pri_buildings, med_raw_buildings):
        return False
    best_pri_fams = max(len(_family_set(bldg.positive_payers, family_by_parent)) for bldg in pri_buildings)
    if best_pri_fams > STALE_PRIMARY_REVOKE_MAX_PAYERS:
        return False
    has_pri_geo = any(v10._normalize_geo_py(bldg.geo) is not None for bldg in pri_buildings)
    med_buildings = [
        bldg
        for bldg in med_raw_buildings
        if len(_family_set(bldg.positive_payers, family_by_parent)) >= 2
        and (v10._normalize_geo_py(bldg.geo) is not None or not has_pri_geo)
    ]
    pri_states = {bldg.state for bldg in pri_buildings if bldg.state}
    pri_present_families = set().union(*(_family_set(bldg.present_payers, family_by_parent) for bldg in pri_buildings))
    if best_pri_fams == 0:
        return _should_revoke_zero_pri(
            pri_buildings, med_buildings, pri_states, pri_present_families, family_by_parent, is_regionally_skipped
        )
    if not is_stale_60m_registry:
        return False
    return _should_revoke_one_pri(
        pri_buildings, med_buildings, pri_states, pri_present_families, family_by_parent, is_regionally_skipped
    )
