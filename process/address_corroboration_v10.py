# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Scoring Version 10 (V10-C) Python reference and PostgreSQL SQL CTE builders.

Implements continuous pairwise co-contracting silence (``PPCC-Cont``),
hardened stale-primary revocation, conditional local secondary relief,
``FullMargin`` dual-logit capping, and monotonic fixed-anchor O(1) LOO debits
matching the compiled Rust scorer in ``address_corroboration_v10.rs``.
"""

from __future__ import annotations

import math
import re
import struct
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date

from process import address_corroboration_v8_sql as v8_sql

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def validate_iso_date_literal(value: str | None, label: str = "date") -> str | None:
    """Validate an optional ``YYYY-MM-DD`` literal before SQL ``DATE`` interpolation."""
    if value is None:
        return None
    if not isinstance(value, str) or not _ISO_DATE_RE.fullmatch(value):
        raise ValueError(f"invalid ISO {label}: {value!r}")
    date.fromisoformat(value)
    return value


SILENCE_COCONTRACT_PRIOR = 0.75
STALE_PRIMARY_LOOKBACK_MONTHS = 60
STALE_PRIMARY_REVOKE_MAX_PAYERS = 1
STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS = 3
STALE_PRIMARY_REVOKE_MIN_CONTRADICTING = 2
STALE_PRIMARY_REVOKE_LOCAL_ZERO_MIN_CONTRADICTING = 3
STALE_PRIMARY_REVOKE_FAR_MILES = 60.0
GEO_NEAR_MILES = 20.0
ABSENCE_SENSITIVITY_CAP = 0.80
ABSENCE_LLR_TEMPER = 0.85
MAX_SAFE_Q = 0.999999


def quantize_f32_for_storage(value: float) -> float:
    """Round half-away-from-zero to 6 decimals then IEEE-754 float32 matching Rust/PostgreSQL."""
    val = float(value)
    rounded = math.copysign(math.floor(abs(val) * 1_000_000.0 + 0.5) / 1_000_000.0, val)
    return float(struct.unpack("<f", struct.pack("<f", rounded))[0])


def llr_neg_at_pi(p_val: float, q_val: float, base_llr_neg: float, pi_val: float) -> float:
    """Random-exposure Dawid-Skene negative LLR at contracting probability ``pi_val``."""
    if pi_val >= 1.0 - 1e-12:
        return float(base_llr_neg)
    if pi_val <= 0.0:
        return 0.0
    pi_c = max(0.0, min(1.0, float(pi_val)))
    p_neg = max(0.0, min(ABSENCE_SENSITIVITY_CAP, float(p_val)))
    q_safe = max(0.0, min(MAX_SAFE_Q, float(q_val)))
    num = max(1e-12, 1.0 - pi_c * p_neg)
    den = max(1e-12, 1.0 - pi_c * q_safe)
    return min(0.0, ABSENCE_LLR_TEMPER * math.log(num / den))


def _llr_neg_at_pi_sql(p_expr: str, q_expr: str, base_neg_expr: str, pi_expr: str) -> str:
    pi_c = f"LEAST(1.0::double precision, GREATEST(0.0::double precision, ({pi_expr})))"
    p_neg = f"LEAST({ABSENCE_SENSITIVITY_CAP:.2f}::double precision, GREATEST(0.0::double precision, ({p_expr})))"
    q_safe = f"LEAST({MAX_SAFE_Q:.6f}::double precision, GREATEST(0.0::double precision, ({q_expr})))"
    ratio = f"(GREATEST(1e-12::double precision, 1.0 - ({pi_c}) * ({p_neg})) / GREATEST(1e-12::double precision, 1.0 - ({pi_c}) * ({q_safe})))"
    return (
        f"CASE WHEN ({pi_expr}) >= (1.0 - 1e-12)::double precision THEN ({base_neg_expr}) "
        f"WHEN ({pi_expr}) <= 0.0::double precision THEN 0.0::double precision "
        f"ELSE LEAST(0.0::double precision, {ABSENCE_LLR_TEMPER:.2f}::double precision * ln({ratio})) END"
    )


def _haversine_expr(lat1: str, lon1: str, lat2: str, lon2: str) -> str:
    return (
        "2.0 * 3958.7613 * asin(sqrt(LEAST(1.0, GREATEST(0.0, "
        f"power(sin(radians(({lat1}) - ({lat2})) * 0.5), 2) + "
        f"cos(radians({lat2})) * cos(radians({lat1})) * "
        f"power(sin(radians(({lon1}) - ({lon2})) * 0.5), 2)))))"
    )


def _clamp_logit_sql(expr: str, clamp: float) -> str:
    return f"LEAST({clamp:.1f}::double precision, GREATEST(({-clamp:.1f})::double precision, ({expr})))"


def _score_from_logit_sql(expr: str, clamp: float) -> str:
    return f"FLOOR(100.0 / (1.0 + exp(-({_clamp_logit_sql(expr, clamp)}))) + 0.5)"


def _regional_skip_join_pred_sql(state_expr: str, src_alias: str, ps_alias: str) -> str:
    """Return a pure join-based regional-skip predicate (zero SubPlans) given ``LEFT JOIN npi_payer_states``."""
    min_npis = v8_sql.V8_REGIONAL_SILENCE_MIN_NPIS
    return (
        f"({state_expr} IS NOT NULL "
        f"AND {src_alias}.source_n_npis >= {min_npis} "
        f"AND {src_alias}.covered_states IS NOT NULL "
        f"AND cardinality({src_alias}.covered_states) >= 1 "
        f"AND NOT ({state_expr} = ANY({src_alias}.covered_states)) "
        f"AND {ps_alias}.npi IS NULL)"
    )


def _bldg_payer_votes_ctes_sql() -> str:
    """Aggregate per-building channel counts, credits, min fan-out, and top-2 votes."""
    return """
    bldg_payer_votes AS MATERIALIZED (
        SELECT npi, building_key,
               COUNT(*)::int AS distinct_payer_count,
               COUNT(*) FILTER (WHERE ch = 'f')::int AS distinct_fhir_payer_count,
               COUNT(*) FILTER (WHERE ch = 'm')::int AS distinct_mrf_only_payer_count,
               COUNT(*) FILTER (WHERE is_pos)::int AS positive_payer_count,
               LEAST(9999.99, ROUND(COALESCE(SUM(unit_credit ORDER BY unit_credit ASC, parent_key COLLATE "C" ASC) FILTER (WHERE ch = 'f'), 0)::numeric, 2))::numeric(6, 2) AS fhir_payer_credit,
               LEAST(9999.99, ROUND(COALESCE(SUM(unit_credit ORDER BY unit_credit ASC, parent_key COLLATE "C" ASC) FILTER (WHERE ch = 'm'), 0)::numeric, 2))::numeric(6, 2) AS mrf_only_payer_credit,
               MIN(n_locs)::int AS min_payer_npi_location_count,
               SUM(pos_logit)::double precision AS pos_sum,
               (ARRAY_AGG(pos_logit ORDER BY pos_logit DESC))[1]::double precision AS max1_pos,
               COALESCE((ARRAY_AGG(pos_logit ORDER BY pos_logit DESC))[2], 0.0::double precision)::double precision AS max2_pos
          FROM stage_payer_presence
         GROUP BY npi, building_key
    ),
    bldg_payer_counts AS MATERIALIZED (
        SELECT sb.npi, sb.building_key,
               COALESCE(bpv.distinct_payer_count, 0)::int AS distinct_payer_count,
               COALESCE(bpv.distinct_fhir_payer_count, 0)::int AS distinct_fhir_payer_count,
               COALESCE(bpv.distinct_mrf_only_payer_count, 0)::int AS distinct_mrf_only_payer_count,
               COALESCE(bpv.positive_payer_count, 0)::int AS positive_payer_count,
               COALESCE(bpv.fhir_payer_credit, 0::numeric)::numeric(6, 2) AS fhir_payer_credit,
               COALESCE(bpv.mrf_only_payer_credit, 0::numeric)::numeric(6, 2) AS mrf_only_payer_credit,
               bpv.min_payer_npi_location_count,
               COALESCE(bpv.pos_sum, 0.0::double precision) AS pos_sum,
               COALESCE(bpv.max1_pos, 0.0::double precision) AS max1_pos,
               COALESCE(bpv.max2_pos, 0.0::double precision) AS max2_pos
          FROM stage_buildings_raw AS sb
          LEFT JOIN bldg_payer_votes AS bpv ON bpv.npi = sb.npi AND bpv.building_key = sb.building_key
    ),"""


def active_and_stage_payer_ctes_sql() -> str:
    """Materialize active canonical payers, stage-scoped presence, and per-site vote aggregates."""
    return """
    npi_active_payers AS MATERIALIZED (
        SELECT DISTINCT ON (u.npi, u.ch, u.parent_key)
               u.npi, u.ch, u.parent_key, u.neg_logit, u.sens_p, u.fp_q, u.covered_states, u.source_n_npis
          FROM (
              SELECT npi, 'f'::char(1) AS ch, parent_key, neg_logit, sens_p, fp_q, covered_states, source_n_npis
                FROM fhir_weighted
              UNION ALL
              SELECT npi, 'm'::char(1) AS ch, parent_key, neg_logit, sens_p, fp_q, covered_states, source_n_npis
                FROM mrf_weighted
          ) AS u
         ORDER BY u.npi, u.ch, u.parent_key
    ),
    stage_payer_presence AS MATERIALIZED (
        SELECT u.npi, u.building_key, u.ch, u.parent_key, u.n_locs, u.unit_credit,
               u.pos_logit, u.neg_logit, (u.pos_logit > 0.0) AS is_pos
          FROM (
              SELECT npi, building_key, 'f'::char(1) AS ch, parent_key, n_locs, unit_credit, pos_logit, neg_logit
                FROM fhir_weighted
              UNION ALL
              SELECT npi, building_key, 'm'::char(1) AS ch, parent_key, n_locs, unit_credit, pos_logit, neg_logit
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
    """Summarize per-NPI primary, medical anchor, and stage-building counts."""
    min_payers = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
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
               COALESCE(MAX(bpc.positive_payer_count) FILTER (WHERE sb.has_nppes_primary), 0)::int AS best_pri_payers,
               bool_or(sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL) AS has_doc_geo,
               bool_or(sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_payer_count >= {min_payers}) AS has_corr_doc_geo,
               bool_or(sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_payer_count >= {min_payers}) AS has_corr_pecos_geo,
               bool_or(sb.has_cms_doctors AND bpc.positive_payer_count >= {min_payers}) AS has_corr_doc_any,
               bool_or(sb.has_pecos_ffs AND bpc.positive_payer_count >= {min_payers}) AS has_corr_pecos_any,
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
    """Filter candidate NPIs eligible for hardened V10 stale-primary revocation using hash anti-joins."""
    recent_iso = validate_iso_date_literal(consts.recent_cutoff_iso, "recent_cutoff_iso")
    stale_iso = validate_iso_date_literal(stale_cutoff_iso, "stale_primary_cutoff_iso")
    recent_expr = (
        f"DATE '{recent_iso}'" if recent_iso else f"(CURRENT_DATE - INTERVAL '{consts.recent_months} months')::date"
    )
    stale_expr = f"DATE '{stale_iso}'" if stale_iso else f"({recent_expr} - INTERVAL '36 months')::date"
    npi_join = f"LEFT JOIN {db_schema}.npi AS n ON n.npi = ps.npi" if has_npi_registry_dates else ""
    reg_date_expr = "GREATEST(n.last_update_date, n.certification_date)" if has_npi_registry_dates else "NULL::date"
    near_dist = _haversine_expr("p.lat", "p.lon", "m.lat", "m.lon")
    return f"""
    revoke_pre_candidates AS MATERIALIZED (
        SELECT ps.npi, ps.has_pri_geo, ps.best_pri_payers,
               (({reg_date_expr}) <= {stale_expr}) IS TRUE AS is_stale_60m_registry
          FROM npi_primary_summary AS ps
          {npi_join}
         WHERE NOT ps.is_org
           AND ps.has_pri_any
           AND NOT ps.has_recent_pri_any
           AND NOT ps.any_pri_has_med
           AND ps.best_pri_payers <= {STALE_PRIMARY_REVOKE_MAX_PAYERS}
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
        SELECT pc.npi, pc.has_pri_geo, pc.best_pri_payers, pc.is_stale_60m_registry
          FROM revoke_pre_candidates AS pc
          LEFT JOIN revoke_nearby_med_npis AS rnm ON rnm.npi = pc.npi
         WHERE rnm.npi IS NULL
    ),"""


def _revoke_sites_ctes_sql() -> str:
    """Materialize primary sites, branch-qualified medical sites, and primary payers for revocation."""
    min_payers = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
    return f"""
    revoke_pri_sites AS MATERIALIZED (
        SELECT sb.npi, sb.building_key, sb.bldg_state, sb.lat, sb.lon
          FROM stage_buildings_raw AS sb
          JOIN revoke_candidate_npis AS rc ON rc.npi = sb.npi
         WHERE sb.has_nppes_primary
    ),
    revoke_med_qual AS MATERIALIZED (
        SELECT sb.npi, sb.building_key, sb.has_cms_doctors, sb.bldg_state, sb.lat, sb.lon,
               bpc.positive_payer_count
          FROM stage_buildings_raw AS sb
          JOIN revoke_candidate_npis AS rc ON rc.npi = sb.npi
          JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
         WHERE (sb.has_cms_doctors OR sb.has_pecos_ffs)
           AND bpc.positive_payer_count >= {min_payers}
           AND ((sb.lat IS NOT NULL AND sb.lon IS NOT NULL) OR NOT rc.has_pri_geo)
           AND (rc.best_pri_payers = 0 OR sb.has_cms_doctors)
    ),
    revoke_pri_payers AS MATERIALIZED (
        SELECT DISTINCT sp.npi, sp.ch, sp.parent_key, sp.is_pos
          FROM stage_payer_presence AS sp
          JOIN revoke_pri_sites AS ps ON ps.npi = sp.npi AND ps.building_key = sp.building_key
    ),"""


def _revoke_pair_ctes_sql() -> str:
    """Set-based medical aggregate, distance, disjoint-state, and contradicting-payer CTEs."""
    dist_pm = _haversine_expr("p.lat", "p.lon", "m.lat", "m.lon")
    skip_pred = _regional_skip_join_pred_sql("pb.bldg_state", "ap", "ps")
    return f"""
    revoke_med_agg AS (
        SELECT npi, COUNT(*)::int AS med_cnt,
               COALESCE(MAX(positive_payer_count) FILTER (WHERE has_cms_doctors), 0)::int AS max_med_doc_payers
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
    ),
    revoke_u_pri AS (
        SELECT sp.npi, COUNT(DISTINCT (sp.ch, sp.parent_key))::int AS u_pri
          FROM revoke_med_qual AS m
          JOIN stage_payer_presence AS sp
            ON sp.npi = m.npi AND sp.building_key = m.building_key AND sp.is_pos
          LEFT JOIN revoke_pri_payers AS rp
            ON rp.npi = sp.npi AND rp.ch = sp.ch AND rp.parent_key = sp.parent_key
          JOIN npi_active_payers AS ap
            ON ap.npi = sp.npi AND ap.ch = sp.ch AND ap.parent_key = sp.parent_key
          JOIN revoke_pri_sites AS pb ON pb.npi = sp.npi
          LEFT JOIN npi_payer_states AS ps
            ON ps.npi = pb.npi AND ps.ch = ap.ch AND ps.parent_key = ap.parent_key AND ps.bldg_state = pb.bldg_state
         WHERE rp.npi IS NULL AND NOT ({skip_pred})
         GROUP BY sp.npi
    ),"""


def _revoke_med_stats_cte_sql() -> str:
    """Assemble set-based revocation overlap and summary statistics CTEs (zero SubPlans)."""
    return (
        _revoke_pair_ctes_sql()
        + """
    revoke_med_doc_pos AS (
        SELECT DISTINCT m.npi, sp.ch, sp.parent_key
          FROM revoke_med_qual AS m
          JOIN stage_payer_presence AS sp
            ON sp.npi = m.npi AND sp.building_key = m.building_key AND sp.is_pos
         WHERE m.has_cms_doctors
    ),
    revoke_pri_overlap AS (
        SELECT rp.npi, (COUNT(*) > 0 AND bool_and(mp.npi IS NOT NULL)) AS all_pri_pos_in_med_doc
          FROM revoke_pri_payers AS rp
          LEFT JOIN revoke_med_doc_pos AS mp
            ON mp.npi = rp.npi AND mp.ch = rp.ch AND mp.parent_key = rp.parent_key
         WHERE rp.is_pos
         GROUP BY rp.npi
    ),
    revoke_med_stats AS (
        SELECT rc.npi, rc.best_pri_payers, rc.is_stale_60m_registry,
               COALESCE(rma.med_cnt, 0)::int AS med_cnt,
               COALESCE(rma.max_med_doc_payers, 0)::int AS max_med_doc_payers,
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
    )


def _npi_anchor_mode_cte_sql() -> str:
    """Evaluate final revocation flags and assemble unified ``npi_anchor_mode``."""
    return f"""
    npi_revoke_eval AS MATERIALIZED (
        SELECT rms.npi,
               CASE WHEN rms.med_cnt = 0 THEN false
                    WHEN rms.best_pri_payers = 0 THEN (
                        rms.u_pri >= {STALE_PRIMARY_REVOKE_LOCAL_ZERO_MIN_CONTRADICTING}
                        OR (rms.u_pri >= {STALE_PRIMARY_REVOKE_MIN_CONTRADICTING}
                            AND ((rms.disjoint_states AND (rms.min_d IS NULL OR rms.min_d > {GEO_NEAR_MILES:.1f}))
                                 OR (rms.min_d IS NOT NULL AND rms.min_d > {GEO_NEAR_MILES:.1f})))
                    )
                    ELSE (
                        rms.is_stale_60m_registry
                        AND rms.max_med_doc_payers >= {STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS}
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


def _post_revocation_anchor_ctes_sql(consts: v8_sql.V8ScoreConstants, haversine_sql: str) -> str:
    """Build post-revocation ``office_anchors``, ``anchor_geos``, and ``building_distances``."""
    min_payers = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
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
                (am.drop_stale_pri AND am.has_corr_doc_geo AND s.has_cms_doctors AND bpc.positive_payer_count >= {min_payers})
                OR (am.drop_stale_pri AND NOT am.has_corr_doc_geo AND am.has_corr_pecos_geo AND s.has_pecos_ffs AND bpc.positive_payer_count >= {min_payers})
                OR (NOT am.drop_stale_pri AND am.has_pri_geo AND (s.has_nppes_primary OR (s.has_cms_doctors AND bpc.positive_payer_count >= {min_payers})))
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


def _stage_buildings_and_states_ctes_sql() -> str:
    """Build ``stage_buildings`` with ``eff_has_nppes_primary`` and un-geocoded-safe ``npi_primary_states``."""
    min_payers = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
    return f"""
    stage_buildings AS MATERIALIZED (
        SELECT
            sb.*,
            (sb.has_nppes_primary AND NOT COALESCE(am.revoke_stale_pri, false)) AS eff_has_nppes_primary,
            CASE WHEN COALESCE(am.drop_stale_pri, false) AND COALESCE(am.has_corr_doc_geo, false)
                      THEN (sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_payer_count >= {min_payers})
                 WHEN COALESCE(am.drop_stale_pri, false) AND COALESCE(am.has_corr_pecos_geo, false)
                      THEN (sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_payer_count >= {min_payers})
                 WHEN COALESCE(am.drop_stale_pri, false)
                      THEN false
                 WHEN COALESCE(am.has_pri_geo, false)
                      THEN (sb.has_nppes_primary OR (sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_payer_count >= {min_payers}))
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
                      AND bpc.positive_payer_count >= {min_payers}
                      AND CASE WHEN COALESCE(am.has_corr_doc_any, false) THEN sb.has_cms_doctors ELSE sb.has_pecos_ffs END
                )
            ) AS primary_states
          FROM stage_buildings AS sb
          LEFT JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
          LEFT JOIN npi_anchor_mode AS am ON am.npi = sb.npi
         GROUP BY sb.npi
    ),"""


def revocation_and_anchors_ctes_sql(
    db_schema: str,
    consts: v8_sql.V8ScoreConstants,
    haversine_sql: str,
    *,
    has_npi_registry_dates: bool = False,
    stale_cutoff_iso: str | None = None,
) -> str:
    """Build hardened V10 revocation, post-revocation ``office_anchors``, and anchor distances."""
    return (
        _npi_primary_summary_cte_sql()
        + _revoke_candidate_npis_cte_sql(
            db_schema,
            consts,
            has_npi_registry_dates=has_npi_registry_dates,
            stale_cutoff_iso=stale_cutoff_iso,
        )
        + _revoke_sites_ctes_sql()
        + _revoke_med_stats_cte_sql()
        + _npi_anchor_mode_cte_sql()
        + _post_revocation_anchor_ctes_sql(consts, haversine_sql)
        + _stage_buildings_and_states_ctes_sql()
    )


def _ppcc_pair_weights_ctes_sql() -> str:
    """Build silent-payer sets and pairwise conditional co-contracting weights (zero SubPlans)."""
    skip_pred = _regional_skip_join_pred_sql("sb.bldg_state", "ap", "ps")
    return f"""
    bldg_silent_payers AS MATERIALIZED (
        SELECT sb.npi, sb.building_key, ap.ch, ap.parent_key,
               ap.neg_logit, ap.sens_p, ap.fp_q
          FROM stage_buildings_raw AS sb
          JOIN npi_active_payers AS ap ON ap.npi = sb.npi
          LEFT JOIN stage_payer_presence AS sp
            ON sp.npi = sb.npi AND sp.building_key = sb.building_key
           AND sp.ch = ap.ch AND sp.parent_key = ap.parent_key
          LEFT JOIN npi_payer_states AS ps
            ON ps.npi = sb.npi AND ps.ch = ap.ch
           AND ps.parent_key = ap.parent_key AND ps.bldg_state = sb.bldg_state
         WHERE sp.npi IS NULL AND NOT ({skip_pred})
    ),
    ppcc_candidate_npis AS MATERIALIZED (
        SELECT DISTINCT bs.npi
          FROM bldg_silent_payers AS bs
          JOIN bldg_payer_counts AS bpc ON bpc.npi = bs.npi AND bpc.building_key = bs.building_key
          JOIN npi_anchor_mode AS am ON am.npi = bs.npi
         WHERE bpc.positive_payer_count > 0
           AND (NOT am.is_org OR bpc.positive_payer_count >= 2)
    ),
    npi_pos_bldg_counts AS MATERIALIZED (
        SELECT sp.npi, sp.ch, sp.parent_key, COUNT(*)::double precision AS pos_cnt
          FROM stage_payer_presence AS sp
          JOIN ppcc_candidate_npis AS sn ON sn.npi = sp.npi
         WHERE sp.is_pos
         GROUP BY sp.npi, sp.ch, sp.parent_key
    ),
    payer_pair_weight AS MATERIALIZED (
        SELECT j.npi, j.ch AS j_ch, j.parent_key AS j_parent,
               k.ch AS k_ch, k.parent_key AS k_parent,
               COUNT(*)::double precision / jc.pos_cnt AS w_jk
          FROM stage_payer_presence AS j
          JOIN npi_pos_bldg_counts AS jc
            ON jc.npi = j.npi AND jc.ch = j.ch AND jc.parent_key = j.parent_key
          JOIN stage_payer_presence AS k
            ON k.npi = j.npi AND k.building_key = j.building_key
           AND NOT (k.ch = j.ch AND k.parent_key = j.parent_key)
         WHERE j.is_pos
         GROUP BY j.npi, j.ch, j.parent_key, k.ch, k.parent_key, jc.pos_cnt
    ),
    bldg_silent_weight_sums AS (
        SELECT bs.npi, bs.building_key, bs.ch, bs.parent_key,
               SUM(pw.w_jk)::double precision AS sum_w
          FROM bldg_silent_payers AS bs
          JOIN bldg_payer_counts AS bpc ON bpc.npi = bs.npi AND bpc.building_key = bs.building_key
          JOIN npi_anchor_mode AS am ON am.npi = bs.npi
          JOIN stage_payer_presence AS j
            ON j.npi = bs.npi AND j.building_key = bs.building_key AND j.is_pos
          JOIN payer_pair_weight AS pw
            ON pw.npi = bs.npi AND pw.j_ch = j.ch AND pw.j_parent = j.parent_key
           AND pw.k_ch = bs.ch AND pw.k_parent = bs.parent_key
         WHERE bpc.positive_payer_count > 0
           AND (NOT am.is_org OR bpc.positive_payer_count >= 2)
         GROUP BY bs.npi, bs.building_key, bs.ch, bs.parent_key
    ),"""


def ppcc_silence_ctes_sql() -> str:
    """Build set-based ``PPCC-Cont`` silence and exact signed ``delta_sil`` CTEs (zero building x building join)."""
    alpha = f"{SILENCE_COCONTRACT_PRIOR:.4f}::double precision"
    pi_cur_expr = (
        f"CASE WHEN (COALESCE(bpc.positive_payer_count, 0) > 0 AND (NOT COALESCE(am.is_org, false) OR COALESCE(bpc.positive_payer_count, 0) >= 2)) "
        f"THEN LEAST(1.0::double precision, GREATEST(0.0::double precision, ({alpha} + COALESCE(sw.sum_w, 0.0::double precision)) / ({alpha} + bpc.positive_payer_count::double precision))) "
        f"ELSE 1.0::double precision END"
    )
    cur_neg_sql = _llr_neg_at_pi_sql("bs.sens_p", "bs.fp_q", "bs.neg_logit", pi_cur_expr)
    pi_wo_expr = (
        f"LEAST(1.0::double precision, GREATEST(0.0::double precision, "
        f"({alpha} + GREATEST(0.0::double precision, bs.sum_w - COALESCE(pw.w_jk, 0.0::double precision))) "
        f"/ ({alpha} + (bs.m_b - 1)::double precision)))"
    )
    wo_neg_sql = (
        f"CASE WHEN NOT (bs.m_b > 1 AND (NOT bs.is_org OR bs.m_b > 2)) THEN bs.full_neg "
        f"ELSE ({_llr_neg_at_pi_sql('bs.sens_p', 'bs.fp_q', 'bs.full_neg', pi_wo_expr)}) END"
    )
    return (
        _ppcc_pair_weights_ctes_sql()
        + f"""
    bldg_silent_ppcc AS MATERIALIZED (
        SELECT bs.npi, bs.building_key, bs.ch, bs.parent_key,
               bs.neg_logit AS full_neg, bs.sens_p, bs.fp_q,
               COALESCE(sw.sum_w, 0.0::double precision) AS sum_w,
               COALESCE(bpc.positive_payer_count, 0)::int AS m_b,
               COALESCE(am.is_org, false) AS is_org,
               (COALESCE(bpc.positive_payer_count, 0) > 0
                AND (NOT COALESCE(am.is_org, false) OR COALESCE(bpc.positive_payer_count, 0) >= 2)) AS ppcc_active,
               ({cur_neg_sql}) AS cur_neg
          FROM bldg_silent_payers AS bs
          JOIN bldg_payer_counts AS bpc ON bpc.npi = bs.npi AND bpc.building_key = bs.building_key
          JOIN npi_anchor_mode AS am ON am.npi = bs.npi
          LEFT JOIN bldg_silent_weight_sums AS sw
            ON sw.npi = bs.npi AND sw.building_key = bs.building_key
           AND sw.ch = bs.ch AND sw.parent_key = bs.parent_key
    ),
    bldg_silence_agg AS MATERIALIZED (
        SELECT npi, building_key,
               SUM(full_neg)::double precision AS full_silence_logit,
               SUM(cur_neg)::double precision AS ppcc_silence_logit
          FROM bldg_silent_ppcc
         GROUP BY npi, building_key
    ),
    bldg_payer_sil_debit AS MATERIALIZED (
        SELECT bs.npi, bs.building_key, p.ch, p.parent_key,
               SUM(bs.cur_neg - ({wo_neg_sql}))::double precision AS d_sil
          FROM bldg_silent_ppcc AS bs
          JOIN stage_payer_presence AS p
            ON p.npi = bs.npi AND p.building_key = bs.building_key AND p.is_pos
          LEFT JOIN payer_pair_weight AS pw
            ON pw.npi = bs.npi AND pw.j_ch = p.ch AND pw.j_parent = p.parent_key
           AND pw.k_ch = bs.ch AND pw.k_parent = bs.parent_key
         WHERE bs.ppcc_active
         GROUP BY bs.npi, bs.building_key, p.ch, p.parent_key
    ),"""
    )


def _non_silence_base_sql(geo_logit_sql: str, consts: v8_sql.V8ScoreConstants) -> str:
    return (
        f"({consts.bias:.4f}::double precision + bpc.pos_sum "
        f"+ CASE WHEN sb.has_cms_doctors THEN {consts.w_doc:.4f}::double precision / power(GREATEST(1, am.n_doc_bldgs)::double precision, {consts.doc_exp:.2f}) "
        f"+ CASE WHEN sb.has_pecos_ffs THEN {v8_sql.V8_W_PECOS_FFS_CO_BONUS:.4f}::double precision ELSE 0.0::double precision END "
        f"WHEN sb.has_pecos_ffs THEN {v8_sql.V8_W_PECOS_FFS:.4f}::double precision / power(GREATEST(1, am.n_pecos_bldgs)::double precision, {v8_sql.V8_PECOS_FANOUT_EXP:.2f}) "
        f"WHEN COALESCE(am.n_doc_bldgs, 0) > 0 THEN ({consts.w_doc_abs:.4f})::double precision ELSE 0.0::double precision END "
        f"+ CASE WHEN sb.eff_has_nppes_primary THEN {consts.w_pri:.4f}::double precision + CASE WHEN sb.has_recent_nppes_primary THEN {consts.w_rec:.4f}::double precision ELSE 0.0::double precision END "
        f"WHEN COALESCE(am.eff_has_pri_any, false) THEN ({consts.w_pri_abs:.4f})::double precision ELSE 0.0::double precision END "
        f"+ CASE WHEN COALESCE(am.is_org, false) THEN 0.0::double precision ELSE ({geo_logit_sql}) END "
        f"+ CASE WHEN bpc.distinct_payer_count = 0 AND NOT sb.has_cms_doctors AND NOT sb.has_pecos_ffs AND NOT sb.eff_has_nppes_primary "
        f"THEN ({consts.zero_ev:.4f})::double precision ELSE 0.0::double precision END)"
    )


def _bldg_v10_raw_ctes_sql(geo_logit_sql: str, consts: v8_sql.V8ScoreConstants) -> str:
    """Build per-building ``bldg_v10_base`` and dual-logit ``bldg_raw`` CTEs."""
    non_sil = _non_silence_base_sql(geo_logit_sql, consts)
    local_sec = (
        f"(NOT COALESCE(am.is_org, false) AND sb.has_street_row "
        f"AND NOT (sb.bldg_state IS NOT NULL AND nps.primary_states IS NOT NULL AND NOT (sb.bldg_state = ANY(nps.primary_states))) "
        f"AND bpc.positive_payer_count >= 2 "
        f"AND sb.min_dist_mi IS NOT NULL AND sb.min_dist_mi <= {GEO_NEAR_MILES:.1f}::double precision)"
    )
    pri_rel = f"CASE WHEN ({local_sec}) AND NOT sb.eff_has_nppes_primary AND COALESCE(am.eff_has_pri_any, false) THEN ({-consts.w_pri_abs:.4f})::double precision ELSE 0.0::double precision END"
    doc_rel = f"CASE WHEN ({local_sec}) AND NOT sb.has_cms_doctors AND NOT sb.has_pecos_ffs AND COALESCE(am.n_doc_bldgs, 0) > 0 THEN ({-consts.w_doc_abs:.4f})::double precision ELSE 0.0::double precision END"
    guard_clamped = _clamp_logit_sql("base.non_sil + base.full_sil", consts.logit_clamp)
    adj_clamped = _clamp_logit_sql(
        "base.non_sil + base.ppcc_sil + base.pri_relief + base.doc_relief", consts.logit_clamp
    )
    return f"""
    bldg_v10_base AS MATERIALIZED (
        SELECT sb.npi, sb.building_key, sb.bldg_state, sb.has_street_row, sb.has_nppes_primary,
               COALESCE(am.is_org, false) AS is_org,
               COALESCE(am.n_stage_bldgs, 0)::int AS n_stage_bldgs,
               (sb.has_cms_doctors OR sb.eff_has_nppes_primary OR sb.has_pecos_ffs) AS eff_is_anchored,
               (NOT (sb.has_cms_doctors OR sb.eff_has_nppes_primary OR sb.has_pecos_ffs) AND sb.has_nppes_primary) AS emit_unanchored_zero,
               bpc.distinct_fhir_payer_count,
               bpc.distinct_mrf_only_payer_count,
               bpc.distinct_payer_count, bpc.positive_payer_count, bpc.max1_pos, bpc.max2_pos,
               bpc.fhir_payer_credit,
               bpc.mrf_only_payer_credit,
               bpc.min_payer_npi_location_count,
               ({non_sil}) AS non_sil,
               COALESCE(bsa.full_silence_logit, 0.0::double precision) AS full_sil,
               COALESCE(bsa.ppcc_silence_logit, 0.0::double precision) AS ppcc_sil,
               ({pri_rel}) AS pri_relief,
               ({doc_rel}) AS doc_relief
          FROM stage_buildings AS sb
          JOIN npi_anchor_mode AS am ON am.npi = sb.npi
          JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
          LEFT JOIN npi_primary_states AS nps ON nps.npi = sb.npi
          LEFT JOIN bldg_silence_agg AS bsa ON bsa.npi = sb.npi AND bsa.building_key = sb.building_key
    ),
    bldg_raw AS MATERIALIZED (
        SELECT base.*,
               (base.non_sil + base.full_sil) AS unclipped_guard_logit,
               ({guard_clamped}) AS guard_logit,
               ({adj_clamped}) AS adj_logit,
               MAX({guard_clamped}) FILTER (WHERE base.has_street_row) OVER (PARTITION BY base.npi) AS best_guard_logit
          FROM bldg_v10_base AS base
    ),"""


def bldg_v10_scored_ctes_sql(geo_logit_sql: str, consts: v8_sql.V8ScoreConstants) -> str:
    """Build V10 dual-logit ``bldg_raw``, base LOO debits, and ``best_guard_without_payer`` CTEs (zero SubPlans)."""
    skip_other = _regional_skip_join_pred_sql("ob.bldg_state", "ap", "ps")
    wo_guard = _clamp_logit_sql(
        f"CASE WHEN osp.parent_key IS NOT NULL THEN ob.unclipped_guard_logit - osp.pos_logit "
        f"+ CASE WHEN ob.distinct_payer_count <= 1 AND NOT ob.eff_is_anchored THEN ({consts.zero_ev:.4f})::double precision ELSE 0.0::double precision END "
        f"WHEN NOT ({skip_other}) THEN ob.unclipped_guard_logit - ap.neg_logit "
        f"ELSE ob.unclipped_guard_logit END",
        consts.logit_clamp,
    )
    return (
        _bldg_v10_raw_ctes_sql(geo_logit_sql, consts)
        + f"""
    bldg_payer_base_debits AS MATERIALIZED (
        SELECT sp.npi, sp.building_key, sp.ch, sp.parent_key, sp.pos_logit,
               CASE WHEN sp.is_pos THEN GREATEST(
                   0.0::double precision,
                   sp.pos_logit + COALESCE(sd.d_sil, 0.0::double precision)
                   + CASE WHEN br.positive_payer_count = 2 THEN br.pri_relief + br.doc_relief ELSE 0.0::double precision END
               ) ELSE 0.0::double precision END AS base_debit
          FROM stage_payer_presence AS sp
          JOIN bldg_raw AS br ON br.npi = sp.npi AND br.building_key = sp.building_key
          LEFT JOIN bldg_payer_sil_debit AS sd
            ON sd.npi = sp.npi AND sd.building_key = sp.building_key
           AND sd.ch = sp.ch AND sd.parent_key = sp.parent_key
    ),
    bldg_base_logits_json AS MATERIALIZED (
        SELECT npi, building_key,
               jsonb_object_agg(parent_key, ROUND(base_debit::numeric, 5)::double precision) AS payer_positive_logits
          FROM bldg_payer_base_debits
         GROUP BY npi, building_key
    ),
    best_guard_without_payer AS MATERIALIZED (
        SELECT ap.npi, ap.ch, ap.parent_key,
               MAX({wo_guard})::double precision AS best_guard_wo_p
          FROM (
              SELECT DISTINCT bd.npi, bd.ch, bd.parent_key
                FROM bldg_payer_base_debits AS bd
                JOIN bldg_raw AS br ON br.npi = bd.npi AND br.building_key = bd.building_key
               WHERE NOT br.is_org AND br.n_stage_bldgs > 1
                 AND br.adj_logit > ({consts.below_default_logit:.4f})::double precision
          ) AS cand
          JOIN npi_active_payers AS ap
            ON ap.npi = cand.npi AND ap.ch = cand.ch AND ap.parent_key = cand.parent_key
          JOIN bldg_raw AS ob ON ob.npi = ap.npi AND ob.has_street_row
          LEFT JOIN stage_payer_presence AS osp
            ON osp.npi = ob.npi AND osp.building_key = ob.building_key
           AND osp.ch = ap.ch AND osp.parent_key = ap.parent_key
          LEFT JOIN npi_payer_states AS ps
            ON ps.npi = ob.npi AND ps.ch = ap.ch
           AND ps.parent_key = ap.parent_key AND ps.bldg_state = ob.bldg_state
         GROUP BY ap.npi, ap.ch, ap.parent_key
    ),"""
    )


def _full_margin_exprs_sql(consts: v8_sql.V8ScoreConstants) -> tuple[str, str, str]:
    """Return ``(fails_margin, escape_guard, capped_adj)`` SQL expressions for V10 ``FullMargin``."""
    rem_score_guard = _score_from_logit_sql("br.guard_logit - br.max1_pos", consts.logit_clamp)
    escape_guard = (
        f"((oa.street_address_key IS NOT NULL AND br.distinct_payer_count >= 2 AND ({rem_score_guard}) >= {consts.strict_threshold}) "
        f"OR (so.street_address_key IS NOT NULL AND COALESCE(eop.exact_payer_count, 0) >= {v8_sql.V8_SECONDARY_EXACT_ESCAPE_MIN_PAYERS} "
        f"AND ({rem_score_guard}) >= {consts.strict_threshold}) "
        f"OR (COALESCE(eop.exact_payer_count, 0) >= {v8_sql.V8_EXACT_OFFICE_ESCAPE_MIN_PAYERS} "
        f"AND ({rem_score_guard}) >= {v8_sql.V8_EXACT_OFFICE_ESCAPE_SCORE_THRESHOLD}))"
    )
    fails_margin = (
        f"(NOT br.is_org AND br.best_guard_logit IS NOT NULL "
        f"AND br.guard_logit < br.best_guard_logit - {consts.best_margin:.4f} - {v8_sql.V8_OFFICE_MARGIN_TOLERANCE}::double precision)"
    )
    capped_adj = (
        f"CASE WHEN ({fails_margin}) AND NOT ({escape_guard}) "
        f"THEN LEAST(br.adj_logit, ({consts.below_default_logit:.4f})::double precision) "
        f"ELSE COALESCE(br.adj_logit, ({-consts.logit_clamp:.1f})::double precision) END"
    )
    return fails_margin, escape_guard, capped_adj


def _office_pre_json_cte_sql(
    consts: v8_sql.V8ScoreConstants,
    *,
    hospital_exists_expr: str,
    hospital_cte_sql: str,
    hospital_join_sql: str,
) -> str:
    """Build ``office_pre_json`` applying V10 ``FullMargin`` and suite-conflict dampening per row."""
    fails_margin, escape_guard, capped_adj = _full_margin_exprs_sql(consts)
    return f"""{hospital_cte_sql}
    office_pre_json AS MATERIALIZED (
        SELECT sr.location_key, sr.npi, sr.building_key, sr.is_mail,
               COALESCE(br.is_org, false) AS is_org,
               COALESCE(br.n_stage_bldgs, 0)::int AS n_stage_bldgs,
               COALESCE(br.eff_is_anchored, false) AS is_anchored,
               COALESCE(br.emit_unanchored_zero, false) AS emit_unanchored_zero,
               br.unclipped_guard_logit, br.guard_logit, br.adj_logit, br.max1_pos, br.max2_pos,
               (oa.street_address_key IS NOT NULL) AS is_confirmed,
               (so.street_address_key IS NOT NULL) AS is_secondary,
               COALESCE(eop.exact_payer_count, 0)::int AS exact_payer_count,
               eop.exact_parents,
               (({fails_margin}) AND NOT ({escape_guard})) AS margin_capped,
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
                    THEN LEAST(({capped_adj}), ({consts.below_default_logit:.4f})::double precision)
                    ELSE ({capped_adj})
               END AS v5_logit
          FROM stage_rows AS sr
          LEFT JOIN bldg_raw AS br ON NOT sr.is_mail AND br.npi = sr.npi AND br.building_key = sr.building_key
          LEFT JOIN bldg_base_logits_json AS blj
            ON NOT sr.is_mail AND blj.npi = sr.npi AND blj.building_key = sr.building_key
          LEFT JOIN office_anchors AS oa
            ON oa.npi = sr.npi AND oa.building_key = sr.building_key AND oa.street_address_key = sr.street_address_key
          LEFT JOIN secondary_offices AS so
            ON so.npi = sr.npi AND so.building_key = sr.building_key AND so.street_address_key = sr.street_address_key
          LEFT JOIN exact_office_payers AS eop
            ON eop.npi = sr.npi AND eop.building_key = sr.building_key AND eop.address_key = sr.street_address_key
          LEFT JOIN suite_conflict_decisions AS scd
            ON NOT sr.is_mail AND scd.npi = sr.npi AND scd.building_key = sr.building_key AND scd.address_key = sr.street_address_key{hospital_join_sql}
    ),"""


def _office_margin_loo_cte_sql(consts: v8_sql.V8ScoreConstants) -> str:
    """Build row-level counterfactual margin-transition LOO debit overrides."""
    zg_loo = _clamp_logit_sql(
        f"op.unclipped_guard_logit - bd.pos_logit + CASE WHEN op.distinct_payer_count <= 1 AND NOT op.is_anchored THEN ({consts.zero_ev:.4f})::double precision ELSE 0.0::double precision END",
        consts.logit_clamp,
    )
    rem_strong = "CASE WHEN abs(bd.pos_logit - op.max1_pos) <= 1e-12 THEN op.max2_pos ELSE op.max1_pos END"
    rem_score_loo = _score_from_logit_sql(f"({zg_loo}) - ({rem_strong})", consts.logit_clamp)
    exact_wo = "GREATEST(0, op.exact_payer_count - CASE WHEN op.exact_parents IS NOT NULL AND bd.parent_key = ANY(op.exact_parents) THEN 1 ELSE 0 END)"
    escape_loo = (
        f"((op.is_confirmed AND (op.distinct_payer_count - 1) >= 2 AND ({rem_score_loo}) >= {consts.strict_threshold}) "
        f"OR (op.is_secondary AND ({exact_wo}) >= {v8_sql.V8_SECONDARY_EXACT_ESCAPE_MIN_PAYERS} AND ({rem_score_loo}) >= {consts.strict_threshold}) "
        f"OR (({exact_wo}) >= {v8_sql.V8_EXACT_OFFICE_ESCAPE_MIN_PAYERS} AND ({rem_score_loo}) >= {v8_sql.V8_EXACT_OFFICE_ESCAPE_SCORE_THRESHOLD}))"
    )
    floor_debit = (
        f"GREATEST(0.0::double precision, op.adj_logit - ({consts.below_default_logit:.4f})::double precision "
        f"- CASE WHEN op.distinct_payer_count <= 1 AND NOT op.is_anchored THEN ({-consts.zero_ev:.4f})::double precision ELSE 0.0::double precision END)"
    )
    return f"""
    office_margin_loo_overrides AS (
        SELECT op.location_key,
               jsonb_object_agg(
                   bd.parent_key,
                   ROUND(GREATEST(bd.base_debit, ({floor_debit}))::numeric, 5)::double precision
               ) AS override_logits
          FROM office_pre_json AS op
          JOIN bldg_payer_base_debits AS bd ON bd.npi = op.npi AND bd.building_key = op.building_key
          JOIN best_guard_without_payer AS bg
            ON bg.npi = bd.npi AND bg.ch = bd.ch AND bg.parent_key = bd.parent_key
         WHERE NOT op.is_mail AND NOT op.is_org AND NOT op.margin_capped AND NOT op.should_dampen
           AND op.v5_logit > ({consts.below_default_logit:.4f})::double precision
           AND op.n_stage_bldgs > 1
           AND bg.best_guard_wo_p IS NOT NULL
           AND ({zg_loo}) < bg.best_guard_wo_p - {consts.best_margin:.4f} - {v8_sql.V8_OFFICE_MARGIN_TOLERANCE}::double precision
           AND NOT ({escape_loo})
           AND ({floor_debit}) > bd.base_debit + 1e-12
         GROUP BY op.location_key
    ),"""


def _office_final_logits_ctes_sql() -> str:
    """Assemble final per-row ``payer_positive_logits`` JSONB and rounded ``v5_score``."""
    return """
    office_logits AS (
        SELECT op.location_key, op.building_key, op.is_mail,
               CASE WHEN op.is_mail OR (op.distinct_payer_count = 0 AND NOT op.emit_unanchored_zero) THEN '{}'::jsonb
                    WHEN op.distinct_payer_count = 0 AND op.emit_unanchored_zero THEN jsonb_build_object('_anchored', 0)
                    ELSE (op.base_payer_logits || COALESCE(oml.override_logits, '{}'::jsonb))
                         || CASE WHEN op.is_anchored THEN jsonb_build_object('_anchored', 1)
                                 WHEN op.emit_unanchored_zero THEN jsonb_build_object('_anchored', 0)
                                 ELSE '{}'::jsonb END
                         || CASE WHEN op.adj_logit IS NOT NULL AND op.v5_logit < op.adj_logit
                                 THEN jsonb_build_object('_raw_logit', ROUND(op.adj_logit::numeric, 5)::double precision)
                                 ELSE '{}'::jsonb END
                         || CASE WHEN op.suite_pivotal_parent IS NOT NULL
                                 THEN jsonb_build_object('_suite_pivotal_parent', op.suite_pivotal_parent)
                                 ELSE '{}'::jsonb END
               END AS payer_positive_logits,
               op.distinct_payer_count, op.distinct_fhir_payer_count, op.distinct_mrf_only_payer_count,
               op.fhir_payer_credit, op.mrf_only_payer_credit, op.is_hospital_facility,
               op.min_payer_npi_location_count, op.v5_logit
          FROM office_pre_json AS op
          LEFT JOIN office_margin_loo_overrides AS oml ON oml.location_key = op.location_key
    ),
    scored AS (
        SELECT ol.*, FLOOR(100.0 / (1.0 + exp(-ol.v5_logit)) + 0.5)::smallint AS v5_score
          FROM office_logits AS ol
    )"""


def office_v10_scored_ctes_sql(
    consts: v8_sql.V8ScoreConstants,
    *,
    hospital_exists_expr: str = "false",
    hospital_cte_sql: str = "",
    hospital_join_sql: str = "",
) -> str:
    """Build V10 per-row FullMargin, suite-conflict, row-level LOO transition floor, and final JSONB CTEs."""
    return (
        _office_pre_json_cte_sql(
            consts,
            hospital_exists_expr=hospital_exists_expr,
            hospital_cte_sql=hospital_cte_sql,
            hospital_join_sql=hospital_join_sql,
        )
        + _office_margin_loo_cte_sql(consts)
        + _office_final_logits_ctes_sql()
    )


# ---------------------------------------------------------------------------
# Pure Python V10 reference oracle for independent tri-engine parity tests
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PyRevokeBuilding:
    """Per-building summary for Python V10 stale-primary revocation reference."""

    has_pri: bool
    has_recent_pri: bool
    has_doc: bool
    has_pecos: bool
    geo: tuple[float, float] | None
    state: str | None
    present_payers: frozenset[tuple[str, str]]
    positive_payers: frozenset[tuple[str, str]]


def _haversine_py(left: tuple[float, float], right: tuple[float, float]) -> float:
    dlat = math.radians(right[0] - left[0])
    dlon = math.radians(right[1] - left[1])
    rl1, rl2 = math.radians(left[0]), math.radians(right[0])
    hav = math.sin(dlat * 0.5) ** 2 + math.cos(rl1) * math.cos(rl2) * math.sin(dlon * 0.5) ** 2
    return 2.0 * 3958.7613 * math.asin(math.sqrt(max(0.0, min(1.0, hav))))


def _normalize_geo_py(geo: tuple[float, float] | None) -> tuple[float, float] | None:
    """Normalize coordinates to float32, rejecting NaN/Inf, out-of-range, and Null Island (0, 0)."""
    if geo is None:
        return None
    lat, lon = float(geo[0]), float(geo[1])
    if not (math.isfinite(lat) and math.isfinite(lon)):
        return None
    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0) or (lat == 0.0 and lon == 0.0):
        return None
    return (
        float(struct.unpack("<f", struct.pack("<f", lat))[0]),
        float(struct.unpack("<f", struct.pack("<f", lon))[0]),
    )


def _min_distance_py(left_bldgs: Sequence[PyRevokeBuilding], right_bldgs: Sequence[PyRevokeBuilding]) -> float | None:
    dists = []
    for left in left_bldgs:
        l_geo = _normalize_geo_py(left.geo)
        if l_geo is None:
            continue
        for right in right_bldgs:
            r_geo = _normalize_geo_py(right.geo)
            if r_geo is not None:
                dists.append(_haversine_py(l_geo, r_geo))
    return min(dists) if dists else None


def _contradicting_count_py(
    pri_bldgs: Sequence[PyRevokeBuilding],
    med_bldgs: Sequence[PyRevokeBuilding],
    is_regionally_skipped: Callable[[str, str, str | None], bool],
) -> int:
    pri_present = set().union(*(bldg.present_payers for bldg in pri_bldgs))
    med_pos = set().union(*(bldg.positive_payers for bldg in med_bldgs))
    return sum(
        1
        for ch, parent in med_pos - pri_present
        if any(not is_regionally_skipped(ch, parent, pb.state) for pb in pri_bldgs)
    )


def _should_revoke_zero_payer_py(
    pri_bldgs: Sequence[PyRevokeBuilding],
    med_all_bldgs: Sequence[PyRevokeBuilding],
    pri_states: set[str],
    is_regionally_skipped: Callable[[str, str, str | None], bool],
) -> bool:
    if not med_all_bldgs:
        return False
    u_pri = _contradicting_count_py(pri_bldgs, med_all_bldgs, is_regionally_skipped)
    if u_pri >= STALE_PRIMARY_REVOKE_LOCAL_ZERO_MIN_CONTRADICTING:
        return True
    if u_pri < STALE_PRIMARY_REVOKE_MIN_CONTRADICTING:
        return False
    min_d = _min_distance_py(pri_bldgs, med_all_bldgs)
    med_states = {bldg.state for bldg in med_all_bldgs if bldg.state}
    is_disjoint = bool(pri_states) and bool(med_states) and not (pri_states & med_states)
    return (is_disjoint and (min_d is None or min_d > GEO_NEAR_MILES)) or (min_d is not None and min_d > GEO_NEAR_MILES)


def _should_revoke_one_payer_py(
    pri_bldgs: Sequence[PyRevokeBuilding],
    med_all_bldgs: Sequence[PyRevokeBuilding],
    pri_states: set[str],
    is_regionally_skipped: Callable[[str, str, str | None], bool],
) -> bool:
    med_doc_bldgs = [bldg for bldg in med_all_bldgs if bldg.has_doc]
    if (
        not med_doc_bldgs
        or max(len(bldg.positive_payers) for bldg in med_doc_bldgs) < STALE_PRIMARY_REVOKE_ONE_PAYER_MIN_MED_PAYERS
    ):
        return False
    if (
        _contradicting_count_py(pri_bldgs, med_doc_bldgs, is_regionally_skipped)
        < STALE_PRIMARY_REVOKE_MIN_CONTRADICTING
    ):
        return False
    min_d = _min_distance_py(pri_bldgs, med_doc_bldgs)
    if min_d is not None and min_d > STALE_PRIMARY_REVOKE_FAR_MILES:
        return True
    med_states = {bldg.state for bldg in med_doc_bldgs if bldg.state}
    is_disjoint = bool(pri_states) and bool(med_states) and not (pri_states & med_states)
    pri_pos = set().union(*(bldg.positive_payers for bldg in pri_bldgs))
    med_pos = set().union(*(bldg.positive_payers for bldg in med_doc_bldgs))
    return bool(pri_pos) and is_disjoint and (min_d is None or min_d > GEO_NEAR_MILES) and pri_pos.issubset(med_pos)


def should_revoke_stale_primary_py(
    buildings: Sequence[PyRevokeBuilding],
    *,
    is_organization: bool = False,
    has_recent_registry_activity: bool = False,
    is_stale_60m_registry: bool = False,
    is_regionally_skipped: Callable[[str, str, str | None], bool] = lambda _c, _p, _s: False,
) -> bool:
    """Pure-Python V10 hardened stale-primary revocation matching Rust and SQL."""
    pri_bldgs = [bldg for bldg in buildings if bldg.has_pri]
    if is_organization or has_recent_registry_activity or not pri_bldgs:
        return False
    if any(bldg.has_recent_pri or bldg.has_doc or bldg.has_pecos for bldg in pri_bldgs):
        return False
    med_raw_bldgs = [bldg for bldg in buildings if bldg.has_doc or bldg.has_pecos]
    if any(
        _haversine_py(p_geo, m_geo) <= GEO_NEAR_MILES
        for pri in pri_bldgs
        for med in med_raw_bldgs
        if (p_geo := _normalize_geo_py(pri.geo)) is not None and (m_geo := _normalize_geo_py(med.geo)) is not None
    ):
        return False
    best_pri = max(len(bldg.positive_payers) for bldg in pri_bldgs)
    if best_pri > STALE_PRIMARY_REVOKE_MAX_PAYERS:
        return False
    has_pri_geo = any(_normalize_geo_py(bldg.geo) is not None for bldg in pri_bldgs)
    med_all_bldgs = [
        bldg
        for bldg in med_raw_bldgs
        if len(bldg.positive_payers) >= 2 and (_normalize_geo_py(bldg.geo) is not None or not has_pri_geo)
    ]
    pri_states = {bldg.state for bldg in pri_bldgs if bldg.state}
    if best_pri == 0:
        return _should_revoke_zero_payer_py(pri_bldgs, med_all_bldgs, pri_states, is_regionally_skipped)
    if not is_stale_60m_registry:
        return False
    return _should_revoke_one_payer_py(pri_bldgs, med_all_bldgs, pri_states, is_regionally_skipped)


def _pair_weight_py(
    sup_key: tuple[str, str],
    tgt_key: tuple[str, str],
    present_by_payer: Mapping[tuple[str, str], frozenset[int]],
    positive_by_payer: Mapping[tuple[str, str], frozenset[int]],
) -> float:
    sup_pos = positive_by_payer.get(sup_key, frozenset())
    if not sup_pos:
        return 0.0
    return len(sup_pos & present_by_payer.get(tgt_key, frozenset())) / float(len(sup_pos))


def _compute_ppcc_debits_py(
    supporters: Sequence[tuple[str, str]],
    silent_payers: Sequence[tuple[str, str]],
    *,
    is_org: bool,
    sum_w_by_payer: Mapping[tuple[str, str], float],
    cur_neg_by_payer: Mapping[tuple[str, str], float],
    present_by_payer: Mapping[tuple[str, str], frozenset[int]],
    positive_by_payer: Mapping[tuple[str, str], frozenset[int]],
    rel_by_payer: Mapping[tuple[str, str], tuple[float, float, float]],
) -> dict[tuple[str, str], float]:
    """Compute exact signed silence LOO debits ``S_b - S_b^{-p}`` for every positive supporter."""
    m_b = len(supporters)
    is_post_active = m_b > 1 and (not is_org or m_b > 2)
    debit_by_payer: dict[tuple[str, str], float] = {}
    for sup in supporters:
        delta = 0.0
        for tgt in silent_payers:
            p_val, q_val, base_neg = rel_by_payer[tgt]
            if not is_post_active:
                wo_neg = base_neg
            else:
                w_jk = _pair_weight_py(sup, tgt, present_by_payer, positive_by_payer)
                rem_w = max(0.0, sum_w_by_payer[tgt] - w_jk)
                pi_wo = max(0.0, min(1.0, (SILENCE_COCONTRACT_PRIOR + rem_w) / (SILENCE_COCONTRACT_PRIOR + m_b - 1)))
                wo_neg = llr_neg_at_pi(p_val, q_val, base_neg, pi_wo)
            delta += cur_neg_by_payer[tgt] - wo_neg
        debit_by_payer[sup] = delta
    return debit_by_payer


def _accumulate_ppcc_silence_py(
    supporters: Sequence[tuple[str, str]],
    silent_payers: Sequence[tuple[str, str]],
    *,
    is_ppcc_active: bool,
    present_by_payer: Mapping[tuple[str, str], frozenset[int]],
    positive_by_payer: Mapping[tuple[str, str], frozenset[int]],
    rel_by_payer: Mapping[tuple[str, str], tuple[float, float, float]],
) -> tuple[float, float, dict[tuple[str, str], float], dict[tuple[str, str], float]]:
    """Accumulate full/PPCC silence sums and per-silent-payer weights."""
    full_sil, ppcc_sil = 0.0, 0.0
    sum_w_by_payer: dict[tuple[str, str], float] = {}
    cur_neg_by_payer: dict[tuple[str, str], float] = {}
    m_b = len(supporters)
    for tgt in silent_payers:
        p_val, q_val, base_neg = rel_by_payer[tgt]
        full_sil += base_neg
        if is_ppcc_active:
            sum_w = sum(_pair_weight_py(sup, tgt, present_by_payer, positive_by_payer) for sup in supporters)
            pi_cur = max(0.0, min(1.0, (SILENCE_COCONTRACT_PRIOR + sum_w) / (SILENCE_COCONTRACT_PRIOR + m_b)))
            cur_neg = llr_neg_at_pi(p_val, q_val, base_neg, pi_cur)
            sum_w_by_payer[tgt], cur_neg_by_payer[tgt] = sum_w, cur_neg
            ppcc_sil += cur_neg
        else:
            ppcc_sil += base_neg
    return full_sil, ppcc_sil, sum_w_by_payer, cur_neg_by_payer


def compute_ppcc_silence_py(
    target_idx: int,
    *,
    is_org: bool,
    building_states: Sequence[str | None],
    present_by_payer: Mapping[tuple[str, str], frozenset[int]],
    positive_by_payer: Mapping[tuple[str, str], frozenset[int]],
    rel_by_payer: Mapping[tuple[str, str], tuple[float, float, float]],
    is_regionally_skipped: Callable[[str, str, str | None], bool] = lambda _c, _p, _s: False,
) -> tuple[float, float, dict[tuple[str, str], float]]:
    """Pure-Python V10 ``PPCC-Cont`` silence + signed per-payer silence LOO debits."""
    stage_indices = frozenset(range(len(building_states)))
    scoped_present_by_payer = {key: val & stage_indices for key, val in present_by_payer.items()}
    scoped_positive_by_payer = {key: val & stage_indices for key, val in positive_by_payer.items()}
    b_state = building_states[target_idx]
    supporters = [key for key, pos_set in scoped_positive_by_payer.items() if target_idx in pos_set]
    silent_payers = [
        key
        for key in rel_by_payer
        if target_idx not in scoped_present_by_payer.get(key, frozenset())
        and not is_regionally_skipped(key[0], key[1], b_state)
    ]
    is_ppcc_active = bool(supporters) and (not is_org or len(supporters) >= 2)
    full_sil, ppcc_sil, sum_w_by_payer, cur_neg_by_payer = _accumulate_ppcc_silence_py(
        supporters,
        silent_payers,
        is_ppcc_active=is_ppcc_active,
        present_by_payer=scoped_present_by_payer,
        positive_by_payer=scoped_positive_by_payer,
        rel_by_payer=rel_by_payer,
    )
    if not (is_ppcc_active and silent_payers):
        return full_sil, ppcc_sil, {}
    debit_by_payer = _compute_ppcc_debits_py(
        supporters,
        silent_payers,
        is_org=is_org,
        sum_w_by_payer=sum_w_by_payer,
        cur_neg_by_payer=cur_neg_by_payer,
        present_by_payer=scoped_present_by_payer,
        positive_by_payer=scoped_positive_by_payer,
        rel_by_payer=rel_by_payer,
    )
    return full_sil, ppcc_sil, debit_by_payer
