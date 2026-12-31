# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL 18 set-based CTE builders for V14 captive-network corroboration."""

from __future__ import annotations

from process import address_corroboration_v8_sql as v8_sql
from process import address_corroboration_v10 as v10
from process import address_corroboration_v11 as v11

ROUTE_B_MIN_SENSITIVITY_P = 0.50
FIRST_PARTY_MIN_SENSITIVITY_P = 0.45
FIRST_PARTY_EXCL_LO = 0.35
FIRST_PARTY_EXCL_HI = 1.10
FIRST_PARTY_ALPHA_OPEN = 0.85
CAPTIVE_FANOUT_FULL_MAX = 6
CAPTIVE_FANOUT_TAPER_MAX = 10
CAPTIVE_FANOUT_EXP = 0.50
CAPTIVE_RELOC_MIN_ALPHA = 0.80
CAMPUS_ANCHOR_MIN_KAPPA = 0.50
CAMPUS_ANCHOR_MAX_MILES = 0.5
W_CAMPUS = 0.65
W_STRUCT_CAPTIVE = 1.20
STRUCT_ANCHORED_SCALE = 0.35
ZERO_EV_SUPPRESS_MIN_ALPHA = 0.50
CAP_ASSIGN_ONLY_LOGIT = 0.363965


def _sql_literal(text_val: str) -> str:
    return "'" + text_val.replace("'", "''") + "'"


def pinned_captive_buildings_cte_sql(
    db_schema: str,
    *,
    has_captive_table: bool,
    captive_snapshot_json: str | None,
    scoring_version: int = v8_sql.SCORING_VERSION,
) -> str:
    """Build ``v14_captive_buildings`` CTE from a pinned JSON snapshot or live table."""
    if captive_snapshot_json is not None:
        literal = _sql_literal(captive_snapshot_json)
        return f"""
    v14_captive_buildings AS MATERIALIZED (
        SELECT cb.building_key, cb.family_key, cb.kappa_bldg::real::double precision AS kappa_bldg
          FROM jsonb_to_recordset({literal}::jsonb) AS cb(
              building_key varchar(128), family_key varchar(128), kappa_bldg real
          )
         WHERE cb.kappa_bldg > 0.0::real
    ),"""
    if has_captive_table:
        return f"""
    v14_captive_buildings AS MATERIALIZED (
        SELECT cb.building_key, cb.family_key, cb.kappa_bldg::real::double precision AS kappa_bldg
          FROM {db_schema}.address_corroboration_captive_buildings AS cb
         WHERE cb.scoring_version = {int(scoring_version)}
           AND cb.kappa_bldg > 0.0::real
    ),"""
    return """
    v14_captive_buildings AS (
        SELECT NULL::varchar(128) AS building_key, NULL::varchar(128) AS family_key,
               0.0::double precision AS kappa_bldg WHERE FALSE
    ),"""


def v14_captivity_ctes_sql() -> str:
    """Compute per-(building, parent) captivity, winning building captivity, and candidate NPIs."""
    phi_expr = (
        f"CASE WHEN NOT sb.has_street_row OR NOT sp.is_informative THEN 0.0::double precision "
        f"WHEN sp.n_locs <= {CAPTIVE_FANOUT_FULL_MAX} THEN 1.0::double precision "
        f"WHEN sp.n_locs <= {CAPTIVE_FANOUT_TAPER_MAX} "
        f"THEN power({CAPTIVE_FANOUT_FULL_MAX}.0::double precision / sp.n_locs::double precision, "
        f"{CAPTIVE_FANOUT_EXP:.2f}::double precision) "
        "ELSE 0.0::double precision END"
    )
    k_bldg_expr = (
        f"CASE WHEN sp.source_n_npis > 0 AND sp.sens_p >= {ROUTE_B_MIN_SENSITIVITY_P:.2f}::double precision "
        "THEN LEAST(1.0::double precision, GREATEST(0.0::double precision, "
        "COALESCE(cb.kappa_bldg, 0.0::double precision))) "
        "ELSE 0.0::double precision END"
    )
    excl_span = FIRST_PARTY_EXCL_HI - FIRST_PARTY_EXCL_LO
    w_excl_expr = (
        f"LEAST(1.0::double precision, GREATEST(0.0::double precision, "
        f"({FIRST_PARTY_EXCL_HI:.2f}::double precision - COALESCE(sp.source_avg_other_families, 0.0::double precision)) "
        f"/ ({excl_span!r}::double precision)))"
    )
    fp_gate = (
        f"sp.ch = 'f' AND sp.is_first_party_operator AND sp.source_n_npis > 0 "
        f"AND sp.sens_p >= {FIRST_PARTY_MIN_SENSITIVITY_P:.2f}::double precision"
    )
    return f"""
    bldg_payer_captivity AS (
        SELECT sp.npi, sp.building_key, sp.parent_key,
               (calc.phi * GREATEST(calc.k_bldg, calc.k_fp)) AS kappa_p,
               (calc.phi * GREATEST(calc.k_bldg, calc.a_fp)) AS alpha_p
          FROM stage_payer_presence AS sp
          JOIN stage_buildings_raw AS sb ON sb.npi = sp.npi AND sb.building_key = sp.building_key
          LEFT JOIN v14_captive_buildings AS cb
            ON cb.building_key = sb.base_building_key AND cb.family_key = sp.family_key
          CROSS JOIN LATERAL (
              SELECT ({phi_expr}) AS phi, ({k_bldg_expr}) AS k_bldg,
                     CASE WHEN {fp_gate} THEN ({w_excl_expr}) ELSE 0.0::double precision END AS k_fp,
                     CASE WHEN {fp_gate} THEN (
                         CASE WHEN ({w_excl_expr}) >= 0.50::double precision THEN 1.0::double precision
                              ELSE {FIRST_PARTY_ALPHA_OPEN:.2f}::double precision END
                     ) ELSE 0.0::double precision END AS a_fp
          ) AS calc
         WHERE calc.phi > 0.0::double precision
           AND (calc.phi * GREATEST(calc.k_bldg, calc.a_fp)) > 0.0::double precision
    ),
    bldg_v14_captivity AS MATERIALIZED (
        SELECT DISTINCT ON (npi, building_key)
               npi, building_key, kappa_p AS kappa_b, alpha_p AS alpha_b,
               parent_key AS capt_parent_key
          FROM bldg_payer_captivity
         ORDER BY npi, building_key, alpha_p DESC, kappa_p DESC, parent_key COLLATE "C" ASC
    ),
    v14_candidate_npis AS MATERIALIZED (
        SELECT DISTINCT npi FROM bldg_v14_captivity
    ),"""


def _v14_reg_cte_sql(
    db_schema: str,
    consts: v8_sql.V8ScoreConstants,
    *,
    has_npi_registry_dates: bool,
) -> str:
    if not has_npi_registry_dates:
        return """
    v14_npi_reg AS MATERIALIZED (
        SELECT cn.npi, false AS has_recent_registry, false AS has_recent_12m, false AS has_recent_6m
          FROM v14_candidate_npis AS cn
    ),"""
    recent_iso = v10.validate_iso_date_literal(consts.recent_cutoff_iso, "recent_cutoff_iso")
    recent_12m_iso = v10.validate_iso_date_literal(consts.recent_12m_cutoff_iso, "recent_12m_cutoff_iso")
    recent_6m_iso = v10.validate_iso_date_literal(consts.recent_6m_cutoff_iso, "recent_6m_cutoff_iso")
    recent_expr = (
        f"DATE '{recent_iso}'" if recent_iso else f"(CURRENT_DATE - INTERVAL '{consts.recent_months} months')::date"
    )
    recent_12m_expr = f"DATE '{recent_12m_iso}'" if recent_12m_iso else f"({recent_expr} + INTERVAL '12 months')::date"
    recent_6m_expr = f"DATE '{recent_6m_iso}'" if recent_6m_iso else f"({recent_expr} + INTERVAL '18 months')::date"
    reg_date = "GREATEST(n.last_update_date, n.certification_date)"
    return f"""
    v14_npi_reg AS MATERIALIZED (
        SELECT cn.npi,
               (({reg_date}) >= {recent_expr}) IS TRUE AS has_recent_registry,
               (({reg_date}) >= {recent_12m_expr}) IS TRUE AS has_recent_12m,
               (({reg_date}) >= {recent_6m_expr}) IS TRUE AS has_recent_6m
          FROM v14_candidate_npis AS cn
          LEFT JOIN {db_schema}.npi AS n ON n.npi = cn.npi
    ),"""


def _v14_tax_cte_sql(db_schema: str, *, has_npi_taxonomy_table: bool) -> str:
    if not has_npi_taxonomy_table:
        return """
    v14_npi_tax AS (
        SELECT NULL::bigint AS npi, false AS is_telehealth_spec, NULL::varchar(2)[] AS pri_lic_states WHERE FALSE
    ),"""
    return f"""
    v14_npi_tax AS MATERIALIZED (
        SELECT t.npi,
               bool_or(BTRIM(COALESCE(t.healthcare_provider_taxonomy_code, '')) LIKE '2084P%'
                    OR BTRIM(COALESCE(t.healthcare_provider_taxonomy_code, '')) LIKE '2085%') AS is_telehealth_spec,
               ARRAY_AGG(DISTINCT UPPER(BTRIM(t.provider_license_number_state_code))::varchar(2))
                   FILTER (
                       WHERE UPPER(BTRIM(COALESCE(t.healthcare_provider_primary_taxonomy_switch, ''))) = 'Y'
                         AND UPPER(BTRIM(COALESCE(t.provider_license_number_state_code, ''))) ~ '^[A-Z][A-Z]$'
                   ) AS pri_lic_states
          FROM v14_candidate_npis AS cn
          JOIN {db_schema}.npi_taxonomy AS t ON t.npi = cn.npi
         GROUP BY t.npi
    ),"""


def _v14_pri_sites_ctes_sql() -> str:
    dist_dp = v10._haversine_expr("sb.lat", "sb.lon", "p.lat", "p.lon")
    return f"""
    v14_pri_sites AS MATERIALIZED (
        SELECT sb.npi, sb.bldg_state, sb.lat, sb.lon
          FROM stage_buildings_raw AS sb
          JOIN v14_candidate_npis AS cn ON cn.npi = sb.npi
         WHERE sb.has_nppes_primary
    ),
    v14_pri_summary AS MATERIALIZED (
        SELECT npi, ARRAY_AGG(DISTINCT bldg_state) FILTER (WHERE bldg_state IS NOT NULL) AS pri_states
          FROM v14_pri_sites
         GROUP BY npi
    ),
    v14_doc_pri_dist AS (
        SELECT sb.npi, sb.building_key, MIN({dist_dp}) AS min_dist_to_pri
          FROM stage_buildings_raw AS sb
          JOIN v14_pri_sites AS p ON p.npi = sb.npi
         WHERE sb.has_cms_doctors AND NOT sb.has_nppes_primary
           AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL
           AND p.lat IS NOT NULL AND p.lon IS NOT NULL
         GROUP BY sb.npi, sb.building_key
    ),"""


def _v14_stale_doc_ctes_sql() -> str:
    return (
        _v14_pri_sites_ctes_sql()
        + f"""
    v14_captive_pri_gate AS MATERIALIZED (
        SELECT DISTINCT sb.npi
          FROM stage_buildings_raw AS sb
          JOIN v14_candidate_npis AS cn ON cn.npi = sb.npi
          JOIN bldg_v14_captivity AS bcap ON bcap.npi = sb.npi AND bcap.building_key = sb.building_key
          JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
          JOIN v14_npi_tax AS nt ON nt.npi = sb.npi
         WHERE sb.has_nppes_primary AND sb.bldg_state IS NOT NULL
           AND nt.pri_lic_states IS NOT NULL AND sb.bldg_state = ANY(nt.pri_lic_states)
           AND bcap.alpha_b >= {CAPTIVE_RELOC_MIN_ALPHA:.2f}::double precision
           AND bpc.positive_family_count >= 1
    ),
    v14_revoked_doc_buildings AS MATERIALIZED (
        SELECT rdb.npi, rdb.building_key
          FROM v13_revoked_doc_buildings AS rdb
          JOIN v14_candidate_npis AS cn ON cn.npi = rdb.npi
        UNION
        SELECT sb.npi, sb.building_key
          FROM stage_buildings_raw AS sb
          JOIN v14_captive_pri_gate AS cpg ON cpg.npi = sb.npi
          JOIN npi_primary_summary AS ps ON ps.npi = sb.npi
          JOIN v14_npi_reg AS nr ON nr.npi = sb.npi
          JOIN v14_npi_tax AS nt ON nt.npi = sb.npi
          JOIN v14_pri_summary AS vps ON vps.npi = sb.npi
          JOIN v14_doc_pri_dist AS dpd ON dpd.npi = sb.npi AND dpd.building_key = sb.building_key
          LEFT JOIN npi_revoke_eval AS re ON re.npi = sb.npi
         WHERE sb.has_cms_doctors AND NOT sb.has_nppes_primary
           AND NOT ps.is_org AND NOT COALESCE(re.revoke_stale_pri, false)
           AND NOT COALESCE(nt.is_telehealth_spec, false)
           AND nr.has_recent_12m AND nt.pri_lic_states IS NOT NULL
           AND (sb.bldg_state IS NULL
                OR (NOT (sb.bldg_state = ANY(COALESCE(vps.pri_states, ARRAY[]::varchar(2)[])))
                    AND NOT (sb.bldg_state = ANY(nt.pri_lic_states))))
           AND dpd.min_dist_to_pri >= {v11.STALE_DOC_REVOKE_MIN_MILES:.1f}::double precision
    ),"""
    )


def _v14_eff_mode_ctes_sql() -> str:
    min_families = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
    med_corr = (
        f"(bpc.positive_family_count >= {min_families} "
        f"OR COALESCE(bcap.alpha_b, 0.0::double precision) >= {CAPTIVE_RELOC_MIN_ALPHA:.2f}::double precision)"
    )
    return f"""
    v14_stage_buildings_eff AS MATERIALIZED (
        SELECT sb.*, (sb.has_cms_doctors AND rdb.npi IS NULL) AS eff_has_cms_doctors,
               COALESCE(bcap.alpha_b, 0.0::double precision) AS alpha_b_eff
          FROM stage_buildings_raw AS sb
          JOIN v14_candidate_npis AS cn ON cn.npi = sb.npi
          LEFT JOIN v14_revoked_doc_buildings AS rdb
            ON rdb.npi = sb.npi AND rdb.building_key = sb.building_key
          LEFT JOIN bldg_v14_captivity AS bcap
            ON bcap.npi = sb.npi AND bcap.building_key = sb.building_key
    ),
    v14_npi_eff_doc_summary AS MATERIALIZED (
        SELECT sbe.npi,
               COUNT(*) FILTER (WHERE sbe.eff_has_cms_doctors)::int AS eff_n_doc_bldgs,
               bool_or(sbe.eff_has_cms_doctors AND sbe.lat IS NOT NULL AND sbe.lon IS NOT NULL) AS eff_has_doc_geo,
               bool_or(sbe.eff_has_cms_doctors AND sbe.lat IS NOT NULL AND sbe.lon IS NOT NULL AND {med_corr}) AS eff_has_corr_doc_geo,
               bool_or(sbe.eff_has_cms_doctors AND {med_corr}) AS eff_has_corr_doc_any,
               bool_or(sbe.has_pecos_ffs AND sbe.lat IS NOT NULL AND sbe.lon IS NOT NULL AND {med_corr}) AS eff_has_corr_pecos_geo,
               bool_or(sbe.has_pecos_ffs AND {med_corr}) AS eff_has_corr_pecos_any
          FROM v14_stage_buildings_eff AS sbe
          JOIN bldg_payer_counts AS bpc ON bpc.npi = sbe.npi AND bpc.building_key = sbe.building_key
          LEFT JOIN bldg_v14_captivity AS bcap ON bcap.npi = sbe.npi AND bcap.building_key = sbe.building_key
         GROUP BY sbe.npi
    ),
    v14_npi_anchor_mode AS MATERIALIZED (
        SELECT ps.npi, ps.n_stage_bldgs, eds.eff_n_doc_bldgs AS n_doc_bldgs, ps.n_pecos_bldgs,
               ps.has_pri_any, ps.has_pri_geo, ps.has_recent_pri_any, ps.is_org,
               eds.eff_has_doc_geo AS has_doc_geo, eds.eff_has_corr_doc_geo AS has_corr_doc_geo,
               eds.eff_has_corr_pecos_geo AS has_corr_pecos_geo,
               eds.eff_has_corr_doc_any AS has_corr_doc_any,
               eds.eff_has_corr_pecos_any AS has_corr_pecos_any,
               COALESCE(re.revoke_stale_pri, false) AS revoke_stale_pri,
               COALESCE(re.revoke_stale_pri, false) AS drop_stale_pri,
               (ps.has_pri_any AND NOT COALESCE(re.revoke_stale_pri, false)) AS eff_has_pri_any
          FROM npi_primary_summary AS ps
          JOIN v14_npi_eff_doc_summary AS eds ON eds.npi = ps.npi
          LEFT JOIN npi_revoke_eval AS re ON re.npi = ps.npi
    ),"""


def _v14_office_anchors_ctes_sql(consts: v8_sql.V8ScoreConstants) -> str:
    return f"""
    v14_office_anchors AS MATERIALIZED (
        SELECT DISTINCT sr.npi, sr.building_key, sr.street_address_key
          FROM stage_rows AS sr
          JOIN v14_npi_anchor_mode AS am ON am.npi = sr.npi
          LEFT JOIN v14_revoked_doc_buildings AS rdb
            ON rdb.npi = sr.npi AND rdb.building_key = sr.building_key
         WHERE NOT sr.is_mail AND sr.street_address_key IS NOT NULL
           AND ((sr.address_source_mask & {v8_sql.V8_PECOS_SOURCE_BIT}) <> 0
                OR ((sr.address_source_mask & {consts.cms_bit}) <> 0 AND rdb.npi IS NULL)
                OR ((sr.address_source_mask & {consts.nppes_bit}) <> 0
                    AND LOWER(sr.type) = 'primary' AND NOT am.revoke_stale_pri))
    ),
    v14_site_offices AS MATERIALIZED (
        SELECT o.npi, o.building_key, o.address_key, o.containers, o.tenants_cmp,
               (oa.street_address_key IS NOT NULL) AS has_exact_anchor,
               o.pos_parents, o.sole_parent
          FROM site_offices AS o
          JOIN v14_candidate_npis AS cn ON cn.npi = o.npi
          LEFT JOIN v14_office_anchors AS oa
            ON oa.npi = o.npi AND oa.building_key = o.building_key AND oa.street_address_key = o.address_key
    ),"""


def _v14_suite_window_ctes_sql() -> str:
    return """
    v14_site_office_pair_marks AS (
        SELECT o.*, (o.has_exact_anchor OR cardinality(o.pos_parents) > 0) AS is_sup,
               (o.has_exact_anchor OR cardinality(o.pos_parents) >= 2) AS is_indep,
               CASE WHEN NOT o.has_exact_anchor AND o.sole_parent IS NOT NULL AND o.tenants_cmp <> ''
                     AND ROW_NUMBER() OVER (
                             PARTITION BY o.npi, o.building_key,
                                          (NOT o.has_exact_anchor AND o.sole_parent IS NOT NULL AND o.tenants_cmp <> ''),
                                          o.tenants_cmp, o.sole_parent ORDER BY o.address_key
                         ) = 1 THEN 1 ELSE 0 END AS ten_pair_first,
               CASE WHEN NOT o.has_exact_anchor AND o.sole_parent IS NOT NULL AND o.containers <> ''
                     AND ROW_NUMBER() OVER (
                             PARTITION BY o.npi, o.building_key,
                                          (NOT o.has_exact_anchor AND o.sole_parent IS NOT NULL AND o.containers <> ''),
                                          o.containers, o.sole_parent ORDER BY o.address_key
                         ) = 1 THEN 1 ELSE 0 END AS ctr_pair_first
          FROM v14_site_offices AS o
    ),
    v14_site_office_windowed AS (
        SELECT m.npi, m.building_key, m.address_key, m.containers, m.tenants_cmp,
               m.has_exact_anchor, m.pos_parents, m.sole_parent,
               MIN(CASE WHEN m.is_sup AND m.tenants_cmp <> '' THEN m.tenants_cmp END COLLATE "C") OVER (PARTITION BY m.npi, m.building_key) AS ten_sup_min,
               MAX(CASE WHEN m.is_sup AND m.tenants_cmp <> '' THEN m.tenants_cmp END COLLATE "C") OVER (PARTITION BY m.npi, m.building_key) AS ten_sup_max,
               MIN(CASE WHEN m.is_indep AND m.tenants_cmp <> '' THEN m.tenants_cmp END COLLATE "C") OVER (PARTITION BY m.npi, m.building_key) AS ten_indep_min,
               MAX(CASE WHEN m.is_indep AND m.tenants_cmp <> '' THEN m.tenants_cmp END COLLATE "C") OVER (PARTITION BY m.npi, m.building_key) AS ten_indep_max,
               MIN(CASE WHEN m.is_sup AND m.containers <> '' THEN m.containers END COLLATE "C") OVER (PARTITION BY m.npi, m.building_key) AS ctr_sup_min,
               MAX(CASE WHEN m.is_sup AND m.containers <> '' THEN m.containers END COLLATE "C") OVER (PARTITION BY m.npi, m.building_key) AS ctr_sup_max,
               MIN(CASE WHEN m.is_indep AND m.containers <> '' THEN m.containers END COLLATE "C") OVER (PARTITION BY m.npi, m.building_key) AS ctr_indep_min,
               MAX(CASE WHEN m.is_indep AND m.containers <> '' THEN m.containers END COLLATE "C") OVER (PARTITION BY m.npi, m.building_key) AS ctr_indep_max,
               SUM(m.ten_pair_first) OVER (PARTITION BY m.npi, m.building_key) AS ten_tot,
               SUM(m.ten_pair_first) OVER (PARTITION BY m.npi, m.building_key, m.tenants_cmp) AS ten_same_v,
               SUM(m.ten_pair_first) OVER (PARTITION BY m.npi, m.building_key, m.sole_parent) AS ten_same_p,
               SUM(m.ctr_pair_first) OVER (PARTITION BY m.npi, m.building_key) AS ctr_tot,
               SUM(m.ctr_pair_first) OVER (PARTITION BY m.npi, m.building_key, m.containers) AS ctr_same_v,
               SUM(m.ctr_pair_first) OVER (PARTITION BY m.npi, m.building_key, m.sole_parent) AS ctr_same_p
          FROM v14_site_office_pair_marks AS m
    ),"""


def _v14_suite_decisions_cte_sql() -> str:
    return (
        _v14_suite_window_ctes_sql()
        + """
    v14_suite_conflict_decisions AS MATERIALIZED (
        SELECT a.npi, a.building_key, a.address_key,
               (cardinality(a.pos_parents) = 0) AS should_dampen,
               a.sole_parent AS suite_pivotal_parent
          FROM v14_site_office_windowed AS a
         WHERE NOT a.has_exact_anchor AND cardinality(a.pos_parents) <= 1
           AND (a.containers <> '' OR a.tenants_cmp <> '')
           AND ((cardinality(a.pos_parents) = 0 AND (
                    (a.tenants_cmp <> '' AND a.ten_sup_min IS NOT NULL AND (a.ten_sup_min <> a.tenants_cmp OR a.ten_sup_max <> a.tenants_cmp))
                    OR (a.containers <> '' AND a.ctr_sup_min IS NOT NULL AND (a.ctr_sup_min <> a.containers OR a.ctr_sup_max <> a.containers))))
                OR (a.sole_parent IS NOT NULL AND (
                    (a.tenants_cmp <> '' AND ((a.ten_indep_min IS NOT NULL AND (a.ten_indep_min <> a.tenants_cmp OR a.ten_indep_max <> a.tenants_cmp))
                        OR (a.ten_tot - a.ten_same_v - a.ten_same_p + 1) > 0))
                    OR (a.containers <> '' AND ((a.ctr_indep_min IS NOT NULL AND (a.ctr_indep_min <> a.containers OR a.ctr_indep_max <> a.containers))
                        OR (a.ctr_tot - a.ctr_same_v - a.ctr_same_p + 1) > 0)))))
    ),"""
    )


def _v14_reloc_dist_sql(haversine_sql: str) -> str:
    min_families = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
    med_corr_s = f"(bpc.positive_family_count >= {min_families} OR s.alpha_b_eff >= {CAPTIVE_RELOC_MIN_ALPHA:.2f}::double precision)"
    return f"""
    v14_reloc_buildings AS MATERIALIZED (
        SELECT sb.npi, sb.building_key, sb.bldg_state, sb.lat, sb.lon
          FROM v14_stage_buildings_eff AS sb
          JOIN v14_npi_anchor_mode AS am ON am.npi = sb.npi
          JOIN v14_npi_reg AS nr ON nr.npi = sb.npi
          JOIN v14_npi_tax AS nt ON nt.npi = sb.npi
          JOIN bldg_v14_captivity AS bcap ON bcap.npi = sb.npi AND bcap.building_key = sb.building_key
         WHERE NOT am.is_org AND NOT nr.has_recent_registry AND NOT am.has_recent_pri_any
           AND bcap.alpha_b >= {CAPTIVE_RELOC_MIN_ALPHA:.2f}::double precision
           AND sb.bldg_state IS NOT NULL AND nt.pri_lic_states IS NOT NULL
           AND sb.bldg_state = ANY(nt.pri_lic_states)
    ),
    v14_anchor_geos AS (
        SELECT s.npi, s.lat AS alat, s.lon AS alon
          FROM v14_stage_buildings_eff AS s
          JOIN bldg_payer_counts AS bpc ON bpc.npi = s.npi AND bpc.building_key = s.building_key
          JOIN v14_npi_anchor_mode AS am ON am.npi = s.npi
         WHERE s.lat IS NOT NULL AND s.lon IS NOT NULL
           AND ((s.has_pecos_ffs AND s.alpha_b_eff >= {CAPTIVE_RELOC_MIN_ALPHA:.2f}::double precision)
                OR (am.drop_stale_pri AND am.has_corr_doc_geo AND s.eff_has_cms_doctors AND {med_corr_s})
                OR (am.drop_stale_pri AND NOT am.has_corr_doc_geo AND am.has_corr_pecos_geo AND s.has_pecos_ffs AND {med_corr_s})
                OR (NOT am.drop_stale_pri AND am.has_pri_geo AND (s.has_nppes_primary OR (s.eff_has_cms_doctors AND {med_corr_s})))
                OR (NOT am.drop_stale_pri AND NOT am.has_pri_geo AND am.has_doc_geo AND s.eff_has_cms_doctors)
                OR (NOT am.drop_stale_pri AND NOT am.has_pri_geo AND NOT am.has_doc_geo AND s.has_pecos_ffs))
        UNION ALL
        SELECT rb.npi, rb.lat AS alat, rb.lon AS alon
          FROM v14_reloc_buildings AS rb
         WHERE rb.lat IS NOT NULL AND rb.lon IS NOT NULL
    ),
    v14_building_distances AS (
        SELECT sb.npi, sb.building_key, MIN({haversine_sql}) AS min_dist_mi
          FROM v14_stage_buildings_eff AS sb
          JOIN v14_anchor_geos AS ag ON ag.npi = sb.npi
         WHERE sb.lat IS NOT NULL AND sb.lon IS NOT NULL
         GROUP BY sb.npi, sb.building_key
    ),"""


def _v14_bldg_states_sql() -> str:
    """Build ``v14_stage_buildings`` and ``v14_anchor_states`` CTEs."""
    min_families = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
    med_corr_sb = f"(bpc.positive_family_count >= {min_families} OR sb.alpha_b_eff >= {CAPTIVE_RELOC_MIN_ALPHA:.2f}::double precision)"
    pre_reloc_expr = (
        f"CASE WHEN sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL "
        f"AND sb.alpha_b_eff >= {CAPTIVE_RELOC_MIN_ALPHA:.2f}::double precision THEN true "
        f"WHEN am.drop_stale_pri AND am.has_corr_doc_geo "
        f"THEN (sb.eff_has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND {med_corr_sb}) "
        f"WHEN am.drop_stale_pri AND am.has_corr_pecos_geo "
        f"THEN (sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND {med_corr_sb}) "
        f"WHEN am.drop_stale_pri THEN false "
        f"WHEN am.has_pri_geo THEN (sb.has_nppes_primary OR (sb.lat IS NOT NULL AND sb.lon IS NOT NULL "
        f"AND sb.eff_has_cms_doctors AND {med_corr_sb})) "
        f"WHEN am.has_doc_geo THEN (sb.eff_has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL) "
        f"ELSE (sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL) END"
    )
    return f"""
    v14_stage_buildings AS MATERIALIZED (
        SELECT sb.*, (sb.has_nppes_primary AND NOT am.revoke_stale_pri) AS eff_has_nppes_primary,
               ({pre_reloc_expr}) AS is_pre_reloc_anchor,
               (({pre_reloc_expr}) OR (rb.npi IS NOT NULL AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL)) AS is_anchor,
               bd.min_dist_mi
          FROM v14_stage_buildings_eff AS sb
          JOIN v14_npi_anchor_mode AS am ON am.npi = sb.npi
          JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
          LEFT JOIN v14_reloc_buildings AS rb ON rb.npi = sb.npi AND rb.building_key = sb.building_key
          LEFT JOIN v14_building_distances AS bd ON bd.npi = sb.npi AND bd.building_key = sb.building_key
    ),
    v14_anchor_states AS MATERIALIZED (
        SELECT u.npi, ARRAY_AGG(DISTINCT u.st) FILTER (WHERE u.st IS NOT NULL) AS anchor_states
          FROM (
              SELECT sb.npi, unnest(nps.primary_states) AS st
                FROM v14_candidate_npis AS sb
                JOIN v14_npi_anchor_mode AS am ON am.npi = sb.npi
                JOIN npi_primary_states AS nps ON nps.npi = sb.npi
               WHERE NOT am.drop_stale_pri
              UNION ALL
              SELECT sb.npi, sb.bldg_state AS st
                FROM v14_stage_buildings AS sb
                JOIN v14_npi_anchor_mode AS am ON am.npi = sb.npi
               WHERE am.drop_stale_pri AND sb.is_pre_reloc_anchor AND sb.bldg_state IS NOT NULL
              UNION ALL
              SELECT sb.npi, sb.bldg_state AS st
                FROM v14_stage_buildings AS sb
                JOIN v14_npi_anchor_mode AS am ON am.npi = sb.npi
                JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
                LEFT JOIN (
                    SELECT DISTINCT s2.npi
                      FROM v14_stage_buildings AS s2
                     WHERE s2.is_pre_reloc_anchor AND s2.bldg_state IS NOT NULL
                ) AS has_pre_anc ON has_pre_anc.npi = sb.npi
               WHERE am.drop_stale_pri AND sb.bldg_state IS NOT NULL
                 AND has_pre_anc.npi IS NULL AND {med_corr_sb}
                 AND CASE WHEN am.has_corr_doc_any THEN sb.eff_has_cms_doctors ELSE sb.has_pecos_ffs END
              UNION ALL
              SELECT rb.npi, rb.bldg_state AS st FROM v14_reloc_buildings AS rb
          ) AS u
         GROUP BY u.npi
    ),"""


def _v14_campus_ctes_sql() -> str:
    camp_dist = v10._haversine_expr("sb.lat", "sb.lon", "anc.lat", "anc.lon")
    return f"""
    v14_bldg_pos_families AS MATERIALIZED (
        SELECT sp.npi, sp.building_key,
               ARRAY_AGG(DISTINCT sp.family_key)::varchar(128)[] AS pos_families
          FROM stage_payer_presence AS sp
          JOIN v14_candidate_npis AS cn ON cn.npi = sp.npi
         WHERE sp.is_informative
         GROUP BY sp.npi, sp.building_key
    ),
    v14_campus_buildings AS MATERIALIZED (
        SELECT DISTINCT sb.npi, sb.building_key
          FROM v14_stage_buildings AS sb
          JOIN bldg_v14_captivity AS bcap ON bcap.npi = sb.npi AND bcap.building_key = sb.building_key
          JOIN v14_bldg_pos_families AS bf ON bf.npi = sb.npi AND bf.building_key = sb.building_key
          JOIN v14_stage_buildings AS anc
            ON anc.npi = sb.npi AND anc.bldg_state = sb.bldg_state
           AND (anc.eff_has_cms_doctors OR anc.has_pecos_ffs OR anc.eff_has_nppes_primary)
           AND anc.lat IS NOT NULL AND anc.lon IS NOT NULL
          JOIN v14_bldg_pos_families AS af ON af.npi = anc.npi AND af.building_key = anc.building_key
         WHERE NOT (sb.eff_has_cms_doctors OR sb.has_pecos_ffs OR sb.eff_has_nppes_primary)
           AND sb.has_street_row AND bcap.kappa_b >= {CAMPUS_ANCHOR_MIN_KAPPA:.2f}::double precision
           AND sb.bldg_state IS NOT NULL AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL
           AND cardinality(bf.pos_families) > 0 AND cardinality(af.pos_families) > 0
           AND (af.pos_families <@ bf.pos_families)
           AND ({camp_dist}) <= {CAMPUS_ANCHOR_MAX_MILES:.1f}::double precision
    ),"""


def v14_anchor_ctes_sql(
    db_schema: str,
    consts: v8_sql.V8ScoreConstants,
    haversine_sql: str,
    *,
    has_npi_registry_dates: bool = False,
    has_npi_taxonomy_table: bool = False,
) -> str:
    """Build V14 candidate-scoped revocation, suite conflict, relocation anchor, and campus CTEs."""
    return (
        _v14_reg_cte_sql(db_schema, consts, has_npi_registry_dates=has_npi_registry_dates)
        + _v14_tax_cte_sql(db_schema, has_npi_taxonomy_table=has_npi_taxonomy_table)
        + _v14_stale_doc_ctes_sql()
        + _v14_eff_mode_ctes_sql()
        + _v14_office_anchors_ctes_sql(consts)
        + _v14_suite_decisions_cte_sql()
        + _v14_reloc_dist_sql(haversine_sql)
        + _v14_bldg_states_sql()
        + _v14_campus_ctes_sql()
    )


def _v14_geo_term_sql() -> str:
    return (
        "CASE WHEN COALESCE(am.is_org, false) THEN 0.0::double precision "
        "WHEN sb.is_anchor THEN 0.0::double precision "
        "WHEN sb.min_dist_mi IS NULL THEN "
        "CASE WHEN sb.bldg_state IS NOT NULL AND vas.anchor_states IS NOT NULL "
        "AND NOT (sb.bldg_state = ANY(vas.anchor_states)) "
        "THEN (-0.95)::double precision ELSE 0.0::double precision END "
        "WHEN sb.min_dist_mi <= 20.0 THEN 0.15::double precision "
        "WHEN sb.min_dist_mi <= 60.0 THEN 0.0::double precision "
        "WHEN sb.min_dist_mi <= 150.0 THEN (-0.60)::double precision "
        "ELSE (-1.05)::double precision END"
    )


def _v14_gls_totals_cte_sql() -> str:
    return """
    v14_bldg_gls_totals AS MATERIALIZED (
        SELECT bfg.npi, bfg.building_key,
               SUM(bfg.n_pres_c::double precision / bfg.d_c ORDER BY bfg.family_key COLLATE "C" ASC)::double precision AS h_pres,
               SUM((bfg.n_c - bfg.n_pres_c)::double precision / bfg.d_c ORDER BY bfg.family_key COLLATE "C" ASC)::double precision AS h_abs,
               SUM(bfg.s_pos_c / bfg.d_c ORDER BY bfg.family_key COLLATE "C" ASC)::double precision AS num_pos_sum,
               SUM(bfg.s_neg_c / bfg.d_c ORDER BY bfg.family_key COLLATE "C" ASC)::double precision AS num_neg_sum,
               COUNT(*) FILTER (WHERE bfg.n_pres_c > 0)::int AS pos_family_count
          FROM bldg_family_gls AS bfg
          JOIN v14_candidate_npis AS cn ON cn.npi = bfg.npi
         GROUP BY bfg.npi, bfg.building_key
    ),"""


def _v14_gls_initial_laterals_sql(consts: v8_sql.V8ScoreConstants) -> str:
    """Build lateral calculations for V14 anchor, captivity, and GLS initial terms."""
    geo_expr = _v14_geo_term_sql()
    return f"""
          CROSS JOIN LATERAL (
              SELECT COALESCE(bcap.kappa_b, 0.0::double precision) AS kappa_b,
                     COALESCE(bcap.alpha_b, 0.0::double precision) AS alpha_b,
                     (sb.eff_has_cms_doctors OR sb.has_pecos_ffs OR sb.eff_has_nppes_primary) AS eff_is_anchored,
                     (vcb.npi IS NOT NULL) AS is_campus_anchor, ({geo_expr}) AS geo_term
          ) AS base_flags
          CROSS JOIN LATERAL (
              SELECT CASE WHEN base_flags.is_campus_anchor THEN 0.0::double precision
                          WHEN base_flags.geo_term >= 0.0::double precision THEN (1.0::double precision - base_flags.kappa_b)
                          ELSE 1.0::double precision END AS abs_scale
          ) AS scale_row
          CROSS JOIN LATERAL (
              SELECT CASE WHEN sb.eff_has_cms_doctors
                               THEN {consts.w_doc:.4f}::double precision / power(GREATEST(1, am.n_doc_bldgs)::double precision, {consts.doc_exp:.2f})
                                    + CASE WHEN sb.has_pecos_ffs THEN {v8_sql.V8_W_PECOS_FFS_CO_BONUS:.4f}::double precision ELSE 0.0::double precision END
                          WHEN sb.has_pecos_ffs
                               THEN {v8_sql.V8_W_PECOS_FFS:.4f}::double precision / power(GREATEST(1, am.n_pecos_bldgs)::double precision, {v8_sql.V8_PECOS_FANOUT_EXP:.2f})
                          WHEN COALESCE(am.n_doc_bldgs, 0) > 0 THEN ({consts.w_doc_abs:.4f})::double precision * scale_row.abs_scale
                          ELSE 0.0::double precision END AS doc_term,
                     CASE WHEN sb.eff_has_nppes_primary
                               THEN {consts.w_pri:.4f}::double precision
                                    + CASE WHEN sb.has_recent_nppes_primary THEN {consts.w_rec:.4f}::double precision ELSE 0.0::double precision END
                          WHEN COALESCE(am.eff_has_pri_any, false) THEN ({consts.w_pri_abs:.4f})::double precision * scale_row.abs_scale
                          ELSE 0.0::double precision END AS pri_term
          ) AS anc_terms
          CROSS JOIN LATERAL (
              SELECT base_flags.kappa_b, base_flags.alpha_b, base_flags.eff_is_anchored,
                     base_flags.is_campus_anchor, base_flags.geo_term,
                     ({consts.bias:.4f}::double precision + anc_terms.doc_term + anc_terms.pri_term + base_flags.geo_term
                      + CASE WHEN base_flags.is_campus_anchor THEN {W_CAMPUS:.4f}::double precision ELSE 0.0::double precision END
                      + {W_STRUCT_CAPTIVE:.4f}::double precision * base_flags.alpha_b
                        * CASE WHEN base_flags.eff_is_anchored OR base_flags.is_campus_anchor
                               THEN {STRUCT_ANCHORED_SCALE:.4f}::double precision ELSE 1.0::double precision END) AS base_no_zero_ev,
                     (GREATEST(0.0::double precision, -anc_terms.pri_term)
                      + GREATEST(0.0::double precision, -anc_terms.doc_term)) AS waived_abs_anchor
          ) AS terms
          CROSS JOIN LATERAL (
              SELECT (1.0::double precision - terms.kappa_b) AS pi_b,
                     (COALESCE(vgt.h_pres, 0.0::double precision)
                      + (1.0::double precision - terms.kappa_b) * COALESCE(vgt.h_abs, 0.0::double precision)) AS h_sum
          ) AS h_calc
          CROSS JOIN LATERAL (
              SELECT CASE WHEN h_calc.h_sum > 0.0::double precision
                          THEN COALESCE(vgt.num_pos_sum, 0.0::double precision) / (1.0::double precision + {v11.GLS_RHO0:.4f}::double precision * h_calc.h_sum)
                          ELSE 0.0::double precision END AS pp,
                     CASE WHEN h_calc.h_sum > 0.0::double precision
                          THEN (h_calc.pi_b * COALESCE(vgt.num_neg_sum, 0.0::double precision)) / (1.0::double precision + {v11.GLS_RHO0:.4f}::double precision * h_calc.h_sum)
                          ELSE 0.0::double precision END AS pn_raw
          ) AS gls"""


def _v14_gls_initial_ctes_sql(consts: v8_sql.V8ScoreConstants) -> str:
    pn_sat = v11._saturate_pn_sql("gls.pn_raw")
    return (
        _v14_gls_totals_cte_sql()
        + f"""
    v14_bldg_initial AS MATERIALIZED (
        SELECT sb.npi, sb.building_key, sb.has_street_row, sb.has_nppes_primary, sb.has_cms_doctors,
               am.is_org, COALESCE(nff.has_high_fanout, false) AS has_high_fanout,
               am.n_stage_bldgs, terms.eff_is_anchored, terms.is_campus_anchor,
               terms.kappa_b, terms.alpha_b, bcap.capt_parent_key,
               bpc.present_informative_count,
               COALESCE(vgt.pos_family_count, 0)::int AS pos_family_count,
               terms.geo_term, terms.base_no_zero_ev, terms.waived_abs_anchor,
               gls.pp, ({pn_sat}) AS pn_eff,
               (terms.base_no_zero_ev
                + CASE WHEN bpc.present_informative_count = 0 AND NOT terms.eff_is_anchored
                        AND terms.alpha_b < {ZERO_EV_SUPPRESS_MIN_ALPHA:.2f}::double precision
                       THEN ({consts.zero_ev:.4f})::double precision ELSE 0.0::double precision END
                + gls.pp + ({pn_sat})) AS initial_guard_logit
          FROM v14_stage_buildings AS sb
          JOIN v14_npi_anchor_mode AS am ON am.npi = sb.npi
          JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
          LEFT JOIN bldg_v14_captivity AS bcap ON bcap.npi = sb.npi AND bcap.building_key = sb.building_key
          LEFT JOIN v14_campus_buildings AS vcb ON vcb.npi = sb.npi AND vcb.building_key = sb.building_key
          LEFT JOIN npi_fanout_flags AS nff ON nff.npi = sb.npi
          LEFT JOIN v14_anchor_states AS vas ON vas.npi = sb.npi
          LEFT JOIN v14_bldg_gls_totals AS vgt ON vgt.npi = sb.npi AND vgt.building_key = sb.building_key{_v14_gls_initial_laterals_sql(consts)}
    ),"""
    )


def _v14_winner_scale_sql(consts: v8_sql.V8ScoreConstants) -> str:
    """Build V14 winner-overlap gap scaling and assignment-only pre-suite cap CTEs."""
    clamped_pre = v11._clamp_logit_sql(
        f"b.guard_logit - CASE WHEN b.apply_gap "
        f"THEN b.gap_scale_b * {v11.COMPETITION_GAMMA:.4f}::double precision "
        f"* GREATEST(0.0::double precision, b.best_guard_logit - b.guard_logit - {v11.COMPETITION_M0:.4f}::double precision) "
        "ELSE 0.0::double precision END",
        consts.logit_clamp,
    )
    return f"""
    v14_winner_families AS MATERIALIZED (
        SELECT DISTINCT b.npi, sp.family_key
          FROM v14_bldg_with_best AS b
          JOIN stage_payer_presence AS sp
            ON sp.npi = b.npi AND sp.building_key = b.building_key AND sp.is_informative
         WHERE b.has_street_row AND b.best_guard_logit IS NOT NULL
           AND b.guard_logit >= b.best_guard_logit - {v8_sql.V8_OFFICE_MARGIN_TOLERANCE}::double precision
    ),
    v14_bldg_winner_overlap AS MATERIALIZED (
        SELECT DISTINCT sp.npi, sp.building_key
          FROM stage_payer_presence AS sp
          JOIN v14_winner_families AS wf ON wf.npi = sp.npi AND wf.family_key = sp.family_key
         WHERE sp.is_informative
    ),
    v14_bldg_scaled AS (
        SELECT b.*,
               CASE WHEN b.kappa_b > 0.0::double precision
                     AND (b.geo_term >= 0.0::double precision OR bwo.npi IS NOT NULL)
                    THEN (1.0::double precision - b.kappa_b) ELSE 1.0::double precision END AS gap_scale_b
          FROM v14_bldg_with_best AS b
          LEFT JOIN v14_bldg_winner_overlap AS bwo ON bwo.npi = b.npi AND bwo.building_key = b.building_key
    ),
    v14_bldg_raw AS MATERIALIZED (
        SELECT b.*,
               CASE WHEN b.pos_family_count <= 1 AND NOT b.eff_is_anchored AND NOT b.is_campus_anchor
                    THEN LEAST(({clamped_pre}), {CAP_ASSIGN_ONLY_LOGIT:.6f}::double precision)
                    ELSE ({clamped_pre}) END AS pre_suite_logit
          FROM v14_bldg_scaled AS b
    ),"""


def _v14_gls_raw_ctes_sql(consts: v8_sql.V8ScoreConstants) -> str:
    """Build V14 zero-winner relief, best-guard, and pre-suite logit CTEs."""
    relief_expr = (
        f"CASE WHEN w.npi_zero_winner_eligible AND w.has_street_row AND ("
        f"(w.pos_family_count >= {v11.ZERO_WINNER_MIN_POS_FAMILIES} AND (w.pp + w.pn_eff) > 0.0::double precision) "
        f"OR (w.eff_is_anchored AND w.pos_family_count >= {v11.ZERO_WINNER_MIN_ANCHORED_POS_FAMILIES})"
        f") THEN w.waived_abs_anchor + GREATEST(0.0::double precision, ({-v11.ZERO_WINNER_PN_DAMP:.4f})::double precision * w.pn_eff) "
        "ELSE 0.0::double precision END"
    )
    return f"""
    v14_bldg_win AS (
        SELECT init.*,
               (MAX(init.initial_guard_logit) FILTER (WHERE init.has_street_row) OVER (PARTITION BY init.npi) IS NOT NULL
                AND MAX(init.initial_guard_logit) FILTER (WHERE init.has_street_row) OVER (PARTITION BY init.npi) < ({v11.ZERO_WINNER_LOGIT_THRESHOLD:.4f})::double precision
                AND (init.is_org OR NOT init.has_high_fanout)) AS npi_zero_winner_eligible
          FROM v14_bldg_initial AS init
    ),
    v14_bldg_base AS MATERIALIZED (
        SELECT w.*, (w.initial_guard_logit + ({relief_expr})) AS guard_logit
          FROM v14_bldg_win AS w
    ),
    v14_bldg_with_best AS MATERIALIZED (
        SELECT base.*,
               MAX(base.guard_logit) FILTER (WHERE base.has_street_row) OVER (PARTITION BY base.npi) AS best_guard_logit,
               (NOT base.is_org AND base.n_stage_bldgs >= 2
                AND MAX(base.guard_logit) FILTER (WHERE base.has_street_row) OVER (PARTITION BY base.npi) IS NOT NULL) AS apply_gap
          FROM v14_bldg_base AS base
    ),""" + _v14_winner_scale_sql(consts)


def _v14_loo_guard_sql(consts: v8_sql.V8ScoreConstants) -> str:
    """Build counterfactual V14 guard logits omitting each eligible payer."""
    dc_wo = v11._d_c_sql("bfg.n_c - 1")
    h_pres_wo = (
        "CASE WHEN bfg.n_c <= 1 THEN GREATEST(0.0::double precision, vgt.h_pres - bfg.n_pres_c::double precision / bfg.d_c) "
        f"ELSE GREATEST(0.0::double precision, vgt.h_pres - bfg.n_pres_c::double precision / bfg.d_c + GREATEST(0, bfg.n_pres_c - CASE WHEN bep.is_present THEN 1 ELSE 0 END)::double precision / ({dc_wo})) END"
    )
    h_abs_wo = (
        "CASE WHEN bfg.n_c <= 1 THEN GREATEST(0.0::double precision, vgt.h_abs - (bfg.n_c - bfg.n_pres_c)::double precision / bfg.d_c) "
        f"ELSE GREATEST(0.0::double precision, vgt.h_abs - (bfg.n_c - bfg.n_pres_c)::double precision / bfg.d_c + ((bfg.n_c - 1) - GREATEST(0, bfg.n_pres_c - CASE WHEN bep.is_present THEN 1 ELSE 0 END))::double precision / ({dc_wo})) END"
    )
    num_pos_wo = (
        "CASE WHEN bfg.n_c <= 1 THEN vgt.num_pos_sum - bfg.s_pos_c / bfg.d_c "
        f"ELSE vgt.num_pos_sum - bfg.s_pos_c / bfg.d_c + (bfg.s_pos_c - bep.e_pos) / ({dc_wo}) END"
    )
    num_neg_wo = (
        "CASE WHEN bfg.n_c <= 1 THEN vgt.num_neg_sum - bfg.s_neg_c / bfg.d_c "
        f"ELSE vgt.num_neg_sum - bfg.s_neg_c / bfg.d_c + (bfg.s_neg_c - bep.e_neg) / ({dc_wo}) END"
    )
    pn_eff_wo = v11._saturate_pn_sql("wo_pn.pn_wo")
    relief_wo = (
        f"CASE WHEN vr.npi_zero_winner_eligible AND vr.has_street_row AND ("
        f"(wo_pn.pos_fams_wo >= {v11.ZERO_WINNER_MIN_POS_FAMILIES} AND (wo_pn.pp_wo + ({pn_eff_wo})) > 0.0::double precision) "
        f"OR (vr.eff_is_anchored AND wo_pn.pos_fams_wo >= {v11.ZERO_WINNER_MIN_ANCHORED_POS_FAMILIES})"
        f") THEN vr.waived_abs_anchor + GREATEST(0.0::double precision, ({-v11.ZERO_WINNER_PN_DAMP:.4f})::double precision * ({pn_eff_wo})) "
        "ELSE 0.0::double precision END"
    )
    return f"""
    v14_bldg_guard_wo_elig AS MATERIALIZED (
        SELECT bep.npi, bep.building_key, bep.ch, bep.parent_key, wo_pn.pos_fams_wo,
               (vr.base_no_zero_ev
                + CASE WHEN (vr.present_informative_count - CASE WHEN bep.is_present THEN 1 ELSE 0 END) = 0
                        AND NOT vr.eff_is_anchored AND vr.alpha_b < {ZERO_EV_SUPPRESS_MIN_ALPHA:.2f}::double precision
                       THEN ({consts.zero_ev:.4f})::double precision ELSE 0.0::double precision END
                + wo_pn.pp_wo + ({pn_eff_wo}) + ({relief_wo})) AS guard_wo
          FROM bldg_elig_payers AS bep
          JOIN v14_bldg_raw AS vr ON vr.npi = bep.npi AND vr.building_key = bep.building_key
          JOIN v14_bldg_gls_totals AS vgt ON vgt.npi = bep.npi AND vgt.building_key = bep.building_key
          JOIN bldg_family_gls AS bfg
            ON bfg.npi = bep.npi AND bfg.building_key = bep.building_key AND bfg.family_key = bep.family_key
          CROSS JOIN LATERAL (
              SELECT (1.0::double precision - vr.kappa_b) AS pi_b, ({h_pres_wo}) AS h_pres_wo,
                     ({h_abs_wo}) AS h_abs_wo, ({num_pos_wo}) AS num_pos_wo, ({num_neg_wo}) AS num_neg_wo
          ) AS wo_raw
          CROSS JOIN LATERAL (
              SELECT (wo_raw.h_pres_wo + wo_raw.pi_b * wo_raw.h_abs_wo) AS h_sum_wo,
                     GREATEST(0, vr.pos_family_count - CASE WHEN bep.is_present AND bfg.n_pres_c <= 1 THEN 1 ELSE 0 END)::int AS pos_fams_wo
          ) AS wo_h
          CROSS JOIN LATERAL (
              SELECT CASE WHEN wo_h.h_sum_wo > 0.0::double precision
                          THEN wo_raw.num_pos_wo / (1.0::double precision + {v11.GLS_RHO0:.4f}::double precision * wo_h.h_sum_wo)
                          ELSE 0.0::double precision END AS pp_wo,
                     CASE WHEN wo_h.h_sum_wo > 0.0::double precision
                          THEN (wo_raw.pi_b * wo_raw.num_neg_wo) / (1.0::double precision + {v11.GLS_RHO0:.4f}::double precision * wo_h.h_sum_wo)
                          ELSE 0.0::double precision END AS pn_wo, wo_h.pos_fams_wo
          ) AS wo_pn
         WHERE bep.is_present OR (vr.apply_gap AND vr.has_street_row)
    ),"""


def _v14_loo_final_sql(consts: v8_sql.V8ScoreConstants) -> str:
    z_wo_clamped = v11._clamp_logit_sql(
        f"COALESCE(bgw.guard_wo, vr.guard_logit) - CASE WHEN vr.apply_gap AND bwo.best_guard_wo_p IS NOT NULL "
        f"THEN vr.gap_scale_b * {v11.COMPETITION_GAMMA:.4f}::double precision "
        f"* GREATEST(0.0::double precision, bwo.best_guard_wo_p - COALESCE(bgw.guard_wo, vr.guard_logit) - {v11.COMPETITION_M0:.4f}::double precision) "
        "ELSE 0.0::double precision END",
        consts.logit_clamp,
    )
    return f"""
    v14_best_guard_wo_payer AS MATERIALIZED (
        SELECT cand.npi, cand.ch, cand.parent_key,
               MAX(COALESCE(bgw.guard_wo, ob.guard_logit))::double precision AS best_guard_wo_p
          FROM (
              SELECT DISTINCT sp.npi, sp.ch, sp.parent_key
                FROM stage_payer_presence AS sp
                JOIN v14_bldg_raw AS vr ON vr.npi = sp.npi AND vr.building_key = sp.building_key
               WHERE sp.is_informative AND vr.apply_gap
          ) AS cand
          JOIN v14_bldg_raw AS ob ON ob.npi = cand.npi AND ob.has_street_row
          LEFT JOIN v14_bldg_guard_wo_elig AS bgw
            ON bgw.npi = ob.npi AND bgw.building_key = ob.building_key
           AND bgw.ch = cand.ch AND bgw.parent_key = cand.parent_key
         GROUP BY cand.npi, cand.ch, cand.parent_key
    ),
    v14_bldg_payer_loo AS MATERIALIZED (
        SELECT sp.npi, sp.building_key, sp.ch, sp.parent_key,
               CASE WHEN NOT sp.is_informative THEN vr.pre_suite_logit
                    WHEN COALESCE(bgw.pos_fams_wo, vr.pos_family_count) <= 1
                     AND NOT vr.eff_is_anchored AND NOT vr.is_campus_anchor
                    THEN LEAST(({z_wo_clamped}), {CAP_ASSIGN_ONLY_LOGIT:.6f}::double precision)
                    ELSE ({z_wo_clamped}) END AS v14_loo_logit
          FROM stage_payer_presence AS sp
          JOIN v14_bldg_raw AS vr ON vr.npi = sp.npi AND vr.building_key = sp.building_key
          LEFT JOIN v14_bldg_guard_wo_elig AS bgw
            ON bgw.npi = sp.npi AND bgw.building_key = sp.building_key
           AND bgw.ch = sp.ch AND bgw.parent_key = sp.parent_key
          LEFT JOIN v14_best_guard_wo_payer AS bwo
            ON bwo.npi = sp.npi AND bwo.ch = sp.ch AND bwo.parent_key = sp.parent_key
    ),"""


def v14_gls_loo_sql(consts: v8_sql.V8ScoreConstants) -> str:
    """Build V14 observability-conditional GLS scoring and counterfactual LOO CTEs."""
    return (
        _v14_gls_initial_ctes_sql(consts)
        + _v14_gls_raw_ctes_sql(consts)
        + _v14_loo_guard_sql(consts)
        + _v14_loo_final_sql(consts)
    )


def _precision_score_sql(logit_expr: str) -> str:
    raw_sc = f"FLOOR(100.0::double precision / (1.0::double precision + exp(-({logit_expr}))) + 0.5::double precision)"
    return (
        f"CASE WHEN sr.is_mail OR sr.is_prec_unknown THEN 0::smallint "
        f"WHEN sr.is_prec_city_zip THEN LEAST(10, ({raw_sc})::int)::smallint "
        f"ELSE ({raw_sc})::smallint END"
    )


def _v14_decision_joins_sql(consts: v8_sql.V8ScoreConstants, hospital_join_sql: str) -> str:
    return f"""
          FROM stage_rows AS sr
          LEFT JOIN bldg_raw AS br ON NOT sr.is_mail AND br.npi = sr.npi AND br.building_key = sr.building_key
          LEFT JOIN v14_bldg_raw AS vr ON NOT sr.is_mail AND vr.npi = sr.npi AND vr.building_key = sr.building_key
          LEFT JOIN bldg_base_logits_json AS blj
            ON NOT sr.is_mail AND blj.npi = sr.npi AND blj.building_key = sr.building_key
          LEFT JOIN suite_conflict_decisions AS scd
            ON NOT sr.is_mail AND scd.npi = sr.npi AND scd.building_key = sr.building_key AND scd.address_key = sr.street_address_key
          LEFT JOIN v14_suite_conflict_decisions AS v14_scd
            ON NOT sr.is_mail AND v14_scd.npi = sr.npi AND v14_scd.building_key = sr.building_key AND v14_scd.address_key = sr.street_address_key{hospital_join_sql}
          CROSS JOIN LATERAL (
              SELECT CASE WHEN sr.is_mail THEN ({-consts.logit_clamp:.1f})::double precision
                          WHEN COALESCE(scd.should_dampen, false)
                               THEN LEAST(COALESCE(br.pre_suite_logit, ({-consts.logit_clamp:.1f})::double precision), ({consts.below_default_logit:.4f})::double precision)
                          ELSE COALESCE(br.pre_suite_logit, ({-consts.logit_clamp:.1f})::double precision) END AS v13_row_logit,
                     CASE WHEN sr.is_mail OR vr.npi IS NULL THEN ({-consts.logit_clamp:.1f})::double precision
                          WHEN COALESCE(v14_scd.should_dampen, false)
                               THEN LEAST(vr.pre_suite_logit, ({consts.below_default_logit:.4f})::double precision)
                          ELSE vr.pre_suite_logit END AS v14_row_logit
          ) AS calc"""


def _office_v14_decisions_cte_sql(
    consts: v8_sql.V8ScoreConstants,
    *,
    hospital_exists_expr: str,
    hospital_cte_sql: str,
    hospital_join_sql: str,
) -> str:
    """Build ``office_v14_decisions`` merging independent V13 and V14 office scores one-way."""
    v13_sc_sql = _precision_score_sql("calc.v13_row_logit")
    v14_sc_sql = _precision_score_sql("calc.v14_row_logit")
    joins_sql = _v14_decision_joins_sql(consts, hospital_join_sql)
    return f"""{hospital_cte_sql}
    office_v14_decisions AS MATERIALIZED (
        SELECT sr.location_key, sr.npi, sr.building_key, sr.is_mail,
               br.pre_suite_logit AS v13_pre_suite, calc.v13_row_logit,
               CASE WHEN sr.is_mail THEN NULL::varchar(128) ELSE scd.suite_pivotal_parent END AS v13_pivotal,
               vr.pre_suite_logit AS v14_pre_suite, calc.v14_row_logit,
               COALESCE(vr.eff_is_anchored, false) AS v14_eff_anchored,
               COALESCE(vr.is_campus_anchor, false) AS v14_is_camp,
               COALESCE(vr.alpha_b, 0.0::double precision) AS alpha_b,
               vr.capt_parent_key,
               (NOT sr.is_mail AND vr.npi IS NOT NULL AND calc.v14_row_logit > calc.v13_row_logit) AS is_v14_adopted,
               CASE WHEN sr.is_mail THEN ({-consts.logit_clamp:.1f})::double precision
                    WHEN vr.npi IS NOT NULL AND calc.v14_row_logit > calc.v13_row_logit THEN calc.v14_row_logit
                    ELSE calc.v13_row_logit END AS v5_logit,
               CASE WHEN sr.is_mail THEN NULL::double precision
                    WHEN vr.npi IS NOT NULL AND calc.v14_row_logit > calc.v13_row_logit
                         THEN GREATEST(vr.pre_suite_logit, br.pre_suite_logit)
                    ELSE br.pre_suite_logit END AS final_pre_suite,
               CASE WHEN sr.is_mail THEN false
                    WHEN vr.npi IS NOT NULL AND calc.v14_row_logit > calc.v13_row_logit THEN COALESCE(vr.eff_is_anchored, false)
                    ELSE COALESCE(br.eff_is_anchored, false) END AS is_anchored,
               CASE WHEN sr.is_mail THEN false
                    WHEN vr.npi IS NOT NULL AND calc.v14_row_logit > calc.v13_row_logit
                         THEN (NOT COALESCE(vr.eff_is_anchored, false) AND (vr.has_nppes_primary OR vr.has_cms_doctors))
                    ELSE COALESCE(br.emit_unanchored_zero, false) END AS emit_unanchored_zero,
               CASE WHEN sr.is_mail THEN NULL::varchar(128)
                    WHEN vr.npi IS NOT NULL AND calc.v14_row_logit > calc.v13_row_logit THEN v14_scd.suite_pivotal_parent
                    ELSE scd.suite_pivotal_parent END AS suite_pivotal_parent,
               CASE WHEN NOT sr.is_mail AND vr.npi IS NOT NULL AND calc.v14_row_logit > calc.v13_row_logit
                     AND ({v14_sc_sql}) > ({v13_sc_sql})
                    THEN ({v13_sc_sql}) ELSE NULL::smallint END AS unmatched_score,
               COALESCE(blj.payer_positive_logits, '{{}}'::jsonb) AS v13_base_logits,
               CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(br.distinct_payer_count, 0) END AS distinct_payer_count,
               CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(br.distinct_fhir_payer_count, 0) END AS distinct_fhir_payer_count,
               CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(br.distinct_mrf_only_payer_count, 0) END AS distinct_mrf_only_payer_count,
               CASE WHEN sr.is_mail THEN 0::numeric(6,2) ELSE COALESCE(br.fhir_payer_credit, 0::numeric(6,2)) END AS fhir_payer_credit,
               CASE WHEN sr.is_mail THEN 0::numeric(6,2) ELSE COALESCE(br.mrf_only_payer_credit, 0::numeric(6,2)) END AS mrf_only_payer_credit,
               CASE WHEN sr.is_mail THEN false ELSE ({hospital_exists_expr}) END AS is_hospital_facility,
               CASE WHEN sr.is_mail THEN NULL::int ELSE br.min_payer_npi_location_count END AS min_payer_npi_location_count{joins_sql}
    ),"""


def _office_v14_debits_ctes_sql(consts: v8_sql.V8ScoreConstants) -> str:
    return f"""
    office_v14_merged_debits_raw AS (
        SELECT od.location_key, d.parent_key,
               od.final_pre_suite::real::double precision AS gl_f32, loo.target_loo,
               CASE WHEN GREATEST(0.0::double precision, od.final_pre_suite - loo.target_loo) <= 0.0::double precision
                    THEN 0.0::double precision
                    ELSE CEIL(GREATEST(0.0::double precision, (od.final_pre_suite::real::double precision - loo.target_loo) - 1e-11::double precision) * 1000000.0::double precision) / 1000000.0::double precision
               END AS d_ceil
          FROM office_v14_decisions AS od
          JOIN bldg_payer_complete_debits AS d ON d.npi = od.npi AND d.building_key = od.building_key
          LEFT JOIN v14_bldg_payer_loo AS v14l
            ON v14l.npi = d.npi AND v14l.building_key = d.building_key
           AND v14l.ch = d.ch AND v14l.parent_key = d.parent_key
          CROSS JOIN LATERAL (
              SELECT CASE WHEN od.v13_pivotal = d.parent_key
                          THEN LEAST(od.v13_row_logit, od.v13_pre_suite - d.raw_debit, ({consts.below_default_logit:.4f})::double precision)
                          ELSE LEAST(od.v13_row_logit, od.v13_pre_suite - d.raw_debit) END AS v13_loo_eff
          ) AS v13_l
          CROSS JOIN LATERAL (
              SELECT CASE WHEN od.capt_parent_key = d.parent_key
                            OR (od.alpha_b > 0.0::double precision AND (od.v14_eff_anchored OR od.v14_is_camp))
                          THEN LEAST(od.final_pre_suite, GREATEST(v13_l.v13_loo_eff, COALESCE(v14l.v14_loo_logit, od.v14_pre_suite)))
                          ELSE LEAST(od.final_pre_suite, v13_l.v13_loo_eff) END AS target_loo
          ) AS loo
         WHERE od.is_v14_adopted AND od.distinct_payer_count > 0
    ),
    office_v14_merged_debits_json AS MATERIALIZED (
        SELECT location_key,
               jsonb_object_agg(
                   parent_key,
                   CASE WHEN d_ceil <= 0.0::double precision THEN 0.0::double precision
                        WHEN FLOOR(100.0::double precision / (1.0::double precision + exp(-(gl_f32 - d_ceil))) + 0.5::double precision)::int
                           > FLOOR(100.0::double precision / (1.0::double precision + exp(-target_loo)) + 0.5::double precision)::int
                        THEN ROUND((d_ceil + 0.000001::double precision)::numeric, 6)::double precision
                        ELSE ROUND(d_ceil::numeric, 6)::double precision END
               ) AS merged_payer_logits
          FROM office_v14_merged_debits_raw
         GROUP BY location_key
    ),"""


def _v14_office_logits_sql() -> str:
    return """
    office_logits AS (
        SELECT od.location_key, od.building_key, od.is_mail,
               CASE WHEN od.is_mail THEN '{}'::jsonb
                    WHEN od.distinct_payer_count = 0 THEN (
                        CASE WHEN NOT od.emit_unanchored_zero AND od.unmatched_score IS NULL THEN '{}'::jsonb
                             ELSE (CASE WHEN od.emit_unanchored_zero THEN jsonb_build_object('_anchored', 0) ELSE '{}'::jsonb END)
                                  || (CASE WHEN od.unmatched_score IS NOT NULL THEN jsonb_build_object('_unmatched_score', od.unmatched_score::int) ELSE '{}'::jsonb END)
                        END
                    )
                    ELSE COALESCE(mdj.merged_payer_logits, od.v13_base_logits)
                         || jsonb_build_object('_complete_debit', 1)
                         || CASE WHEN od.is_anchored THEN jsonb_build_object('_anchored', 1)
                                 WHEN od.emit_unanchored_zero THEN jsonb_build_object('_anchored', 0)
                                 ELSE '{}'::jsonb END
                         || CASE WHEN od.final_pre_suite IS NOT NULL AND od.v5_logit < od.final_pre_suite
                                 THEN jsonb_build_object(
                                     '_raw_logit',
                                     ROUND((FLOOR((od.final_pre_suite::real::double precision + 1e-11::double precision) * 1000000.0::double precision) / 1000000.0::double precision)::numeric, 6)::double precision
                                 ) ELSE '{}'::jsonb END
                         || CASE WHEN od.suite_pivotal_parent IS NOT NULL
                                 THEN jsonb_build_object('_suite_pivotal_parent', od.suite_pivotal_parent)
                                 ELSE '{}'::jsonb END
                         || CASE WHEN od.unmatched_score IS NOT NULL
                                 THEN jsonb_build_object('_unmatched_score', od.unmatched_score::int)
                                 ELSE '{}'::jsonb END
               END AS payer_positive_logits,
               od.distinct_payer_count, od.distinct_fhir_payer_count, od.distinct_mrf_only_payer_count,
               od.fhir_payer_credit, od.mrf_only_payer_credit, od.is_hospital_facility,
               od.min_payer_npi_location_count, od.v5_logit
          FROM office_v14_decisions AS od
          LEFT JOIN office_v14_merged_debits_json AS mdj ON mdj.location_key = od.location_key
    ),
    scored AS (
        SELECT ol.*, FLOOR(100.0 / (1.0 + exp(-ol.v5_logit)) + 0.5)::smallint AS v5_score
          FROM office_logits AS ol
    )"""


def office_v14_merged_ctes_sql(
    consts: v8_sql.V8ScoreConstants,
    *,
    hospital_exists_expr: str = "false",
    hospital_cte_sql: str = "",
    hospital_join_sql: str = "",
) -> str:
    """Build one-way post-cap V14 office merge, parent-scoped debits, and final ``scored`` CTE."""
    return (
        _office_v14_decisions_cte_sql(
            consts,
            hospital_exists_expr=hospital_exists_expr,
            hospital_cte_sql=hospital_cte_sql,
            hospital_join_sql=hospital_join_sql,
        )
        + _office_v14_debits_ctes_sql(consts)
        + _v14_office_logits_sql()
    )
