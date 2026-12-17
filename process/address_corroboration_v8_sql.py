# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL set-based CTE builders for V8 cross-payer address corroboration."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from process import address_corroboration_v9 as v9
from process.address_corroboration_building_key import (
    alias_compat_sig_sql,
    building_key_and_compat_sql,
)

V8_PECOS_SOURCE_BIT = 16
V8_W_PECOS_FFS = 0.90
V8_W_PECOS_FFS_CO_BONUS = 0.20
V8_PECOS_FANOUT_EXP = 0.25
V8_EXTREME_FANOUT_FREE_LOCS = 10
V8_SECONDARY_EXACT_ESCAPE_MIN_PAYERS = v9.SECONDARY_EXACT_ESCAPE_MIN_PAYERS
V8_EXACT_OFFICE_ESCAPE_MIN_PAYERS = 3
V8_EXACT_OFFICE_ESCAPE_SCORE_THRESHOLD = 95
V8_ANCHOR_CORROBORATION_MIN_PAYERS = 2
V8_REGIONAL_SILENCE_MIN_NPIS = 100
V8_OFFICE_MARGIN_TOLERANCE = 1e-12


@dataclass(frozen=True)
class V8ScoreConstants:
    """Numeric constants shared between Python and SQL V9 shard builders."""

    bias: float
    best_margin: float
    below_default_logit: float
    strict_threshold: int
    logit_clamp: float
    w_doc: float
    w_doc_abs: float
    doc_exp: float
    w_pri: float
    w_pri_abs: float
    w_rec: float
    zero_ev: float
    default_f_pos: float
    default_f_neg: float
    default_m_pos: float
    default_m_neg: float
    nppes_bit: int
    cms_bit: int
    recent_months: int
    scoring_version: int = 9
    recent_cutoff_iso: str | None = None


def _default_source_stats_sql(consts: V8ScoreConstants) -> dict[str, str]:
    return {
        "f_join": "",
        "m_join": "",
        "f_pos": f"{consts.default_f_pos:.8f}::double precision",
        "f_neg": f"{consts.default_f_neg:.8f}::double precision",
        "m_pos": f"{consts.default_m_pos:.8f}::double precision",
        "m_neg": f"{consts.default_m_neg:.8f}::double precision",
        "f_rho_join": "",
        "m_rho_join": "",
        "f_rho_mult": "1.0::double precision",
        "m_rho_mult": "1.0::double precision",
        "f_cov": "NULL::varchar(2)[]",
        "m_cov": "NULL::varchar(2)[]",
        "f_npis": "0::bigint",
        "m_npis": "0::bigint",
    }


def source_stats_v8_sql(
    db_schema: str,
    consts: V8ScoreConstants,
    *,
    has_source_stats_table: bool,
    has_v8_columns: bool,
    has_version_column: bool = False,
) -> dict[str, str]:
    """Return SQL fragments joining fitted source stats and optional V8/V9 metadata."""
    if not has_source_stats_table:
        return _default_source_stats_sql(consts)
    version_f = f" AND fs.scoring_version = {int(consts.scoring_version)}" if has_version_column else ""
    version_m = f" AND ms.scoring_version = {int(consts.scoring_version)}" if has_version_column else ""
    rho_f = "LEFT JOIN fhir_rho_counts AS frc ON frc.npi = fw.npi AND frc.building_key = fw.building_key AND frc.parent_key = fw.parent_key"
    rho_m = "LEFT JOIN mrf_rho_counts AS mrc ON mrc.npi = mw.npi AND mrc.building_key = mw.building_key AND mrc.parent_key = mw.parent_key"
    return {
        "f_join": f"LEFT JOIN {db_schema}.address_corroboration_source_stats AS fs ON fs.channel = 'f' AND fs.parent_key = fw.parent_key{version_f}",
        "m_join": f"LEFT JOIN {db_schema}.address_corroboration_source_stats AS ms ON ms.channel = 'm' AND ms.parent_key = mw.parent_key{version_m}",
        "f_pos": f"COALESCE(fs.llr_pos::double precision, {consts.default_f_pos:.8f}::double precision)",
        "f_neg": f"COALESCE(fs.llr_neg::double precision, {consts.default_f_neg:.8f}::double precision)",
        "m_pos": f"COALESCE(ms.llr_pos::double precision, {consts.default_m_pos:.8f}::double precision)",
        "m_neg": f"COALESCE(ms.llr_neg::double precision, {consts.default_m_neg:.8f}::double precision)",
        "f_rho_join": rho_f if has_v8_columns else "",
        "m_rho_join": rho_m if has_v8_columns else "",
        "f_rho_mult": "(1.0::double precision / sqrt(1.0::double precision + COALESCE(frc.co_peers, 0.0::double precision)))"
        if has_v8_columns
        else "1.0::double precision",
        "m_rho_mult": "(1.0::double precision / sqrt(1.0::double precision + COALESCE(mrc.co_peers, 0.0::double precision)))"
        if has_v8_columns
        else "1.0::double precision",
        "f_cov": "fs.covered_states" if has_v8_columns else "NULL::varchar(2)[]",
        "m_cov": "ms.covered_states" if has_v8_columns else "NULL::varchar(2)[]",
        "f_npis": "COALESCE(fs.n_npis, 0)::bigint" if has_v8_columns else "0::bigint",
        "m_npis": "COALESCE(ms.n_npis, 0)::bigint" if has_v8_columns else "0::bigint",
    }


def _fanout_mult_sql(n_locs_expr: str) -> str:
    free = V8_EXTREME_FANOUT_FREE_LOCS
    return (
        f"CASE WHEN COALESCE(na_org.is_org, false) OR {n_locs_expr} <= {free} "
        f"THEN 1.0::double precision ELSE sqrt({free}.0::double precision / {n_locs_expr}::double precision) END"
    )


def _stage_rows_joins_and_exprs(
    db_schema: str,
    *,
    has_second_line_column: bool,
) -> tuple[str, str, str, str, str, str]:
    second_line_expr = "t.second_line" if has_second_line_column else "NULL::text"
    bldg_joins: list[str] = []
    stage_bldg_expr, stage_compat_expr = building_key_and_compat_sql(
        "t.first_line",
        "COALESCE(NULLIF(t.zip5, ''), t.postal_code)",
        "COALESCE(t.premise_key, t.address_key)",
        second_line_expr="t.second_line" if has_second_line_column else None,
        lateral_joins=bldg_joins,
        alias_prefix="stgbk",
    )
    canon_lateral, unit_norm_expr, is_mailbox_expr = v9.stage_canon_lateral_sql(
        db_schema,
        "t.first_line",
        second_line_expr,
    )
    return (
        "\n          ".join(bldg_joins),
        stage_bldg_expr,
        stage_compat_expr,
        canon_lateral,
        unit_norm_expr,
        is_mailbox_expr,
    )


def stage_rows_cte_sql(
    db_schema: str,
    stage_table: str,
    shard_predicate: str,
    alias_clause: tuple[str, str],
    *,
    has_entity_subtype_column: bool,
    has_second_line_column: bool = False,
) -> str:
    """Build the V9 ``stage_rows_raw`` CTE with V4 building keys, compat_sig, and unit_norm."""
    entity_npi = "COALESCE(t.npi, t.inferred_npi)"
    alias_join, alias_key = alias_clause
    bldg_joins_sql, stage_bldg_expr, stage_compat_expr, canon_lateral, unit_norm_expr, is_mailbox_expr = (
        _stage_rows_joins_and_exprs(
            db_schema,
            has_second_line_column=has_second_line_column,
        )
    )
    is_mail_expr = f"(COALESCE(LOWER(t.type), '') = 'mail' OR ({is_mailbox_expr}))"
    compat_after_alias = alias_compat_sig_sql("computed.compat_sig", "computed.building_key", alias_key)
    state_expr = "NULLIF(UPPER(LEFT(BTRIM(COALESCE(NULLIF(t.state_code, ''), t.state_name, '')), 2)), '')"
    org_expr = (
        "(LOWER(BTRIM(COALESCE(t.entity_subtype, ''))) IN ('organization', 'provider_directory_organization'))"
        if has_entity_subtype_column
        else "false"
    )
    return f"""
    WITH stage_rows_raw AS MATERIALIZED (
        SELECT
            t.location_key,
            {entity_npi}::bigint AS npi,
            CASE WHEN NOT ({is_mail_expr}) AND LOWER(t.address_precision) = 'street' THEN t.address_key END AS street_address_key,
            CASE WHEN {is_mail_expr} THEN computed.building_key ELSE {alias_key} END AS base_building_key,
            CASE WHEN {is_mail_expr} THEN ''::varchar(128) ELSE {compat_after_alias} END AS compat_sig,
            CASE WHEN {is_mail_expr} THEN '' ELSE ({unit_norm_expr}) END AS unit_norm,
            ({is_mail_expr}) AS is_mail,
            (LOWER(COALESCE(t.address_precision, '')) NOT IN ('unknown', 'city_zip')) AS is_street_precision,
            {org_expr} AS is_org, t.type, t.address_source_mask, t.date_added,
            {state_expr}::varchar(2) AS norm_state, t.lat::double precision AS lat, t.long::double precision AS lon
          FROM {db_schema}.{stage_table} AS t
          {bldg_joins_sql}
          CROSS JOIN LATERAL (SELECT {stage_bldg_expr} AS building_key, {stage_compat_expr} AS compat_sig) AS computed
          {canon_lateral}
          {alias_join}
         WHERE t.entity_type = 'npi' AND {entity_npi} IS NOT NULL
           AND (computed.building_key IS NOT NULL OR LOWER(COALESCE(t.type, '')) = 'mail' OR ({is_mailbox_expr}))
           AND {shard_predicate}
    ),"""


def corrob_canonical_raw_cte_sql(
    db_schema: str,
    corrob_table: str,
    shard_int: int,
    *,
    has_v8_stats_columns: bool,
    has_corrob_address_key: bool,
    has_corrob_compat_sig: bool = True,
    has_version_column: bool = False,
    scoring_version: int = 9,
) -> str:
    """Build clone-remapped ``corrob_canonical_raw`` prior to site-compatibility resolution."""
    addr_key_expr = "c.address_key" if has_corrob_address_key else "NULL::uuid"
    compat_expr = "COALESCE(c.compat_sig, '')::varchar(128)" if has_corrob_compat_sig else "''::varchar(128)"
    version_pred = f" AND ss.scoring_version = {int(scoring_version)}" if has_version_column else ""
    clone_join = (
        f"LEFT JOIN {db_schema}.address_corroboration_source_stats AS ss "
        f"ON ss.channel = c.channel AND ss.parent_key = c.parent_key{version_pred}"
        if has_v8_stats_columns
        else ""
    )
    parent_expr = "COALESCE(ss.canonical_parent_key, c.parent_key)" if has_v8_stats_columns else "c.parent_key"
    return f"""
    corrob_canonical_raw AS (
        SELECT c.npi, c.building_key AS base_building_key, {compat_expr} AS compat_sig,
               c.channel, {parent_expr} AS parent_key, {addr_key_expr} AS address_key
          FROM {db_schema}.{corrob_table} AS c
          {clone_join}
         WHERE c.shard = {shard_int}
    ),"""


def _building_observations_cte_sql(consts: V8ScoreConstants, cutoff_expr: str) -> str:
    return f"""
    building_observations AS (
        SELECT
            sr.npi,
            sr.building_key,
            MAX(sr.norm_state COLLATE "C") FILTER (
                WHERE sr.norm_state COLLATE "C" ~ '^[A-Z][A-Z]$'
            )::varchar(2) AS bldg_state,
            MIN(ARRAY[sr.lat::real, sr.lon::real]) FILTER (
                WHERE sr.lat BETWEEN -90 AND 90 AND sr.lon BETWEEN -180 AND 180
            ) AS geo,
            bool_or(
                LOWER(COALESCE(sr.type, '')) = 'primary'
                AND (COALESCE(sr.address_source_mask, 0) & {consts.nppes_bit}) <> 0
            ) AS has_nppes_primary,
            bool_or(
                LOWER(COALESCE(sr.type, '')) = 'primary'
                AND (COALESCE(sr.address_source_mask, 0) & {consts.nppes_bit}) <> 0
                AND sr.date_added IS NOT NULL
                AND sr.date_added >= {cutoff_expr}
            ) AS has_recent_nppes_primary,
            bool_or((COALESCE(sr.address_source_mask, 0) & {consts.cms_bit}) <> 0) AS has_cms_doctors,
            bool_or((COALESCE(sr.address_source_mask, 0) & {V8_PECOS_SOURCE_BIT}) <> 0) AS has_pecos_ffs,
            bool_or(sr.is_street_precision) AS has_street_row,
            bool_or(sr.is_org) AS is_org
          FROM stage_rows AS sr
         WHERE NOT sr.is_mail
         GROUP BY sr.npi, sr.building_key
    ),"""


def office_observations_ctes_sql(consts: V8ScoreConstants) -> str:
    """Build site-scoped ``office_anchors``, ``secondary_offices``, and ``stage_buildings_raw``."""
    anchor_bits = consts.cms_bit | V8_PECOS_SOURCE_BIT
    cutoff_expr = (
        f"DATE '{consts.recent_cutoff_iso}'"
        if consts.recent_cutoff_iso
        else f"(CURRENT_DATE - INTERVAL '{consts.recent_months} months')::date"
    )
    building_obs_cte = _building_observations_cte_sql(consts, cutoff_expr)
    return f"""
    office_anchors AS (
        SELECT DISTINCT npi, building_key, street_address_key
          FROM stage_rows
         WHERE NOT is_mail AND street_address_key IS NOT NULL
           AND ((address_source_mask & {anchor_bits}) <> 0
                OR ((address_source_mask & {consts.nppes_bit}) <> 0 AND LOWER(type) = 'primary'))
    ),
    secondary_offices AS (
        SELECT DISTINCT npi, building_key, street_address_key
          FROM stage_rows
         WHERE NOT is_mail AND street_address_key IS NOT NULL
           AND (address_source_mask & {consts.nppes_bit}) <> 0
           AND LOWER(type) = 'secondary'
    ),{building_obs_cte}
    stage_buildings_raw AS (
        SELECT npi, building_key, bldg_state,
               geo[1]::double precision AS lat, geo[2]::double precision AS lon,
               has_nppes_primary, has_recent_nppes_primary, has_cms_doctors,
               has_pecos_ffs, has_street_row, is_org
          FROM building_observations
    ),
    npi_org_flags AS (
        SELECT npi, bool_or(is_org) AS is_org
          FROM stage_buildings_raw
         GROUP BY npi
    ),"""


def _npi_anchor_mode_ctes_sql() -> str:
    min_payers = V8_ANCHOR_CORROBORATION_MIN_PAYERS
    return f"""
    bldg_payer_counts AS (
        SELECT
            sb.npi,
            sb.building_key,
            (COALESCE(fa.positive_fhir_payer_count, 0) + COALESCE(ma.positive_mrf_only_payer_count, 0))::int AS positive_payer_count
          FROM stage_buildings_raw AS sb
          LEFT JOIN fhir_agg AS fa ON fa.npi = sb.npi AND fa.building_key = sb.building_key
          LEFT JOIN mrf_only_agg AS ma ON ma.npi = sb.npi AND ma.building_key = sb.building_key
    ),
    npi_anchors AS (
        SELECT
            sb.npi,
            COUNT(*) FILTER (WHERE sb.has_cms_doctors)::int AS n_doc_bldgs,
            COUNT(*) FILTER (WHERE sb.has_pecos_ffs)::int AS n_pecos_bldgs,
            bool_or(sb.has_nppes_primary) AS has_pri_any,
            bool_or(sb.has_nppes_primary AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL) AS has_pri_geo,
            bool_or(sb.has_recent_nppes_primary AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL) AS has_recent_pri_geo,
            COALESCE(MAX(bpc.positive_payer_count) FILTER (WHERE sb.has_nppes_primary AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL), 0)::int AS best_pri_payers,
            bool_or(sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL) AS has_doc_geo,
            bool_or(sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_payer_count >= {min_payers}) AS has_corr_doc_geo,
            bool_or(sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_payer_count >= {min_payers}) AS has_corr_pecos_geo,
            bool_or(sb.is_org) AS is_org
          FROM stage_buildings_raw AS sb
          JOIN bldg_payer_counts AS bpc ON bpc.npi = sb.npi AND bpc.building_key = sb.building_key
         GROUP BY sb.npi
    ),
    npi_anchor_mode AS (
        SELECT
            na.*,
            (na.has_pri_geo AND NOT na.has_recent_pri_geo AND na.best_pri_payers = 0
             AND (na.has_corr_doc_geo OR na.has_corr_pecos_geo)) AS drop_stale_pri
          FROM npi_anchors AS na
    ),"""


def anchor_distance_ctes_sql(haversine_sql: str) -> str:
    """Build payer-aware ``npi_anchors``, ``anchor_geos``, ``building_distances``, and ``stage_buildings``."""
    min_payers = V8_ANCHOR_CORROBORATION_MIN_PAYERS
    return (
        _npi_anchor_mode_ctes_sql()
        + f"""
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
                OR (NOT am.has_pri_geo AND am.has_doc_geo AND s.has_cms_doctors)
                OR (NOT am.has_pri_geo AND NOT am.has_doc_geo AND s.has_pecos_ffs)
           )
    ),
    building_distances AS (
        SELECT sb.npi, sb.building_key, MIN({haversine_sql}) AS min_dist_mi
          FROM stage_buildings_raw AS sb
          JOIN anchor_geos AS ag ON ag.npi = sb.npi
         WHERE sb.lat IS NOT NULL AND sb.lon IS NOT NULL
         GROUP BY sb.npi, sb.building_key
    ),
    stage_buildings AS (
        SELECT
            sb.*,
            CASE WHEN COALESCE(am.drop_stale_pri, false) AND COALESCE(am.has_corr_doc_geo, false)
                      THEN (sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_payer_count >= {min_payers})
                 WHEN COALESCE(am.drop_stale_pri, false) AND COALESCE(am.has_corr_pecos_geo, false)
                      THEN (sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL AND bpc.positive_payer_count >= {min_payers})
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
            ARRAY_AGG(DISTINCT sb.bldg_state) FILTER (WHERE sb.bldg_state IS NOT NULL) AS primary_states
          FROM stage_buildings AS sb
          LEFT JOIN npi_anchor_mode AS am ON am.npi = sb.npi
         WHERE CASE WHEN COALESCE(am.drop_stale_pri, false) THEN sb.is_anchor ELSE sb.has_nppes_primary END
         GROUP BY sb.npi
    ),"""
    )


def _channel_rho_cte_sql(
    db_schema: str,
    channel: str,
    cte_name: str,
    pairs_cte: str,
    *,
    has_version_column: bool = False,
    scoring_version: int = 9,
) -> str:
    version_pred = f" AND ss.scoring_version = {int(scoring_version)}" if has_version_column else ""
    return f"""
    {cte_name} AS (
        SELECT p.npi, p.building_key, p.parent_key, COUNT(*)::double precision AS co_peers
          FROM {pairs_cte} AS p
          JOIN {db_schema}.address_corroboration_source_stats AS ss
            ON ss.channel = '{channel}' AND ss.parent_key = p.parent_key AND ss.high_rho_peers IS NOT NULL{version_pred}
          JOIN {pairs_cte} AS peer
            ON peer.npi = p.npi AND peer.building_key = p.building_key
           AND peer.parent_key <> p.parent_key
           AND jsonb_exists(ss.high_rho_peers, peer.parent_key)
         GROUP BY p.npi, p.building_key, p.parent_key
    ),"""


def fhir_weighting_ctes_sql(
    db_schema: str,
    stats_by_key: Mapping[str, str],
    credit_expr: str,
    *,
    has_v8_stats_columns: bool,
    has_version_column: bool = False,
    scoring_version: int = 9,
) -> str:
    """Build FHIR pairing, high-rho discount, and per-site aggregation CTEs."""
    f_fanout = _fanout_mult_sql("fw.n_locs")
    fhir_rho_cte = (
        _channel_rho_cte_sql(
            db_schema,
            "f",
            "fhir_rho_counts",
            "fhir_pairs",
            has_version_column=has_version_column,
            scoring_version=scoring_version,
        )
        if has_v8_stats_columns
        else ""
    )
    return f"""
    fhir_pairs AS (
        SELECT DISTINCT npi, building_key, parent_key FROM corrob_canonical WHERE channel = 'f'
    ),
    npi_fhir_parents AS (
        SELECT DISTINCT npi, parent_key FROM fhir_pairs
    ),{fhir_rho_cte}
    fhir_weighted AS (
        SELECT fw.npi, fw.building_key, fw.parent_key, fw.n_locs,
               (({stats_by_key["f_pos"]}) * ({f_fanout}) * ({stats_by_key["f_rho_mult"]})) AS pos_logit,
               ({stats_by_key["f_neg"]}) AS neg_logit, ({stats_by_key["f_cov"]}) AS covered_states,
               ({stats_by_key["f_npis"]}) AS source_n_npis, {credit_expr} AS unit_credit
          FROM (SELECT npi, building_key, parent_key, COUNT(*) OVER (PARTITION BY npi, parent_key) AS n_locs
                  FROM fhir_pairs) AS fw
          LEFT JOIN npi_org_flags AS na_org ON na_org.npi = fw.npi
          {stats_by_key["f_join"]}
          {stats_by_key["f_rho_join"]}
    ),
    fhir_agg AS (
        SELECT npi, building_key, COUNT(*)::int AS distinct_fhir_payer_count,
               COUNT(*) FILTER (WHERE pos_logit > 0.0)::int AS positive_fhir_payer_count,
               LEAST(9999.99, ROUND(SUM(unit_credit)::numeric, 2))::numeric(6, 2) AS fhir_payer_credit,
               jsonb_object_agg(parent_key, pos_logit) AS payer_positive_logits,
               SUM(pos_logit) AS f_pos_sum, MAX(pos_logit) AS f_max_pos,
               SUM(neg_logit) AS f_neg_sum, MIN(n_locs)::int AS min_fhir_n_locs
          FROM fhir_weighted GROUP BY npi, building_key
    ),"""


def _regional_skip_ctes_sql(*, has_v8_stats_columns: bool) -> str:
    if not has_v8_stats_columns:
        return """
    bldg_regional_skip AS (
        SELECT NULL::bigint AS npi, NULL::varchar(128) AS building_key, 0.0::double precision AS skipped_neg_logit
         WHERE false
    ),"""
    return f"""
    npi_regional_sources AS (
        SELECT DISTINCT npi, ch, parent_key, neg_logit, covered_states
          FROM (
              SELECT npi, 'f'::char(1) AS ch, parent_key, neg_logit, covered_states, source_n_npis FROM fhir_weighted
              UNION ALL
              SELECT npi, 'm'::char(1) AS ch, parent_key, neg_logit, covered_states, source_n_npis FROM mrf_weighted
          ) AS u
         WHERE u.source_n_npis >= {V8_REGIONAL_SILENCE_MIN_NPIS}
           AND u.covered_states IS NOT NULL
           AND cardinality(u.covered_states) >= 1
    ),
    npi_payer_states AS (
        SELECT DISTINCT p.npi, p.ch, p.parent_key, sb.bldg_state
          FROM (
              SELECT npi, 'f'::char(1) AS ch, parent_key, building_key FROM fhir_pairs
              UNION ALL
              SELECT npi, 'm'::char(1) AS ch, parent_key, building_key FROM mrf_pairs
          ) AS p
          JOIN stage_buildings_raw AS sb ON sb.npi = p.npi AND sb.building_key = p.building_key
         WHERE sb.bldg_state IS NOT NULL
    ),
    bldg_regional_skip AS (
        SELECT sb.npi, sb.building_key, SUM(rs.neg_logit) AS skipped_neg_logit
          FROM stage_buildings_raw AS sb
          JOIN npi_regional_sources AS rs ON rs.npi = sb.npi
          LEFT JOIN npi_payer_states AS ps
            ON ps.npi = sb.npi AND ps.ch = rs.ch
           AND ps.parent_key = rs.parent_key AND ps.bldg_state = sb.bldg_state
         WHERE sb.bldg_state IS NOT NULL
           AND NOT (sb.bldg_state = ANY(rs.covered_states))
           AND ps.npi IS NULL
         GROUP BY sb.npi, sb.building_key
    ),"""


def _exact_office_and_absence_ctes_sql(regional_sql: str) -> str:
    return f"""
    exact_office_payers AS (
        SELECT c.npi, c.building_key, c.address_key, COUNT(DISTINCT c.parent_key)::int AS exact_payer_count
          FROM corrob_canonical AS c
          LEFT JOIN npi_fhir_parents AS nfp
            ON c.channel = 'm' AND nfp.npi = c.npi AND nfp.parent_key = c.parent_key
         WHERE c.address_key IS NOT NULL AND nfp.npi IS NULL
         GROUP BY c.npi, c.building_key, c.address_key
    ),
    npi_absence AS (
        SELECT npi, SUM(neg_logit) AS total_absence_logit
          FROM (
              SELECT DISTINCT npi, 'f'::char(1) AS ch, parent_key, neg_logit FROM fhir_weighted
              UNION ALL
              SELECT DISTINCT npi, 'm'::char(1) AS ch, parent_key, neg_logit FROM mrf_weighted
          ) AS u GROUP BY npi
    ),{regional_sql}"""


def mrf_and_absence_ctes_sql(
    db_schema: str,
    stats_by_key: Mapping[str, str],
    credit_expr: str,
    *,
    has_v8_stats_columns: bool,
    has_version_column: bool = False,
    scoring_version: int = 9,
) -> str:
    """Build MRF weighting, site-scoped exact-office payer counts, and regional silence CTEs."""
    m_fanout = _fanout_mult_sql("mw.n_locs")
    mrf_rho_cte = (
        _channel_rho_cte_sql(
            db_schema,
            "m",
            "mrf_rho_counts",
            "mrf_pairs",
            has_version_column=has_version_column,
            scoring_version=scoring_version,
        )
        if has_v8_stats_columns
        else ""
    )
    tail_ctes = _exact_office_and_absence_ctes_sql(_regional_skip_ctes_sql(has_v8_stats_columns=has_v8_stats_columns))
    return f"""
    mrf_pairs AS (
        SELECT DISTINCT c.npi, c.building_key, c.parent_key
          FROM corrob_canonical AS c
          LEFT JOIN npi_fhir_parents AS nfp ON nfp.npi = c.npi AND nfp.parent_key = c.parent_key
         WHERE c.channel = 'm' AND nfp.npi IS NULL
    ),{mrf_rho_cte}
    mrf_weighted AS (
        SELECT mw.npi, mw.building_key, mw.parent_key, mw.n_locs,
               (({stats_by_key["m_pos"]}) * ({m_fanout}) * ({stats_by_key["m_rho_mult"]})) AS pos_logit,
               ({stats_by_key["m_neg"]}) AS neg_logit, ({stats_by_key["m_cov"]}) AS covered_states,
               ({stats_by_key["m_npis"]}) AS source_n_npis, {credit_expr} AS unit_credit
          FROM (SELECT npi, building_key, parent_key, COUNT(*) OVER (PARTITION BY npi, parent_key) AS n_locs
                  FROM mrf_pairs) AS mw
          LEFT JOIN npi_org_flags AS na_org ON na_org.npi = mw.npi
          {stats_by_key["m_join"]}
          {stats_by_key["m_rho_join"]}
    ),
    mrf_only_agg AS (
        SELECT npi, building_key, COUNT(*)::int AS distinct_mrf_only_payer_count,
               COUNT(*) FILTER (WHERE pos_logit > 0.0)::int AS positive_mrf_only_payer_count,
               LEAST(9999.99, ROUND(SUM(unit_credit)::numeric, 2))::numeric(6, 2) AS mrf_only_payer_credit,
               jsonb_object_agg(parent_key, pos_logit) AS payer_positive_logits,
               SUM(pos_logit) AS m_pos_sum, MAX(pos_logit) AS m_max_pos,
               SUM(neg_logit) AS m_neg_sum, MIN(n_locs)::int AS min_mrf_n_locs
          FROM mrf_weighted GROUP BY npi, building_key
    ),{tail_ctes}"""


def clamped_v8_logit_sql(geo_logit_sql: str, consts: V8ScoreConstants) -> str:
    """Return the V8 clamped building raw-logit SQL expression."""
    raw = (
        f"({consts.bias:.4f}::double precision "
        "+ COALESCE(na.total_absence_logit, 0.0::double precision) "
        "- COALESCE(brs.skipped_neg_logit, 0.0::double precision) "
        "+ COALESCE(fa.f_pos_sum, 0.0::double precision) - COALESCE(fa.f_neg_sum, 0.0::double precision) "
        "+ COALESCE(ma.m_pos_sum, 0.0::double precision) - COALESCE(ma.m_neg_sum, 0.0::double precision) "
        f"+ CASE WHEN sb.has_cms_doctors THEN {consts.w_doc:.4f}::double precision / power(GREATEST(1, nanc.n_doc_bldgs)::double precision, {consts.doc_exp:.2f}) "
        f"+ CASE WHEN sb.has_pecos_ffs THEN {V8_W_PECOS_FFS_CO_BONUS:.4f}::double precision ELSE 0.0::double precision END "
        f"WHEN sb.has_pecos_ffs THEN {V8_W_PECOS_FFS:.4f}::double precision / power(GREATEST(1, nanc.n_pecos_bldgs)::double precision, {V8_PECOS_FANOUT_EXP:.2f}) "
        f"WHEN COALESCE(nanc.n_doc_bldgs, 0) > 0 THEN ({consts.w_doc_abs:.4f})::double precision ELSE 0.0::double precision END "
        f"+ CASE WHEN sb.has_nppes_primary THEN {consts.w_pri:.4f}::double precision + CASE WHEN sb.has_recent_nppes_primary THEN {consts.w_rec:.4f}::double precision ELSE 0.0::double precision END "
        f"WHEN COALESCE(nanc.has_pri_any, false) THEN ({consts.w_pri_abs:.4f})::double precision ELSE 0.0::double precision END "
        f"+ CASE WHEN COALESCE(nanc.is_org, false) THEN 0.0::double precision ELSE ({geo_logit_sql}) END "
        f"+ CASE WHEN COALESCE(fa.distinct_fhir_payer_count, 0) = 0 AND COALESCE(ma.distinct_mrf_only_payer_count, 0) = 0 "
        f"AND NOT sb.has_cms_doctors AND NOT sb.has_pecos_ffs AND NOT sb.has_nppes_primary "
        f"THEN ({consts.zero_ev:.4f})::double precision ELSE 0.0::double precision END)"
    )
    return (
        f"LEAST({consts.logit_clamp:.1f}::double precision, "
        f"GREATEST(({-consts.logit_clamp:.1f})::double precision, {raw}))"
    )


def bldg_scored_ctes_sql(
    clamped_logit: str,
    consts: V8ScoreConstants,
) -> str:
    """Build ``bldg_raw`` and ``bldg_scored`` CTEs with Type 2 org exemption."""
    return f"""
    bldg_raw AS (
        SELECT
            sb.npi,
            sb.building_key,
            sb.has_street_row,
            COALESCE(nanc.is_org, false) AS is_org,
            (sb.has_cms_doctors OR sb.has_nppes_primary OR sb.has_pecos_ffs) AS is_anchored,
            COALESCE(fa.distinct_fhir_payer_count, 0)::int AS distinct_fhir_payer_count,
            COALESCE(ma.distinct_mrf_only_payer_count, 0)::int AS distinct_mrf_only_payer_count,
            (COALESCE(fa.distinct_fhir_payer_count, 0) + COALESCE(ma.distinct_mrf_only_payer_count, 0))::int AS distinct_payer_count,
            COALESCE(fa.fhir_payer_credit, 0::numeric)::numeric(6, 2) AS fhir_payer_credit,
            COALESCE(ma.mrf_only_payer_credit, 0::numeric)::numeric(6, 2) AS mrf_only_payer_credit,
            COALESCE(fa.payer_positive_logits, '{{}}'::jsonb) || COALESCE(ma.payer_positive_logits, '{{}}'::jsonb) AS payer_positive_logits,
            LEAST(fa.min_fhir_n_locs, ma.min_mrf_n_locs)::int AS min_payer_npi_location_count,
            GREATEST(fa.f_max_pos, ma.m_max_pos, 0.0) AS strongest_vote,
            ({clamped_logit}) AS raw_logit
          FROM stage_buildings AS sb
          LEFT JOIN npi_anchors AS nanc ON nanc.npi = sb.npi
          LEFT JOIN npi_primary_states AS nps ON nps.npi = sb.npi
          LEFT JOIN npi_absence AS na ON na.npi = sb.npi
          LEFT JOIN bldg_regional_skip AS brs ON brs.npi = sb.npi AND brs.building_key = sb.building_key
          LEFT JOIN fhir_agg AS fa ON fa.npi = sb.npi AND fa.building_key = sb.building_key
          LEFT JOIN mrf_only_agg AS ma ON ma.npi = sb.npi AND ma.building_key = sb.building_key
    ),
    bldg_scored AS (
        SELECT
            br.*,
            CASE WHEN br.is_org THEN br.raw_logit
                 WHEN br.raw_logit < MAX(br.raw_logit) FILTER (WHERE br.has_street_row) OVER (PARTITION BY br.npi)
                                     - {consts.best_margin:.4f} - {V8_OFFICE_MARGIN_TOLERANCE}::double precision
                 THEN LEAST(br.raw_logit, ({consts.below_default_logit:.4f})::double precision)
                 ELSE br.raw_logit END AS v5_logit
          FROM bldg_raw AS br
    ),"""


def _office_logits_json_ctes_sql() -> str:
    return """
    office_logits AS (
        SELECT olr.location_key, olr.building_key, olr.is_mail,
               CASE WHEN olr.is_mail OR olr.distinct_payer_count = 0 THEN '{}'::jsonb
                    ELSE olr.base_payer_logits
                         || CASE WHEN olr.is_anchored THEN jsonb_build_object('_anchored', 1) ELSE '{}'::jsonb END
                         || CASE WHEN olr.raw_logit IS NOT NULL AND olr.v5_logit < olr.raw_logit
                                 THEN jsonb_build_object('_raw_logit', ROUND(olr.raw_logit::numeric, 5)::double precision)
                                 ELSE '{}'::jsonb END
                         || CASE WHEN olr.suite_pivotal_parent IS NOT NULL
                                 THEN jsonb_build_object('_suite_pivotal_parent', olr.suite_pivotal_parent)
                                 ELSE '{}'::jsonb END
               END AS payer_positive_logits,
               olr.distinct_payer_count, olr.distinct_fhir_payer_count, olr.distinct_mrf_only_payer_count,
               olr.fhir_payer_credit, olr.mrf_only_payer_credit, olr.is_hospital_facility,
               olr.min_payer_npi_location_count, olr.v5_logit
          FROM office_logits_raw AS olr
    ),
    scored AS (
        SELECT ol.*, FLOOR(100.0 / (1.0 + exp(-ol.v5_logit)) + 0.5)::smallint AS v5_score
          FROM office_logits AS ol
    )"""


def office_scored_ctes_sql(
    consts: V8ScoreConstants,
    *,
    hospital_exists_expr: str = "false",
    hospital_cte_sql: str = "",
    hospital_join_sql: str = "",
) -> str:
    """Build per-row cap-escape, suite-conflict dampening, LOO JSONB, and final score CTEs."""
    pre_suite_expr = (
        "CASE WHEN bs.v5_logit < bs.raw_logit AND ("
        "(oa.street_address_key IS NOT NULL AND bs.distinct_payer_count >= 2 "
        f"AND FLOOR(100.0 / (1.0 + exp(bs.strongest_vote - bs.raw_logit)) + 0.5) >= {consts.strict_threshold}) "
        f"OR (so.street_address_key IS NOT NULL AND COALESCE(eop.exact_payer_count, 0) >= {V8_SECONDARY_EXACT_ESCAPE_MIN_PAYERS} "
        f"AND FLOOR(100.0 / (1.0 + exp(bs.strongest_vote - bs.raw_logit)) + 0.5) >= {consts.strict_threshold}) "
        f"OR (COALESCE(eop.exact_payer_count, 0) >= {V8_EXACT_OFFICE_ESCAPE_MIN_PAYERS} "
        f"AND FLOOR(100.0 / (1.0 + exp(bs.strongest_vote - bs.raw_logit)) + 0.5) >= {V8_EXACT_OFFICE_ESCAPE_SCORE_THRESHOLD})) "
        "THEN bs.raw_logit "
        f"ELSE COALESCE(bs.v5_logit, ({-consts.logit_clamp:.1f})::double precision) END"
    )
    v9_final_expr = (
        f"CASE WHEN COALESCE(scd.should_dampen, false) "
        f"THEN LEAST(({pre_suite_expr}), ({consts.below_default_logit:.4f})::double precision) "
        f"ELSE ({pre_suite_expr}) END"
    )
    return f"""{hospital_cte_sql}
    office_logits_raw AS (
        SELECT sr.location_key, sr.building_key, sr.is_mail,
               COALESCE(bs.is_anchored, false) AS is_anchored, bs.raw_logit,
               COALESCE(bs.payer_positive_logits, '{{}}'::jsonb) AS base_payer_logits,
               CASE WHEN sr.is_mail THEN NULL::varchar(128) ELSE scd.suite_pivotal_parent END AS suite_pivotal_parent,
               CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(bs.distinct_payer_count, 0) END AS distinct_payer_count,
               CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(bs.distinct_fhir_payer_count, 0) END AS distinct_fhir_payer_count,
               CASE WHEN sr.is_mail THEN 0 ELSE COALESCE(bs.distinct_mrf_only_payer_count, 0) END AS distinct_mrf_only_payer_count,
               CASE WHEN sr.is_mail THEN 0::numeric(6,2) ELSE COALESCE(bs.fhir_payer_credit, 0::numeric(6,2)) END AS fhir_payer_credit,
               CASE WHEN sr.is_mail THEN 0::numeric(6,2) ELSE COALESCE(bs.mrf_only_payer_credit, 0::numeric(6,2)) END AS mrf_only_payer_credit,
               CASE WHEN sr.is_mail THEN false ELSE ({hospital_exists_expr}) END AS is_hospital_facility,
               CASE WHEN sr.is_mail THEN NULL::int ELSE bs.min_payer_npi_location_count END AS min_payer_npi_location_count,
               ({v9_final_expr}) AS v5_logit
          FROM stage_rows AS sr
          LEFT JOIN bldg_scored AS bs ON NOT sr.is_mail AND bs.npi = sr.npi AND bs.building_key = sr.building_key
          LEFT JOIN office_anchors AS oa
            ON oa.npi = sr.npi AND oa.building_key = sr.building_key AND oa.street_address_key = sr.street_address_key
          LEFT JOIN secondary_offices AS so
            ON so.npi = sr.npi AND so.building_key = sr.building_key AND so.street_address_key = sr.street_address_key
          LEFT JOIN exact_office_payers AS eop
            ON eop.npi = sr.npi AND eop.building_key = sr.building_key AND eop.address_key = sr.street_address_key
          LEFT JOIN suite_conflict_decisions AS scd
            ON NOT sr.is_mail AND scd.npi = sr.npi AND scd.building_key = sr.building_key AND scd.address_key = sr.street_address_key{hospital_join_sql}
    ),{_office_logits_json_ctes_sql()}"""
