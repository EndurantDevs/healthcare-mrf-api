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
V8_EXTREME_FANOUT_FREE_LOCS = 15
V8_EXTREME_FANOUT_EXP = 0.25
V8_EXTREME_FANOUT_TAIL_CAP_LOCS = 25
SCORING_VERSION = 14
V13_STALE_DOC_REVOKE_MIN_MILES = 150.0
V13_STALE_DOC_REVOKE_FRESH_MONTHS = 6
V13_STALE_DOC_REVOKE_ESTABLISHED_MONTHS = 12
V13_STALE_DOC_REVOKE_ESTABLISHED_MAX_EXCESS_FAMILIES = 1
V13_PN_SATURATION_THRESHOLD = -2.2
V13_PN_SATURATION_SLOPE = 0.35
V13_ZERO_WINNER_LOGIT_THRESHOLD = -0.20
V13_ZERO_WINNER_MIN_POS_FAMILIES = 3
V13_ZERO_WINNER_MIN_ANCHORED_POS_FAMILIES = 2
V13_ZERO_WINNER_PN_DAMP = 0.25
V8_SECONDARY_EXACT_ESCAPE_MIN_PAYERS = v9.SECONDARY_EXACT_ESCAPE_MIN_PAYERS
V8_EXACT_OFFICE_ESCAPE_MIN_PAYERS = 3
V8_EXACT_OFFICE_ESCAPE_SCORE_THRESHOLD = 95
V8_ANCHOR_CORROBORATION_MIN_PAYERS = 2
V8_REGIONAL_SILENCE_MIN_NPIS = 100
V8_OFFICE_MARGIN_TOLERANCE = 1e-12


@dataclass(frozen=True)
class V8ScoreConstants:
    """Numeric constants shared between Python and SQL V10 shard builders."""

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
    scoring_version: int = SCORING_VERSION
    recent_cutoff_iso: str | None = None
    stale_primary_cutoff_iso: str | None = None
    recent_12m_cutoff_iso: str | None = None
    recent_6m_cutoff_iso: str | None = None
    default_f_p: float = 0.70
    default_f_q: float = 0.22
    default_m_p: float = 0.50
    default_m_q: float = 0.22


def _real_double_sql(value: float) -> str:
    """Format a quantized f32 constant via PostgreSQL ``real`` for exact bit parity with Rust."""
    return f"({value:.9g})::real::double precision"


def _default_source_stats_sql(consts: V8ScoreConstants) -> dict[str, str]:
    return {
        "f_join": "",
        "m_join": "",
        "f_pos": _real_double_sql(consts.default_f_pos),
        "f_neg": _real_double_sql(consts.default_f_neg),
        "f_p": _real_double_sql(consts.default_f_p),
        "f_q": _real_double_sql(consts.default_f_q),
        "m_pos": _real_double_sql(consts.default_m_pos),
        "m_neg": _real_double_sql(consts.default_m_neg),
        "m_p": _real_double_sql(consts.default_m_p),
        "m_q": _real_double_sql(consts.default_m_q),
        "f_rho_join": "",
        "m_rho_join": "",
        "f_rho_mult": "1.0::double precision",
        "m_rho_mult": "1.0::double precision",
        "f_fam_join": "",
        "m_fam_join": "",
        "f_family": "fw.parent_key",
        "m_family": "mw.parent_key",
        "f_cov": "NULL::varchar(2)[]",
        "m_cov": "NULL::varchar(2)[]",
        "f_npis": "0::bigint",
        "m_npis": "0::bigint",
        "f_avg_other": "NULL::double precision",
        "m_avg_other": "NULL::double precision",
    }


def _v8_optional_stat_columns_sql(*, has_v8_columns: bool, has_avg_other_column: bool) -> dict[str, str]:
    avg_f = "fs.source_avg_other_families::real::double precision" if has_avg_other_column else "NULL::double precision"
    avg_m = "ms.source_avg_other_families::real::double precision" if has_avg_other_column else "NULL::double precision"
    return {
        "f_rho_join": "",
        "m_rho_join": "",
        "f_rho_mult": "1.0::double precision",
        "m_rho_mult": "1.0::double precision",
        "f_fam_join": (
            "LEFT JOIN parent_echo_families AS fpef ON fpef.parent_key = fw.parent_key" if has_v8_columns else ""
        ),
        "m_fam_join": (
            "LEFT JOIN parent_echo_families AS mpef ON mpef.parent_key = mw.parent_key" if has_v8_columns else ""
        ),
        "f_family": (
            "COALESCE(fpef.family_key, NULLIF(fs.high_rho_peers->>'_family', ''), fw.parent_key)"
            if has_v8_columns
            else "fw.parent_key"
        ),
        "m_family": (
            "COALESCE(mpef.family_key, NULLIF(ms.high_rho_peers->>'_family', ''), mw.parent_key)"
            if has_v8_columns
            else "mw.parent_key"
        ),
        "f_cov": "fs.covered_states" if has_v8_columns else "NULL::varchar(2)[]",
        "m_cov": "ms.covered_states" if has_v8_columns else "NULL::varchar(2)[]",
        "f_npis": "COALESCE(fs.n_npis, 0)::bigint" if has_v8_columns else "0::bigint",
        "m_npis": "COALESCE(ms.n_npis, 0)::bigint" if has_v8_columns else "0::bigint",
        "f_avg_other": avg_f,
        "m_avg_other": avg_m,
    }


def source_stats_v8_sql(
    db_schema: str,
    consts: V8ScoreConstants,
    *,
    has_source_stats_table: bool,
    has_v8_columns: bool,
    has_version_column: bool = False,
    has_pq_columns: bool = True,
    has_avg_other_column: bool = False,
    source_stats_relation: str | None = None,
) -> dict[str, str]:
    """Return SQL fragments joining fitted source stats and optional V8/V9/V10/V14 metadata."""
    if not has_source_stats_table:
        return _default_source_stats_sql(consts)
    stats_rel = source_stats_relation or f"{db_schema}.address_corroboration_source_stats"
    version_f = f" AND fs.scoring_version = {int(consts.scoring_version)}" if has_version_column else ""
    version_m = f" AND ms.scoring_version = {int(consts.scoring_version)}" if has_version_column else ""
    f_pos_def, f_neg_def = _real_double_sql(consts.default_f_pos), _real_double_sql(consts.default_f_neg)
    f_p_def, f_q_def = _real_double_sql(consts.default_f_p), _real_double_sql(consts.default_f_q)
    m_pos_def, m_neg_def = _real_double_sql(consts.default_m_pos), _real_double_sql(consts.default_m_neg)
    m_p_def, m_q_def = _real_double_sql(consts.default_m_p), _real_double_sql(consts.default_m_q)
    return {
        "f_join": f"LEFT JOIN {stats_rel} AS fs ON fs.channel = 'f' AND fs.parent_key = fw.parent_key{version_f}",
        "m_join": f"LEFT JOIN {stats_rel} AS ms ON ms.channel = 'm' AND ms.parent_key = mw.parent_key{version_m}",
        "f_pos": f"COALESCE(fs.llr_pos::real::double precision, {f_pos_def})",
        "f_neg": f"COALESCE(fs.llr_neg::real::double precision, {f_neg_def})",
        "f_p": (f"COALESCE(fs.sensitivity_p::real::double precision, {f_p_def})" if has_pq_columns else f_p_def),
        "f_q": (f"COALESCE(fs.false_positive_q::real::double precision, {f_q_def})" if has_pq_columns else f_q_def),
        "m_pos": f"COALESCE(ms.llr_pos::real::double precision, {m_pos_def})",
        "m_neg": f"COALESCE(ms.llr_neg::real::double precision, {m_neg_def})",
        "m_p": (f"COALESCE(ms.sensitivity_p::real::double precision, {m_p_def})" if has_pq_columns else m_p_def),
        "m_q": (f"COALESCE(ms.false_positive_q::real::double precision, {m_q_def})" if has_pq_columns else m_q_def),
        **_v8_optional_stat_columns_sql(
            has_v8_columns=has_v8_columns,
            has_avg_other_column=has_avg_other_column,
        ),
    }


def _fanout_mult_sql(n_locs_expr: str) -> str:
    free = V8_EXTREME_FANOUT_FREE_LOCS
    exp = V8_EXTREME_FANOUT_EXP
    tail_cap = V8_EXTREME_FANOUT_TAIL_CAP_LOCS
    return (
        f"CASE WHEN COALESCE(na_org.is_org, false) OR {n_locs_expr} <= {free} "
        f"THEN 1.0::double precision "
        f"ELSE LEAST("
        f"power({free}.0::double precision / {n_locs_expr}::double precision, {exp}::double precision), "
        f"{tail_cap}.0::double precision / {n_locs_expr}::double precision) END"
    )


def _stage_rows_keyed_cte_sql(
    stage_relation: str,
    row_predicate: str,
    *,
    has_entity_subtype_column: bool,
    has_second_line_column: bool,
    has_telehealth_only_column: bool = False,
) -> str:
    """Build every building key before ``stage_rows_raw`` starts parsing units.

    A session caches 32 compiled patterns. Building keys and unit parsing fit separately but not together, so
    without the sort both run, and recompile their patterns, for each row.
    """
    bldg_joins: list[str] = []
    bldg_expr, compat_expr = building_key_and_compat_sql(
        "t.first_line",
        "COALESCE(NULLIF(t.zip5, ''), t.postal_code)",
        "COALESCE(t.premise_key, t.address_key)",
        second_line_expr="t.second_line" if has_second_line_column else None,
        lateral_joins=bldg_joins,
        alias_prefix="stgbk",
    )
    optional_columns = (
        (", t.entity_subtype" if has_entity_subtype_column else "")
        + (", t.second_line" if has_second_line_column else "")
        + (", t.is_telehealth_only" if has_telehealth_only_column else "")
    )
    bldg_joins_sql = "\n          ".join(bldg_joins)
    return f"""
    WITH stage_rows_keyed AS MATERIALIZED (
        SELECT t.location_key, t.npi, t.inferred_npi, t.first_line, t.type, t.address_precision, t.address_key,
               t.address_source_mask, t.date_added, t.state_code, t.state_name, t.lat, t.long{optional_columns},
               computed.building_key, computed.compat_sig
          FROM {stage_relation} AS t
          {bldg_joins_sql}
          CROSS JOIN LATERAL (SELECT {bldg_expr} AS building_key, {compat_expr} AS compat_sig) AS computed
         WHERE {row_predicate}
         ORDER BY computed.building_key
    ),"""


def stage_rows_cte_sql(
    db_schema: str,
    stage_table: str,
    shard_predicate: str,
    alias_clause: tuple[str, str],
    *,
    has_entity_subtype_column: bool,
    has_second_line_column: bool = False,
    has_telehealth_only_column: bool = False,
) -> str:
    """Build the V9 ``stage_rows_raw`` CTE with V4 building keys, compat_sig, and unit_norm."""
    entity_npi = "COALESCE(t.npi, t.inferred_npi)"
    alias_join, alias_key = alias_clause
    keyed_cte_sql = _stage_rows_keyed_cte_sql(
        f"{db_schema}.{stage_table}",
        f"t.entity_type = 'npi' AND {entity_npi} IS NOT NULL AND {shard_predicate}",
        has_entity_subtype_column=has_entity_subtype_column,
        has_second_line_column=has_second_line_column,
        has_telehealth_only_column=has_telehealth_only_column,
    )
    canon_lateral, unit_norm_expr, is_mailbox_expr = v9.stage_canon_lateral_sql(
        db_schema, "t.first_line", "t.second_line" if has_second_line_column else "NULL::text"
    )
    telehealth_mail_clause = " OR COALESCE(t.is_telehealth_only, false)" if has_telehealth_only_column else ""
    is_mail_expr = f"(COALESCE(LOWER(t.type), '') = 'mail' OR ({is_mailbox_expr}){telehealth_mail_clause})"
    compat_after_alias = alias_compat_sig_sql("computed.compat_sig", "computed.building_key", alias_key)
    state_expr = "NULLIF(UPPER(LEFT(BTRIM(COALESCE(NULLIF(t.state_code, ''), t.state_name, '')), 2)), '')"
    org_expr = (
        "(LOWER(BTRIM(COALESCE(t.entity_subtype, ''))) IN ('organization', 'provider_directory_organization'))"
        if has_entity_subtype_column
        else "false"
    )
    return f"""{keyed_cte_sql}
    stage_rows_raw AS MATERIALIZED (
        SELECT
            t.location_key,
            {entity_npi}::bigint AS npi,
            CASE WHEN NOT ({is_mail_expr}) AND LOWER(t.address_precision) = 'street' THEN t.address_key END AS street_address_key,
            CASE WHEN {is_mail_expr} THEN computed.building_key ELSE {alias_key} END AS base_building_key,
            CASE WHEN {is_mail_expr} THEN ''::varchar(128) ELSE {compat_after_alias} END AS compat_sig,
            CASE WHEN {is_mail_expr} THEN '' ELSE ({unit_norm_expr}) END AS unit_norm,
            ({is_mail_expr}) AS is_mail,
            (LOWER(COALESCE(t.address_precision, '')) NOT IN ('unknown', 'city_zip')) AS is_street_precision,
            (LOWER(COALESCE(t.address_precision, '')) = 'unknown') AS is_prec_unknown,
            (LOWER(COALESCE(t.address_precision, '')) = 'city_zip') AS is_prec_city_zip,
            {org_expr} AS is_org, t.type, t.address_source_mask, t.date_added,
            {state_expr}::varchar(2) AS norm_state, t.lat::double precision AS lat, t.long::double precision AS lon
          FROM stage_rows_keyed AS t
          CROSS JOIN LATERAL (SELECT t.building_key, t.compat_sig) AS computed
          {canon_lateral}
          {alias_join}
         WHERE computed.building_key IS NOT NULL OR LOWER(COALESCE(t.type, '')) = 'mail' OR ({is_mailbox_expr}){telehealth_mail_clause}
    ),"""


@dataclass(frozen=True)
class CorrobCanonicalOptions:
    """Optional column flags and stats binding for ``corrob_canonical_raw`` CTE generation."""

    has_v8_stats_columns: bool
    has_corrob_address_key: bool
    has_corrob_compat_sig: bool = True
    has_corrob_first_party: bool = False
    stats_scoring_version: int | None = None
    source_stats_relation: str | None = None


def corrob_canonical_raw_cte_sql(
    db_schema: str,
    corrob_table: str,
    shard_int: int,
    options: CorrobCanonicalOptions,
) -> str:
    """Build clone-remapped ``corrob_canonical_raw`` prior to site-compatibility resolution."""
    addr_key_expr = "c.address_key" if options.has_corrob_address_key else "NULL::uuid"
    compat_expr = "COALESCE(c.compat_sig, '')::varchar(128)" if options.has_corrob_compat_sig else "''::varchar(128)"
    first_party_expr = "COALESCE(c.is_first_party_operator, false)" if options.has_corrob_first_party else "false"
    stats_rel = options.source_stats_relation or f"{db_schema}.address_corroboration_source_stats"
    version_pred = (
        f" AND ss.scoring_version = {int(options.stats_scoring_version)}"
        if options.stats_scoring_version is not None
        else ""
    )
    clone_join = (
        f"LEFT JOIN {stats_rel} AS ss ON ss.channel = c.channel AND ss.parent_key = c.parent_key{version_pred}"
        if options.has_v8_stats_columns
        else ""
    )
    parent_expr = "COALESCE(ss.canonical_parent_key, c.parent_key)" if options.has_v8_stats_columns else "c.parent_key"
    return f"""
    corrob_canonical_raw AS (
        SELECT c.npi, c.building_key AS base_building_key, {compat_expr} AS compat_sig,
               c.channel, {parent_expr} AS parent_key, {addr_key_expr} AS address_key,
               {first_party_expr} AS is_first_party_operator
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
            MAX(sr.base_building_key COLLATE "C")::varchar(128) AS base_building_key,
            MAX(sr.norm_state COLLATE "C") FILTER (
                WHERE sr.norm_state COLLATE "C" ~ '^[A-Z][A-Z]$'
            )::varchar(2) AS bldg_state,
            MIN(ARRAY[sr.lat::real, sr.lon::real]) FILTER (
                WHERE sr.lat BETWEEN -90 AND 90 AND sr.lon BETWEEN -180 AND 180
                  AND NOT (sr.lat = 0 AND sr.lon = 0)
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


def stage_buildings_raw_ctes_sql(consts: V8ScoreConstants) -> str:
    """Build ``secondary_offices``, ``building_observations``, ``stage_buildings_raw``, and ``npi_org_flags``."""
    cutoff_expr = (
        f"DATE '{consts.recent_cutoff_iso}'"
        if consts.recent_cutoff_iso
        else f"(CURRENT_DATE - INTERVAL '{consts.recent_months} months')::date"
    )
    building_obs_cte = _building_observations_cte_sql(consts, cutoff_expr)
    return f"""
    secondary_offices AS (
        SELECT DISTINCT npi, building_key, street_address_key
          FROM stage_rows
         WHERE NOT is_mail AND street_address_key IS NOT NULL
           AND (address_source_mask & {consts.nppes_bit}) <> 0
           AND LOWER(type) = 'secondary'
    ),{building_obs_cte}
    stage_buildings_raw AS MATERIALIZED (
        SELECT npi, building_key, base_building_key, bldg_state,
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


def office_observations_ctes_sql(consts: V8ScoreConstants) -> str:
    """Build legacy site-scoped ``office_anchors`` followed by ``stage_buildings_raw``."""
    anchor_bits = consts.cms_bit | V8_PECOS_SOURCE_BIT
    return f"""
    office_anchors AS (
        SELECT DISTINCT npi, building_key, street_address_key
          FROM stage_rows
         WHERE NOT is_mail AND street_address_key IS NOT NULL
           AND ((address_source_mask & {anchor_bits}) <> 0
                OR ((address_source_mask & {consts.nppes_bit}) <> 0 AND LOWER(type) = 'primary'))
    ),""" + stage_buildings_raw_ctes_sql(consts)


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
    scoring_version: int = 10,
    source_stats_relation: str | None = None,
) -> str:
    stats_rel = source_stats_relation or f"{db_schema}.address_corroboration_source_stats"
    version_pred = f" AND ss.scoring_version = {int(scoring_version)}" if has_version_column else ""
    return f"""
    {cte_name} AS (
        SELECT p.npi, p.building_key, p.parent_key, COUNT(*)::double precision AS co_peers
          FROM {pairs_cte} AS p
          JOIN {stats_rel} AS ss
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
    scoring_version: int = SCORING_VERSION,
    source_stats_relation: str | None = None,
) -> str:
    """Build cross-channel echo-family map, FHIR pairing, and weighted per-site evidence CTEs."""
    f_fanout = _fanout_mult_sql("fw.n_locs")
    parent_fam_cte = ""
    if has_v8_stats_columns:
        stats_rel = source_stats_relation or f"{db_schema}.address_corroboration_source_stats"
        ver_filter = f" AND scoring_version = {int(scoring_version)}" if has_version_column else ""
        parent_fam_cte = f"""
    parent_echo_families AS MATERIALIZED (
        SELECT parent_key, MIN(NULLIF(high_rho_peers->>'_family', '') COLLATE "C") AS family_key
          FROM {stats_rel}
         WHERE canonical_parent_key IS NULL
           AND NULLIF(high_rho_peers->>'_family', '') IS NOT NULL{ver_filter}
         GROUP BY parent_key
    ),"""
    return f"""{parent_fam_cte}
    fhir_pairs AS (
        SELECT npi, building_key, parent_key,
               bool_or(is_first_party_operator) AS is_first_party_operator
          FROM corrob_canonical
         WHERE channel = 'f'
         GROUP BY npi, building_key, parent_key
    ),
    npi_fhir_parents AS (
        SELECT DISTINCT npi, parent_key FROM fhir_pairs
    ),
    fhir_weighted AS (
        SELECT fw.npi, fw.building_key, fw.parent_key, fw.n_locs, fw.is_first_party_operator,
               ({stats_by_key["f_family"]})::varchar(128) AS family_key,
               (({stats_by_key["f_pos"]}) * ({f_fanout})) AS pos_logit,
               ({stats_by_key["f_pos"]}) AS raw_llr_pos,
               ({stats_by_key["f_neg"]}) AS neg_logit,
               ({stats_by_key["f_p"]}) AS sens_p, ({stats_by_key["f_q"]}) AS fp_q,
               ({stats_by_key["f_cov"]}) AS covered_states,
               ({stats_by_key["f_npis"]}) AS source_n_npis,
               ({stats_by_key["f_avg_other"]}) AS source_avg_other_families,
               {credit_expr} AS unit_credit
          FROM (SELECT npi, building_key, parent_key, is_first_party_operator,
                       COUNT(*) OVER (PARTITION BY npi, parent_key) AS n_locs
                  FROM fhir_pairs) AS fw
          LEFT JOIN npi_org_flags AS na_org ON na_org.npi = fw.npi
          {stats_by_key["f_join"]}
          {stats_by_key["f_fam_join"]}
    ),"""


def exact_office_payers_cte_sql() -> str:
    """Build site-scoped exact-office payer count and canonical parent-key array."""
    return """
    exact_office_payers AS MATERIALIZED (
        SELECT c.address_key, c.npi, c.building_key,
               COUNT(DISTINCT c.parent_key)::int AS exact_payer_count,
               ARRAY_AGG(DISTINCT c.parent_key) AS exact_parents
          FROM corrob_canonical AS c
          LEFT JOIN npi_fhir_parents AS nfp
            ON c.channel = 'm' AND nfp.npi = c.npi AND nfp.parent_key = c.parent_key
         WHERE c.address_key IS NOT NULL AND nfp.npi IS NULL
         GROUP BY c.address_key, c.npi, c.building_key
    ),"""


def mrf_weighting_ctes_sql(
    stats_by_key: Mapping[str, str],
    credit_expr: str,
) -> str:
    """Build MRF weighting, cross-channel echo-family resolution, and exact-office payer CTEs."""
    m_fanout = _fanout_mult_sql("mw.n_locs")
    return f"""
    mrf_pairs AS (
        SELECT DISTINCT c.npi, c.building_key, c.parent_key
          FROM corrob_canonical AS c
          LEFT JOIN npi_fhir_parents AS nfp ON nfp.npi = c.npi AND nfp.parent_key = c.parent_key
         WHERE c.channel = 'm' AND nfp.npi IS NULL
    ),
    mrf_weighted AS (
        SELECT mw.npi, mw.building_key, mw.parent_key, mw.n_locs, false AS is_first_party_operator,
               ({stats_by_key["m_family"]})::varchar(128) AS family_key,
               (({stats_by_key["m_pos"]}) * ({m_fanout})) AS pos_logit,
               ({stats_by_key["m_pos"]}) AS raw_llr_pos,
               ({stats_by_key["m_neg"]}) AS neg_logit,
               ({stats_by_key["m_p"]}) AS sens_p, ({stats_by_key["m_q"]}) AS fp_q,
               ({stats_by_key["m_cov"]}) AS covered_states,
               ({stats_by_key["m_npis"]}) AS source_n_npis,
               ({stats_by_key["m_avg_other"]}) AS source_avg_other_families,
               {credit_expr} AS unit_credit
          FROM (SELECT npi, building_key, parent_key, COUNT(*) OVER (PARTITION BY npi, parent_key) AS n_locs
                  FROM mrf_pairs) AS mw
          LEFT JOIN npi_org_flags AS na_org ON na_org.npi = mw.npi
          {stats_by_key["m_join"]}
          {stats_by_key["m_fam_join"]}
    ),{exact_office_payers_cte_sql()}"""
