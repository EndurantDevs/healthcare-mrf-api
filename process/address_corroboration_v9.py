# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V9 corroboration helpers: site splitting, typed subpremise conflicts, and mailbox rules."""

from __future__ import annotations

import calendar
import re
from dataclasses import dataclass
from datetime import date

from process.address_corroboration_building_key_sql import (
    alias_compat_sig_sql,
    compat_compatible_sql,
    compat_subsumes_sql,
    site_key_for_resolved_sig_sql,
)

SECONDARY_EXACT_ESCAPE_MIN_PAYERS = 2

MAILBOX_HINT_SQL_REGEX = r"(pmb|b[^a-z0-9]*o[^a-z0-9]*x|p[^a-z0-9]*o[^a-z0-9]*b|[^\x00-\x7f])"
_BOX_ID_ALPHA_PREFIX_SQL_REGEX = (
    r"((?!al|av|bg|bl|br|by|ci|co|cp|cr|ct|cv|dl|dm|dr|dv|ex|fm|ft|fw|hl|ht|hw|ih|is|ky|lf|lk|ln|ml|mt|"
    r"pk|pl|pr|pt|pw|rd|rm|rr|rt|sh|sq|sr|st|tp|tr|un|us|vl|vw|wl|wy)[a-z]{2}|[a-z])?"
)
PO_BOX_STREET_NORM_SQL_REGEX = (
    rf"^(postofficebox|pobox|pob)(no|num|number)?{_BOX_ID_ALPHA_PREFIX_SQL_REGEX}[0-9]+(-[0-9]+)?[a-z]?"
    rf"((pmb|pobox|box)((no|num|number)?{_BOX_ID_ALPHA_PREFIX_SQL_REGEX}[0-9]+(-[0-9]+)?[a-z]?)?)*$"
)

_CONTAINER_PREFIXES: tuple[str, ...] = ("bldg", "twr", "pav")
_PO_BOX_STREET_NORM_RE = re.compile(PO_BOX_STREET_NORM_SQL_REGEX)


@dataclass(frozen=True)
class SubpremiseParts:
    """Typed V9 subpremise components parsed from canonical ``unit_norm``."""

    containers: str = ""
    tenants_cmp: str = ""
    is_pmb: bool = False

    @property
    def has_explicit_subpremise(self) -> bool:
        """True when an explicit container or tenant subpremise component is present."""
        return bool(self.containers or self.tenants_cmp)


def _normalize_tenant_for_conflict(part: str) -> str:
    if part.startswith("unit") and len(part) > 4:
        return "ste" + part[4:]
    if part.startswith("apt") and len(part) > 3:
        return "ste" + part[3:]
    return part


def parse_subpremise_parts(unit_norm: str | None) -> SubpremiseParts:
    """Parse V9 ``~``-delimited ``unit_norm`` into typed container, tenant, and PMB flags."""
    raw = (unit_norm or "").strip().lower()
    if not raw:
        return SubpremiseParts()
    containers: set[str] = set()
    tenants: set[str] = set()
    is_pmb = False
    for part in raw.split("~"):
        if not part:
            continue
        if part.startswith("pmb"):
            is_pmb = True
        elif part.startswith(_CONTAINER_PREFIXES):
            containers.add(part)
        else:
            tenants.add(_normalize_tenant_for_conflict(part))
    return SubpremiseParts(
        containers="~".join(sorted(containers)),
        tenants_cmp="~".join(sorted(tenants)),
        is_pmb=is_pmb,
    )


def has_subpremise_conflict(left: SubpremiseParts, right: SubpremiseParts) -> bool:
    """Return True when two offices at the same site positively contradict on tenant or container."""
    tenant_conflict = bool(left.tenants_cmp and right.tenants_cmp and left.tenants_cmp != right.tenants_cmp)
    container_conflict = bool(left.containers and right.containers and left.containers != right.containers)
    return tenant_conflict or container_conflict


def is_po_box_street_norm(street_norm: str | None) -> bool:
    """Return True only for a standalone canonical PO Box street (protecting dual/street names)."""
    return bool(_PO_BOX_STREET_NORM_RE.fullmatch((street_norm or "").strip().lower()))


def is_mailbox_canonical(street_norm: str | None, unit_norm: str | None) -> bool:
    """Return True when canonical components identify a non-physical mailbox (PO Box or PMB)."""
    return is_po_box_street_norm(street_norm) or parse_subpremise_parts(unit_norm).is_pmb


def subtract_calendar_months(reference: date, months: int) -> date:
    """Subtract exact calendar months matching PostgreSQL ``(ref - INTERVAL 'N months')::date``."""
    total_months = reference.year * 12 + (reference.month - 1) - int(months)
    out_year, zero_month = divmod(total_months, 12)
    out_month = zero_month + 1
    out_day = min(reference.day, calendar.monthrange(out_year, out_month)[1])
    return date(out_year, out_month, out_day)


def stage_canon_lateral_sql(
    db_schema: str,
    first_line_expr: str,
    second_line_expr: str,
) -> tuple[str, str, str]:
    """Return ``(lateral_join_sql, unit_norm_expr, is_mailbox_expr)`` backed by canonical V9 SQL functions."""
    combined = f"(COALESCE(({first_line_expr})::text, '') || ' ' || COALESCE(({second_line_expr})::text, ''))"
    lateral = (
        "LEFT JOIN LATERAL ("
        "SELECT "
        f"COALESCE({db_schema}.addr_unit_norm_v1({first_line_expr}, {second_line_expr}), '') AS unit_norm, "
        f"CASE WHEN ({combined}) ~* '{MAILBOX_HINT_SQL_REGEX}' "
        f"THEN COALESCE({db_schema}.addr_street_norm_v1({first_line_expr}, {second_line_expr}), '') "
        "ELSE '' END AS street_norm "
        "WHERE LOWER(COALESCE(t.type, '')) <> 'mail'"
        ") AS v9_canon ON TRUE"
    )
    unit_expr = "COALESCE(v9_canon.unit_norm, '')"
    mailbox_expr = (
        f"(COALESCE(v9_canon.street_norm, '') ~ '{PO_BOX_STREET_NORM_SQL_REGEX}' "
        "OR COALESCE(v9_canon.unit_norm, '') ~ '(^|~)pmb')"
    )
    return lateral, unit_expr, mailbox_expr


def payer_not_mailbox_sql(
    db_schema: str,
    first_line_expr: str,
    second_line_expr: str,
) -> str:
    """Return a pre-filtered SQL predicate excluding standalone PO Box and PMB payer rows via V9 SQL functions."""
    combined = f"(COALESCE(({first_line_expr})::text, '') || ' ' || COALESCE(({second_line_expr})::text, ''))"
    exact_check = (
        f"(COALESCE({db_schema}.addr_street_norm_v1({first_line_expr}, {second_line_expr}), '') "
        f"~ '{PO_BOX_STREET_NORM_SQL_REGEX}' "
        f"OR COALESCE({db_schema}.addr_unit_norm_v1({first_line_expr}, {second_line_expr}), '') ~ '(^|~)pmb')"
    )
    return f"NOT (CASE WHEN ({combined}) ~* '{MAILBOX_HINT_SQL_REGEX}' THEN ({exact_check}) ELSE false END)"


def _site_sig_normalization_ctes_sql() -> str:
    return """
    site_sigs_raw AS (
        SELECT DISTINCT npi, base_building_key, compat_sig
          FROM (
              SELECT npi, base_building_key, compat_sig FROM stage_rows_raw WHERE NOT is_mail AND compat_sig <> ''
              UNION ALL
              SELECT npi, base_building_key, compat_sig FROM corrob_canonical_raw WHERE compat_sig <> ''
          ) AS u
    ),
    site_sig_parts AS MATERIALIZED (
        SELECT raw.npi, raw.base_building_key, raw.compat_sig, raw.hs,
               CASE WHEN raw.pre_raw <> '' THEN raw.pre_raw ELSE raw.post_raw END AS pre,
               CASE WHEN raw.pre_raw <> '' AND raw.post_raw <> '' AND raw.post_raw <> raw.pre_raw
                    THEN raw.post_raw ELSE '' END AS post,
               raw.core, raw.sfx
          FROM (
              SELECT npi, base_building_key, compat_sig,
                     split_part(compat_sig, '|', 1) AS hs, split_part(compat_sig, '|', 2) AS pre_raw,
                     split_part(compat_sig, '|', 3) AS post_raw, split_part(compat_sig, '|', 4) AS core,
                     split_part(compat_sig, '|', 5) AS sfx
                FROM site_sigs_raw
          ) AS raw
    ),
    site_sig_canon AS MATERIALIZED (
        SELECT npi, base_building_key, compat_sig,
               (hs || '|' || pre || '|' || post || '|' || core || '|' || sfx)::varchar(128) AS canon_sig,
               hs, pre, post, core, sfx
          FROM site_sig_parts
    ),"""


def _site_conflict_resolution_ctes_sql(subsumes: str, compatible: str, site_key: str) -> str:
    return f"""
    site_conflicts AS MATERIALIZED (
        SELECT npi, base_building_key
          FROM site_sig_canon
         GROUP BY npi, base_building_key
        HAVING COUNT(DISTINCT canon_sig) >= 2
           AND (
               COALESCE(MIN(NULLIF(hs, '') COLLATE "C") <> MAX(NULLIF(hs, '') COLLATE "C"), false)
               OR COALESCE(MIN(NULLIF(pre, '') COLLATE "C") <> MAX(NULLIF(pre, '') COLLATE "C"), false)
               OR COALESCE(MIN(NULLIF(post, '') COLLATE "C") <> MAX(NULLIF(post, '') COLLATE "C"), false)
               OR COALESCE(MIN(NULLIF(core, '') COLLATE "C") <> MAX(NULLIF(core, '') COLLATE "C"), false)
               OR COALESCE(MIN(NULLIF(sfx, '') COLLATE "C") <> MAX(NULLIF(sfx, '') COLLATE "C"), false)
           )
    ),
    site_conflict_sigs AS MATERIALIZED (
        SELECT DISTINCT p.npi, p.base_building_key, p.canon_sig AS compat_sig, p.hs, p.pre, p.post, p.core, p.sfx
          FROM site_sig_canon AS p
          JOIN site_conflicts AS c ON c.npi = p.npi AND c.base_building_key = p.base_building_key
    ),
    site_maximal_sigs AS MATERIALIZED (
        SELECT a.*
          FROM site_conflict_sigs AS a
         WHERE NOT EXISTS (
             SELECT 1 FROM site_conflict_sigs AS b
              WHERE b.npi = a.npi AND b.base_building_key = a.base_building_key
                AND b.compat_sig <> a.compat_sig AND {subsumes}
         )
    ),
    site_sig_resolved AS MATERIALIZED (
        SELECT s.npi, s.base_building_key, s.compat_sig AS canon_sig,
               CASE WHEN m.compat_sig IS NOT NULL THEN s.compat_sig
                    WHEN COUNT(mx.compat_sig) = 1 THEN MIN(mx.compat_sig COLLATE "C")
                    ELSE s.compat_sig END AS resolved_sig
          FROM site_conflict_sigs AS s
          LEFT JOIN site_maximal_sigs AS m
            ON m.npi = s.npi AND m.base_building_key = s.base_building_key AND m.compat_sig = s.compat_sig
          LEFT JOIN site_maximal_sigs AS mx
            ON m.compat_sig IS NULL AND mx.npi = s.npi AND mx.base_building_key = s.base_building_key AND {compatible}
         GROUP BY s.npi, s.base_building_key, s.compat_sig, m.compat_sig
    ),
    site_sig_map AS MATERIALIZED (
        SELECT p.npi, p.base_building_key, p.compat_sig, r.resolved_sig, {site_key} AS site_key
          FROM site_sig_canon AS p
          JOIN site_sig_resolved AS r
            ON r.npi = p.npi AND r.base_building_key = p.base_building_key AND r.canon_sig = p.canon_sig
    ),"""


def _site_rewritten_rows_ctes_sql() -> str:
    return """
    stage_rows AS MATERIALIZED (
        SELECT sr.location_key, sr.npi, sr.street_address_key, sr.base_building_key,
               CASE WHEN sr.is_mail OR sm.site_key IS NULL THEN sr.base_building_key ELSE sm.site_key END AS building_key,
               CASE WHEN sr.is_mail THEN '' ELSE COALESCE(sm.resolved_sig, sr.compat_sig) END AS resolved_sig,
               sr.unit_norm, sr.is_mail, sr.is_street_precision, sr.is_prec_unknown, sr.is_prec_city_zip, sr.is_org,
               sr.type, sr.address_source_mask, sr.date_added, sr.norm_state, sr.lat, sr.lon
          FROM stage_rows_raw AS sr
          LEFT JOIN site_sig_map AS sm
            ON NOT sr.is_mail AND sm.npi = sr.npi
           AND sm.base_building_key = sr.base_building_key AND sm.compat_sig = sr.compat_sig
    ),
    corrob_canonical AS MATERIALIZED (
        SELECT c.npi, COALESCE(sm.site_key, c.base_building_key) AS building_key,
               c.channel, c.parent_key, c.address_key, c.is_first_party_operator
          FROM corrob_canonical_raw AS c
          LEFT JOIN site_sig_map AS sm
            ON sm.npi = c.npi AND sm.base_building_key = c.base_building_key AND sm.compat_sig = c.compat_sig
    ),"""


def site_resolution_ctes_sql() -> str:
    """Build deterministic maximal-anchor site-splitting CTEs for conflicting base buildings."""
    subsumes = compat_subsumes_sql("b", "a")
    compatible = compat_compatible_sql("mx", "s")
    site_key = site_key_for_resolved_sig_sql("r.base_building_key", "r.resolved_sig")
    return (
        _site_sig_normalization_ctes_sql()
        + _site_conflict_resolution_ctes_sql(subsumes, compatible, site_key)
        + _site_rewritten_rows_ctes_sql()
    )


def _site_offices_ctes_sql() -> str:
    return """
    exact_office_pos_parents AS (
        SELECT c.npi, c.building_key, c.address_key,
               ARRAY_AGG(DISTINCT c.parent_key ORDER BY c.parent_key) AS pos_parents
          FROM corrob_canonical AS c
          LEFT JOIN npi_fhir_parents AS nfp
            ON c.channel = 'm' AND nfp.npi = c.npi AND nfp.parent_key = c.parent_key
          LEFT JOIN fhir_weighted AS fw
            ON c.channel = 'f' AND fw.npi = c.npi AND fw.building_key = c.building_key AND fw.parent_key = c.parent_key
          LEFT JOIN mrf_weighted AS mw
            ON c.channel = 'm' AND mw.npi = c.npi AND mw.building_key = c.building_key AND mw.parent_key = c.parent_key
         WHERE c.address_key IS NOT NULL AND nfp.npi IS NULL AND COALESCE(fw.pos_logit, mw.pos_logit, 0.0) > 0.0
         GROUP BY c.npi, c.building_key, c.address_key
    ),
    site_offices_raw AS (
        SELECT sr.npi, sr.building_key, sr.street_address_key AS address_key,
               COALESCE(string_agg(DISTINCT NULLIF(sr.unit_norm, ''), '~'), '') AS unit_norm
          FROM stage_rows AS sr
         WHERE NOT sr.is_mail AND sr.street_address_key IS NOT NULL
         GROUP BY sr.npi, sr.building_key, sr.street_address_key
    ),
    site_offices AS MATERIALIZED (
        SELECT o.npi, o.building_key, o.address_key,
               COALESCE(
                   string_agg(DISTINCT tok.val, '~' ORDER BY tok.val)
                       FILTER (WHERE tok.val <> '' AND (tok.val LIKE 'bldg%' OR tok.val LIKE 'twr%' OR tok.val LIKE 'pav%')),
                   ''
               ) AS containers,
               COALESCE(
                   string_agg(DISTINCT tok.norm_val, '~' ORDER BY tok.norm_val)
                       FILTER (WHERE tok.val <> '' AND NOT (tok.val LIKE 'pmb%' OR tok.val LIKE 'bldg%' OR tok.val LIKE 'twr%' OR tok.val LIKE 'pav%')),
                   ''
               ) AS tenants_cmp,
               (oa.street_address_key IS NOT NULL) AS has_exact_anchor,
               COALESCE(epp.pos_parents, ARRAY[]::varchar[]) AS pos_parents,
               CASE WHEN cardinality(COALESCE(epp.pos_parents, ARRAY[]::varchar[])) = 1
                    THEN epp.pos_parents[1] ELSE NULL::varchar(128) END AS sole_parent
          FROM site_offices_raw AS o
          LEFT JOIN LATERAL (
              SELECT raw_tok AS val,
                     CASE WHEN raw_tok LIKE 'unit%' AND length(raw_tok) > 4 THEN 'ste' || substr(raw_tok, 5)
                          WHEN raw_tok LIKE 'apt%' AND length(raw_tok) > 3 THEN 'ste' || substr(raw_tok, 4)
                          ELSE raw_tok END AS norm_val
                FROM unnest(string_to_array(o.unit_norm, '~')) AS raw_tok
          ) AS tok ON TRUE
          LEFT JOIN office_anchors AS oa
            ON oa.npi = o.npi AND oa.building_key = o.building_key AND oa.street_address_key = o.address_key
          LEFT JOIN exact_office_pos_parents AS epp
            ON epp.npi = o.npi AND epp.building_key = o.building_key AND epp.address_key = o.address_key
         GROUP BY o.npi, o.building_key, o.address_key, oa.street_address_key, epp.pos_parents
    ),"""


def _suite_window_ctes_sql() -> str:
    return """
    site_office_pair_marks AS (
        SELECT o.*,
               (o.has_exact_anchor OR cardinality(o.pos_parents) > 0) AS is_sup,
               (o.has_exact_anchor OR cardinality(o.pos_parents) >= 2) AS is_indep,
               CASE WHEN NOT o.has_exact_anchor AND o.sole_parent IS NOT NULL AND o.tenants_cmp <> ''
                     AND ROW_NUMBER() OVER (
                             PARTITION BY o.npi, o.building_key,
                                          (NOT o.has_exact_anchor AND o.sole_parent IS NOT NULL AND o.tenants_cmp <> ''),
                                          o.tenants_cmp, o.sole_parent
                             ORDER BY o.address_key
                         ) = 1
                    THEN 1 ELSE 0 END AS ten_pair_first,
               CASE WHEN NOT o.has_exact_anchor AND o.sole_parent IS NOT NULL AND o.containers <> ''
                     AND ROW_NUMBER() OVER (
                             PARTITION BY o.npi, o.building_key,
                                          (NOT o.has_exact_anchor AND o.sole_parent IS NOT NULL AND o.containers <> ''),
                                          o.containers, o.sole_parent
                             ORDER BY o.address_key
                         ) = 1
                    THEN 1 ELSE 0 END AS ctr_pair_first
          FROM site_offices AS o
    ),
    site_office_windowed AS (
        SELECT m.npi, m.building_key, m.address_key, m.containers, m.tenants_cmp,
               m.has_exact_anchor, m.pos_parents, m.sole_parent,
               MIN(CASE WHEN m.is_sup AND m.tenants_cmp <> '' THEN m.tenants_cmp END COLLATE "C")
                   OVER (PARTITION BY m.npi, m.building_key) AS ten_sup_min,
               MAX(CASE WHEN m.is_sup AND m.tenants_cmp <> '' THEN m.tenants_cmp END COLLATE "C")
                   OVER (PARTITION BY m.npi, m.building_key) AS ten_sup_max,
               MIN(CASE WHEN m.is_indep AND m.tenants_cmp <> '' THEN m.tenants_cmp END COLLATE "C")
                   OVER (PARTITION BY m.npi, m.building_key) AS ten_indep_min,
               MAX(CASE WHEN m.is_indep AND m.tenants_cmp <> '' THEN m.tenants_cmp END COLLATE "C")
                   OVER (PARTITION BY m.npi, m.building_key) AS ten_indep_max,
               MIN(CASE WHEN m.is_sup AND m.containers <> '' THEN m.containers END COLLATE "C")
                   OVER (PARTITION BY m.npi, m.building_key) AS ctr_sup_min,
               MAX(CASE WHEN m.is_sup AND m.containers <> '' THEN m.containers END COLLATE "C")
                   OVER (PARTITION BY m.npi, m.building_key) AS ctr_sup_max,
               MIN(CASE WHEN m.is_indep AND m.containers <> '' THEN m.containers END COLLATE "C")
                   OVER (PARTITION BY m.npi, m.building_key) AS ctr_indep_min,
               MAX(CASE WHEN m.is_indep AND m.containers <> '' THEN m.containers END COLLATE "C")
                   OVER (PARTITION BY m.npi, m.building_key) AS ctr_indep_max,
               SUM(m.ten_pair_first) OVER (PARTITION BY m.npi, m.building_key) AS ten_tot,
               SUM(m.ten_pair_first) OVER (PARTITION BY m.npi, m.building_key, m.tenants_cmp) AS ten_same_v,
               SUM(m.ten_pair_first) OVER (PARTITION BY m.npi, m.building_key, m.sole_parent) AS ten_same_p,
               SUM(m.ctr_pair_first) OVER (PARTITION BY m.npi, m.building_key) AS ctr_tot,
               SUM(m.ctr_pair_first) OVER (PARTITION BY m.npi, m.building_key, m.containers) AS ctr_same_v,
               SUM(m.ctr_pair_first) OVER (PARTITION BY m.npi, m.building_key, m.sole_parent) AS ctr_same_p
          FROM site_office_pair_marks AS m
    ),"""


def suite_conflict_ctes_sql() -> str:
    """Build zero-join O(N log N) window-function per-site subpremise conflict and LOO pivotal-parent CTEs."""
    return (
        _site_offices_ctes_sql()
        + _suite_window_ctes_sql()
        + """
    suite_conflict_decisions AS MATERIALIZED (
        SELECT a.npi, a.building_key, a.address_key,
               (cardinality(a.pos_parents) = 0) AS should_dampen,
               a.sole_parent AS suite_pivotal_parent
          FROM site_office_windowed AS a
         WHERE NOT a.has_exact_anchor
           AND cardinality(a.pos_parents) <= 1
           AND (a.containers <> '' OR a.tenants_cmp <> '')
           AND (
               (cardinality(a.pos_parents) = 0 AND (
                   (a.tenants_cmp <> '' AND a.ten_sup_min IS NOT NULL
                    AND (a.ten_sup_min <> a.tenants_cmp OR a.ten_sup_max <> a.tenants_cmp))
                   OR (a.containers <> '' AND a.ctr_sup_min IS NOT NULL
                       AND (a.ctr_sup_min <> a.containers OR a.ctr_sup_max <> a.containers))
               ))
               OR (a.sole_parent IS NOT NULL AND (
                   (a.tenants_cmp <> '' AND (
                       (a.ten_indep_min IS NOT NULL
                        AND (a.ten_indep_min <> a.tenants_cmp OR a.ten_indep_max <> a.tenants_cmp))
                       OR (a.ten_tot - a.ten_same_v - a.ten_same_p + 1) > 0
                   ))
                   OR (a.containers <> '' AND (
                       (a.ctr_indep_min IS NOT NULL
                        AND (a.ctr_indep_min <> a.containers OR a.ctr_indep_max <> a.containers))
                       OR (a.ctr_tot - a.ctr_same_v - a.ctr_same_p + 1) > 0
                   ))
               ))
           )
    ),"""
    )


def _sig_parts_lateral_sql(sig_expr: str, alias: str) -> str:
    return (
        "CROSS JOIN LATERAL (SELECT "
        f"split_part({sig_expr}, '|', 1) AS hs, split_part({sig_expr}, '|', 2) AS pre, "
        f"split_part({sig_expr}, '|', 3) AS post, split_part({sig_expr}, '|', 4) AS core, "
        f"split_part({sig_expr}, '|', 5) AS sfx) AS {alias}"
    )


def hospital_sites_cte_sql(
    db_schema: str,
    hospital_table: str | None,
    alias_table: str | None,
) -> tuple[str, str, str]:
    """Return set-based ``(cte_sql, join_sql, expr_sql)`` for signature-compatible hospital sites (no SubPlan)."""
    if not hospital_table:
        return "", "", "false"
    compat_pred = compat_compatible_sql("hp", "rp")
    sites_sub = "(SELECT DISTINCT npi, building_key, base_building_key, resolved_sig FROM stage_rows WHERE NOT is_mail)"
    direct_arm = (
        f"SELECT sr.npi, sr.building_key, sr.resolved_sig FROM {sites_sub} AS sr "
        f"JOIN {db_schema}.{hospital_table} AS hosp ON hosp.building_key = sr.base_building_key "
        f"{_sig_parts_lateral_sql('hosp.compat_sig', 'hp')} "
        f"{_sig_parts_lateral_sql('sr.resolved_sig', 'rp')} "
        f"WHERE hosp.compat_sig = '' OR sr.resolved_sig = '' OR ({compat_pred})"
    )
    if alias_table:
        alias_sig = alias_compat_sig_sql("ah.compat_sig", "a.legacy_key", "a.building_key")
        alias_compat_pred = compat_compatible_sql("ahp", "rp")
        alias_arm = (
            f"SELECT sr.npi, sr.building_key, sr.resolved_sig FROM {sites_sub} AS sr "
            f"JOIN {db_schema}.{alias_table} AS a ON a.npi = sr.npi AND a.building_key = sr.base_building_key "
            f"JOIN {db_schema}.{hospital_table} AS ah ON ah.building_key = a.legacy_key "
            f"CROSS JOIN LATERAL (SELECT {alias_sig} AS sig) AS ahs "
            f"{_sig_parts_lateral_sql('ahs.sig', 'ahp')} "
            f"{_sig_parts_lateral_sql('sr.resolved_sig', 'rp')} "
            f"WHERE ahs.sig = '' OR sr.resolved_sig = '' OR ({alias_compat_pred})"
        )
        body = f"{direct_arm} UNION {alias_arm}"
    else:
        body = f"SELECT DISTINCT npi, building_key, resolved_sig FROM ({direct_arm}) AS h"
    cte_sql = f"\n    stage_hospital_sites AS ({body}),"
    join_sql = (
        "\n          LEFT JOIN stage_hospital_sites AS shs "
        "ON NOT sr.is_mail AND shs.npi = sr.npi AND shs.building_key = sr.building_key "
        "AND shs.resolved_sig = sr.resolved_sig"
    )
    return cte_sql, join_sql, "(shs.building_key IS NOT NULL)"


def hospital_exists_sql(
    db_schema: str,
    hospital_table: str | None,
    alias_table: str | None,
) -> str:
    """Return a row-level signature-compatible hospital facility boolean expression."""
    if not hospital_table:
        return "false"
    compat_pred = compat_compatible_sql("hp", "rp")
    direct_exists = (
        f"EXISTS (SELECT 1 FROM {db_schema}.{hospital_table} AS hosp "
        f"{_sig_parts_lateral_sql('hosp.compat_sig', 'hp')} "
        f"{_sig_parts_lateral_sql('sr.resolved_sig', 'rp')} "
        "WHERE hosp.building_key = sr.base_building_key "
        f"AND (hosp.compat_sig = '' OR sr.resolved_sig = '' OR ({compat_pred})))"
    )
    if not alias_table:
        return f"({direct_exists})"
    alias_sig = alias_compat_sig_sql("ah.compat_sig", "a.legacy_key", "a.building_key")
    alias_compat_pred = compat_compatible_sql("ahp", "rp")
    alias_exists = (
        f"EXISTS (SELECT 1 FROM {db_schema}.{alias_table} AS a "
        f"JOIN {db_schema}.{hospital_table} AS ah ON ah.building_key = a.legacy_key "
        f"CROSS JOIN LATERAL (SELECT {alias_sig} AS sig) AS ahs "
        f"{_sig_parts_lateral_sql('ahs.sig', 'ahp')} "
        f"{_sig_parts_lateral_sql('sr.resolved_sig', 'rp')} "
        "WHERE a.npi = sr.npi AND a.building_key = sr.base_building_key "
        f"AND (ahs.sig = '' OR sr.resolved_sig = '' OR ({alias_compat_pred})))"
    )
    return f"({direct_exists} OR {alias_exists})"
