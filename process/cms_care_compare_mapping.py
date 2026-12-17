# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Set-based CCN-to-NPI and hospital-price-to-CCN crosswalk materializers for Care Compare."""

from __future__ import annotations

import asyncio
import datetime as dt
import logging
import re
import uuid
from typing import Any

from sqlalchemy import text

logger = logging.getLogger(__name__)

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_ESRD_TAXONOMY_CODES = ("261QE0700X",)
_SWAP_LOCK_TIMEOUT = "500ms"
_SWAP_MAX_ATTEMPTS = 8
_SWAP_RETRY_DELAY_SECONDS = 0.25


def _validate_ident(name: str) -> str:
    cleaned = (name or "").strip()
    if not _IDENTIFIER_RE.fullmatch(cleaned):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return cleaned


def _q(name: str) -> str:
    return f'"{_validate_ident(name)}"'


def _qt(schema: str, table: str) -> str:
    return f"{_q(schema)}.{_q(table)}"


def _norm_ccn_sql(expr: str) -> str:
    """SQL expression normalizing CMS CCN strings while zero-padding numeric CCNs < 6 chars."""
    alnum = f"regexp_replace(UPPER(COALESCE({expr}, '')), '[^A-Z0-9]', '', 'g')"
    return (
        f"CASE WHEN {alnum} = '' THEN NULL "
        f"WHEN {alnum} ~ '^[0-9]+$' AND length({alnum}) < 6 THEN lpad({alnum}, 6, '0') "
        f"ELSE left({alnum}, 32) END"
    )


def _norm_text_sql(expr: str) -> str:
    return f"regexp_replace(LOWER(COALESCE({expr}, '')), '[^a-z0-9]+', '', 'g')"


def _zip5_sql(expr: str) -> str:
    digits = f"regexp_replace(COALESCE({expr}, ''), '[^0-9]', '', 'g')"
    return f"CASE WHEN length({digits}) >= 5 THEN left({digits}, 5) ELSE NULL END"


def _street_boundary_match_sql(needle_expr: str, haystack_expr: str) -> str:
    """Match street address tokens at word boundaries so '12 main st' never matches '112 main st'."""
    norm_needle = f"BTRIM(regexp_replace(LOWER(COALESCE({needle_expr}, '')), '[^a-z0-9]+', ' ', 'g'))"
    norm_hay = f"BTRIM(regexp_replace(LOWER(COALESCE({haystack_expr}, '')), '[^a-z0-9]+', ' ', 'g'))"
    return f"({norm_needle} <> '' AND (' ' || {norm_hay} || ' ') LIKE ('% ' || {norm_needle} || ' %'))"


async def _has_table(conn: Any, db_schema: str, table_name: str) -> bool:
    return bool(
        await conn.scalar(
            text("SELECT to_regclass(:rel) IS NOT NULL"),
            rel=_qt(db_schema, table_name),
        )
    )


async def _exec(conn: Any, sql: str) -> int:
    result = await conn.status(sql)
    try:
        return int(result or 0)
    except TypeError, ValueError:
        return 0


async def _insert_asc_source_npi_links(conn: Any, fac: str, dst: str) -> int:
    return await _exec(
        conn,
        f"""
        INSERT INTO {dst} (facility_type, medicare_ccn, npi, match_method, match_confidence, is_primary, evidence, updated_at)
        SELECT f.facility_type, f.medicare_ccn, f.source_npi,
               'asc_source_npi', 1.0, false,
               jsonb_build_object('source', 'cms_asc_quality', 'dataset_id', f.source_dataset_id),
               now()
          FROM {fac} AS f
         WHERE f.facility_type = 'asc'
           AND f.source_npi IS NOT NULL
           AND f.source_npi > 0
        ON CONFLICT (facility_type, medicare_ccn, npi) DO NOTHING;
        """,
    )


async def _insert_pecos_enrollment_npi_links(
    conn: Any,
    schema: str,
    fac: str,
    dst: str,
    *,
    has_additional_npi: bool,
) -> dict[str, int]:
    counts_by_tier: dict[str, int] = {}
    add_npi = _qt(schema, "provider_enrollment_ffs_additional_npi")
    pecos_specs = (
        ("hospital", "provider_enrollment_hospital", "pecos_hospital", True),
        ("nursing_home", "provider_enrollment_snf", "pecos_snf", False),
        ("home_health", "provider_enrollment_hha", "pecos_hha", False),
    )
    for fac_type, table_name, key_prefix, has_cah_ccn in pecos_specs:
        if not await _has_table(conn, schema, table_name):
            continue
        src = _qt(schema, table_name)
        ccn_match = (
            f"({_norm_ccn_sql('p.ccn')} = f.medicare_ccn OR {_norm_ccn_sql('p.cah_or_hospital_ccn')} = f.medicare_ccn)"
            if has_cah_ccn
            else f"{_norm_ccn_sql('p.ccn')} = f.medicare_ccn"
        )
        counts_by_tier[f"{key_prefix}_ccn"] = await _exec(
            conn,
            f"""
            INSERT INTO {dst} (facility_type, medicare_ccn, npi, match_method, match_confidence, is_primary, evidence, updated_at)
            SELECT DISTINCT f.facility_type, f.medicare_ccn, p.npi::bigint,
                   '{key_prefix}_ccn', 0.99, false,
                   jsonb_build_object('source', '{table_name}', 'matched_on', 'ccn'),
                   now()
              FROM {fac} AS f
              JOIN {src} AS p ON p.npi IS NOT NULL AND p.npi > 0 AND {ccn_match}
             WHERE f.facility_type = '{fac_type}'
            ON CONFLICT (facility_type, medicare_ccn, npi) DO NOTHING;
            """,
        )
        if has_additional_npi:
            counts_by_tier[f"{key_prefix}_additional_npi"] = await _exec(
                conn,
                f"""
                INSERT INTO {dst} (facility_type, medicare_ccn, npi, match_method, match_confidence, is_primary, evidence, updated_at)
                SELECT DISTINCT f.facility_type, f.medicare_ccn, a.additional_npi::bigint,
                       '{key_prefix}_additional_npi', 0.96, false,
                       jsonb_build_object('source', 'provider_enrollment_ffs_additional_npi', 'via', '{table_name}'),
                       now()
                  FROM {fac} AS f
                  JOIN {src} AS p ON {ccn_match}
                  JOIN {add_npi} AS a
                    ON a.enrollment_id = p.enrollment_id AND a.additional_npi IS NOT NULL AND a.additional_npi > 0
                 WHERE f.facility_type = '{fac_type}'
                ON CONFLICT (facility_type, medicare_ccn, npi) DO NOTHING;
                """,
            )
    return counts_by_tier


async def _insert_facility_anchor_npi_links(conn: Any, schema: str, fac: str, dst: str) -> dict[str, int]:
    counts_by_tier: dict[str, int] = {}
    if await _has_table(conn, schema, "facility_anchor_npi_override"):
        ovr = _qt(schema, "facility_anchor_npi_override")
        counts_by_tier["facility_anchor_override"] = await _exec(
            conn,
            f"""
            INSERT INTO {dst} (facility_type, medicare_ccn, npi, match_method, match_confidence, is_primary, evidence, updated_at)
            SELECT DISTINCT f.facility_type, f.medicare_ccn, o.npi::bigint,
                   'facility_anchor_override', COALESCE(o.confidence, 0.99), false,
                   jsonb_build_object('source', 'facility_anchor_npi_override', 'override_method', COALESCE(o.method, 'approved')),
                   now()
              FROM {fac} AS f
              JOIN {ovr} AS o
                ON {_norm_ccn_sql("o.facility_anchor_id")} = f.medicare_ccn
               AND o.npi IS NOT NULL AND o.npi > 0
               AND LOWER(COALESCE(o.status, '')) = 'approved'
             WHERE f.facility_type = 'hospital'
            ON CONFLICT (facility_type, medicare_ccn, npi) DO NOTHING;
            """,
        )
    if await _has_table(conn, schema, "facility_anchor_npi_candidate"):
        cand = _qt(schema, "facility_anchor_npi_candidate")
        counts_by_tier["facility_anchor_candidate"] = await _exec(
            conn,
            f"""
            INSERT INTO {dst} (facility_type, medicare_ccn, npi, match_method, match_confidence, is_primary, evidence, updated_at)
            SELECT DISTINCT f.facility_type, f.medicare_ccn, c.candidate_npi::bigint,
                   'facility_anchor_candidate', LEAST(GREATEST(COALESCE(c.match_confidence, 0.92), 0.5), 0.95), false,
                   jsonb_build_object(
                       'source', 'facility_anchor_npi_candidate',
                       'candidate_method', c.candidate_method,
                       'review_status', c.review_status
                   ),
                   now()
              FROM {fac} AS f
              JOIN {cand} AS c
                ON {_norm_ccn_sql("c.facility_anchor_id")} = f.medicare_ccn
               AND c.candidate_npi IS NOT NULL AND c.candidate_npi > 0
               AND (
                   LOWER(COALESCE(c.review_status, '')) = 'approved'
                   OR (
                       LOWER(COALESCE(c.candidate_status, '')) = 'resolved'
                       AND c.candidate_rank = 1
                       AND COALESCE(c.match_confidence, 0.0) >= 0.85
                   )
               )
             WHERE f.facility_type = 'hospital'
            ON CONFLICT (facility_type, medicare_ccn, npi) DO NOTHING;
            """,
        )
    return counts_by_tier


async def _insert_nppes_other_identifier_links(conn: Any, schema: str, fac: str, dst: str) -> int:
    if not (await _has_table(conn, schema, "npi") and await _has_table(conn, schema, "npi_other_identifier")):
        return 0
    npi_tbl = _qt(schema, "npi")
    oi_tbl = _qt(schema, "npi_other_identifier")
    return await _exec(
        conn,
        f"""
        INSERT INTO {dst} (facility_type, medicare_ccn, npi, match_method, match_confidence, is_primary, evidence, updated_at)
        SELECT DISTINCT f.facility_type, f.medicare_ccn, oi.npi::bigint,
               'nppes_other_identifier_ccn', 0.90, false,
               jsonb_build_object(
                   'source', 'npi_other_identifier',
                   'type_code', oi.other_provider_identifier_type_code,
                   'issuer', oi.other_provider_identifier_issuer
               ),
               now()
          FROM {fac} AS f
          JOIN {oi_tbl} AS oi
            ON oi.npi IS NOT NULL AND oi.npi > 0
           AND TRIM(COALESCE(oi.other_provider_identifier_type_code, '')) = '06'
           AND {_norm_ccn_sql("oi.other_provider_identifier")} = f.medicare_ccn
           AND (
               COALESCE(oi.other_provider_identifier_state, '') = ''
               OR UPPER(oi.other_provider_identifier_state) = UPPER(COALESCE(f.state, ''))
           )
          JOIN {npi_tbl} AS n ON n.npi = oi.npi AND n.entity_type_code = 2
        ON CONFLICT (facility_type, medicare_ccn, npi) DO NOTHING;
        """,
    )


async def _insert_dialysis_esrd_address_links(
    conn: Any, fac: str, dst: str, npi_tbl: str, addr_tbl: str, tax_tbl: str, esrd_list: str
) -> int:
    return await _exec(
        conn,
        f"""
        WITH unmatched_dialysis AS (
            SELECT f.facility_type, f.medicare_ccn, f.state, f.zip_code,
                   {_norm_text_sql("f.address_line1")} AS norm_addr
              FROM {fac} AS f
             WHERE f.facility_type = 'dialysis'
               AND f.state IS NOT NULL AND f.zip_code IS NOT NULL
               AND {_norm_text_sql("f.address_line1")} <> ''
               AND NOT EXISTS (
                   SELECT 1 FROM {dst} AS existing
                    WHERE existing.facility_type = f.facility_type AND existing.medicare_ccn = f.medicare_ccn
               )
        ),
        esrd_npi_addr AS (
            SELECT DISTINCT n.npi::bigint AS npi,
                   UPPER(COALESCE(a.state_name, '')) AS state_code,
                   {_zip5_sql("a.postal_code")} AS zip5,
                   {_norm_text_sql("a.first_line")} AS norm_addr
              FROM {npi_tbl} AS n
              JOIN {tax_tbl} AS nt ON nt.npi = n.npi AND nt.healthcare_provider_taxonomy_code IN ({esrd_list})
              JOIN {addr_tbl} AS a ON a.npi = n.npi
             WHERE n.entity_type_code = 2 AND {_norm_text_sql("a.first_line")} <> ''
        ),
        matched AS (
            SELECT u.facility_type, u.medicare_ccn, e.npi,
                   COUNT(*) OVER (PARTITION BY u.medicare_ccn) AS candidate_count
              FROM unmatched_dialysis AS u
              JOIN esrd_npi_addr AS e
                ON e.state_code = u.state AND e.zip5 = u.zip_code AND e.norm_addr = u.norm_addr
        )
        INSERT INTO {dst} (facility_type, medicare_ccn, npi, match_method, match_confidence, is_primary, evidence, updated_at)
        SELECT m.facility_type, m.medicare_ccn, m.npi, 'dialysis_nppes_taxonomy_address',
               CASE WHEN m.candidate_count = 1 THEN 0.85 ELSE 0.72 END, false,
               jsonb_build_object(
                   'source', 'npi_taxonomy_address', 'taxonomy', '261QE0700X',
                   'matched_on', 'state_zip_street', 'candidate_count', m.candidate_count
               ),
               now()
          FROM matched AS m
         WHERE m.candidate_count <= 3
        ON CONFLICT (facility_type, medicare_ccn, npi) DO NOTHING;
        """,
    )


async def _insert_dialysis_esrd_name_links(
    conn: Any, fac: str, dst: str, npi_tbl: str, addr_tbl: str, tax_tbl: str, esrd_list: str
) -> int:
    return await _exec(
        conn,
        f"""
        WITH unmatched_dialysis AS (
            SELECT f.facility_type, f.medicare_ccn, f.state, f.zip_code,
                   {_norm_text_sql("f.facility_name")} AS norm_name
              FROM {fac} AS f
             WHERE f.facility_type = 'dialysis'
               AND f.state IS NOT NULL AND f.zip_code IS NOT NULL
               AND {_norm_text_sql("f.facility_name")} <> ''
               AND NOT EXISTS (
                   SELECT 1 FROM {dst} AS existing
                    WHERE existing.facility_type = f.facility_type AND existing.medicare_ccn = f.medicare_ccn
               )
        ),
        esrd_npi_name AS (
            SELECT DISTINCT n.npi::bigint AS npi,
                   UPPER(COALESCE(a.state_name, '')) AS state_code,
                   {_zip5_sql("a.postal_code")} AS zip5,
                   {_norm_text_sql("n.provider_organization_name")} AS norm_org_name,
                   {_norm_text_sql("n.provider_other_organization_name")} AS norm_other_name
              FROM {npi_tbl} AS n
              JOIN {tax_tbl} AS nt ON nt.npi = n.npi AND nt.healthcare_provider_taxonomy_code IN ({esrd_list})
              JOIN {addr_tbl} AS a ON a.npi = n.npi
             WHERE n.entity_type_code = 2
        ),
        matched AS (
            SELECT u.facility_type, u.medicare_ccn, e.npi,
                   COUNT(*) OVER (PARTITION BY u.medicare_ccn) AS candidate_count
              FROM unmatched_dialysis AS u
              JOIN esrd_npi_name AS e
                ON e.state_code = u.state AND e.zip5 = u.zip_code
               AND (e.norm_org_name = u.norm_name OR e.norm_other_name = u.norm_name)
        )
        INSERT INTO {dst} (facility_type, medicare_ccn, npi, match_method, match_confidence, is_primary, evidence, updated_at)
        SELECT m.facility_type, m.medicare_ccn, m.npi, 'dialysis_nppes_taxonomy_name_zip', 0.78, false,
               jsonb_build_object(
                   'source', 'npi_taxonomy_name_zip', 'taxonomy', '261QE0700X',
                   'matched_on', 'state_zip_name', 'candidate_count', m.candidate_count
               ),
               now()
          FROM matched AS m
         WHERE m.candidate_count = 1
        ON CONFLICT (facility_type, medicare_ccn, npi) DO NOTHING;
        """,
    )


async def _mark_primary_npi_links(conn: Any, dst: str) -> None:
    await _exec(
        conn,
        f"""
        WITH ranked AS (
            SELECT facility_type, medicare_ccn, npi,
                   ROW_NUMBER() OVER (
                       PARTITION BY facility_type, medicare_ccn
                       ORDER BY match_confidence DESC, npi ASC
                   ) AS rn
              FROM {dst}
        )
        UPDATE {dst} AS target
           SET is_primary = (ranked.rn = 1)
          FROM ranked
         WHERE target.facility_type = ranked.facility_type
           AND target.medicare_ccn = ranked.medicare_ccn
           AND target.npi = ranked.npi;
        """,
    )


async def materialize_npi_links(
    conn: Any,
    db_schema: str,
    facility_stage: str,
    npi_link_stage: str,
) -> dict[str, int]:
    """Populate staged cms_care_compare_npi_link across all 5 facility types."""
    schema = _validate_ident(db_schema)
    fac = _qt(schema, facility_stage)
    dst = _qt(schema, npi_link_stage)
    counts_by_tier: dict[str, int] = {
        "asc_source_npi": await _insert_asc_source_npi_links(conn, fac, dst),
    }
    has_additional_npi = await _has_table(conn, schema, "provider_enrollment_ffs_additional_npi")
    counts_by_tier.update(
        await _insert_pecos_enrollment_npi_links(conn, schema, fac, dst, has_additional_npi=has_additional_npi)
    )
    counts_by_tier.update(await _insert_facility_anchor_npi_links(conn, schema, fac, dst))
    nppes_oi_count = await _insert_nppes_other_identifier_links(conn, schema, fac, dst)
    if nppes_oi_count:
        counts_by_tier["nppes_other_identifier_ccn"] = nppes_oi_count
    if (
        await _has_table(conn, schema, "npi")
        and await _has_table(conn, schema, "npi_address")
        and await _has_table(conn, schema, "npi_taxonomy")
    ):
        npi_tbl = _qt(schema, "npi")
        addr_tbl = _qt(schema, "npi_address")
        tax_tbl = _qt(schema, "npi_taxonomy")
        esrd_list = ", ".join(f"'{code}'" for code in _ESRD_TAXONOMY_CODES)
        counts_by_tier["dialysis_nppes_taxonomy_address"] = await _insert_dialysis_esrd_address_links(
            conn, fac, dst, npi_tbl, addr_tbl, tax_tbl, esrd_list
        )
        counts_by_tier["dialysis_nppes_taxonomy_name_zip"] = await _insert_dialysis_esrd_name_links(
            conn, fac, dst, npi_tbl, addr_tbl, tax_tbl, esrd_list
        )
    await _mark_primary_npi_links(conn, dst)
    return counts_by_tier


async def _insert_hp_anchor_id_links(conn: Any, hp_hosp: str, fac: str, dst: str) -> int:
    return await _exec(
        conn,
        f"""
        INSERT INTO {dst} (
            hospital_id, medicare_ccn, facility_type, match_method,
            match_confidence, is_primary, matched_npi, evidence, updated_at
        )
        SELECT h.hospital_id, f.medicare_ccn, 'hospital', 'facility_anchor_id',
               1.0, true, NULL,
               jsonb_build_object('source', 'hospital_price_hospital.facility_anchor_id'),
               now()
          FROM {hp_hosp} AS h
          JOIN {fac} AS f
            ON f.facility_type = 'hospital'
           AND {_norm_ccn_sql("h.facility_anchor_id")} = f.medicare_ccn
         WHERE h.facility_anchor_id IS NOT NULL
        ON CONFLICT (hospital_id, medicare_ccn) DO NOTHING;
        """,
    )


async def _insert_hp_unique_npi_links(conn: Any, hp_cur: str, hp_npi: str, npi_link: str, dst: str) -> int:
    return await _exec(
        conn,
        f"""
        WITH candidate_ccns AS (
            SELECT c.hospital_id, nl.medicare_ccn,
                   MAX(nl.match_confidence) AS max_npi_conf,
                   MIN(nl.npi) AS sample_npi
              FROM {hp_cur} AS c
              JOIN {hp_npi} AS hn ON hn.hospital_id = c.hospital_id AND hn.version_id = c.version_id
              JOIN {npi_link} AS nl ON nl.facility_type = 'hospital' AND nl.npi = hn.npi::bigint
             WHERE c.version_id IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM {dst} AS existing WHERE existing.hospital_id = c.hospital_id)
             GROUP BY c.hospital_id, nl.medicare_ccn
        ),
        ccn_counts AS (
            SELECT hospital_id, COUNT(*) AS distinct_ccns FROM candidate_ccns GROUP BY hospital_id
        )
        INSERT INTO {dst} (
            hospital_id, medicare_ccn, facility_type, match_method,
            match_confidence, is_primary, matched_npi, evidence, updated_at
        )
        SELECT cc.hospital_id, cc.medicare_ccn, 'hospital', 'mrf_header_npi_unique',
               LEAST(0.98, cc.max_npi_conf), true, cc.sample_npi,
               jsonb_build_object('source', 'hospital_price_hospital_npi', 'distinct_ccns', 1),
               now()
          FROM candidate_ccns AS cc
          JOIN ccn_counts AS cnt ON cnt.hospital_id = cc.hospital_id AND cnt.distinct_ccns = 1
        ON CONFLICT (hospital_id, medicare_ccn) DO NOTHING;
        """,
    )


async def _insert_hp_disambiguated_npi_links(conn: Any, schema: str, fac: str, npi_link: str, dst: str) -> int:
    """Disambiguate multi-campus MRF header NPIs to one Care Compare CCN via bound location evidence."""
    hp_cur, hp_hosp = _qt(schema, "hospital_price_current"), _qt(schema, "hospital_price_hospital")
    hp_npi = _qt(schema, "hospital_price_hospital_npi")
    hp_vh, hp_vloc = _qt(schema, "hospital_price_version_hospital"), _qt(schema, "hospital_price_version_location")
    score_expr = (
        f"CASE WHEN f.zip_code IS NOT NULL AND COALESCE(loc.hospital_address, '') LIKE '%' || f.zip_code || '%' "
        f"THEN 4 ELSE 0 END "
        f"+ CASE WHEN f.city IS NOT NULL AND f.city <> '' "
        f"AND LOWER(COALESCE(loc.hospital_address, '')) LIKE '%' || LOWER(f.city) || '%' THEN 2 ELSE 0 END "
        f"+ CASE WHEN {_norm_text_sql('f.facility_name')} <> '' "
        f"AND {_norm_text_sql('loc.location_name')} = {_norm_text_sql('f.facility_name')} THEN 5 ELSE 0 END "
        f"+ CASE WHEN {_norm_text_sql('f.facility_name')} <> '' "
        f"AND {_norm_text_sql('h.name')} = {_norm_text_sql('f.facility_name')} THEN 3 ELSE 0 END "
        f"+ CASE WHEN {_street_boundary_match_sql('f.address_line1', 'loc.hospital_address')} "
        f"THEN 10 ELSE 0 END"
    )
    return await _exec(
        conn,
        f"""
        WITH multi_candidates AS (
            SELECT c.hospital_id, nl.medicare_ccn, MIN(nl.npi) AS sample_npi, ({score_expr}) AS disambig_score
              FROM {hp_cur} AS c
              JOIN {hp_hosp} AS h ON h.hospital_id = c.hospital_id
              JOIN {hp_npi} AS hn ON hn.hospital_id = c.hospital_id AND hn.version_id = c.version_id
              JOIN {npi_link} AS nl ON nl.facility_type = 'hospital' AND nl.npi = hn.npi::bigint
              JOIN {fac} AS f ON f.facility_type = 'hospital' AND f.medicare_ccn = nl.medicare_ccn
              LEFT JOIN {hp_vh} AS vh ON vh.version_id = c.version_id AND vh.hospital_id = c.hospital_id
              LEFT JOIN {hp_vloc} AS loc ON loc.version_id = vh.version_id AND loc.location_ordinal = vh.source_location_ordinal
             WHERE c.version_id IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM {dst} AS existing WHERE existing.hospital_id = c.hospital_id)
             GROUP BY c.hospital_id, h.name, loc.location_name, loc.hospital_address,
                      nl.medicare_ccn, f.facility_name, f.city, f.state, f.zip_code, f.address_line1
        ),
        scored AS (
            SELECT *, MAX(disambig_score) OVER (PARTITION BY hospital_id) AS top_score
              FROM multi_candidates WHERE disambig_score >= 4
        ),
        winners AS (
            SELECT *, COUNT(*) OVER (PARTITION BY hospital_id) AS winner_count
              FROM scored WHERE disambig_score = top_score
        )
        INSERT INTO {dst} (
            hospital_id, medicare_ccn, facility_type, match_method,
            match_confidence, is_primary, matched_npi, evidence, updated_at
        )
        SELECT w.hospital_id, w.medicare_ccn, 'hospital',
               'mrf_header_npi_location_disambiguated', 0.94, true, w.sample_npi,
               jsonb_build_object('source', 'hospital_price_hospital_npi+location', 'disambig_score', w.disambig_score),
               now()
          FROM winners AS w WHERE w.winner_count = 1
        ON CONFLICT (hospital_id, medicare_ccn) DO NOTHING;
        """,
    )


async def _insert_hp_location_address_links(conn: Any, schema: str, fac: str, dst: str) -> int:
    hp_cur = _qt(schema, "hospital_price_current")
    hp_hosp = _qt(schema, "hospital_price_hospital")
    hp_vh = _qt(schema, "hospital_price_version_hospital")
    hp_vloc = _qt(schema, "hospital_price_version_location")
    return await _exec(
        conn,
        f"""
        WITH bound_locations AS (
            SELECT c.hospital_id, loc.hospital_address,
                   (regexp_match(COALESCE(loc.hospital_address, ''), '([0-9]{{5}})(?:-[0-9]{{4}})?\\s*$'))[1] AS zip5
              FROM {hp_cur} AS c
              JOIN {hp_hosp} AS h ON h.hospital_id = c.hospital_id
              JOIN {hp_vh} AS vh ON vh.version_id = c.version_id AND vh.hospital_id = c.hospital_id
              JOIN {hp_vloc} AS loc ON loc.version_id = vh.version_id AND loc.location_ordinal = vh.source_location_ordinal
             WHERE c.version_id IS NOT NULL AND loc.hospital_address IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM {dst} AS existing WHERE existing.hospital_id = c.hospital_id)
        ),
        matched AS (
            SELECT bl.hospital_id, f.medicare_ccn,
                   COUNT(*) OVER (PARTITION BY bl.hospital_id) AS candidate_count
              FROM bound_locations AS bl
              JOIN {fac} AS f
                ON f.facility_type = 'hospital' AND bl.zip5 IS NOT NULL AND f.zip_code = bl.zip5
               AND {_street_boundary_match_sql("f.address_line1", "bl.hospital_address")}
        )
        INSERT INTO {dst} (
            hospital_id, medicare_ccn, facility_type, match_method,
            match_confidence, is_primary, matched_npi, evidence, updated_at
        )
        SELECT m.hospital_id, m.medicare_ccn, 'hospital', 'location_address_zip', 0.88, true, NULL,
               jsonb_build_object('source', 'hospital_price_version_location', 'matched_on', 'street_zip'),
               now()
          FROM matched AS m WHERE m.candidate_count = 1
        ON CONFLICT (hospital_id, medicare_ccn) DO NOTHING;
        """,
    )


async def _insert_hp_name_state_zip_links(
    conn: Any, schema: str, fac: str, dst: str, *, has_version_license: bool
) -> int:
    hp_cur = _qt(schema, "hospital_price_current")
    hp_hosp = _qt(schema, "hospital_price_hospital")
    hp_vh = _qt(schema, "hospital_price_version_hospital")
    hp_vloc = _qt(schema, "hospital_price_version_location")
    license_cte = (
        f"""
        hospital_license_state AS (
            SELECT c.hospital_id, MIN(lic.state) AS only_state
              FROM {hp_cur} AS c
              JOIN {_qt(schema, "hospital_price_version_license")} AS lic ON lic.version_id = c.version_id
             WHERE c.version_id IS NOT NULL
             GROUP BY c.hospital_id HAVING COUNT(DISTINCT lic.state) = 1
        )
        """
        if has_version_license
        else "hospital_license_state AS (SELECT NULL::varchar(64) AS hospital_id, NULL::varchar(2) AS only_state WHERE FALSE)"
    )
    return await _exec(
        conn,
        f"""
        WITH {license_cte},
        unmatched_hosp AS (
            SELECT h.hospital_id,
                   {_norm_text_sql("h.name")} AS norm_reg_name,
                   {_norm_text_sql("loc.location_name")} AS norm_loc_name,
                   (regexp_match(COALESCE(loc.hospital_address, ''), '([0-9]{{5}})(?:-[0-9]{{4}})?\\s*$'))[1] AS zip5,
                   ls.only_state
              FROM {hp_hosp} AS h
              LEFT JOIN {hp_cur} AS c ON c.hospital_id = h.hospital_id
              LEFT JOIN {hp_vh} AS vh ON vh.version_id = c.version_id AND vh.hospital_id = h.hospital_id
              LEFT JOIN {hp_vloc} AS loc ON loc.version_id = vh.version_id AND loc.location_ordinal = vh.source_location_ordinal
              LEFT JOIN hospital_license_state AS ls ON ls.hospital_id = h.hospital_id
             WHERE NOT EXISTS (SELECT 1 FROM {dst} AS existing WHERE existing.hospital_id = h.hospital_id)
        ),
        matched AS (
            SELECT u.hospital_id, f.medicare_ccn,
                   COUNT(*) OVER (PARTITION BY u.hospital_id) AS candidate_count
              FROM unmatched_hosp AS u
              JOIN {fac} AS f
                ON f.facility_type = 'hospital' AND {_norm_text_sql("f.facility_name")} <> ''
               AND (u.norm_reg_name = {_norm_text_sql("f.facility_name")}
                    OR (u.norm_loc_name <> '' AND u.norm_loc_name = {_norm_text_sql("f.facility_name")}))
               AND ((u.zip5 IS NOT NULL AND f.zip_code = u.zip5)
                    OR (u.zip5 IS NULL AND u.only_state IS NOT NULL AND f.state = u.only_state))
        )
        INSERT INTO {dst} (
            hospital_id, medicare_ccn, facility_type, match_method,
            match_confidence, is_primary, matched_npi, evidence, updated_at
        )
        SELECT m.hospital_id, m.medicare_ccn, 'hospital', 'name_state_zip', 0.82, true, NULL,
               jsonb_build_object('source', 'hospital_price_hospital', 'matched_on', 'name_state_or_zip'),
               now()
          FROM matched AS m WHERE m.candidate_count = 1
        ON CONFLICT (hospital_id, medicare_ccn) DO NOTHING;
        """,
    )


async def materialize_hospital_price_links(
    conn: Any,
    db_schema: str,
    facility_stage: str,
    npi_link_stage: str,
    hp_link_stage: str,
) -> dict[str, int]:
    """Populate staged cms_care_compare_hospital_price_link mapping hospital_id -> medicare_ccn."""
    schema = _validate_ident(db_schema)
    counts_by_tier: dict[str, int] = {}
    if not await _has_table(conn, schema, "hospital_price_hospital"):
        return counts_by_tier

    fac = _qt(schema, facility_stage)
    npi_link = _qt(schema, npi_link_stage)
    dst = _qt(schema, hp_link_stage)
    hp_hosp = _qt(schema, "hospital_price_hospital")
    counts_by_tier["facility_anchor_id"] = await _insert_hp_anchor_id_links(conn, hp_hosp, fac, dst)

    has_current = await _has_table(conn, schema, "hospital_price_current")
    has_hp_npi = await _has_table(conn, schema, "hospital_price_hospital_npi")
    has_vh = await _has_table(conn, schema, "hospital_price_version_hospital")
    has_vloc = await _has_table(conn, schema, "hospital_price_version_location")
    has_vlic = await _has_table(conn, schema, "hospital_price_version_license")

    if has_current and has_hp_npi:
        hp_cur = _qt(schema, "hospital_price_current")
        hp_npi = _qt(schema, "hospital_price_hospital_npi")
        counts_by_tier["mrf_header_npi_unique"] = await _insert_hp_unique_npi_links(conn, hp_cur, hp_npi, npi_link, dst)
        if has_vh and has_vloc:
            counts_by_tier["mrf_header_npi_location_disambiguated"] = await _insert_hp_disambiguated_npi_links(
                conn, schema, fac, npi_link, dst
            )
    if has_current and has_vh and has_vloc:
        counts_by_tier["location_address_zip"] = await _insert_hp_location_address_links(conn, schema, fac, dst)
        counts_by_tier["name_state_zip"] = await _insert_hp_name_state_zip_links(
            conn, schema, fac, dst, has_version_license=has_vlic
        )
    return counts_by_tier


def _is_lock_timeout_error(exc: BaseException) -> bool:
    for candidate in (exc, getattr(exc, "orig", None), getattr(exc, "__cause__", None)):
        if candidate is None:
            continue
        code = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if code == "55P03":
            return True
    return "lock timeout" in str(exc).lower()


async def _mirror_link_stage_grants(conn: Any, schema: str, live_name: str, stage_name: str) -> None:
    grant_rows = await conn.all(
        text(
            "SELECT grantee, privilege_type, BOOL_OR(is_grantable = 'YES') AS is_grantable "
            "FROM information_schema.role_table_grants "
            "WHERE table_schema = :schema_name AND table_name = :table_name "
            "  AND grantee <> current_user AND grantee <> 'PUBLIC' "
            "GROUP BY grantee, privilege_type"
        ),
        schema_name=schema,
        table_name=live_name,
    )
    allowed_privs = {"SELECT", "INSERT", "UPDATE", "DELETE"}
    for grant_entry in grant_rows:
        mapping = getattr(grant_entry, "_mapping", grant_entry)
        priv = str(mapping["privilege_type"]).upper()
        if priv not in allowed_privs:
            continue
        grantee = _q(str(mapping["grantee"]))
        grant_opt = " WITH GRANT OPTION" if bool(mapping["is_grantable"]) else ""
        await conn.status(f"GRANT {priv} ON TABLE {_qt(schema, stage_name)} TO {grantee}{grant_opt};")


async def _read_care_compare_generation_token(conn: Any, schema: str) -> str:
    if not await _has_table(conn, schema, "cms_care_compare_source_state"):
        return ""
    entry = await conn.first(
        f"SELECT COUNT(*)::text || '|' || COALESCE(MAX(import_id), '') || '|' "
        f"|| COALESCE(MAX(published_at)::text, '') AS tok "
        f"FROM {_qt(schema, 'cms_care_compare_source_state')}"
    )
    if entry is None:
        return ""
    mapping = getattr(entry, "_mapping", entry)
    return str(mapping["tok"] if hasattr(mapping, "__getitem__") else entry[0])


async def _drop_stage_best_effort(db: Any, schema: str, stage_name: str) -> None:
    try:
        await db.status(f"DROP TABLE IF EXISTS {_qt(schema, stage_name)};")
    except Exception:
        logger.warning("Failed best-effort cleanup of relink stage table %s.%s", schema, stage_name, exc_info=True)


async def _assert_generation_unchanged(db: Any, schema: str, expected_generation: str) -> None:
    if not expected_generation:
        return
    await db.status(f"LOCK TABLE {_qt(schema, 'cms_care_compare_source_state')} IN SHARE MODE;")
    current_gen = await _read_care_compare_generation_token(db, schema)
    if current_gen != expected_generation:
        raise RuntimeError(f"Care Compare generation changed during relink ({expected_generation} -> {current_gen}).")


async def _swap_refreshed_link_table(
    db: Any,
    schema: str,
    live_name: str,
    stage_name: str,
    old_name: str,
    expected_generation: str,
) -> None:
    index_suffixes = ("idx_hospital_primary", "idx_ccn_hospital")
    for attempt in range(1, _SWAP_MAX_ATTEMPTS + 1):
        try:
            async with db.transaction():
                await db.status(f"SET LOCAL lock_timeout = '{_SWAP_LOCK_TIMEOUT}';")
                await _assert_generation_unchanged(db, schema, expected_generation)
                await db.status(f"DROP TABLE IF EXISTS {_qt(schema, old_name)};")
                await db.status(f"ALTER TABLE IF EXISTS {_qt(schema, live_name)} RENAME TO {_q(old_name)};")
                await db.status(f"ALTER TABLE {_qt(schema, stage_name)} RENAME TO {_q(live_name)};")
                for suffix in index_suffixes:
                    await db.status(f"DROP INDEX IF EXISTS {_qt(schema, f'{live_name}_{suffix}_old')};")
                    await db.status(
                        f"ALTER INDEX IF EXISTS {_qt(schema, f'{live_name}_{suffix}')} "
                        f"RENAME TO {_q(f'{live_name}_{suffix}_old')};"
                    )
                    await db.status(
                        f"ALTER INDEX IF EXISTS {_qt(schema, f'{stage_name}_{suffix}')} "
                        f"RENAME TO {_q(f'{live_name}_{suffix}')};"
                    )
            return
        except Exception as exc:
            if not _is_lock_timeout_error(exc) or attempt >= _SWAP_MAX_ATTEMPTS:
                raise
            await asyncio.sleep(_SWAP_RETRY_DELAY_SECONDS * attempt)


async def refresh_hospital_price_care_compare_links(db: Any, db_schema: str = "mrf") -> dict[str, int]:
    """Recompute hospital_price -> Care Compare CCN links into a stage table and swap non-blockingly."""
    schema = _validate_ident(db_schema)
    stage_name = f"cms_cc_hp_rel_{uuid.uuid4().hex[:10]}"
    live_name = "cms_care_compare_hospital_price_link"
    old_name = f"{live_name}_old"
    is_stage_created = False
    is_swapped = False
    try:
        async with db.acquire() as conn:
            if not await _has_table(conn, schema, "cms_care_compare_facility"):
                return {}
            expected_gen = await _read_care_compare_generation_token(conn, schema)
            await conn.status(f"DROP TABLE IF EXISTS {_qt(schema, stage_name)};")
            await conn.status(
                f"CREATE TABLE {_qt(schema, stage_name)} "
                f"(LIKE {_qt(schema, live_name)} INCLUDING CONSTRAINTS INCLUDING DEFAULTS);"
            )
            is_stage_created = True
            await conn.status(f"ALTER TABLE {_qt(schema, stage_name)} ADD PRIMARY KEY (hospital_id, medicare_ccn);")
            counts_by_tier = await materialize_hospital_price_links(
                conn, schema, "cms_care_compare_facility", "cms_care_compare_npi_link", stage_name
            )
            await conn.status(
                f"CREATE INDEX IF NOT EXISTS {_q(f'{stage_name}_idx_hospital_primary')} "
                f"ON {_qt(schema, stage_name)} (hospital_id, is_primary);"
            )
            await conn.status(
                f"CREATE INDEX IF NOT EXISTS {_q(f'{stage_name}_idx_ccn_hospital')} "
                f"ON {_qt(schema, stage_name)} (medicare_ccn, hospital_id);"
            )
            await _mirror_link_stage_grants(conn, schema, live_name, stage_name)
        await _swap_refreshed_link_table(db, schema, live_name, stage_name, old_name, expected_gen)
        is_swapped = True
    except BaseException:
        if is_stage_created and not is_swapped:
            await _drop_stage_best_effort(db, schema, stage_name)
        raise
    logger.info(
        "Refreshed Care Compare hospital-price links (%s) at %s", counts_by_tier, dt.datetime.now(dt.UTC).isoformat()
    )
    return counts_by_tier
