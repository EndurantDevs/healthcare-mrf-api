# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Dry-run inventory and bounded revocation for evidence aliases failing V2 rules."""

from __future__ import annotations

import os
from dataclasses import dataclass

from sqlalchemy import text

from db.models import db
from process.address_numeric_grid_alias_revoke import (
    ExpectedAliasRunIds,
    NumericGridAliasRevokeResult,
    revoke_numeric_grid_alias,
)
from process.address_numeric_grid_alias_support import _relation
from process.ext import address_alias_sql
from process.ext.address_canon import archive_table_name


def _resolve_alias_schema(schema: str | None) -> str:
    """Resolve the target alias schema using the same precedence as revocation execution."""
    return schema or os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf"


@dataclass(frozen=True)
class InvalidEvidenceAlias:
    """One active evidence alias that no longer passes V2 matching or witness rules."""

    source_address_key: str
    target_address_key: str
    source_first_line: str | None
    source_second_line: str | None
    target_first_line: str | None
    target_second_line: str | None
    invalid_reason: str
    apply_run_id: str | None = None
    shadow_run_id: str | None = None


def _confirmed_single_npi_clause() -> str:
    return """(
                (
                    origin_cand.match_rule = 'unit_designator_punctuation'
                    AND (
                        COALESCE(origin_cand.evidence_npi_count, 0) < 1
                        OR (
                            live_witnesses.has_any_source_rows
                            AND NOT live_witnesses.has_unreconstructable_source_rows
                            AND live_witnesses.pair_direct_npi_count < 1
                        )
                        OR (live_witnesses.has_unified_rows AND live_witnesses.target_direct_npi_count < 1)
                    )
                )
                OR (
                    origin_cand.match_rule IS NOT NULL
                    AND origin_cand.match_rule <> 'unit_designator_punctuation'
                    AND (
                        COALESCE(origin_cand.evidence_npi_count, 0) < 2
                        OR (
                            live_witnesses.has_any_source_rows
                            AND NOT live_witnesses.has_unreconstructable_source_rows
                            AND live_witnesses.pair_direct_npi_count < 2
                        )
                        OR (live_witnesses.has_unified_rows AND live_witnesses.target_direct_npi_count < 2)
                    )
                )
            )"""


def _single_npi_invalid_clause(include_single_npi: bool, *, include_unverifiable: bool = True) -> str:
    if not include_single_npi:
        return ""
    confirmed = _confirmed_single_npi_clause()
    if not include_unverifiable:
        return f"\n            OR {confirmed}"
    return f"""
            OR (
                {confirmed}
                OR origin_cand.match_rule IS NULL
                OR (
                    origin_cand.match_rule = 'unit_designator_punctuation'
                    AND (
                        NOT live_witnesses.has_unified_rows
                        OR NOT live_witnesses.has_source_unified_rows
                        OR (live_witnesses.has_unreconstructable_source_rows AND live_witnesses.pair_direct_npi_count < 1)
                    )
                )
                OR (
                    origin_cand.match_rule <> 'unit_designator_punctuation'
                    AND (
                        NOT live_witnesses.has_source_unified_rows
                        OR (live_witnesses.has_unreconstructable_source_rows AND live_witnesses.pair_direct_npi_count < 2)
                    )
                )
            )"""


_UNICODE_WHITESPACE_CHARS = (
    "\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000\u0085"
)


def _blank_address_line_sql(col_expr: str) -> str:
    ws_from = "E'\\t\\n\\r\\f' || chr(11) || '" + _UNICODE_WHITESPACE_CHARS + "'"
    ws_to = "'" + (" " * (5 + len(_UNICODE_WHITESPACE_CHARS))) + "'"
    return f"NULLIF(BTRIM(translate(COALESCE({col_expr}, ''), {ws_from}, {ws_to})), '') IS NULL"


def _raw_witness_predicates(qschema: str) -> tuple[str, str]:
    raw_src = (
        f"EXISTS (SELECT 1 FROM {qschema}.addr_evidence_alias_match_v1("
        "u.first_line, u.second_line, u.city_name, u.state_name, u.postal_code, u.country_code, "
        "t.first_line, t.second_line, t.city_name, t.state_name, "
        "t.postal_code, COALESCE(t.country_code, 'US'), t.address_key) AS raw_matched "
        "WHERE origin_cand.match_rule IS NULL OR raw_matched.match_rule = origin_cand.match_rule)"
    )
    raw_tgt = (
        f"{qschema}.addr_country_code_v1(u.country_code) = COALESCE(t.country_code, 'US') "
        f"AND {qschema}.addr_state_code_v1(u.state_name) = t.state_code "
        f"AND {qschema}.addr_zip5_norm_v1(u.postal_code) = t.zip5 "
        f"AND {qschema}.addr_identity_key_v1("
        "u.first_line, u.second_line, u.city_name, u.state_name, u.postal_code, u.country_code"
        f") = {qschema}.addr_identity_key_v1("
        "t.first_line, t.second_line, t.city_name, t.state_name, t.postal_code, COALESCE(t.country_code, 'US')"
        ")"
    )
    return raw_src, raw_tgt


def _live_witness_lateral_sql(qschema: str, unified: str) -> str:
    """Build live direct-NPI witness aggregates with raw source and target geography checks."""
    raw_src_reval, raw_tgt_geo = _raw_witness_predicates(qschema)
    direct_npi = f"u.npi IS NOT NULL AND {qschema}.public_evidence_npi_valid(u.npi::text)"
    unreconstructable_src = (
        f"(({_blank_address_line_sql('u.first_line')} AND {_blank_address_line_sql('u.second_line')}) "
        f"OR {qschema}.addr_state_code_v1(u.state_name) IS NULL "
        f"OR {qschema}.addr_zip5_norm_v1(u.postal_code) IS NULL)"
    )
    visible = "('primary', 'secondary', 'practice', 'site')"
    src_where = f"u.address_key = a.source_address_key AND u.type IN {visible} AND {direct_npi}"
    return f"""
        LEFT JOIN LATERAL (
            SELECT
                EXISTS (
                    SELECT 1 FROM {unified} AS u
                    WHERE u.address_key IN (a.source_address_key, a.target_address_key)
                      AND u.type IN {visible} AND {direct_npi}
                ) AS has_unified_rows,
                EXISTS (SELECT 1 FROM {unified} AS u WHERE {src_where}) AS has_any_source_rows,
                EXISTS (SELECT 1 FROM {unified} AS u WHERE {src_where} AND {raw_src_reval}) AS has_source_unified_rows,
                EXISTS (
                    SELECT 1 FROM {unified} AS u WHERE {src_where} AND {unreconstructable_src}
                ) AS has_unreconstructable_source_rows,
                (
                    SELECT count(DISTINCT u.npi)::integer FROM {unified} AS u
                    WHERE u.address_key = a.target_address_key AND u.type IN {visible}
                      AND {direct_npi} AND {raw_tgt_geo}
                ) AS target_direct_npi_count,
                (
                    SELECT count(DISTINCT src_u.npi)::integer FROM {unified} AS src_u
                    WHERE {src_where.replace("u.", "src_u.")} AND {raw_src_reval.replace("u.", "src_u.")}
                      AND EXISTS (
                            SELECT 1 FROM {unified} AS tgt_u
                            WHERE tgt_u.npi = src_u.npi AND tgt_u.address_key = a.target_address_key
                              AND tgt_u.type IN {visible} AND {raw_tgt_geo.replace("u.", "tgt_u.")}
                      )
                ) AS pair_direct_npi_count
        ) AS live_witnesses ON TRUE"""


def _matcher_v2_not_exists_sql(qschema: str) -> str:
    return f"""NOT EXISTS (
                    SELECT 1 FROM {qschema}.addr_evidence_alias_match_v1(
                        s.first_line, s.second_line, s.city_name, s.state_name,
                        s.postal_code, COALESCE(s.country_code, 'US'),
                        t.first_line, t.second_line, t.city_name, t.state_name,
                        t.postal_code, COALESCE(t.country_code, 'US'),
                        t.address_key
                    )
                )"""


def _invalid_reason_case_sql(qschema: str, matcher_rejected: str) -> str:
    confirmed_single = _confirmed_single_npi_clause()
    return f"""CASE
                WHEN s.address_key IS NULL OR t.address_key IS NULL THEN 'missing_archive_row'
                WHEN COALESCE({qschema}.addr_unit_norm_v1(s.first_line, s.second_line), '') ~ '(^|~)pmb'
                  OR COALESCE({qschema}.addr_unit_norm_v1(t.first_line, t.second_line), '') ~ '(^|~)pmb'
                    THEN 'pmb_excluded'
                WHEN {matcher_rejected} THEN 'matcher_v2_rejected'
                WHEN {confirmed_single}
                    THEN 'single_npi_witness'
                ELSE 'unverifiable_witness'
            END"""


def invalid_evidence_aliases_sql(
    *,
    schema: str,
    include_single_npi: bool = False,
    include_unverifiable: bool = True,
    archive_table: str | None = None,
    single_pair_filter: bool = False,
) -> str:
    """Return SQL locating active evidence aliases invalidated by V9 canon or V2 match rules."""
    qschema = f'"{schema.replace(chr(34), chr(34) * 2)}"'
    aliases = _relation(schema, address_alias_sql.ADDRESS_ALIAS_TABLE)
    candidates = _relation(schema, address_alias_sql.ADDRESS_ALIAS_CANDIDATE_TABLE)
    archive = _relation(schema, archive_table or archive_table_name())
    unified = _relation(schema, "entity_address_unified")
    single_npi_clause = _single_npi_invalid_clause(include_single_npi, include_unverifiable=include_unverifiable)
    matcher_rejected = _matcher_v2_not_exists_sql(qschema)
    reason_expr = _invalid_reason_case_sql(qschema, matcher_rejected)
    live_witness_join = _live_witness_lateral_sql(qschema, unified)
    pair_clause = (
        "\n          AND a.source_address_key = CAST(:source_address_key AS uuid)"
        "\n          AND a.target_address_key = CAST(:target_address_key AS uuid)"
        if single_pair_filter
        else ""
    )
    return f"""
        SELECT
            a.source_address_key::text AS source_address_key,
            a.target_address_key::text AS target_address_key,
            a.apply_run_id::text AS apply_run_id,
            a.shadow_run_id::text AS shadow_run_id,
            s.first_line AS source_first_line, s.second_line AS source_second_line,
            t.first_line AS target_first_line, t.second_line AS target_second_line,
            {reason_expr} AS invalid_reason
        FROM {aliases} AS a
        LEFT JOIN {archive} AS s ON s.address_key = a.source_address_key
        LEFT JOIN {archive} AS t ON t.address_key = a.target_address_key
        LEFT JOIN {candidates} AS origin_cand
          ON origin_cand.run_id = a.shadow_run_id
         AND origin_cand.source_address_key = a.source_address_key
         AND origin_cand.target_address_key = a.target_address_key
        {live_witness_join}
        WHERE a.alias_kind = :alias_kind AND a.revoked_at IS NULL{pair_clause}
          AND (
                s.address_key IS NULL OR t.address_key IS NULL
                OR COALESCE({qschema}.addr_unit_norm_v1(s.first_line, s.second_line), '') ~ '(^|~)pmb'
                OR COALESCE({qschema}.addr_unit_norm_v1(t.first_line, t.second_line), '') ~ '(^|~)pmb'
                OR {matcher_rejected}{single_npi_clause}
          )
        ORDER BY ({reason_expr} = 'unverifiable_witness') ASC, a.source_address_key, a.target_address_key
        LIMIT :max_rows;
    """


async def list_invalid_evidence_aliases(
    *,
    schema: str | None = None,
    include_single_npi: bool = False,
    include_unverifiable: bool = True,
    limit: int = 1000,
) -> list[InvalidEvidenceAlias]:
    """Return a bounded dry-run inventory of active evidence aliases invalidated by V2."""
    resolved_schema = _resolve_alias_schema(schema)
    sql = invalid_evidence_aliases_sql(
        schema=resolved_schema,
        include_single_npi=include_single_npi,
        include_unverifiable=include_unverifiable,
        archive_table=archive_table_name(),
    )
    alias_rows = await db.all(
        text(sql),
        alias_kind=address_alias_sql.EVIDENCE_ADDRESS_MATCH_ALIAS_KIND,
        max_rows=max(1, int(limit)),
    )
    return [
        InvalidEvidenceAlias(
            source_address_key=str(alias_row.source_address_key),
            target_address_key=str(alias_row.target_address_key),
            source_first_line=alias_row.source_first_line,
            source_second_line=alias_row.source_second_line,
            target_first_line=alias_row.target_first_line,
            target_second_line=alias_row.target_second_line,
            invalid_reason=str(alias_row.invalid_reason),
            apply_run_id=str(alias_row.apply_run_id) if alias_row.apply_run_id else None,
            shadow_run_id=str(alias_row.shadow_run_id) if alias_row.shadow_run_id else None,
        )
        for alias_row in alias_rows
    ]


def _single_pair_recheck_sql(
    *,
    schema: str,
    include_single_npi: bool,
    include_unverifiable: bool,
) -> str:
    return invalid_evidence_aliases_sql(
        schema=schema,
        include_single_npi=include_single_npi,
        include_unverifiable=include_unverifiable,
        archive_table=archive_table_name(),
        single_pair_filter=True,
    )


def _make_locked_recheck_callback(recheck_sql: object, entry: InvalidEvidenceAlias):
    """Build the locked in-transaction revalidation callback for one evidence-alias pair."""

    async def _recheck_under_lock(session) -> None:
        still_invalid = (
            await session.execute(
                recheck_sql,
                {
                    "alias_kind": address_alias_sql.EVIDENCE_ADDRESS_MATCH_ALIAS_KIND,
                    "max_rows": 1,
                    "source_address_key": entry.source_address_key,
                    "target_address_key": entry.target_address_key,
                },
            )
        ).first()
        if still_invalid is None:
            raise RuntimeError(
                "Evidence alias no longer fails V2 validation under lock: "
                f"source={entry.source_address_key} target={entry.target_address_key}"
            )

    return _recheck_under_lock


async def revoke_invalid_evidence_aliases(
    *,
    reviewed_by: str,
    reason_prefix: str = "evidence_matcher_v2_remediation",
    schema: str | None = None,
    include_single_npi: bool = False,
    limit: int = 500,
    dry_run: bool = True,
    revoke_unverifiable: bool = False,
) -> tuple[list[InvalidEvidenceAlias], list[NumericGridAliasRevokeResult]]:
    """Audit and optionally revoke confirmed-invalid evidence aliases via the lock-safe workflow."""
    resolved_schema = _resolve_alias_schema(schema)
    invalid_aliases = await list_invalid_evidence_aliases(
        schema=resolved_schema,
        include_single_npi=include_single_npi,
        include_unverifiable=dry_run or revoke_unverifiable,
        limit=limit,
    )
    if dry_run or not invalid_aliases:
        return invalid_aliases, []
    recheck_sql = text(
        _single_pair_recheck_sql(
            schema=resolved_schema,
            include_single_npi=include_single_npi,
            include_unverifiable=revoke_unverifiable,
        )
    )
    revoked_results: list[NumericGridAliasRevokeResult] = []
    for entry in invalid_aliases:
        if entry.invalid_reason == "unverifiable_witness" and not revoke_unverifiable:
            continue
        expected_runs = ExpectedAliasRunIds(
            apply_run_id=entry.apply_run_id,
            shadow_run_id=entry.shadow_run_id,
            recheck_in_tx=_make_locked_recheck_callback(recheck_sql, entry),
        )
        revoke_result = await revoke_numeric_grid_alias(
            source_address_key=entry.source_address_key,
            expected_target_address_key=entry.target_address_key,
            reason=f"{reason_prefix}:{entry.invalid_reason}",
            reviewed_by=reviewed_by,
            schema=resolved_schema,
            alias_kind=address_alias_sql.EVIDENCE_ADDRESS_MATCH_ALIAS_KIND,
            expected_runs=expected_runs,
        )
        revoked_results.append(revoke_result)
    return invalid_aliases, revoked_results
