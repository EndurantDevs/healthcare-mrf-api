# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Tiered relevance ranking, fast card ordering, and bounded fuzzy fallback SQL for provider autocomplete."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

import sanic
from sqlalchemy import text

from api.match_candidate_parameters import _entity_kind_from_code
from api.provider_list_sql import _is_unified_address_table, _provider_list_connection
from api.provider_name_search_sql import (
    ParsedProviderQuery,
    _compound_surname_patterns,
    _field_initial_or_prefix_clause,
    _like_patterns_clause,
    _middle_name_or_initial_clause,
    _org_token_clause,
    _word_boundary_check_sql,
    escape_like_literal,
    first_name_expr,
    fuzzy_name_filter_clause,
    last_name_expr,
    middle_name_expr,
    organization_expr,
    token_like_variants,
)
from api.provider_profile_snapshot import provider_read_savepoint

logger = logging.getLogger(__name__)

_FUZZY_CANDIDATE_CAP = 300
_FUZZY_DEFAULT_TIMEOUT_MS = 100
_NEARBY_FALLBACK_BUDGET_SECONDS = 4.5
_CLIENT_TIMEOUT_SLACK_SECONDS = 2.0
_NEARBY_FUZZY_MIN_REMAINING_MS = 250
_TIERED_RELEVANCE_MAX_WINDOW = 200
_COMPOUND_SURNAME_PREFIXES = frozenset(
    {
        "d",
        "da",
        "de",
        "del",
        "della",
        "di",
        "du",
        "la",
        "le",
        "mac",
        "mc",
        "mount",
        "mt",
        "o",
        "saint",
        "san",
        "santa",
        "st",
        "van",
        "von",
    }
)


@dataclass(frozen=True, slots=True)
class TieredRelevanceContext:
    """Inputs required to build a bounded tiered-relevance candidate query."""

    parsed_query: ParsedProviderQuery
    address_table_sql: str
    provider_npi_sql: str
    address_clauses: tuple[str, ...]
    entity_type_code: int | None
    is_unified_search: bool
    available_columns: frozenset[str]
    start: int
    limit: int


@dataclass(frozen=True, slots=True)
class FuzzyFallbackContext:
    """Inputs required to execute a bounded Stage-2 fuzzy fallback search."""

    parsed_query: ParsedProviderQuery
    address_table_sql: str
    provider_npi_sql: str
    address_clauses: tuple[str, ...]
    entity_type_code: int | None
    base_params_by_name: Mapping[str, Any]
    exclude_npis: tuple[int, ...]
    limit: int
    timeout_ms: int = _FUZZY_DEFAULT_TIMEOUT_MS


def resolve_npi_in_query(parsed_query: ParsedProviderQuery | None, explicit_npi: int | None) -> int | None:
    """Resolve an exact NPI extracted from q against an optional explicit npi filter."""

    if parsed_query is None or parsed_query.exact_npi is None:
        return explicit_npi
    if explicit_npi is not None and explicit_npi != parsed_query.exact_npi:
        raise sanic.exceptions.InvalidUsage("q NPI and npi filter must match when both are provided")
    return parsed_query.exact_npi


def query_fallback_candidates(parsed_query: ParsedProviderQuery | None) -> tuple[ParsedProviderQuery, ...]:
    """Return ordered zero-hit fallback interpretations for one parsed query."""

    if parsed_query is None or parsed_query.exact_npi is not None:
        return ()
    candidates: list[ParsedProviderQuery] = []
    seen_token_tuples: set[tuple[str, ...]] = {parsed_query.tokens}
    for candidate in (
        parsed_query.fallback_without_trailing_credential,
        parsed_query.fallback_without_middle,
        parsed_query.fallback_leading_person,
    ):
        if candidate is not None and candidate.tokens and candidate.tokens not in seen_token_tuples:
            seen_token_tuples.add(candidate.tokens)
            candidates.append(candidate)
    return tuple(candidates)


def card_address_order_clause(
    alias: str,
    address_table_sql: str,
    available_columns: set[str] | frozenset[str] | None = None,
) -> str:
    """Return single-row winning-address ordering for compact card responses."""

    if not _is_unified_address_table(address_table_sql):
        return (
            f"(NULLIF(TRIM(COALESCE({alias}.first_line, '')), '') IS NULL), "
            f"({alias}.lat IS NULL OR {alias}.long IS NULL), "
            f"{alias}.date_added DESC NULLS LAST, "
            f"{alias}.checksum ASC"
        )
    column_names = available_columns or frozenset()
    order_terms: list[str] = []
    if not column_names or "confidence_score" in column_names:
        order_terms.append(f"({alias}.confidence_score IS NULL)")
        order_terms.append(f"{alias}.confidence_score DESC NULLS LAST")
    if not column_names or "multi_source_confirmed" in column_names:
        order_terms.append(f"COALESCE({alias}.multi_source_confirmed, FALSE) DESC")
    order_terms.append(f"(NULLIF(TRIM(COALESCE({alias}.first_line, '')), '') IS NULL)")
    order_terms.append(f"({alias}.lat IS NULL OR {alias}.long IS NULL)")
    order_terms.append(
        f"CASE {alias}.type "
        "WHEN 'primary' THEN 0 WHEN 'practice' THEN 1 WHEN 'site' THEN 2 WHEN 'secondary' THEN 3 ELSE 9 END"
    )
    if not column_names or "source_count" in column_names:
        order_terms.append(f"{alias}.source_count DESC NULLS LAST")
    if not column_names or "updated_at" in column_names:
        order_terms.append(f"{alias}.updated_at DESC NULLS LAST")
    if not column_names or "location_key" in column_names:
        order_terms.append(f"{alias}.location_key ASC")
    return ", ".join(order_terms)


def can_use_tiered_relevance(
    *,
    order_by: str,
    parsed_query: ParsedProviderQuery | None,
    has_legacy_name_like: bool,
    start: int,
    limit: int,
    has_disqualifying_scope: bool,
) -> bool:
    """Return whether a relevance-ordered search can use the bounded tiered autocomplete pool."""

    return (
        order_by == "relevance"
        and parsed_query is not None
        and parsed_query.exact_npi is None
        and bool(parsed_query.tokens)
        and not has_legacy_name_like
        and not has_disqualifying_scope
        and (start + limit) <= _TIERED_RELEVANCE_MAX_WINDOW
    )


def _exact_like_patterns(token: str) -> list[str]:
    return [escape_like_literal(variant) for variant in token_like_variants(token)]


def _prefix_like_patterns(token: str) -> list[str]:
    return [f"{escape_like_literal(variant)}%" for variant in token_like_variants(token)]


def _exact_eq_expr(column_expr: str, variants: Sequence[str], param_name: str, params_by_name: dict[str, Any]) -> str:
    if len(variants) == 1:
        params_by_name[param_name] = variants[0]
        return f"({column_expr} = :{param_name})"
    params_by_name[param_name] = list(variants)
    return f"({column_expr} = ANY(CAST(:{param_name} AS text[])))"


def _prefix_left_expr(
    column_expr: str, variants: Sequence[str], param_name: str, params_by_name: dict[str, Any]
) -> str:
    checks: list[str] = []
    for index, variant in enumerate(variants):
        key = f"{param_name}_{index}"
        params_by_name[key] = variant
        checks.append(f"LEFT({column_expr}, {len(variant)}) = :{key}")
    return checks[0] if len(checks) == 1 else f"({' OR '.join(checks)})"


def _one_token_tier_arms(
    parsed_query: ParsedProviderQuery,
    params_by_name: dict[str, Any],
) -> list[tuple[str, str]]:
    token = parsed_query.tokens[0]
    variants = token_like_variants(token)
    last_sql = last_name_expr("b")
    first_sql = first_name_expr("b")
    org_sql = organization_expr("b")
    exact_patterns = _exact_like_patterns(token)
    prefix_patterns = _prefix_like_patterns(token)

    last_exact = _like_patterns_clause(last_sql, exact_patterns, "_tr_l_ex", params_by_name)
    last_prefix = _like_patterns_clause(last_sql, prefix_patterns, "_tr_l_pf", params_by_name)
    first_prefix = _like_patterns_clause(first_sql, prefix_patterns, "_tr_f_pf", params_by_name)
    first_exact_cpu = _exact_eq_expr(first_sql, variants, "_tr_f_eq", params_by_name)
    org_arm = _org_token_clause(org_sql, token, "_tr_o", params_by_name, use_single_scan=len(token) >= 4)

    if parsed_query.has_org_hint:
        org_prefix_cpu = _prefix_left_expr(org_sql, variants, "_tr_o_eq", params_by_name)
        return [
            (f"CASE WHEN {org_prefix_cpu} THEN 0 ELSE 1 END", org_arm),
            ("2", last_exact),
            ("3", f"({last_prefix} AND NOT {last_exact})"),
            ("4", first_prefix),
        ]

    tier_arms: list[tuple[str, str]] = [("0", last_exact)]
    if len(token) >= 5:
        sub_patterns = [f"%{escape_like_literal(variant)}%" for variant in variants]
        last_sub = _like_patterns_clause(last_sql, sub_patterns, "_tr_l_sub", params_by_name)
        last_boundary = _word_boundary_check_sql(last_sql, variants, "_tr_l_wb", params_by_name)
        last_prefix_cpu = _prefix_left_expr(last_sql, variants, "_tr_l_px", params_by_name)
        tier_arms.append(
            (
                f"CASE WHEN {last_prefix_cpu} THEN 1 ELSE 2 END",
                f"({last_sub} AND NOT {last_exact} AND {last_boundary})",
            )
        )
    else:
        tier_arms.append(("1", f"({last_prefix} AND NOT {last_exact})"))
    tier_arms.append((f"CASE WHEN {first_exact_cpu} THEN 3 ELSE 4 END", first_prefix))
    tier_arms.append(("5", org_arm))
    return tier_arms


def _two_token_person_arms(
    first_token: str,
    last_token: str,
    *,
    is_comma_reversed: bool,
    params_by_name: dict[str, Any],
) -> list[tuple[str, str]]:
    first_sql = first_name_expr("b")
    last_sql = last_name_expr("b")
    first_variants = token_like_variants(first_token)
    last_variants = token_like_variants(last_token)

    first_clause = _field_initial_or_prefix_clause(
        first_sql,
        first_token,
        "_tr_2fp",
        params_by_name,
        include_nicknames=len(last_token) >= 3,
    )
    if len(last_token) >= 5:
        last_sub = _like_patterns_clause(
            last_sql, [f"%{escape_like_literal(variant)}%" for variant in last_variants], "_tr_2ls", params_by_name
        )
        last_boundary = _word_boundary_check_sql(last_sql, last_variants, "_tr_2lw", params_by_name)
        last_clause = f"({last_sub} AND {last_boundary})"
    else:
        last_clause = _field_initial_or_prefix_clause(
            last_sql,
            last_token,
            "_tr_2lp",
            params_by_name,
            include_inner_word=len(last_token) >= 3 and len(first_token) >= 2,
        )

    first_prefix_cpu = _prefix_left_expr(first_sql, first_variants, "_tr_2fpx", params_by_name)
    last_prefix_cpu = _prefix_left_expr(last_sql, last_variants, "_tr_2lpx", params_by_name)
    if len(first_token) >= 2 and len(last_token) >= 2:
        first_exact_cpu = _exact_eq_expr(first_sql, first_variants, "_tr_2fe", params_by_name)
        last_exact_cpu = _exact_eq_expr(last_sql, last_variants, "_tr_2le", params_by_name)
        primary_tier_sql = (
            f"CASE WHEN {first_exact_cpu} AND {last_exact_cpu} THEN 0 "
            f"WHEN {first_prefix_cpu} AND {last_prefix_cpu} THEN 1 ELSE 2 END"
        )
    else:
        primary_tier_sql = f"CASE WHEN {first_prefix_cpu} AND {last_prefix_cpu} THEN 1 ELSE 2 END"

    tier_arms: list[tuple[str, str]] = [(primary_tier_sql, f"({first_clause} AND {last_clause})")]
    if not is_comma_reversed and first_token != last_token:
        rev_first = _field_initial_or_prefix_clause(first_sql, last_token, "_tr_2rf", params_by_name)
        rev_last = _field_initial_or_prefix_clause(last_sql, first_token, "_tr_2rl", params_by_name)
        tier_arms.append(("2", f"({rev_first} AND {rev_last})"))
    return tier_arms


def _two_token_tier_arms(
    parsed_query: ParsedProviderQuery,
    params_by_name: dict[str, Any],
) -> list[tuple[str, str]]:
    first_raw, second_raw = parsed_query.tokens
    first_token, last_token = (second_raw, first_raw) if parsed_query.comma_reversed else (first_raw, second_raw)
    last_sql = last_name_expr("b")
    org_sql = organization_expr("b")

    org_clause = (
        f"({_org_token_clause(org_sql, first_raw, '_tr_2o0', params_by_name, use_single_scan=True)} "
        f"AND {_org_token_clause(org_sql, second_raw, '_tr_2o1', params_by_name, use_single_scan=True)})"
    )
    person_arms = _two_token_person_arms(
        first_token,
        last_token,
        is_comma_reversed=parsed_query.comma_reversed,
        params_by_name=params_by_name,
    )
    compound_clause = ""
    if len(first_raw) >= 2 and len(second_raw) >= 2:
        compound_clause = _like_patterns_clause(
            last_sql,
            _compound_surname_patterns(first_raw, second_raw),
            "_tr_2cmp",
            params_by_name,
        )
    elif first_raw in {"o", "d"} and len(second_raw) >= 3:
        escaped_second = escape_like_literal(second_raw)
        compound_clause = _like_patterns_clause(
            last_sql,
            [f"{first_raw}'{escaped_second}%", f"{first_raw} {escaped_second}%", f"{first_raw}{escaped_second}%"],
            "_tr_2apo",
            params_by_name,
        )

    is_compound_priority = (
        bool(compound_clause) and not parsed_query.comma_reversed and first_raw in _COMPOUND_SURNAME_PREFIXES
    )
    if parsed_query.has_org_hint:
        shifted_person_arms = [(f"(({tier_expr}) + 1)", clause) for tier_expr, clause in person_arms]
        compound_arms = [("3", compound_clause)] if compound_clause else []
        return [("0", org_clause), *shifted_person_arms, *compound_arms]
    if is_compound_priority:
        shifted_person_arms = [(f"(({tier_expr}) + 1)", clause) for tier_expr, clause in person_arms]
        return [("0", compound_clause), *shifted_person_arms, ("4", org_clause)]
    compound_arms = [("3", compound_clause)] if compound_clause else []
    return [*person_arms, *compound_arms, ("4", org_clause)]


def _multi_token_tier_arms(
    parsed_query: ParsedProviderQuery,
    params_by_name: dict[str, Any],
) -> list[tuple[str, str]]:
    tokens = parsed_query.tokens
    first_sql = first_name_expr("b")
    last_sql = last_name_expr("b")
    middle_sql = middle_name_expr("b")
    org_sql = organization_expr("b")
    org_clauses = [
        _org_token_clause(org_sql, token, f"_tr_mo{index}", params_by_name, use_single_scan=True)
        for index, token in enumerate(tokens)
    ]
    org_arm = f"({' AND '.join(org_clauses)})"
    if len(tokens) != 3:
        return [("0", org_arm)]

    first_raw, middle_raw, last_raw = tokens
    person_arms: list[tuple[str, str]] = []
    if parsed_query.comma_reversed:
        last_clause = _field_initial_or_prefix_clause(
            last_sql, first_raw, "_tr_3l", params_by_name, include_inner_word=True
        )
        first_clause = _field_initial_or_prefix_clause(
            first_sql,
            middle_raw,
            "_tr_3f",
            params_by_name,
            include_nicknames=len(first_raw) >= 3,
        )
        middle_clause = _middle_name_or_initial_clause(middle_sql, last_raw, "_tr_3m", params_by_name)
        person_arms.append(("0", f"({last_clause} AND {first_clause} AND {middle_clause})"))
    else:
        first_clause = _field_initial_or_prefix_clause(
            first_sql,
            first_raw,
            "_tr_3f",
            params_by_name,
            include_nicknames=len(last_raw) >= 3,
        )
        middle_clause = _middle_name_or_initial_clause(middle_sql, middle_raw, "_tr_3m", params_by_name)
        last_clause = _field_initial_or_prefix_clause(
            last_sql, last_raw, "_tr_3l", params_by_name, include_inner_word=True
        )
        person_arms.append(("0", f"({first_clause} AND {last_clause} AND {middle_clause})"))
        compound_last = _like_patterns_clause(
            last_sql,
            _compound_surname_patterns(middle_raw, last_raw),
            "_tr_3cmp",
            params_by_name,
        )
        person_arms.append(("1", f"({first_clause} AND {compound_last})"))

    if parsed_query.has_org_hint:
        return [("0", org_arm), *((f"(({tier_expr}) + 1)", clause) for tier_expr, clause in person_arms)]
    return [*person_arms, ("2", org_arm)]


def _relevance_bonus_clauses(
    parsed_query: ParsedProviderQuery,
    params_by_name: dict[str, Any],
) -> str:
    bonus_terms: list[str] = []
    if parsed_query.middle_hint:
        params_by_name["_rel_middle_hint"] = parsed_query.middle_hint
        bonus_terms.append(
            "+ (CASE WHEN LEFT(LOWER(COALESCE(b.provider_middle_name, '')), 1) = :_rel_middle_hint "
            "THEN 300.0 ELSE 0.0 END)"
        )
    if parsed_query.credential_hints:
        params_by_name["_rel_cred_patterns"] = [
            f"%{escape_like_literal(hint.replace('-', ''))}%" for hint in parsed_query.credential_hints
        ]
        bonus_terms.append(
            "+ (CASE WHEN REPLACE(REPLACE(REPLACE(LOWER(COALESCE(b.provider_credential_text, '')), '.', ''), '-', ''), ' ', '') "
            "LIKE ANY(CAST(:_rel_cred_patterns AS text[])) THEN 250.0 ELSE 0.0 END)"
        )
    preferred_entity_code = 2 if parsed_query.has_org_hint else 1
    bonus_terms.append(f"+ (CASE WHEN b.entity_type_code = {preferred_entity_code} THEN 100.0 ELSE 0.0 END)")
    return "\n                 ".join(bonus_terms)


def _build_tiered_union_arms(
    tier_arms: Sequence[tuple[str, str]],
    context: TieredRelevanceContext,
    address_filter: str,
) -> str:
    entity_filter_sql = (
        "\n                   AND b.entity_type_code = :entity_type_code"
        if context.entity_type_code is not None
        else ""
    )
    address_exists_sql = (
        "\n                   AND EXISTS (\n"
        "                       SELECT 1\n"
        f"                         FROM {context.address_table_sql} AS c\n"
        f"                        WHERE {context.provider_npi_sql} = b.npi\n"
        f"                          AND {address_filter}\n"
        "                   )"
    )
    union_arms = [
        (
            f"(SELECT b.npi, {tier_expr} AS tier\n"
            "   FROM mrf.npi AS b\n"
            f"  WHERE {predicate}{entity_filter_sql}{address_exists_sql}\n"
            "  LIMIT :_tier_pool_limit)"
        )
        for tier_expr, predicate in tier_arms
    ]
    return "\n                    UNION ALL\n                    ".join(union_arms)


def _build_prominence_sql(context: TieredRelevanceContext, address_filter: str) -> tuple[str, str]:
    has_prominence = context.is_unified_search and (
        not context.available_columns or "source_count" in context.available_columns
    )
    if not has_prominence:
        return "", "+ 0.0"
    prominence_join_sql = (
        "\n        LEFT JOIN LATERAL (\n"
        "            SELECT MAX(COALESCE(c.source_count, 0)) AS max_source_count\n"
        f"              FROM {context.address_table_sql} AS c\n"
        f"             WHERE {context.provider_npi_sql} = dp.npi\n"
        f"               AND {address_filter}\n"
        "        ) AS prom ON TRUE"
    )
    return prominence_join_sql, "+ LEAST(COALESCE(prom.max_source_count, 0), 50) * 1.0"


def build_tiered_relevance_page_sql(context: TieredRelevanceContext) -> tuple[str, dict[str, Any]]:
    """Build a short-circuiting tiered candidate pool and fielded relevance scorer."""

    parsed_query = context.parsed_query
    params_by_name: dict[str, Any] = {}
    if len(parsed_query.tokens) == 1:
        tier_arms = _one_token_tier_arms(parsed_query, params_by_name)
    elif len(parsed_query.tokens) == 2:
        tier_arms = _two_token_tier_arms(parsed_query, params_by_name)
    else:
        tier_arms = _multi_token_tier_arms(parsed_query, params_by_name)

    min_pool = 150 if (parsed_query.middle_hint or parsed_query.credential_hints) else 60
    params_by_name["_tier_pool_limit"] = min(max((context.start + context.limit) * 6, min_pool), 400)
    address_filter = " AND ".join(context.address_clauses)
    union_sql = _build_tiered_union_arms(tier_arms, context, address_filter)
    bonus_sql = _relevance_bonus_clauses(parsed_query, params_by_name)
    prominence_join_sql, prominence_term = _build_prominence_sql(context, address_filter)

    sql = f"""
    SELECT ranked.npi,
           ranked.relevance_score
      FROM (
          WITH tiered_pool AS (
              SELECT npi, tier
                FROM (
                    {union_sql}
                ) AS tiered_rows
               LIMIT :_tier_pool_limit
          ),
          dedup_pool AS (
              SELECT npi, MIN(tier) AS best_tier
                FROM tiered_pool
               GROUP BY npi
          )
          SELECT dp.npi,
                 (
                     (CASE WHEN b.npi_deactivation_date IS NOT NULL
                                AND (b.npi_reactivation_date IS NULL
                                     OR b.npi_reactivation_date < b.npi_deactivation_date)
                           THEN 0.0 ELSE 10000.0 END)
                     + ((10 - LEAST(dp.best_tier, 9)) * 1000.0)
                     {bonus_sql}
                     {prominence_term}
                     - LEAST(LENGTH(COALESCE(b.provider_last_name, b.provider_organization_name, '')), 80) * 0.1
                 ) AS relevance_score
            FROM dedup_pool AS dp
            JOIN mrf.npi AS b ON b.npi = dp.npi{prominence_join_sql}
      ) AS ranked
    """
    return sql, params_by_name


def build_fuzzy_hydration_sql(
    *,
    search_npi_projection: str,
    candidate_projection: str,
    hydration_source: str,
    hydration_clauses: Sequence[str],
    provider_npi_sql: str,
    lateral_order_sql: str,
    is_card_mode: bool,
) -> str:
    """Build ordered hydration SQL for fuzzy-matched NPIs matching list_providers columns."""

    address_total_expr = "1" if is_card_mode else "COUNT(*) OVER ()"
    lateral_limit_sql = "\n                   LIMIT 1" if is_card_mode else ""
    return f"""
    SELECT pn.npi AS npi_code, {search_npi_projection}, g.*
      FROM UNNEST(CAST(:_fuzzy_npis AS bigint[])) WITH ORDINALITY AS pn(npi, _fuzzy_ord)
      LEFT JOIN mrf.npi AS b ON b.npi = pn.npi
      JOIN LATERAL (
          SELECT {candidate_projection},
                 {address_total_expr} AS provider_address_total
            FROM {hydration_source}
           WHERE {" and ".join(hydration_clauses)}
             AND {provider_npi_sql} = pn.npi
           ORDER BY {lateral_order_sql}{lateral_limit_sql}
      ) AS g ON TRUE
     ORDER BY pn._fuzzy_ord ASC, pn.npi ASC;
    """


async def _apply_local_trgm_settings(
    connection: Any,
    *,
    similarity_threshold: float,
    timeout_ms: int,
) -> tuple[str, str] | None:
    previous_rows = await connection.all(
        text("SELECT current_setting('pg_trgm.similarity_threshold'), current_setting('statement_timeout')")
    )
    previous_pair: tuple[str, str] | None = None
    if previous_rows and len(previous_rows[0]) >= 2:
        previous_pair = (str(previous_rows[0][0]), str(previous_rows[0][1]))
    await connection.all(
        text(
            "SELECT set_config('pg_trgm.similarity_threshold', :_trgm_threshold, true), "
            "set_config('statement_timeout', :_trgm_timeout, true)"
        ),
        _trgm_threshold=f"{similarity_threshold:.2f}",
        _trgm_timeout=f"{int(timeout_ms)}ms",
    )
    return previous_pair


async def _restore_local_trgm_settings(connection: Any, previous_pair: tuple[str, str] | None) -> None:
    if previous_pair is None:
        return
    await connection.all(
        text(
            "SELECT set_config('pg_trgm.similarity_threshold', :_trgm_prev, true), "
            "set_config('statement_timeout', :_timeout_prev, true)"
        ),
        _trgm_prev=previous_pair[0],
        _timeout_prev=previous_pair[1],
    )


@contextlib.asynccontextmanager
async def _session_trgm_read_scope(
    database: Any,
    request_session: Any,
    *,
    similarity_threshold: float,
    timeout_ms: int,
    list_connection_fn: Callable[..., Any] = _provider_list_connection,
):
    async with provider_read_savepoint(request_session):
        async with list_connection_fn(database, None, request_session) as connection:
            previous_pair = await _apply_local_trgm_settings(
                connection,
                similarity_threshold=similarity_threshold,
                timeout_ms=timeout_ms,
            )
            has_failed = False
            try:
                yield connection
            except BaseException:
                has_failed = True
                raise
            finally:
                if not has_failed:
                    await _restore_local_trgm_settings(connection, previous_pair)


async def _apply_local_statement_timeout(connection: Any, timeout_ms: int) -> str | None:
    if not callable(getattr(connection, "all", None)):
        return None
    prior_entries = await connection.all(text("SELECT current_setting('statement_timeout')"))
    previous_timeout = str(prior_entries[0][0]) if prior_entries else None
    await connection.all(
        text("SELECT set_config('statement_timeout', :_fallback_timeout, true)"),
        _fallback_timeout=f"{int(timeout_ms)}ms",
    )
    return previous_timeout


async def _restore_local_statement_timeout(connection: Any, previous_timeout: str | None) -> None:
    if previous_timeout is None or not callable(getattr(connection, "all", None)):
        return
    await connection.all(
        text("SELECT set_config('statement_timeout', :_timeout_prev, true)"),
        _timeout_prev=previous_timeout,
    )


@contextlib.asynccontextmanager
async def _session_statement_timeout_scope(
    database: Any,
    request_session: Any,
    *,
    timeout_ms: int,
    list_connection_fn: Callable[..., Any] = _provider_list_connection,
):
    async with provider_read_savepoint(request_session):
        async with list_connection_fn(database, None, request_session) as connection:
            previous_timeout = await _apply_local_statement_timeout(connection, timeout_ms)
            has_failed = False
            try:
                yield connection
            except BaseException:
                has_failed = True
                raise
            finally:
                if not has_failed:
                    await _restore_local_statement_timeout(connection, previous_timeout)


@contextlib.asynccontextmanager
async def _bounded_statement_timeout_scope(
    database: Any,
    request_session: Any,
    *,
    timeout_ms: int,
    list_connection_fn: Callable[..., Any] = _provider_list_connection,
):
    """Apply a local statement_timeout inside a recoverable savepoint or transaction."""
    if request_session is not None:
        async with _session_statement_timeout_scope(
            database,
            request_session,
            timeout_ms=timeout_ms,
            list_connection_fn=list_connection_fn,
        ) as connection:
            yield connection
        return

    async with list_connection_fn(database, None, None) as connection:
        transaction_factory = getattr(connection, "transaction", None)
        async with transaction_factory() if callable(transaction_factory) else contextlib.nullcontext():
            await _apply_local_statement_timeout(connection, timeout_ms)
            yield connection


@contextlib.asynccontextmanager
async def bounded_trgm_read_scope(
    database: Any,
    request_session: Any,
    *,
    similarity_threshold: float,
    timeout_ms: int = _FUZZY_DEFAULT_TIMEOUT_MS,
    list_connection_fn: Callable[..., Any] = _provider_list_connection,
):
    """Run one bounded pg_trgm read inside a savepoint or transaction without leaking settings."""

    if request_session is not None:
        async with _session_trgm_read_scope(
            database,
            request_session,
            similarity_threshold=similarity_threshold,
            timeout_ms=timeout_ms,
            list_connection_fn=list_connection_fn,
        ) as connection:
            yield connection
        return

    async with list_connection_fn(database, None, None) as connection:
        transaction_factory = getattr(connection, "transaction", None)
        async with transaction_factory() if callable(transaction_factory) else contextlib.nullcontext():
            await _apply_local_trgm_settings(
                connection,
                similarity_threshold=similarity_threshold,
                timeout_ms=timeout_ms,
            )
            yield connection


def _build_fuzzy_fallback_sql(
    context: FuzzyFallbackContext,
    *,
    fuzzy_where: str,
    score_sql: str,
) -> str:
    address_filter = " AND ".join(context.address_clauses)
    entity_clause = " AND b.entity_type_code = :entity_type_code" if context.entity_type_code is not None else ""
    exclude_clause = " AND NOT (b.npi = ANY(CAST(:_fuzzy_exclude_npis AS bigint[])))" if context.exclude_npis else ""
    return f"""
    WITH fuzzy_candidates AS (
        SELECT b.npi,
               {score_sql} AS fuzzy_score,
               CASE WHEN b.npi_deactivation_date IS NOT NULL
                         AND (b.npi_reactivation_date IS NULL
                              OR b.npi_reactivation_date < b.npi_deactivation_date)
                    THEN 0 ELSE 1 END AS is_active
          FROM mrf.npi AS b
         WHERE {fuzzy_where}{entity_clause}{exclude_clause}
         LIMIT :_fuzzy_candidate_cap
    )
    SELECT fc.npi
      FROM fuzzy_candidates AS fc
     WHERE EXISTS (
         SELECT 1
           FROM {context.address_table_sql} AS c
          WHERE {context.provider_npi_sql} = fc.npi
            AND {address_filter}
     )
     ORDER BY fc.is_active DESC, fc.fuzzy_score DESC, fc.npi ASC
     LIMIT :_fuzzy_limit
    """


def should_run_stage2_fuzzy(
    parsed_query: ParsedProviderQuery | None,
    strict_count: int,
    limit: int,
) -> bool:
    """Return whether Stage-2 pg_trgm fuzzy fallback should run after strict matching."""

    if parsed_query is None or parsed_query.exact_npi is not None:
        return False
    if limit <= 0 or strict_count >= limit:
        return False
    if len(parsed_query.tokens) >= 2:
        return strict_count == 0
    return True


def adjusted_nearby_total(total_count: int | None, returned_count: int) -> int | None:
    """Ensure an inline geo total is never lower than fallback-enriched page results."""

    if total_count is None:
        return None
    return max(total_count, returned_count)


async def fetch_fuzzy_fallback_npis(
    database: Any,
    request_session: Any,
    context: FuzzyFallbackContext,
    *,
    list_connection_fn: Callable[..., Any] = _provider_list_connection,
) -> list[int]:
    """Return up to context.limit fuzzy-matched NPIs within a strict statement timeout."""

    if context.limit <= 0:
        return []
    fuzzy_spec = fuzzy_name_filter_clause("b", context.parsed_query, base_param="_q_fuzzy")
    if fuzzy_spec is None:
        return []
    fuzzy_where, fuzzy_params_by_name, threshold, score_sql = fuzzy_spec
    query_sql = _build_fuzzy_fallback_sql(context, fuzzy_where=fuzzy_where, score_sql=score_sql)
    params_by_name: dict[str, Any] = {
        **context.base_params_by_name,
        **fuzzy_params_by_name,
        "_fuzzy_candidate_cap": _FUZZY_CANDIDATE_CAP,
        "_fuzzy_limit": int(context.limit),
    }
    if context.exclude_npis:
        params_by_name["_fuzzy_exclude_npis"] = list(context.exclude_npis)
    try:
        async with asyncio.timeout((context.timeout_ms / 1000.0) + _CLIENT_TIMEOUT_SLACK_SECONDS):
            async with bounded_trgm_read_scope(
                database,
                request_session,
                similarity_threshold=threshold,
                timeout_ms=context.timeout_ms,
                list_connection_fn=list_connection_fn,
            ) as connection:
                matched_entries = await connection.all(text(query_sql), **params_by_name)
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        logger.debug("Bounded fuzzy provider fallback skipped: %s", exc)
        return []
    return [
        int(entry._mapping["npi"]) if hasattr(entry, "_mapping") and "npi" in entry._mapping else int(entry[0])
        for entry in matched_entries
    ]


async def fetch_exact_npi_base_rows(
    database: Any,
    request_session: Any,
    *,
    exact_npi: int,
    search_npi_projection: str,
    entity_type_code: int | None,
    list_connection_fn: Callable[..., Any] = _provider_list_connection,
) -> list[Any]:
    """Load one base mrf.npi row when an unscoped exact-NPI query has no service-address rows."""

    entity_clause = " AND b.entity_type_code = :entity_type_code" if entity_type_code is not None else ""
    statement = text(
        f"SELECT b.npi AS npi_code, {search_npi_projection} "
        f"FROM mrf.npi AS b WHERE b.npi = :npi_filter{entity_clause} LIMIT 1"
    )
    params_by_name: dict[str, Any] = {"npi_filter": exact_npi}
    if entity_type_code is not None:
        params_by_name["entity_type_code"] = entity_type_code
    async with list_connection_fn(database, None, request_session) as connection:
        return list(await connection.all(statement, **params_by_name))


def _nearby_entry_identity(entry: Any) -> tuple[int, str] | None:
    mapping = getattr(entry, "_mapping", None)
    if mapping is None:
        return None
    npi_value = mapping.get("npi_code") or mapping.get("npi") or mapping.get("npi_1") or mapping.get("npi_2")
    address_key = mapping.get("_geo_office_key") or mapping.get("address_key")
    if npi_value is None or address_key is None:
        return None
    return (int(npi_value), str(address_key).lower())


def _nearby_identities(matched_entries: Sequence[Any]) -> set[tuple[int, str]]:
    identities: set[tuple[int, str]] = set()
    for entry in matched_entries:
        identity = _nearby_entry_identity(entry)
        if identity is not None:
            identities.add(identity)
    return identities


def _append_capped_nearby_fuzzy_entries(
    strict_entries: Sequence[Any],
    fuzzy_entries: Sequence[Any],
    *,
    strict_identities: set[tuple[int, str]],
    limit: int,
) -> list[Any]:
    combined_entries = list(strict_entries)
    seen_npis = {identity[0] for identity in strict_identities}
    added_identities: set[tuple[int, str]] = set()
    for entry in fuzzy_entries:
        identity = _nearby_entry_identity(entry)
        if identity is None or identity in strict_identities:
            continue
        if identity not in added_identities:
            if identity[0] in seen_npis:
                continue
            if len(strict_identities) + len(added_identities) >= limit:
                break
            seen_npis.add(identity[0])
            added_identities.add(identity)
        combined_entries.append(entry)
    return combined_entries


@dataclass(frozen=True, slots=True)
class NearbyFallbackContext:
    """Inputs required to fetch nearby rows with parsed and fuzzy fallbacks."""

    database: Any
    request_session: Any
    nearby_query: Any
    query_params_by_name: Mapping[str, Any]
    parsed_query: ParsedProviderQuery | None
    limit: int
    fetch_page_fn: Callable[[Any, Any, Mapping[str, Any]], Awaitable[Sequence[Any]]]
    can_run_fallbacks: bool
    list_connection_fn: Callable[..., Any] = _provider_list_connection


async def fetch_nearby_fuzzy_rows(
    context: NearbyFallbackContext,
    parsed_query: ParsedProviderQuery,
    *,
    timeout_ms: int = _FUZZY_DEFAULT_TIMEOUT_MS,
) -> list[Any]:
    """Run a bounded Stage-2 fuzzy fallback for nearby search within the active geo and network filters."""

    fuzzy_spec = fuzzy_name_filter_clause("d", parsed_query, base_param="_q_fuzzy")
    if fuzzy_spec is None:
        return []
    fuzzy_where, fuzzy_params_by_name, threshold, _score_sql = fuzzy_spec
    fuzzy_query = replace(
        context.nearby_query,
        ilike_clause=f"\n            AND {fuzzy_where}",
        name_has_trigram=True,
        include_total=False,
        count_distinct_npis=True,
    )
    merged_params_by_name = {**context.query_params_by_name, **fuzzy_params_by_name}
    try:
        async with asyncio.timeout((timeout_ms / 1000.0) + _CLIENT_TIMEOUT_SLACK_SECONDS):
            async with bounded_trgm_read_scope(
                context.database,
                context.request_session,
                similarity_threshold=threshold,
                timeout_ms=timeout_ms,
                list_connection_fn=context.list_connection_fn,
            ) as connection:
                return list(await context.fetch_page_fn(connection, fuzzy_query, merged_params_by_name))
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        logger.debug("Bounded nearby fuzzy fallback skipped: %s", exc)
        return []


async def _run_nearby_parsed_fallback_candidate(
    context: NearbyFallbackContext,
    fallback_query: Any,
    merged_params_by_name: dict[str, Any],
    *,
    remaining_ms: int | None,
) -> list[Any]:
    if remaining_ms is None:
        async with context.list_connection_fn(context.database, None, context.request_session) as connection:
            return list(await context.fetch_page_fn(connection, fallback_query, merged_params_by_name))
    async with asyncio.timeout((remaining_ms / 1000.0) + _CLIENT_TIMEOUT_SLACK_SECONDS):
        async with _bounded_statement_timeout_scope(
            context.database,
            context.request_session,
            timeout_ms=remaining_ms,
            list_connection_fn=context.list_connection_fn,
        ) as connection:
            return list(await context.fetch_page_fn(connection, fallback_query, merged_params_by_name))


async def _try_nearby_parsed_fallbacks(
    context: NearbyFallbackContext,
    *,
    deadline: float | None = None,
) -> tuple[list[Any], ParsedProviderQuery]:
    from api.provider_name_search_sql import parsed_query_filter_clause
    from process.entity_address_cutover_contract import postgres_sqlstate

    parsed_query = context.parsed_query
    if parsed_query is None:
        return [], ParsedProviderQuery(raw="")
    for fallback_parsed in query_fallback_candidates(parsed_query):
        remaining_ms = None if deadline is None else int((deadline - time.monotonic()) * 1000)
        if remaining_ms is not None and remaining_ms < _NEARBY_FUZZY_MIN_REMAINING_MS:
            break
        predicate, fallback_params_by_name = parsed_query_filter_clause("d", fallback_parsed, base_param="q")
        fallback_query = replace(
            context.nearby_query,
            ilike_clause=f"\n            AND {predicate}",
            name_has_trigram=any(len(token) >= 3 for token in fallback_parsed.tokens),
        )
        merged_params_by_name = {**context.query_params_by_name, **fallback_params_by_name}
        try:
            candidate_entries = await _run_nearby_parsed_fallback_candidate(
                context, fallback_query, merged_params_by_name, remaining_ms=remaining_ms
            )
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as exc:
            if isinstance(exc, TimeoutError) or postgres_sqlstate(exc) == "57014":
                logger.debug("Bounded nearby parsed fallback timed out: %s", exc)
                break
            raise
        if candidate_entries:
            return candidate_entries, fallback_parsed
    return [], parsed_query


async def fetch_nearby_rows_with_fallbacks(context: NearbyFallbackContext) -> list[Any]:
    """Fetch nearby rows with zero-hit parsed fallbacks and bounded Stage-2 fuzzy fill."""

    deadline = time.monotonic() + _NEARBY_FALLBACK_BUDGET_SECONDS
    async with context.list_connection_fn(context.database, None, context.request_session) as connection:
        strict_entries = list(
            await context.fetch_page_fn(connection, context.nearby_query, context.query_params_by_name)
        )
    parsed_query = context.parsed_query
    if not context.can_run_fallbacks or parsed_query is None or parsed_query.exact_npi is not None:
        return strict_entries

    active_parsed = parsed_query
    if not strict_entries:
        strict_entries, active_parsed = await _try_nearby_parsed_fallbacks(context, deadline=deadline)
    strict_identities = _nearby_identities(strict_entries)
    if not should_run_stage2_fuzzy(active_parsed, len(strict_identities), context.limit):
        return strict_entries

    remaining_ms = int((deadline - time.monotonic()) * 1000)
    if remaining_ms < _NEARBY_FUZZY_MIN_REMAINING_MS:
        return strict_entries

    fuzzy_candidate_query = (
        active_parsed
        if fuzzy_name_filter_clause("d", active_parsed, base_param="_q_fuzzy") is not None
        else next(
            (
                candidate
                for candidate in query_fallback_candidates(parsed_query)
                if fuzzy_name_filter_clause("d", candidate, base_param="_q_fuzzy") is not None
            ),
            active_parsed,
        )
    )
    fuzzy_entries = await fetch_nearby_fuzzy_rows(
        context,
        fuzzy_candidate_query,
        timeout_ms=min(_FUZZY_DEFAULT_TIMEOUT_MS, remaining_ms),
    )
    return _append_capped_nearby_fuzzy_entries(
        strict_entries,
        fuzzy_entries,
        strict_identities=strict_identities,
        limit=context.limit,
    )


def ingest_search_provider_rows(
    provider_entries: Sequence[Any],
    providers_by_npi: dict[Any, dict[str, Any]],
    *,
    search_row_column_names: tuple[str, ...],
    address_table_sql: str,
    new_provider_fn: Callable[[Mapping[str, Any], Any, str], dict[str, Any]],
    build_location_fn: Callable[[Mapping[str, Any]], dict[str, Any]] | None,
    merge_provider_fn: Callable[[dict[str, Any], Mapping[str, Any], dict[str, Any]], None] | None,
) -> int | None:
    """Fold keyed or positional database rows into providers_by_npi and return any inline total."""

    provider_total: int | None = None
    for provider_entry in provider_entries:
        row_mapping = getattr(provider_entry, "_mapping", None)
        if row_mapping is None:
            row_mapping = {
                column_name: provider_entry[index]
                for index, column_name in enumerate(search_row_column_names)
                if index < len(provider_entry)
            }
        if provider_total is None and row_mapping.get("_provider_total") is not None:
            provider_total = int(row_mapping["_provider_total"])
        npi_value = (
            row_mapping.get("npi_code")
            or row_mapping.get("npi")
            or row_mapping.get("npi_1")
            or row_mapping.get("npi_2")
        )
        if npi_value is None:
            continue
        provider_by_field = providers_by_npi.get(npi_value)
        if provider_by_field is None:
            provider_by_field = new_provider_fn(row_mapping, npi_value, address_table_sql)
        if build_location_fn is not None and merge_provider_fn is not None:
            address_candidate = build_location_fn(row_mapping)
            merge_provider_fn(provider_by_field, row_mapping, address_candidate)
        providers_by_npi[npi_value] = provider_by_field
    return provider_total


@dataclass(frozen=True, slots=True)
class ListFallbackHydration:
    """Hydration context for appending fuzzy or exact-NPI base fallback rows."""

    database: Any
    request_session: Any
    address_table_sql: str
    provider_npi_sql: str
    search_npi_projection: str
    search_npi_column_names: tuple[str, ...]
    candidate_projection: str
    hydration_source: str
    hydration_clauses: tuple[str, ...]
    lateral_order_sql: str
    search_row_column_names: tuple[str, ...]
    is_fast_card_mode: bool
    new_provider_fn: Callable[[Mapping[str, Any], Any, str], dict[str, Any]]
    build_location_fn: Callable[[Mapping[str, Any]], dict[str, Any]]
    merge_provider_fn: Callable[[dict[str, Any], Mapping[str, Any], dict[str, Any]], None]
    list_connection_fn: Callable[..., Any] = _provider_list_connection


async def append_list_fuzzy_rows(
    hydration: ListFallbackHydration,
    providers_by_npi: dict[Any, dict[str, Any]],
    fallback_context: FuzzyFallbackContext,
) -> None:
    """Append bounded fuzzy fallback providers into providers_by_npi in similarity order."""

    fuzzy_npis = await fetch_fuzzy_fallback_npis(
        hydration.database,
        hydration.request_session,
        fallback_context,
        list_connection_fn=hydration.list_connection_fn,
    )
    if not fuzzy_npis:
        return
    fuzzy_hydration_sql = build_fuzzy_hydration_sql(
        search_npi_projection=hydration.search_npi_projection,
        candidate_projection=hydration.candidate_projection,
        hydration_source=hydration.hydration_source,
        hydration_clauses=hydration.hydration_clauses,
        provider_npi_sql=hydration.provider_npi_sql,
        lateral_order_sql=hydration.lateral_order_sql,
        is_card_mode=hydration.is_fast_card_mode,
    )
    async with hydration.list_connection_fn(hydration.database, None, hydration.request_session) as fuzzy_conn:
        fuzzy_entries = await fuzzy_conn.all(
            text(fuzzy_hydration_sql),
            **fallback_context.base_params_by_name,
            _fuzzy_npis=fuzzy_npis,
        )
    ingest_search_provider_rows(
        fuzzy_entries,
        providers_by_npi,
        search_row_column_names=hydration.search_row_column_names,
        address_table_sql=hydration.address_table_sql,
        new_provider_fn=hydration.new_provider_fn,
        build_location_fn=hydration.build_location_fn,
        merge_provider_fn=hydration.merge_provider_fn,
    )


async def append_exact_npi_base_row(
    hydration: ListFallbackHydration,
    providers_by_npi: dict[Any, dict[str, Any]],
    *,
    exact_npi: int,
    entity_type_code: int | None,
) -> None:
    """Append one base mrf.npi row when an unscoped exact-NPI query has no service addresses."""

    base_entries = await fetch_exact_npi_base_rows(
        hydration.database,
        hydration.request_session,
        exact_npi=exact_npi,
        search_npi_projection=hydration.search_npi_projection,
        entity_type_code=entity_type_code,
        list_connection_fn=hydration.list_connection_fn,
    )
    ingest_search_provider_rows(
        base_entries,
        providers_by_npi,
        search_row_column_names=("npi_code", *hydration.search_npi_column_names),
        address_table_sql=hydration.address_table_sql,
        new_provider_fn=hydration.new_provider_fn,
        build_location_fn=None,
        merge_provider_fn=None,
    )


_UNSCOPED_NPI_BLOCKING_FILTER_KEYS = (
    "classification",
    "specialization",
    "section",
    "display_name",
    "first_name",
    "last_name",
    "organization_name",
    "phone_digits",
    "address_key",
    "address_site_key",
    "zip_code",
    "provider_sex_code",
    "plan_network",
    "codes",
    "has_insurance",
    "city",
    "state",
    "plan_release_id",
    "procedure_internal_codes",
    "medication_internal_codes",
    "min_address_sources",
)

_TIERED_DISQUALIFYING_FILTER_KEYS = (
    "first_name",
    "last_name",
    "organization_name",
    "npi",
    "zip_code",
    "phone_digits",
    "address_key",
    "address_site_key",
    "plan_network",
)


def has_tiered_disqualifying_filters(
    filters_by_name: Mapping[str, Any],
    *,
    has_other_scope: bool,
) -> bool:
    """Return whether list_providers filters disqualify the tiered autocomplete relevance pool."""

    return has_other_scope or any(filters_by_name.get(key) for key in _TIERED_DISQUALIFYING_FILTER_KEYS)


def is_unscoped_exact_npi_query(
    filters_by_name: Mapping[str, Any],
    *,
    is_npi_in_q: bool,
    is_ordinary_provider_query: bool,
    has_explicit_score: bool,
) -> bool:
    """Return whether an empty exact-NPI-in-q search can fall back to the base mrf.npi table."""

    return (
        is_npi_in_q
        and is_ordinary_provider_query
        and not has_explicit_score
        and not any(filters_by_name.get(key) for key in _UNSCOPED_NPI_BLOCKING_FILTER_KEYS)
    )


async def maybe_append_list_fallbacks(
    hydration: ListFallbackHydration,
    providers_by_npi: dict[Any, dict[str, Any]],
    *,
    filters_by_name: Mapping[str, Any],
    query_params_by_name: Mapping[str, Any],
    eligible_address_clauses: Sequence[str],
    page_window: tuple[int, int],
    fallback_flags: tuple[bool, bool],
) -> None:
    """Append bounded fuzzy or unscoped exact-NPI base rows into providers_by_npi when needed."""

    start, limit = page_window
    can_run_fuzzy, can_run_exact_npi_base = fallback_flags
    if start != 0:
        return
    page_parsed_q = filters_by_name.get("parsed_q")
    entity_type_code = filters_by_name.get("entity_type_code")
    if (
        can_run_fuzzy
        and page_parsed_q is not None
        and should_run_stage2_fuzzy(page_parsed_q, len(providers_by_npi), limit)
    ):
        await append_list_fuzzy_rows(
            hydration,
            providers_by_npi,
            FuzzyFallbackContext(
                parsed_query=page_parsed_q,
                address_table_sql=hydration.address_table_sql,
                provider_npi_sql=hydration.provider_npi_sql,
                address_clauses=tuple(eligible_address_clauses),
                entity_type_code=entity_type_code,
                base_params_by_name=query_params_by_name,
                exclude_npis=tuple(int(npi_id) for npi_id in providers_by_npi),
                limit=limit - len(providers_by_npi),
            ),
        )
    exact_npi = filters_by_name.get("npi")
    if can_run_exact_npi_base and exact_npi is not None and not providers_by_npi:
        await append_exact_npi_base_row(
            hydration,
            providers_by_npi,
            exact_npi=exact_npi,
            entity_type_code=entity_type_code,
        )


def _append_unique_search_taxonomy(
    provider_by_field: dict[str, Any],
    taxonomy_by_field: Mapping[str, Any],
) -> None:
    """Append one public taxonomy after null-normalized deduplication."""

    taxonomy_by_field = {key: field_value for key, field_value in taxonomy_by_field.items() if field_value is not None}
    if not taxonomy_by_field:
        return
    taxonomy_identity_parts = tuple(
        sorted(
            (
                key,
                json.dumps(field_value, sort_keys=True, default=str),
            )
            for key, field_value in taxonomy_by_field.items()
        )
    )
    taxonomy_identities = provider_by_field.setdefault("_taxonomy_identities", set())
    if taxonomy_identity_parts in taxonomy_identities:
        return
    taxonomy_identities.add(taxonomy_identity_parts)
    provider_by_field["taxonomy_list"].append(taxonomy_by_field)


async def collect_list_results_with_fallbacks(
    get_results_fn: Callable[
        [int, int, dict[str, Any]], Awaitable[tuple[list[dict[str, Any]], int | None, dict[int, dict[str, Any]]]]
    ],
    *,
    start: int,
    limit: int,
    filters_by_name: dict[str, Any],
    can_run_fallbacks: bool,
) -> tuple[list[dict[str, Any]], int | None, dict[int, dict[str, Any]]]:
    """Run list_providers page lookup with zero-hit parsed fallbacks on page 1."""

    primary_rows, inline_total, summary_by_npi = await get_results_fn(start, limit, filters_by_name)
    if primary_rows or not can_run_fallbacks or start != 0:
        return primary_rows, inline_total, summary_by_npi
    parsed_query = filters_by_name.get("parsed_q")
    for fallback_parsed in query_fallback_candidates(parsed_query):
        fallback_filters_by_name = {**filters_by_name, "parsed_q": fallback_parsed}
        fallback_rows, fallback_total, fallback_summary = await get_results_fn(start, limit, fallback_filters_by_name)
        if fallback_rows:
            return fallback_rows, fallback_total, fallback_summary
    return primary_rows, inline_total, summary_by_npi


def _provider_display_name_from_mapping(mapping: Mapping[str, Any]) -> str:
    entity_code = str(mapping.get("entity_type_code") or "").strip()
    first_name = str(mapping.get("provider_first_name") or "").strip()
    last_name = str(mapping.get("provider_last_name") or "").strip()
    organization_name = str(mapping.get("provider_organization_name") or "").strip()
    if entity_code == "1":
        personal = " ".join(part for part in [first_name, last_name] if part).strip()
        if personal:
            return personal
    if organization_name:
        return organization_name
    fallback = " ".join(part for part in [first_name, last_name] if part).strip()
    return fallback or "Unknown"


def _provider_card_taxonomy_code(taxonomy_entry: Mapping[str, Any]) -> Any:
    return taxonomy_entry.get("taxonomy_code") or taxonomy_entry.get("healthcare_provider_taxonomy_code")


def _provider_card_taxonomy_display(taxonomy_entry: Mapping[str, Any]) -> Any:
    return taxonomy_entry.get("display") or taxonomy_entry.get("display_name")


def _provider_card_primary_taxonomy_display(taxonomy_entry: Mapping[str, Any]) -> Any:
    nested_taxonomy = taxonomy_entry.get("nucc_taxonomy")
    nested_display = nested_taxonomy.get("display_name") if isinstance(nested_taxonomy, Mapping) else None
    return _provider_card_taxonomy_display(taxonomy_entry) or nested_display


def _provider_card_primary_specialty(taxonomy_list: Any) -> dict[str, Any]:
    """Prefer a primary entry; break ties by taxonomy code, then display text."""

    taxonomy_entries = [
        dict(taxonomy_entry) for taxonomy_entry in (taxonomy_list or []) if isinstance(taxonomy_entry, Mapping)
    ]
    taxonomy_entries.sort(
        key=lambda entry: (
            str(_provider_card_taxonomy_code(entry) or ""),
            str(_provider_card_primary_taxonomy_display(entry) or ""),
        )
    )
    primary_taxonomy = next(
        (
            taxonomy_entry
            for taxonomy_entry in taxonomy_entries
            if taxonomy_entry.get("primary") is True
            or str(taxonomy_entry.get("healthcare_provider_primary_taxonomy_switch") or "").upper() == "Y"
        ),
        taxonomy_entries[0] if taxonomy_entries else {},
    )
    taxonomy_code = _provider_card_taxonomy_code(primary_taxonomy)
    taxonomy_display = _provider_card_primary_taxonomy_display(primary_taxonomy)
    if taxonomy_code and not taxonomy_display:
        taxonomy_display = next(
            (
                _provider_card_taxonomy_display(taxonomy_entry)
                for taxonomy_entry in taxonomy_entries
                if _provider_card_taxonomy_code(taxonomy_entry) == taxonomy_code
                and _provider_card_taxonomy_display(taxonomy_entry)
            ),
            None,
        )
    return {
        "taxonomy_code": taxonomy_code,
        "display": taxonomy_display,
    }


def _provider_card_zip5(raw_postal_code: Any) -> str | None:
    """Return a schema-valid ZIP5 from a ZIP5 or ZIP+4 value."""

    if raw_postal_code in (None, ""):
        return None
    match = re.fullmatch(r"\s*(\d{5})(?:-?\d{4})?\s*", str(raw_postal_code))
    return match.group(1) if match else None


def _provider_card_from_mapping(mapping: Mapping[str, Any]) -> dict[str, Any]:
    """Project one provider result into the compact doctor-search card shape."""

    raw_entity_type_code = mapping.get("entity_type_code")
    entity_type_code: int | None = None
    if raw_entity_type_code is not None:
        try:
            entity_type_code = int(raw_entity_type_code)
        except TypeError, ValueError:
            entity_type_code = None
    postal_code = mapping.get("zip5") or mapping.get("postal_code")
    provider_card_by_field = {
        "npi": mapping.get("npi") or mapping.get("npi_code"),
        "display_name": _provider_display_name_from_mapping(mapping),
        "entity_type": _entity_kind_from_code(entity_type_code),
        "credential": mapping.get("provider_credential_text"),
        "primary_specialty": _provider_card_primary_specialty(mapping.get("taxonomy_list")),
        "city": mapping.get("city") or mapping.get("city_name"),
        "state": (mapping.get("state") or mapping.get("state_code") or mapping.get("state_name")),
        "zip5": _provider_card_zip5(postal_code),
    }
    distance_miles = mapping.get("distance_miles")
    if distance_miles is None:
        distance_miles = mapping.get("distance")
    if distance_miles is not None:
        provider_card_by_field["distance_miles"] = distance_miles
    return provider_card_by_field
