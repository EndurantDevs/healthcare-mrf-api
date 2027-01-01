# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Terminology synonym resolution, procedure autocomplete queries, and provider-type filters."""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import sanic.exceptions
from sqlalchemy import and_, case, func, or_, select, text

from api.code_systems import INTERNAL_RX_CODE_SYSTEM
from api.network_read_execution import qualified_relation_sql
from api.pricing.parsing import INT_PATTERN, INTERNAL_CODE_SYSTEM, as_float, row_to_dict
from api.provider_detail_sql import any_string_filter
from db.models import PricingProcedure, TerminologySynonym

PROCEDURE_AUTOCOMPLETE_STOPWORDS = frozenset({"a", "an", "the", "of", "for", "to"})
_TERMINOLOGY_TABLE_FULLNAME = TerminologySynonym.__table__.fullname
_PROCEDURE_TABLE_FULLNAME = PricingProcedure.__table__.fullname

PROCEDURE_AUTOCOMPLETE_TERMINOLOGY_SQL = text(
    f"""
    WITH hits AS MATERIALIZED (
        SELECT t.domain, t.term_key, t.target_system, t.target_code,
               search.search_index
          FROM {_TERMINOLOGY_TABLE_FULLNAME} AS t
          CROSS JOIN jsonb_array_elements_text(CAST(:search_terms AS jsonb))
                     WITH ORDINALITY AS search(search_term, search_index)
         WHERE t.domain = 'procedure'
           AND (CAST(:target_system AS text) IS NULL
                OR upper(t.target_system) = CAST(:target_system AS text))
           AND t.term_key LIKE '%' || search.search_term || '%'
    ),
    mode AS MATERIALIZED (
        SELECT coalesce(bool_or(search_index = 1), false) AS has_full_match
          FROM hits
    ),
    target_scores AS MATERIALIZED (
        SELECT target_system, target_code,
               count(DISTINCT search_index) FILTER (WHERE search_index > 1)
                   AS matched_token_count,
               max(search_index) FILTER (WHERE search_index > 1)
                   AS rightmost_token
          FROM hits
         GROUP BY target_system, target_code
    ),
    chosen_keys AS (
        SELECT DISTINCT ON (h.domain, h.term_key, h.target_system, h.target_code)
               h.domain, h.term_key, h.target_system, h.target_code,
               mode.has_full_match, scores.matched_token_count,
               coalesce(scores.rightmost_token, 0) AS rightmost_token
          FROM hits AS h
          CROSS JOIN mode
          JOIN target_scores AS scores USING (target_system, target_code)
         WHERE (mode.has_full_match AND h.search_index = 1)
            OR (NOT mode.has_full_match AND h.search_index > 1
                AND scores.matched_token_count >= :minimum_token_matches)
         ORDER BY h.domain, h.term_key, h.target_system, h.target_code,
                  h.search_index DESC
    )
    SELECT t.*
      FROM chosen_keys AS chosen
      JOIN {_TERMINOLOGY_TABLE_FULLNAME} AS t
        USING (domain, term_key, target_system, target_code)
     ORDER BY
        CASE WHEN chosen.has_full_match THEN
            CASE
                WHEN t.term_key = :full_term THEN 0
                WHEN t.term_key LIKE :full_term || '%' THEN 1
                WHEN lower(coalesce(t.synonym, '')) LIKE :full_term || '%' THEN 2
                ELSE 3
            END
            ELSE 0
        END,
        CASE WHEN NOT chosen.has_full_match
                  AND t.term_key LIKE 'anesthesia %'
             THEN 1 ELSE 0 END,
        CASE WHEN NOT chosen.has_full_match
             THEN chosen.matched_token_count ELSE 0 END DESC,
        CASE WHEN NOT chosen.has_full_match
             THEN chosen.rightmost_token ELSE 0 END DESC,
        t.confidence DESC NULLS LAST, t.is_broad ASC, t.synonym ASC,
        t.target_system ASC, t.target_code ASC
     LIMIT :limit
    """
)

PROCEDURE_AUTOCOMPLETE_CATALOG_TEMPLATE = f"""
    WITH matched_source AS MATERIALIZED (
        SELECT p.procedure_code, p.reported_code, p.service_description
          FROM {{procedure_relation}} AS p
         WHERE (CAST(:year AS integer) IS NULL
                OR p.source_year <= CAST(:year AS integer))
           AND (lower(coalesce(nullif(p.service_description, ''),
                               p.reported_code)) LIKE :q_like ESCAPE E'\\\\'
                OR lower(p.reported_code) LIKE :q_like ESCAPE E'\\\\'
                OR p.procedure_code::text LIKE :q_like ESCAPE E'\\\\')
    ),
    source AS MATERIALIZED (
        SELECT matched.procedure_code,
               upper(btrim(matched.reported_code)) AS service_code,
               nullif(btrim(matched.service_description), '') AS service_desc,
               coalesce(nullif(btrim(matched.service_description), ''),
                        upper(btrim(matched.reported_code))) AS display_name
          FROM matched_source AS matched
         WHERE coalesce(btrim(matched.reported_code), '') <> ''
           AND upper(btrim(matched.reported_code)) ~ '^[A-Z0-9]{{5}}$'
           AND upper(btrim(matched.reported_code)) ~ '[0-9]'
    ),
    derived AS (
        SELECT src.display_name, src.service_desc,
               catalog.target_system, catalog.target_code
          FROM source AS src
          CROSS JOIN LATERAL (
              VALUES
                  (
                      CASE
                          WHEN src.service_code ~ '^[0-9]{{5}}$' THEN 'CPT'
                          WHEN src.service_code ~ '^D[0-9]{{4}}$' THEN 'CDT'
                          ELSE 'HCPCS'
                      END::text,
                      src.service_code::text
                  ),
                  ('{INTERNAL_CODE_SYSTEM}'::text, src.procedure_code::text),
                  (
                      'HCPCS'::text,
                      CASE
                          WHEN src.service_code ~ '^[0-9]{{5}}$'
                            OR src.service_code ~ '^D[0-9]{{4}}$'
                          THEN src.service_code::text
                      END
                  )
          ) AS catalog(target_system, target_code)
         WHERE catalog.target_code IS NOT NULL
    )
    SELECT target_system AS code_system, target_code AS code,
           display_name, service_desc AS short_description,
           'cms_physician_provider_service'::text AS source
      FROM derived
     WHERE (CAST(:target_system AS text) IS NULL
            OR target_system = CAST(:target_system AS text))
       AND (lower(display_name) LIKE :q_like ESCAPE E'\\\\'
            OR lower(target_code) LIKE :q_like ESCAPE E'\\\\')
     ORDER BY
        CASE
            WHEN lower(display_name) LIKE :q_prefix ESCAPE E'\\\\' THEN 0
            WHEN lower(target_code) LIKE :q_prefix ESCAPE E'\\\\' THEN 2
            ELSE 3
        END,
        display_name ASC NULLS LAST, target_system ASC, target_code ASC
     LIMIT :limit
    """

PROCEDURE_AUTOCOMPLETE_CATALOG_SQL = text(
    PROCEDURE_AUTOCOMPLETE_CATALOG_TEMPLATE.replace("{procedure_relation}", _PROCEDURE_TABLE_FULLNAME)
)


@dataclass(frozen=True)
class TerminologyDeps:
    """Runtime dependencies injected from ``api.endpoint.pricing``."""

    schema: str
    terminology_synonym_table: Any
    procedure_autocomplete_stopwords: frozenset[str]
    procedure_autocomplete_terminology_sql: Any
    procedure_autocomplete_catalog_template: str
    procedure_autocomplete_catalog_sql: Any
    is_table_available: Callable[..., Awaitable[bool]]
    is_terminology_available: Callable[..., Awaitable[bool]]
    query_terminology: Callable[..., Awaitable[list[dict[str, Any]]]]
    terminology_item: Callable[[dict[str, Any]], dict[str, Any]]
    resolve_provider_type_terms: Callable[..., Awaitable[dict[str, Any]]]
    provider_type_search_terms: Callable[..., list[str]]
    resolve_code_context: Callable[..., Awaitable[dict[str, Any]]]
    rx_terminology_candidates: Callable[..., tuple[set[str], list[Any]]]
    claims_dictionary_tables: Callable[[Any], Any]
    logger: Any
    normalize_term_key: Callable[[Any], str]


def normalize_term_key(value: Any) -> str:
    """Normalize free text into a space-delimited lowercase alphanumeric term key."""
    text_value = str(value or "").strip().lower()
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", text_value)).strip()


def parse_csv_terms(raw: Any) -> list[str]:
    """Split a comma-separated query string into stripped non-empty terms."""
    return [part.strip() for part in str(raw or "").split(",") if part.strip()]


def terminology_item(row: dict[str, Any]) -> dict[str, Any]:
    """Serialize one terminology synonym table row into the public API response shape."""
    metadata_raw = row.get("metadata_json")
    metadata: dict[str, Any] = {}
    if metadata_raw:
        try:
            metadata = json.loads(metadata_raw)
        except TypeError, ValueError:
            metadata = {"raw": metadata_raw}
    return {
        "domain": row.get("domain"),
        "term": row.get("synonym"),
        "term_key": row.get("term_key"),
        "term_type": row.get("term_type"),
        "target_system": row.get("target_system"),
        "target_code": row.get("target_code"),
        "target_display": row.get("target_display"),
        "canonical_term": row.get("canonical_term"),
        "is_broad": bool(row.get("is_broad")),
        "confidence": as_float(row.get("confidence")),
        "source": row.get("source"),
        "source_attribution": row.get("source_attribution"),
        "license_status": row.get("license_status"),
        "metadata": metadata,
    }


async def is_terminology_available(session: Any, *, deps: TerminologyDeps) -> bool:
    """Return true when the terminology synonym table is available in the active schema."""
    return await deps.is_table_available(session, deps.terminology_synonym_table.name)


async def query_terminology(
    session: Any,
    *,
    domain: str,
    term: Any,
    exact: bool = False,
    target_systems: tuple[str, ...] | None = None,
    include_broad: bool = True,
    limit: int = 50,
    deps: TerminologyDeps,
) -> list[dict[str, Any]]:
    """Find bounded terminology matches with exact and broad-match controls."""
    term_text = str(term or "").strip()
    term_key = deps.normalize_term_key(term_text)
    if not term_key or not await deps.is_terminology_available(session):
        return []

    synonym_table = deps.terminology_synonym_table
    synonym_lower = func.lower(func.coalesce(synonym_table.c.synonym, ""))
    target_code_lower = func.lower(func.coalesce(synonym_table.c.target_code, ""))
    q_like = f"%{term_text.lower()}%"
    key_like = f"%{term_key}%"
    filters = [synonym_table.c.domain == domain]
    if exact:
        filters.append(synonym_table.c.term_key == term_key)
    else:
        filters.append(
            or_(
                synonym_table.c.term_key.like(key_like),
                synonym_lower.like(q_like),
                target_code_lower.like(q_like),
            )
        )
    if target_systems:
        systems = tuple(system.upper() for system in target_systems)
        filters.append(any_string_filter(func.upper(synonym_table.c.target_system), systems, "systems"))
    if not include_broad:
        filters.append(synonym_table.c.is_broad.is_(False))

    ranking = case(
        (synonym_table.c.term_key == term_key, 0),
        (synonym_table.c.term_key.like(f"{term_key}%"), 1),
        (synonym_lower.like(f"{term_text.lower()}%"), 2),
        else_=3,
    )
    query = (
        select(synonym_table)
        .where(and_(*filters))
        .order_by(
            ranking.asc(),
            synonym_table.c.confidence.desc().nullslast(),
            synonym_table.c.is_broad.asc(),
            synonym_table.c.synonym.asc(),
            synonym_table.c.target_system.asc(),
            synonym_table.c.target_code.asc(),
        )
        .limit(limit)
    )
    terminology_result = await session.execute(query)
    return [deps.terminology_item(row_to_dict(terminology_row)) for terminology_row in terminology_result]


async def query_procedure_autocomplete_terminology(
    session: Any,
    *,
    search_query: str,
    target_systems: tuple[str, ...] | None,
    full_phrase_only: bool = False,
    limit: int,
    deps: TerminologyDeps,
) -> list[dict[str, Any]] | None:
    """Query procedure terminology using full-phrase preference with bounded token fallback."""
    normalized_tokens = deps.normalize_term_key(search_query).split()
    # shortcut: Three tokens bound latency; add trigram indexes before raising this.
    search_tokens = tuple(
        dict.fromkeys(
            token
            for token in normalized_tokens
            if len(token) > 1 and token not in deps.procedure_autocomplete_stopwords
        )
    )[-3:]
    full_term = " ".join(normalized_tokens)
    if len(normalized_tokens) < 2 or full_phrase_only:
        return await deps.query_terminology(
            session,
            domain="procedure",
            term=full_term,
            exact=False,
            target_systems=target_systems,
            include_broad=True,
            limit=limit,
        )
    if not search_tokens:
        return []
    if not await deps.is_terminology_available(session):
        return None

    terminology_result = await session.execute(
        deps.procedure_autocomplete_terminology_sql,
        {
            "search_terms": json.dumps((full_term, *search_tokens)),
            "full_term": full_term,
            "target_system": target_systems[0] if target_systems else None,
            # One-token OR surfaced unrelated tear-duct matches in dev.
            "minimum_token_matches": min(2, len(search_tokens)),
            "limit": limit,
        },
    )
    return [deps.terminology_item(row_to_dict(terminology_row)) for terminology_row in terminology_result]


async def query_procedure_autocomplete_catalog(
    session: Any,
    *,
    search_query: str,
    target_systems: tuple[str, ...] | None,
    year: int | None,
    limit: int,
    deps: TerminologyDeps,
) -> list[dict[str, Any]]:
    """Query the live procedure catalog with literal substring semantics."""
    escaped_query = search_query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    catalog_query = deps.procedure_autocomplete_catalog_sql
    if getattr(session, "info", {}).get("api_reader_verified") is True:
        catalog_query = text(
            deps.procedure_autocomplete_catalog_template.replace(
                "{procedure_relation}",
                qualified_relation_sql(deps.schema, PricingProcedure.__tablename__),
            )
        )
    catalog_result = await session.execute(
        catalog_query,
        {
            "q_like": f"%{escaped_query}%",
            "q_prefix": f"{escaped_query}%",
            "target_system": target_systems[0] if target_systems else None,
            "year": year,
            "limit": limit,
        },
    )
    return [row_to_dict(catalog_row) for catalog_row in catalog_result]


async def resolve_provider_type_terms(
    session: Any,
    terms: list[str],
    *,
    deps: TerminologyDeps,
) -> dict[str, Any]:
    """Resolve input provider-type or taxonomy terms to deduplicated canonical provider types."""
    matches: list[dict[str, Any]] = []
    provider_types: list[str] = []
    seen_provider_types: set[str] = set()
    seen_match_keys: set[tuple[str, str, str]] = set()
    for term in terms:
        terminology_rows = await deps.query_terminology(
            session,
            domain="provider_type",
            term=term,
            exact=True,
            include_broad=True,
            limit=25,
        )
        for terminology_match in terminology_rows:
            match_key = (
                str(terminology_match.get("target_system") or ""),
                str(terminology_match.get("target_code") or ""),
                str(terminology_match.get("term_key") or ""),
            )
            if match_key not in seen_match_keys:
                seen_match_keys.add(match_key)
                matches.append(terminology_match)
            if str(terminology_match.get("target_system") or "").upper() != "PROVIDER_TYPE":
                if str(terminology_match.get("target_system") or "").upper() != "NUCC":
                    continue
                provider_type = str(
                    terminology_match.get("canonical_term") or terminology_match.get("target_display") or ""
                ).strip()
            else:
                provider_type = str(terminology_match.get("target_code") or "").strip()
            provider_type_key = provider_type.lower()
            if provider_type and provider_type_key not in seen_provider_types:
                seen_provider_types.add(provider_type_key)
                provider_types.append(provider_type)
    return {
        "input_terms": terms,
        "provider_types": provider_types,
        "matches": matches,
        "matched": bool(matches),
    }


def provider_type_search_terms(
    args: Any,
    specialty: str | None,
    *,
    parse_csv_terms_fn: Callable[[Any], list[str]] = parse_csv_terms,
    normalize_term_key_fn: Callable[[Any], str] = normalize_term_key,
) -> list[str]:
    """Collect deduplicated provider-type and taxonomy terms from request query arguments."""
    terms: list[str] = []
    for raw_term in (
        specialty,
        args.get("provider_type"),
        args.get("classification"),
        args.get("taxonomy_classification"),
        args.get("taxonomy_specialization"),
        args.get("taxonomy_code"),
    ):
        if raw_term:
            terms.append(str(raw_term).strip())
    terms.extend(parse_csv_terms_fn(args.get("taxonomy_codes")))
    seen_term_keys: set[str] = set()
    deduped_terms: list[str] = []
    for term in terms:
        key = normalize_term_key_fn(term)
        if key and key not in seen_term_keys:
            seen_term_keys.add(key)
            deduped_terms.append(term)
    return deduped_terms


async def provider_type_filter_clause(
    session: Any,
    args: Any,
    provider_type_column: Any,
    specialty: str | None,
    *,
    deps: TerminologyDeps,
) -> tuple[Any | None, dict[str, Any] | None]:
    """Build the SQL predicate and resolution metadata for provider-type query filters."""
    terms = deps.provider_type_search_terms(args, specialty)
    if not terms:
        return None, None
    resolution = await deps.resolve_provider_type_terms(session, terms)
    provider_types = resolution.get("provider_types") or []
    if provider_types:
        lowered_provider_types = [
            str(provider_type).strip().lower() for provider_type in provider_types if str(provider_type).strip()
        ]
        return (
            any_string_filter(func.lower(func.trim(provider_type_column)), lowered_provider_types, "provider_types"),
            resolution,
        )
    if specialty:
        return func.lower(provider_type_column).like(f"%{specialty}%"), resolution
    return None, resolution


async def internal_procedure_codes_from_terminology(
    session: Any,
    terminology_rows: list[dict[str, Any]],
    *,
    deps: TerminologyDeps,
) -> list[int]:
    """Expand up to 40 terminology matches into sorted internal integer procedure codes."""
    internal_codes: set[int] = set()
    seen_pairs: set[tuple[str, str]] = set()
    for terminology_row in terminology_rows[:40]:
        system = str(terminology_row.get("target_system") or "").strip().upper()
        code = str(terminology_row.get("target_code") or "").strip().upper()
        if not system or not code:
            continue
        pair = (system, code)
        if pair in seen_pairs:
            continue
        seen_pairs.add(pair)
        if system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code):
            internal_codes.add(int(code))
            continue
        try:
            context = await deps.resolve_code_context(session, system, code, expand_codes=False)
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as exc:
            deps.logger.debug("Skipping procedure terminology code context expansion: %s", exc)
            continue
        internal_codes.update(
            int(code_token)
            for code_token in context.get("internal_codes", [])
            if INT_PATTERN.fullmatch(str(code_token))
        )
    return sorted(internal_codes)


def rx_terminology_candidates(
    terminology_rows: list[dict[str, Any]],
    code_crosswalk_table: Any,
) -> tuple[set[str], list[Any]]:
    """Build bounded internal codes and external crosswalk predicates."""
    internal_codes: set[str] = set()
    external_clauses = []
    for terminology_row in terminology_rows[:60]:
        system = str(terminology_row.get("target_system") or "").strip().upper()
        code = str(terminology_row.get("target_code") or "").strip().upper()
        if not system or not code:
            continue
        if system == INTERNAL_RX_CODE_SYSTEM:
            internal_codes.add(code)
        else:
            external_clauses.append(
                and_(
                    func.upper(code_crosswalk_table.c.from_system) == system,
                    func.upper(code_crosswalk_table.c.from_code) == code,
                    func.upper(code_crosswalk_table.c.to_system) == INTERNAL_RX_CODE_SYSTEM,
                )
            )
    return internal_codes, external_clauses


async def internal_rx_codes_from_terminology(
    session: Any,
    terminology_rows: list[dict[str, Any]],
    *,
    deps: TerminologyDeps,
) -> list[str]:
    """Expand terminology matches into sorted internal prescription codes via crosswalk lookup."""
    code_crosswalk_table = deps.claims_dictionary_tables(session)[1]
    internal_codes, external_clauses = deps.rx_terminology_candidates(terminology_rows, code_crosswalk_table)
    if external_clauses:
        try:
            crosswalk_query = await session.execute(
                select(code_crosswalk_table.c.to_code).where(or_(*external_clauses))
            )
            for crosswalk_row in crosswalk_query:
                internal_code = (
                    str(crosswalk_row[0] if not isinstance(crosswalk_row, dict) else crosswalk_row.get("to_code") or "")
                    .strip()
                    .upper()
                )
                if internal_code:
                    internal_codes.add(internal_code)
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as exc:
            deps.logger.debug("Skipping rx terminology crosswalk expansion: %s", exc)
    return sorted(internal_codes)
