# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Autocomplete, terminology resolution, procedure-taxonomy, and specialty listing services."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, NamedTuple

import sanic.exceptions
from sanic import response
from sqlalchemy import and_, case, func, literal, literal_column, or_, select

from api.code_systems import INTERNAL_RX_CODE_SYSTEM, default_request_code_system
from api.endpoint.pagination import PaginationParams, parse_pagination
from api.pricing.parsing import (
    INT_PATTERN,
    INTERNAL_CODE_SYSTEM,
    MAX_LIMIT,
    PROCEDURE_SEARCH_ZIP_RADIUS_DEFAULT_MILES,
    apply_ordering,
    as_float,
    get_session,
    is_boolean_arg_enabled,
    normalize_code,
    normalize_code_system,
    normalize_order,
    normalize_query_text,
    normalize_zip5,
    parse_int,
    parse_setting_key,
    parse_zip_radius_miles,
    row_to_dict,
)
from api.pricing.taxonomy_evidence import (
    apply_prescription_code_preferences,
    classify_procedure_taxonomy_resolution,
)
from api.provider_detail_sql import any_bigint_filter, any_string_filter


@dataclass(frozen=True)
class AutocompleteDeps:
    """Injected table metadata and lookup hooks for autocomplete and terminology endpoints."""

    default_year: int | None
    provider_table: Any
    provider_procedure_table: Any
    provider_prescription_table: Any
    provider_prescription_autocomplete_table: Any
    prescription_autocomplete_fingerprint_sql: str
    is_table_available: Callable[[Any, str], Awaitable[bool]]
    resolve_year: Callable[[Any, Any, int | None], Awaitable[tuple[int, str]]]
    query_terminology: Callable[..., Awaitable[list[dict[str, Any]]]]
    resolve_provider_type_terms: Callable[..., Awaitable[dict[str, Any]]]
    provider_type_filter_clause: Callable[..., Awaitable[tuple[Any, Any]]]
    internal_procedure_codes_from_terminology: Callable[[Any, list[dict[str, Any]]], Awaitable[list[int]]]
    internal_rx_codes_from_terminology: Callable[[Any, list[dict[str, Any]]], Awaitable[list[str]]]
    query_procedure_autocomplete_catalog: Callable[..., Awaitable[list[dict[str, Any]]]]
    query_procedure_autocomplete_terminology: Callable[..., Awaitable[list[dict[str, Any]] | None]]
    resolve_internal_codes_for_request: Callable[..., Awaitable[tuple[list[int], dict[str, Any]]]]
    load_procedure_taxonomy_evidence: Callable[..., Awaitable[list[dict[str, Any]]]]
    resolve_external_rx_codes_for_internal: Callable[[Any, list[str]], Awaitable[dict[str, dict[str, list[str]]]]]
    zip_radius_rows: Callable[..., Awaitable[list[dict[str, Any]]]]
    procedure_taxonomy_code_context: Callable[..., Awaitable[tuple[list[int], dict[str, Any]]]] | None = None
    load_prescription_autocomplete_page: Callable[..., Awaitable[tuple[list[dict[str, Any]], int]]] | None = None


def provider_type_autocomplete_items(
    provider_type_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Deduplicate and rank provider-type terminology matches."""

    provider_type_items_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for provider_type_row in provider_type_rows:
        target_system = str(provider_type_row.get("target_system") or "").upper()
        target_code = str(provider_type_row.get("target_code") or "")
        key = (target_system, target_code)
        current_item_by_field: dict[str, Any] | None = provider_type_items_by_key.get(key)
        if current_item_by_field is None:
            current_item_by_field = {
                "term": (
                    provider_type_row.get("target_display")
                    or provider_type_row.get("canonical_term")
                    or provider_type_row.get("term")
                ),
                "provider_type": target_code if target_system == "PROVIDER_TYPE" else None,
                "target_system": target_system,
                "target_code": target_code,
                "canonical_term": provider_type_row.get("canonical_term"),
                "aliases": set(),
                "sources": set(),
                "matches": [],
            }
            provider_type_items_by_key[key] = current_item_by_field
        aliases: set[str] = current_item_by_field["aliases"]
        provider_type_sources: set[str] = current_item_by_field["sources"]
        matches: list[dict[str, Any]] = current_item_by_field["matches"]
        if provider_type_row.get("term"):
            aliases.add(str(provider_type_row["term"]))
        if provider_type_row.get("source"):
            provider_type_sources.add(str(provider_type_row["source"]))
        if len(matches) < 5:
            matches.append(provider_type_row)

    ordered_provider_type_items: list[dict[str, Any]] = []
    for item_by_field in provider_type_items_by_key.values():
        item_by_field["aliases"] = sorted(item_by_field["aliases"], key=lambda value: value.lower())
        item_by_field["sources"] = sorted(item_by_field["sources"])
        ordered_provider_type_items.append(item_by_field)
    ordered_provider_type_items.sort(
        key=lambda item_by_field: (
            0 if item_by_field.get("provider_type") else 1,
            str(item_by_field.get("term") or "").lower(),
        )
    )
    return ordered_provider_type_items


async def execute_autocomplete_provider_types(
    request: Any,
    *,
    deps: AutocompleteDeps,
) -> Any:
    """Return paginated provider-type or specialty autocomplete matches."""

    session = get_session(request)
    args = request.args
    pagination = parse_pagination(args, default_limit=20, max_limit=100)
    search_query = normalize_query_text(args.get("q"), "q", min_len=2)
    provider_type_rows = await deps.query_terminology(
        session,
        domain="provider_type",
        term=search_query,
        exact=False,
        include_broad=True,
        limit=max((pagination.offset + pagination.limit) * 5, 100),
    )
    ordered_provider_type_items = provider_type_autocomplete_items(provider_type_rows)
    total = len(ordered_provider_type_items)
    page_items = ordered_provider_type_items[pagination.offset : pagination.offset + pagination.limit]
    return response.json(
        {
            "items": page_items,
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "q": search_query,
                "data_status": "available" if provider_type_rows else "empty_or_unavailable",
            },
        }
    )


async def execute_resolve_provider_type(
    request: Any,
    *,
    deps: AutocompleteDeps,
) -> Any:
    """Resolve a provider type or specialty query to canonical terminology matches."""

    session = get_session(request)
    search_query = normalize_query_text(request.args.get("q"), "q", min_len=2)
    resolution = await deps.resolve_provider_type_terms(session, [search_query])
    return response.json(
        {
            "items": resolution.get("matches", []),
            "provider_types": resolution.get("provider_types", []),
            "query": {
                "q": search_query,
                "matched": bool(resolution.get("matches")),
            },
        }
    )


async def execute_resolve_procedure_term(
    request: Any,
    *,
    deps: AutocompleteDeps,
) -> Any:
    """Resolve a procedure or service term to catalog and internal codes."""

    session = get_session(request)
    args = request.args
    search_term = normalize_query_text(args.get("q"), "q", min_len=2)
    is_exact = is_boolean_arg_enabled(args.get("exact"), "exact", default=True)
    include_broad = is_boolean_arg_enabled(args.get("include_broad"), "include_broad", default=True)
    procedure_rows = await deps.query_terminology(
        session,
        domain="procedure",
        term=search_term,
        exact=is_exact,
        include_broad=include_broad,
        limit=100,
    )
    internal_codes = await deps.internal_procedure_codes_from_terminology(session, procedure_rows)
    return response.json(
        {
            "items": procedure_rows,
            "internal_codes": [str(internal_code) for internal_code in internal_codes],
            "resolved_codes": [
                {
                    "code_system": procedure_row.get("target_system"),
                    "code": procedure_row.get("target_code"),
                }
                for procedure_row in procedure_rows
            ],
            "query": {
                "q": search_term,
                "exact": is_exact,
                "include_broad": include_broad,
                "matched": bool(procedure_rows),
            },
        }
    )


async def execute_resolve_medication_term(
    request: Any,
    *,
    deps: AutocompleteDeps,
) -> Any:
    """Resolve a medication term to terminology matches and internal codes."""

    session = get_session(request)
    args = request.args
    search_term = normalize_query_text(args.get("q"), "q", min_len=2)
    is_exact = is_boolean_arg_enabled(args.get("exact"), "exact", default=True)
    medication_rows = await deps.query_terminology(
        session,
        domain="medication",
        term=search_term,
        exact=is_exact,
        include_broad=True,
        limit=100,
    )
    internal_codes = await deps.internal_rx_codes_from_terminology(session, medication_rows)
    return response.json(
        {
            "items": medication_rows,
            "internal_codes": internal_codes,
            "resolved_codes": [
                {
                    "code_system": medication_row.get("target_system"),
                    "code": medication_row.get("target_code"),
                }
                for medication_row in medication_rows
            ],
            "query": {
                "q": search_term,
                "exact": is_exact,
                "matched": bool(medication_rows),
            },
        }
    )


def _raw_procedure_autocomplete_items(
    terminology_rows: list[dict[str, Any]],
    code_catalog_rows: list[dict[str, Any]],
    *,
    include_matches: bool,
) -> list[dict[str, Any]]:
    procedure_items: list[dict[str, Any]] = []
    for term_row in terminology_rows:
        code_system = str(term_row.get("target_system") or "").upper()
        code_value = str(term_row.get("target_code") or "").upper()
        term = str(term_row.get("canonical_term") or term_row.get("term") or code_value).strip()
        if not term:
            continue
        procedure_items.append(
            {
                "term": term,
                "matched_term": term_row.get("term"),
                "code_systems": [code_system] if code_system else [],
                "codes": [{"code_system": code_system, "code": code_value}] if code_system and code_value else [],
                "internal_codes": [code_value]
                if code_system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code_value)
                else [],
                "sources": [term_row.get("source")] if term_row.get("source") else [],
                **({"terminology_match": term_row} if include_matches else {}),
            }
        )
    for code_catalog_row in code_catalog_rows:
        display_name = str(
            code_catalog_row.get("display_name")
            or code_catalog_row.get("short_description")
            or code_catalog_row.get("code")
            or ""
        ).strip()
        if not display_name:
            continue
        code_system = str(code_catalog_row.get("code_system") or "").upper()
        code_value = str(code_catalog_row.get("code") or "").upper()
        procedure_items.append(
            {
                "term": display_name,
                "code_systems": [code_system] if code_system else [],
                "codes": [{"code_system": code_system, "code": code_value}] if code_system and code_value else [],
                "internal_codes": [code_value]
                if code_system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code_value)
                else [],
                "sources": [code_catalog_row.get("source")] if code_catalog_row.get("source") else [],
            }
        )
    return procedure_items


def _merge_procedure_autocomplete_entry(
    items_by_term: dict[str, dict[str, Any]],
    *,
    term: str,
    code_system: str,
    code_value: str,
    source_name: Any,
    match_row: dict[str, Any] | None,
    max_codes_per_term: int,
) -> None:
    term_key = term.lower()
    entry_by_field: dict[str, Any] | None = items_by_term.get(term_key)
    if entry_by_field is None:
        entry_by_field = {
            "term": term,
            "code_systems": set(),
            "codes": [],
            "internal_codes": set(),
            "sources": set(),
            "_seen_codes": set(),
            "matches": [],
        }
        items_by_term[term_key] = entry_by_field
    entry_sources: set[str] = entry_by_field["sources"]
    matches: list[dict[str, Any]] = entry_by_field["matches"]
    code_systems: set[str] = entry_by_field["code_systems"]
    seen_codes: set[tuple[str, str]] = entry_by_field["_seen_codes"]
    codes: list[dict[str, str]] = entry_by_field["codes"]
    internal_codes: set[str] = entry_by_field["internal_codes"]
    if source_name:
        entry_sources.add(str(source_name))
    if match_row is not None and len(matches) < 5:
        matches.append(match_row)
    if code_system:
        code_systems.add(code_system)
    if not (code_system and code_value):
        return
    pair = (code_system, code_value)
    if pair not in seen_codes and len(codes) < max_codes_per_term:
        seen_codes.add(pair)
        codes.append({"code_system": code_system, "code": code_value})
    if code_system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code_value):
        internal_codes.add(code_value)


def _deduped_procedure_autocomplete_items(
    terminology_rows: list[dict[str, Any]],
    code_catalog_rows: list[dict[str, Any]],
    *,
    include_matches: bool,
    max_codes_per_term: int,
) -> list[dict[str, Any]]:
    items_by_term: dict[str, dict[str, Any]] = {}
    for term_row in terminology_rows:
        term = str(
            term_row.get("canonical_term") or term_row.get("target_display") or term_row.get("term") or ""
        ).strip()
        if term:
            _merge_procedure_autocomplete_entry(
                items_by_term,
                term=term,
                code_system=str(term_row.get("target_system") or "").upper(),
                code_value=str(term_row.get("target_code") or "").upper(),
                source_name=term_row.get("source"),
                match_row=term_row,
                max_codes_per_term=max_codes_per_term,
            )
    for code_catalog_row in code_catalog_rows:
        term = str(
            code_catalog_row.get("display_name")
            or code_catalog_row.get("short_description")
            or code_catalog_row.get("code")
            or ""
        ).strip()
        if term:
            _merge_procedure_autocomplete_entry(
                items_by_term,
                term=term,
                code_system=str(code_catalog_row.get("code_system") or "").upper(),
                code_value=str(code_catalog_row.get("code") or "").upper(),
                source_name=code_catalog_row.get("source"),
                match_row=None,
                max_codes_per_term=max_codes_per_term,
            )
    return [
        {
            "term": entry_by_field["term"],
            "code_systems": sorted(entry_by_field["code_systems"]),
            "codes": sorted(
                entry_by_field["codes"],
                key=lambda code_item: (code_item["code_system"], code_item["code"]),
            ),
            "internal_codes": sorted(
                entry_by_field["internal_codes"],
                key=lambda internal_code: int(internal_code),
            ),
            "sources": sorted(entry_by_field["sources"]),
            **({"matches": entry_by_field.get("matches") or []} if include_matches else {}),
        }
        for entry_by_field in items_by_term.values()
    ]


async def _load_procedure_autocomplete_rows(
    session: Any,
    *,
    search_query: str,
    target_systems: tuple[str, ...] | None,
    year: int | None,
    deps: AutocompleteDeps,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    fetch_limit = 3000
    code_catalog_rows = await deps.query_procedure_autocomplete_catalog(
        session,
        search_query=search_query,
        target_systems=target_systems,
        year=year,
        limit=fetch_limit,
    )
    terminology_rows = await deps.query_procedure_autocomplete_terminology(
        session,
        search_query=search_query,
        target_systems=target_systems,
        full_phrase_only=bool(code_catalog_rows),
        limit=min(fetch_limit, 500),
    )
    if terminology_rows is None:
        return code_catalog_rows, []
    if code_catalog_rows:
        terminology_rows = [
            terminology_row
            for terminology_row in terminology_rows
            if terminology_row.get("source") != "healthporta_code_catalog"
        ]
    return code_catalog_rows, terminology_rows


def _procedure_autocomplete_response(
    ordered_items: list[dict[str, Any]],
    pagination: PaginationParams,
    query_by_field: dict[str, Any],
) -> Any:
    return response.json(
        {
            "items": ordered_items[pagination.offset : pagination.offset + pagination.limit],
            "pagination": {
                "total": len(ordered_items),
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": query_by_field,
        }
    )


async def execute_autocomplete_procedures(
    request: Any,
    *,
    deps: AutocompleteDeps,
) -> Any:
    """Return paginated procedure or service autocomplete matches."""

    session = get_session(request)
    args = request.args
    pagination = parse_pagination(args, default_limit=20, max_limit=100)
    search_query = normalize_query_text(args.get("q"), "q", min_len=2)
    year = parse_int(args.get("year"), "year", minimum=2013)
    code_system_raw = str(args.get("code_system", "")).strip()
    should_dedupe_terms = is_boolean_arg_enabled(args.get("dedupe_terms"), "dedupe_terms", default=True)
    include_matches = is_boolean_arg_enabled(args.get("include_matches"), "include_matches", default=False)
    max_codes_per_term = min(parse_int(args.get("max_codes_per_term"), "max_codes_per_term", minimum=1) or 5, 25)
    year_source = "request" if year is not None else ("env" if deps.default_year is not None else "none")
    if year is None and deps.default_year is not None:
        year = deps.default_year
    target_systems = (normalize_code_system(code_system_raw),) if code_system_raw else None
    code_catalog_rows, terminology_rows = await _load_procedure_autocomplete_rows(
        session, search_query=search_query, target_systems=target_systems, year=year, deps=deps
    )
    ordered_items = (
        _deduped_procedure_autocomplete_items(
            terminology_rows, code_catalog_rows, include_matches=include_matches, max_codes_per_term=max_codes_per_term
        )
        if should_dedupe_terms
        else _raw_procedure_autocomplete_items(terminology_rows, code_catalog_rows, include_matches=include_matches)
    )
    return _procedure_autocomplete_response(
        ordered_items,
        pagination,
        {
            "q": search_query,
            "year": year,
            "year_source": year_source,
            "code_system": normalize_code_system(code_system_raw) if code_system_raw else None,
            "dedupe_terms": should_dedupe_terms,
            "include_matches": include_matches,
            "max_codes_per_term": max_codes_per_term,
        },
    )


async def procedure_taxonomy_code_context(
    session: Any,
    args: Any,
    code: str,
    *,
    deps: AutocompleteDeps,
) -> tuple[list[int], dict[str, Any]]:
    """Resolve requested procedure coordinates or return explicit unmapped context."""

    resolver_arg_map = {key: args.get(key) for key in args.keys()}
    default_system = default_request_code_system(code, INTERNAL_CODE_SYSTEM)
    if not resolver_arg_map.get("code_system"):
        resolver_arg_map["code_system"] = default_system
    try:
        return await deps.resolve_internal_codes_for_request(
            session,
            code,
            resolver_arg_map,
            default_system=default_system,
        )
    except sanic.exceptions.NotFound:
        code_system = normalize_code_system(resolver_arg_map.get("code_system") or default_system)
        return [], {
            "input_code": {"code_system": code_system, "code": code},
            "resolved_codes": [],
            "internal_codes": [],
            "matched_via": [],
            "expanded": is_boolean_arg_enabled(
                resolver_arg_map.get("expand_codes"),
                "expand_codes",
                default=False,
            ),
            "resolution_status": "unmapped",
        }


def procedure_taxonomy_response(
    *,
    query_payload_by_field: dict[str, Any],
    resolution_by_field: dict[str, Any],
    evidence_items: list[dict[str, Any]],
    code_context_by_field: dict[str, Any],
) -> Any:
    """Build the public procedure-taxonomy response from resolved evidence."""

    evidence_payload_by_field = {
        "source": "cms_physician_other_practitioners_medicare_ffs",
        "ranking": "distinct_npi_share_then_service_share",
        "coverage": resolution_by_field["representativeness"],
        "bias_notes": resolution_by_field["bias_notes"],
        "top_taxonomies": evidence_items,
    }
    return response.json(
        {
            "ok": True,
            "query": query_payload_by_field,
            "resolution": {
                resolution_key: resolution_value
                for resolution_key, resolution_value in resolution_by_field.items()
                if resolution_key not in {"representativeness", "bias_notes"}
            },
            "evidence": evidence_payload_by_field,
            "code_context": code_context_by_field,
        }
    )


async def execute_resolve_procedure_taxonomy(
    request: Any,
    *,
    deps: AutocompleteDeps,
) -> Any:
    """Resolve procedure taxonomy evidence and recommended provider filters."""

    session = get_session(request)
    args = request.args
    code = normalize_code(args.get("code"), "code")
    requested_year = parse_int(args.get("year"), "year", minimum=2013)
    year, year_source = await deps.resolve_year(session, deps.provider_procedure_table, requested_year)
    evidence_limit = max(1, min(parse_int(args.get("limit"), "limit", minimum=1) or 10, 50))
    clinical_intent = str(args.get("clinical_intent") or args.get("intent") or "").strip()
    setting_key = parse_setting_key(args.get("setting_key") or args.get("setting"))
    is_hard_filter_allowed = is_boolean_arg_enabled(args.get("allow_hard_filter"), "allow_hard_filter", default=False)

    if deps.procedure_taxonomy_code_context is not None:
        internal_codes, code_context_map = await deps.procedure_taxonomy_code_context(session, args, code)
    else:
        internal_codes, code_context_map = await procedure_taxonomy_code_context(
            session,
            args,
            code,
            deps=deps,
        )
    evidence_items = await deps.load_procedure_taxonomy_evidence(
        session,
        year=year,
        internal_codes=internal_codes,
        limit=evidence_limit,
    )
    resolution_by_field = classify_procedure_taxonomy_resolution(
        reported_code=code,
        clinical_intent=clinical_intent,
        evidence_items=evidence_items,
        allow_hard_filter=is_hard_filter_allowed,
    )
    return procedure_taxonomy_response(
        query_payload_by_field={
            "code": code,
            "code_system": code_context_map.get("input_code", {}).get("code_system"),
            "year": year,
            "year_source": year_source,
            "clinical_intent": clinical_intent or None,
            "setting_key": setting_key,
            "allow_hard_filter": is_hard_filter_allowed,
        },
        resolution_by_field=resolution_by_field,
        evidence_items=evidence_items,
        code_context_by_field=code_context_map,
    )


class ProviderSpecialtyRequest(NamedTuple):
    """Parsed query parameters for provider-specialty listing requests."""

    pagination: PaginationParams
    requested_year: int | None
    search_query: str
    state: str
    city: str
    zip5: str | None
    zip_radius_miles: float
    code: str


class ProviderSpecialtyScope(NamedTuple):
    """Resolved filters, join clause, and metadata for one specialty page query."""

    year: int
    year_source: str
    zip_filter_values: tuple[str, ...]
    filters: tuple[Any, ...]
    from_clause: Any
    total_services_expression: Any
    provider_type_resolution: Any
    code_context_by_field: dict[str, Any] | None


class ProviderSpecialtyPage(NamedTuple):
    """One page of specialty rows and exact grouped total count."""

    specialty_rows: list[dict[str, Any]]
    total: int


class ProviderSpecialtyCodeScope(NamedTuple):
    """Procedure-join scope for specialty queries optionally filtered by procedure code."""

    filters: tuple[Any, ...]
    from_clause: Any
    total_services_expression: Any
    code_context_by_field: dict[str, Any] | None


async def load_provider_specialty_zip_scope(
    session: Any,
    specialty_request: ProviderSpecialtyRequest,
    *,
    deps: AutocompleteDeps,
) -> tuple[str, ...]:
    """Load ordered unique ZIPs for one positive-radius specialty request."""

    if not specialty_request.zip5 or specialty_request.zip_radius_miles <= 0:
        return ()
    zip_rows = await deps.zip_radius_rows(
        session,
        zip5=specialty_request.zip5,
        radius_miles=specialty_request.zip_radius_miles,
        state_hint=specialty_request.state or None,
    )
    zip_filter_values: list[str] = []
    for zip_row in sorted(
        zip_rows,
        key=lambda item: (
            as_float(item.get("distance_miles")) or 0.0,
            str(item.get("zip5") or ""),
        ),
    ):
        candidate_zip = normalize_zip5(zip_row.get("zip5"))
        if candidate_zip is None or candidate_zip in zip_filter_values:
            continue
        zip_filter_values.append(candidate_zip)
    if specialty_request.zip5 not in zip_filter_values:
        zip_filter_values.insert(0, specialty_request.zip5)
    return tuple(zip_filter_values)


async def provider_specialty_code_scope(
    session: Any,
    args: Mapping[str, Any],
    specialty_request: ProviderSpecialtyRequest,
    year: int,
    filters: list[Any],
    *,
    deps: AutocompleteDeps,
) -> ProviderSpecialtyCodeScope:
    """Add the optional procedure join after common specialty filters."""

    provider_table = deps.provider_table
    provider_procedure_table = deps.provider_procedure_table
    if not specialty_request.code:
        return ProviderSpecialtyCodeScope(
            filters=tuple(filters),
            from_clause=provider_table,
            total_services_expression=func.sum(provider_table.c.total_services),
            code_context_by_field=None,
        )
    internal_codes, code_context_by_field = await deps.resolve_internal_codes_for_request(
        session, specialty_request.code, args
    )
    from_clause = provider_procedure_table.join(
        provider_table,
        and_(
            provider_table.c.npi == provider_procedure_table.c.npi,
            provider_table.c.year == provider_procedure_table.c.year,
        ),
    )
    return ProviderSpecialtyCodeScope(
        filters=(
            *filters,
            provider_procedure_table.c.year == year,
            any_bigint_filter(provider_procedure_table.c.procedure_code, internal_codes, "procedure_codes"),
        ),
        from_clause=from_clause,
        total_services_expression=func.sum(provider_procedure_table.c.total_services),
        code_context_by_field=code_context_by_field,
    )


async def build_provider_specialty_scope(
    session: Any,
    args: Mapping[str, Any],
    specialty_request: ProviderSpecialtyRequest,
    year: int,
    year_source: str,
    zip_filter_values: tuple[str, ...],
    *,
    deps: AutocompleteDeps,
) -> ProviderSpecialtyScope:
    """Build specialty query filters and optional procedure join."""

    provider_table = deps.provider_table
    filters: list[Any] = [
        provider_table.c.year == year,
        provider_table.c.provider_type.isnot(None),
        func.length(func.trim(provider_table.c.provider_type)) > 0,
    ]
    if specialty_request.state:
        filters.append(func.upper(provider_table.c.state) == specialty_request.state)
    if specialty_request.city and not (specialty_request.zip5 and specialty_request.zip_radius_miles > 0):
        filters.append(func.lower(provider_table.c.city).like(f"%{specialty_request.city}%"))
    if zip_filter_values:
        filters.append(any_string_filter(provider_table.c.zip5, zip_filter_values, "zip_filter_values"))
    elif specialty_request.zip5:
        filters.append(provider_table.c.zip5 == specialty_request.zip5)
    provider_type_clause, provider_type_resolution = await deps.provider_type_filter_clause(
        session,
        args,
        provider_table.c.provider_type,
        specialty_request.search_query,
    )
    if provider_type_clause is not None:
        filters.append(provider_type_clause)
    code_scope = await provider_specialty_code_scope(
        session,
        args,
        specialty_request,
        year,
        filters,
        deps=deps,
    )
    return ProviderSpecialtyScope(
        year=year,
        year_source=year_source,
        zip_filter_values=zip_filter_values,
        filters=code_scope.filters,
        from_clause=code_scope.from_clause,
        total_services_expression=code_scope.total_services_expression,
        provider_type_resolution=provider_type_resolution,
        code_context_by_field=code_scope.code_context_by_field,
    )


async def load_provider_specialty_page(
    session: Any,
    scope: ProviderSpecialtyScope,
    pagination: PaginationParams,
    *,
    provider_table: Any,
) -> ProviderSpecialtyPage:
    """Execute the specialty page query before its exact grouped count."""

    page_query = (
        select(
            provider_table.c.provider_type.label("specialty"),
            func.lower(func.trim(provider_table.c.provider_type)).label("specialty_key"),
            func.count(func.distinct(provider_table.c.npi)).label("provider_count"),
            scope.total_services_expression.label("total_services"),
        )
        .select_from(scope.from_clause)
        .where(and_(*scope.filters))
        .group_by(provider_table.c.provider_type)
        .order_by(
            func.count(func.distinct(provider_table.c.npi)).desc(),
            provider_table.c.provider_type.asc(),
        )
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    specialty_rows = [row_to_dict(specialty_row) for specialty_row in await session.execute(page_query)]
    count_query = select(func.count()).select_from(
        select(provider_table.c.provider_type)
        .select_from(scope.from_clause)
        .where(and_(*scope.filters))
        .group_by(provider_table.c.provider_type)
        .subquery()
    )
    count_result = await session.execute(count_query)
    return ProviderSpecialtyPage(
        specialty_rows=specialty_rows,
        total=int(count_result.scalar() or 0),
    )


def provider_specialty_entries(page: ProviderSpecialtyPage) -> list[dict[str, Any]]:
    """Normalize one specialty page without changing its row order."""

    return [
        {
            "specialty": str(specialty_row.get("specialty") or "").strip(),
            "specialty_key": str(specialty_row.get("specialty_key") or "").strip().lower(),
            "provider_count": int(specialty_row.get("provider_count") or 0),
            "total_services": as_float(specialty_row.get("total_services")),
        }
        for specialty_row in page.specialty_rows
    ]


def provider_specialty_response(
    specialty_request: ProviderSpecialtyRequest,
    scope: ProviderSpecialtyScope,
    page: ProviderSpecialtyPage,
) -> Any:
    """Shape the specialty listing response without changing query evidence."""

    query_payload_map: dict[str, Any] = {
        "q": specialty_request.search_query or None,
        "code": specialty_request.code or None,
        "year": scope.year,
        "year_used": scope.year,
        "year_source": scope.year_source,
        "state": specialty_request.state or None,
        "city": specialty_request.city or None,
        "zip5": specialty_request.zip5 or None,
        "zip_radius_miles": specialty_request.zip_radius_miles if specialty_request.zip5 else None,
        "zip_candidate_count": (
            len(scope.zip_filter_values) if scope.zip_filter_values else (1 if specialty_request.zip5 else None)
        ),
        "provider_type_resolution": scope.provider_type_resolution,
    }
    if scope.code_context_by_field is not None:
        query_payload_map.update(
            {
                "input_code": scope.code_context_by_field["input_code"],
                "resolved_codes": scope.code_context_by_field["resolved_codes"],
                "matched_via": scope.code_context_by_field["matched_via"],
            }
        )
    return response.json(
        {
            "items": provider_specialty_entries(page),
            "pagination": {
                "total": page.total,
                "limit": specialty_request.pagination.limit,
                "offset": specialty_request.pagination.offset,
                "page": specialty_request.pagination.page,
            },
            "query": query_payload_map,
        }
    )


async def execute_list_provider_specialties(
    request: Any,
    *,
    deps: AutocompleteDeps,
) -> Any:
    """List provider specialties with optional search and geographic filters."""

    session = get_session(request)
    args = request.args
    specialty_request = ProviderSpecialtyRequest(
        pagination=parse_pagination(args, default_limit=50, max_limit=MAX_LIMIT),
        requested_year=parse_int(args.get("year"), "year", minimum=2013),
        search_query=str(args.get("q", "")).strip().lower(),
        state=str(args.get("state", "")).strip().upper(),
        city=str(args.get("city", "")).strip().lower(),
        zip5=normalize_zip5(args.get("zip5")),
        zip_radius_miles=parse_zip_radius_miles(
            args.get("zip_radius_miles"),
            param="zip_radius_miles",
            default=PROCEDURE_SEARCH_ZIP_RADIUS_DEFAULT_MILES,
        ),
        code=str(args.get("code", "")).strip(),
    )
    year_table = deps.provider_procedure_table if specialty_request.code else deps.provider_table
    year, year_source = await deps.resolve_year(session, year_table, specialty_request.requested_year)
    zip_filter_values = await load_provider_specialty_zip_scope(session, specialty_request, deps=deps)
    scope = await build_provider_specialty_scope(
        session,
        args,
        specialty_request,
        year,
        year_source,
        zip_filter_values,
        deps=deps,
    )
    page = await load_provider_specialty_page(
        session,
        scope,
        specialty_request.pagination,
        provider_table=deps.provider_table,
    )
    return provider_specialty_response(specialty_request, scope, page)


def prescription_autocomplete_grouped_subquery(
    source_table: Any,
    *,
    year: int,
    q_like: str,
    terminology_internal_codes: list[str],
    fingerprint_sql: str,
) -> Any:
    """Build grouped prescription autocomplete subquery for a table or rollup."""

    text_or_code_filters = [
        func.lower(func.coalesce(source_table.c.rx_name, "")).like(q_like),
        func.lower(func.coalesce(source_table.c.generic_name, "")).like(q_like),
        func.lower(func.coalesce(source_table.c.brand_name, "")).like(q_like),
        func.lower(func.coalesce(source_table.c.rx_code, "")).like(q_like),
    ]
    if terminology_internal_codes:
        text_or_code_filters.append(any_string_filter(source_table.c.rx_code, terminology_internal_codes, "rx_codes"))
    filters = [
        source_table.c.year == year,
        source_table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
        or_(*text_or_code_filters),
    ]
    if "source_relation_fingerprint" in source_table.c:
        filters.append(source_table.c.source_relation_fingerprint == literal_column(fingerprint_sql))
    return (
        select(
            source_table.c.rx_code_system.label("rx_code_system"),
            source_table.c.rx_code.label("rx_code"),
            func.max(source_table.c.rx_name).label("rx_name"),
            func.max(source_table.c.generic_name).label("generic_name"),
            func.max(source_table.c.brand_name).label("brand_name"),
            func.sum(source_table.c.total_claims).label("total_claims"),
            func.sum(source_table.c.total_drug_cost).label("total_drug_cost"),
            func.sum(source_table.c.total_benes).label("total_benes"),
        )
        .where(and_(*filters))
        .group_by(source_table.c.rx_code_system, source_table.c.rx_code)
        .subquery()
    )


def prescription_autocomplete_page_query(
    grouped_subquery: Any,
    *,
    q_prefix: str,
    order_by: str,
    order: str,
    pagination: PaginationParams,
) -> Any:
    """Build ranked, ordered, and paginated prescription autocomplete page query."""

    ranking = case(
        (func.lower(func.coalesce(grouped_subquery.c.generic_name, "")).like(q_prefix), 0),
        (func.lower(func.coalesce(grouped_subquery.c.brand_name, "")).like(q_prefix), 1),
        (func.lower(func.coalesce(grouped_subquery.c.rx_name, "")).like(q_prefix), 2),
        (func.lower(func.coalesce(grouped_subquery.c.rx_code, "")).like(q_prefix), 3),
        else_=4,
    )
    query = select(grouped_subquery, func.count().over().label("_pagination_total"))
    ordered_query = apply_ordering(
        query.order_by(ranking.asc()),
        order_by,
        order,
        {
            "rx_code": grouped_subquery.c.rx_code,
            "rx_name": grouped_subquery.c.rx_name,
            "generic_name": grouped_subquery.c.generic_name,
            "brand_name": grouped_subquery.c.brand_name,
            "total_claims": grouped_subquery.c.total_claims,
            "total_drug_cost": grouped_subquery.c.total_drug_cost,
            "total_benes": grouped_subquery.c.total_benes,
        },
    )
    return (
        ordered_query.order_by(
            grouped_subquery.c.rx_code_system.asc(),
            grouped_subquery.c.rx_code.asc(),
        )
        .limit(pagination.limit)
        .offset(pagination.offset)
    )


class PrescriptionAutocompletePageQuery(NamedTuple):
    """Parameters for loading one ranked prescription autocomplete page."""

    year: int
    search_query: str
    terminology_internal_codes: list[str]
    order_by: str
    order: str
    pagination: PaginationParams


async def load_prescription_autocomplete_page(
    session: Any,
    source_table: Any,
    page_query: PrescriptionAutocompletePageQuery,
    *,
    fingerprint_sql: str,
) -> tuple[list[dict[str, Any]], int]:
    """Load one ranked page of prescription autocomplete rows and exact total."""

    grouped_subquery = prescription_autocomplete_grouped_subquery(
        source_table,
        year=page_query.year,
        q_like=f"%{page_query.search_query}%",
        terminology_internal_codes=page_query.terminology_internal_codes,
        fingerprint_sql=fingerprint_sql,
    )
    query_result = await session.execute(
        prescription_autocomplete_page_query(
            grouped_subquery,
            q_prefix=f"{page_query.search_query}%",
            order_by=page_query.order_by,
            order=page_query.order,
            pagination=page_query.pagination,
        ),
    )
    prescription_rows = [row_to_dict(prescription_row) for prescription_row in query_result]
    if prescription_rows:
        return prescription_rows, int(prescription_rows[0].get("_pagination_total") or 0)
    if page_query.pagination.offset:
        count_result = await session.execute(select(func.count()).select_from(grouped_subquery))
        return prescription_rows, int(count_result.scalar() or 0)
    return prescription_rows, 0


async def is_prescription_rollup_current(session: Any, *, deps: AutocompleteDeps) -> bool:
    """Check whether the prescription autocomplete rollup matches the current base relation."""

    rollup_table = deps.provider_prescription_autocomplete_table
    result = await session.execute(
        select(literal(1))
        .select_from(rollup_table)
        .where(
            rollup_table.c.source_relation_fingerprint == literal_column(deps.prescription_autocomplete_fingerprint_sql)
        )
        .limit(1),
    )
    return result.scalar() == 1


def _format_prescription_autocomplete_items(
    prescription_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    prescription_items: list[dict[str, Any]] = []
    for item_by_field in prescription_rows:
        item_by_field.pop("_pagination_total", None)
        generic_name = str(
            item_by_field.get("generic_name") or item_by_field.get("rx_name") or item_by_field.get("brand_name") or ""
        ).strip()
        brand_name = str(
            item_by_field.get("brand_name") or item_by_field.get("rx_name") or item_by_field.get("generic_name") or ""
        ).strip()
        item_by_field["generic_name"] = generic_name or None
        item_by_field["brand_name"] = brand_name or None
        item_by_field["prescription_name"] = (
            str(item_by_field.get("rx_name") or generic_name or brand_name or "").strip() or None
        )
        item_by_field["display_label"] = (
            f"{generic_name} / {brand_name}"
            if generic_name and brand_name and generic_name != brand_name
            else (generic_name or brand_name or None)
        )
        item_by_field["prescription_code_system"] = item_by_field.get("rx_code_system")
        item_by_field["prescription_code"] = item_by_field.get("rx_code")
        item_by_field["total_prescriptions"] = item_by_field.get("total_claims")
        item_by_field["total_allowed_amount"] = item_by_field.get("total_drug_cost")
        prescription_items.append(item_by_field)
    return prescription_items


def _unavailable_prescription_autocomplete(
    search_query: str,
    year: int | None,
    pagination: PaginationParams,
) -> Any:
    return response.json(
        {
            "items": [],
            "pagination": {
                "total": 0,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "q": search_query,
                "year": year,
                "year_source": "request" if year is not None else "env",
                "data_status": "unavailable",
            },
        }
    )


async def _enrich_prescription_autocomplete_codes(
    session: Any,
    prescription_items: list[dict[str, Any]],
    *,
    deps: AutocompleteDeps,
) -> None:
    if not prescription_items:
        return
    try:
        external_codes_by_internal = await deps.resolve_external_rx_codes_for_internal(
            session,
            [str(item_by_field.get("rx_code") or "") for item_by_field in prescription_items],
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception:
        external_codes_by_internal = {}
    apply_prescription_code_preferences(prescription_items, external_codes_by_internal)


async def _load_prescription_page_with_deps(
    session: Any,
    source_table: Any,
    page_query: PrescriptionAutocompletePageQuery,
    *,
    deps: AutocompleteDeps,
) -> tuple[list[dict[str, Any]], int]:
    if deps.load_prescription_autocomplete_page is not None:
        return await deps.load_prescription_autocomplete_page(
            session,
            source_table,
            year=page_query.year,
            search_query=page_query.search_query,
            terminology_internal_codes=page_query.terminology_internal_codes,
            order_by=page_query.order_by,
            order=page_query.order,
            pagination=page_query.pagination,
        )
    return await load_prescription_autocomplete_page(
        session,
        source_table,
        page_query,
        fingerprint_sql=deps.prescription_autocomplete_fingerprint_sql,
    )


async def _load_prescription_rows_with_fallback(
    session: Any,
    page_query: PrescriptionAutocompletePageQuery,
    *,
    deps: AutocompleteDeps,
) -> tuple[list[dict[str, Any]], int]:
    prescription_table = deps.provider_prescription_table
    rollup_table = deps.provider_prescription_autocomplete_table
    is_rollup_available = await deps.is_table_available(session, rollup_table.name)
    source_table = rollup_table if is_rollup_available else prescription_table
    prescription_rows, total = await _load_prescription_page_with_deps(session, source_table, page_query, deps=deps)
    if (
        is_rollup_available
        and not prescription_rows
        and total == 0
        and not await is_prescription_rollup_current(session, deps=deps)
    ):
        return await _load_prescription_page_with_deps(session, prescription_table, page_query, deps=deps)
    return prescription_rows, total


async def execute_autocomplete_prescriptions(
    request: Any,
    *,
    deps: AutocompleteDeps,
) -> Any:
    """Return paginated prescription autocomplete matches."""

    session = get_session(request)
    args = request.args
    pagination = parse_pagination(args, default_limit=20, max_limit=100)
    search_query = normalize_query_text(args.get("q"), "q", min_len=2)
    year = parse_int(args.get("year"), "year", minimum=2013)
    prescription_table = deps.provider_prescription_table
    if not await deps.is_table_available(session, prescription_table.name):
        return _unavailable_prescription_autocomplete(search_query, year, pagination)

    year, year_source = await deps.resolve_year(session, prescription_table, year)
    terminology_matches = await deps.query_terminology(
        session, domain="medication", term=search_query, exact=True, include_broad=True, limit=50
    )
    terminology_internal_codes = await deps.internal_rx_codes_from_terminology(session, terminology_matches)
    order = normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_claims").strip().lower()
    page_query = PrescriptionAutocompletePageQuery(
        year=year,
        search_query=search_query,
        terminology_internal_codes=terminology_internal_codes,
        order_by=order_by,
        order=order,
        pagination=pagination,
    )
    prescription_rows, total = await _load_prescription_rows_with_fallback(session, page_query, deps=deps)
    prescription_items = _format_prescription_autocomplete_items(prescription_rows)
    await _enrich_prescription_autocomplete_codes(session, prescription_items, deps=deps)
    return response.json(
        {
            "items": prescription_items,
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "q": search_query,
                "year": year,
                "year_used": year,
                "year_source": year_source,
                "order_by": order_by,
                "order": order,
                "medication_term_resolution": {
                    "input": search_query,
                    "matches": terminology_matches,
                    "internal_codes": terminology_internal_codes,
                }
                if terminology_matches
                else None,
            },
        }
    )
