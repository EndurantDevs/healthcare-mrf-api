# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Request parsing, validation, and scope preparation for list_providers."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

import sanic.exceptions

from api.endpoint.pagination import PaginationParams
from api.npi import npi_endpoint

_SIMPLE_FILTER_FIELDS = (
    "classification",
    "specialization",
    "section",
    "display_name",
    "first_name",
    "last_name",
    "organization_name",
    "npi",
    "phone_digits",
    "address_key",
    "zip_code",
    "entity_type_code",
    "provider_sex_code",
    "plan_network",
    "names_like",
    "parsed_q",
    "codes",
    "response_format",
    "procedure_internal_codes",
    "medication_internal_codes",
    "plan_release_id",
)

_NON_PLAIN_NAME_FIELDS = (
    "classification",
    "specialization",
    "section",
    "display_name",
    "first_name",
    "last_name",
    "organization_name",
    "npi",
    "phone_digits",
    "address_key",
    "zip_code",
    "entity_type_code",
    "provider_sex_code",
    "plan_network",
    "codes",
    "has_insurance",
    "city",
    "state",
    "response_format",
    "procedure_internal_codes",
    "medication_internal_codes",
)


@dataclass
class ListOfficeState:
    merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]] = field(default_factory=dict)
    promoted_members_by_office: dict[tuple[int, str], tuple[str, ...]] = field(default_factory=dict)
    promoted_locations_by_office: dict[tuple[int, str], tuple[str, ...]] = field(default_factory=dict)


@dataclass
class ListProvidersContext:
    session: Any
    request_session: Any
    import_context: Any
    native_npis: tuple[int, ...] | None
    native_scope_preparer: Any
    network_scope: Any
    is_ordinary_provider_query: bool
    is_count_only: bool
    minimum: int
    min_score: int
    score_explicit: bool
    active_min_score: int
    include_telehealth: bool
    include_telehealth_explicit: bool
    include_chain_enrichment: bool
    response_format: str | None
    include_sources: bool
    include_evidence: bool
    order_by: str
    relevance_q: str
    is_npi_in_q: bool
    include_total_raw: Any
    include_total: bool
    view_mode: str
    pagination: PaginationParams
    start: int
    limit: int
    is_primary_only: bool
    name_like_values: list[str]
    active_parsed_q: Any
    requested_procedure_codes: list[str]
    procedure_code_system: str | None
    procedure_internal_codes: list[int]
    procedure_match_via: str
    requested_medication_codes: list[str]
    medication_code_system: str | None
    medication_internal_codes: list[int]
    medication_match_via: str
    filter_year: int | None
    filter_year_source: str
    filters_by_name: dict[str, Any]
    has_simple_filter: bool
    plain_name_search: bool
    broad_name_total_deferred: bool
    inline_name_taxonomy_total: bool
    indexed_address_sql: str
    ordinary_address_sql: str
    phone_filter_by_name: dict[str, Any]
    run_phone_query: Callable[[Callable[[], Awaitable[Any]]], Awaitable[Any]]
    plan_member_sql: str | None
    plan_scope_parameters: dict[str, Any]
    plan_release_id_raw: Any
    procedure_filter_unresolved: bool
    medication_filter_unresolved: bool
    is_pharmacy_sitemap_request: bool
    use_sitemap_fast_path: bool


def _validate_custom_import_inputs(
    native_args: Any,
    import_context: Any,
    native_npis: Any,
    native_scope_preparer: Any,
) -> tuple[int, ...] | None:
    ep = npi_endpoint()
    if (
        (native_args is None) != (import_context is None)
        and native_npis is None
        and (native_args is None or ep.current_network_address_scope() is None)
    ):
        raise sanic.exceptions.InvalidUsage("custom-import provider arguments are invalid")
    if import_context is not None and type(import_context) is not ep.ProviderImportQuery:
        raise sanic.exceptions.InvalidUsage("custom-import provider context is invalid")
    if native_scope_preparer is not None and import_context is None:
        raise sanic.exceptions.InvalidUsage("custom-import provider scope is invalid")
    return None if native_npis is None else tuple(ep._normalize_npi_batch_npis(list(native_npis)))


def _parse_q_and_ordering(args: Any) -> tuple[Any, bool, str, str]:
    ep = npi_endpoint()
    q_raw = str(args.get("q") or "").strip()
    parsed_q = ep._parse_provider_query(q_raw) if q_raw else None
    is_npi_in_q = bool(parsed_q is not None and parsed_q.exact_npi is not None)
    order_by = str(args.get("order_by") or "npi").strip().lower()
    if order_by not in {"npi", "relevance"}:
        raise sanic.exceptions.InvalidUsage("order_by must be one of: npi, relevance")
    q_tokens = ep._validate_name_query_tokens(q_raw, "q") if q_raw and not is_npi_in_q else ()
    relevance_q = " ".join(parsed_q.tokens if parsed_q and parsed_q.tokens else q_tokens)
    if order_by == "relevance" and not q_raw:
        raise sanic.exceptions.InvalidUsage("order_by=relevance requires q")
    if is_npi_in_q and order_by == "relevance":
        order_by = "npi"
    return parsed_q, is_npi_in_q, order_by, relevance_q


def _parse_query_and_view_options(
    request: Any,
    args: Any,
    *,
    is_count_only: bool,
    import_context: Any,
) -> dict[str, Any]:
    ep = npi_endpoint()
    legacy_name_like = ep._extract_name_filters(request, args=args)
    include_sources = ep._is_truthy_arg(args.get("include_sources"), default=False)
    include_evidence = ep._is_truthy_arg(args.get("include_evidence"), default=False)
    if ep._is_truthy_arg(args.get("debug"), default=False):
        include_sources = True
        include_evidence = True
    parsed_q, is_npi_in_q, order_by, relevance_q = _parse_q_and_ordering(args)
    include_total_raw = args.get("include_total")
    include_total = ep._is_truthy_arg(include_total_raw, default=ep._should_include_npi_all_total(args, is_count_only))
    view_mode = str(args.get("view") or "").strip().lower()
    if view_mode not in {"", "sitemap", "card"}:
        raise sanic.exceptions.InvalidUsage("view must be one of: sitemap, card")
    if import_context is not None:
        if is_count_only or view_mode == "sitemap":
            raise sanic.exceptions.InvalidUsage("custom-import provider pages require provider results")
        if not include_total:
            raise sanic.exceptions.InvalidUsage("custom-import provider pages require exact totals")
        if import_context.is_missing_required_ordering:
            raise sanic.exceptions.InvalidUsage("custom-import provider pages require imported ordering")
    classification = args.get("classification")
    is_sitemap_limit_mode = view_mode == "sitemap" and str(classification or "").strip().lower() == "pharmacy"
    if is_sitemap_limit_mode:
        classification = "Pharmacy"
    pagination = ep.parse_pagination(
        args,
        default_limit=50,
        max_limit=20000 if is_sitemap_limit_mode else 200,
        default_page=1,
        allow_offset=True,
        allow_start=True,
        allow_page_size=True,
    )
    return {
        "include_sources": include_sources,
        "include_evidence": include_evidence,
        "parsed_q": parsed_q,
        "is_npi_in_q": is_npi_in_q,
        "order_by": order_by,
        "relevance_q": relevance_q,
        "include_total_raw": include_total_raw,
        "include_total": include_total,
        "view_mode": view_mode,
        "classification": classification,
        "name_like_values": list(dict.fromkeys(legacy_name_like)),
        "active_parsed_q": None if is_npi_in_q else parsed_q,
        "pagination": pagination,
    }


async def _parse_clinical_code_filters(args: Any, request_session: Any) -> dict[str, Any]:
    ep = npi_endpoint()
    requested_procedure_codes = ep._parse_code_tokens(args.get("procedure_codes"), "procedure_codes")
    requested_medication_codes = ep._parse_code_tokens(args.get("medication_codes"), "medication_codes")
    requested_year = ep._parse_optional_year(args.get("year"), "year")
    procedure_code_system_raw = args.get("procedure_code_system")
    medication_code_system_raw = args.get("medication_code_system")
    procedure_code_system = None
    medication_code_system = None
    if requested_procedure_codes:
        procedure_code_system = ep._normalize_code_system(
            procedure_code_system_raw or ep.INTERNAL_PROCEDURE_CODE_SYSTEM,
            "procedure_code_system",
            ep.PROCEDURE_ALLOWED_CODE_SYSTEMS,
        )
    elif procedure_code_system_raw:
        ep._normalize_code_system(procedure_code_system_raw, "procedure_code_system", ep.PROCEDURE_ALLOWED_CODE_SYSTEMS)
    if requested_medication_codes:
        medication_code_system = ep._normalize_code_system(
            medication_code_system_raw or ep.INTERNAL_MEDICATION_CODE_SYSTEM,
            "medication_code_system",
            ep.MEDICATION_ALLOWED_CODE_SYSTEMS,
        )
    elif medication_code_system_raw:
        ep._normalize_code_system(
            medication_code_system_raw, "medication_code_system", ep.MEDICATION_ALLOWED_CODE_SYSTEMS
        )
    if requested_procedure_codes or requested_medication_codes or requested_year is not None:
        session_kwargs = {"session": request_session} if request_session is not None else {}
        filter_year, filter_year_source = await ep._resolve_filter_year(
            requested_year,
            include_procedures=bool(requested_procedure_codes),
            include_medications=bool(requested_medication_codes),
            **session_kwargs,
        )
    else:
        filter_year, filter_year_source = None, "none"
    resolved_codes = await _resolve_internal_codes_and_capabilities(
        requested_procedure_codes,
        procedure_code_system,
        requested_medication_codes,
        medication_code_system,
        request_session,
    )
    return {
        "requested_procedure_codes": requested_procedure_codes,
        "requested_medication_codes": requested_medication_codes,
        "procedure_code_system": procedure_code_system,
        "medication_code_system": medication_code_system,
        "filter_year": filter_year,
        "filter_year_source": filter_year_source,
        **resolved_codes,
    }


async def _resolve_internal_codes_and_capabilities(
    requested_procedure_codes: list[str],
    procedure_code_system: str | None,
    requested_medication_codes: list[str],
    medication_code_system: str | None,
    request_session: Any,
) -> dict[str, Any]:
    ep = npi_endpoint()
    session_kwargs = {"session": request_session} if request_session is not None else {}
    procedure_internal_codes: list[int] = []
    medication_internal_codes: list[int] = []
    procedure_match_via = "none"
    medication_match_via = "none"
    if requested_procedure_codes:
        procedure_internal_codes, procedure_match_via = await ep._resolve_internal_filter_codes(
            requested_procedure_codes,
            procedure_code_system or ep.INTERNAL_PROCEDURE_CODE_SYSTEM,
            ep.INTERNAL_PROCEDURE_CODE_SYSTEM,
            "procedure_codes",
            **session_kwargs,
        )
    if requested_medication_codes:
        medication_internal_codes, medication_match_via = await ep._resolve_internal_filter_codes(
            requested_medication_codes,
            medication_code_system or ep.INTERNAL_MEDICATION_CODE_SYSTEM,
            ep.INTERNAL_MEDICATION_CODE_SYSTEM,
            "medication_codes",
            **session_kwargs,
        )
    capability_by_name = {
        "npi_procedures_array_available": True,
        "npi_medications_array_available": True,
        "pricing_provider_procedure_available": False,
        "pricing_provider_prescription_available": False,
    }
    if requested_procedure_codes or requested_medication_codes:
        capability_by_name = await ep._resolve_npi_filter_capabilities(**session_kwargs)
    return {
        "procedure_internal_codes": procedure_internal_codes,
        "procedure_match_via": procedure_match_via,
        "medication_internal_codes": medication_internal_codes,
        "medication_match_via": medication_match_via,
        "capability_by_name": capability_by_name,
    }


def _parse_taxonomy_and_network_args(
    args: Any,
    classification: Any,
) -> tuple[Any, Any, Any, Any, Any]:
    ep = npi_endpoint()
    section = args.get("section")
    city = args.get("city")
    state = args.get("state")
    city = city.upper() if city else None
    state = state.upper() if state else None
    codes = args.get("codes")
    if codes:
        codes = [code_token.strip() for code_token in codes.split(",")]
    ep._validate_section_filters(section, classification, codes)
    plan_network_ids = args.get("plan_network")
    if plan_network_ids:
        try:
            plan_network_ids = [int(network_id) for network_id in plan_network_ids.split(",")]
        except AttributeError, TypeError, ValueError:
            raise sanic.exceptions.InvalidUsage("plan_network must contain integers") from None
    return section, city, state, codes, plan_network_ids


def _parse_entity_type_code(entity_type_code_raw: Any) -> int | None:
    if entity_type_code_raw in (None, ""):
        return None
    try:
        entity_type_code = int(entity_type_code_raw)
    except (TypeError, ValueError) as exc:
        raise sanic.exceptions.InvalidUsage(
            "entity_type_code must be either 1 (individual) or 2 (organization)"
        ) from exc
    if entity_type_code not in (1, 2):
        raise sanic.exceptions.InvalidUsage("entity_type_code must be either 1 (individual) or 2 (organization)")
    return entity_type_code


def _parse_identity_args(args: Any, parsed_q: Any) -> dict[str, Any]:
    ep = npi_endpoint()
    address_key = ep._normalize_address_key(args.get("address_key"))
    address_site_key = ep._normalize_uuid_key(args.get(ep.PUBLIC_ADDRESS_SITE_KEY), ep.PUBLIC_ADDRESS_SITE_KEY)
    exact_npi = ep.provider_autocomplete_sql.resolve_npi_in_query(parsed_q, ep._normalize_exact_npi(args.get("npi")))
    entity_type_code = _parse_entity_type_code(args.get("entity_type_code"))
    provider_sex_code = ep.normalize_provider_sex_code(args.get("provider_sex_code"))
    if entity_type_code == 2 and provider_sex_code is not None:
        raise sanic.exceptions.InvalidUsage("provider_sex_code cannot be combined with entity_type_code=2")
    return {
        "npi": exact_npi,
        "address_key": address_key,
        ep.PUBLIC_ADDRESS_SITE_KEY: address_site_key,
        "entity_type_code": entity_type_code,
        "provider_sex_code": provider_sex_code,
    }


async def _parse_scalar_and_identity_filters(
    args: Any,
    query_opts: Mapping[str, Any],
    request_session: Any,
) -> tuple[dict[str, Any], Any, bool]:
    ep = npi_endpoint()
    classification = query_opts["classification"]
    plan_release_id_raw = ep.plan_scope_selection.canonical_plan_scope_arg(args)
    is_primary_only = ep._is_boolean_query_arg(args.get("primary_only"), "primary_only", default=True)
    section, city, state, codes, plan_network_ids = _parse_taxonomy_and_network_args(args, classification)
    clinical = await _parse_clinical_code_filters(args, request_session)
    zip_code = ep._normalize_zip_code(args.get("zip_code"), "zip_code")
    postal_code = ep._normalize_zip_code(args.get("postal_code"), "postal_code")
    if zip_code and postal_code and zip_code != postal_code:
        raise sanic.exceptions.InvalidUsage("zip_code and postal_code must match when both are provided")
    zip_code = zip_code or postal_code
    phone_digits = ep._normalize_phone_digits(args.get("phone"))
    editions = (
        await ep._named_directory_editions(request_session, ep._runtime_db_schema())
        if phone_digits and request_session is not None
        else ()
    )
    identity_fields = _parse_identity_args(args, query_opts["parsed_q"])
    parsed_fields = {
        "classification": classification,
        "specialization": args.get("specialization"),
        "section": section,
        "display_name": args.get("display_name"),
        "first_name": args.get("first_name"),
        "last_name": args.get("last_name"),
        "organization_name": args.get("organization_name"),
        "phone_digits": phone_digits,
        "zip_code": zip_code,
        "primary_only": is_primary_only,
        "plan_release_id": str(plan_release_id_raw or "").strip() or None,
        "plan_network": plan_network_ids,
        "names_like": query_opts["name_like_values"],
        "parsed_q": query_opts["active_parsed_q"],
        "codes": codes,
        "has_insurance": args.get("has_insurance"),
        "city": city,
        "state": state,
        "plan_release_id_raw": plan_release_id_raw,
        **identity_fields,
        **clinical,
    }
    return parsed_fields, editions, is_primary_only


def _build_filters_by_name(
    parsed_fields: Mapping[str, Any],
    *,
    response_format: str | None,
    minimum: int,
) -> dict[str, Any]:
    ep = npi_endpoint()
    site_key_name = ep.PUBLIC_ADDRESS_SITE_KEY
    capability_by_name = parsed_fields["capability_by_name"]
    filters_by_name: dict[str, Any] = {
        "classification": parsed_fields["classification"],
        "specialization": parsed_fields["specialization"],
        "section": parsed_fields["section"],
        "display_name": parsed_fields["display_name"],
        "first_name": parsed_fields["first_name"],
        "last_name": parsed_fields["last_name"],
        "organization_name": parsed_fields["organization_name"],
        "npi": parsed_fields["npi"],
        "phone_digits": parsed_fields["phone_digits"],
        "address_key": parsed_fields["address_key"],
        site_key_name: parsed_fields[site_key_name],
        "zip_code": parsed_fields["zip_code"],
        "entity_type_code": parsed_fields["entity_type_code"],
        "provider_sex_code": parsed_fields["provider_sex_code"],
        "primary_only": parsed_fields["primary_only"],
        "plan_release_id": parsed_fields["plan_release_id"],
        "plan_network": parsed_fields["plan_network"],
        "names_like": parsed_fields["names_like"],
        "parsed_q": parsed_fields["parsed_q"],
        "codes": parsed_fields["codes"],
        "has_insurance": parsed_fields["has_insurance"],
        "city": parsed_fields["city"],
        "state": parsed_fields["state"],
        "response_format": response_format,
        "procedure_codes_input": parsed_fields["requested_procedure_codes"],
        "procedure_code_system": parsed_fields["procedure_code_system"],
        "procedure_internal_codes": parsed_fields["procedure_internal_codes"],
        "procedure_match_via": parsed_fields["procedure_match_via"],
        "medication_codes_input": parsed_fields["requested_medication_codes"],
        "medication_code_system": parsed_fields["medication_code_system"],
        "medication_internal_codes": parsed_fields["medication_internal_codes"],
        "medication_match_via": parsed_fields["medication_match_via"],
        "filter_year": parsed_fields["filter_year"],
        "filter_year_source": parsed_fields["filter_year_source"],
        "npi_procedures_array_available": capability_by_name["npi_procedures_array_available"],
        "npi_medications_array_available": capability_by_name["npi_medications_array_available"],
        "pricing_provider_procedure_available": capability_by_name["pricing_provider_procedure_available"],
        "pricing_provider_prescription_available": capability_by_name["pricing_provider_prescription_available"],
    }
    if minimum:
        filters_by_name["min_address_sources"] = minimum
    return filters_by_name


def _build_query_mode_flags(
    filters_by_name: Mapping[str, Any],
    parsed_fields: Mapping[str, Any],
    query_opts: Mapping[str, Any],
    *,
    minimum: int,
    import_context: Any,
    native_npis: tuple[int, ...] | None,
) -> dict[str, bool]:
    ep = npi_endpoint()
    site_key_name = ep.PUBLIC_ADDRESS_SITE_KEY
    has_simple_filter = (
        bool(minimum)
        or ep.current_network_address_scope() is not None
        or bool(filters_by_name.get(site_key_name))
        or any(filters_by_name.get(field_name) for field_name in _SIMPLE_FILTER_FIELDS)
    )
    has_name_search_filter = bool(query_opts["name_like_values"] or query_opts["active_parsed_q"])
    plain_name_search = (
        ep.current_network_address_scope() is None
        and import_context is None
        and native_npis is None
        and has_name_search_filter
        and not filters_by_name.get(site_key_name)
        and not any(filters_by_name.get(field_name) for field_name in _NON_PLAIN_NAME_FIELDS)
    )
    broad_name_total_deferred = plain_name_search and not parsed_fields["plan_release_id_raw"]
    inline_name_taxonomy_total = (
        import_context is None
        and native_npis is None
        and bool(
            query_opts["include_total"]
            and query_opts["order_by"] == "npi"
            and has_name_search_filter
            and parsed_fields["codes"]
            and not parsed_fields["phone_digits"]
            and not any(
                (
                    parsed_fields["classification"],
                    parsed_fields["specialization"],
                    parsed_fields["section"],
                    parsed_fields["display_name"],
                )
            )
        )
    )
    return {
        "has_simple_filter": has_simple_filter,
        "plain_name_search": plain_name_search,
        "broad_name_total_deferred": broad_name_total_deferred,
        "inline_name_taxonomy_total": inline_name_taxonomy_total,
    }


def _is_pharmacy_sitemap_request(
    parsed_fields: Mapping[str, Any],
    query_opts: Mapping[str, Any],
    *,
    import_context: Any,
    minimum: int,
    native_npis: tuple[int, ...] | None,
    is_count_only: bool,
    response_format: str | None,
) -> bool:
    ep = npi_endpoint()
    site_key_name = ep.PUBLIC_ADDRESS_SITE_KEY
    blocking_values = (
        parsed_fields["specialization"],
        parsed_fields["section"],
        parsed_fields["display_name"],
        parsed_fields["first_name"],
        parsed_fields["last_name"],
        parsed_fields["organization_name"],
        parsed_fields["npi"],
        parsed_fields["phone_digits"],
        parsed_fields["address_key"],
        parsed_fields[site_key_name],
        parsed_fields["zip_code"],
        parsed_fields["entity_type_code"],
        parsed_fields["provider_sex_code"],
        parsed_fields["plan_network"],
        query_opts["name_like_values"],
        query_opts["active_parsed_q"],
        parsed_fields["codes"],
        response_format,
        parsed_fields["procedure_internal_codes"],
        parsed_fields["medication_internal_codes"],
        parsed_fields["plan_release_id_raw"],
    )
    return (
        import_context is None
        and not minimum
        and native_npis is None
        and ep.current_network_address_scope() is None
        and query_opts["view_mode"] == "sitemap"
        and not is_count_only
        and str(parsed_fields["classification"] or "").strip().lower() == "pharmacy"
        and not any(blocking_values)
        and not parsed_fields["has_insurance"]
        and not parsed_fields["city"]
        and not parsed_fields["state"]
    )


def _list_phone_filter_base(
    score_args: tuple[int, int, bool],
    editions: Any,
    schema_name: str,
    list_unified_cols: set[str],
    *,
    is_list_unified: bool,
    include_telehealth: bool,
) -> dict[str, Any]:
    minimum, active_min_score, score_explicit = score_args
    return {
        "min_address_sources": minimum,
        "min_address_score": active_min_score,
        "min_address_score_explicit": score_explicit,
        "editions": editions,
        "schema": schema_name,
        "has_entity_type": not list_unified_cols or "entity_type" in list_unified_cols,
        "has_inferred_npi": not list_unified_cols or "inferred_npi" in list_unified_cols,
        "include_telehealth": include_telehealth,
        "has_telehealth_only": is_list_unified and ("is_telehealth_only" in list_unified_cols),
    }


async def _resolve_list_address_table_and_score(
    ep: Any,
    request_session: Any,
    network_scope: Any,
    query_opts: Mapping[str, Any],
    score_args: tuple[int, int, bool],
) -> tuple[str, bool, set[str], int]:
    _minimum, min_score, score_explicit = score_args
    address_table_sql = await ep._address_serving_table_sql(
        ep._public_address_serving_column_keys(), session=request_session
    )
    is_list_unified = ep._is_unified_address_table(address_table_sql)
    list_unified_cols = await ep._warm_unified_table_columns(is_list_unified, request_session)
    address_table_sql = ep.po_npi.resolve_list_po_address_table(
        network_scope, address_table_sql, is_list_unified=is_list_unified, list_unified_cols=list_unified_cols
    )
    has_v5_scores = ep.has_list_implicit_v5_scores(is_list_unified, list_unified_cols, network_scope)
    active_min_score = (
        min_score if (min_score and (score_explicit or (has_v5_scores and not query_opts["is_npi_in_q"]))) else 0
    )
    return address_table_sql, is_list_unified, list_unified_cols, active_min_score


async def _prepare_list_address_scope(
    request_session: Any,
    network_scope: Any,
    parsed_fields: Mapping[str, Any],
    query_opts: Mapping[str, Any],
    *,
    score_args: tuple[int, int, bool],
    editions: Any,
    include_telehealth: bool = False,
) -> dict[str, Any]:
    """Resolve unified address table, score threshold, phone filter, and plan scope."""
    ep = npi_endpoint()
    minimum, _min_score, score_explicit = score_args
    (
        address_table_sql,
        is_list_unified,
        list_unified_cols,
        active_min_score,
    ) = await _resolve_list_address_table_and_score(ep, request_session, network_scope, query_opts, score_args)
    overlay_cache_key = ep._schema_cache_key(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
    phone_base = _list_phone_filter_base(
        (minimum, active_min_score, score_explicit),
        editions,
        ep._runtime_db_schema(),
        list_unified_cols,
        is_list_unified=is_list_unified,
        include_telehealth=include_telehealth,
    )
    phone_filter_by_name, run_phone_query = ep.make_list_phone_filter(
        phone_base,
        is_phone_query=bool(parsed_fields["phone_digits"]),
        overlay_cache_key=overlay_cache_key,
        fallback_columns=ep._cache_get(ep._TABLE_COLUMNS_CACHE, overlay_cache_key),
        resolve_columns=ep.resolve_cached_table_columns,
        session=request_session,
    )
    _, indexed_address_sql = ep._provider_indexed_location_address(
        network_scope,
        address_table_sql,
        ep._runtime_db_schema(),
        parsed_fields["zip_code"],
        parsed_fields["city"] and parsed_fields["state"],
    )
    plan_member_sql, plan_scope_parameters = await ep._plan_release_npi_scope(
        request_session, parsed_fields["plan_release_id_raw"]
    )
    return {
        "active_min_score": active_min_score,
        "phone_filter_by_name": phone_filter_by_name,
        "run_phone_query": run_phone_query,
        "indexed_address_sql": indexed_address_sql,
        "ordinary_address_sql": address_table_sql,
        "plan_member_sql": ep.po_npi.resolve_po_plan_member(network_scope, plan_member_sql),
        "plan_scope_parameters": plan_scope_parameters,
    }


def _clinical_context_fields(parsed_fields: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "requested_procedure_codes": parsed_fields["requested_procedure_codes"],
        "procedure_code_system": parsed_fields["procedure_code_system"],
        "procedure_internal_codes": parsed_fields["procedure_internal_codes"],
        "procedure_match_via": parsed_fields["procedure_match_via"],
        "requested_medication_codes": parsed_fields["requested_medication_codes"],
        "medication_code_system": parsed_fields["medication_code_system"],
        "medication_internal_codes": parsed_fields["medication_internal_codes"],
        "medication_match_via": parsed_fields["medication_match_via"],
        "filter_year": parsed_fields["filter_year"],
        "filter_year_source": parsed_fields["filter_year_source"],
        "plan_release_id_raw": parsed_fields["plan_release_id_raw"],
        "procedure_filter_unresolved": bool(parsed_fields["requested_procedure_codes"])
        and not bool(parsed_fields["procedure_internal_codes"]),
        "medication_filter_unresolved": bool(parsed_fields["requested_medication_codes"])
        and not bool(parsed_fields["medication_internal_codes"]),
    }


def _assemble_list_providers_context(
    base_state: Mapping[str, Any],
    query_opts: Mapping[str, Any],
    parsed_fields: Mapping[str, Any],
    mode_flags: Mapping[str, bool],
    address_scope: Mapping[str, Any],
) -> ListProvidersContext:
    pagination = query_opts["pagination"]
    is_pharmacy_sitemap = _is_pharmacy_sitemap_request(
        parsed_fields,
        query_opts,
        import_context=base_state["import_context"],
        minimum=base_state["minimum"],
        native_npis=base_state["native_npis"],
        is_count_only=base_state["is_count_only"],
        response_format=base_state["response_format"],
    )
    query_fields = {
        key: query_opts[key]
        for key in (
            "include_sources",
            "include_evidence",
            "order_by",
            "relevance_q",
            "is_npi_in_q",
            "include_total_raw",
            "include_total",
            "view_mode",
            "pagination",
            "name_like_values",
            "active_parsed_q",
        )
    }
    flag_fields = {
        key: mode_flags[key]
        for key in (
            "plain_name_search",
            "broad_name_total_deferred",
            "inline_name_taxonomy_total",
        )
    }
    return ListProvidersContext(
        **base_state,
        **query_fields,
        start=pagination.offset,
        limit=pagination.limit,
        **flag_fields,
        **address_scope,
        **_clinical_context_fields(parsed_fields),
        is_pharmacy_sitemap_request=is_pharmacy_sitemap,
        use_sitemap_fast_path=(
            is_pharmacy_sitemap
            and not address_scope["active_min_score"]
            and not base_state["include_telehealth"]
            and not base_state["include_telehealth_explicit"]
        ),
    )


def _extract_list_entry_state(
    request: Any,
    *,
    native_args: Any,
    import_context: Any,
    native_npis: Any,
    native_scope_preparer: Any,
    session: Any,
) -> tuple[Any, dict[str, Any]]:
    ep = npi_endpoint()
    normalized_native_npis = _validate_custom_import_inputs(
        native_args, import_context, native_npis, native_scope_preparer
    )
    args = request.args if native_args is None else native_args
    is_count_only = str(args.get("count_only", "0")).strip() == "1"
    minimum = ep.parse_min_address_sources(args)
    min_score, score_explicit = ep.parse_min_address_score_with_flag(args)
    include_telehealth, include_telehealth_explicit = ep.parse_include_telehealth_with_flag(
        args, request=None if native_args is not None else request
    )
    include_chain_enrichment = ep._include_chain_provider_enrichment(args.get("show"))
    response_format_raw = args.get("format") or args.get("response_format")
    response_format = str(response_format_raw).strip().lower() if response_format_raw else None
    request_session = session if session is not None else ep._request_session(request)
    network_scope = ep.current_network_address_scope()
    base_state = {
        "session": session,
        "request_session": request_session,
        "import_context": import_context,
        "native_npis": normalized_native_npis,
        "native_scope_preparer": native_scope_preparer,
        "network_scope": network_scope,
        "is_ordinary_provider_query": (
            native_args is None
            and import_context is None
            and normalized_native_npis is None
            and native_scope_preparer is None
            and network_scope is None
        ),
        "is_count_only": is_count_only,
        "minimum": minimum,
        "min_score": min_score,
        "score_explicit": score_explicit,
        "include_telehealth": include_telehealth,
        "include_telehealth_explicit": include_telehealth_explicit,
        "include_chain_enrichment": include_chain_enrichment,
        "response_format": response_format,
    }
    return args, base_state


async def parse_list_providers_context(
    request: Any,
    *,
    native_args: Any = None,
    import_context: Any = None,
    native_npis: Any = None,
    native_scope_preparer: Any = None,
    session: Any = None,
) -> ListProvidersContext:
    """Validate list_providers query arguments and prepare serving scope."""
    args, base_state = _extract_list_entry_state(
        request,
        native_args=native_args,
        import_context=import_context,
        native_npis=native_npis,
        native_scope_preparer=native_scope_preparer,
        session=session,
    )
    query_opts = _parse_query_and_view_options(
        request, args, is_count_only=base_state["is_count_only"], import_context=import_context
    )
    parsed_fields, editions, is_primary_only = await _parse_scalar_and_identity_filters(
        args, query_opts, base_state["request_session"]
    )
    filters_by_name = _build_filters_by_name(
        parsed_fields, response_format=base_state["response_format"], minimum=base_state["minimum"]
    )
    mode_flags = _build_query_mode_flags(
        filters_by_name,
        parsed_fields,
        query_opts,
        minimum=base_state["minimum"],
        import_context=import_context,
        native_npis=base_state["native_npis"],
    )
    address_scope = await _prepare_list_address_scope(
        base_state["request_session"],
        base_state["network_scope"],
        parsed_fields,
        query_opts,
        score_args=(base_state["minimum"], base_state["min_score"], base_state["score_explicit"]),
        editions=editions,
        include_telehealth=base_state["include_telehealth"],
    )
    has_simple_filter = mode_flags["has_simple_filter"]
    active_min_score = address_scope["active_min_score"]
    if active_min_score or (base_state["score_explicit"] and base_state["min_score"] == 0):
        filters_by_name["min_address_score"] = active_min_score
        has_simple_filter = True
    if base_state["include_telehealth"] or base_state["include_telehealth_explicit"]:
        filters_by_name["include_telehealth"] = base_state["include_telehealth"]
        has_simple_filter = True
    base_state["is_primary_only"] = is_primary_only
    base_state["filters_by_name"] = filters_by_name
    base_state["has_simple_filter"] = has_simple_filter
    return _assemble_list_providers_context(base_state, query_opts, parsed_fields, mode_flags, address_scope)
