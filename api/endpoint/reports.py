# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import datetime
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from typing import Any

from sanic import Blueprint, response
from sanic.exceptions import InvalidUsage, NotFound
from sqlalchemy import text

from api.address_source_filter import address_source_filter_sql, parse_min_address_sources
from api.endpoint.pagination import parse_pagination
from api.network_address_scope import (
    _request_selector,
    current_network_address_scope,
    is_scoped_address_relation,
    scoped_address_parameters,
    scoped_address_relation_sql,
)
from api.network_address_scope import (
    scoped_address_aca_insurance_predicate as scoped_address_aca_insurance_predicate,
)
from api.network_address_scope import (
    scoped_address_insurance_predicate as scoped_address_insurance_predicate,
)
from api.reports import (
    CHAIN_NAME_TEMPLATE,
    CHAIN_RULES,
    MARKET_FLOAT_METRICS,
    MARKET_INTEGER_METRICS,
    US_STATE_CODES,
    US_STATE_DIMENSION,
    US_STATE_NORMALIZATION,
    MarketSqlSpec,
    build_chain_summary_sql,
    build_market_sql,
    build_pharmacy_state_stats_payload,
    build_pharmacy_state_stats_sql,
    canonical_chain,
    canonicalize_pharmacy_state_stats_rows,
    chain_case_sql,
    extract_name_like_filters,
    fetch_pharmacy_context,
    hydrate_top_chains,
    is_match_all_name_filters,
    name_like_clauses,
    normalize_market_summary,
    normalize_market_summary_metrics,
    normalize_us_state_code,
    pharmacy_chain_summary_methodology,
    pharmacy_context_params,
    pharmacy_market_methodology,
    pharmacy_state_stats_methodology,
    query_chain_summary,
    query_pharmacy_state_stats,
    scope_sql,
    score_components,
    sort_expression,
)
from db.models import (
    EntityAddressUnified,
    NPIDataOtherIdentifier,
    PartDPharmacyActivity,
    PharmacyLicenseRecord,
)
from db.models import (
    NPIPhoneStaffing as NPIPhoneStaffing,
)

blueprint = Blueprint("reports", url_prefix="/reports", version=1)
logger = logging.getLogger(__name__)

MANAGED_REPORT_FIELDS = {
    "pharmacy-markets": frozenset(
        "scope sort order state city county zip chain as_of include_staffing page page_size limit offset start".split()
    ),
    "pharmacy-market": frozenset("market_id as_of include_staffing".split()),
    "pharmacy-rankings": frozenset(
        "scope state city county zip chain as_of include_staffing page page_size limit offset start".split()
    ),
    "pharmacy-chain-summary": frozenset("name_like include_states".split()),
    "pharmacy-state-stats": frozenset(),
    "pharmacy-context": frozenset("npi as_of include_staffing".split()),
}
MANAGED_REPORT_FIELDS = {kind: fields | {"min_address_sources"} for kind, fields in MANAGED_REPORT_FIELDS.items()}


def _report_args(request, native_args):
    if native_args is not None:
        if current_network_address_scope() is None:
            raise InvalidUsage("Managed report scope is required.")
        return native_args
    if current_network_address_scope() is None and _request_selector(request, None) is not None:
        raise InvalidUsage("Canonical report selectors require the managed read endpoint.")
    return request.args


def _report_address_type_clause(alias):
    if current_network_address_scope() is None:
        return f"{alias}.type = 'primary'"
    return f"{alias}.type IN ('primary','secondary','practice','site')"


DEFAULT_PAGE_SIZE = 25
MAX_PAGE_SIZE = 200
_ZIP_PATTERN = re.compile(r"^\d{5}$")
_MARKET_ID_PATTERN = re.compile(r"^(state|city|county|zip):[a-zA-Z0-9:-]+$")
_SLUG_RE = re.compile(r"[^a-z0-9]+")

_ALLOWED_SCOPES = {"state", "city", "county", "zip"}
_ALLOWED_ORDERS = {"asc", "desc"}
_ALLOWED_SORTS = {
    "pharmacy_count",
    "pharmacies_per_100k",
    "access_score",
    "active_medicare_share",
    "license_coverage_share",
}

_TABLE_EXISTS_CACHE_TTL_SECONDS = 300.0
_TABLE_EXISTS_CACHE: dict[str, tuple[float, bool]] = {}
ADDRESS_SERVING_SOURCE_LEGACY = "legacy"
ADDRESS_SERVING_SOURCE_UNIFIED = "entity_address_unified"


@dataclass(frozen=True, slots=True)
class _MarketSummaryQuery:
    scope: str
    sort: str
    order: str
    as_of: datetime.date
    include_staffing: bool
    limit: int
    offset: int
    state: str | None = None
    city: str | None = None
    county: str | None = None
    zip_code: str | None = None
    chain: str | None = None
    market_id: str | None = None
    min_address_sources: int = 0


def _get_session(request):
    session = getattr(request.ctx, "sa_session", None)
    if session is None:
        raise RuntimeError("SQLAlchemy session not available on request context")
    return session


def _qualified_table_name(table) -> str:
    schema = table.schema or "mrf"
    return f"{schema}.{table.name}"


def _address_serving_source() -> str:
    return str(os.getenv("HLTHPRT_ADDRESS_SERVING_SOURCE") or ADDRESS_SERVING_SOURCE_UNIFIED).strip().lower()


def _pharmacy_address_table_sql(source: str | None = None) -> str:
    if (source or _address_serving_source()) == ADDRESS_SERVING_SOURCE_UNIFIED:
        return "mrf.entity_address_unified"
    return "mrf.npi_address"


def _is_pharmacy_address_unified(address_table_sql: str) -> bool:
    return address_table_sql.endswith(".entity_address_unified") or is_scoped_address_relation(address_table_sql)


def _source_filtered_report_addresses(address_table_sql, minimum):
    if not minimum:
        return address_table_sql
    predicate = address_source_filter_sql(
        "source_address", minimum, has_source_count=_is_pharmacy_address_unified(address_table_sql)
    )
    return f"(SELECT * FROM {address_table_sql} source_address WHERE {predicate})"


def _pharmacy_address_zip5_expr(alias: str, address_table_sql: str) -> str:
    if _is_pharmacy_address_unified(address_table_sql):
        return f"{alias}.zip5"
    return f"LEFT(COALESCE({alias}.postal_code, ''), 5)"


def _pharmacy_address_order_expr(alias: str, address_table_sql: str) -> str:
    if _is_pharmacy_address_unified(address_table_sql):
        return (
            f"{alias}.npi, ({alias}.telephone_number IS NOT NULL) DESC, "
            f"({alias}.address_precision = 'street') DESC, {alias}.source_count DESC NULLS LAST, "
            f"{alias}.checksum ASC"
            + (f", {alias}.location_key ASC" if is_scoped_address_relation(address_table_sql) else "")
        )
    return f"{alias}.npi, ({alias}.telephone_number IS NOT NULL) DESC, {alias}.checksum ASC"


async def _is_table_available(session, table) -> bool:
    qualified = _qualified_table_name(table)
    now = time.monotonic()
    cached = _TABLE_EXISTS_CACHE.get(qualified)
    if cached and (now - cached[0]) <= _TABLE_EXISTS_CACHE_TTL_SECONDS:
        return cached[1]
    result = await session.execute(text("SELECT to_regclass(:name)"), {"name": qualified})
    exists = bool(result.scalar())
    if exists:
        _TABLE_EXISTS_CACHE[qualified] = (now, True)
    else:
        _TABLE_EXISTS_CACHE.pop(qualified, None)
    return exists


async def _resolve_pharmacy_address_table_sql(session) -> str:
    if current_network_address_scope() is not None:
        return scoped_address_relation_sql("mrf.entity_address_unified")
    source = _address_serving_source()
    if source != ADDRESS_SERVING_SOURCE_UNIFIED:
        return _pharmacy_address_table_sql(ADDRESS_SERVING_SOURCE_LEGACY)
    if await _is_table_available(session, EntityAddressUnified.__table__):
        return _pharmacy_address_table_sql(ADDRESS_SERVING_SOURCE_UNIFIED)
    return _pharmacy_address_table_sql(ADDRESS_SERVING_SOURCE_LEGACY)


def _slugify(value: str | None) -> str:
    text_value = str(value or "").strip().lower()
    if not text_value:
        return "unknown"
    slug = _SLUG_RE.sub("-", text_value).strip("-")
    return slug or "unknown"


def _parse_npi(npi: str) -> int:
    try:
        parsed = int(str(npi).strip())
    except ValueError as exc:
        raise InvalidUsage("NPI must be numeric") from exc
    if parsed <= 0:
        raise InvalidUsage("NPI must be positive")
    return parsed


def _parse_date_param(value: str | None, param_name: str) -> datetime.date | None:
    if value in (None, "", "null"):
        return None
    text_value = str(value).strip()
    if not text_value:
        return None
    try:
        return datetime.date.fromisoformat(text_value)
    except ValueError as exc:
        raise InvalidUsage(f"Parameter '{param_name}' must be a valid ISO date (YYYY-MM-DD)") from exc


def _parse_scope(value: str | None, *, default: str) -> str:
    if value in (None, "", "null"):
        return default
    scope = str(value).strip().lower()
    if scope not in _ALLOWED_SCOPES:
        raise InvalidUsage("scope must be one of: state, city, county, zip")
    return scope


def _parse_sort(value: str | None, *, default: str) -> str:
    if value in (None, "", "null"):
        return default
    sort = str(value).strip().lower()
    if sort not in _ALLOWED_SORTS:
        allowed = ", ".join(sorted(_ALLOWED_SORTS))
        raise InvalidUsage(f"sort must be one of: {allowed}")
    return sort


def _parse_order(value: str | None, *, default: str) -> str:
    if value in (None, "", "null"):
        return default
    order = str(value).strip().lower()
    if order not in _ALLOWED_ORDERS:
        raise InvalidUsage("order must be one of: asc, desc")
    return order


def _is_boolean_parameter_enabled(value: str | None, *, default: bool = False) -> bool:
    if value in (None, "", "null"):
        return default
    return str(value).strip().lower() in {"1", "true", "yes", "on", "y"}


def _parse_optional_zip(value: str | None) -> str | None:
    if value in (None, "", "null"):
        return None
    zip_code = str(value).strip()
    if not _ZIP_PATTERN.fullmatch(zip_code):
        raise InvalidUsage("zip must be a 5-digit ZIP code")
    return zip_code


_CHAIN_NAME_TEMPLATE = CHAIN_NAME_TEMPLATE
_CHAIN_RULES = CHAIN_RULES
_US_STATE_DIMENSION = US_STATE_DIMENSION
_US_STATE_CODES = US_STATE_CODES
_US_STATE_NORMALIZATION = US_STATE_NORMALIZATION
_MARKET_INTEGER_METRICS = MARKET_INTEGER_METRICS
_MARKET_FLOAT_METRICS = MARKET_FLOAT_METRICS

_canonical_chain = canonical_chain
_chain_case_sql = chain_case_sql
_scope_sql = scope_sql
_hydrate_top_chains = hydrate_top_chains
_score_components = score_components
_sort_expression = sort_expression


def _coerce_int(value: Any) -> int:
    try:
        return int(value)
    except TypeError, ValueError:
        return 0


def _coerce_float(value: Any) -> float:
    try:
        return float(value)
    except TypeError, ValueError:
        return 0.0


def _ensure_json_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _ensure_json_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


_extract_name_like_filters = extract_name_like_filters
_name_like_clauses = name_like_clauses
_normalize_us_state_code = normalize_us_state_code
_canonicalize_pharmacy_state_stats_rows = canonicalize_pharmacy_state_stats_rows
_is_match_all_name_filters = is_match_all_name_filters
_build_chain_summary_sql = build_chain_summary_sql
_query_chain_summary = query_chain_summary
_pharmacy_market_methodology = pharmacy_market_methodology
_pharmacy_chain_summary_methodology = pharmacy_chain_summary_methodology
_build_pharmacy_state_stats_sql = build_pharmacy_state_stats_sql
_pharmacy_state_stats_methodology = pharmacy_state_stats_methodology
_query_pharmacy_state_stats = query_pharmacy_state_stats
_build_pharmacy_state_stats_payload = build_pharmacy_state_stats_payload
_normalize_market_summary_metrics = normalize_market_summary_metrics
_normalize_market_summary = normalize_market_summary
_pharmacy_context_params = pharmacy_context_params
_fetch_pharmacy_context = fetch_pharmacy_context


def _build_market_sql(spec: MarketSqlSpec | None = None, **kwargs: Any) -> tuple[str, str, dict[str, Any]]:
    """Build count and data SQL for pharmacy market summaries."""
    if spec is not None and kwargs:
        raise TypeError("_build_market_sql accepts either spec or keyword arguments, not both")
    resolved_spec = spec if spec is not None else MarketSqlSpec(**kwargs)
    return build_market_sql(resolved_spec)


async def _build_market_summary_query_sql(session, query: _MarketSummaryQuery):
    has_partd = await _is_table_available(session, PartDPharmacyActivity.__table__)
    has_license = await _is_table_available(session, PharmacyLicenseRecord.__table__)
    has_other_id = await _is_table_available(session, NPIDataOtherIdentifier.__table__)
    address_table_sql = await _resolve_pharmacy_address_table_sql(session)
    market_spec = MarketSqlSpec(
        scope=query.scope,
        sort=query.sort,
        order=query.order,
        include_staffing=query.include_staffing,
        has_partd=has_partd,
        has_license=has_license,
        has_other_id=has_other_id,
        market_id_filter=query.market_id,
        state=query.state,
        city=query.city,
        county=query.county,
        zip_code=query.zip_code,
        chain=query.chain,
        address_table_sql=address_table_sql,
        min_address_sources=query.min_address_sources,
    )
    count_sql, data_sql, parameter_map = _build_market_sql(spec=market_spec)
    parameter_map = dict(parameter_map)
    parameter_map.update(
        {
            "as_of": query.as_of,
            "limit": query.limit,
            "offset": query.offset,
        }
    )
    return count_sql, data_sql, scoped_address_parameters(parameter_map)


async def _load_market_summary_rows(session, query: _MarketSummaryQuery):
    count_sql, data_sql, parameter_map = await _build_market_summary_query_sql(session, query)
    market_rows = (await session.execute(text(data_sql), parameter_map)).mappings().all()
    total = _coerce_int(market_rows[0].get("total_count")) if market_rows else 0
    if not market_rows and query.offset > 0:
        total = _coerce_int((await session.execute(text(count_sql), parameter_map)).scalar())
    return total, market_rows


async def _query_market_summaries(
    session,
    query: _MarketSummaryQuery,
) -> tuple[int, list[dict[str, Any]]]:
    """Query market summaries."""
    total, market_rows = await _load_market_summary_rows(session, query)
    return total, [_normalize_market_summary(market_row, query) for market_row in market_rows]


def _market_list_request(args):
    """Parse one pharmacy-market list request without performing I/O."""
    args.get("page")
    args.get("page_size")
    args.get("limit")
    args.get("offset")
    args.get("start")
    pagination = parse_pagination(
        args,
        default_limit=DEFAULT_PAGE_SIZE,
        max_limit=MAX_PAGE_SIZE,
        default_page=1,
        allow_offset=True,
        allow_start=True,
        allow_page_size=True,
    )
    state = args.get("state")
    city = args.get("city")
    county = args.get("county")
    zip_code = _parse_optional_zip(args.get("zip"))
    default_scope = "city"
    if zip_code:
        default_scope = "zip"
    elif county:
        default_scope = "county"
    elif state and not city:
        default_scope = "state"

    scope = _parse_scope(args.get("scope"), default=default_scope)
    sort = _parse_sort(args.get("sort"), default="access_score")
    order = _parse_order(args.get("order"), default="desc")
    as_of = _parse_date_param(args.get("as_of"), "as_of") or datetime.date.today()
    include_staffing = _is_boolean_parameter_enabled(args.get("include_staffing"), default=False)
    chain = _canonical_chain(args.get("chain"))
    query = _MarketSummaryQuery(
        scope=scope,
        sort=sort,
        order=order,
        as_of=as_of,
        include_staffing=include_staffing,
        limit=pagination.limit,
        offset=pagination.offset,
        state=(str(state).strip().upper() if state else None),
        city=(str(city).strip().upper() if city else None),
        county=(str(county).strip() if county else None),
        zip_code=zip_code,
        chain=chain,
        min_address_sources=parse_min_address_sources(args),
    )
    response_filter_by_field = {
        "state": state.upper() if state else None,
        "city": city,
        "county": county,
        "zip": zip_code,
        "chain": chain,
    }
    return pagination, query, response_filter_by_field


@blueprint.get("/pharmacies/markets")
async def list_pharmacy_markets(request, *, native_args=None):
    """List pharmacy market summaries under the requested filters."""
    args = _report_args(request, native_args)
    session = _get_session(request)
    pagination, query, response_filter_by_field = _market_list_request(args)
    total, market_items = await _query_market_summaries(session, query)
    return response.json(
        {
            "as_of": query.as_of.isoformat(),
            "scope": query.scope,
            "sort": query.sort,
            "order": query.order,
            "page": pagination.page,
            "page_size": pagination.limit,
            "limit": pagination.limit,
            "offset": pagination.offset,
            "total": total,
            "filters": response_filter_by_field,
            "items": market_items,
            "methodology": _pharmacy_market_methodology(
                query.as_of,
                query.include_staffing,
            ),
        }
    )


@blueprint.get("/pharmacies/markets/<market_id>")
async def get_pharmacy_market_by_id(request, market_id, *, native_args=None):
    """Return one pharmacy market summary by stable market identifier."""
    args = _report_args(request, native_args)
    session = _get_session(request)
    market_id = str(market_id or "").strip()
    if not _MARKET_ID_PATTERN.fullmatch(market_id):
        raise InvalidUsage("market_id must follow one of: state:<...>, city:<...>, county:<...>, zip:<...>")
    scope = market_id.split(":", 1)[0].lower()
    if scope not in _ALLOWED_SCOPES:
        raise InvalidUsage("Unsupported market_id scope")
    as_of = _parse_date_param(args.get("as_of"), "as_of") or datetime.date.today()
    include_staffing = _is_boolean_parameter_enabled(args.get("include_staffing"), default=False)
    total, market_items = await _query_market_summaries(
        session,
        _MarketSummaryQuery(
            scope=scope,
            sort="access_score",
            order="desc",
            as_of=as_of,
            include_staffing=include_staffing,
            limit=1,
            offset=0,
            market_id=market_id,
            min_address_sources=parse_min_address_sources(args),
        ),
    )
    if total <= 0 or not market_items:
        raise NotFound("Unknown market_id")
    return response.json(
        {
            "as_of": as_of.isoformat(),
            "item": market_items[0],
            "methodology": _pharmacy_market_methodology(as_of, include_staffing),
        }
    )


def _parse_pharmacy_access_rankings_pagination(args):
    return parse_pagination(
        args,
        default_limit=DEFAULT_PAGE_SIZE,
        max_limit=MAX_PAGE_SIZE,
        default_page=1,
        allow_offset=True,
        allow_start=True,
        allow_page_size=True,
    )


def _rank_pharmacy_access_markets(market_items, offset: int) -> list[dict]:
    ranked_markets = []
    for rank, market_item in enumerate(market_items, start=offset + 1):
        ranked_market_dict = dict(market_item)
        ranked_market_dict["rank"] = rank
        ranked_markets.append(ranked_market_dict)
    return ranked_markets


@blueprint.get("/pharmacies/rankings/access")
async def list_pharmacy_access_rankings(request, *, native_args=None):
    """Rank pharmacy markets by the selected access metric."""
    args = _report_args(request, native_args)
    session = _get_session(request)
    args.get("page")
    args.get("page_size")
    args.get("limit")
    args.get("offset")
    args.get("start")
    pagination = _parse_pharmacy_access_rankings_pagination(args)
    state = args.get("state")
    city = args.get("city")
    county = args.get("county")
    zip_code = _parse_optional_zip(args.get("zip"))
    default_scope = "city"
    if zip_code:
        default_scope = "zip"
    elif county:
        default_scope = "county"
    elif state and not city:
        default_scope = "state"

    scope = _parse_scope(args.get("scope"), default=default_scope)
    as_of = _parse_date_param(args.get("as_of"), "as_of") or datetime.date.today()
    include_staffing = _is_boolean_parameter_enabled(args.get("include_staffing"), default=False)
    chain = _canonical_chain(args.get("chain"))
    query = _MarketSummaryQuery(
        scope=scope,
        sort="access_score",
        order="desc",
        as_of=as_of,
        include_staffing=include_staffing,
        limit=pagination.limit,
        offset=pagination.offset,
        state=(str(state).strip().upper() if state else None),
        city=(str(city).strip().upper() if city else None),
        county=(str(county).strip() if county else None),
        zip_code=zip_code,
        chain=chain,
        min_address_sources=parse_min_address_sources(args),
    )
    total, market_items = await _query_market_summaries(session, query)
    return _access_ranking_response(
        pagination,
        as_of,
        include_staffing,
        query,
        total,
        market_items,
    )


def _access_ranking_response(
    pagination,
    as_of,
    include_staffing: bool,
    query: _MarketSummaryQuery,
    total: int,
    market_items,
):
    ranked_markets = _rank_pharmacy_access_markets(market_items, pagination.offset)
    return response.json(
        {
            "as_of": as_of.isoformat(),
            "scope": query.scope,
            "page": pagination.page,
            "page_size": pagination.limit,
            "limit": pagination.limit,
            "offset": pagination.offset,
            "total": total,
            "items": ranked_markets,
            "methodology": _pharmacy_market_methodology(as_of, include_staffing),
        }
    )


@blueprint.get("/pharmacies/chains/summary")
async def get_pharmacy_chain_summary(request, *, native_args=None):
    """Return pharmacy-chain coverage and access summary metrics."""
    args = _report_args(request, native_args)
    session = _get_session(request)
    args.get("name_like")
    names = _extract_name_like_filters(args)
    if not names:
        raise InvalidUsage("At least one name_like value is required")
    include_states = _is_boolean_parameter_enabled(args.get("include_states"), default=True)
    summary, histogram_entries, states, staffing_helper_available = await _query_chain_summary(
        session,
        names=names,
        include_states=include_states,
        **({"min_address_sources": parse_min_address_sources(args)} if "min_address_sources" in args else {}),
    )
    return response.json(
        {
            "filters": {
                "name_like": names,
                "include_states": include_states,
            },
            "summary": {
                "pharmacy_npi_count": _coerce_int(summary.get("pharmacy_npi_count")),
                "insured_pharmacy_npi_count": _coerce_int(summary.get("insured_pharmacy_npi_count")),
                "active_pharmacy_count": _coerce_int(summary.get("active_pharmacy_count")),
                "pharmacist_count": _coerce_int(summary.get("pharmacist_count")),
            },
            "histogram": [
                {
                    "label": str(histogram_entry.get("label")),
                    "count": _coerce_int(histogram_entry.get("count")),
                }
                for histogram_entry in histogram_entries
                if histogram_entry.get("label") is not None
            ],
            "states": [
                {
                    "state": str(state_entry.get("state") or "").upper(),
                    "active_pharmacy_count": _coerce_int(state_entry.get("active_pharmacy_count")),
                    "pharmacy_npi_count": _coerce_int(state_entry.get("pharmacy_npi_count")),
                    "insured_pharmacy_npi_count": _coerce_int(state_entry.get("insured_pharmacy_npi_count")),
                    "pharmacist_count": _coerce_int(state_entry.get("pharmacist_count")),
                }
                for state_entry in states
                if state_entry.get("state")
            ],
            "methodology": _pharmacy_chain_summary_methodology(staffing_helper_available=staffing_helper_available),
        }
    )


@blueprint.get("/pharmacies/state-stats", name="pharmacy_state_stats")
async def get_pharmacy_state_stats(request, *, native_args=None):
    """Return state-level pharmacy access summary metrics."""
    args = _report_args(request, native_args)
    session = _get_session(request)
    states, staffing_helper_available = await _query_pharmacy_state_stats(
        session, **({"min_address_sources": parse_min_address_sources(args)} if "min_address_sources" in args else {})
    )
    return response.json(
        _build_pharmacy_state_stats_payload(
            states,
            staffing_helper_available=staffing_helper_available,
        )
    )


@blueprint.get("/pharmacies/<npi>/market-context")
async def get_pharmacy_market_context(request, npi, *, native_args=None):
    """Return market context for one pharmacy NPI."""
    args = _report_args(request, native_args)
    session = _get_session(request)
    parsed_npi = _parse_npi(npi)
    as_of = _parse_date_param(args.get("as_of"), "as_of") or datetime.date.today()
    include_staffing = _is_boolean_parameter_enabled(args.get("include_staffing"), default=False)

    min_address_sources = parse_min_address_sources(args)
    pharmacy = await _fetch_pharmacy_context(
        session,
        npi=parsed_npi,
        as_of=as_of,
        **({"min_address_sources": min_address_sources} if min_address_sources else {}),
    )
    if not pharmacy:
        raise NotFound("Pharmacy not found for supplied NPI")

    scope = "city"
    if pharmacy.get("zip_code"):
        scope = "zip"
    if pharmacy.get("city") and pharmacy.get("state"):
        scope = "city"
    elif pharmacy.get("county") and pharmacy.get("state"):
        scope = "county"
    elif pharmacy.get("state"):
        scope = "state"

    total, market_items = await _query_market_summaries(
        session,
        _MarketSummaryQuery(
            scope=scope,
            sort="access_score",
            order="desc",
            as_of=as_of,
            include_staffing=include_staffing,
            limit=1,
            offset=0,
            state=(str(pharmacy.get("state") or "").strip().upper() or None),
            city=(str(pharmacy.get("city") or "").strip().upper() or None),
            county=(str(pharmacy.get("county") or "").strip() or None),
            zip_code=(str(pharmacy.get("zip_code") or "").strip() or None),
            min_address_sources=min_address_sources,
        ),
    )
    market = market_items[0] if total > 0 and market_items else None
    return response.json(
        {
            "npi": parsed_npi,
            "as_of": as_of.isoformat(),
            "market_scope": scope,
            "pharmacy": pharmacy,
            "market": market,
            "methodology": _pharmacy_market_methodology(as_of, include_staffing),
        }
    )


async def read_managed_pharmacy_report(request, kind, native_args):
    """Dispatch only the fixed reports inside the already-authorized Reader scope."""
    if current_network_address_scope() is None or kind not in MANAGED_REPORT_FIELDS:
        raise InvalidUsage("Managed report scope is required.")
    handlers_by_kind = {
        "pharmacy-markets": list_pharmacy_markets,
        "pharmacy-market": get_pharmacy_market_by_id,
        "pharmacy-rankings": list_pharmacy_access_rankings,
        "pharmacy-chain-summary": get_pharmacy_chain_summary,
        "pharmacy-state-stats": get_pharmacy_state_stats,
        "pharmacy-context": get_pharmacy_market_context,
    }
    path_args = (
        (native_args.get("market_id"),)
        if kind == "pharmacy-market"
        else (native_args.get("npi"),)
        if kind == "pharmacy-context"
        else ()
    )
    if path_args and (type(path_args[0]) is not str or not path_args[0]):
        raise InvalidUsage("Report identity is required.")
    return await handlers_by_kind[kind](request, *path_args, native_args=native_args)
