# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

from datetime import datetime
from typing import Any

import sanic.exceptions
from asyncpg import UndefinedTableError as UndefinedTableError
from sanic import Blueprint, response
from sanic.exceptions import InvalidUsage
from sqlalchemy import and_, func, or_, select

from api.endpoint.network_catalog import _catalog_response
from api.for_human import attributes_labels as attributes_labels
from api.for_human import benefits_labels as benefits_labels
from api.http.openapi_contract import openapi_query_params
from api.network_address_scope import canonical_network_read, current_network_address_scope, scoped_aca_plan_clause
from api.plan_local_pricing import (
    MAX_VALID_AGE,
    MAX_VALID_YEAR,
    MIN_VALID_AGE,
    MIN_VALID_YEAR,
    collect_scoped_price_bounds,
    effective_age_band_clause,
    filter_age_specific_price_rows,
    parse_bounded_int,
)
from api.plans import (
    compute_facets,
    default_boolean_facets,
    distinct_state_codes,
    empty_facets,
    get_list_param,
    match_state_zip_rating_areas,
    match_zip_rating_areas,
    normalize_attribute_map,
    normalize_county_name,
    paired_rating_area_clause,
    rating_areas_for_zip,
    run_find_a_plan,
    run_get_plan,
    states_for_zip,
    summary_attributes_to_dict,
    summary_benefits_to_dict,
    zip_counties_by_state,
)
from api.provider_detail_sql import any_bigint_filter, any_string_filter
from db.connection import db as sa_db
from db.models import (
    GeoZipLookup,
    ImportLog,
    Issuer,
    Plan,
    PlanAttributes,
    PlanBenefits,
    PlanDrugStats,
    PlanFormulary,
    PlanNetworkTierRaw,
    PlanNPIRaw,
    PlanPrices,
    PlanRatingAreas,
    PlanSearchSummary,
)
from db.tiger_models import ZipState


def _prefix_range_bounds(prefix: str) -> tuple[str, str] | None:
    """Return an exact half-open code-point range for a literal string prefix."""

    if not prefix or any(ch in prefix for ch in ("%", "_", "\\")):
        return None
    for index in range(len(prefix) - 1, -1, -1):
        code_point = ord(prefix[index])
        if code_point == 0xD7FF:
            next_code = 0xE000
        elif code_point < 0x10FFFF:
            next_code = code_point + 1
        else:
            continue
        return prefix, prefix[:index] + chr(next_code)
    return None


def _pattern_prefix_predicate(column, prefix: str):
    """Match a literal prefix using varchar_pattern_ops range bounds when safe."""

    bounds = _prefix_range_bounds(prefix)
    if bounds is None:
        return column.like(f"{prefix}%")
    lower, upper = bounds
    return and_(column.op("~>=~")(lower), column.op("~<~")(upper))


def _format_benefit_cost(copay, coins):
    values = []
    if copay and copay != "Not Applicable":
        values.append(copay)
    if coins and coins != "Not Applicable":
        values.append(coins)
    return ", ".join(values) if values else None


def _format_benefit_entry(row_dict: dict[str, Any]) -> dict[str, Any]:
    benefit_entry = row_dict.copy()
    for key in ("full_plan_id", "year", "plan_id"):
        benefit_entry.pop(key, None)
    benefit_entry["in_network_tier1"] = _format_benefit_cost(
        benefit_entry.pop("copay_inn_tier1", None),
        benefit_entry.pop("coins_inn_tier1", None),
    )
    benefit_entry["in_network_tier2"] = _format_benefit_cost(
        benefit_entry.pop("copay_inn_tier2", None),
        benefit_entry.pop("coins_inn_tier2", None),
    )
    benefit_entry["out_network"] = _format_benefit_cost(
        benefit_entry.pop("copay_outof_net", None),
        benefit_entry.pop("coins_outof_net", None),
    )
    name = row_dict.get("benefit_name")
    if name in benefits_labels:
        benefit_entry["human_attr_name"] = benefits_labels[name]
    return benefit_entry


plan_table = Plan.__table__
plan_attributes_table = PlanAttributes.__table__
plan_benefits_table = PlanBenefits.__table__
plan_formulary_table = PlanFormulary.__table__
plan_drug_stats_table = PlanDrugStats.__table__
plan_network_tier_table = PlanNetworkTierRaw.__table__
plan_npi_table = PlanNPIRaw.__table__
plan_prices_table = PlanPrices.__table__
geo_zip_lookup_table = GeoZipLookup.__table__
plan_rating_areas_table = PlanRatingAreas.__table__
zip_state_table = ZipState.__table__
import_log_table = ImportLog.__table__
issuer_table = Issuer.__table__
plan_search_summary_table = PlanSearchSummary.__table__


SUMMARY_BOOLEAN_COLUMNS = {
    "has_adult_dental": plan_search_summary_table.c.has_adult_dental,
    "has_child_dental": plan_search_summary_table.c.has_child_dental,
    "has_adult_vision": plan_search_summary_table.c.has_adult_vision,
    "has_child_vision": plan_search_summary_table.c.has_child_vision,
    "telehealth_supported": plan_search_summary_table.c.telehealth_supported,
    "is_hsa": plan_search_summary_table.c.is_hsa,
    "is_dental_only": plan_search_summary_table.c.is_dental_only,
    "is_catastrophic": plan_search_summary_table.c.is_catastrophic,
    "is_on_exchange": plan_search_summary_table.c.is_on_exchange,
    "is_off_exchange": plan_search_summary_table.c.is_off_exchange,
}

PRICE_RATE_COLUMNS = (
    "individual_rate",
    "individual_tobacco_rate",
    "couple",
    "primary_subscriber_and_one_dependent",
    "primary_subscriber_and_two_dependents",
    "primary_subscriber_and_three_or_more_dependents",
    "couple_and_one_dependent",
    "couple_and_two_dependents",
    "couple_and_three_or_more_dependents",
)

blueprint = Blueprint("plan", url_prefix="/plan", version=1)


def _parse_bool(value: str | None, param_name: str) -> bool | None:
    if value in (None, "", "null"):
        return None
    if isinstance(value, bool):
        return value
    lowered = value.strip().lower()
    if lowered in {"true", "1", "yes", "y"}:
        return True
    if lowered in {"false", "0", "no", "n"}:
        return False
    raise InvalidUsage(f"Parameter '{param_name}' must be boolean-like")


def _parse_float(value: str | None, param_name: str) -> float | None:
    if value in (None, "", "null"):
        return None
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise InvalidUsage(f"Parameter '{param_name}' must be numeric") from exc


def _append_filter(filters_by_name: dict[str, Any], key: str, value: Any):
    if value is None or value == "":
        return
    filters_by_name[key] = value


def _get_session(request):
    session = getattr(request.ctx, "sa_session", None)
    if session is None:
        raise RuntimeError("SQLAlchemy session not available on request context")
    return session


def _row_to_dict(row):
    mapping = getattr(row, "_mapping", None)
    if mapping is not None:
        try:
            row_by_field = dict(mapping)
        except TypeError, ValueError:
            row_by_field = None
        if row_by_field is not None:
            return row_by_field
    if hasattr(row, "keys") and hasattr(row, "__getitem__"):
        try:
            row_by_field = {key: row[key] for key in row.keys()}
        except TypeError, ValueError:
            row_by_field = None
        if row_by_field is not None:
            return row_by_field
    if isinstance(row, dict):
        return dict(row)
    try:
        return dict(row)
    except TypeError, ValueError:
        return {}


def _result_rows(result):
    if hasattr(result, "all"):
        try:
            result_rows = result.all()
        except TypeError:
            result_rows = None
        if result_rows is not None:
            return result_rows
    return list(result)


def _result_scalar(result):
    if hasattr(result, "scalar"):
        return result.scalar()
    rows = _result_rows(result)
    if not rows:
        return None
    first = rows[0]
    if isinstance(first, (tuple, list)):
        return first[0]
    if isinstance(first, dict):
        return next(iter(first.values()))
    return first


def _normalize_plan_variant(raw_variant):
    if raw_variant is None:
        return None
    if isinstance(raw_variant, (list, tuple)):
        if not raw_variant:
            return None
        normalized_variant = raw_variant[0]
    elif isinstance(raw_variant, str):
        normalized_variant = raw_variant.strip()
        if normalized_variant.startswith("(") and normalized_variant.endswith(")"):
            normalized_variant = normalized_variant[1:-1].strip()
            if normalized_variant.endswith(","):
                normalized_variant = normalized_variant[:-1]
            if (normalized_variant.startswith("'") and normalized_variant.endswith("'")) or (
                normalized_variant.startswith('"') and normalized_variant.endswith('"')
            ):
                normalized_variant = normalized_variant[1:-1]
    else:
        normalized_variant = raw_variant
    normalized_text = str(normalized_variant).strip()
    return normalized_text or None


def _unique_plan_variants(raw_variants):
    seen_variants = set()
    ordered_variants = []
    for raw_variant in raw_variants:
        normalized_variant = _normalize_plan_variant(raw_variant)
        if normalized_variant is None or normalized_variant in seen_variants:
            continue
        seen_variants.add(normalized_variant)
        ordered_variants.append(normalized_variant)
    return ordered_variants


def _plan_level_plan_id_column(table):
    return func.coalesce(table.c.plan_id, func.left(func.coalesce(table.c.full_plan_id, ""), 14))


def _collect_price_bounds(query_result, *, is_tobacco: bool = False, age: int | None = None):
    return collect_scoped_price_bounds(
        query_result,
        row_to_dict=_row_to_dict,
        result_rows=_result_rows,
        is_tobacco=is_tobacco,
        age=age,
    )


_default_boolean_facets = default_boolean_facets
_empty_facets = empty_facets
_compute_facets = compute_facets
_normalize_attribute_map = normalize_attribute_map
_get_list_param = get_list_param
_summary_attributes_to_dict = summary_attributes_to_dict
_summary_benefits_to_dict = summary_benefits_to_dict
_distinct_state_codes = distinct_state_codes
_normalize_county_name = normalize_county_name
_zip_counties_by_state = zip_counties_by_state
_match_state_zip_rating_areas = match_state_zip_rating_areas
_match_zip_rating_areas = match_zip_rating_areas
_paired_rating_area_clause = paired_rating_area_clause
_rating_areas_for_zip = rating_areas_for_zip
_states_for_zip = states_for_zip


@blueprint.get("/")
async def index_status(request):
    """Return plan index readiness and generation metadata."""
    session = _get_session(request)

    plan_count_res = await session.execute(select(sa_db.func.count(plan_table.c.plan_id)))
    plan_count = _result_scalar(plan_count_res) or 0

    import_error_res = await session.execute(select(sa_db.func.count(import_log_table.c.checksum)))
    import_errors = _result_scalar(import_error_res) or 0

    network_count_res = await session.execute(
        select(sa_db.func.count(sa_db.func.distinct(plan_npi_table.c.checksum_network)))
    )
    network_count = _result_scalar(network_count_res) or 0

    data = {
        "date": datetime.utcnow().isoformat(),
        "release": request.app.config.get("RELEASE"),
        "environment": request.app.config.get("ENVIRONMENT"),
        "plan_count": plan_count,
        "plans_network_count": network_count,
        "import_log_errors": import_errors,
    }
    return response.json(data, default=str)


@blueprint.get("/all")
async def all_plans(request):
    """List plans matching the supplied request filters."""
    session = _get_session(request)
    result = await session.execute(select(plan_table))
    rows = [_row_to_dict(row) for row in _result_rows(result)]
    return response.json(rows, default=str)


@blueprint.get("/all/variants")
async def all_plans_variants(request):
    """List plan variants matching the supplied request filters."""
    session = _get_session(request)
    limit = request.args.get("limit")
    offset = request.args.get("offset")

    stmt = select(
        plan_table.c.marketing_name,
        plan_table.c.plan_id,
        plan_attributes_table.c.full_plan_id,
        plan_table.c.year,
    ).select_from(
        plan_table.join(
            plan_attributes_table,
            and_(
                plan_table.c.plan_id == plan_attributes_table.c.plan_id,
                plan_table.c.year == plan_attributes_table.c.year,
            ),
        )
    )

    if limit:
        stmt = stmt.limit(int(limit))
        if offset:
            stmt = stmt.offset(int(offset))

    variant_result = await session.execute(stmt)
    plan_variants = []
    for variant_row in _result_rows(variant_result):
        row_dict = _row_to_dict(variant_row)
        plan_variants.append(
            {
                "marketing_name": row_dict.get("marketing_name"),
                "plan_id": row_dict.get("plan_id"),
                "full_plan_id": row_dict.get("full_plan_id"),
                "year": row_dict.get("year"),
            }
        )
    return response.json(plan_variants, default=str)


async def _fetch_networks_by_checksum(session, checksums):
    """Read requested checksums together within the bound canonical scope."""
    if not checksums:
        return {}
    stmt = (
        select(
            plan_network_tier_table.c.plan_id,
            plan_network_tier_table.c.year,
            plan_network_tier_table.c.checksum_network,
            plan_network_tier_table.c.network_tier,
            issuer_table.c.issuer_id,
            issuer_table.c.issuer_name,
            issuer_table.c.issuer_marketing_name,
            issuer_table.c.state.label("issuer_state"),
        )
        .select_from(
            plan_network_tier_table.join(
                issuer_table,
                issuer_table.c.issuer_id == plan_network_tier_table.c.issuer_id,
            )
        )
        .where(any_bigint_filter(plan_network_tier_table.c.checksum_network, checksums, "checksum_network"))
    )

    if current_network_address_scope() is not None:
        stmt = stmt.where(
            scoped_aca_plan_clause(
                plan_id=plan_network_tier_table.c.plan_id,
                year=plan_network_tier_table.c.year,
                issuer_id=plan_network_tier_table.c.issuer_id,
                state=issuer_table.c.state,
                checksum_network=plan_network_tier_table.c.checksum_network,
            )
        )
    network_result = await session.execute(stmt)
    network_rows = _result_rows(network_result)
    rows_by_checksum = {}
    for network_row in network_rows:
        rows_by_checksum.setdefault(_row_to_dict(network_row).get("checksum_network"), []).append(network_row)
    return {
        checksum: _network_entry_document(matching_network_rows)
        for checksum, matching_network_rows in rows_by_checksum.items()
    }


async def _fetch_network_entry(session, checksum):
    """Keep the existing single-checksum response on the bulk read path."""
    return (await _fetch_networks_by_checksum(session, [checksum])).get(checksum)


def _network_entry_document(network_rows):
    """Shape complete permitted plan rows into the existing legacy response."""
    plans = []
    seen_plan_keys = set()
    first_row = _row_to_dict(network_rows[0])
    for network_row in network_rows:
        row_dict = _row_to_dict(network_row)
        key = (row_dict.get("plan_id"), row_dict.get("year"))
        if key not in seen_plan_keys:
            plans.append({"plan_id": row_dict.get("plan_id"), "year": row_dict.get("year")})
            seen_plan_keys.add(key)

    issuer_marketing_name = first_row.get("issuer_marketing_name") or ""
    network_tier = first_row.get("network_tier") or "N/A"
    display_name = network_tier.replace("-", " ").replace("  ", " ")

    return {
        "plans": plans,
        "checksum": first_row.get("checksum_network"),
        "network_tier": display_name,
        "issuer": first_row.get("issuer_id"),
        "issuer_name": first_row.get("issuer_name"),
        "issuer_marketing_name": issuer_marketing_name,
        "issuer_display_name": issuer_marketing_name or first_row.get("issuer_name"),
        "issuer_state": first_row.get("issuer_state"),
    }


@blueprint.get("/network/id/<checksum>")
@canonical_network_read
async def get_network_by_checksum(request, checksum):
    """Return legacy network metadata with optional approved canonical scope."""
    session = _get_session(request)
    entry = await _fetch_network_entry(session, int(checksum))
    if entry is None:
        raise sanic.exceptions.NotFound
    return response.json(entry, default=str)


@blueprint.get(
    "/network/multiple/<checksums>",
    name="get_networks_by_checksums",
)
@canonical_network_read
async def get_network_batch_by_checksums(request, checksums):
    """Return networks matching a collection of stable checksums."""
    session = _get_session(request)
    values = [value.strip() for value in checksums.split(",") if value.strip()]
    selected_checksums = []
    seen_checksums = set()

    for value in values:
        try:
            checksum = int(value)
        except ValueError:
            continue
        if checksum in seen_checksums:
            continue
        seen_checksums.add(checksum)
        selected_checksums.append(checksum)

    entries = await _fetch_networks_by_checksum(session, selected_checksums)
    payload = [entries[checksum] for checksum in selected_checksums if checksum in entries]

    if not payload:
        raise sanic.exceptions.NotFound

    return response.json(payload, default=str)


@blueprint.post("/network/autocomplete")
async def get_approved_autocomplete_list(request):
    """Authorize approved ACA metadata before limits and geographic fallback."""
    return await _catalog_response(request, "autocomplete")


@blueprint.get("/network/autocomplete")
async def get_autocomplete_list(request):
    """Return plan-search autocomplete candidates."""
    session = _get_session(request)
    text = request.args.get("query")
    if not text:
        return response.json({"plans": []}, default=str)

    state = request.args.get("state")
    zip_code = request.args.get("zip_code")

    stmt = select(plan_table).where(
        or_(
            plan_table.c.marketing_name.ilike(f"%{text.lower()}%"),
            plan_table.c.plan_id.ilike(f"%{text.lower()}%"),
        )
    )

    if state:
        stmt = stmt.where(plan_table.c.state == state)
    elif zip_code:
        zip_states = await _states_for_zip(session, zip_code)
        if not zip_states:
            return response.json({"plans": []}, default=str)
        stmt = stmt.where(any_string_filter(plan_table.c.state, zip_states, "zip_states"))

    stmt = stmt.limit(100)

    plan_result = await session.execute(stmt)
    plan_rows = _result_rows(plan_result)
    if not plan_rows:
        return response.json({"plans": []}, default=str)

    plans_by_id = {}
    plan_ids = []
    for plan_row in plan_rows:
        row_dict = _row_to_dict(plan_row)
        plan_id = row_dict.get("plan_id")
        if plan_id not in plans_by_id:
            plan_row_dict = dict(row_dict)
            plan_row_dict["network_checksum"] = {}
            plans_by_id[plan_id] = plan_row_dict
            plan_ids.append(plan_id)

    network_stmt = select(
        plan_network_tier_table.c.plan_id,
        plan_network_tier_table.c.checksum_network,
        plan_network_tier_table.c.network_tier,
    ).where(any_string_filter(plan_network_tier_table.c.plan_id, plan_ids, "plan_ids"))

    network_result = await session.execute(network_stmt)
    for plan_id, checksum, tier in _result_rows(network_result):
        if plan_id in plans_by_id:
            plans_by_id[plan_id]["network_checksum"][str(checksum)] = tier

    network_plans = [plan for plan in plans_by_id.values() if plan["network_checksum"]]
    return response.json({"plans": network_plans}, default=str)


@blueprint.get("/search", name="find_a_plan")
@openapi_query_params(
    "age",
    "csr_variations",
    "deductible_max",
    "deductible_min",
    "exclude_issuer_ids",
    "has_adult_dental",
    "has_adult_vision",
    "has_child_dental",
    "has_child_vision",
    "is_catastrophic",
    "is_dental_only",
    "is_hsa",
    "is_off_exchange",
    "is_on_exchange",
    "issuer_id",
    "issuer_ids",
    "limit",
    "metal_levels",
    "moop_max",
    "moop_min",
    "network_state",
    "network_state_mode",
    "network_state_scope",
    "offset",
    "order",
    "order_by",
    "page",
    "page_size",
    "per_issuer_limit",
    "plan_id",
    "plan_types",
    "premium_max",
    "premium_min",
    "q",
    "rating_area",
    "start",
    "state",
    "telehealth_supported",
    "tobacco",
    "top_plans_per_issuer",
    "year",
    "zip_code",
)
async def find_a_plan(request):
    """Search indexed plans using normalized request criteria."""
    return await run_find_a_plan(request)


@blueprint.get("/price/<plan_id>", name="get_price_plan_by_plan_id")
@blueprint.get("/price/<plan_id>/year", name="get_price_plan_by_plan_id_and_year")
async def get_price_plan(request, plan_id, year=None, variant=None):
    """Return price data for one plan version."""
    session = _get_session(request)
    age_raw = request.args.get("age")
    rating_area_raw = request.args.get("rating_area")
    _ = variant
    query_year = request.args.get("year")
    year_raw = query_year if query_year is not None else year

    year = parse_bounded_int(year_raw, "year", min_value=MIN_VALID_YEAR, max_value=MAX_VALID_YEAR) if year_raw else None
    age_value = (
        parse_bounded_int(
            age_raw,
            "age",
            min_value=MIN_VALID_AGE,
            max_value=MAX_VALID_AGE,
            error_message="age must be between 0 and 125",
        )
        if age_raw is not None and str(age_raw).strip()
        else None
    )
    rating_area = str(rating_area_raw).strip() if rating_area_raw is not None else ""
    rating_area = rating_area or None

    stmt = select(plan_prices_table).where(plan_prices_table.c.plan_id == plan_id)
    if year is not None:
        stmt = stmt.where(plan_prices_table.c.year == year)
    if rating_area is not None:
        stmt = stmt.where(plan_prices_table.c.rating_area_id == rating_area)
    if age_value is not None:
        stmt = stmt.where(effective_age_band_clause(plan_prices_table, age_value))
    price_result = await session.execute(stmt)
    plan_prices = [_row_to_dict(price_row) for price_row in _result_rows(price_result)]
    if year is not None:
        plan_prices = [price_entry for price_entry in plan_prices if price_entry.get("year") == year]
    plan_prices = filter_age_specific_price_rows(plan_prices, age_value)
    return response.json(plan_prices, default=str)


@blueprint.post("/price/bulk", name="get_price_plans_bulk")
async def get_price_plans_bulk(request):
    """Return price data for a bounded collection of plans."""
    session = _get_session(request)
    request_body = request.json or {}
    if not isinstance(request_body, dict):
        raise sanic.exceptions.BadRequest("Request body must be a JSON object")

    raw_plan_ids = request_body.get("plan_ids")
    if not isinstance(raw_plan_ids, (list, tuple, set)):
        raise sanic.exceptions.BadRequest("plan_ids must be an array of plan IDs")
    plan_ids = [str(raw_plan_id).strip() for raw_plan_id in raw_plan_ids if raw_plan_id is not None]
    plan_ids = [pid for pid in plan_ids if pid]
    if not plan_ids:
        raise sanic.exceptions.BadRequest("plan_ids cannot be empty")
    raw_year = request_body.get("year")
    year = (
        parse_bounded_int(
            raw_year, "year", min_value=MIN_VALID_YEAR, max_value=MAX_VALID_YEAR, error_message="year must be numeric"
        )
        if raw_year is not None
        else None
    )
    raw_age = request_body.get("age")
    age = (
        parse_bounded_int(
            raw_age,
            "age",
            min_value=MIN_VALID_AGE,
            max_value=MAX_VALID_AGE,
            error_message="age must be between 0 and 125",
        )
        if raw_age is not None
        else None
    )
    rating_area = request_body.get("rating_area")
    if rating_area is not None:
        rating_area = str(rating_area).strip() or None
    stmt = select(plan_prices_table).where(any_string_filter(plan_prices_table.c.plan_id, plan_ids, "plan_ids"))
    if year is not None:
        stmt = stmt.where(plan_prices_table.c.year == year)
    if rating_area:
        stmt = stmt.where(plan_prices_table.c.rating_area_id == rating_area)
    if age is not None:
        stmt = stmt.where(effective_age_band_clause(plan_prices_table, age))
    price_result = await session.execute(stmt)
    price_rows = filter_age_specific_price_rows(
        [_row_to_dict(price_row) for price_row in _result_rows(price_result)], age
    )
    prices_by_plan = {pid: [] for pid in plan_ids}
    for price_row in price_rows:
        pid = price_row.get("plan_id")
        if pid in prices_by_plan:
            prices_by_plan[pid].append(price_row)
    missing_plan_ids = [pid for pid, entries in prices_by_plan.items() if not entries]
    return response.json(
        {"results": prices_by_plan, "missing": missing_plan_ids},
        default=str,
    )


def _fallback_issuer_name_from_attributes(attributes: Any) -> str | None:
    if not isinstance(attributes, dict):
        return None
    marketing_attr = attributes.get("IssuerMarketPlaceMarketingName")
    raw_name = marketing_attr.get("attr_value") if isinstance(marketing_attr, dict) else marketing_attr
    if isinstance(raw_name, str) and raw_name.strip():
        return raw_name.strip()
    return None


def _path_plan_year(year):
    """Return the plan year named by a URL path value; any other value names no plan."""
    if not (year.isascii() and year.isdecimal() and len(year) == 4):
        raise sanic.exceptions.NotFound
    return int(year)


@blueprint.get("/id/<plan_id>", name="get_plan_by_plan_id")
@blueprint.get("/id/<plan_id>/<year>", name="get_plan_by_plan_id_and_year")
@blueprint.get("/id/<plan_id>/<year>/<variant>", name="get_plan_variant_by_plan_id_and_year")
async def get_plan(request, plan_id, year=None, variant=None):
    """Return one plan version and its indexed attributes."""
    return await run_get_plan(request, plan_id, year=year, variant=variant)
