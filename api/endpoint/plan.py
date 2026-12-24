# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import json
import re
import unicodedata
from datetime import datetime
from typing import Any, Dict, List, Optional

import sanic.exceptions
from asyncpg import UndefinedTableError
from sanic import Blueprint, response
from sanic.exceptions import InvalidUsage
from sqlalchemy import Float, and_, case, cast, func, or_, select, union_all
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncSession

from api.endpoint.network_catalog import _catalog_response
from api.endpoint.pagination import parse_bool_alias, parse_pagination
from api.for_human import attributes_labels, benefits_labels
from api.network_address_scope import canonical_network_read, current_network_address_scope, scoped_aca_plan_clause
from api.provider_detail_sql import any_bigint_filter, any_int_filter, any_string_filter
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
from process.plan_network_state_filter import (
    PlanNetworkStatsUnavailable,
    parse_plan_network_state_params,
    resolve_plan_network_state_clause,
)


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


def _parse_bool(value: Optional[str], param_name: str) -> Optional[bool]:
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


def _parse_float(value: Optional[str], param_name: str) -> Optional[float]:
    if value in (None, "", "null"):
        return None
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise InvalidUsage(f"Parameter '{param_name}' must be numeric") from exc


def _append_filter(filters_by_name: Dict[str, Any], key: str, value: Any):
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


def _collect_price_bounds(result):
    bounds_by_plan = {}
    for row in _result_rows(result):
        row_dict = _row_to_dict(row)
        plan_id = row_dict.get("plan_id")
        year = row_dict.get("year")
        if not plan_id or year is None:
            continue
        key = (plan_id, year)
        values = []
        for column in PRICE_RATE_COLUMNS:
            value = row_dict.get(column)
            if value is None:
                continue
            try:
                values.append(float(value))
            except TypeError, ValueError:
                continue
        if not values:
            continue
        min_val = min(values)
        max_val = max(values)
        plan_bounds = bounds_by_plan.setdefault(key, {"min": min_val, "max": max_val})
        plan_bounds["min"] = min(plan_bounds["min"], min_val)
        plan_bounds["max"] = max(plan_bounds["max"], max_val)
    return bounds_by_plan


def _default_boolean_facets():
    return {name: {"true": 0, "false": 0, "null": 0} for name in SUMMARY_BOOLEAN_COLUMNS}


def _empty_facets():
    return {
        "plan_types": [],
        "metal_levels": [],
        "csr_variations": [],
        "boolean_filters": _default_boolean_facets(),
    }


async def _compute_facets(session, filtered_plans):
    def _summary_join():
        return filtered_plans.join(
            plan_search_summary_table,
            and_(
                plan_search_summary_table.c.plan_id == filtered_plans.c.plan_id,
                plan_search_summary_table.c.year == filtered_plans.c.year,
            ),
        )

    async def _grouped_counts(column):
        stmt = (
            select(column.label("value"), func.count().label("count"))
            .select_from(_summary_join())
            .group_by(column)
            .order_by(func.count().desc(), column)
        )
        result = await session.execute(stmt)
        entries = []
        for row in _result_rows(result):
            row_dict = _row_to_dict(row)
            value = row_dict.get("value")
            if value in (None, ""):
                continue
            entries.append({"value": value, "count": int(row_dict.get("count") or 0)})
        return entries

    plan_type_facets = await _grouped_counts(plan_search_summary_table.c.plan_type)
    metal_level_facets = await _grouped_counts(plan_search_summary_table.c.metal_level)
    csr_facets = await _grouped_counts(plan_search_summary_table.c.csr_variation)

    boolean_expressions = []
    for name, column in SUMMARY_BOOLEAN_COLUMNS.items():
        boolean_expressions.extend(
            [
                func.sum(case((column.is_(True), 1), else_=0)).label(f"{name}_true"),
                func.sum(case((column.is_(False), 1), else_=0)).label(f"{name}_false"),
                func.sum(case((column.is_(None), 1), else_=0)).label(f"{name}_null"),
            ]
        )
    boolean_stmt = select(*boolean_expressions).select_from(_summary_join())
    boolean_result = await session.execute(boolean_stmt)
    boolean_rows = _result_rows(boolean_result)
    boolean_row = _row_to_dict(boolean_rows[0]) if boolean_rows else {}
    boolean_facets = _default_boolean_facets()
    for name in SUMMARY_BOOLEAN_COLUMNS:
        boolean_facets[name] = {
            "true": int(boolean_row.get(f"{name}_true") or 0),
            "false": int(boolean_row.get(f"{name}_false") or 0),
            "null": int(boolean_row.get(f"{name}_null") or 0),
        }

    return {
        "plan_types": plan_type_facets,
        "metal_levels": metal_level_facets,
        "csr_variations": csr_facets,
        "boolean_filters": boolean_facets,
    }


def _normalize_attribute_map(attribute_map):
    attributes_by_name = {}
    if not attribute_map:
        return attributes_by_name
    for name, value in attribute_map.items():
        attribute_dict = {}
        if isinstance(value, dict):
            attribute_dict.update(value)
        else:
            attribute_dict["attr_value"] = value
        if "attr_value" not in attribute_dict:
            attribute_dict["attr_value"] = None
        if name in attributes_labels and "human_attr_name" not in attribute_dict:
            attribute_dict["human_attr_name"] = attributes_labels[name]
        attributes_by_name[name] = attribute_dict
    return attributes_by_name


def _get_list_param(args, name):
    values = []
    getlist = getattr(args, "getlist", None)
    if callable(getlist):
        raw_values = getlist(name)
    else:
        raw = args.get(name)
        if raw is None:
            raw_values = []
        elif isinstance(raw, (list, tuple)):
            raw_values = list(raw)
        else:
            raw_values = [raw]
    for raw_value in raw_values:
        if raw_value is None:
            continue
        if isinstance(raw_value, (list, tuple)):
            tokens = raw_value
        else:
            tokens = str(raw_value).split(",")
        for token in tokens:
            cleaned = token.strip()
            if cleaned:
                values.append(cleaned)
    return values


def _summary_attributes_to_dict(payload):
    if payload is None:
        return {}
    data = payload
    if isinstance(payload, str):
        try:
            data = json.loads(payload)
        except TypeError, ValueError:
            return {}
    if not isinstance(data, list):
        return {}
    attributes_by_name = {}
    for attribute_entry in data:
        if not isinstance(attribute_entry, dict):
            continue
        name = attribute_entry.get("attr_name")
        if not name:
            continue
        attributes_by_name[name] = {"attr_value": attribute_entry.get("attr_value")}
    return attributes_by_name


def _summary_benefits_to_dict(payload):
    if payload is None:
        return {}
    data = payload
    if isinstance(payload, str):
        try:
            data = json.loads(payload)
        except TypeError, ValueError:
            return {}
    if not isinstance(data, list):
        return {}
    benefits_by_name = {}
    for benefit_entry in data:
        if not isinstance(benefit_entry, dict):
            continue
        name = benefit_entry.get("benefit_name")
        if not name:
            continue
        benefits_by_name[name] = dict(benefit_entry)
        if name in benefits_labels:
            benefits_by_name[name]["human_attr_name"] = benefits_labels[name]
    return benefits_by_name


def _distinct_state_codes(query_result) -> list[str]:
    """Return sorted nonempty state codes from a one-column query."""

    return sorted(state_record[0] for state_record in _result_rows(query_result) if state_record[0])


_COUNTY_SUFFIX_RE = re.compile(
    r"\s+(?:county|parish|borough|census\s+area|municipality|city\s+and\s+borough)$", re.IGNORECASE
)
_COUNTY_ALIASES = {
    "la": "losangeles",
    "lacounty": "losangeles",
    "vermillion": "vermilion",
}


def _normalize_county_name(raw_name: str | None) -> str:
    folded = unicodedata.normalize("NFKD", raw_name or "").encode("ascii", "ignore").decode("ascii")
    cleaned = re.sub(r"\s+", " ", folded.strip()).lower()
    cleaned = _COUNTY_SUFFIX_RE.sub("", cleaned).strip()
    cleaned = re.sub(r"\bst\.?\s+", "saint ", cleaned)
    cleaned = re.sub(r"\bste\.?\s+", "sainte ", cleaned)
    key = re.sub(r"[^a-z0-9]+", "", cleaned)
    return _COUNTY_ALIASES.get(key, key)


async def _zip_counties_by_state(session, padded_zip: str) -> dict[str, set[str]]:
    counties_by_state: dict[str, set[str]] = {}
    geo_stmt = select(geo_zip_lookup_table.c.state, geo_zip_lookup_table.c.county_name).where(
        geo_zip_lookup_table.c.zip_code == padded_zip
    )
    try:
        geo_rows = _result_rows(await session.execute(geo_stmt))
    except ProgrammingError as exc:
        if not isinstance(getattr(exc, "orig", None), UndefinedTableError):
            raise
        return counties_by_state
    for geo_record in geo_rows:
        st_code = str(geo_record[0] or "").strip().upper()
        county_key = _normalize_county_name(geo_record[1])
        if st_code and county_key:
            counties_by_state.setdefault(st_code, set()).add(county_key)
    return counties_by_state


def _match_state_zip_rating_areas(st_rows, zip3: str, st_counties: set[str]) -> list[str]:
    non_shop_rows = [rec for rec in st_rows if str(rec[4] or "").strip().upper() != "SHOP"]
    zip3_hits: set[str] = set()
    county_hits: set[str] = set()
    for _st, county_val, row_zip3, area_id, _market in non_shop_rows or st_rows:
        area_str = str(area_id or "").strip()
        if not area_str:
            continue
        row_zip3_clean = str(row_zip3 or "").strip()
        norm_county = _normalize_county_name(county_val)
        if row_zip3_clean and norm_county:
            if row_zip3_clean == zip3 and (norm_county in st_counties or not st_counties):
                zip3_hits.add(area_str)
        elif row_zip3_clean == zip3 and row_zip3_clean:
            zip3_hits.add(area_str)
        elif not row_zip3_clean and norm_county and norm_county in st_counties:
            county_hits.add(area_str)
    return sorted(zip3_hits or county_hits)


def _match_zip_rating_areas(area_rows, zip3: str, counties_by_state: dict[str, set[str]]) -> dict[str, list[str]]:
    rows_by_state: dict[str, list[Any]] = {}
    for area_record in area_rows:
        st_upper = str(area_record[0] or "").strip().upper()
        if st_upper:
            rows_by_state.setdefault(st_upper, []).append(area_record)
    matched_by_state: dict[str, list[str]] = {}
    for st_upper, st_rows in rows_by_state.items():
        resolved = _match_state_zip_rating_areas(st_rows, zip3, counties_by_state.get(st_upper, set()))
        if resolved:
            matched_by_state[st_upper] = resolved
    return matched_by_state


def _paired_rating_area_clause(
    state_col,
    areas_by_state: dict[str, list[str]],
    param_prefix: str,
    *,
    all_states: list[str] | None = None,
):
    branches = [
        and_(
            state_col == st_code,
            any_string_filter(plan_prices_table.c.rating_area_id, area_ids, f"{param_prefix}_{st_code.lower()}"),
        )
        for st_code, area_ids in sorted(areas_by_state.items())
    ]
    unresolved_states = sorted(st for st in (all_states or []) if st not in areas_by_state)
    if unresolved_states:
        branches.append(any_string_filter(state_col, unresolved_states, f"{param_prefix}_fallback_states"))
    return or_(*branches)


async def _rating_areas_for_zip(session, zip_code: str, zip_states: list[str]) -> dict[str, list[str]]:
    """Resolve per-state local ACA rating_area_id values for a 5-digit ZIP."""
    digits = "".join(ch for ch in zip_code if ch.isdigit())
    if len(digits) < 3 or not zip_states:
        return {}
    if len(digits) == 3:
        zip3, counties_by_state = digits, {}
    else:
        padded_zip = digits[:5] if len(digits) >= 5 else digits.rjust(5, "0")
        zip3 = padded_zip[:3]
        counties_by_state = await _zip_counties_by_state(session, padded_zip)
    area_stmt = select(
        plan_rating_areas_table.c.state,
        plan_rating_areas_table.c.county,
        plan_rating_areas_table.c.zip3,
        plan_rating_areas_table.c.rating_area_id,
        plan_rating_areas_table.c.market,
    ).where(any_string_filter(plan_rating_areas_table.c.state, zip_states, "zip_area_states"))
    try:
        area_rows = _result_rows(await session.execute(area_stmt))
    except ProgrammingError as exc:
        if not isinstance(getattr(exc, "orig", None), UndefinedTableError):
            raise
        return {}
    return _match_zip_rating_areas(area_rows, zip3, counties_by_state)


async def _states_for_zip(session, zip_code: str) -> list[str]:
    digits = "".join(ch for ch in zip_code if ch.isdigit())
    if len(digits) < 3:
        return []
    if len(digits) == 3:
        padded_zip, zip3 = "", digits
    else:
        padded_zip = digits[:5] if len(digits) >= 5 else digits.rjust(5, "0")
        zip3 = padded_zip[:3]
    if padded_zip:
        geo_stmt = select(func.distinct(geo_zip_lookup_table.c.state)).where(
            geo_zip_lookup_table.c.zip_code == padded_zip
        )
        try:
            geo_result = await session.execute(geo_stmt)
        except ProgrammingError as exc:
            if not isinstance(getattr(exc, "orig", None), UndefinedTableError):
                raise
        else:
            geo_states = _distinct_state_codes(geo_result)
            if geo_states:
                return geo_states

    stmt = select(func.distinct(plan_rating_areas_table.c.state)).where(plan_rating_areas_table.c.zip3 == zip3)
    rating_area_result = await session.execute(stmt)
    states = _distinct_state_codes(rating_area_result)
    if states:
        return states

    if len(digits) < 5:
        return []

    fallback_stmt = select(zip_state_table.c.stusps).where(zip_state_table.c.zip == padded_zip)
    try:
        fallback_result = await session.execute(fallback_stmt)
    except ProgrammingError:
        return []
    return _distinct_state_codes(fallback_result)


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
async def find_a_plan(request):
    """Search indexed plans using normalized request criteria."""
    args = request.args
    # Explicit access keeps route/query introspection in sync with OpenAPI.
    args.get("page")
    args.get("limit")
    age_raw = args.get("age")
    rating_area = args.get("rating_area")
    zip_code = (args.get("zip_code") or "").strip()
    year_raw = args.get("year")
    order = (args.get("order") or "asc").lower()
    order_by = (args.get("order_by") or "plan_id").lower()
    issuer_id_raw = args.get("issuer_id")
    plan_id_filter = (args.get("plan_id") or "").strip()
    query_text = (args.get("q") or "").strip()
    state = (args.get("state") or "").strip().upper()
    args.get("network_state")
    args.get("network_state_mode")
    args.get("network_state_scope")
    network_states, network_state_mode, network_state_scope = parse_plan_network_state_params(args)

    boolean_filter_by_name = {
        "has_adult_dental": _parse_bool(args.get("has_adult_dental"), "has_adult_dental"),
        "has_child_dental": _parse_bool(args.get("has_child_dental"), "has_child_dental"),
        "has_adult_vision": _parse_bool(args.get("has_adult_vision"), "has_adult_vision"),
        "has_child_vision": _parse_bool(args.get("has_child_vision"), "has_child_vision"),
        "telehealth_supported": _parse_bool(args.get("telehealth_supported"), "telehealth_supported"),
        "is_hsa": _parse_bool(args.get("is_hsa"), "is_hsa"),
        "is_dental_only": _parse_bool(args.get("is_dental_only"), "is_dental_only"),
        "is_catastrophic": _parse_bool(args.get("is_catastrophic"), "is_catastrophic"),
        "is_on_exchange": _parse_bool(args.get("is_on_exchange"), "is_on_exchange"),
        "is_off_exchange": _parse_bool(args.get("is_off_exchange"), "is_off_exchange"),
    }

    deductible_min = _parse_float(args.get("deductible_min"), "deductible_min")
    deductible_max = _parse_float(args.get("deductible_max"), "deductible_max")
    moop_min = _parse_float(args.get("moop_min"), "moop_min")
    moop_max = _parse_float(args.get("moop_max"), "moop_max")
    premium_min = _parse_float(args.get("premium_min"), "premium_min")
    premium_max = _parse_float(args.get("premium_max"), "premium_max")
    plan_types = [plan_type.upper() for plan_type in _get_list_param(args, "plan_types")]
    metal_levels = _get_list_param(args, "metal_levels")
    csr_variations = _get_list_param(args, "csr_variations")

    pagination = parse_pagination(
        args,
        default_limit=100,
        max_limit=200,
        default_page=1,
        allow_offset=True,
        allow_start=True,
        allow_page_size=True,
    )
    limit = pagination.limit
    page = pagination.page
    offset = pagination.offset
    include_facets = parse_bool_alias(
        args,
        "include_facets",
        "include_aggregations",
        default=True,
    )

    year = None
    if year_raw:
        try:
            year = int(year_raw)
        except ValueError as exc:
            raise sanic.exceptions.BadRequest from exc

    age = None
    if age_raw:
        try:
            age = int(age_raw)
        except ValueError as exc:
            raise sanic.exceptions.BadRequest from exc

    issuer_id = None
    if issuer_id_raw:
        try:
            issuer_id = int(issuer_id_raw)
        except ValueError as exc:
            raise sanic.exceptions.BadRequest from exc

    requested_issuer_ids = []
    for issuer_id_value in _get_list_param(args, "issuer_ids"):
        try:
            requested_issuer_ids.append(int(issuer_id_value))
        except ValueError as exc:
            raise sanic.exceptions.BadRequest("issuer_ids must be integers") from exc

    if state and len(state) != 2:
        raise sanic.exceptions.BadRequest("state must be a 2-letter code")

    session = _get_session(request)

    filters_by_name: Dict[str, Any] = {}
    warnings: List[Dict[str, str]] = []
    facets_by_category = _empty_facets() if include_facets else {}

    plan_filters = []
    summary_filters = []

    if state:
        plan_filters.append(plan_table.c.state == state)
        _append_filter(filters_by_name, "state", state)

    if network_states:
        _append_filter(filters_by_name, "network_state", list(network_states))
        _append_filter(filters_by_name, "network_state_mode", network_state_mode)
        _append_filter(filters_by_name, "network_state_scope", network_state_scope)
        try:
            plan_filters.append(
                await resolve_plan_network_state_clause(
                    session,
                    states=network_states,
                    state_mode=network_state_mode,
                    state_scope=network_state_scope,
                    plan_table=plan_table,
                    plan_network_tier_table=plan_network_tier_table,
                )
            )
        except PlanNetworkStatsUnavailable as exc:
            raise sanic.exceptions.ServiceUnavailable(
                "Precomputed network statistics are unavailable for the current serving generation."
            ) from exc

    if year is not None:
        plan_filters.append(plan_table.c.year == year)
        _append_filter(filters_by_name, "year", year)

    issuer_filters = []
    if issuer_id is not None:
        issuer_filters.append(issuer_id)
    issuer_filters.extend(requested_issuer_ids)
    issuer_filters = sorted(set(issuer_filters))
    if issuer_filters:
        plan_filters.append(any_int_filter(plan_table.c.issuer_id, issuer_filters, "issuer_ids"))
        if len(issuer_filters) == 1:
            _append_filter(filters_by_name, "issuer_id", issuer_filters[0])
        else:
            _append_filter(filters_by_name, "issuer_ids", issuer_filters)

    if plan_id_filter:
        plan_filters.append(plan_table.c.plan_id.ilike(f"%{plan_id_filter}%"))
        _append_filter(filters_by_name, "plan_id", plan_id_filter)

    if query_text:
        plan_filters.append(plan_table.c.marketing_name.ilike(f"%{query_text}%"))
        _append_filter(filters_by_name, "q", query_text)

    zip_states: list[str] = []
    zip_rating_areas_by_state: dict[str, list[str]] = {}
    if zip_code:
        _append_filter(filters_by_name, "zip_code", zip_code)
        zip_states = await _states_for_zip(session, zip_code)
        if not zip_states:
            warnings.append({"code": "zip_not_found", "message": f"Could not resolve states for ZIP '{zip_code}'"})
            return response.json(
                {
                    "total": 0,
                    "page": page,
                    "limit": limit,
                    "offset": offset,
                    "results": [],
                    "issuers": [],
                    "facets": facets_by_category,
                    "applied_filters": filters_by_name,
                    "warnings": warnings,
                },
                default=str,
            )
        plan_filters.append(any_string_filter(plan_table.c.state, zip_states, "zip_states"))
        if not rating_area:
            zip_rating_areas_by_state = await _rating_areas_for_zip(session, zip_code, zip_states)

    if rating_area:
        _append_filter(filters_by_name, "rating_area", rating_area)
    if age is not None:
        _append_filter(filters_by_name, "age", age)
    _append_filter(filters_by_name, "limit", limit)
    _append_filter(filters_by_name, "page", page)
    _append_filter(filters_by_name, "offset", offset)
    _append_filter(filters_by_name, "include_facets", include_facets)
    _append_filter(filters_by_name, "order", order)
    _append_filter(filters_by_name, "order_by", order_by)

    explicit_price_filter = bool(age is not None or rating_area)
    if explicit_price_filter or zip_rating_areas_by_state:
        base_price_clauses = [
            plan_prices_table.c.plan_id == plan_table.c.plan_id,
            plan_prices_table.c.year == plan_table.c.year,
        ]
        price_conditions = list(base_price_clauses)
        if rating_area:
            price_conditions.append(plan_prices_table.c.rating_area_id == rating_area)
        elif zip_rating_areas_by_state:
            price_conditions.append(
                _paired_rating_area_clause(
                    plan_table.c.state, zip_rating_areas_by_state, "zip_ra", all_states=zip_states
                )
            )
        if age is not None:
            price_conditions.append(plan_prices_table.c.min_age <= age)
            price_conditions.append(plan_prices_table.c.max_age >= age)
        local_price_exists = select(plan_prices_table.c.plan_id).where(and_(*price_conditions)).exists()
        if explicit_price_filter:
            plan_filters.append(local_price_exists)
        else:
            any_price_exists = select(plan_prices_table.c.plan_id).where(and_(*base_price_clauses)).exists()
            plan_filters.append(or_(local_price_exists, ~any_price_exists))

    for key, filter_value in boolean_filter_by_name.items():
        if filter_value is None:
            continue
        column = SUMMARY_BOOLEAN_COLUMNS.get(key)
        if column is None:
            continue
        summary_filters.append(column.is_(True) if filter_value else column.is_(False))
        _append_filter(filters_by_name, key, filter_value)

    if deductible_min is not None:
        summary_filters.append(plan_search_summary_table.c.deductible_inn_individual >= deductible_min)
        _append_filter(filters_by_name, "deductible_min", deductible_min)
    if deductible_max is not None:
        summary_filters.append(plan_search_summary_table.c.deductible_inn_individual <= deductible_max)
        _append_filter(filters_by_name, "deductible_max", deductible_max)
    if moop_min is not None:
        summary_filters.append(plan_search_summary_table.c.moop_inn_individual >= moop_min)
        _append_filter(filters_by_name, "moop_min", moop_min)
    if moop_max is not None:
        summary_filters.append(plan_search_summary_table.c.moop_inn_individual <= moop_max)
        _append_filter(filters_by_name, "moop_max", moop_max)
    if premium_min is not None:
        summary_filters.append(plan_search_summary_table.c.premium_min >= premium_min)
        _append_filter(filters_by_name, "premium_min", premium_min)
    if premium_max is not None:
        summary_filters.append(plan_search_summary_table.c.premium_max <= premium_max)
        _append_filter(filters_by_name, "premium_max", premium_max)
    if plan_types:
        summary_filters.append(any_string_filter(plan_search_summary_table.c.plan_type, plan_types, "plan_types"))
        _append_filter(filters_by_name, "plan_types", plan_types)
    if metal_levels:
        lowered_levels = [metal_level.lower() for metal_level in metal_levels]
        summary_filters.append(
            any_string_filter(func.lower(plan_search_summary_table.c.metal_level), lowered_levels, "metal_levels")
        )
        _append_filter(filters_by_name, "metal_levels", metal_levels)
    if csr_variations:
        normalized_csr_values = [csr_variation.lower() for csr_variation in csr_variations]
        summary_filters.append(
            any_string_filter(
                func.lower(plan_search_summary_table.c.csr_variation), normalized_csr_values, "csr_variations"
            )
        )
        _append_filter(filters_by_name, "csr_variations", csr_variations)

    join_condition = and_(
        plan_table.c.plan_id == plan_search_summary_table.c.plan_id,
        plan_table.c.year == plan_search_summary_table.c.year,
    )
    base_join = plan_table.join(plan_search_summary_table, join_condition)

    combined_filters = plan_filters + summary_filters
    filtered_plan_stmt = select(plan_table.c.plan_id.label("plan_id"), plan_table.c.year.label("year")).select_from(
        base_join
    )
    if combined_filters:
        filtered_plan_stmt = filtered_plan_stmt.where(and_(*combined_filters))
    filtered_plans = filtered_plan_stmt.distinct().cte("filtered_plans")

    total_result = await session.execute(select(func.count()).select_from(filtered_plans))
    total = _result_scalar(total_result) or 0
    if include_facets and total > 0:
        facets_by_category = await _compute_facets(session, filtered_plans)
    elif not include_facets:
        facets_by_category = {}

    order_map = {
        "plan_id": plan_table.c.plan_id,
        "marketing_name": plan_table.c.marketing_name,
        "state": plan_table.c.state,
        "year": plan_table.c.year,
        "deductible": plan_search_summary_table.c.deductible_inn_individual,
        "moop": plan_search_summary_table.c.moop_inn_individual,
        "premium_min": plan_search_summary_table.c.premium_min,
        "premium_max": plan_search_summary_table.c.premium_max,
    }
    order_column = order_map.get(order_by, plan_table.c.plan_id)
    order_expression = order_column.desc() if order == "desc" else order_column.asc()
    secondary_order = [] if order_column is plan_table.c.plan_id else [plan_table.c.plan_id.asc()]

    select_columns = [
        plan_table,
        plan_search_summary_table.c.market_coverage,
        plan_search_summary_table.c.is_on_exchange,
        plan_search_summary_table.c.is_off_exchange,
        plan_search_summary_table.c.is_hsa,
        plan_search_summary_table.c.is_dental_only,
        plan_search_summary_table.c.is_catastrophic,
        plan_search_summary_table.c.deductible_inn_individual,
        plan_search_summary_table.c.moop_inn_individual,
        plan_search_summary_table.c.has_adult_dental,
        plan_search_summary_table.c.has_child_dental,
        plan_search_summary_table.c.has_adult_vision,
        plan_search_summary_table.c.has_child_vision,
        plan_search_summary_table.c.telehealth_supported,
        plan_search_summary_table.c.premium_min,
        plan_search_summary_table.c.premium_max,
        plan_search_summary_table.c.plan_type,
        plan_search_summary_table.c.metal_level,
        plan_search_summary_table.c.csr_variation,
        plan_search_summary_table.c.attributes,
        plan_search_summary_table.c.plan_benefits,
    ]

    from_clause = plan_table.join(
        filtered_plans,
        and_(plan_table.c.plan_id == filtered_plans.c.plan_id, plan_table.c.year == filtered_plans.c.year),
    ).join(
        plan_search_summary_table,
        and_(
            plan_search_summary_table.c.plan_id == filtered_plans.c.plan_id,
            plan_search_summary_table.c.year == filtered_plans.c.year,
        ),
    )

    data_stmt = select(*select_columns).select_from(from_clause)
    data_stmt = data_stmt.order_by(order_expression, *secondary_order).offset(offset).limit(limit)
    data_result = await session.execute(data_stmt)
    plans_rows = _result_rows(data_result)

    plan_results = []
    plan_keys = []
    result_lookup = {}
    for plan_row in plans_rows:
        row_dict = _row_to_dict(plan_row)
        plan_id = row_dict.get("plan_id")
        plan_year = row_dict.get("year")
        if not plan_id or plan_year is None:
            continue
        plan_key = (plan_id, plan_year)
        plan_dict = {
            key: field_value for key, field_value in row_dict.items() if key not in {"attributes", "plan_benefits"}
        }
        plan_dict.update(
            {
                "price_range": {"min": None, "max": None},
                "has_adult_dental": row_dict.get("has_adult_dental"),
                "has_child_dental": row_dict.get("has_child_dental"),
                "has_adult_vision": row_dict.get("has_adult_vision"),
                "has_child_vision": row_dict.get("has_child_vision"),
                "telehealth_supported": row_dict.get("telehealth_supported"),
                "is_hsa": row_dict.get("is_hsa"),
                "is_dental_only": row_dict.get("is_dental_only"),
                "is_catastrophic": row_dict.get("is_catastrophic"),
                "is_on_exchange": row_dict.get("is_on_exchange"),
                "is_off_exchange": row_dict.get("is_off_exchange"),
                "market_coverage": row_dict.get("market_coverage"),
                "deductible_inn_individual": row_dict.get("deductible_inn_individual"),
                "moop_inn_individual": row_dict.get("moop_inn_individual"),
                "premium_min": row_dict.get("premium_min"),
                "premium_max": row_dict.get("premium_max"),
                "plan_type": row_dict.get("plan_type"),
                "metal_level": row_dict.get("metal_level"),
                "csr_variation": row_dict.get("csr_variation"),
            }
        )
        plan_dict["attributes"] = _normalize_attribute_map(_summary_attributes_to_dict(row_dict.get("attributes")))
        plan_dict["plan_benefits"] = _summary_benefits_to_dict(row_dict.get("plan_benefits"))
        plan_results.append(plan_dict)
        result_lookup[plan_key] = plan_dict
        plan_keys.append(plan_key)

    if not plan_results:
        return response.json(
            {
                "total": int(total),
                "page": page,
                "limit": limit,
                "offset": offset,
                "results": [],
                "issuers": [],
                "facets": facets_by_category,
                "applied_filters": filters_by_name,
                "warnings": warnings,
            },
            default=str,
        )

    plan_ids = sorted({key[0] for key in plan_keys})
    plan_years = sorted({key[1] for key in plan_keys})

    price_bounds_by_plan = {}
    if plan_ids:
        price_stmt = select(plan_prices_table).where(
            any_string_filter(plan_prices_table.c.plan_id, plan_ids, "plan_ids")
        )
        if plan_years:
            price_stmt = price_stmt.where(any_int_filter(plan_prices_table.c.year, plan_years, "plan_years"))
        if rating_area:
            price_stmt = price_stmt.where(plan_prices_table.c.rating_area_id == rating_area)
        elif zip_rating_areas_by_state:
            price_stmt = price_stmt.where(
                _paired_rating_area_clause(
                    plan_prices_table.c.state, zip_rating_areas_by_state, "price_zip_ra", all_states=zip_states
                )
            )
        if age is not None:
            price_stmt = price_stmt.where(and_(plan_prices_table.c.min_age <= age, plan_prices_table.c.max_age >= age))
        if state:
            price_stmt = price_stmt.where(plan_prices_table.c.state == state)
        price_result = await session.execute(price_stmt)
        price_bounds_by_plan = _collect_price_bounds(price_result)

    for key, plan_dict in result_lookup.items():
        price_info = price_bounds_by_plan.get(key)
        if price_info:
            plan_dict["price_range"] = {
                "min": price_info["min"],
                "max": price_info["max"],
            }

    issuer_join = plan_table.join(
        filtered_plans,
        and_(plan_table.c.plan_id == filtered_plans.c.plan_id, plan_table.c.year == filtered_plans.c.year),
    ).join(
        issuer_table,
        issuer_table.c.issuer_id == plan_table.c.issuer_id,
        isouter=True,
    )
    issuer_stmt = select(
        plan_table.c.issuer_id.label("issuer_id"),
        func.max(issuer_table.c.issuer_name).label("issuer_name"),
        func.count().label("plan_count"),
    ).select_from(issuer_join)
    issuer_stmt = issuer_stmt.group_by(plan_table.c.issuer_id).order_by(func.count().desc(), plan_table.c.issuer_id)
    issuer_result = await session.execute(issuer_stmt)
    issuers = []
    for issuer_row in _result_rows(issuer_result):
        row_dict = _row_to_dict(issuer_row)
        issuers.append(
            {
                "issuer_id": row_dict.get("issuer_id"),
                "issuer_name": row_dict.get("issuer_name"),
                "plan_count": row_dict.get("plan_count"),
            }
        )

    return response.json(
        {
            "total": int(total),
            "page": page,
            "limit": limit,
            "offset": offset,
            "results": plan_results,
            "issuers": issuers,
            "facets": facets_by_category,
            "applied_filters": filters_by_name,
            "warnings": warnings,
        },
        default=str,
    )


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

    if year_raw:
        try:
            year = int(year_raw)
        except ValueError as exc:
            raise sanic.exceptions.BadRequest from exc
    else:
        year = None

    age_value = None
    if age_raw is not None:
        age_text = str(age_raw).strip()
        if age_text:
            try:
                age_value = int(age_text)
            except ValueError as exc:
                raise sanic.exceptions.BadRequest from exc
            if not 0 <= age_value <= 125:
                raise sanic.exceptions.BadRequest("age must be between 0 and 125")

    rating_area = str(rating_area_raw).strip() if rating_area_raw is not None else ""
    rating_area = rating_area or None

    stmt = select(plan_prices_table).where(plan_prices_table.c.plan_id == plan_id)
    if year is not None:
        stmt = stmt.where(plan_prices_table.c.year == year)
    if rating_area is not None:
        stmt = stmt.where(plan_prices_table.c.rating_area_id == rating_area)
    if age_value is not None:
        stmt = stmt.where(
            and_(
                plan_prices_table.c.min_age <= age_value,
                plan_prices_table.c.max_age >= age_value,
            )
        )
    price_result = await session.execute(stmt)
    plan_prices = [_row_to_dict(price_row) for price_row in _result_rows(price_result)]
    if year is not None:
        plan_prices = [price_entry for price_entry in plan_prices if price_entry.get("year") == year]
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
    plan_ids = []
    for raw_plan_id in raw_plan_ids:
        if raw_plan_id is None:
            continue
        plan_ids.append(str(raw_plan_id).strip())
    plan_ids = [pid for pid in plan_ids if pid]
    if not plan_ids:
        raise sanic.exceptions.BadRequest("plan_ids cannot be empty")
    year = request_body.get("year")
    if year is not None:
        try:
            year = int(year)
        except (TypeError, ValueError) as exc:
            raise sanic.exceptions.BadRequest("year must be numeric") from exc
    age = request_body.get("age")
    if age is not None:
        try:
            age = int(age)
        except (TypeError, ValueError) as exc:
            raise sanic.exceptions.BadRequest("age must be numeric") from exc
    rating_area = request_body.get("rating_area")
    if rating_area is not None:
        rating_area = str(rating_area).strip()
        if not rating_area:
            rating_area = None
    stmt = select(plan_prices_table).where(any_string_filter(plan_prices_table.c.plan_id, plan_ids, "plan_ids"))
    if year is not None:
        stmt = stmt.where(plan_prices_table.c.year == year)
    if rating_area:
        stmt = stmt.where(plan_prices_table.c.rating_area_id == rating_area)
    if age is not None:
        stmt = stmt.where(and_(plan_prices_table.c.min_age <= age, plan_prices_table.c.max_age >= age))
    price_result = await session.execute(stmt)
    price_rows = [_row_to_dict(price_row) for price_row in _result_rows(price_result)]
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
    session = _get_session(request)

    stmt = select(plan_table).where(plan_table.c.plan_id == plan_id)
    if year:
        stmt = stmt.where(plan_table.c.year == _path_plan_year(year))
    stmt = stmt.limit(1)

    plan_result = await session.execute(stmt)
    plan_row = plan_result.first()
    if not plan_row:
        raise sanic.exceptions.NotFound

    plan_data = _row_to_dict(plan_row)
    plan_data.setdefault("network_checksum", {})

    network_stmt = select(
        plan_network_tier_table.c.checksum_network,
        plan_network_tier_table.c.network_tier,
    ).where(
        and_(
            plan_network_tier_table.c.plan_id == plan_data.get("plan_id"),
            plan_network_tier_table.c.year == plan_data.get("year"),
        )
    )
    network_result = await session.execute(network_stmt)
    for checksum, tier in _result_rows(network_result):
        plan_data.setdefault("network_checksum", {})[str(checksum)] = tier

    issuer_stmt = select(issuer_table.c.issuer_name).where(issuer_table.c.issuer_id == plan_data.get("issuer_id"))
    issuer_result = await session.execute(issuer_stmt)
    plan_data["issuer_name"] = _result_scalar(issuer_result)

    formulary_stmt = select(plan_formulary_table).where(
        and_(
            plan_formulary_table.c.plan_id == plan_id,
            plan_formulary_table.c.year == plan_data.get("year"),
        )
    )
    formulary_result = await session.execute(formulary_stmt)
    plan_data["formulary"] = [_row_to_dict(formulary_row) for formulary_row in _result_rows(formulary_result)]

    drug_count_stmt = select(func.coalesce(plan_drug_stats_table.c.total_drugs, 0)).where(
        plan_drug_stats_table.c.plan_id == plan_id
    )
    drug_count_result = await session.execute(drug_count_stmt)
    plan_data["formulary_drug_count"] = int(_result_scalar(drug_count_result) or 0)
    plan_data["formulary_has_drug_data"] = bool(plan_data["formulary_drug_count"])
    plan_data["formulary_uri"] = f"{plan_id}/{plan_data.get('year')}"

    if not year:
        return response.json(plan_data, default=str)

    variant_stmt = (
        select(plan_attributes_table.c.full_plan_id)
        .where(
            and_(
                plan_attributes_table.c.plan_id == plan_id,
                plan_attributes_table.c.year == int(year),
            )
        )
        .order_by(plan_attributes_table.c.full_plan_id.asc())
    )

    variant_result = await session.execute(variant_stmt)

    variants = _unique_plan_variants(
        [
            variant_row[0] if isinstance(variant_row, (list, tuple)) else variant_row
            for variant_row in _result_rows(variant_result)
        ]
    )

    plan_data["attributes"] = {}
    plan_data["plan_benefits"] = {}

    def _normalize_single(value):
        cleaned = _unique_plan_variants([value])
        return cleaned[0] if cleaned else None

    plan_attr_stmt = union_all(
        select(plan_attributes_table).where(
            and_(
                plan_attributes_table.c.year == int(year),
                plan_attributes_table.c.plan_id == plan_id,
            )
        ),
        select(plan_attributes_table).where(
            and_(
                plan_attributes_table.c.year == int(year),
                plan_attributes_table.c.full_plan_id.like(f"{plan_id}%"),
                plan_attributes_table.c.plan_id.is_distinct_from(plan_id),
            )
        ),
    )
    plan_attr_result = await session.execute(plan_attr_stmt)
    for attribute_row in _result_rows(plan_attr_result):
        row_dict = _row_to_dict(attribute_row)
        full_id = _normalize_single(row_dict.get("full_plan_id"))
        if full_id and full_id not in variants:
            variants.append(full_id)
        name = row_dict.get("attr_name")
        if name:
            attribute_dict = {"attr_value": row_dict.get("attr_value")}
            if name in attributes_labels:
                attribute_dict["human_attr_name"] = attributes_labels[name]
            plan_data["attributes"][name] = attribute_dict

    plan_benefit_stmt = union_all(
        select(plan_benefits_table).where(
            and_(
                plan_benefits_table.c.year == int(year),
                plan_benefits_table.c.plan_id == plan_id,
            )
        ),
        select(plan_benefits_table).where(
            and_(
                plan_benefits_table.c.year == int(year),
                _pattern_prefix_predicate(plan_benefits_table.c.full_plan_id, plan_id),
                plan_benefits_table.c.plan_id.is_distinct_from(plan_id),
            )
        ),
    )
    plan_benefit_result = await session.execute(plan_benefit_stmt)
    prefetched_benefits_by_variant: dict[str, list[tuple[Any, dict[str, Any]]]] = {}

    for benefit_row in _result_rows(plan_benefit_result):
        row_dict = _row_to_dict(benefit_row)
        raw_full_id = row_dict.get("full_plan_id")
        full_id = _normalize_single(raw_full_id)
        if full_id and full_id not in variants:
            variants.append(full_id)
        name = row_dict.get("benefit_name")
        if name or isinstance(raw_full_id, str):
            benefit_entry = _format_benefit_entry(row_dict)
            if isinstance(raw_full_id, str):
                prefetched_benefits_by_variant.setdefault(raw_full_id, []).append((name, benefit_entry))
            if name:
                plan_data["plan_benefits"][name] = benefit_entry

    if not variants:
        fallback_stmt = (
            select(plan_attributes_table.c.full_plan_id)
            .where(
                and_(
                    plan_attributes_table.c.full_plan_id.like(f"{plan_id}%"),
                    plan_attributes_table.c.year == int(year),
                )
            )
            .order_by(plan_attributes_table.c.full_plan_id.asc())
        )
        fallback_result = await session.execute(fallback_stmt)
        variants = _unique_plan_variants(
            [
                fallback_row[0] if isinstance(fallback_row, (list, tuple)) else fallback_row
                for fallback_row in _result_rows(fallback_result)
            ]
        )

    variants = _unique_plan_variants(variants)
    plan_data["variants"] = variants

    active_variant = _normalize_single(variant) if variant else (variants[0] if variants else None)
    if variant and (active_variant not in variants):
        raise sanic.exceptions.NotFound

    plan_data["active_variant"] = active_variant
    plan_data["variant_attributes"] = {}
    plan_data["variant_benefits"] = {}

    if active_variant:
        attr_stmt = select(plan_attributes_table).where(
            and_(
                plan_attributes_table.c.full_plan_id == active_variant,
                plan_attributes_table.c.year == int(year),
            )
        )
        attr_result = await session.execute(attr_stmt)
        for attribute_row in _result_rows(attr_result):
            row_dict = _row_to_dict(attribute_row)
            name = row_dict.get("attr_name")
            attribute_dict = {"attr_value": row_dict.get("attr_value")}
            if name in attributes_labels:
                attribute_dict["human_attr_name"] = attributes_labels[name]
            plan_data["variant_attributes"][name] = attribute_dict
            if name not in plan_data["attributes"]:
                plan_data["attributes"][name] = attribute_dict

        is_variant_prefetched = active_variant in prefetched_benefits_by_variant or (
            isinstance(session, AsyncSession)
            and _prefix_range_bounds(plan_id) is not None
            and active_variant.startswith(plan_id)
        )
        if is_variant_prefetched:
            for name, benefit_entry in prefetched_benefits_by_variant.get(active_variant, ()):
                entry_copy = benefit_entry.copy()
                plan_data["variant_benefits"][name] = entry_copy
                if name not in plan_data["plan_benefits"]:
                    plan_data["plan_benefits"][name] = entry_copy
        else:
            benefit_stmt = select(plan_benefits_table).where(
                and_(
                    plan_benefits_table.c.full_plan_id == active_variant,
                    plan_benefits_table.c.year == int(year),
                )
            )
            benefit_result = await session.execute(benefit_stmt)
            for benefit_row in _result_rows(benefit_result):
                row_dict = _row_to_dict(benefit_row)
                name = row_dict.get("benefit_name")
                benefit_entry = _format_benefit_entry(row_dict)
                plan_data["variant_benefits"][name] = benefit_entry
                if name not in plan_data["plan_benefits"]:
                    plan_data["plan_benefits"][name] = benefit_entry
    if active_variant and not plan_data["variant_attributes"] and plan_data["attributes"]:
        plan_data["variant_attributes"] = {
            attribute_name: dict(attribute_values)
            for attribute_name, attribute_values in plan_data["attributes"].items()
        }
    if active_variant and not plan_data["variant_benefits"] and plan_data["plan_benefits"]:
        plan_data["variant_benefits"] = {
            benefit_name: dict(benefit_values) for benefit_name, benefit_values in plan_data["plan_benefits"].items()
        }

    plan_data["attributes"] = _normalize_attribute_map(plan_data.get("attributes"))
    plan_data["variant_attributes"] = _normalize_attribute_map(plan_data.get("variant_attributes"))

    return response.json(plan_data, default=str)
