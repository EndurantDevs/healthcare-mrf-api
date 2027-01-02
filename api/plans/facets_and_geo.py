# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Facet aggregations, summary normalization, and ZIP/rating-area resolution for plans."""

from __future__ import annotations

import json
import re
import unicodedata
from typing import Any

from sqlalchemy import and_, case, func, or_, select
from sqlalchemy.exc import ProgrammingError

from api.plan_local_pricing import sort_entries_standard_variant_last
from api.plans.compat import plan_facade
from api.provider_detail_sql import any_string_filter

_COUNTY_SUFFIX_RE = re.compile(
    r"\s+(?:county|parish|borough|census\s+area|municipality|city\s+and\s+borough)$",
    re.IGNORECASE,
)
_COUNTY_ALIASES = {
    "la": "losangeles",
    "lacounty": "losangeles",
    "vermillion": "vermilion",
}


def default_boolean_facets() -> dict[str, dict[str, int]]:
    """Return zero-initialized facet buckets for every boolean plan summary column."""
    facade = plan_facade()
    return {name: {"true": 0, "false": 0, "null": 0} for name in facade.SUMMARY_BOOLEAN_COLUMNS}


def empty_facets() -> dict[str, Any]:
    """Return an empty facet payload for plan search responses."""
    return {
        "plan_types": [],
        "metal_levels": [],
        "csr_variations": [],
        "boolean_filters": default_boolean_facets(),
    }


def _summary_join_for_plans(filtered_plans: Any) -> Any:
    summary_table = plan_facade().plan_search_summary_table
    return filtered_plans.join(
        summary_table,
        and_(
            summary_table.c.plan_id == filtered_plans.c.plan_id,
            summary_table.c.year == filtered_plans.c.year,
        ),
    )


async def _grouped_facet_counts(session: Any, filtered_plans: Any, column: Any) -> list[dict[str, Any]]:
    facade = plan_facade()
    stmt = (
        select(column.label("value"), func.count().label("count"))
        .select_from(_summary_join_for_plans(filtered_plans))
        .group_by(column)
        .order_by(func.count().desc(), column)
    )
    query_cursor = await session.execute(stmt)
    entries: list[dict[str, Any]] = []
    for facet_row in facade._result_rows(query_cursor):
        row_dict = facade._row_to_dict(facet_row)
        facet_val = row_dict.get("value")
        if facet_val in (None, ""):
            continue
        entries.append({"value": facet_val, "count": int(row_dict.get("count") or 0)})
    return entries


async def compute_facets(session: Any, filtered_plans: Any) -> dict[str, Any]:
    """Compute categorical and boolean filter facets over filtered plans."""
    facade = plan_facade()
    summary_table = facade.plan_search_summary_table
    plan_type_facets = await _grouped_facet_counts(session, filtered_plans, summary_table.c.plan_type)
    metal_level_facets = await _grouped_facet_counts(session, filtered_plans, summary_table.c.metal_level)
    csr_facets = await _grouped_facet_counts(session, filtered_plans, summary_table.c.csr_variation)

    boolean_expressions: list[Any] = []
    for name, column in facade.SUMMARY_BOOLEAN_COLUMNS.items():
        boolean_expressions.extend(
            [
                func.sum(case((column.is_(True), 1), else_=0)).label(f"{name}_true"),
                func.sum(case((column.is_(False), 1), else_=0)).label(f"{name}_false"),
                func.sum(case((column.is_(None), 1), else_=0)).label(f"{name}_null"),
            ]
        )
    boolean_stmt = select(*boolean_expressions).select_from(_summary_join_for_plans(filtered_plans))
    boolean_rows = facade._result_rows(await session.execute(boolean_stmt))
    boolean_row = facade._row_to_dict(boolean_rows[0]) if boolean_rows else {}
    boolean_facets = default_boolean_facets()
    for name in facade.SUMMARY_BOOLEAN_COLUMNS:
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


def normalize_attribute_map(attribute_map: Any) -> dict[str, dict[str, Any]]:
    """Normalize raw plan attribute mappings and attach human-readable labels."""
    facade = plan_facade()
    attributes_by_name: dict[str, dict[str, Any]] = {}
    if not attribute_map:
        return attributes_by_name
    for name, attr_val in attribute_map.items():
        attribute_dict: dict[str, Any] = {}
        if isinstance(attr_val, dict):
            attribute_dict.update(attr_val)
        else:
            attribute_dict["attr_value"] = attr_val
        if "attr_value" not in attribute_dict:
            attribute_dict["attr_value"] = None
        if name in facade.attributes_labels and "human_attr_name" not in attribute_dict:
            attribute_dict["human_attr_name"] = facade.attributes_labels[name]
        attributes_by_name[name] = attribute_dict
    return attributes_by_name


def get_list_param(args: Any, name: str) -> list[str]:
    """Extract comma-separated or repeated query parameter values as trimmed strings."""
    parsed_values: list[str] = []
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
        tokens = raw_value if isinstance(raw_value, (list, tuple)) else str(raw_value).split(",")
        for token in tokens:
            cleaned = token.strip()
            if cleaned:
                parsed_values.append(cleaned)
    return parsed_values


def summary_attributes_to_dict(raw_attributes: Any) -> dict[str, dict[str, Any]]:
    """Decode summary JSON attributes into a name-keyed mapping."""
    if raw_attributes is None:
        return {}
    decoded = raw_attributes
    if isinstance(raw_attributes, str):
        try:
            decoded = json.loads(raw_attributes)
        except TypeError, ValueError:
            return {}
    if not isinstance(decoded, list):
        return {}
    attributes_by_name: dict[str, dict[str, Any]] = {}
    for attribute_entry in sort_entries_standard_variant_last(decoded):
        if not isinstance(attribute_entry, dict):
            continue
        name = attribute_entry.get("attr_name")
        if not name:
            continue
        attributes_by_name[name] = {"attr_value": attribute_entry.get("attr_value")}
    return attributes_by_name


def summary_benefits_to_dict(raw_benefits: Any) -> dict[str, dict[str, Any]]:
    """Decode summary JSON benefits into a name-keyed mapping with human labels."""
    facade = plan_facade()
    if raw_benefits is None:
        return {}
    decoded = raw_benefits
    if isinstance(raw_benefits, str):
        try:
            decoded = json.loads(raw_benefits)
        except TypeError, ValueError:
            return {}
    if not isinstance(decoded, list):
        return {}
    benefits_by_name: dict[str, dict[str, Any]] = {}
    for benefit_entry in sort_entries_standard_variant_last(decoded):
        if not isinstance(benefit_entry, dict):
            continue
        name = benefit_entry.get("benefit_name")
        if not name:
            continue
        benefits_by_name[name] = dict(benefit_entry)
        if name in facade.benefits_labels:
            benefits_by_name[name]["human_attr_name"] = facade.benefits_labels[name]
    return benefits_by_name


def distinct_state_codes(query_result: Any) -> list[str]:
    """Return sorted nonempty state codes from a one-column query."""
    facade = plan_facade()
    return sorted(state_record[0] for state_record in facade._result_rows(query_result) if state_record[0])


def normalize_county_name(raw_name: str | None) -> str:
    """Fold accents, strip county suffixes, and normalize aliases for county joins."""
    folded = unicodedata.normalize("NFKD", raw_name or "").encode("ascii", "ignore").decode("ascii")
    cleaned = re.sub(r"\s+", " ", folded.strip()).lower()
    cleaned = _COUNTY_SUFFIX_RE.sub("", cleaned).strip()
    cleaned = re.sub(r"\bst\.?\s+", "saint ", cleaned)
    cleaned = re.sub(r"\bste\.?\s+", "sainte ", cleaned)
    key = re.sub(r"[^a-z0-9]+", "", cleaned)
    return _COUNTY_ALIASES.get(key, key)


async def zip_counties_by_state(session: Any, padded_zip: str) -> dict[str, set[str]]:
    """Load normalized county keys for a 5-digit ZIP grouped by uppercase state."""
    facade = plan_facade()
    counties_by_state: dict[str, set[str]] = {}
    geo_table = facade.geo_zip_lookup_table
    geo_stmt = select(geo_table.c.state, geo_table.c.county_name).where(geo_table.c.zip_code == padded_zip)
    try:
        geo_rows = facade._result_rows(await session.execute(geo_stmt))
    except ProgrammingError as exc:
        if not isinstance(getattr(exc, "orig", None), facade.UndefinedTableError):
            raise
        return counties_by_state
    for geo_record in geo_rows:
        st_code = str(geo_record[0] or "").strip().upper()
        county_key = normalize_county_name(geo_record[1])
        if st_code and county_key:
            counties_by_state.setdefault(st_code, set()).add(county_key)
    return counties_by_state


def match_state_zip_rating_areas(st_rows: list[Any], zip3: str, st_counties: set[str]) -> list[str]:
    """Match non-SHOP ACA rating areas in one state by ZIP3 or normalized county."""
    non_shop_rows = [rec for rec in st_rows if str(rec[4] or "").strip().upper() != "SHOP"]
    zip3_hits: set[str] = set()
    county_hits: set[str] = set()
    for _st, county_val, row_zip3, area_id, _market in non_shop_rows or st_rows:
        area_str = str(area_id or "").strip()
        if not area_str:
            continue
        row_zip3_clean = str(row_zip3 or "").strip()
        norm_county = normalize_county_name(county_val)
        if row_zip3_clean and norm_county:
            if row_zip3_clean == zip3 and (norm_county in st_counties or not st_counties):
                zip3_hits.add(area_str)
        elif row_zip3_clean == zip3 and row_zip3_clean:
            zip3_hits.add(area_str)
        elif not row_zip3_clean and norm_county and norm_county in st_counties:
            county_hits.add(area_str)
    return sorted(zip3_hits or county_hits)


def match_zip_rating_areas(
    area_rows: list[Any],
    zip3: str,
    counties_by_state: dict[str, set[str]],
) -> dict[str, list[str]]:
    """Group rating-area rows by state and resolve matched area IDs for each state."""
    rows_by_state: dict[str, list[Any]] = {}
    for area_record in area_rows:
        st_upper = str(area_record[0] or "").strip().upper()
        if st_upper:
            rows_by_state.setdefault(st_upper, []).append(area_record)
    matched_by_state: dict[str, list[str]] = {}
    for st_upper, st_rows in rows_by_state.items():
        resolved = match_state_zip_rating_areas(st_rows, zip3, counties_by_state.get(st_upper, set()))
        if resolved:
            matched_by_state[st_upper] = resolved
    return matched_by_state


def paired_rating_area_clause(
    state_col: Any,
    areas_by_state: dict[str, list[str]],
    param_prefix: str,
    *,
    all_states: list[str] | None = None,
) -> Any:
    """Build an OR clause pairing each state with its matched rating_area_id list."""
    prices_table = plan_facade().plan_prices_table
    branches = [
        and_(
            state_col == st_code,
            any_string_filter(prices_table.c.rating_area_id, area_ids, f"{param_prefix}_{st_code.lower()}"),
        )
        for st_code, area_ids in sorted(areas_by_state.items())
    ]
    unresolved_states = sorted(st for st in (all_states or []) if st not in areas_by_state)
    if unresolved_states:
        branches.append(any_string_filter(state_col, unresolved_states, f"{param_prefix}_fallback_states"))
    return or_(*branches)


async def rating_areas_for_zip(session: Any, zip_code: str, zip_states: list[str]) -> dict[str, list[str]]:
    """Resolve per-state local ACA rating_area_id values for a 5-digit ZIP."""
    facade = plan_facade()
    digits = "".join(ch for ch in zip_code if ch.isdigit())
    if len(digits) < 3 or not zip_states:
        return {}
    if len(digits) == 3:
        zip3, counties_by_state = digits, {}
    else:
        padded_zip = digits[:5] if len(digits) >= 5 else digits.rjust(5, "0")
        zip3 = padded_zip[:3]
        counties_by_state = await zip_counties_by_state(session, padded_zip)
    areas_table = facade.plan_rating_areas_table
    area_stmt = select(
        areas_table.c.state,
        areas_table.c.county,
        areas_table.c.zip3,
        areas_table.c.rating_area_id,
        areas_table.c.market,
    ).where(any_string_filter(areas_table.c.state, zip_states, "zip_area_states"))
    try:
        area_rows = facade._result_rows(await session.execute(area_stmt))
    except ProgrammingError as exc:
        if not isinstance(getattr(exc, "orig", None), facade.UndefinedTableError):
            raise
        return {}
    return match_zip_rating_areas(area_rows, zip3, counties_by_state)


async def states_for_zip(session: Any, zip_code: str) -> list[str]:
    """Resolve state codes for a 3- or 5-digit ZIP with geo/rating-area/tiger fallbacks."""
    facade = plan_facade()
    digits = "".join(ch for ch in zip_code if ch.isdigit())
    if len(digits) < 3:
        return []
    if len(digits) == 3:
        padded_zip, zip3 = "", digits
    else:
        padded_zip = digits[:5] if len(digits) >= 5 else digits.rjust(5, "0")
        zip3 = padded_zip[:3]
    if padded_zip:
        geo_table = facade.geo_zip_lookup_table
        geo_stmt = select(func.distinct(geo_table.c.state)).where(geo_table.c.zip_code == padded_zip)
        try:
            geo_result = await session.execute(geo_stmt)
        except ProgrammingError as exc:
            if not isinstance(getattr(exc, "orig", None), facade.UndefinedTableError):
                raise
        else:
            geo_states = distinct_state_codes(geo_result)
            if geo_states:
                return geo_states

    areas_table = facade.plan_rating_areas_table
    stmt = select(func.distinct(areas_table.c.state)).where(areas_table.c.zip3 == zip3)
    states = distinct_state_codes(await session.execute(stmt))
    if states or len(digits) < 5:
        return states

    zip_state_tbl = facade.zip_state_table
    fallback_stmt = select(zip_state_tbl.c.stusps).where(zip_state_tbl.c.zip == padded_zip)
    try:
        fallback_result = await session.execute(fallback_stmt)
    except ProgrammingError:
        return []
    return distinct_state_codes(fallback_result)
