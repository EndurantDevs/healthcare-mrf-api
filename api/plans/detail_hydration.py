# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Single-plan detail hydration across networks, formulary, attributes, and variants."""

from __future__ import annotations

from typing import Any

import sanic.exceptions
from sanic import response
from sqlalchemy import and_, func, select, union_all
from sqlalchemy.ext.asyncio import AsyncSession

from api.plans.compat import plan_facade


def _normalize_single_variant(raw_value: Any) -> str | None:
    cleaned = plan_facade()._unique_plan_variants([raw_value])
    return cleaned[0] if cleaned else None


async def _load_base_plan_record(session: Any, plan_id: str, year: str | None) -> dict[str, Any]:
    facade = plan_facade()
    plan_tbl = facade.plan_table
    stmt = select(plan_tbl).where(plan_tbl.c.plan_id == plan_id)
    if year:
        stmt = stmt.where(plan_tbl.c.year == facade._path_plan_year(year))
    plan_row = (await session.execute(stmt.limit(1))).first()
    if not plan_row:
        raise sanic.exceptions.NotFound

    plan_by_field = facade._row_to_dict(plan_row)
    plan_by_field.setdefault("network_checksum", {})

    network_tbl = facade.plan_network_tier_table
    network_stmt = select(network_tbl.c.checksum_network, network_tbl.c.network_tier).where(
        and_(network_tbl.c.plan_id == plan_by_field.get("plan_id"), network_tbl.c.year == plan_by_field.get("year"))
    )
    for checksum, tier in facade._result_rows(await session.execute(network_stmt)):
        plan_by_field.setdefault("network_checksum", {})[str(checksum)] = tier

    issuer_tbl = facade.issuer_table
    issuer_stmt = select(issuer_tbl.c.issuer_name).where(issuer_tbl.c.issuer_id == plan_by_field.get("issuer_id"))
    plan_by_field["issuer_name"] = facade._result_scalar(await session.execute(issuer_stmt))

    formulary_tbl = facade.plan_formulary_table
    formulary_stmt = select(formulary_tbl).where(
        and_(formulary_tbl.c.plan_id == plan_id, formulary_tbl.c.year == plan_by_field.get("year"))
    )
    plan_by_field["formulary"] = [
        facade._row_to_dict(formulary_row)
        for formulary_row in facade._result_rows(await session.execute(formulary_stmt))
    ]

    drug_stats_tbl = facade.plan_drug_stats_table
    drug_count_stmt = select(func.coalesce(drug_stats_tbl.c.total_drugs, 0)).where(drug_stats_tbl.c.plan_id == plan_id)
    plan_by_field["formulary_drug_count"] = int(facade._result_scalar(await session.execute(drug_count_stmt)) or 0)
    plan_by_field["formulary_has_drug_data"] = bool(plan_by_field["formulary_drug_count"])
    plan_by_field["formulary_uri"] = f"{plan_id}/{plan_by_field.get('year')}"
    return plan_by_field


async def _load_plan_level_attributes(
    session: Any,
    plan_id: str,
    plan_year: int,
    variants: list[str],
    plan_by_field: dict[str, Any],
) -> None:
    facade = plan_facade()
    attr_tbl = facade.plan_attributes_table
    plan_attr_stmt = union_all(
        select(attr_tbl).where(and_(attr_tbl.c.year == plan_year, attr_tbl.c.plan_id == plan_id)),
        select(attr_tbl).where(
            and_(
                attr_tbl.c.year == plan_year,
                attr_tbl.c.full_plan_id.like(f"{plan_id}%"),
                attr_tbl.c.plan_id.is_distinct_from(plan_id),
            )
        ),
    )
    for attribute_row in facade._result_rows(await session.execute(plan_attr_stmt)):
        row_dict = facade._row_to_dict(attribute_row)
        full_id = _normalize_single_variant(row_dict.get("full_plan_id"))
        if full_id and full_id not in variants:
            variants.append(full_id)
        name = row_dict.get("attr_name")
        if name:
            attribute_dict: dict[str, Any] = {"attr_value": row_dict.get("attr_value")}
            if name in facade.attributes_labels:
                attribute_dict["human_attr_name"] = facade.attributes_labels[name]
            plan_by_field["attributes"][name] = attribute_dict


async def _load_plan_level_benefits(
    session: Any,
    plan_id: str,
    plan_year: int,
    variants: list[str],
    plan_by_field: dict[str, Any],
) -> dict[str, list[tuple[Any, dict[str, Any]]]]:
    facade = plan_facade()
    benefit_tbl = facade.plan_benefits_table
    plan_benefit_stmt = union_all(
        select(benefit_tbl).where(and_(benefit_tbl.c.year == plan_year, benefit_tbl.c.plan_id == plan_id)),
        select(benefit_tbl).where(
            and_(
                benefit_tbl.c.year == plan_year,
                facade._pattern_prefix_predicate(benefit_tbl.c.full_plan_id, plan_id),
                benefit_tbl.c.plan_id.is_distinct_from(plan_id),
            )
        ),
    )
    prefetched_benefits_by_variant: dict[str, list[tuple[Any, dict[str, Any]]]] = {}
    for benefit_row in facade._result_rows(await session.execute(plan_benefit_stmt)):
        row_dict = facade._row_to_dict(benefit_row)
        raw_full_id = row_dict.get("full_plan_id")
        full_id = _normalize_single_variant(raw_full_id)
        if full_id and full_id not in variants:
            variants.append(full_id)
        name = row_dict.get("benefit_name")
        if name or isinstance(raw_full_id, str):
            benefit_entry = facade._format_benefit_entry(row_dict)
            if isinstance(raw_full_id, str):
                prefetched_benefits_by_variant.setdefault(raw_full_id, []).append((name, benefit_entry))
            if name:
                plan_by_field["plan_benefits"][name] = benefit_entry
    return prefetched_benefits_by_variant


async def _load_variant_ids(session: Any, plan_id: str, plan_year: int, *, use_prefix_fallback: bool) -> list[str]:
    facade = plan_facade()
    attr_tbl = facade.plan_attributes_table
    predicate = attr_tbl.c.full_plan_id.like(f"{plan_id}%") if use_prefix_fallback else attr_tbl.c.plan_id == plan_id
    stmt = (
        select(attr_tbl.c.full_plan_id)
        .where(and_(predicate, attr_tbl.c.year == plan_year))
        .order_by(attr_tbl.c.full_plan_id.asc())
    )
    variant_rows = facade._result_rows(await session.execute(stmt))
    return facade._unique_plan_variants(
        [variant_row[0] if isinstance(variant_row, (list, tuple)) else variant_row for variant_row in variant_rows]
    )


async def _hydrate_active_variant(
    session: Any,
    plan_id: str,
    plan_year: int,
    active_variant: str,
    prefetched_benefits: dict[str, list[tuple[Any, dict[str, Any]]]],
    plan_by_field: dict[str, Any],
) -> None:
    facade = plan_facade()
    attr_tbl = facade.plan_attributes_table
    attr_stmt = select(attr_tbl).where(and_(attr_tbl.c.full_plan_id == active_variant, attr_tbl.c.year == plan_year))
    for attribute_row in facade._result_rows(await session.execute(attr_stmt)):
        row_dict = facade._row_to_dict(attribute_row)
        name = row_dict.get("attr_name")
        attribute_dict: dict[str, Any] = {"attr_value": row_dict.get("attr_value")}
        if name in facade.attributes_labels:
            attribute_dict["human_attr_name"] = facade.attributes_labels[name]
        plan_by_field["variant_attributes"][name] = attribute_dict
        if name not in plan_by_field["attributes"]:
            plan_by_field["attributes"][name] = attribute_dict

    is_variant_prefetched = active_variant in prefetched_benefits or (
        isinstance(session, AsyncSession)
        and facade._prefix_range_bounds(plan_id) is not None
        and active_variant.startswith(plan_id)
    )
    if is_variant_prefetched:
        for name, benefit_entry in prefetched_benefits.get(active_variant, ()):
            entry_copy = benefit_entry.copy()
            plan_by_field["variant_benefits"][name] = entry_copy
            if name not in plan_by_field["plan_benefits"]:
                plan_by_field["plan_benefits"][name] = entry_copy
        return

    benefit_tbl = facade.plan_benefits_table
    benefit_stmt = select(benefit_tbl).where(
        and_(benefit_tbl.c.full_plan_id == active_variant, benefit_tbl.c.year == plan_year)
    )
    for benefit_row in facade._result_rows(await session.execute(benefit_stmt)):
        row_dict = facade._row_to_dict(benefit_row)
        name = row_dict.get("benefit_name")
        benefit_entry = facade._format_benefit_entry(row_dict)
        plan_by_field["variant_benefits"][name] = benefit_entry
        if name not in plan_by_field["plan_benefits"]:
            plan_by_field["plan_benefits"][name] = benefit_entry


def _finalize_plan_detail(plan_by_field: dict[str, Any], active_variant: str | None) -> dict[str, Any]:
    facade = plan_facade()
    if active_variant and not plan_by_field["variant_attributes"] and plan_by_field["attributes"]:
        plan_by_field["variant_attributes"] = {
            attribute_name: dict(attribute_values)
            for attribute_name, attribute_values in plan_by_field["attributes"].items()
        }
    if active_variant and not plan_by_field["variant_benefits"] and plan_by_field["plan_benefits"]:
        plan_by_field["variant_benefits"] = {
            benefit_name: dict(benefit_values)
            for benefit_name, benefit_values in plan_by_field["plan_benefits"].items()
        }

    plan_by_field["attributes"] = facade._normalize_attribute_map(plan_by_field.get("attributes"))
    plan_by_field["variant_attributes"] = facade._normalize_attribute_map(plan_by_field.get("variant_attributes"))
    if not plan_by_field.get("issuer_name"):
        fallback_issuer_name = facade._fallback_issuer_name_from_attributes(
            plan_by_field.get("variant_attributes")
        ) or facade._fallback_issuer_name_from_attributes(plan_by_field.get("attributes"))
        if fallback_issuer_name:
            plan_by_field["issuer_name"] = fallback_issuer_name
    return plan_by_field


async def run_get_plan(
    request: Any,
    plan_id: str,
    year: str | None = None,
    variant: str | None = None,
) -> Any:
    """Return one plan version with its networks, formulary, attributes, benefits, and variant details."""
    facade = plan_facade()
    session = facade._get_session(request)
    plan_by_field = await _load_base_plan_record(session, plan_id, year)
    if not year:
        return response.json(plan_by_field, default=str)

    plan_year = int(year)
    variants = await _load_variant_ids(session, plan_id, plan_year, use_prefix_fallback=False)
    plan_by_field["attributes"] = {}
    plan_by_field["plan_benefits"] = {}
    await _load_plan_level_attributes(session, plan_id, plan_year, variants, plan_by_field)
    prefetched_benefits = await _load_plan_level_benefits(session, plan_id, plan_year, variants, plan_by_field)
    if not variants:
        variants = await _load_variant_ids(session, plan_id, plan_year, use_prefix_fallback=True)
    variants = facade._unique_plan_variants(variants)
    plan_by_field["variants"] = variants

    active_variant = _normalize_single_variant(variant) if variant else (variants[0] if variants else None)
    if variant and (active_variant not in variants):
        raise sanic.exceptions.NotFound

    plan_by_field["active_variant"] = active_variant
    plan_by_field["variant_attributes"] = {}
    plan_by_field["variant_benefits"] = {}
    if active_variant:
        await _hydrate_active_variant(session, plan_id, plan_year, active_variant, prefetched_benefits, plan_by_field)
    return response.json(_finalize_plan_detail(plan_by_field, active_variant), default=str)
