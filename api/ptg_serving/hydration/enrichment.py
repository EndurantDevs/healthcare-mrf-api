# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider taxonomy, address enrichment SQL, and provider filter predicates."""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Any

from sqlalchemy import text

from api.address_source_filter import address_source_filter_sql
from api.provider_demographic_filters import provider_sex_exists_sql
from api.provider_specialty_filters import (
    provider_specialty_taxonomy_exists_sql,
    resolve_provider_specialty_filter,
)
from api.ptg2_address_policy import PTG2_LEGACY_ADDRESS_COLUMNS as _PTG2_LEGACY_ADDRESS_COLUMNS
from api.ptg2_address_policy import PTG2_UNIFIED_ADDRESS_COLUMNS as _PTG2_UNIFIED_ADDRESS_COLUMNS
from api.ptg2_address_policy import address_display_rank_sql
from api.ptg2_code_filters import _normalize_npi
from api.ptg2_provider_enrichment_sql import (
    _PROVIDER_ENRICHMENT_ADDRESS_COLUMNS,
    _PROVIDER_ENRICHMENT_FALLBACK_JOIN_SQL,
    _PROVIDER_ENRICHMENT_SQL,
    _provider_enrichment_fallback_cte_sql,
    _unified_provider_selected_address_join_sql,
)
from api.ptg2_serving_utils import _row_mapping
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.contact import (
    _ptg2_individual_npi_exists_sql,
    _ptg2_table_columns,
)
from api.ptg_serving.address.corroboration import (
    _inferred_provider_taxonomy_code_sql,
    _inferred_provider_taxonomy_rule,
    _overlay_provider_directory_corroboration,
    _ptg2_address_serving_table,
)
from api.ptg_serving.address.models import (
    _PTG2_MANIFEST_TAXONOMY_RATE_CANDIDATE_LIMIT,
    PTG2_SCHEMA,
    _is_relation_available,
    _is_unified_address_table,
    _location_candidate_overfetch_cap,
    _ptg2_address_location_hash_sql,
    _ptg2_manifest_location_candidate_floor,
    _ptg2_manifest_location_candidate_multiplier,
    _ptg2_provider_name_sql,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.hydration.rate_merging import _PTG2_COST_ORDER_FIELDS


async def _taxonomy_rows_for_npis(
    session,
    npis: list[int] | tuple[int, ...],
) -> dict[int, dict[str, Any]]:
    npis = tuple(sorted({int(npi) for npi in npis if int(npi) > 0}))
    if not npis:
        return {}
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    is_relation_available = serving_override("_is_relation_available", _is_relation_available)
    taxonomy_lateral_sql_fn = serving_override(
        "_provider_taxonomy_summary_lateral_sql",
        _provider_taxonomy_summary_lateral_sql,
    )
    taxonomy_table = f"{schema}.npi_taxonomy"
    vocabulary_table = f"{schema}.nucc_taxonomy"
    if not await is_relation_available(
        session,
        taxonomy_table,
    ) or not await is_relation_available(session, vocabulary_table):
        return {}
    taxonomy_query = await session.execute(
        text(
            f"""
            SELECT
                source_npis.npi,
                COALESCE(tax.taxonomy_codes, ARRAY[]::varchar[]) AS taxonomy_codes,
                COALESCE(tax.specialties, ARRAY[]::varchar[]) AS specialties,
                COALESCE(tax.classifications, ARRAY[]::varchar[]) AS classifications,
                COALESCE(tax.specializations, ARRAY[]::varchar[]) AS specializations,
                tax.primary_specialty,
                tax.primary_specialization
            FROM (SELECT UNNEST(CAST(:npis AS bigint[])) AS npi) source_npis
            {taxonomy_lateral_sql_fn("source_npis.npi")}
            """
        ),
        {"npis": list(npis)},
    )
    taxonomy_by_npi: dict[int, dict[str, Any]] = {}
    for taxonomy_record in taxonomy_query:
        taxonomy_by_field = _row_mapping(taxonomy_record)
        npi = taxonomy_by_field.get("npi")
        if npi is None:
            continue
        taxonomy_by_npi[int(npi)] = {
            "taxonomy_codes": taxonomy_by_field.get("taxonomy_codes") or [],
            "specialties": taxonomy_by_field.get("specialties") or [],
            "classifications": taxonomy_by_field.get("classifications") or [],
            "specializations": taxonomy_by_field.get("specializations") or [],
            "primary_specialty": taxonomy_by_field.get("primary_specialty"),
            "primary_specialization": taxonomy_by_field.get("primary_specialization"),
        }
    return taxonomy_by_npi


def _direct_provider_selected_address_join_sql(
    npi_address_table: str,
) -> str:
    """Select every legacy address-owned field from one row."""

    selected_column_sql = ",\n               ".join(f"addr.{column}" for column in _PROVIDER_ENRICHMENT_ADDRESS_COLUMNS)
    uses_unified_addresses = _is_unified_address_table(npi_address_table)
    site_key = "addr.premise_key::text" if uses_unified_addresses else "NULL::text"
    source = "entity_address_unified" if uses_unified_addresses else "npi_address"
    if uses_unified_addresses:
        selected_column_sql += ", addr.source_count, addr.address_sources"
    return f"""
    LEFT JOIN LATERAL (
        SELECT {selected_column_sql},
               addr.address_key::text AS address_key,
               {site_key} AS address_site_key,
               {_ptg2_address_location_hash_sql("addr", npi_address_table)}
                   AS location_hash,
               '{source}'::varchar AS location_source
    ) selected_addr ON TRUE"""


async def _provider_enrichment_address_sql(
    session,
    npi_address_table: str,
    min_address_sources=0,
) -> tuple[str, str, str]:
    """Build one atomic address selection and its bounded legacy fallback."""

    if min_address_sources or not _is_unified_address_table(npi_address_table):
        return "", "", _direct_provider_selected_address_join_sql(npi_address_table)
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    table_columns_fn = serving_override("_ptg2_table_columns", _ptg2_table_columns)
    fallback_columns = set(await table_columns_fn(session, f"{schema}.npi_address"))
    return (
        _provider_enrichment_fallback_cte_sql(fallback_columns),
        _PROVIDER_ENRICHMENT_FALLBACK_JOIN_SQL,
        _unified_provider_selected_address_join_sql(),
    )


async def _provider_enrichment_statement(
    session,
    npi_data_table: str,
    npi_address_table: str,
    min_address_sources=0,
):
    """Build the bounded provider enrichment statement."""

    taxonomy_lateral_sql_fn = serving_override(
        "_provider_taxonomy_summary_lateral_sql",
        _provider_taxonomy_summary_lateral_sql,
    )
    fallback_cte, fallback_join, selected_address_join = await _provider_enrichment_address_sql(
        session,
        npi_address_table,
        **({"min_address_sources": min_address_sources} if min_address_sources else {}),
    )
    return text(
        _PROVIDER_ENRICHMENT_SQL.format(
            fallback_cte=fallback_cte,
            fallback_join=fallback_join,
            selected_address_join=selected_address_join,
            provider_name_sql=_ptg2_provider_name_sql("n"),
            npi_data_table=npi_data_table,
            npi_address_table=npi_address_table,
            postal_box_rank_sql=address_display_rank_sql("addr"),
            taxonomy_lateral_sql=taxonomy_lateral_sql_fn("source_npis.npi"),
            address_source_count_pair_sql=(
                "'source_count', selected_addr.source_count, 'address_sources', selected_addr.address_sources,"
                if min_address_sources and _is_unified_address_table(npi_address_table)
                else ""
            ),
            address_source_count_sql=(
                "AND "
                + address_source_filter_sql(
                    "addr", min_address_sources, has_source_count=_is_unified_address_table(npi_address_table)
                )
                if min_address_sources
                else ""
            ),
        )
    )


def _fallback_enriched_provider_rows(
    npis: tuple[int, ...],
    taxonomy_by_npi: Mapping[int, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    return [
        {
            "npi": npi,
            "provider_name": "TiC provider",
            "taxonomy_codes": taxonomy_by_npi.get(npi, {}).get("taxonomy_codes", []),
            "specialties": taxonomy_by_npi.get(npi, {}).get("specialties", []),
            "classifications": taxonomy_by_npi.get(npi, {}).get("classifications", []),
            "specializations": taxonomy_by_npi.get(npi, {}).get("specializations", []),
            "primary_specialty": taxonomy_by_npi.get(npi, {}).get("primary_specialty"),
            "primary_specialization": taxonomy_by_npi.get(npi, {}).get("primary_specialization"),
        }
        for npi in npis
    ]


async def _enriched_provider_rows_for_npis(
    session,
    *,
    npis: list[int] | tuple[int, ...],
    limit: int,
    plan_id: str | None = None,
    snapshot_id: str | None = None,
    source_key: str | None = None,
    min_address_sources=0,
) -> list[dict[str, Any]] | None:
    """Enrich NPIs with provider, taxonomy, and address serving data."""

    npis = tuple(sorted({int(npi) for npi in npis if int(npi) > 0}))[:limit]
    if not npis:
        return []
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    npi_data_table = f"{schema}.npi"
    npi_address_table = await serving_override("_ptg2_address_serving_table", _ptg2_address_serving_table)(
        session,
        _PTG2_UNIFIED_ADDRESS_COLUMNS if min_address_sources else _PTG2_LEGACY_ADDRESS_COLUMNS,
        require_legacy_available=True,
    )
    if (
        not await serving_override("_is_relation_available", _is_relation_available)(session, npi_data_table)
        or not npi_address_table
    ):
        taxonomy_by_npi = await serving_override("_taxonomy_rows_for_npis", _taxonomy_rows_for_npis)(session, npis)
        return _fallback_enriched_provider_rows(npis, taxonomy_by_npi)
    enrich_stmt = await _provider_enrichment_statement(
        session,
        npi_data_table,
        npi_address_table,
        **({"min_address_sources": min_address_sources} if min_address_sources else {}),
    )
    # PostgreSQL can grossly overestimate the unified-address lateral fanout
    # and spend hundreds of milliseconds compiling JIT code for this tiny,
    # bounded provider page. Keep imports independently tunable and disable JIT
    # for the remainder of this request transaction (`SET LOCAL` scope).
    await session.execute(text("SET LOCAL jit = off"))
    enrichment_query = await session.execute(
        enrich_stmt,
        {"npis": npis, **({"min_address_sources": min_address_sources} if min_address_sources else {})},
    )
    enriched_provider_rows = [_row_mapping(provider_record) for provider_record in enrichment_query]
    return await serving_override(
        "_overlay_provider_directory_corroboration", _overlay_provider_directory_corroboration
    )(
        session,
        enriched_provider_rows,
        plan_id=plan_id,
        snapshot_id=snapshot_id,
        source_key=source_key,
    )


def _is_ptg2_provider_filter_requested(args: dict[str, Any]) -> bool:
    if args.get("provider_sex_code") not in (None, "", "null"):
        return True
    resolve_specialty_fn = serving_override("resolve_provider_specialty_filter", resolve_provider_specialty_filter)
    if resolve_specialty_fn(args).active:
        return True
    inferred_rule_fn = serving_override("_inferred_provider_taxonomy_rule", _inferred_provider_taxonomy_rule)
    return inferred_rule_fn(args) is not None


def _is_inferred_taxonomy_only_provider_filter(
    args: Mapping[str, Any],
) -> bool:
    """Select the exact V4 projection only for the default inferred rule."""

    filter_args_by_name = dict(args)
    inferred_rule_fn = serving_override("_inferred_provider_taxonomy_rule", _inferred_provider_taxonomy_rule)
    resolve_specialty_fn = serving_override("resolve_provider_specialty_filter", resolve_provider_specialty_filter)
    return (
        inferred_rule_fn(filter_args_by_name) is not None
        and filter_args_by_name.get("provider_sex_code") in (None, "", "null")
        and not resolve_specialty_fn(filter_args_by_name).active
    )


_inferred_taxonomy_is_only_provider_filter = _is_inferred_taxonomy_only_provider_filter


def _is_cost_order_descending(args: Mapping[str, Any]) -> bool:
    order_by = str(args.get("order_by") or "total_allowed_amount").strip().lower()
    return order_by in _PTG2_COST_ORDER_FIELDS and str(args.get("order") or "asc").strip().lower() == "desc"


def _uses_geo_rate_prefix_selection(
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    *,
    location_filter_requested: bool,
    include_providers: bool,
    price_filter_requested: bool,
    direct_npi_filter_requested: bool,
) -> bool:
    """Select the bounded V4 rate-first path for aggregate cost+geo pages."""

    normalize_npi_fn = serving_override("_normalize_npi", _normalize_npi)
    return bool(
        serving_tables.uses_v4_graph
        and location_filter_requested
        and not include_providers
        and not price_filter_requested
        and not direct_npi_filter_requested
        and normalize_npi_fn(args.get("npi")) is None
        and str(args.get("order_by") or "total_allowed_amount").strip().lower() in _PTG2_COST_ORDER_FIELDS
    )


def _uses_oversized_cost_ordered_geo_gate(
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    *,
    location_filter_requested: bool,
    include_providers: bool,
    price_filter_requested: bool,
    requested_npi: int | None,
    explicit_provider_filter_requested: bool,
) -> bool:
    """Preflight provider expansion; aggregate selection owns its bounded geo scan."""

    inferred_only_fn = serving_override(
        "_is_inferred_taxonomy_only_provider_filter",
        _is_inferred_taxonomy_only_provider_filter,
    )
    order_by = str(args.get("order_by") or ("total_allowed_amount" if not include_providers else "")).strip().lower()
    return bool(
        serving_tables.uses_v4_graph
        and location_filter_requested
        and include_providers
        and not price_filter_requested
        and requested_npi is None
        and order_by in _PTG2_COST_ORDER_FIELDS
        and not (not explicit_provider_filter_requested and inferred_only_fn(args))
    )


def _ptg2_manifest_rate_candidate_limit(
    args: dict[str, Any],
    pagination,
    *,
    expand_providers: bool,
    location_filter_requested: bool,
) -> int:
    requested_limit = max(int(pagination.limit), 1)
    requested_offset = max(int(getattr(pagination, "offset", 0) or 0), 0)
    if location_filter_requested and not expand_providers:
        return requested_offset + requested_limit + 1
    if expand_providers and location_filter_requested:
        requested_order = str(args.get("order_by") or "").strip().lower()
        requested_direction = str(args.get("order") or "asc").strip().lower()
        if requested_order in {"", "distance", "distance_miles"} and requested_direction == "asc":
            return requested_offset + requested_limit + 1
        # Bound the nearby-candidate pool the location expansion materializes.
        # The downstream provider_group_member fan-out + per-row enrichment cost
        # scales with this pool. Keep the default close to the requested page,
        # and make the overfetch/floor tunable for dense metros without a code
        # deploy.
        candidate_multiplier = _ptg2_manifest_location_candidate_multiplier()
        candidate_window = requested_limit * candidate_multiplier
        candidate_window = requested_limit + min(
            max(candidate_window - requested_limit, 0),
            _location_candidate_overfetch_cap(),
        )
        candidate_floor = _ptg2_manifest_location_candidate_floor()
        return max(
            candidate_window,
            requested_offset + requested_limit + 1,
            candidate_floor,
        )
    provider_filter_fn = serving_override("_is_ptg2_provider_filter_requested", _is_ptg2_provider_filter_requested)
    if expand_providers and not location_filter_requested and provider_filter_fn(args):
        return min(
            _PTG2_MANIFEST_TAXONOMY_RATE_CANDIDATE_LIMIT,
            max(requested_limit, requested_offset + requested_limit, requested_limit * 5, 5),
        )
    if expand_providers:
        return requested_offset + requested_limit
    return requested_limit


def _ptg2_manifest_serving_row_limit(
    args: Mapping[str, Any],
    rate_candidate_limit: int,
    *,
    expand_providers: bool,
) -> int | None:
    """Return the safe pre-merge serving-row limit for a provider response."""

    if expand_providers:
        return None
    return int(rate_candidate_limit)


def _manifest_provider_predicates(
    args: Mapping[str, Any],
    query_parameters_by_name: dict[str, Any],
    *,
    npi_sql: str = "source_npis.npi",
) -> list[str]:
    """Return the canonical provider predicates for one NPI source."""

    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    sex_exists_fn = serving_override("provider_sex_exists_sql", provider_sex_exists_sql)
    resolve_specialty_fn = serving_override("resolve_provider_specialty_filter", resolve_provider_specialty_filter)
    provider_sex_predicate = sex_exists_fn(
        npi_sql,
        query_parameters_by_name,
        "manifest_provider_sex",
        args.get("provider_sex_code"),
        schema=schema,
    )
    predicates = [provider_sex_predicate] if provider_sex_predicate else []
    specialty_filter = resolve_specialty_fn(args)
    if specialty_filter.active:
        predicates.append(
            provider_specialty_taxonomy_exists_sql(
                npi_sql,
                query_parameters_by_name,
                "manifest_provider_specialty",
                specialty_filter,
                schema=schema,
            )
        )
    inferred_sql = _inferred_provider_taxonomy_code_sql(
        dict(args),
        nt_alias="nt",
        schema=schema,
        params=query_parameters_by_name,
        param_prefix="manifest_provider_inferred_taxonomy",
    )
    if inferred_sql:
        predicates.append(
            f"EXISTS (SELECT 1 FROM {schema}.npi_taxonomy nt WHERE nt.npi = {npi_sql} AND {inferred_sql})"
        )
        predicates.append(_ptg2_individual_npi_exists_sql(npi_sql))
    return predicates


async def _filter_npis_by_taxonomy(
    session,
    args: dict[str, Any],
    npis: list[int] | tuple[int, ...],
    *,
    limit: int,
) -> tuple[int, ...]:
    """Filter candidate NPIs by canonical demographic and taxonomy predicates."""
    candidate_npis = tuple(sorted({int(npi) for npi in npis if int(npi) > 0}))
    if not candidate_npis:
        return ()
    query_parameters_by_name: dict[str, Any] = {"npis": list(candidate_npis), "limit": max(int(limit), 1)}
    predicates_fn = serving_override("_manifest_provider_predicates", _manifest_provider_predicates)
    predicates = predicates_fn(
        args,
        query_parameters_by_name,
    )
    if not predicates:
        return candidate_npis[: max(int(limit), 1)]
    filtered_npi_query = await session.execute(
        text(
            f"""
            SELECT source_npis.npi
            FROM (SELECT UNNEST(CAST(:npis AS bigint[])) AS npi) source_npis
            WHERE {" AND ".join(predicates)}
            ORDER BY source_npis.npi
            LIMIT :limit
            """
        ),
        query_parameters_by_name,
    )
    return tuple(
        int(npi_by_field["npi"])
        for npi_by_field in (_row_mapping(npi_record) for npi_record in filtered_npi_query)
        if npi_by_field.get("npi") is not None
    )


def _ptg2_manifest_location_match_limit() -> int:
    raw_value = os.getenv("HLTHPRT_PTG2_MANIFEST_LOCATION_MATCH_LIMIT", "5000")
    try:
        return max(int(raw_value), 1)
    except ValueError:
        return 5000


def _provider_taxonomy_summary_lateral_sql(npi_sql: str, alias: str = "tax", *, candidate_inputs=None) -> str:
    """Reuse identical taxonomy selection for canonical and staged providers."""
    from api.plan_pricing_projection_source import provider_taxonomy_summary_lateral_sql

    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    return provider_taxonomy_summary_lateral_sql(npi_sql, alias, schema=schema, candidate_inputs=candidate_inputs)
