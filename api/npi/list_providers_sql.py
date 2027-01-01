# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL plan assembly for list_providers page queries."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from api.npi import npi_endpoint
from api.npi.list_providers_counts import (
    append_common_address_predicates,
    list_unified_cols,
    resolve_list_npi_filter,
)
from api.npi.list_providers_request import ListProvidersContext


@dataclass
class PageQueryState:
    page_import_context: Any
    address_table_sql: str
    is_unified_search: bool
    available_unified_columns: set[str]
    has_page_inferred: bool
    provider_npi_sql: str
    npi_where: str
    npi_params: dict[str, Any]
    taxonomy_clauses: list[str]
    use_taxonomy_filter: bool
    taxonomy_filter: str
    use_plan_first_page: bool
    use_location_first_taxonomy: bool
    use_taxonomy_first_page: bool
    resolve_taxonomy_id: bool
    address_clauses: list[str]
    eligible_address_clauses: list[str]
    phone_candidates_cte: str | None
    phone_candidates_join: str
    dynamic_code_parameters: dict[str, Any]
    import_relation_cte: str | None
    scope_native_query: bool
    candidate_projection: str
    search_npi_column_names: tuple[str, ...]
    search_npi_projection: str
    search_row_column_names: tuple[str, ...]
    use_import_order: bool
    is_fast_card_mode: bool


@dataclass
class PageAccessBundle:
    address_source: str
    page_source: str
    selected_keys: Any
    wrap_page: Any
    network_page: Any
    hydration_source: str
    use_computed_page_order: bool
    taxonomy_parameters_by_name: dict[str, str]
    taxonomy_code_placeholders: tuple[str, ...]
    filtered_npi_cte: str | None
    taxonomy_matched_npi_cte: str | None
    use_bounded_broad_name_page: bool
    use_tiered_relevance: bool
    use_name_relevance_exists: bool
    use_combined_point_relevance: bool


@dataclass
class _PageSqlDraft:
    eligible_npis_sql: str
    page_order_sql: str
    sub_s_relevance_projection: str
    result_order_sql: str
    tiered_params_by_name: dict[str, Any]
    hydration_source: str
    hydration_clauses: list[str]


@dataclass
class PageSqlPlan:
    provider_page_query: Any
    query_parameters_by_name: dict[str, Any]
    hydration_source: str
    hydration_clauses: list[str]
    lateral_order_sql: str
    network_page: Any


def _initial_page_address_clauses(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    address_spec: Mapping[str, Any],
    taxonomy_spec: Mapping[str, Any],
) -> list[str]:
    ep = npi_endpoint()
    address_table_sql = address_spec["address_table_sql"]
    is_unified_search = address_spec["is_unified_search"]
    address_clauses = [
        ep._provider_list_address_type_clause("c", address_table_sql, include_service_locations=is_unified_search)
    ]
    if ctx.minimum:
        address_clauses.append(ep.address_source_filter_sql("c", ctx.minimum, has_source_count=is_unified_search))
    has_telehealth_only = bool(address_spec["has_page_telehealth_only"])
    if ctx.active_min_score:
        score_sql = ep._list_address_score_filter_sql(
            "c",
            ctx.active_min_score,
            filters_by_name,
            has_score_column=is_unified_search,
            explicit=ctx.score_explicit,
            address_table_sql=ep.po_npi.list_po_ownership_table(
                ctx.network_scope, address_table_sql, include_service_locations=is_unified_search
            ),
            has_entity_type=address_spec["has_page_etype"],
            has_inferred_npi=address_spec["has_page_inferred"],
        )
        address_clauses.append(
            ep.telehealth_modality_sql(
                "c",
                include_telehealth=ctx.include_telehealth,
                physical_score_sql=score_sql,
                has_telehealth_column=has_telehealth_only,
            )
        )
    elif has_telehealth_only and not ctx.include_telehealth:
        address_clauses.append(ep.telehealth_modality_sql("c", include_telehealth=False, has_telehealth_column=True))
    if (ctx.import_context is not None or ctx.native_npis is not None) and (
        ctx.procedure_filter_unresolved or ctx.medication_filter_unresolved
    ):
        address_clauses.append("1=0")
    if taxonomy_spec["use_taxonomy_filter"] and not taxonomy_spec["use_location_first_taxonomy"]:
        taxonomy_ids = "ARRAY[:taxonomy_id]::integer[]" if taxonomy_spec["resolve_taxonomy_id"] else "q.int_codes"
        address_clauses.insert(0, f"c.taxonomy_array && {taxonomy_ids}")
    codes = filters_by_name.get("codes")
    if (
        taxonomy_spec["use_taxonomy_filter"]
        and ctx.is_ordinary_provider_query
        and not (codes and len(taxonomy_spec["taxonomy_clauses"]) == 1)
    ):
        address_clauses.append(f"EXISTS (SELECT 1 FROM mrf.nucc_taxonomy WHERE {taxonomy_spec['taxonomy_filter']})")
    return address_clauses


def _build_page_projection_fields(
    ctx: ListProvidersContext,
    page_import_context: Any,
    *,
    is_unified_search: bool,
    available_unified_columns: set[str],
) -> dict[str, Any]:
    ep = npi_endpoint()
    lightweight_candidate_columns = ep.po_npi.list_candidate_columns(
        ep.NPI_LOCATION_CANDIDATE_COLUMNS,
        ctx.network_scope,
        is_unified_search=is_unified_search,
        available_columns=available_unified_columns,
    )
    if is_unified_search:
        candidate_projection, projected_candidate_names = ep._unified_list_candidate_projection(
            lightweight_candidate_columns, available_unified_columns
        )
    else:
        candidate_projection = "c.*"
        projected_candidate_names = tuple(column.key for column in ep.NPIAddress.__table__.columns)
    search_npi_column_names = tuple(column.key for column in ep._npi_serving_columns())
    use_import_order = bool(page_import_context is not None and page_import_context.prepared.normalized_order_terms)
    search_row_column_names = (
        ("npi_code",)
        + search_npi_column_names
        + projected_candidate_names
        + ("provider_address_total",)
        + (("_provider_total",) if ctx.inline_name_taxonomy_total or page_import_context is not None else ())
        + (("_provider_page_position",) if use_import_order else ())
    )
    return {
        "candidate_projection": candidate_projection,
        "search_npi_column_names": search_npi_column_names,
        "search_npi_projection": ", ".join(f"b.{column_name}" for column_name in search_npi_column_names),
        "search_row_column_names": search_row_column_names,
        "use_import_order": use_import_order,
    }


def _resolve_page_taxonomy_spec(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    *,
    is_unified_search: bool,
    npi_where: str,
) -> dict[str, Any]:
    ep = npi_endpoint()
    taxonomy_clauses = ep.provider_search_sql.provider_taxonomy_clauses(filters_by_name)
    use_plan_first, use_loc_first, use_tax_first = ep.provider_search_sql.location_taxonomy_strategy(
        filters_by_name,
        ep.provider_search_sql.LocationTaxonomyContext(
            ctx.is_ordinary_provider_query,
            is_unified_search,
            ctx.network_scope,
            ctx.plan_member_sql,
            npi_where,
            filters_by_name.get(ep.PUBLIC_ADDRESS_SITE_KEY),
            ctx.native_npis,
            ctx.order_by,
        ),
    )
    codes = filters_by_name.get("codes")
    resolve_taxonomy_id = (
        ctx.is_ordinary_provider_query
        and is_unified_search
        and not use_loc_first
        and not use_plan_first
        and not use_tax_first
        and len(codes or ()) == len(taxonomy_clauses) == 1
    )
    return {
        "taxonomy_clauses": taxonomy_clauses,
        "use_taxonomy_filter": bool(taxonomy_clauses),
        "taxonomy_filter": " and ".join(taxonomy_clauses) if taxonomy_clauses else "1=1",
        "use_plan_first_page": use_plan_first,
        "use_location_first_taxonomy": use_loc_first,
        "use_taxonomy_first_page": use_tax_first,
        "resolve_taxonomy_id": resolve_taxonomy_id,
    }


async def _prepare_page_address_table_spec(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
) -> dict[str, Any]:
    ep = npi_endpoint()
    address_table_sql = ctx.indexed_address_sql if filters_by_name.get("zip_code") else ctx.ordinary_address_sql
    is_unified_search = ep._is_unified_address_table(address_table_sql)
    available_cols = await list_unified_cols(ctx, is_unified_search)
    has_inferred = (not available_cols) or ("inferred_npi" in available_cols)
    has_etype = (not available_cols) or ("entity_type" in available_cols)
    return {
        "address_table_sql": address_table_sql,
        "is_unified_search": is_unified_search,
        "available_unified_columns": available_cols,
        "has_page_inferred": has_inferred,
        "has_page_etype": has_etype,
        "has_page_telehealth_only": bool(is_unified_search and ("is_telehealth_only" in available_cols)),
        "provider_npi_sql": "COALESCE(c.npi, c.inferred_npi)" if (is_unified_search and has_inferred) else "c.npi",
    }


def _resolve_page_import_clauses(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    address_clauses: list[str],
    provider_npi_sql: str,
) -> tuple[list[str], bool, str | None]:
    ep = npi_endpoint()
    page_import_context = ctx.import_context
    scope_native_query = ctx.native_scope_preparer is not None and bool(
        ctx.has_simple_filter
        or filters_by_name.get("city")
        or filters_by_name.get("state")
        or filters_by_name.get("has_insurance")
        or ctx.native_npis is not None
    )
    import_match_clause = ep._provider_import_match_clause(
        None if scope_native_query else page_import_context,
        provider_npi_sql,
        native_npis=(
            ctx.native_npis
            if ctx.native_npis is not None or page_import_context is None
            else page_import_context.native_npis
        ),
    )
    eligible_clauses = list(address_clauses)
    if import_match_clause is not None:
        eligible_clauses.append(import_match_clause)
    return eligible_clauses, scope_native_query, ep._provider_import_relation_cte(page_import_context)


async def build_page_query_state(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
) -> PageQueryState:
    """Resolve table, taxonomy, address clauses, and projection for one list page."""
    ep = npi_endpoint()
    address_spec = await _prepare_page_address_table_spec(ctx, filters_by_name)
    npi_where, npi_params, entity_type_clause = resolve_list_npi_filter(
        filters_by_name,
        address_spec["provider_npi_sql"],
        has_taxonomy_filter=bool(ep.provider_search_sql.provider_taxonomy_clauses(filters_by_name)),
        has_network_scope=ctx.network_scope is not None,
    )
    tax_spec = _resolve_page_taxonomy_spec(
        ctx, filters_by_name, is_unified_search=address_spec["is_unified_search"], npi_where=npi_where
    )
    address_clauses = _initial_page_address_clauses(ctx, filters_by_name, address_spec, tax_spec)
    if entity_type_clause is not None:
        address_clauses.append(entity_type_clause)
    address_spec.pop("has_page_etype")
    address_spec.pop("has_page_telehealth_only")
    phone_cte, phone_join, dynamic_params = append_common_address_predicates(
        ctx,
        filters_by_name,
        address_clauses,
        address_table_sql=address_spec["address_table_sql"],
        provider_npi_sql=address_spec["provider_npi_sql"],
        has_inferred=address_spec["has_page_inferred"],
        available_cols=address_spec["available_unified_columns"],
        is_bounded_phone=ctx.import_context is None and ctx.native_npis is None,
    )
    eligible_clauses, scope_native_query, import_relation_cte = _resolve_page_import_clauses(
        ctx, filters_by_name, address_clauses, address_spec["provider_npi_sql"]
    )
    projection = _build_page_projection_fields(
        ctx,
        ctx.import_context,
        is_unified_search=address_spec["is_unified_search"],
        available_unified_columns=address_spec["available_unified_columns"],
    )
    return PageQueryState(
        page_import_context=ctx.import_context,
        npi_where=npi_where,
        npi_params=npi_params,
        address_clauses=address_clauses,
        eligible_address_clauses=eligible_clauses,
        phone_candidates_cte=phone_cte,
        phone_candidates_join=phone_join,
        dynamic_code_parameters=dynamic_params,
        import_relation_cte=import_relation_cte,
        scope_native_query=scope_native_query,
        is_fast_card_mode=ep.po_npi.is_fast_list_card_mode(ctx.view_mode, ctx.import_context, ctx.network_scope),
        **address_spec,
        **tax_spec,
        **projection,
    )


def _build_page_name_ctes(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    *,
    use_tiered_relevance: bool,
    use_bounded_broad_name_page: bool,
    taxonomy_code_placeholders: tuple[str, ...],
) -> tuple[str | None, str | None]:
    ep = npi_endpoint()
    if not state.npi_where or use_tiered_relevance:
        return None, None
    filtered_npi_cte = None
    taxonomy_matched_npi_cte = None
    filtered_npi_projection = "b.npi"
    if ctx.order_by == "relevance":
        name_expression = ep.NAME_LIKE_TEMPLATE.format(alias="b.")
        filtered_npi_projection += f", similarity({name_expression}, :relevance_q) AS relevance_score"
    if not taxonomy_code_placeholders and not use_bounded_broad_name_page:
        filtered_npi_cte = ep._provider_registry_page_cte(
            filtered_npi_projection,
            state.npi_where,
            state.npi_params,
            filters_by_name,
            state.address_clauses,
            zip_table=state.address_table_sql if ctx.is_ordinary_provider_query and state.is_unified_search else None,
            has_additional_constraints=bool(ctx.plan_member_sql or state.dynamic_code_parameters),
            has_inferred_npi=state.has_page_inferred,
        )
    if state.use_taxonomy_filter:
        taxonomy_matched_npi_cte = ep._provider_taxonomy_matched_npi_cte(
            state.taxonomy_filter,
            code_placeholders=taxonomy_code_placeholders,
            npi_where=state.npi_where if taxonomy_code_placeholders else "",
            npi_projection=filtered_npi_projection,
            primary_only=bool(filters_by_name.get("primary_only")),
            is_projection_enabled=ep.ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION,
        )
    return filtered_npi_cte, taxonomy_matched_npi_cte


def _build_page_taxonomy_source(
    state: PageQueryState,
    *,
    codes: Any,
    primary_only: bool,
    taxonomy_parameters_by_name: dict[str, str],
    taxonomy_code_placeholders: tuple[str, ...],
) -> tuple[str, dict[str, str], tuple[str, ...]]:
    ep = npi_endpoint()
    taxonomy_source = (
        "CROSS JOIN ("
        "SELECT ARRAY_AGG(code) AS codes, "
        "ARRAY_AGG(int_code) AS int_codes "
        f"FROM mrf.nucc_taxonomy WHERE {state.taxonomy_filter}"
        ") AS q"
    )
    if primary_only and state.use_taxonomy_filter:
        taxonomy_source += ep.provider_search_sql.provider_taxonomy_lateral_join(
            provider_npi_sql=state.provider_npi_sql, primary_only=True
        )
    if (
        state.use_location_first_taxonomy or state.use_plan_first_page or state.use_taxonomy_first_page
    ) and not state.npi_where:
        if codes and len(state.taxonomy_clauses) == 1:
            taxonomy_parameters_by_name, taxonomy_code_placeholders = (
                ep.provider_search_sql.provider_taxonomy_code_parameters(codes, "page_provider_taxonomy_code")
            )
            taxonomy_source = ep.provider_search_sql.provider_taxonomy_lateral_join(
                code_placeholders=taxonomy_code_placeholders,
                provider_npi_sql=state.provider_npi_sql,
                primary_only=primary_only,
            )
        elif not primary_only:
            taxonomy_source += ep.provider_search_sql.provider_taxonomy_lateral_join(
                provider_npi_sql=state.provider_npi_sql
            )
    return taxonomy_source, taxonomy_parameters_by_name, taxonomy_code_placeholders


def _resolve_page_address_source(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    taxonomy_source: str,
    mode_flags: tuple[bool, bool, bool],
) -> tuple[str, Any, bool]:
    ep = npi_endpoint()
    use_bounded_broad, use_tiered, use_name_rel_exists = mode_flags
    name_page_spec = ep.po_npi.CombinedNameQuerySpec(
        "taxonomy_matched_npi" if state.use_taxonomy_filter else "filtered_npi",
        state.address_table_sql,
        state.provider_npi_sql,
        state.phone_candidates_join,
        state.has_page_inferred,
        filters_by_name,
    )
    use_combined_point_relevance = False
    if state.npi_where:
        is_direct_name = not state.use_taxonomy_filter and (
            use_bounded_broad or use_tiered or (ctx.order_by == "relevance" and use_name_rel_exists)
        )
        address_source, use_combined_point_relevance = ep.po_npi.combined_name_page_source(
            ctx.network_scope,
            ep._runtime_db_schema(),
            name_page_spec,
            direct_address_source=is_direct_name,
            allow_point_relevance=(not state.use_taxonomy_filter and ctx.order_by == "relevance"),
        )
    elif state.use_taxonomy_filter:
        address_source = f"{state.address_table_sql} as c\n    {state.phone_candidates_join}\n    {taxonomy_source}"
    else:
        address_source = f"{state.address_table_sql} as c\n    {state.phone_candidates_join}"
    return address_source, name_page_spec, use_combined_point_relevance


def _resolve_hydration_from_network_page(
    ctx: ListProvidersContext,
    state: PageQueryState,
    address_source: str,
    name_page_spec: Any,
    network_page: Any,
    selected_keys: Any,
) -> tuple[Any, Any, str]:
    ep = npi_endpoint()
    hydration_source = address_source
    wrap_page = None
    if network_page is not None:
        selected_keys, fallback_predicate, wrap_page, hydration_source = network_page
        if fallback_predicate is not None:
            state.eligible_address_clauses.append(fallback_predicate)
    elif getattr(ctx.network_scope, "is_combined_provider_only", False):
        hydration_source = ep.po_npi.combined_page_hydration_source(
            ctx.network_scope,
            ep._runtime_db_schema(),
            address_source,
            name_page_spec,
            is_name_filtered=bool(state.npi_where),
        )
    elif state.npi_where:
        hydration_source = (
            f"{state.address_table_sql} as c\n    {state.phone_candidates_join}"
            if state.phone_candidates_join
            else f"{state.address_table_sql} as c"
        )
    return selected_keys, wrap_page, hydration_source


def _is_bare_location_clauses(ctx: ListProvidersContext, clauses: Sequence[str]) -> bool:
    ep = npi_endpoint()
    has_standalone = ep.telehealth_modality_sql("c", include_telehealth=False, has_telehealth_column=True) in clauses
    return len(clauses) == 2 + int(bool(ctx.minimum)) + int(bool(ctx.active_min_score)) + int(has_standalone)


def _resolve_address_and_hydration_sources(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    *,
    taxonomy_source: str,
    taxonomy_code_placeholders: tuple[str, ...],
    mode_flags: tuple[bool, bool, bool],
    page_end: int,
) -> dict[str, Any]:
    """Resolve page-discovery and hydration SQL sources for a provider list request."""
    ep = npi_endpoint()
    address_source, name_page_spec, use_combined_point_rel = _resolve_page_address_source(
        ctx, filters_by_name, state, taxonomy_source, mode_flags
    )
    is_npi_order = not state.npi_where and ctx.order_by == "npi"
    is_native_only = state.is_unified_search and ctx.native_npis is None and ctx.native_scope_preparer is None
    taxonomy_text = taxonomy_source if state.use_taxonomy_filter else ""
    is_bare_location = _is_bare_location_clauses(ctx, state.eligible_address_clauses)
    use_computed_order, selected_keys, page_source = ep._provider_page_access(
        ctx.network_scope if state.page_import_context is None else None,
        filters_by_name,
        address_source,
        taxonomy_text,
        npi_sort=is_npi_order,
        ordinary=ctx.is_ordinary_provider_query,
        native_only=is_native_only,
        bare_location=is_bare_location,
    )
    network_page = ep._provider_plain_network_page(
        ctx.network_scope,
        filters_by_name,
        state.eligible_address_clauses,
        ep._runtime_db_schema(),
        page_end,
        is_plain=is_npi_order
        and is_native_only
        and state.page_import_context is None
        and not filters_by_name.get("phone_digits"),
        taxonomy_page=(taxonomy_text, selected_keys, taxonomy_code_placeholders),
        address_source=(address_source, state.has_page_inferred),
    )
    selected_keys, wrap_page, hydration_source = _resolve_hydration_from_network_page(
        ctx, state, address_source, name_page_spec, network_page, selected_keys
    )
    return {
        "address_source": address_source,
        "page_source": page_source,
        "selected_keys": selected_keys,
        "wrap_page": wrap_page,
        "network_page": network_page,
        "hydration_source": hydration_source,
        "use_computed_page_order": use_computed_order,
        "use_combined_point_relevance": use_combined_point_rel,
    }


def _compute_page_relevance_flags(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    start: int,
    limit: int,
) -> tuple[bool, bool, bool]:
    ep = npi_endpoint()
    use_bounded_broad = (
        state.page_import_context is None
        and ctx.native_npis is None
        and ctx.plain_name_search
        and ctx.order_by == "npi"
    )
    use_tiered = ep.provider_autocomplete_sql.can_use_tiered_relevance(
        order_by=ctx.order_by,
        parsed_query=filters_by_name.get("parsed_q"),
        has_legacy_name_like=bool(filters_by_name.get("names_like") or []),
        start=start,
        limit=limit,
        has_disqualifying_scope=ep.provider_autocomplete_sql.has_tiered_disqualifying_filters(
            filters_by_name,
            has_other_scope=bool(
                state.page_import_context is not None
                or ctx.native_npis is not None
                or state.use_taxonomy_filter
                or ctx.plan_member_sql is not None
                or state.dynamic_code_parameters
                or getattr(ctx.network_scope, "is_combined_provider_only", False)
            ),
        ),
    )
    use_name_rel_exists = ctx.is_ordinary_provider_query and ctx.broad_name_total_deferred and ctx.view_mode == "card"
    return use_bounded_broad, use_tiered, use_name_rel_exists


def build_page_access_bundle(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    start: int,
    limit: int,
) -> PageAccessBundle:
    """Build name/taxonomy CTEs and page/hydration access sources for a list page."""
    ep = npi_endpoint()
    codes = filters_by_name.get("codes")
    taxonomy_params: dict[str, str] = {}
    taxonomy_placeholders: tuple[str, ...] = ()
    if state.npi_where and codes and len(state.taxonomy_clauses) == 1:
        taxonomy_params, taxonomy_placeholders = ep.provider_search_sql.provider_taxonomy_code_parameters(
            codes, "page_name_provider_taxonomy_code"
        )
    use_bounded_broad, use_tiered, use_name_rel_exists = _compute_page_relevance_flags(
        ctx, filters_by_name, state, start, limit
    )
    filtered_npi_cte, taxonomy_matched_npi_cte = _build_page_name_ctes(
        ctx,
        filters_by_name,
        state,
        use_tiered_relevance=use_tiered,
        use_bounded_broad_name_page=use_bounded_broad,
        taxonomy_code_placeholders=taxonomy_placeholders,
    )
    taxonomy_source, taxonomy_params, taxonomy_placeholders = _build_page_taxonomy_source(
        state,
        codes=codes,
        primary_only=bool(filters_by_name.get("primary_only")),
        taxonomy_parameters_by_name=taxonomy_params,
        taxonomy_code_placeholders=taxonomy_placeholders,
    )
    resolved_sources = _resolve_address_and_hydration_sources(
        ctx,
        filters_by_name,
        state,
        taxonomy_source=taxonomy_source,
        taxonomy_code_placeholders=taxonomy_placeholders,
        mode_flags=(use_bounded_broad, use_tiered, use_name_rel_exists),
        page_end=start + limit,
    )
    return PageAccessBundle(
        **resolved_sources,
        taxonomy_parameters_by_name=taxonomy_params,
        taxonomy_code_placeholders=taxonomy_placeholders,
        filtered_npi_cte=filtered_npi_cte,
        taxonomy_matched_npi_cte=taxonomy_matched_npi_cte,
        use_bounded_broad_name_page=use_bounded_broad,
        use_tiered_relevance=use_tiered,
        use_name_relevance_exists=use_name_rel_exists,
    )


def _name_driven_eligible_npis_sql(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    hydration_source: str,
) -> tuple[str, str, str] | None:
    """Return sorted name-CTE EXISTS paging SQL for broad ordinary name+location queries."""
    ep = npi_endpoint()
    is_name_driven_mode = bool(
        ctx.is_ordinary_provider_query
        and state.npi_where
        and ctx.order_by == "npi"
        and not ctx.inline_name_taxonomy_total
    )
    if not ep.provider_search_sql.can_use_name_driven_npi_page(
        filters_by_name,
        is_eligible_mode=is_name_driven_mode,
        has_selective_name=ep.po_npi.has_selective_name_filter(filters_by_name),
        address_site_key=filters_by_name.get(ep.PUBLIC_ADDRESS_SITE_KEY),
        has_dynamic_code_filters=bool(state.dynamic_code_parameters),
    ):
        return None
    cte_name = "taxonomy_matched_npi" if state.use_taxonomy_filter else "filtered_npi"
    return (
        ep.provider_search_sql.name_driven_npi_page_sql(
            cte_name,
            state.address_table_sql,
            state.provider_npi_sql,
            state.eligible_address_clauses,
        ),
        "ORDER BY fn.npi ASC",
        hydration_source,
    )


def _build_standard_eligible_npis_sql(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    access: PageAccessBundle,
) -> tuple[str, str, str]:
    ep = npi_endpoint()
    hydration_source = access.hydration_source
    if access.use_bounded_broad_name_page:
        return (
            ep.provider_search_sql.broad_name_page_sql(
                state.npi_where, state.address_table_sql, state.provider_npi_sql, state.address_clauses
            ),
            "ORDER BY b.npi",
            hydration_source,
        )
    name_driven_page = _name_driven_eligible_npis_sql(ctx, filters_by_name, state, hydration_source)
    if name_driven_page is not None:
        return name_driven_page
    if (state.use_plan_first_page or state.use_taxonomy_first_page) and access.network_page is None:
        tax_spec = (
            (state.taxonomy_filter, access.taxonomy_code_placeholders, bool(filters_by_name.get("primary_only")))
            if state.use_taxonomy_filter
            else None
        )
        eligible_sql = ep.provider_search_sql.build_driven_page_sql(
            ctx.plan_member_sql if state.use_plan_first_page else None,
            state.address_table_sql,
            state.provider_npi_sql,
            state.eligible_address_clauses,
            taxonomy_spec=tax_spec,
            ordered=not state.scope_native_query,
        )
        return eligible_sql, "ORDER BY npi", f"{state.address_table_sql} as c"
    can_stage_zip = ctx.is_ordinary_provider_query or state.scope_native_query
    zip_plan_sql = (
        ctx.plan_member_sql if can_stage_zip and state.is_unified_search and filters_by_name.get("zip_code") else None
    )
    eligible_sql = ep.provider_search_sql.provider_page_npis_sql(
        access.page_source, state.provider_npi_sql, state.eligible_address_clauses, zip_plan_sql
    )
    page_order_sql = "ORDER BY npi + 0" if access.use_computed_page_order else "ORDER BY npi"
    return eligible_sql, page_order_sql, hydration_source


def _network_name_eligible_npis_sql(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    access: PageAccessBundle,
    hydration_source: str,
) -> tuple[str, str, str] | None:
    """Return bounded network-scoped name-filtered eligible-NPI SQL for NPI or relevance ordering."""
    from api.network_list_name_sql import (
        NetworkNamePageSpec,
        build_network_name_page_sql,
        can_use_network_name_page,
    )

    ep = npi_endpoint()
    if not can_use_network_name_page(
        ctx,
        filters_by_name,
        state,
        access,
        has_selective_name=ep.po_npi.has_selective_name_filter(filters_by_name),
        site_key_name=ep.PUBLIC_ADDRESS_SITE_KEY,
    ):
        return None
    cte_name = "taxonomy_matched_npi" if state.use_taxonomy_filter else "filtered_npi"
    plan_predicate = f"{state.provider_npi_sql} IN ({ctx.plan_member_sql})" if ctx.plan_member_sql is not None else None
    spec = NetworkNamePageSpec(
        cte_name=cte_name,
        provider_npi_sql=state.provider_npi_sql,
        has_inferred_npi=state.has_page_inferred,
        order_by=ctx.order_by,
        filters_by_name=filters_by_name,
        clauses=state.eligible_address_clauses,
        schema_name=ep._runtime_db_schema(),
        plan_predicate=plan_predicate,
    )
    eligible_sql, page_order_sql, hydration_override = build_network_name_page_sql(ctx.network_scope, spec)
    return eligible_sql, page_order_sql, hydration_override or hydration_source


def _resolve_relevance_or_tiered_page(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    access: PageAccessBundle,
    page_window: tuple[int, int],
) -> tuple[str, str, dict[str, Any]]:
    """Build tiered-autocomplete or relevance-ordered eligible-NPI SQL."""
    ep = npi_endpoint()
    start, limit = page_window
    if access.use_tiered_relevance:
        eligible_sql, tiered_params = ep.provider_autocomplete_sql.build_tiered_relevance_page_sql(
            ep.provider_autocomplete_sql.TieredRelevanceContext(
                parsed_query=filters_by_name.get("parsed_q"),
                address_table_sql=state.address_table_sql,
                provider_npi_sql=state.provider_npi_sql,
                address_clauses=tuple(state.eligible_address_clauses),
                entity_type_code=filters_by_name.get("entity_type_code"),
                is_unified_search=state.is_unified_search,
                available_columns=frozenset(state.available_unified_columns),
                start=start,
                limit=limit,
            )
        )
        return eligible_sql, "ORDER BY relevance_score DESC, npi ASC", tiered_params
    eligible_sql = ep.provider_search_sql.relevance_page_sql(
        access.address_source,
        state.provider_npi_sql,
        state.eligible_address_clauses,
        name_only=access.use_name_relevance_exists or access.use_combined_point_relevance,
    )
    return eligible_sql, "ORDER BY relevance_score DESC, npi ASC", {}


def _build_eligible_npis_draft(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    access: PageAccessBundle,
    page_window: tuple[int, int],
) -> _PageSqlDraft:
    """Select eligible-NPI discovery SQL, ordering, and hydration clauses for one page."""
    ep = npi_endpoint()
    hydration_source = access.hydration_source
    sub_s_relevance_projection = ""
    result_order_sql = "ORDER BY sub_s.npi_code ASC"
    tiered_params: dict[str, Any] = {}
    network_name_page = _network_name_eligible_npis_sql(ctx, filters_by_name, state, access, hydration_source)
    if network_name_page is not None:
        eligible_npis_sql, page_order_sql, hydration_source = network_name_page
        if ctx.order_by == "relevance":
            sub_s_relevance_projection = ", pn.relevance_score AS _search_relevance"
            result_order_sql = "ORDER BY sub_s._search_relevance DESC, sub_s.npi_code ASC"
    elif access.use_tiered_relevance or ctx.order_by == "relevance":
        eligible_npis_sql, page_order_sql, tiered_params = _resolve_relevance_or_tiered_page(
            ctx, filters_by_name, state, access, page_window
        )
        sub_s_relevance_projection = ", pn.relevance_score AS _search_relevance"
        result_order_sql = "ORDER BY sub_s._search_relevance DESC, sub_s.npi_code ASC"
    else:
        eligible_npis_sql, page_order_sql, hydration_source = _build_standard_eligible_npis_sql(
            ctx, filters_by_name, state, access
        )
    plan_predicate = f"{state.provider_npi_sql} IN ({ctx.plan_member_sql})" if ctx.plan_member_sql is not None else None
    hydration_clauses = ep.provider_search_sql.strip_plan_first_clauses(
        state.address_clauses,
        plan_predicate,
        strip_taxonomy=(state.use_plan_first_page or state.use_taxonomy_first_page) and access.network_page is None,
    )
    return _PageSqlDraft(
        eligible_npis_sql,
        page_order_sql,
        sub_s_relevance_projection,
        result_order_sql,
        tiered_params,
        hydration_source,
        hydration_clauses,
    )


def _build_page_query_parameters(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    access: PageAccessBundle,
    tiered_params_by_name: Mapping[str, Any],
    page_window: tuple[int, int],
) -> dict[str, Any]:
    ep = npi_endpoint()
    start, limit = page_window
    query_parameters_by_name: dict[str, Any] = {
        **({"min_address_sources": ctx.minimum} if ctx.minimum else {}),
        "start": start,
        "limit": limit,
        "classification": filters_by_name.get("classification"),
        "section": filters_by_name.get("section"),
        "display_name": filters_by_name.get("display_name"),
        "codes": filters_by_name.get("codes"),
        "plan_network_array": filters_by_name.get("plan_network"),
        "specialization": filters_by_name.get("specialization"),
        "city": filters_by_name.get("city"),
        "state": filters_by_name.get("state"),
        "zip_code": filters_by_name.get("zip_code"),
        "phone_digits": filters_by_name.get("phone_digits"),
        "address_key": filters_by_name.get("address_key"),
        "address_site_key": filters_by_name.get(ep.PUBLIC_ADDRESS_SITE_KEY),
        "npi_filter": filters_by_name.get("npi"),
        "provider_sex_code": filters_by_name.get("provider_sex_code"),
        **state.npi_params,
        **tiered_params_by_name,
        **state.dynamic_code_parameters,
        **access.taxonomy_parameters_by_name,
        **ctx.plan_scope_parameters,
    }
    if ctx.order_by == "relevance":
        query_parameters_by_name["relevance_q"] = ctx.relevance_q
    if state.phone_candidates_cte and state.page_import_context is None and ctx.native_npis is None:
        query_parameters_by_name["candidate_limit"] = ep._provider_list_phone_candidate_limit(limit, start)
    return ep._provider_list_parameters(
        query_parameters_by_name, state.page_import_context, native_npis=ctx.native_npis
    )


async def _wrap_page_npis_and_imports(
    ctx: ListProvidersContext,
    state: PageQueryState,
    access: PageAccessBundle,
    draft: _PageSqlDraft,
) -> tuple[str | None, str | None, str, str, str, str, str]:
    ep = npi_endpoint()
    eligible_npis_sql = draft.eligible_npis_sql
    native_eligible_cte = None
    if state.scope_native_query:
        native_eligible_cte = f"{ep._NATIVE_PROVIDER_RELATION} AS MATERIALIZED ({eligible_npis_sql})"
        eligible_npis_sql = f"SELECT * FROM {ep._NATIVE_PROVIDER_RELATION}"
        state.page_import_context = await ctx.native_scope_preparer(ep._provider_native_entity_scope())
        state.import_relation_cte = ep._provider_import_relation_cte(state.page_import_context)
    page_npis_sql = eligible_npis_sql
    if ctx.inline_name_taxonomy_total or (access.use_computed_page_order and not state.use_taxonomy_first_page):
        page_projection = (
            "eligible_npi.*, COUNT(*) OVER () AS provider_total" if ctx.inline_name_taxonomy_total else "*"
        )
        page_npis_sql = f"SELECT {page_projection} FROM ({eligible_npis_sql}) AS eligible_npi"
    page_npis_sql += f"\n{draft.page_order_sql}\nLIMIT :limit OFFSET :start"
    if access.network_page is not None:
        page_npis_sql = access.wrap_page(page_npis_sql)
    sub_s_page_position = ""
    imported_count_ctes = None
    final_projection = "sub_s.*"
    final_source = "sub_s"
    result_order_sql = draft.result_order_sql
    if state.page_import_context is not None:
        imported_count_ctes, page_npis_sql = ep._provider_import_count_page(
            eligible_npis_sql, state.page_import_context, native_order=draft.page_order_sql
        )
        final_projection = "sub_s.*, provider_totals._provider_total"
        final_source = "provider_totals LEFT JOIN sub_s ON TRUE"
        if state.use_import_order:
            sub_s_page_position = ", pn._provider_page_position AS _provider_page_position"
            result_order_sql = "ORDER BY sub_s._provider_page_position ASC, sub_s.npi_code ASC"
    return (
        native_eligible_cte,
        imported_count_ctes,
        page_npis_sql,
        sub_s_page_position,
        final_projection,
        final_source,
        result_order_sql,
    )


def _render_provider_page_sql(
    ctx: ListProvidersContext,
    state: PageQueryState,
    access: PageAccessBundle,
    draft: _PageSqlDraft,
    wrapped: tuple[str | None, str | None, str, str, str, str, str],
) -> tuple[Any, str]:
    ep = npi_endpoint()
    native_cte, imported_ctes, page_npis_sql, sub_s_pos, final_proj, final_src, result_order = wrapped
    sub_s_total = ", pn.provider_total AS _provider_total" if ctx.inline_name_taxonomy_total else ""
    lateral_order_sql = (
        ep.provider_autocomplete_sql.card_address_order_clause(
            "c", state.address_table_sql, state.available_unified_columns
        )
        if state.is_fast_card_mode
        else ep._primary_address_order_clause("c", state.address_table_sql)
    )
    lateral_total_expr = "1" if state.is_fast_card_mode else "COUNT(*) OVER ()"
    lateral_limit_sql = "\n                   LIMIT 1" if state.is_fast_card_mode else ""
    prefix_ctes = ep._sql_with_prefix_ctes(
        access.selected_keys,
        state.phone_candidates_cte,
        access.filtered_npi_cte,
        access.taxonomy_matched_npi_cte,
        native_cte,
        state.import_relation_cte,
        imported_ctes,
    )
    provider_page_query = ep._provider_list_statement(
        f"""
        {prefix_ctes}page_npis AS (
            {page_npis_sql}
        ),
        sub_s AS (
            SELECT pn.npi AS npi_code, {state.search_npi_projection}, g.*{draft.sub_s_relevance_projection}{sub_s_total}{sub_s_pos}
              FROM page_npis AS pn
         LEFT JOIN mrf.npi AS b ON b.npi = pn.npi
              JOIN LATERAL (
                  SELECT {state.candidate_projection},
                         {lateral_total_expr} AS provider_address_total
                    FROM {draft.hydration_source}
                   WHERE {" and ".join(draft.hydration_clauses)}
                     AND {state.provider_npi_sql} = pn.npi
                   ORDER BY {lateral_order_sql}{lateral_limit_sql}
              ) AS g ON TRUE
        )

    SELECT {final_proj} FROM {final_src} {result_order};
    """,
        state.page_import_context,
        native_npis=ctx.native_npis,
    )
    return provider_page_query, lateral_order_sql


async def assemble_page_sql_plan(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    access: PageAccessBundle,
    page_window: tuple[int, int],
) -> PageSqlPlan:
    """Assemble the complete provider page SQL statement and bind parameters."""
    draft = _build_eligible_npis_draft(ctx, filters_by_name, state, access, page_window)
    wrapped = await _wrap_page_npis_and_imports(ctx, state, access, draft)
    provider_page_query, lateral_order_sql = _render_provider_page_sql(ctx, state, access, draft, wrapped)
    query_parameters = _build_page_query_parameters(
        ctx, filters_by_name, state, access, draft.tiered_params_by_name, page_window
    )
    return PageSqlPlan(
        provider_page_query=provider_page_query,
        query_parameters_by_name=query_parameters,
        hydration_source=draft.hydration_source,
        hydration_clauses=draft.hydration_clauses,
        lateral_order_sql=lateral_order_sql,
        network_page=access.network_page,
    )
