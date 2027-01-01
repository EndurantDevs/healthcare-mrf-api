# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider list count and taxonomy-count queries for list_providers."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from api.npi import npi_endpoint
from api.npi.list_providers_request import ListProvidersContext


@dataclass
class _CountClauseState:
    address_table_sql: str
    is_unified_search: bool
    provider_npi_sql: str
    has_inferred: bool
    taxonomy_filters: list[str]
    npi_where: str
    npi_params: dict[str, Any]
    address_clauses: list[str]
    phone_candidates_cte: str | None
    phone_candidates_join: str
    dynamic_code_parameters: dict[str, Any]
    import_relation_cte: str | None
    use_plan_first_count: bool = False
    use_location_first_taxonomy: bool = False
    use_taxonomy_first_count: bool = False


async def list_unified_cols(ctx: ListProvidersContext, is_unified: bool) -> set[str]:
    """Warm and return available columns for the active list address table."""
    ep = npi_endpoint()
    return await ep._warm_unified_table_columns(is_unified, ctx.request_session)


def append_po_state(
    ctx: ListProvidersContext,
    clauses: list[str],
    cols: set[str] | frozenset[str] | None,
) -> None:
    """Append provider-only service-area predicates when scoped."""
    ep = npi_endpoint()
    ep.po_npi.append_list_po_service_area(
        clauses,
        ctx.network_scope,
        min_score=ctx.min_score,
        score_explicit=ctx.score_explicit,
        available_columns=cols,
    )


def append_common_address_predicates(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    address_clauses: list[str],
    *,
    address_table_sql: str,
    provider_npi_sql: str,
    has_inferred: bool,
    available_cols: set[str],
    is_bounded_phone: bool,
) -> tuple[str | None, str, dict[str, Any]]:
    """Append shared location, phone, plan, sex, and clinical-array predicates."""
    ep = npi_endpoint()
    phone_candidates_cte: str | None = None
    phone_candidates_join = ""
    if filters_by_name.get("plan_network"):
        address_clauses.append("plans_network_array && :plan_network_array")
    if filters_by_name.get("has_insurance"):
        address_clauses.append(ep.scoped_address_insurance_predicate())
    if filters_by_name.get("city"):
        address_clauses.append("city_name = :city")
    if filters_by_name.get("state"):
        address_clauses.append("state_name = :state")
    append_po_state(ctx, address_clauses, available_cols)
    if filters_by_name.get("zip_code"):
        address_clauses.append(ep._address_zip5_filter("c", address_table_sql))
    if filters_by_name.get("phone_digits"):
        phone_candidates_cte, phone_candidates_join, phone_fallback = ep.resolve_phone_candidates_filter(
            address_table_sql, ctx.phone_filter_by_name, is_bounded=is_bounded_phone
        )
        if phone_fallback:
            address_clauses.append(phone_fallback)
    if filters_by_name.get("address_key"):
        address_clauses.append("c.address_key = CAST(:address_key AS uuid)")
    if filters_by_name.get(ep.PUBLIC_ADDRESS_SITE_KEY):
        address_clauses.append(ep._address_site_key_filter("c", address_table_sql))
    if filters_by_name.get("npi") is not None:
        address_clauses.append(ep._address_npi_filter("c", address_table_sql, has_inferred_npi=has_inferred))
    if ctx.plan_member_sql is not None:
        address_clauses.append(f"{provider_npi_sql} IN ({ctx.plan_member_sql})")
    if filters_by_name.get("provider_sex_code") is not None:
        address_clauses.append(
            "EXISTS ("
            "SELECT 1 FROM mrf.npi AS sex_provider "
            f"WHERE sex_provider.npi = {provider_npi_sql} "
            "AND sex_provider.provider_sex_code = :provider_sex_code"
            ")"
        )
    dynamic_code_parameters = ep._append_array_filters(address_clauses, filters_by_name, provider_npi_sql)
    return phone_candidates_cte, phone_candidates_join, dynamic_code_parameters


def _base_count_address_clauses(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    address_table_sql: str,
    *,
    include_service_locations: bool,
    has_etype: bool,
    has_inferred: bool,
    has_telehealth_only: bool = False,
) -> list[str]:
    ep = npi_endpoint()
    address_clauses = [
        ep._provider_list_address_type_clause(
            "c", address_table_sql, include_service_locations=include_service_locations
        )
    ]
    if ctx.minimum:
        address_clauses.append(
            ep.address_source_filter_sql("c", ctx.minimum, has_source_count=include_service_locations)
        )
    if ctx.active_min_score:
        ownership_table_sql = ep.po_npi.list_po_ownership_table(
            ctx.network_scope, address_table_sql, include_service_locations=include_service_locations
        )
        score_sql = ep._list_address_score_filter_sql(
            "c",
            ctx.active_min_score,
            filters_by_name,
            has_score_column=include_service_locations,
            explicit=ctx.score_explicit,
            address_table_sql=ownership_table_sql,
            has_entity_type=has_etype,
            has_inferred_npi=has_inferred,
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
    return address_clauses


def _build_list_npi_where(filters_by_name: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
    ep = npi_endpoint()
    return ep._build_npi_where_clause(
        "b",
        filters_by_name.get("names_like") or [],
        filters_by_name.get("first_name"),
        filters_by_name.get("last_name"),
        filters_by_name.get("organization_name"),
        filters_by_name.get("entity_type_code"),
        parsed_q=filters_by_name.get("parsed_q"),
    )


def resolve_list_npi_filter(
    filters_by_name: Mapping[str, Any],
    provider_npi_sql: str,
    *,
    has_taxonomy_filter: bool,
    has_network_scope: bool = False,
) -> tuple[str, dict[str, Any], str | None]:
    """Build provider-registry predicates and isolate standalone entity-type filters."""
    ep = npi_endpoint()
    npi_where, npi_params = _build_list_npi_where(filters_by_name)
    if not has_taxonomy_filter and not has_network_scope:
        return npi_where, npi_params, None
    npi_where, entity_type_clause = ep.provider_search_sql.split_entity_type_only_npi_filter(
        npi_where, npi_params, provider_npi_sql
    )
    return npi_where, npi_params, entity_type_clause


def _count_taxonomy_strategy(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    *,
    is_unified_search: bool,
    npi_where: str,
) -> tuple[bool, bool, bool]:
    ep = npi_endpoint()
    strategy_ctx = ep.provider_search_sql.LocationTaxonomyContext(
        ctx.is_ordinary_provider_query,
        is_unified_search,
        ctx.network_scope,
        ctx.plan_member_sql,
        npi_where,
        filters_by_name.get(ep.PUBLIC_ADDRESS_SITE_KEY),
        ctx.native_npis,
        is_count_query=True,
    )
    return ep.provider_search_sql.location_taxonomy_strategy(filters_by_name, strategy_ctx)


def _assemble_count_address_clauses(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    address_spec: tuple[str, bool, set[str], bool, bool],
    entity_type_clause: str | None,
    *,
    has_taxonomy_array_clause: bool,
) -> list[str]:
    """Build base, entity-type, and taxonomy address clauses for count queries."""
    address_table_sql, is_unified_search, available_cols, has_etype, has_inferred = address_spec
    address_clauses = _base_count_address_clauses(
        ctx,
        filters_by_name,
        address_table_sql,
        include_service_locations=is_unified_search,
        has_etype=has_etype,
        has_inferred=has_inferred,
        has_telehealth_only=bool(is_unified_search and ("is_telehealth_only" in available_cols)),
    )
    if entity_type_clause is not None:
        address_clauses.append(entity_type_clause)
    if has_taxonomy_array_clause:
        address_clauses.insert(0, "c.taxonomy_array && q.int_codes")
    return address_clauses


async def _build_count_clause_state(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
) -> _CountClauseState:
    """Resolve address table, taxonomy strategy, and predicates for list count queries."""
    ep = npi_endpoint()
    address_table_sql = ctx.indexed_address_sql if filters_by_name.get("zip_code") else ctx.ordinary_address_sql
    is_unified_search = ep._is_unified_address_table(address_table_sql)
    available_cols = await list_unified_cols(ctx, is_unified_search)
    provider_npi_sql, has_inferred, has_etype = ep._unified_npi_column_flags(is_unified_search, available_cols)
    taxonomy_filters = ep.provider_search_sql.provider_taxonomy_clauses(filters_by_name)
    npi_where, npi_params, entity_type_clause = resolve_list_npi_filter(
        filters_by_name,
        provider_npi_sql,
        has_taxonomy_filter=bool(taxonomy_filters),
        has_network_scope=ctx.network_scope is not None,
    )
    use_plan_first, use_loc_first, use_tax_first = _count_taxonomy_strategy(
        ctx, filters_by_name, is_unified_search=is_unified_search, npi_where=npi_where
    )
    address_clauses = _assemble_count_address_clauses(
        ctx,
        filters_by_name,
        (address_table_sql, is_unified_search, available_cols, has_etype, has_inferred),
        entity_type_clause,
        has_taxonomy_array_clause=bool(taxonomy_filters and not use_loc_first),
    )
    phone_cte, phone_join, dynamic_params = append_common_address_predicates(
        ctx,
        filters_by_name,
        address_clauses,
        address_table_sql=address_table_sql,
        provider_npi_sql=provider_npi_sql,
        has_inferred=has_inferred,
        available_cols=available_cols,
        is_bounded_phone=ctx.import_context is None and ctx.native_npis is None,
    )
    import_membership = ep._provider_import_membership_clause(
        ctx.import_context, provider_npi_sql, native_npis=ctx.native_npis
    )
    address_clauses.extend([import_membership] if import_membership is not None else ())
    return _CountClauseState(
        address_table_sql,
        is_unified_search,
        provider_npi_sql,
        has_inferred,
        taxonomy_filters,
        npi_where,
        npi_params,
        address_clauses,
        phone_cte,
        phone_join,
        dynamic_params,
        ep._provider_import_relation_cte(ctx.import_context),
        use_plan_first,
        use_loc_first,
        use_tax_first,
    )


def _assemble_count_query(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: _CountClauseState,
) -> tuple[Any, dict[str, str]]:
    ep = npi_endpoint()
    codes = filters_by_name.get("codes")
    primary_only = bool(filters_by_name.get("primary_only"))
    use_taxonomy_filter = bool(state.taxonomy_filters)
    taxonomy_conditions = " AND ".join(state.taxonomy_filters) if state.taxonomy_filters else "1=1"
    if use_taxonomy_filter and ctx.is_ordinary_provider_query and not (codes and len(state.taxonomy_filters) == 1):
        state.address_clauses.append(f"EXISTS (SELECT 1 FROM mrf.nucc_taxonomy WHERE {taxonomy_conditions})")
    taxonomy_join = f"CROSS JOIN {ep.provider_search_sql.taxonomy_codes_subquery(taxonomy_conditions)}"
    taxonomy_parameters_by_name: dict[str, str] = {}
    taxonomy_code_placeholders: tuple[str, ...] = ()
    if primary_only and use_taxonomy_filter:
        taxonomy_join += ep.provider_search_sql.provider_taxonomy_lateral_join(
            provider_npi_sql=state.provider_npi_sql, primary_only=True
        )
    if (
        state.use_location_first_taxonomy or state.use_plan_first_count or state.use_taxonomy_first_count
    ) and not state.npi_where:
        if codes and len(state.taxonomy_filters) == 1:
            taxonomy_parameters_by_name, taxonomy_code_placeholders = (
                ep.provider_search_sql.provider_taxonomy_code_parameters(codes, "count_provider_taxonomy_code")
            )
            taxonomy_join = ep.provider_search_sql.provider_taxonomy_lateral_join(
                code_placeholders=taxonomy_code_placeholders,
                provider_npi_sql=state.provider_npi_sql,
                primary_only=primary_only,
            )
        elif not primary_only:
            taxonomy_join += ep.provider_search_sql.provider_taxonomy_lateral_join(
                provider_npi_sql=state.provider_npi_sql
            )
    elif state.npi_where and codes and len(state.taxonomy_filters) == 1:
        taxonomy_parameters_by_name, taxonomy_code_placeholders = (
            ep.provider_search_sql.provider_taxonomy_code_parameters(codes, "count_name_provider_taxonomy_code")
        )
    query = _build_count_statement_from_strategy(
        ctx,
        filters_by_name,
        state,
        taxonomy_conditions=taxonomy_conditions,
        taxonomy_join=taxonomy_join,
        taxonomy_code_placeholders=taxonomy_code_placeholders,
        primary_only=primary_only,
    )
    return query, taxonomy_parameters_by_name


def _build_count_name_ctes(
    state: _CountClauseState,
    *,
    taxonomy_conditions: str,
    taxonomy_code_placeholders: tuple[str, ...],
    primary_only: bool,
) -> tuple[str | None, str | None]:
    ep = npi_endpoint()
    if not state.npi_where:
        return None, None
    filtered_npi_cte = None
    taxonomy_matched_npi_cte = None
    direct_name_taxonomy = bool(taxonomy_code_placeholders)
    if not direct_name_taxonomy:
        filtered_npi_cte = f"""
        filtered_npi AS MATERIALIZED (
            SELECT b.npi
              FROM mrf.npi AS b
             WHERE {state.npi_where}
        )
        """
    if state.taxonomy_filters:
        taxonomy_matched_npi_cte = ep._provider_taxonomy_matched_npi_cte(
            taxonomy_conditions,
            code_placeholders=taxonomy_code_placeholders,
            npi_where=state.npi_where if direct_name_taxonomy else "",
            primary_only=primary_only,
            is_projection_enabled=ep.ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION,
        )
    return filtered_npi_cte, taxonomy_matched_npi_cte


def _build_count_statement_from_strategy(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: _CountClauseState,
    *,
    taxonomy_conditions: str,
    taxonomy_join: str,
    taxonomy_code_placeholders: tuple[str, ...],
    primary_only: bool,
) -> Any:
    ep = npi_endpoint()
    use_tax = bool(state.taxonomy_filters)
    filtered_cte, tax_cte = _build_count_name_ctes(
        state,
        taxonomy_conditions=taxonomy_conditions,
        taxonomy_code_placeholders=taxonomy_code_placeholders,
        primary_only=primary_only,
    )
    if state.use_plan_first_count or state.use_taxonomy_first_count:
        tax_spec = (taxonomy_conditions, taxonomy_code_placeholders, primary_only) if use_tax else None
        driven_sql = ep.provider_search_sql.build_driven_count_sql(
            ctx.plan_member_sql if state.use_plan_first_count else None,
            state.address_table_sql,
            state.provider_npi_sql,
            state.address_clauses,
            taxonomy_spec=tax_spec,
            prefix_cte=state.import_relation_cte,
        )
        return ep._provider_list_statement(driven_sql, ctx.import_context, native_npis=ctx.native_npis)
    if state.npi_where:
        name_spec = ep.po_npi.CombinedNameQuerySpec(
            "taxonomy_matched_npi" if use_tax else "filtered_npi",
            state.address_table_sql,
            state.provider_npi_sql,
            state.phone_candidates_join,
            state.has_inferred,
            filters_by_name,
        )
        name_ctes = ep._sql_with_ctes(
            state.phone_candidates_cte, filtered_cte, tax_cte if use_tax else None, state.import_relation_cte
        )
        count_sql = ep.po_npi.combined_name_count_sql(
            ctx.network_scope,
            ep._runtime_db_schema(),
            name_spec,
            name_ctes=name_ctes,
            address_clauses=state.address_clauses,
        )
        return ep._provider_list_statement(count_sql, ctx.import_context, native_npis=ctx.native_npis)
    return ep._provider_list_statement(
        f"{ep._sql_with_ctes(state.phone_candidates_cte, state.import_relation_cte)}\n"
        f"SELECT COUNT(DISTINCT {state.provider_npi_sql})\n"
        f"  FROM {state.address_table_sql} AS c\n"
        f"  {state.phone_candidates_join}\n"
        f"  {taxonomy_join if use_tax else ''}\n"
        f" WHERE {' AND '.join(state.address_clauses)}",
        ctx.import_context,
        native_npis=ctx.native_npis,
    )


def _build_count_parameters(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: _CountClauseState,
    taxonomy_parameters_by_name: Mapping[str, str],
    *,
    uppercase_city_state: bool,
) -> dict[str, Any]:
    ep = npi_endpoint()
    city = filters_by_name.get("city")
    state_name = filters_by_name.get("state")
    query_parameters_by_name: dict[str, Any] = {
        **({"min_address_sources": ctx.minimum} if ctx.minimum else {}),
        "classification": filters_by_name.get("classification"),
        "section": filters_by_name.get("section"),
        "display_name": filters_by_name.get("display_name"),
        "plan_network_array": filters_by_name.get("plan_network"),
        "codes": filters_by_name.get("codes"),
        "city": (city.upper() if city else None) if uppercase_city_state else city,
        "state": (state_name.upper() if state_name else None) if uppercase_city_state else state_name,
        "zip_code": filters_by_name.get("zip_code"),
        "phone_digits": filters_by_name.get("phone_digits"),
        "address_key": filters_by_name.get("address_key"),
        "address_site_key": filters_by_name.get(ep.PUBLIC_ADDRESS_SITE_KEY),
        "npi_filter": filters_by_name.get("npi"),
        "specialization": filters_by_name.get("specialization"),
        "first_name": filters_by_name.get("first_name"),
        "last_name": filters_by_name.get("last_name"),
        "organization_name": filters_by_name.get("organization_name"),
        "entity_type_code": filters_by_name.get("entity_type_code"),
        "provider_sex_code": filters_by_name.get("provider_sex_code"),
        "filter_year": filters_by_name.get("filter_year"),
    }
    query_parameters_by_name.update(state.dynamic_code_parameters)
    query_parameters_by_name.update(state.npi_params)
    query_parameters_by_name.update(taxonomy_parameters_by_name)
    query_parameters_by_name.update(ctx.plan_scope_parameters)
    if state.phone_candidates_cte and ctx.import_context is None and ctx.native_npis is None:
        query_parameters_by_name["candidate_limit"] = ep._provider_list_phone_candidate_limit(
            ctx.limit, count_query=True
        )
    return ep._provider_list_parameters(query_parameters_by_name, ctx.import_context, native_npis=ctx.native_npis)


async def get_count(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    *,
    deadline: Any = None,
) -> int:
    """Count providers matching the normalized request filters."""
    ep = npi_endpoint()
    state = await _build_count_clause_state(ctx, filters_by_name)
    if ctx.import_context is None and ctx.native_npis is None and state.is_unified_search:
        count_inputs = (
            filters_by_name,
            state.address_clauses,
            len(state.taxonomy_filters),
            bool(
                ctx.minimum
                or ctx.active_min_score
                or ctx.plan_member_sql
                or ctx.include_telehealth
                or ctx.include_telehealth_explicit
            ),
        )
        stats_count, updated_address_table_sql = await ep._resolve_network_count_or_address(
            ep.db, ctx.request_session, ctx.network_scope, state.address_table_sql, count_inputs, deadline=deadline
        )
        if stats_count is not None:
            return stats_count
        state.address_table_sql = updated_address_table_sql
    query, taxonomy_parameters_by_name = _assemble_count_query(ctx, filters_by_name, state)
    query_parameters_by_name = _build_count_parameters(
        ctx, filters_by_name, state, taxonomy_parameters_by_name, uppercase_city_state=True
    )
    async with ep._provider_list_connection(
        ep.db, ctx.import_context, ctx.request_session, native_npis=ctx.native_npis
    ) as conn:
        return await ep._provider_list_count(
            conn, query, query_parameters_by_name, ctx.request_session, deadline=deadline
        )


async def get_formatted_count(response_format: str) -> dict[Any, Any]:
    """Return mapping for special count formats (full_taxonomy/classification)."""
    ep = npi_endpoint()
    if response_format == "full_taxonomy":
        formatted_count_query = ep.text(
            "SELECT ARRAY[int_code] AS key, COUNT(*) AS value FROM mrf.nucc_taxonomy GROUP BY ARRAY[int_code]"
        )
    else:
        formatted_count_query = ep.text(
            "SELECT classification AS key, COUNT(*) AS value FROM mrf.nucc_taxonomy GROUP BY classification"
        )
    async with ep.db.acquire() as conn:
        formatted_count_records = await ep._npi_count_read(lambda: conn.all(formatted_count_query))
    return {count_record[0]: count_record[1] for count_record in formatted_count_records}


def _classification_taxonomy_filters(filters_by_name: Mapping[str, Any]) -> list[str]:
    taxonomy_filters: list[str] = []
    for field_name, clause in (
        ("classification", "classification = :classification"),
        ("specialization", "specialization = :specialization"),
        ("section", "section = :section"),
        ("display_name", "display_name = :display_name"),
        ("codes", "code = ANY(:codes)"),
    ):
        if filters_by_name.get(field_name):
            taxonomy_filters.append(clause)
    return taxonomy_filters


async def _build_classification_clause_state(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
) -> _CountClauseState:
    ep = npi_endpoint()
    address_table_sql = ctx.ordinary_address_sql
    include_service_locations = ep._is_unified_address_table(address_table_sql)
    available_cols = await list_unified_cols(ctx, include_service_locations)
    provider_npi_sql, has_npi_inferred, has_npi_etype = ep._unified_npi_column_flags(
        include_service_locations, available_cols
    )
    taxonomy_filters = _classification_taxonomy_filters(filters_by_name)
    npi_where, npi_params = _build_list_npi_where(filters_by_name)
    address_clauses = _base_count_address_clauses(
        ctx,
        filters_by_name,
        address_table_sql,
        include_service_locations=include_service_locations,
        has_etype=has_npi_etype,
        has_inferred=has_npi_inferred,
        has_telehealth_only=bool(include_service_locations and ("is_telehealth_only" in available_cols)),
    )
    phone_cte, phone_join, dynamic_params = append_common_address_predicates(
        ctx,
        filters_by_name,
        address_clauses,
        address_table_sql=address_table_sql,
        provider_npi_sql=provider_npi_sql,
        has_inferred=has_npi_inferred,
        available_cols=available_cols,
        is_bounded_phone=ctx.import_context is None and ctx.native_npis is None,
    )
    import_membership = ep._provider_import_membership_clause(
        ctx.import_context, provider_npi_sql, native_npis=ctx.native_npis
    )
    if import_membership is not None:
        address_clauses.append(import_membership)
    if npi_where:
        address_clauses.append(f"EXISTS (SELECT 1 FROM mrf.npi AS b WHERE b.npi = {provider_npi_sql} AND {npi_where})")
    return _CountClauseState(
        address_table_sql=address_table_sql,
        is_unified_search=include_service_locations,
        provider_npi_sql=provider_npi_sql,
        has_inferred=has_npi_inferred,
        taxonomy_filters=taxonomy_filters,
        npi_where=npi_where,
        npi_params=npi_params,
        address_clauses=address_clauses,
        phone_candidates_cte=phone_cte,
        phone_candidates_join=phone_join,
        dynamic_code_parameters=dynamic_params,
        import_relation_cte=ep._provider_import_relation_cte(ctx.import_context),
    )


async def get_classification_count_map(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
) -> dict[Any, Any]:
    """Return eligible provider counts grouped by taxonomy or classification."""
    ep = npi_endpoint()
    state = await _build_classification_clause_state(ctx, filters_by_name)
    primary_only = bool(filters_by_name.get("primary_only"))
    taxonomy_conditions = " AND ".join(state.taxonomy_filters) if state.taxonomy_filters else "1=1"
    taxonomy_subquery = ep._taxonomy_classification_subquery(taxonomy_conditions)
    taxonomy_row_source = "CROSS JOIN LATERAL unnest(COALESCE(c.taxonomy_array, ARRAY[]::INTEGER[])) AS code(int_code)"
    taxonomy_int_code_sql = "code.int_code"
    if primary_only:
        taxonomy_row_source = (
            "JOIN mrf.npi_taxonomy AS provider_taxonomy "
            f"ON provider_taxonomy.npi = {state.provider_npi_sql} "
            "AND UPPER(COALESCE("
            "provider_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y' "
            "JOIN mrf.nucc_taxonomy AS primary_nucc "
            "ON primary_nucc.code = "
            "provider_taxonomy.healthcare_provider_taxonomy_code "
            f"AND ({taxonomy_conditions})"
        )
        taxonomy_int_code_sql = "primary_nucc.int_code"
    taxonomy_group = "q.int_code" if ctx.response_format == "full_taxonomy" else "q.classification"
    query = ep._provider_list_statement(
        f"""
        {ep._sql_with_prefix_ctes(state.phone_candidates_cte, state.import_relation_cte)}filtered_taxonomy AS (
            SELECT DISTINCT {state.provider_npi_sql} AS npi, {taxonomy_int_code_sql} AS int_code
              FROM {state.address_table_sql} AS c
              {state.phone_candidates_join}
              {taxonomy_row_source}
             WHERE {" AND ".join(state.address_clauses)}
        )
        SELECT {taxonomy_group} AS key,
               COUNT(DISTINCT ft.npi) AS value
          FROM filtered_taxonomy AS ft
          JOIN {taxonomy_subquery}
            ON ft.int_code = q.int_code
         GROUP BY {taxonomy_group}
        """,
        ctx.import_context,
        native_npis=ctx.native_npis,
    )
    query_parameters_by_name = _build_count_parameters(ctx, filters_by_name, state, {}, uppercase_city_state=False)
    async with ep._provider_list_connection(
        ep.db, ctx.import_context, ctx.request_session, native_npis=ctx.native_npis
    ) as conn:
        classification_count_records = await ep._npi_count_read(lambda: conn.all(query, **query_parameters_by_name))
    return {
        count_record[0]: count_record[1]
        for count_record in classification_count_records
        if count_record and count_record[0]
    }


async def _is_modality_sensitive_taxonomy_count(ctx: ListProvidersContext) -> bool:
    ep = npi_endpoint()
    if (
        ctx.minimum
        or ctx.active_min_score
        or ctx.score_explicit
        or ctx.include_telehealth
        or "include_telehealth" in ctx.filters_by_name
        or ctx.network_scope is not None
    ):
        return True
    is_unified = ep._is_unified_address_table(ctx.ordinary_address_sql)
    available_cols = await list_unified_cols(ctx, is_unified)
    return bool(is_unified and "is_telehealth_only" in available_cols)


async def count_rows(ctx: ListProvidersContext, *, deadline: Any = None) -> Any:
    """Dispatch exact, fast-path, or grouped taxonomy provider counts."""
    ep = npi_endpoint()
    count_options = {"session": ctx.request_session, "deadline": deadline} if deadline is not None else {}
    has_po_scope = bool(getattr(ctx.network_scope, "has_provider_only", False))
    city = ctx.filters_by_name.get("city")
    state = ctx.filters_by_name.get("state")
    has_insurance = ctx.filters_by_name.get("has_insurance")
    if not has_po_scope and not ctx.has_simple_filter and not has_insurance and not city and not state:
        return await ep._fast_primary_npi_count(**count_options)
    if ctx.is_count_only:
        if not has_po_scope and has_insurance and not ctx.has_simple_filter:
            return await ep._fast_has_insurance_count(city, state, **count_options)
        if ctx.response_format == "all" or (
            ctx.response_format in {"full_taxonomy", "classification"}
            and await _is_modality_sensitive_taxonomy_count(ctx)
        ):
            return await ctx.run_phone_query(lambda: get_classification_count_map(ctx, ctx.filters_by_name))
        if ctx.response_format in {"full_taxonomy", "classification"}:
            return await get_formatted_count(ctx.response_format)
    return await ctx.run_phone_query(lambda: get_count(ctx, ctx.filters_by_name, deadline=deadline))


async def bounded_count_rows(ctx: ListProvidersContext) -> Any:
    """Run provider counts with the configured statement timeout unless scoped."""
    ep = npi_endpoint()
    if ctx.import_context is not None or ctx.native_npis is not None:
        return await count_rows(ctx)
    return await ep._bounded_provider_list_count(
        lambda *, deadline=None: count_rows(ctx, deadline=deadline),
        session=ctx.request_session,
        has_reader=ep.has_reader_session(ep.db) or (ctx.session is not None and ctx.is_ordinary_provider_query),
        timeout=ep._NPI_ALL_TOTAL_TIMEOUT_SECONDS,
    )
