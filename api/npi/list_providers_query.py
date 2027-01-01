# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider list page execution, fallback hydration, and result shaping."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

import sanic.exceptions

from api.npi import npi_endpoint
from api.npi.list_providers_request import ListOfficeState, ListProvidersContext
from api.npi.list_providers_sql import (
    PageQueryState,
    PageSqlPlan,
    assemble_page_sql_plan,
    build_page_access_bundle,
    build_page_query_state,
)


async def get_sitemap_results(
    ctx: ListProvidersContext,
    start_offset: int,
    page_limit: int,
    classification_value: str,
) -> list[dict[str, Any]]:
    """Return a deterministic provider page for sitemap generation."""
    ep = npi_endpoint()
    classification_npis = await ep._get_classification_npi_list(
        classification_value, primary_only=ctx.is_primary_only, session=ctx.request_session
    )
    if not classification_npis:
        return []
    page_npis = classification_npis[start_offset : start_offset + page_limit]
    if not page_npis:
        return []
    query = ep.text(
        f"""
        SELECT
            b.npi,
            b.provider_organization_name,
            b.provider_other_organization_name,
            b.last_update_date,
            c.date_added,
            c.postal_code,
            {ep._runtime_db_schema()}.{ep.ADDRESS_FORMAT_FUNCTION}(
                c.first_line,
                c.second_line,
                c.city_name,
                c.state_name,
                c.postal_code,
                c.country_code
            ) AS formatted_address
        FROM mrf.npi AS b
        JOIN {ctx.ordinary_address_sql} AS c ON c.npi = b.npi AND c.type = 'primary'
        WHERE b.npi = ANY(:page_npis)
        ORDER BY b.npi
        """
    )
    async with ep.db.acquire() as conn:
        rows_iter = await conn.all(query, page_npis=page_npis)
    return ep._project_sitemap_provider_rows(rows_iter)


async def _fetch_search_taxonomy_records(
    ctx: ListProvidersContext,
    state: PageQueryState,
    providers_by_npi: Mapping[int, dict[str, Any]],
) -> list[Any]:
    ep = npi_endpoint()
    if not providers_by_npi:
        return []
    use_session = (
        ctx.request_session
        if state.page_import_context is not None
        or ctx.native_npis is not None
        or ep.current_network_address_scope() is not None
        or ep.has_reader_session(ep.db)
        else None
    )
    async with ep._provider_list_connection(
        ep.db, state.page_import_context, use_session, native_npis=ctx.native_npis
    ) as taxonomy_conn:
        return await taxonomy_conn.all(
            ep.text(
                "SELECT taxonomy.*, nucc.display_name AS taxonomy_display "
                "FROM mrf.npi_taxonomy AS taxonomy "
                "LEFT JOIN mrf.nucc_taxonomy AS nucc ON "
                "nucc.code = taxonomy.healthcare_provider_taxonomy_code "
                "WHERE taxonomy.npi = ANY(:provider_npis) "
                "ORDER BY taxonomy.npi, taxonomy.checksum"
            ),
            provider_npis=sorted(providers_by_npi),
        )


async def _fetch_search_enrichment_summary(
    ctx: ListProvidersContext,
    state: PageQueryState,
    provider_results: list[dict[str, Any]],
) -> dict[int, dict[str, Any]]:
    ep = npi_endpoint()
    if ctx.view_mode == "card":
        return {}
    is_scoped_read = (
        state.page_import_context is not None
        or ctx.native_npis is not None
        or ep.current_network_address_scope() is not None
    )
    try:
        return await ep._fetch_provider_enrichment_summary_map(
            [provider_result.get("npi") for provider_result in provider_results],
            include_chain=ctx.include_chain_enrichment,
            session=ctx.request_session if is_scoped_read else None,
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        if is_scoped_read:
            raise
        ep.logger.debug("Provider enrichment summary fetch failed: %s", exc)
        return {}


async def _collect_search_side_reads(
    ctx: ListProvidersContext,
    state: PageQueryState,
    providers_by_npi: Mapping[int, dict[str, Any]],
    provider_results: list[dict[str, Any]],
) -> tuple[list[Any], dict[int, dict[str, Any]]]:
    ep = npi_endpoint()
    location_candidates = [
        address_candidate
        for provider_result in provider_results
        for address_candidate in provider_result.get("_address_candidates", [])
    ]
    if state.is_fast_card_mode:
        return await _fetch_search_taxonomy_records(ctx, state, providers_by_npi), {}
    is_scoped_read = (
        state.page_import_context is not None
        or ctx.native_npis is not None
        or ep.current_network_address_scope() is not None
    )
    if is_scoped_read or ep.has_reader_session(ep.db):
        taxonomy_records = await _fetch_search_taxonomy_records(ctx, state, providers_by_npi)
        await ep._apply_location_statuses(
            location_candidates,
            session=ctx.request_session,
            use_request_session=True,
            fail_closed=is_scoped_read,
        )
        summary_map = await _fetch_search_enrichment_summary(ctx, state, provider_results)
        return taxonomy_records, summary_map
    search_read_tasks = (
        ep.asyncio.create_task(_fetch_search_taxonomy_records(ctx, state, providers_by_npi)),
        ep.asyncio.create_task(
            ep._apply_location_statuses(
                location_candidates, session=ctx.request_session, use_request_session=ctx.session is not None
            )
        ),
        ep.asyncio.create_task(_fetch_search_enrichment_summary(ctx, state, provider_results)),
    )
    try:
        taxonomy_records, _, summary_map = await ep.asyncio.gather(*search_read_tasks)
    except BaseException:
        for search_read_task in search_read_tasks:
            search_read_task.cancel()
        await ep.asyncio.gather(*search_read_tasks, return_exceptions=True)
        raise
    return taxonomy_records, summary_map


def _attach_search_taxonomies(
    providers_by_npi: Mapping[int, dict[str, Any]],
    taxonomy_records: list[Any],
) -> None:
    ep = npi_endpoint()
    taxonomy_columns = ep.NPIDataTaxonomy.__table__.columns
    for taxonomy_record in taxonomy_records:
        taxonomy_mapping = getattr(taxonomy_record, "_mapping", None)
        if taxonomy_mapping is None:
            taxonomy_mapping = {
                column.key: taxonomy_record[index]
                for index, column in enumerate(taxonomy_columns)
                if index < len(taxonomy_record)
            }
        taxonomy_npi = taxonomy_mapping.get("npi")
        provider_by_field = providers_by_npi.get(taxonomy_npi)
        if provider_by_field is None:
            continue
        taxonomy_by_field = {
            column.key: taxonomy_mapping.get(column.key)
            for column in taxonomy_columns
            if column.key not in ("npi", "checksum")
        }
        if taxonomy_mapping.get("taxonomy_display") is not None:
            taxonomy_by_field["display"] = taxonomy_mapping.get("taxonomy_display")
        ep._append_unique_search_taxonomy(provider_by_field, taxonomy_by_field)


def _location_hydration_relation_sql(ctx: ListProvidersContext, state: PageQueryState) -> str:
    """Use indexed location_key membership lookups when hydrating a bounded page of locations."""
    scope = ctx.network_scope
    if (
        scope is not None
        and not getattr(scope, "has_custom_networks", False)
        and not getattr(scope, "is_pure_provider_only", False)
        and getattr(scope, "is_compact_network_selection", False)
        and scope.manifest.supports_location_lookup
    ):
        from api.network_address_scope import scoped_discovery_address_relation_sql

        return scoped_discovery_address_relation_sql(location_lookup=True, has_inferred_npi=state.has_page_inferred)
    return state.address_table_sql


async def _hydrate_unified_page_locations(
    ctx: ListProvidersContext,
    state: PageQueryState,
    provider_results: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    ep = npi_endpoint()
    selected_location_keys = [] if state.is_fast_card_mode else ep.collect_list_selected_location_keys(provider_results)
    hydrated_by_location_key: dict[str, dict[str, Any]] = {}
    if not (state.is_unified_search and selected_location_keys):
        return hydrated_by_location_key
    hydration_table_sql = _location_hydration_relation_sql(ctx, state)
    try:
        async with ep._provider_list_connection(
            ep.db, state.page_import_context, ctx.request_session, native_npis=ctx.native_npis
        ) as hydration_conn:
            hydrated_rows = await hydration_conn.all(
                ep.text(f"SELECT c.* FROM {hydration_table_sql} AS c WHERE c.location_key = ANY(:location_keys)"),
                **ep._provider_list_parameters({"location_keys": selected_location_keys}, state.page_import_context),
            )
        allowed_hydrated_fields = (
            {column.key for column in ep.NPIAddress.__table__.columns}
            | ep.PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS
            | {"inferred_npi", "location_key", "premise_key", "source_record_ids"}
        )
        for hydrated_entry in hydrated_rows:
            hydrated_mapping = getattr(hydrated_entry, "_mapping", hydrated_entry)
            if not isinstance(hydrated_mapping, Mapping):
                continue
            location_key = str(hydrated_mapping.get("location_key") or "")
            if not location_key:
                continue
            hydrated_address_map = {
                field_name: hydrated_mapping.get(field_name)
                for field_name in allowed_hydrated_fields
                if field_name in hydrated_mapping
            }
            ep._attach_unified_score_internals(hydrated_address_map, hydrated_mapping)
            if hydrated_address_map.get("npi") is None:
                hydrated_address_map["npi"] = hydrated_mapping.get("inferred_npi")
            ep._attach_public_address_site_key(hydrated_address_map, hydrated_mapping)
            hydrated_by_location_key[location_key] = ep._add_canonical_contact_fields_to_address(hydrated_address_map)
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        if state.page_import_context is not None:
            raise
        if any(
            location.get(ep.ALIAS_ROW_IDENTITIES_FIELD)
            for provider_result in provider_results
            for location in provider_result.get("_selected_locations", ())
        ):
            raise sanic.exceptions.ServiceUnavailable("provider location hydration is unavailable") from exc
        ep.logger.warning("NPI search location hydration failed; returning ranked candidates (%s)", exc)
    return hydrated_by_location_key


def _finalize_page_provider_results(
    ctx: ListProvidersContext,
    state: PageQueryState,
    provider_results: list[dict[str, Any]],
    hydrated_by_location_key: Mapping[str, dict[str, Any]],
    address_column_keys: tuple[str, ...],
    active_list_scope: Any,
    office_state: ListOfficeState,
) -> None:
    ep = npi_endpoint()
    for provider_result in provider_results:
        selected_locations = provider_result.pop("_selected_locations", [])
        try:
            locations = ep.merge_hydrated_list_locations(
                selected_locations,
                hydrated_by_location_key,
                require_complete_alias_hydration=state.is_unified_search and not state.is_fast_card_mode,
            )
        except ep.CollapsedAliasHydrationError as exc:
            raise sanic.exceptions.ServiceUnavailable("provider location hydration is unavailable") from exc
        office_state.merged_keys_by_office.update(
            ep.extract_merged_office_address_keys(locations, default_npi=provider_result.get("npi"))
        )
        office_state.promoted_members_by_office.update(
            ep.office_promotion.extract_promoted_office_members(locations, default_npi=provider_result.get("npi"))
        )
        office_state.promoted_locations_by_office.update(
            ep.office_promotion.extract_promoted_office_locations(locations, default_npi=provider_result.get("npi"))
        )
        finalized_locations = [
            ep._finalize_public_provider_address(
                dict(location_map),
                include_sources=ctx.include_sources,
                include_evidence=(ctx.include_evidence or ctx.include_sources),
            )
            for location_map in locations
        ]
        address_total = int(provider_result.pop("_selected_location_total", len(finalized_locations)))
        provider_result["address_list"] = finalized_locations
        provider_result["address_pagination"] = {
            "limit": ep.NPI_SEARCH_ADDRESS_DEFAULT_LIMIT,
            "offset": 0,
            "returned": len(finalized_locations),
            "total": address_total,
            "has_more": address_total > len(finalized_locations),
        }
        provider_result.pop("_taxonomy_identities", None)
        ep.po_npi.sync_list_root_address(provider_result, finalized_locations, address_column_keys, active_list_scope)
        provider_result["location_status"] = (
            finalized_locations[0].get("location_status", "unknown") if finalized_locations else "unknown"
        )
        ep._add_canonical_contact_fields_to_address(provider_result)
        ep._redact_internal_address_fields(provider_result, derive_scores=False)


async def _append_list_page_fallbacks(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    plan: PageSqlPlan,
    providers_by_npi: dict[int, dict[str, Any]],
    page_window: tuple[int, int],
    build_location: Callable[[Mapping[str, Any]], dict[str, Any]],
) -> None:
    ep = npi_endpoint()
    hydration = ep.provider_autocomplete_sql.ListFallbackHydration(
        ep.db,
        ctx.request_session,
        state.address_table_sql,
        state.provider_npi_sql,
        state.search_npi_projection,
        state.search_npi_column_names,
        state.candidate_projection,
        ep._list_fuzzy_hydration_source(
            plan.hydration_source, plan.network_page, state.npi_where, state.address_table_sql
        ),
        tuple(plan.hydration_clauses),
        plan.lateral_order_sql,
        state.search_row_column_names,
        state.is_fast_card_mode,
        ep._new_provider_from_search_mapping,
        build_location,
        ep._merge_search_provider_mapping,
        ep._provider_list_connection,
    )
    can_fallback = bool(
        state.page_import_context is None
        and ctx.native_npis is None
        and not state.use_taxonomy_filter
        and not state.phone_candidates_cte
        and not (filters_by_name.get("names_like") or [])
        and not getattr(ctx.network_scope, "is_combined_provider_only", False)
    )
    is_exact_npi = ep.provider_autocomplete_sql.is_unscoped_exact_npi_query(
        filters_by_name,
        is_npi_in_q=ctx.is_npi_in_q,
        is_ordinary_provider_query=ctx.is_ordinary_provider_query,
        has_explicit_score=bool(ctx.score_explicit and ctx.min_score),
    )
    await ep.provider_autocomplete_sql.maybe_append_list_fallbacks(
        hydration,
        providers_by_npi,
        filters_by_name=filters_by_name,
        query_params_by_name=plan.query_parameters_by_name,
        eligible_address_clauses=state.eligible_address_clauses,
        page_window=page_window,
        fallback_flags=(can_fallback, is_exact_npi),
    )


async def _execute_page_rows_and_fallbacks(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    plan: PageSqlPlan,
    page_window: tuple[int, int],
    build_location: Callable[[Mapping[str, Any]], dict[str, Any]],
) -> tuple[dict[int, dict[str, Any]], int | None]:
    ep = npi_endpoint()
    providers_by_npi: dict[int, dict[str, Any]] = {}
    provider_page_query = plan.provider_page_query
    query_parameters_by_name = plan.query_parameters_by_name
    async with ep._provider_list_connection(
        ep.db, state.page_import_context, ctx.request_session, native_npis=ctx.native_npis
    ) as conn:
        codes = filters_by_name.get("codes")
        if state.resolve_taxonomy_id and codes:
            taxonomy_rows = await conn.all(
                ep.text("SELECT int_code FROM mrf.nucc_taxonomy WHERE code = :requested_taxonomy_code"),
                requested_taxonomy_code=codes[0],
            )
            query_parameters_by_name["taxonomy_id"] = taxonomy_rows[0][0] if taxonomy_rows else None
            provider_page_query = provider_page_query.bindparams(
                ep.bindparam("taxonomy_id", type_=ep.Integer(), literal_execute=True)
            )
        rows_iter = await conn.all(provider_page_query, **query_parameters_by_name)
        provider_total = ep.provider_autocomplete_sql.ingest_search_provider_rows(
            rows_iter,
            providers_by_npi,
            search_row_column_names=state.search_row_column_names,
            address_table_sql=state.address_table_sql,
            new_provider_fn=ep._new_provider_from_search_mapping,
            build_location_fn=build_location,
            merge_provider_fn=ep._merge_search_provider_mapping,
        )
    await _append_list_page_fallbacks(ctx, filters_by_name, state, plan, providers_by_npi, page_window, build_location)
    return providers_by_npi, provider_total


async def _finalize_list_page_candidates_step(
    ctx: ListProvidersContext,
    filters_by_name: Mapping[str, Any],
    state: PageQueryState,
    provider_results: list[dict[str, Any]],
    active_list_scope: Any,
) -> None:
    ep = npi_endpoint()
    narrowed_flags = (
        filters_by_name.get("has_insurance"),
        filters_by_name.get("plan_network"),
        ctx.plan_release_id_raw,
        filters_by_name.get("phone_digits"),
        ctx.active_min_score,
        state.use_taxonomy_filter,
        state.dynamic_code_parameters,
        filters_by_name.get("city"),
    )
    await ep.po_npi.finalize_list_page_candidates(
        provider_results,
        active_list_scope,
        filters_by_name,
        session_and_cols=(ctx.request_session, state.available_unified_columns),
        score_and_mode=(
            ctx.minimum,
            ctx.active_min_score or ctx.min_score,
            ctx.score_explicit,
            state.is_fast_card_mode,
            any(narrowed_flags),
            ep.NPI_SEARCH_ADDRESS_DEFAULT_LIMIT,
        ),
        rank_candidates=lambda candidates: ep._rank_provider_locations(ep._dedupe_addresses_by_key(candidates)),
        apply_statuses=lambda status_rows: ep._apply_location_statuses(
            status_rows, session=ctx.request_session, use_request_session=True, fail_closed=True
        ),
    )


async def get_results(
    ctx: ListProvidersContext,
    start: int,
    limit: int,
    filters_by_name: Mapping[str, Any],
    office_state: ListOfficeState,
) -> tuple[list[dict[str, Any]], int | None, dict[int, dict[str, Any]]]:
    """Return one provider result page for normalized search filters."""
    ep = npi_endpoint()
    state = await build_page_query_state(ctx, filters_by_name)
    access = build_page_access_bundle(ctx, filters_by_name, state, start, limit)
    plan = await assemble_page_sql_plan(ctx, filters_by_name, state, access, (start, limit))
    address_column_keys = tuple(column.key for column in ep.NPIAddress.__table__.columns)

    def _build_location(row_mapping: Mapping[str, Any]) -> dict[str, Any]:
        return ep._build_search_location_from_mapping(
            row_mapping,
            address_column_keys=address_column_keys,
            excluded_columns=ep.PUBLIC_ADDRESS_EXCLUDED_COLUMNS,
            attribution_columns=ep.PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS,
            is_unified=state.is_unified_search,
            attach_site_key=ep._attach_public_address_site_key,
            add_contact_fields=ep._add_canonical_contact_fields_to_address,
        )

    providers_by_npi, provider_total = await _execute_page_rows_and_fallbacks(
        ctx, filters_by_name, state, plan, (start, limit), _build_location
    )
    provider_results = list(providers_by_npi.values())
    taxonomy_records, summary_map = await _collect_search_side_reads(ctx, state, providers_by_npi, provider_results)
    _attach_search_taxonomies(providers_by_npi, taxonomy_records)
    active_list_scope = ep.current_network_address_scope()
    await _finalize_list_page_candidates_step(ctx, filters_by_name, state, provider_results, active_list_scope)
    hydrated_by_location_key = await _hydrate_unified_page_locations(ctx, state, provider_results)
    _finalize_page_provider_results(
        ctx,
        state,
        provider_results,
        hydrated_by_location_key,
        address_column_keys,
        active_list_scope,
        office_state,
    )
    return provider_results, provider_total, summary_map
