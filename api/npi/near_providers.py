# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Nearby geographic provider search execution and response hydration (/npi/near/)."""

from __future__ import annotations

import contextlib
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from typing import Any

from sanic import response
from sqlalchemy.sql import text

import api.provider_autocomplete_sql as provider_autocomplete_sql
from api import network_provider_only_npi as po_npi
from api import provider_geo_office as geo_office
from api.npi import npi_endpoint
from api.npi.near_providers_query import (
    _empty_near_response,
    _NearQueryContext,
    _NearQueryInputs,
    _parse_near_request_args,
    _prepare_near_query_context,
    _resolve_near_filter_codes,
    _validate_near_import_args,
)
from api.npi_address_score_helpers import _near_provider_column_sets, _populate_near_provider_fields
from api.provider_geo_cursor import carried_cursor_total
from api.provider_geo_cursor import encode_nearby_cursor as _encode_nearby_cursor
from api.provider_geo_sql import (
    ImportedGeoQuery,
    _fetch_imported_geo_page,
    fetch_nearby_batch,
    native_geo_entity_scope,
    resolved_page_total,
)
from api.provider_list_sql import _is_unified_address_table
from db.models import NPIAddress, NPIData, NPIDataTaxonomy


def _populate_near_provider_mapping(
    provider_by_field: dict[str, Any],
    row_dict: Mapping[str, Any],
    npi_value: int,
    address_key_value: Any,
    address_table_sql: str,
) -> None:
    """Populate one newly seen keyed geo provider row."""
    ep = npi_endpoint()
    cols = _near_provider_column_sets(
        NPIAddress,
        NPIData,
        ep.PUBLIC_ADDRESS_EXCLUDED_COLUMNS,
        ep.PUBLIC_NPI_EXCLUDED_COLUMNS,
        ep.PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS,
    )
    _populate_near_provider_fields(
        provider_by_field,
        row_dict,
        npi_value,
        address_key_value,
        cols,
        _is_unified_address_table(address_table_sql),
    )
    if "row_origin" in row_dict:
        provider_by_field["row_origin"] = row_dict["row_origin"]
    ep._attach_public_address_site_key(provider_by_field, row_dict)


async def _prepare_near_imported_statements(
    inputs: _NearQueryInputs,
    ctx: _NearQueryContext,
    *,
    request_session: Any,
    import_context: Any,
    prepare_cursor: Any,
    native_scope_preparer: Any,
) -> tuple[Any, Any]:
    if import_context is None:
        return None, None
    active_import_context = (
        await native_scope_preparer(native_geo_entity_scope()) if native_scope_preparer is not None else import_context
    )
    cursor_anchor = await prepare_cursor(
        session=request_session,
        address_table_sql=ctx.address_table_sql,
        query_parameters=dict(ctx.query_parameters_by_name),
        taxonomy_conditions=ctx.taxonomy_conditions,
        extra_clause=ctx.extra_clause,
        ilike_clause=inputs.ilike_clause,
        primary_only=inputs.is_primary_only,
        use_taxonomy_filter=bool(ctx.taxonomy_clauses),
        limit=inputs.limit,
        geo_precision_clause=ctx.geo_precision_clause,
        geo_type_clause=ctx.nearby_query.geo_type_clause,
        **geo_office.imported_office_cursor_args(ctx.nearby_query),
    )
    imported_statements = npi_endpoint().build_imported_geo_statements(
        active_import_context,
        ImportedGeoQuery(ctx.nearby_query, ctx.query_parameters_by_name, inputs.limit, cursor_anchor),
        plan_member_sql=ctx.plan_member_sql,
        extra_filters=ctx.extra_filters,
        legacy_page_clauses=ctx.legacy_page_clauses,
        include_total=inputs.include_total,
    )
    return active_import_context, imported_statements


async def _collect_native_near_page(
    conn: Any,
    active_query: Any,
    active_params: Any,
    ctx: _NearQueryContext,
    *,
    target_identities: int,
    use_search_page: bool,
) -> list[Any]:
    ep = npi_endpoint()
    is_first_page = (
        ctx.initial_cursor is None
        and bool(active_query.search_table_sql)
        and not active_query.has_multi_branches
        and active_query.claims_scope is None
        and not active_query.ilike_clause
    )
    cursor_filter_cb = (
        (lambda cur: ep._nearby_cursor_filter(cur, key_column=geo_office.nearby_cursor_key_column(True)))
        if active_query.use_office_identity
        else ep._nearby_cursor_filter
    )
    async with ep.nearest_first_pages(conn, is_first_page):
        return await ep.collect_nearby_page_rows(
            conn,
            active_query,
            active_params,
            ctx.initial_cursor,
            target_identities,
            {"use_search_page": use_search_page, "legacy_page_clauses": ctx.legacy_page_clauses},
            cursor_filter_cb,
            fetch_nearby_batch,
        )


async def _fetch_near_page_rows(
    inputs: _NearQueryInputs,
    ctx: _NearQueryContext,
    *,
    request_session: Any,
    import_context: Any,
    imported_statements: Any,
) -> list[Any]:
    """Fetch one nearby provider page via imported or native search paths."""
    ep = npi_endpoint()
    if imported_statements is not None:
        return await _fetch_imported_geo_page(ep.db, import_context, request_session, imported_statements)
    use_search_page = (
        inputs.is_pagination_requested or bool(ctx.taxonomy_clauses) or bool(ctx.nearby_query.search_table_sql)
    )
    target_identities = inputs.limit + 1 if inputs.is_pagination_requested else inputs.limit

    async def _fetch_page(conn: Any, active_query: Any, active_params: Any) -> list[Any]:
        return await _collect_native_near_page(
            conn,
            active_query,
            active_params,
            ctx,
            target_identities=target_identities,
            use_search_page=use_search_page,
        )

    can_run_fallbacks = bool(
        inputs.parsed_near_q is not None
        and inputs.near_exact_npi is None
        and not inputs.cursor_raw
        and not inputs.is_count_only
        and not ctx.nearby_query.has_multi_branches
    )
    return await provider_autocomplete_sql.fetch_nearby_rows_with_fallbacks(
        provider_autocomplete_sql.NearbyFallbackContext(
            database=ep.db,
            request_session=request_session,
            nearby_query=ctx.nearby_query,
            query_params_by_name=ctx.query_parameters_by_name,
            parsed_query=inputs.parsed_near_q,
            limit=inputs.limit,
            fetch_page_fn=_fetch_page,
            can_run_fallbacks=can_run_fallbacks,
            list_connection_fn=ep._provider_list_connection,
        )
    )


async def _fetch_near_exact_total(
    ctx: _NearQueryContext,
    *,
    request_session: Any,
    import_context: Any,
    imported_statements: Any,
) -> int:
    ep = npi_endpoint()
    if imported_statements is not None:
        statement, parameters_by_name = imported_statements.count, imported_statements.parameters
    else:
        legacy_plan = (
            (ctx.plan_member_sql, ctx.extra_filters)
            if ctx.plan_member_sql and (ctx.plan_scope_parameters or ctx.is_pure_po_geo)
            else None
        )
        statement = text(ep.build_native_nearby_count_sql(ctx.nearby_query, legacy_plan=legacy_plan))
        parameters_by_name = ctx.query_parameters_by_name
    async with ep._provider_list_connection(ep.db, import_context, request_session) as conn:
        count_records = await conn.all(statement, **parameters_by_name)
    if not count_records:
        return 0
    count_mapping = getattr(count_records[0], "_mapping", None)
    total_count_value = count_mapping.get("total_count") if count_mapping is not None else count_records[0][0]
    return int(total_count_value or 0)


async def _fetch_near_rows_and_total(
    inputs: _NearQueryInputs,
    ctx: _NearQueryContext,
    *,
    request_session: Any,
    import_context: Any,
    imported_statements: Any,
) -> tuple[list[Any], int | None, tuple[Any, ...]] | Any:
    ep = npi_endpoint()
    if inputs.is_count_only:
        exact_total = await _fetch_near_exact_total(
            ctx, request_session=request_session, import_context=import_context, imported_statements=imported_statements
        )
        return response.json({"rows": exact_total}, default=str)
    counted_with = (
        *po_npi.append_po_counted_with(
            (ctx.plan_scope_parameters, ctx.dynamic_code_parameters_by_name),
            ctx.po_scope,
            ctx.provider_search,
        ),
        *geo_office.office_counted_with_suffix(ctx.nearby_query.use_office_identity, ctx.nearby_query.search_table_sql),
    )
    carried_total = carried_cursor_total(inputs.cursor_raw, counted_with) if ctx.initial_cursor is not None else None

    async def fetch_page_total(page_rows: Sequence[Any] | None = None) -> int:
        known_total = resolved_page_total(carried_total, page_rows, has_cursor=ctx.initial_cursor is not None)
        if known_total is not None:
            return known_total
        return await _fetch_near_exact_total(
            ctx, request_session=request_session, import_context=import_context, imported_statements=imported_statements
        )

    def fetch_rows() -> Any:
        return _fetch_near_page_rows(
            inputs,
            ctx,
            request_session=request_session,
            import_context=import_context,
            imported_statements=imported_statements,
        )

    if imported_statements is not None:
        raw_page_rows = await fetch_rows()
        total_count = resolved_page_total(None, raw_page_rows, has_cursor=True) if inputs.include_total else None
        if inputs.include_total and total_count is None:
            raise RuntimeError("custom-import geo count is required")
    elif not inputs.include_total or not inputs.is_pagination_requested:
        raw_page_rows, total_count = await fetch_rows(), None
    elif (
        ctx.nearby_query.ilike_clause or ctx.nearby_query.claims_scope or ep.current_network_address_scope() is not None
    ):
        raw_page_rows = await fetch_rows()
        total_count = await fetch_page_total(raw_page_rows)
    else:
        raw_page_rows, total_count = await ep.gather_reader_calls(ep.db, fetch_rows(), fetch_page_total())
    return raw_page_rows, total_count, counted_with


def _accumulate_near_positional_row(
    providers_by_identity: OrderedDict[tuple[int, str], dict[str, Any]],
    provider_record: Sequence[Any],
) -> None:
    ep = npi_endpoint()
    row_len = len(provider_record)
    if row_len <= 1:
        return
    provider_by_field: dict[str, Any] = {"taxonomy_list": [], "distance": provider_record[1]}
    col_idx = 1
    for column in NPIAddress.__table__.columns:
        col_idx += 1
        if col_idx >= row_len:
            break
        if column.key not in ep.PUBLIC_ADDRESS_EXCLUDED_COLUMNS:
            provider_by_field[column.key] = provider_record[col_idx]
    for column in NPIData.__table__.columns:
        col_idx += 1
        if col_idx >= row_len:
            break
        if column.key not in {"npi", "checksum", "do_business_as_text", *ep.PUBLIC_NPI_EXCLUDED_COLUMNS}:
            provider_by_field[column.key] = provider_record[col_idx]
    npi_value = provider_by_field.get("npi")
    if npi_value is None:
        return
    identity = (int(npi_value), str(provider_by_field.get("address_key") or "").lower())
    if identity in providers_by_identity:
        provider_by_field = providers_by_identity[identity]
    taxonomy_by_field: dict[str, Any] = {}
    for column in NPIDataTaxonomy.__table__.columns:
        col_idx += 1
        if col_idx >= row_len:
            break
        if column.key not in ("npi", "checksum"):
            taxonomy_by_field[column.key] = provider_record[col_idx]
    if taxonomy_by_field and taxonomy_by_field not in provider_by_field["taxonomy_list"]:
        provider_by_field["taxonomy_list"].append(taxonomy_by_field)
    providers_by_identity[identity] = provider_by_field


def _accumulate_near_rows(ctx: _NearQueryContext, raw_page_rows: Sequence[Any]) -> list[dict[str, Any]]:
    ep = npi_endpoint()
    providers_by_identity: OrderedDict[tuple[int, str], dict[str, Any]] = OrderedDict()
    for provider_record in raw_page_rows:
        row_mapping = getattr(provider_record, "_mapping", None)
        if row_mapping is not None:
            geo_office.accumulate_near_mapping_row(
                providers_by_identity,
                dict(row_mapping),
                nearby_query=ctx.nearby_query,
                populate_row=ep._populate_near_provider_mapping,
                taxonomy_columns=NPIDataTaxonomy.__table__.columns,
            )
            continue
        _accumulate_near_positional_row(providers_by_identity, provider_record)
    return list(providers_by_identity.values())


def _format_near_json_response(
    inputs: _NearQueryInputs,
    provider_results: list[dict[str, Any]],
    *,
    adjusted_total: int | None,
    next_cursor: str | None,
    has_more: bool,
    imported_statements: Any,
    next_import_anchor_parts: Any,
) -> Any:
    if inputs.view_mode == "card":
        ep = npi_endpoint()
        provider_results = [ep._provider_card_from_mapping(provider_result) for provider_result in provider_results]
    if not inputs.is_pagination_requested:
        return response.json(provider_results, default=str)
    response_by_key: dict[str, Any] = {
        "items": provider_results,
        "total_count": int(adjusted_total) if adjusted_total is not None else None,
        "next_cursor": next_cursor,
        "has_more": bool(has_more),
        "result_identity": ["npi", "address_key"],
    }
    if imported_statements is not None:
        response_by_key["_custom_import_next_anchor"] = next_import_anchor_parts
    return response.json(response_by_key, default=str)


async def _hydrate_and_format_near_response(
    inputs: _NearQueryInputs,
    ctx: _NearQueryContext,
    raw_page_rows: Sequence[Any],
    total_count: int | None,
    counted_with: tuple[Any, ...],
    *,
    request_session: Any,
    import_context: Any,
    imported_statements: Any,
) -> Any:
    ep = npi_endpoint()
    all_provider_results = _accumulate_near_rows(ctx, raw_page_rows)
    adjusted_total = provider_autocomplete_sql.adjusted_nearby_total(total_count, len(all_provider_results))
    has_more = inputs.is_pagination_requested and len(all_provider_results) > inputs.limit
    provider_results = all_provider_results[: inputs.limit]
    office_hydration = await geo_office.prepare_near_office_page_hydration(
        provider_results,
        nearby=ctx.nearby_query,
        query_parameters_by_name=ctx.query_parameters_by_name,
        connection_factory=lambda: ep._provider_list_connection(ep.db, import_context, request_session),
        populate_row=ep._populate_near_provider_mapping,
        view_mode=inputs.view_mode,
        min_score=inputs.min_score,
        apply_statuses=lambda candidate_rows: ep._apply_location_statuses(
            candidate_rows, session=request_session, use_request_session=True
        ),
    )
    next_cursor, next_import_anchor_parts = geo_office.build_near_next_cursor(
        provider_results,
        has_more=has_more,
        use_office_identity=ctx.nearby_query.use_office_identity,
        is_imported=imported_statements is not None,
        cursor_state=(ctx.cursor_scope, inputs.include_total, adjusted_total, counted_with),
        encode_cursor=_encode_nearby_cursor,
    )
    geo_office.strip_near_cursor_and_office_fields(provider_results, ep._add_canonical_contact_fields_to_address)
    if inputs.view_mode != "card":
        provider_results = await geo_office.project_near_provider_network_metadata(
            provider_results,
            hydration_plan=office_hydration,
            project_metadata=ep._project_provider_network_metadata,
            session=request_session,
        )
    else:
        geo_office.strip_internal_geo_office_fields(provider_results)
    ep._redact_internal_address_fields(provider_results)
    return _format_near_json_response(
        inputs,
        provider_results,
        adjusted_total=adjusted_total,
        next_cursor=next_cursor,
        has_more=has_more,
        imported_statements=imported_statements,
        next_import_anchor_parts=next_import_anchor_parts,
    )


async def _execute_near_npi_in_session(
    inputs: _NearQueryInputs,
    active_session: Any,
    *,
    import_context: Any,
    prepare_cursor: Any,
    native_scope_preparer: Any,
) -> Any:
    code_resolution = await _resolve_near_filter_codes(inputs, active_session)
    if code_resolution[3] and import_context is None:
        return _empty_near_response(inputs)
    ctx = await _prepare_near_query_context(
        inputs,
        request_session=active_session,
        import_context=import_context,
        code_resolution=code_resolution,
    )
    active_import_context, imported_statements = await _prepare_near_imported_statements(
        inputs,
        ctx,
        request_session=active_session,
        import_context=import_context,
        prepare_cursor=prepare_cursor,
        native_scope_preparer=native_scope_preparer,
    )
    po_npi.apply_po_bbox_parameters(
        ctx.query_parameters_by_name, ctx.nearby_query, ctx.in_lat, ctx.in_long, inputs.radius
    )
    fetch_outcome = await _fetch_near_rows_and_total(
        inputs,
        ctx,
        request_session=active_session,
        import_context=active_import_context,
        imported_statements=imported_statements,
    )
    if not isinstance(fetch_outcome, tuple):
        return fetch_outcome
    raw_page_rows, total_count, counted_with = fetch_outcome
    return await _hydrate_and_format_near_response(
        inputs,
        ctx,
        raw_page_rows,
        total_count,
        counted_with,
        request_session=active_session,
        import_context=active_import_context,
        imported_statements=imported_statements,
    )


async def run_near_npi(
    request: Any,
    *,
    native_args: Any = None,
    import_context: Any = None,
    prepare_cursor: Any = None,
    native_scope_preparer: Any = None,
) -> Any:
    """Return providers near coordinates under optional taxonomy filters."""
    ep = npi_endpoint()
    request_session = _validate_near_import_args(
        request, native_args, import_context, prepare_cursor, native_scope_preparer
    )
    args = request.args if native_args is None else native_args
    ep.reject_include_telehealth_param(args, request=None if native_args is not None else request)
    inputs = _parse_near_request_args(request, args, import_context=import_context)
    snapshot_ctx = (
        ep.provider_geo_read_snapshot(ep.db, ep._runtime_db_schema())
        if import_context is None and ep.current_network_address_scope() is None
        else contextlib.nullcontext(request_session)
    )
    async with snapshot_ctx as active_session:
        return await _execute_near_npi_in_session(
            inputs,
            active_session,
            import_context=import_context,
            prepare_cursor=prepare_cursor,
            native_scope_preparer=native_scope_preparer,
        )
