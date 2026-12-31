# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Orchestration and response shaping for the list_providers endpoint."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import sanic.exceptions

from api.npi import npi_endpoint
from api.npi.list_providers_counts import bounded_count_rows, get_count
from api.npi.list_providers_query import get_results, get_sitemap_results
from api.npi.list_providers_request import (
    ListOfficeState,
    ListProvidersContext,
    parse_list_providers_context,
)


def _unresolved_code_filter_response(ctx: ListProvidersContext) -> Any:
    ep = npi_endpoint()
    if ctx.is_count_only and ctx.response_format in {"all", "full_taxonomy", "classification"}:
        return ep.response.json({"rows": {}}, default=str)
    if ctx.is_count_only:
        return ep.response.json({"rows": 0}, default=str)
    return ep.response.json(
        {
            "total": 0,
            "page": ctx.pagination.page,
            "limit": ctx.pagination.limit,
            "offset": ctx.pagination.offset,
            "total_source": "computed",
            "rows": [],
        },
        default=str,
    )


async def _handle_count_only_request(ctx: ListProvidersContext) -> Any:
    ep = npi_endpoint()
    try:
        count_result = await bounded_count_rows(ctx)
    except (TimeoutError, ep.DBAPIError) as exc:
        if ctx.import_context is not None or ctx.native_npis is not None:
            raise
        if isinstance(exc, ep.DBAPIError) and not ep._is_statement_timeout(exc):
            raise
        return ep.response.json(
            {"error": "count_timeout", "message": "The exact provider count exceeded its time limit."},
            status=503,
        )
    return ep.response.json({"rows": count_result}, default=str)


async def _count_with_timeout(ctx: ListProvidersContext, *, allow_inline_total: bool = True) -> int | None:
    ep = npi_endpoint()
    if not ctx.include_total:
        return None
    if ctx.import_context is not None or ctx.native_npis is not None:
        return await ctx.run_phone_query(lambda: get_count(ctx, ctx.filters_by_name))
    if allow_inline_total and ctx.inline_name_taxonomy_total:
        return None
    if ctx.broad_name_total_deferred:
        ep.logger.info(
            "Skipping broad NPI /all name-search total count; offset=%s limit=%s explicit_include_total=%s",
            ctx.pagination.offset,
            ctx.pagination.limit,
            ctx.include_total_raw is not None,
        )
        return None
    try:
        return await bounded_count_rows(ctx)
    except TimeoutError:
        ep.logger.warning(
            "NPI /all total count timed out; offset=%s limit=%s",
            ctx.pagination.offset,
            ctx.pagination.limit,
        )
        return None
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        ep.logger.warning(
            "NPI /all total count failed (%s); offset=%s limit=%s",
            exc,
            ctx.pagination.offset,
            ctx.pagination.limit,
        )
        return None


async def _dispatch_list_results(
    ctx: ListProvidersContext,
    office_state: ListOfficeState,
) -> tuple[list[dict[str, Any]], int | None, dict[int, dict[str, Any]]]:
    ep = npi_endpoint()
    summary_map: dict[int, dict[str, Any]] = {}
    if ctx.use_sitemap_fast_path:
        result_rows = await get_sitemap_results(ctx, ctx.start, ctx.limit, "Pharmacy")
        raw_total = None if not ctx.include_total else await _count_with_timeout(ctx)
        return result_rows, raw_total, summary_map
    if ctx.import_context is not None or ctx.native_npis is not None:
        raw_total = await _count_with_timeout(ctx) if ctx.import_context is None else None
        result_rows, inline_total, summary_map = await ctx.run_phone_query(
            lambda: get_results(ctx, ctx.start, ctx.limit, ctx.filters_by_name, office_state)
        )
        raw_total = inline_total if ctx.import_context is not None else raw_total
        if raw_total is None:
            raise RuntimeError(
                "custom-import provider count is required"
                if ctx.import_context
                else "native batch provider count is required"
            )
        return result_rows, raw_total, summary_map
    can_run_list_fallbacks = bool(ctx.active_parsed_q and not ctx.name_like_values)

    def _run_page_query() -> Any:
        return ep.provider_autocomplete_sql.collect_list_results_with_fallbacks(
            lambda page_start, page_limit, page_filters: get_results(
                ctx, page_start, page_limit, page_filters, office_state
            ),
            start=ctx.start,
            limit=ctx.limit,
            filters_by_name=ctx.filters_by_name,
            can_run_fallbacks=can_run_list_fallbacks,
        )

    if ep.current_network_address_scope() is not None or ctx.request_session is not None:
        raw_total = await _count_with_timeout(ctx)
        result_payload = await ctx.run_phone_query(_run_page_query)
    else:
        raw_total, result_payload = await ep.gather_reader_calls(
            ep.db,
            _count_with_timeout(ctx),
            ctx.run_phone_query(_run_page_query),
        )
    result_rows, inline_total, summary_map = result_payload
    if inline_total is not None:
        raw_total = inline_total
    elif ctx.inline_name_taxonomy_total:
        raw_total = await _count_with_timeout(ctx, allow_inline_total=False)
    if raw_total is not None and raw_total < len(result_rows):
        raw_total = len(result_rows)
    return result_rows, raw_total, summary_map


async def _attach_list_enrichment_summaries(
    ctx: ListProvidersContext,
    result_rows: list[dict[str, Any]],
    summary_map: dict[int, dict[str, Any]],
) -> None:
    ep = npi_endpoint()
    if ctx.view_mode != "card" and ctx.use_sitemap_fast_path:
        try:
            summary_map = await ep._fetch_provider_enrichment_summary_map(
                [provider_entry.get("npi") for provider_entry in result_rows if isinstance(provider_entry, dict)],
                include_chain=ctx.include_chain_enrichment,
                session=ctx.request_session,
            )
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as exc:
            ep.logger.debug("Provider enrichment summary fetch failed: %s", exc)
    if not summary_map:
        return
    for provider_entry in result_rows:
        if not isinstance(provider_entry, dict):
            continue
        npi_value = provider_entry.get("npi")
        if npi_value is None:
            continue
        summary = summary_map.get(int(npi_value))
        if summary:
            provider_entry["provider_enrichment_summary"] = (
                ep._without_uncounted_postal_addresses(summary) if ctx.minimum else summary
            )


async def _finalize_list_response_rows(
    ctx: ListProvidersContext,
    result_rows: list[dict[str, Any]],
    summary_map: dict[int, dict[str, Any]],
    office_state: ListOfficeState,
) -> list[dict[str, Any]]:
    ep = npi_endpoint()
    if ctx.is_pharmacy_sitemap_request and not ctx.use_sitemap_fast_path:
        result_rows = ep._project_sitemap_provider_rows(result_rows)
    await _attach_list_enrichment_summaries(ctx, result_rows, summary_map)
    if ctx.view_mode != "card":
        project_options_by_name: dict[str, Any] = {
            "session": ctx.request_session,
            "include_sources": ctx.include_sources,
            "include_evidence": ctx.include_evidence,
            **(
                {"merged_address_keys_by_office": office_state.merged_keys_by_office}
                if office_state.merged_keys_by_office
                else {}
            ),
        }
        result_rows = await ep.office_promotion.project_with_promoted_bindings(
            result_rows,
            project_fn=ep._project_provider_network_metadata,
            project_options_by_name=project_options_by_name,
            promoted_members=office_state.promoted_members_by_office,
            promoted_locations=office_state.promoted_locations_by_office,
        )
    if ctx.view_mode != "card" and (ctx.include_sources or ctx.include_evidence):
        source_detail_entries = list(result_rows)
        source_detail_entries.extend(
            location
            for provider_entry in result_rows
            if isinstance(provider_entry, dict)
            for location in (provider_entry.get("address_list") or [])
            if isinstance(location, dict)
        )
        await ep._attach_list_address_source_details(
            source_detail_entries,
            office_state.merged_keys_by_office,
            include_sources=ctx.include_sources,
            include_role_evidence=ctx.include_evidence,
            session=ctx.request_session,
        )
    _strip_internal_list_fields(ctx, result_rows)
    if ctx.view_mode == "card":
        return [
            ep._provider_card_from_mapping(provider_entry)
            for provider_entry in result_rows
            if isinstance(provider_entry, Mapping)
        ]
    return result_rows


def _strip_internal_list_fields(ctx: ListProvidersContext, result_rows: list[dict[str, Any]]) -> None:
    if not ctx.include_evidence:
        for provider_entry in result_rows:
            if not isinstance(provider_entry, dict):
                continue
            provider_entry.pop("source_record_ids", None)
            for location in provider_entry.get("address_list") or []:
                if isinstance(location, dict):
                    location.pop("source_record_ids", None)
    for provider_entry in result_rows:
        if not isinstance(provider_entry, dict):
            continue
        public_locations = [provider_entry]
        public_locations.extend(
            location for location in (provider_entry.get("address_list") or []) if isinstance(location, dict)
        )
        for location in public_locations:
            location.pop("_base_row_identities", None)
            if not (ctx.include_sources or ctx.include_evidence):
                location.pop("location_key", None)
            if not ctx.include_evidence:
                location.pop("inferred_npi", None)


def _build_list_response_map(
    ctx: ListProvidersContext,
    result_rows: list[dict[str, Any]],
    raw_total: int | None,
) -> dict[str, Any]:
    if ctx.include_total and raw_total is not None:
        total = int(raw_total)
        total_source = "computed"
    elif ctx.include_total:
        total = ctx.pagination.offset + len(result_rows)
        total_source = "estimated_timeout_floor"
    else:
        total = ctx.pagination.offset + len(result_rows)
        total_source = "estimated_page_floor"
    response_map: dict[str, Any] = {
        "total": total,
        "page": ctx.pagination.page,
        "limit": ctx.pagination.limit,
        "offset": ctx.pagination.offset,
        "rows": result_rows,
        "total_source": total_source,
    }
    if ctx.requested_procedure_codes or ctx.requested_medication_codes:
        response_map["query"] = {
            "year": ctx.filter_year,
            "year_source": ctx.filter_year_source,
            "input_procedure_codes": ctx.requested_procedure_codes or None,
            "procedure_code_system": ctx.procedure_code_system,
            "resolved_procedure_codes": ctx.procedure_internal_codes,
            "procedure_matched_via": ctx.procedure_match_via,
            "input_medication_codes": ctx.requested_medication_codes or None,
            "medication_code_system": ctx.medication_code_system,
            "resolved_medication_codes": ctx.medication_internal_codes,
            "medication_matched_via": ctx.medication_match_via,
        }
    return response_map


async def run_list_providers(
    request: Any,
    *,
    native_args: Any = None,
    import_context: Any = None,
    native_npis: Any = None,
    native_scope_preparer: Any = None,
    session: Any = None,
) -> Any:
    """Search, count, or page through public NPI provider records."""
    ctx = await parse_list_providers_context(
        request,
        native_args=native_args,
        import_context=import_context,
        native_npis=native_npis,
        native_scope_preparer=native_scope_preparer,
        session=session,
    )
    if (
        ctx.import_context is None
        and ctx.native_npis is None
        and (ctx.procedure_filter_unresolved or ctx.medication_filter_unresolved)
    ):
        return _unresolved_code_filter_response(ctx)
    if ctx.is_count_only:
        return await _handle_count_only_request(ctx)
    office_state = ListOfficeState()
    result_rows, raw_total, summary_map = await _dispatch_list_results(ctx, office_state)
    finalized_rows = await _finalize_list_response_rows(ctx, result_rows, summary_map, office_state)
    response_map = _build_list_response_map(ctx, finalized_rows, raw_total)
    return npi_endpoint().response.json(response_map, default=str)
