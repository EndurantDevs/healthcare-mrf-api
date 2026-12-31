# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-procedure search across manifests, snapshots, networks, and releases."""

from __future__ import annotations

import asyncio
import os
from collections.abc import (
    Awaitable,
    Callable,
    Mapping,
)
from contextlib import nullcontext
from dataclasses import dataclass
from typing import Any

from api.address_source_filter import parse_min_address_sources
from api.endpoint.pagination import PaginationParams
from api.network_address_scope import current_network_address_scope
from api.plan_release_serving import (
    PlanReleaseServingSelection,
    PlanReleaseSnapshotBinding,
    annotate_plan_release_response,
    binding_query_args,
    has_conflicting_release_selectors,
    prepare_plan_release_bindings,
    resolve_plan_release_serving,
)
from api.provider_service_source_policy import admitted_plan_release_bindings
from api.ptg2_candidate_audit import candidate_audit_access_from_args
from api.ptg2_code_context import _resolve_ptg2_code_search_context
from api.ptg2_code_filters import _ptg2_code_query_fields
from api.ptg2_response import (
    _catalog_key,
    _include_ptg2_sources,
    _price_response_fields,
    _shape_ptg2_response,
)
from api.ptg2_serving_utils import _price_filter_clauses
from api.ptg2_snapshot import (
    current_network_snapshots_for_plan,
    resolve_current_ptg2_snapshot_id,
)
from api.ptg2_tables import read_serving_tables
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import v4_graph_request_scope
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import (
    _PTG2_MULTI_NETWORK_CONCURRENCY_DEFAULT,
    _PTG2_MULTI_NETWORK_CONCURRENCY_ENV,
    PTG2_MODE_EXACT_SOURCE,
    normalize_ptg2_mode,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.graph_location.matches import _provider_sets_for_npi
from api.ptg_serving.hydration.enrichment import _enriched_provider_rows_for_npis
from api.ptg_serving.hydration.prices import _prices_for_price_sets
from api.ptg_serving.hydration.rate_merging import (
    _manifest_provider_procedure_fields,
    _manifest_provider_source_fields,
)
from api.ptg_serving.manifests.forward_pages import (
    _exact_source_rate_fields,
    _VersionThreeReverseQuery,
)
from api.ptg_serving.manifests.reverse import (
    _version_three_filtered_reverse_selection,
    _version_three_reverse_selection,
)
from api.ptg_serving.manifests.scope import (
    _hydrate_provider_set_network_names,
    _require_strict_shared_v3,
)
from api.ptg_serving.search.manifest_response import (
    _compact_item_from_row,
    _hide_source_artifact_key_unless_requested,
    _item_source_provenance,
    _logical_source_key,
    _plan_release_no_match_response,
    _plan_release_response_or_no_match,
    _procedure_details_for_rows,
    _ptg2_source_provenance_for_rows,
)
from db.connection import db as sa_db


def _ptg2_manifest_provider_procedure_item(
    *,
    npi: int,
    serving_data: dict[str, Any],
    prices: list[dict[str, Any]],
    procedure_detail: dict[str, Any],
    provider_context: Mapping[str, Any] | None,
    args: dict[str, Any],
) -> dict[str, Any]:
    """Shape one provider and negotiated-price match into an API result item."""
    reported_code = serving_data.get("reported_code")
    reported_system = serving_data.get("reported_code_system")
    is_exact_source_mode = normalize_ptg2_mode(args.get("mode")) == PTG2_MODE_EXACT_SOURCE
    source_procedure_name = serving_data.get("source_procedure_name")
    source_procedure_description = serving_data.get("source_procedure_description")
    exact_source_fields = _exact_source_rate_fields(
        reported_code_system=reported_system,
        reported_code=reported_code,
        negotiation_arrangement=serving_data.get("negotiation_arrangement"),
        billing_code_type_version=serving_data.get("billing_code_type_version"),
        source_name=source_procedure_name,
        source_description=source_procedure_description,
        network_names=serving_data.get("network_names"),
        price_response_fields=_price_response_fields(prices),
    )
    provider_item_by_field = dict(provider_context or {})
    provider_item_by_field.update(
        {
            **_manifest_provider_procedure_fields(
                serving_data,
                procedure_detail,
                npi=npi,
                is_exact_source_mode=is_exact_source_mode,
            ),
            **exact_source_fields,
            **_manifest_provider_source_fields(serving_data, args),
        }
    )
    return _compact_item_from_row(provider_item_by_field, args)


@dataclass(frozen=True)
class _ProviderProcedureRequest:
    """Raw public inputs for one provider reverse-index search."""

    npi: int
    args: dict[str, Any]
    pagination: Any
    snapshot_id: str
    serving_tables: PTG2ServingTables


@dataclass(frozen=True)
class _ProviderProcedureSearch:
    """Normalized exact search inputs after code and price resolution."""

    request: _ProviderProcedureRequest
    provider_set_ids: tuple[str, ...]
    requested_plan: str
    code_value: str
    q_text: str
    market_type: str
    code_context: Any
    price_filter_values_by_field: dict[str, Any]
    has_price_filter: bool
    requested_limit: int
    requested_offset: int
    sentinel_limit: int


@dataclass(frozen=True)
class _ProviderProcedureRows:
    """Exact reverse rows and pagination evidence before response shaping."""

    serving_rows: list[dict[str, Any]]
    prices_by_price_set: Mapping[str, Any]
    exact_total: int | None
    observed_total_lower_bound: int


@dataclass(frozen=True)
class _ProviderProcedureItemContext:
    """Request-scoped enrichment used to shape selected procedure rows."""

    source_provenance_by_key: Mapping[int, Any]
    procedure_details: Mapping[tuple[str, str], dict[str, Any]]
    provider_context: Mapping[str, Any]
    item_args_by_name: dict[str, Any]


@dataclass(frozen=True)
class _ProviderProcedurePage:
    """One bounded response page with exact or lower-bound totals."""

    response_items: list[dict[str, Any]]
    total: int
    has_more: bool
    is_total_exact: bool
    total_lower_bound: int


async def _provider_procedure_search(
    session,
    request: _ProviderProcedureRequest,
    provider_set_ids: tuple[str, ...],
) -> _ProviderProcedureSearch:
    """Normalize one provider procedure request without reading rate rows."""

    args = request.args
    requested_plan = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    code_value = str(args.get("code") or args.get("reported_code") or "").strip()
    q_text = str(args.get("q") or args.get("service_name") or "").strip().lower()
    market_type = str(args.get("plan_market_type") or "").strip().lower()
    code_context = await serving_override("_resolve_ptg2_code_search_context", _resolve_ptg2_code_search_context)(
        session,
        code=code_value,
        code_system=args.get("code_system"),
    )
    price_filter_params_by_name: dict[str, Any] = {}
    price_filter_values_by_field = _price_filter_clauses(
        args,
        price_filter_params_by_name,
    )[1]
    requested_limit = max(
        int(getattr(request.pagination, "limit", 25) or 25),
        1,
    )
    requested_offset = max(
        int(getattr(request.pagination, "offset", 0) or 0),
        0,
    )
    return _ProviderProcedureSearch(
        request=request,
        provider_set_ids=provider_set_ids,
        requested_plan=requested_plan,
        code_value=code_value,
        q_text=q_text,
        market_type=market_type,
        code_context=code_context,
        price_filter_values_by_field=price_filter_values_by_field,
        has_price_filter=bool(price_filter_values_by_field),
        requested_limit=requested_limit,
        requested_offset=requested_offset,
        sentinel_limit=requested_limit + 1,
    )


def _provider_procedure_reverse_query(
    search: _ProviderProcedureSearch,
) -> _VersionThreeReverseQuery:
    """Bind normalized inputs to one exact bounded reverse query."""

    request = search.request
    return _VersionThreeReverseQuery(
        provider_set_ids=search.provider_set_ids,
        requested_plan=search.requested_plan,
        code_value=search.code_value,
        code_system=request.args.get("code_system"),
        q_text=search.q_text,
        code_context=search.code_context,
        source_trace_set_hash=None,
        network_names=request.serving_tables.network_names or [],
        limit=None if search.has_price_filter else search.sentinel_limit,
        offset=0 if search.has_price_filter else search.requested_offset,
        apply_window=not search.has_price_filter,
        plan_market_type=search.market_type,
    )


async def _unfiltered_provider_procedure_rows(
    session,
    search: _ProviderProcedureSearch,
    reverse_query: _VersionThreeReverseQuery,
) -> _ProviderProcedureRows:
    """Read one sentinel page and hydrate its selected dense price sets."""

    reverse_selection = await serving_override("_version_three_reverse_selection", _version_three_reverse_selection)(
        session,
        search.request.serving_tables,
        reverse_query,
    )
    serving_rows = list(reverse_selection.rows)
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    price_key_by_set_id: dict[str, int] = {}
    price_set_ids: list[str] = []
    for serving_row in serving_rows:
        price_set_id = manifest_id_fn(serving_row.get("price_set_global_id_128"))
        price_set_ids.append(price_set_id)
        if (price_key := serving_row.get("price_key")) is not None and price_set_id:
            price_key_by_set_id[price_set_id] = int(price_key)
    prices_by_price_set = await serving_override("_prices_for_price_sets", _prices_for_price_sets)(
        session,
        search.request.serving_tables,
        price_set_ids,
        price_key_by_set_id=price_key_by_set_id,
    )
    return _ProviderProcedureRows(
        serving_rows=serving_rows,
        prices_by_price_set=prices_by_price_set,
        exact_total=reverse_selection.total_row_count,
        observed_total_lower_bound=(search.requested_offset + len(serving_rows)),
    )


async def _provider_procedure_rows(
    session,
    search: _ProviderProcedureSearch,
) -> _ProviderProcedureRows:
    """Select filtered or sentinel reverse rows with equivalent totals."""

    reverse_query = _provider_procedure_reverse_query(search)
    if not search.has_price_filter:
        return await _unfiltered_provider_procedure_rows(
            session,
            search,
            reverse_query,
        )
    filtered_selection = await serving_override(
        "_version_three_filtered_reverse_selection", _version_three_filtered_reverse_selection
    )(
        session,
        search.request.serving_tables,
        reverse_query,
        search.request.args,
        offset=search.requested_offset,
        limit=search.sentinel_limit,
    )
    return _ProviderProcedureRows(
        serving_rows=list(filtered_selection.rows),
        prices_by_price_set=dict(filtered_selection.prices_by_price_set),
        exact_total=filtered_selection.total_row_count,
        observed_total_lower_bound=filtered_selection.matched_rows_seen,
    )


async def _provider_procedure_item_context(
    session,
    search: _ProviderProcedureSearch,
    procedure_rows: _ProviderProcedureRows,
) -> _ProviderProcedureItemContext:
    """Load source, procedure, and provider enrichment for selected rows."""

    request = search.request
    await serving_override("_hydrate_provider_set_network_names", _hydrate_provider_set_network_names)(
        session,
        request.serving_tables,
        procedure_rows.serving_rows,
    )
    source_provenance_by_key = (
        await serving_override("_ptg2_source_provenance_for_rows", _ptg2_source_provenance_for_rows)(
            session,
            request.serving_tables,
            procedure_rows.serving_rows,
            **(
                {"candidate_audit_access": candidate_audit_access_from_args(request.args)}
                if getattr(request.serving_tables, "physical_binding", None) is not None
                else {}
            ),
        )
        if _include_ptg2_sources(request.args)
        else {}
    )
    procedure_details = await serving_override("_procedure_details_for_rows", _procedure_details_for_rows)(
        session,
        procedure_rows.serving_rows,
    )
    provider_context_rows = await serving_override(
        "_enriched_provider_rows_for_npis", _enriched_provider_rows_for_npis
    )(
        session,
        npis=[request.npi],
        limit=1,
        plan_id=search.requested_plan or None,
        snapshot_id=request.snapshot_id,
        source_key=request.args.get("source_key") or None,
        **(
            {"min_address_sources": parse_min_address_sources(request.args)}
            if parse_min_address_sources(request.args)
            else {}
        ),
    )
    return _ProviderProcedureItemContext(
        source_provenance_by_key=source_provenance_by_key,
        procedure_details=procedure_details,
        provider_context=(provider_context_rows[0] if provider_context_rows else {"npi": request.npi}),
        item_args_by_name={
            **request.args,
            "snapshot_id": request.snapshot_id,
            "source_key": _logical_source_key(
                request.serving_tables,
                request.args,
            ),
        },
    )


def _provider_procedure_item(
    search: _ProviderProcedureSearch,
    procedure_rows: _ProviderProcedureRows,
    item_context: _ProviderProcedureItemContext,
    serving_row: Mapping[str, Any],
    *,
    manifest_id_fn: Any = None,
    procedure_item_fn: Any = None,
) -> dict[str, Any]:
    """Shape one exact provider procedure occurrence."""

    resolved_manifest_id_fn = (
        manifest_id_fn if manifest_id_fn is not None else serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    )
    resolved_procedure_item_fn = (
        procedure_item_fn
        if procedure_item_fn is not None
        else serving_override("_ptg2_manifest_provider_procedure_item", _ptg2_manifest_provider_procedure_item)
    )
    price_set_id = resolved_manifest_id_fn(serving_row.get("price_set_global_id_128"))
    catalog_key = _catalog_key(
        serving_row.get("reported_code_system"),
        serving_row.get("reported_code"),
    ) or ("", "")
    source_provenance = item_context.source_provenance_by_key.get(int(serving_row["source_key"]))
    serving_row_with_trace_by_field = {
        **serving_row,
        **(
            _item_source_provenance(source_provenance)
            if source_provenance is not None
            else {"source_artifact_key": int(serving_row["source_key"])}
        ),
    }
    return resolved_procedure_item_fn(
        npi=search.request.npi,
        serving_data=serving_row_with_trace_by_field,
        prices=procedure_rows.prices_by_price_set.get(price_set_id, []),
        procedure_detail=item_context.procedure_details.get(catalog_key, {}),
        provider_context=item_context.provider_context,
        args=item_context.item_args_by_name,
    )


def _provider_procedure_page(
    search: _ProviderProcedureSearch,
    procedure_rows: _ProviderProcedureRows,
    response_items: list[dict[str, Any]],
) -> _ProviderProcedurePage:
    """Apply the sentinel page and retain exact or lower-bound totals."""

    has_more = len(response_items) > search.requested_limit
    response_items = response_items[: search.requested_limit]
    is_total_exact = procedure_rows.exact_total is not None
    total_lower_bound = (
        int(procedure_rows.exact_total)
        if is_total_exact
        else max(
            procedure_rows.observed_total_lower_bound,
            search.requested_offset + len(response_items),
        )
    )
    _hide_source_artifact_key_unless_requested(
        response_items,
        search.request.args,
    )
    return _ProviderProcedurePage(
        response_items=response_items,
        total=(int(procedure_rows.exact_total) if is_total_exact else total_lower_bound),
        has_more=has_more,
        is_total_exact=is_total_exact,
        total_lower_bound=total_lower_bound,
    )


def _provider_procedure_query_fields(
    request: _ProviderProcedureRequest,
    search: _ProviderProcedureSearch | None,
    *,
    status: str | None,
) -> dict[str, Any]:
    """Return the compatible public query echo for one reverse search."""

    args = request.args
    query_fields_by_name = {
        "npi": request.npi,
        "plan_id": args.get("plan_id") or None,
        "plan_external_id": args.get("plan_external_id") or None,
        "plan_market_type": (
            search.market_type if search is not None else str(args.get("plan_market_type") or "").strip().lower()
        )
        or None,
        "source_key": args.get("source_key") or None,
        "snapshot_id": request.snapshot_id,
        "mode": normalize_ptg2_mode(args.get("mode")),
        "code": (search.code_value if search is not None else args.get("code") or args.get("reported_code")) or None,
        "code_system": args.get("code_system") or None,
        "q": (search.q_text if search is not None else args.get("q") or args.get("service_name")) or None,
        "source": "ptg2_db",
        "serving_table": None,
        "provider_reverse_index": True,
        "status": status,
    }
    if search is not None:
        query_fields_by_name["price_filter"] = search.price_filter_values_by_field or None
        query_fields_by_name.update(_ptg2_code_query_fields(search.code_context, args))
    return query_fields_by_name


def _shape_provider_procedure_response(
    request: _ProviderProcedureRequest,
    page: _ProviderProcedurePage,
    search: _ProviderProcedureSearch | None,
) -> dict[str, Any]:
    """Shape one compatible provider-procedure response envelope."""

    pagination = request.pagination
    return serving_override("_shape_ptg2_response", _shape_ptg2_response)(
        {
            "items": page.response_items,
            "pagination": {
                "total": page.total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": ((pagination.offset // pagination.limit) + 1 if pagination.limit else 1),
                "has_more": page.has_more,
                "total_is_exact": page.is_total_exact,
                "total_lower_bound": page.total_lower_bound,
            },
            "query": _provider_procedure_query_fields(
                request,
                search,
                status=None if page.total else "no_match",
            ),
        },
        request.args,
    )


async def _search_ptg2_manifest_provider_procedures(
    session,
    npi: int,
    args: dict[str, Any],
    pagination,
    *,
    snapshot_id: str,
    serving_tables: PTG2ServingTables,
) -> dict[str, Any] | None:
    """Search strict shared V3 procedures and prices for one provider NPI."""

    request = _ProviderProcedureRequest(
        npi=npi,
        args=args,
        pagination=pagination,
        snapshot_id=snapshot_id,
        serving_tables=serving_tables,
    )
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(request.serving_tables)
    provider_set_ids = await serving_override("_provider_sets_for_npi", _provider_sets_for_npi)(
        session, request.serving_tables, request.npi
    )
    if not provider_set_ids:
        return _shape_provider_procedure_response(
            request,
            _ProviderProcedurePage(
                response_items=[],
                total=0,
                has_more=False,
                is_total_exact=True,
                total_lower_bound=0,
            ),
            None,
        )
    search = await _provider_procedure_search(session, request, tuple(provider_set_ids))
    procedure_rows = await _provider_procedure_rows(session, search)
    item_context = await _provider_procedure_item_context(session, search, procedure_rows)
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    procedure_item_fn = serving_override(
        "_ptg2_manifest_provider_procedure_item", _ptg2_manifest_provider_procedure_item
    )
    response_items = [
        _provider_procedure_item(
            search,
            procedure_rows,
            item_context,
            serving_row,
            manifest_id_fn=manifest_id_fn,
            procedure_item_fn=procedure_item_fn,
        )
        for serving_row in procedure_rows.serving_rows
    ]
    return _shape_provider_procedure_response(
        request,
        _provider_procedure_page(search, procedure_rows, response_items),
        search,
    )


async def _search_ptg2_provider_procedures_snapshot(
    session,
    npi: int,
    args: dict[str, Any],
    pagination,
    *,
    snapshot_id: str,
    serving_tables: PTG2ServingTables | None = None,
) -> dict[str, Any] | None:
    """Search one explicitly selected snapshot for a provider's procedures."""
    serving_tables = await serving_override("read_serving_tables", read_serving_tables)(
        session,
        snapshot_id,
        serving_tables=serving_tables,
        candidate_audit_access=candidate_audit_access_from_args(args),
    )
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    resolved_args_by_name = dict(args)
    if serving_tables.source_key and not resolved_args_by_name.get("source_key"):
        resolved_args_by_name["source_key"] = serving_tables.source_key
    scope = v4_graph_request_scope if serving_tables.uses_v4_graph else nullcontext
    with scope():
        return await serving_override(
            "_search_ptg2_manifest_provider_procedures", _search_ptg2_manifest_provider_procedures
        )(
            session,
            npi,
            resolved_args_by_name,
            pagination,
            snapshot_id=snapshot_id,
            serving_tables=serving_tables,
        )


def _provider_procedure_sort_key(item: Mapping[str, Any]) -> tuple[Any, ...]:
    """Order a merged reverse lookup consistently with single-snapshot readers."""
    return (
        str(item.get("reported_code_system") or item.get("billing_code_type") or ""),
        str(item.get("reported_code") or item.get("billing_code") or ""),
        -int(item.get("provider_count") or 0),
        str(item.get("provider_set_hash") or ""),
        str(item.get("price_set_hash") or ""),
        str(item.get("network") or ""),
    )


def _ptg2_multi_network_concurrency() -> int:
    try:
        configured = int(
            os.getenv(
                _PTG2_MULTI_NETWORK_CONCURRENCY_ENV,
                _PTG2_MULTI_NETWORK_CONCURRENCY_DEFAULT,
            )
        )
    except TypeError, ValueError:
        configured = _PTG2_MULTI_NETWORK_CONCURRENCY_DEFAULT
    return max(1, min(configured, 32))


async def _gather_ptg2_network_reads(
    network_snapshots: list[tuple[str, str]],
    network_reader: Callable[[str, str], Awaitable[Any]],
) -> list[Any]:
    """Run immutable network reads concurrently without sharing a DB session."""
    semaphore = asyncio.Semaphore(_ptg2_multi_network_concurrency())

    async def run_bounded(source_key: str, snapshot_id: str):
        """Run one reader after obtaining a bounded concurrency slot."""
        async with semaphore:
            return await network_reader(source_key, snapshot_id)

    return list(
        await asyncio.gather(*(run_bounded(source_key, snapshot_id) for source_key, snapshot_id in network_snapshots))
    )


async def _search_provider_procedures_network(
    source_key: str,
    snapshot_id: str,
    npi: int,
    args: dict[str, Any],
    pagination,
    *,
    serving_tables: PTG2ServingTables | None = None,
    session=None,
) -> tuple[str, str, dict[str, Any] | None]:
    if session is not None:
        response = await serving_override(
            "_search_ptg2_provider_procedures_snapshot", _search_ptg2_provider_procedures_snapshot
        )(session, npi, args, pagination, snapshot_id=snapshot_id, serving_tables=serving_tables)
        return source_key, snapshot_id, response
    async with serving_override("sa_db", sa_db).reader_session(independent=True) as network_session:
        response = await serving_override(
            "_search_ptg2_provider_procedures_snapshot", _search_ptg2_provider_procedures_snapshot
        )(
            network_session,
            npi,
            args,
            pagination,
            snapshot_id=snapshot_id,
            serving_tables=serving_tables,
        )
    return source_key, snapshot_id, response


def _multi_provider_procedure_page(
    combined_items: list[dict[str, Any]],
    *,
    total_lower_bound: int,
    is_total_exact: bool,
    pagination: Any,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    combined_items.sort(key=_provider_procedure_sort_key)
    start = max(int(pagination.offset), 0)
    end = start + max(int(pagination.limit), 0)
    page_items = combined_items[start:end]
    has_more = len(combined_items) > end
    total_lower_bound = max(
        total_lower_bound,
        start + len(page_items) + int(has_more),
    )
    return page_items, {
        "total": total_lower_bound,
        "limit": pagination.limit,
        "offset": pagination.offset,
        "page": (pagination.offset // pagination.limit) + 1 if pagination.limit else 1,
        "has_more": has_more,
        "total_is_exact": is_total_exact,
        "total_lower_bound": total_lower_bound,
    }


def _shape_multi_provider_procedure_response(
    network_responses: list[tuple[str, str, dict[str, Any] | None]],
    network_snapshots: list[tuple[str, str]],
    args: dict[str, Any],
    pagination,
) -> dict[str, Any] | None:
    """Merge per-network procedure responses into one paginated API response."""
    combined_items: list[dict[str, Any]] = []
    matched_networks: list[dict[str, str]] = []
    total_lower_bound = 0
    is_combined_total_exact = True
    base_query_by_field: dict[str, Any] | None = None
    for source_key, snapshot_id, network_response_by_field in network_responses:
        if not network_response_by_field:
            continue
        if base_query_by_field is None:
            base_query_by_field = dict(network_response_by_field.get("query") or {})
        network_pagination = network_response_by_field.get("pagination") or {}
        raw_lower_bound = network_pagination.get("total_lower_bound")
        total_lower_bound += int(
            raw_lower_bound if raw_lower_bound is not None else network_pagination.get("total") or 0
        )
        is_combined_total_exact = is_combined_total_exact and network_pagination.get("total_is_exact") is True
        network_items = network_response_by_field.get("items") or []
        if network_items:
            matched_networks.append({"source_key": source_key, "snapshot_id": snapshot_id})
        for network_procedure in network_items:
            tagged_procedure_by_field = dict(network_procedure)
            tagged_procedure_by_field.setdefault("network", source_key)
            combined_items.append(tagged_procedure_by_field)
    if base_query_by_field is None:
        return None
    page_items, pagination_by_field = _multi_provider_procedure_page(
        combined_items,
        total_lower_bound=total_lower_bound,
        is_total_exact=is_combined_total_exact,
        pagination=pagination,
    )
    base_query_by_field.update(
        source_key=None,
        snapshot_id=None,
        snapshots=[snapshot_id for _, snapshot_id in network_snapshots],
        networks=matched_networks,
        combined=True,
    )
    return serving_override("_shape_ptg2_response", _shape_ptg2_response)(
        {
            "items": page_items,
            "pagination": pagination_by_field,
            "query": base_query_by_field,
        },
        args,
    )


async def _search_multi_ptg2_provider_procedures(
    session,
    npi: int,
    network_snapshots: list[tuple[str, str]],
    args: dict[str, Any],
    pagination,
    *,
    release_selection: PlanReleaseServingSelection | None = None,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> dict[str, Any] | None:
    """Combine one provider's priced procedures across every plan network."""
    fetch_count = max(1, int(pagination.offset) + int(pagination.limit) + 1)
    sub_pagination = PaginationParams(page=1, limit=fetch_count, offset=0, source="page")

    bindings = contributing_bindings
    if bindings is None:
        bindings = release_selection.in_network_bindings if release_selection is not None else ()
    binding_by_network = {(binding.source_key, binding.snapshot_id): binding for binding in bindings}

    address_scope_fn = serving_override("current_network_address_scope", current_network_address_scope)
    search_network_fn = serving_override("_search_provider_procedures_network", _search_provider_procedures_network)

    async def read_network(source_key: str, snapshot_id: str):
        """Keep managed reads on their pinned session and legacy reads independent."""
        network_args = args
        if release_selection is not None:
            binding = binding_by_network.get((source_key, snapshot_id))
            if binding is None:
                return source_key, snapshot_id, None
            network_args = binding_query_args(args, binding)
        serving_tables = (
            release_selection.serving_tables_for_snapshot(snapshot_id) if release_selection is not None else None
        )
        session_kwargs = {"session": session} if address_scope_fn() is not None else {}
        return await search_network_fn(
            source_key, snapshot_id, npi, network_args, sub_pagination, serving_tables=serving_tables, **session_kwargs
        )

    if address_scope_fn() is not None:
        network_responses = [
            await read_network(source_key, snapshot_id) for source_key, snapshot_id in network_snapshots
        ]
    else:
        network_responses = await serving_override("_gather_ptg2_network_reads", _gather_ptg2_network_reads)(
            network_snapshots, read_network
        )
    response = _shape_multi_provider_procedure_response(network_responses, network_snapshots, args, pagination)
    if release_selection is not None:
        return annotate_plan_release_response(response, release_selection, contributing_bindings=contributing_bindings)
    return response


async def _search_plan_release_provider_procedures(
    session,
    npi: int,
    args: dict[str, Any],
    pagination,
    release_selection: PlanReleaseServingSelection,
) -> dict[str, Any]:
    release_bindings = await serving_override("admitted_plan_release_bindings", admitted_plan_release_bindings)(
        session, release_selection
    )
    release_selection = await prepare_plan_release_bindings(session, release_selection, release_bindings)
    if not release_bindings:
        return _plan_release_no_match_response(
            release_selection, args, pagination, npi=npi, contributing_bindings=release_bindings
        )
    network_snapshots = [(binding.source_key, binding.snapshot_id) for binding in release_bindings]
    if len(release_bindings) > 1:
        response_by_field = await serving_override(
            "_search_multi_ptg2_provider_procedures", _search_multi_ptg2_provider_procedures
        )(
            session,
            npi,
            network_snapshots,
            args,
            pagination,
            release_selection=release_selection,
            **(
                {"contributing_bindings": release_bindings}
                if serving_override("current_network_address_scope", current_network_address_scope)() is not None
                else {}
            ),
        )
    else:
        binding = release_bindings[0]
        response_by_field = await serving_override(
            "_search_ptg2_provider_procedures_snapshot", _search_ptg2_provider_procedures_snapshot
        )(
            session,
            npi,
            binding_query_args(args, binding),
            pagination,
            snapshot_id=binding.snapshot_id,
            serving_tables=release_selection.serving_tables_for_snapshot(binding.snapshot_id),
        )
    return _plan_release_response_or_no_match(
        response_by_field,
        release_selection,
        args,
        pagination,
        npi=npi,
        contributing_bindings=release_bindings,
    )


async def search_ptg2_provider_procedures(
    session,
    npi: int,
    args: dict[str, Any],
    pagination,
) -> dict[str, Any] | None:
    """Search one or every plan-network snapshot for a provider's procedures."""
    requested_release_id = str(args.get("plan_release_id") or "").strip()
    if requested_release_id:
        if has_conflicting_release_selectors(args):
            return None
        release_selection = await serving_override("resolve_plan_release_serving", resolve_plan_release_serving)(
            session, requested_release_id
        )
        if release_selection is None:
            return None
        return await serving_override(
            "_search_plan_release_provider_procedures", _search_plan_release_provider_procedures
        )(session, npi, args, pagination, release_selection)
    explicit_snapshot = str(args.get("snapshot_id") or "").strip()
    explicit_source = str(args.get("source_key") or "").strip()
    plan_scoped = bool(str(args.get("plan_id") or args.get("plan_external_id") or "").strip())
    if plan_scoped and not explicit_snapshot and not explicit_source:
        network_snapshots = await serving_override(
            "current_network_snapshots_for_plan", current_network_snapshots_for_plan
        )(session, args)
        if len(network_snapshots) > 1:
            return await serving_override(
                "_search_multi_ptg2_provider_procedures", _search_multi_ptg2_provider_procedures
            )(session, npi, network_snapshots, args, pagination)
        if len(network_snapshots) != 1:
            return None
        snapshot_id = network_snapshots[0][1]
    else:
        snapshot_id = await serving_override("resolve_current_ptg2_snapshot_id", resolve_current_ptg2_snapshot_id)(
            session, args
        )
        if not snapshot_id:
            return None
    return await serving_override(
        "_search_ptg2_provider_procedures_snapshot", _search_ptg2_provider_procedures_snapshot
    )(session, npi, args, pagination, snapshot_id=snapshot_id)
