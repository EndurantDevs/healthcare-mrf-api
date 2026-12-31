# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared V3 forward code row reads, projection, and variant merging."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from typing import Any

from api.ptg2_db_serving_v3_pages import (
    PTG2_SERVING_BINARY_V3_PAGE_ROWS,
    PTG2V3ProviderPage,
)
from api.ptg2_db_sidecars import (
    ForwardReadBudget,
    ForwardReadBudgetExceeded,
    lookup_code_prefix_rows_from_db,
    lookup_serving_binary_by_code_from_db,
    lookup_shared_code_page_from_db,
)
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.compat import serving_override
from api.ptg_serving.manifests.forward_pages import (
    _append_provider_reverse_text_filter,
    _claim_forward_page_capacity,
    _execute_manifest_reverse_code_rows,
    _manifest_code_group_rate_count,
    _manifest_code_rows_by_key,
    _manifest_response_row_order_for_direction,
    _ManifestCodeMergeScope,
    _ManifestCodeReadScope,
    _ManifestCodeVariantRequest,
    _ManifestReverseCodeRequest,
    _materialize_full_shared_rows,
    _raise_missing_v3_block,
    _reserve_manifest_code_merge_capacity,
    _shared_forward_response_row,
    _SharedCodeRowsRequest,
    _SharedForwardSelection,
    _version_three_forward_lookup_hints,
    _version_three_forward_page_ids,
    _version_three_forward_page_payloads,
    _version_three_provider_code_entries,
    _version_three_provider_pages_for_keys,
)
from api.ptg_serving.manifests.scope import (
    _PTG2_VERSION_THREE_PAGE_PROVIDER_SET_LIMIT,
    _append_manifest_reported_code_filter,
    _payload_schema,
    _provider_set_ids_for_keys,
    _require_strict_shared_v3,
    _required_shared_snapshot_key,
    _required_source_count,
    _shared_v3_code_scope_sql,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def _lookup_shared_forward_rows(
    session,
    serving_tables: PTG2ServingTables,
    code_key: int,
    *,
    provider_set_keys: Iterable[int] | None = None,
    provider_counts_by_key: Mapping[int, int] | None = None,
    scan_budget: ForwardReadBudget | None = None,
):
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    sparse_count_kwargs = (
        {"provider_counts_by_key": provider_counts_by_key} if provider_counts_by_key is not None else {}
    )
    dictionary_hints = serving_override("_version_three_forward_lookup_hints", _version_three_forward_lookup_hints)(
        serving_tables
    )
    return await serving_override(
        "lookup_serving_binary_by_code_from_db",
        lookup_serving_binary_by_code_from_db,
    )(
        session,
        int(code_key),
        shared_snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        source_count=serving_override("_required_source_count", _required_source_count)(serving_tables),
        provider_set_keys=provider_set_keys,
        scan_budget=scan_budget,
        **sparse_count_kwargs,
        **dictionary_hints,
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )


async def _lookup_shared_forward_prefix_rows(
    session,
    serving_tables: PTG2ServingTables,
    code_key: int,
    *,
    provider_set_keys: Iterable[int] | None,
    provider_counts_by_key: Mapping[int, int] | None,
    limit: int,
    descending: bool,
    scan_budget: ForwardReadBudget | None,
):
    """Read one bounded exact prefix with a shared physical-work budget."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    sparse_count_kwargs = (
        {"provider_counts_by_key": provider_counts_by_key} if provider_counts_by_key is not None else {}
    )
    return await serving_override("lookup_code_prefix_rows_from_db", lookup_code_prefix_rows_from_db)(
        session,
        int(code_key),
        limit=int(limit),
        descending=bool(descending),
        shared_snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        source_count=serving_override("_required_source_count", _required_source_count)(serving_tables),
        provider_set_keys=provider_set_keys,
        scan_budget=scan_budget,
        **sparse_count_kwargs,
        **serving_override("_version_three_forward_lookup_hints", _version_three_forward_lookup_hints)(serving_tables),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )


async def _version_three_provider_filtered_page_rows(
    session,
    serving_tables: PTG2ServingTables,
    *,
    code_metadata: Mapping[str, Any],
    provider_pages_by_key: Mapping[int, PTG2V3ProviderPage],
    network_names: list[str],
    limit: int | None,
    offset: int,
    descending: bool,
) -> list[dict[str, Any]] | None:
    """Materialize an exact provider-filtered code window from provider pages."""

    if descending or code_metadata.get("code_key") is None:
        return None
    page_entries = _version_three_provider_code_entries(
        provider_pages_by_key,
        int(code_metadata["code_key"]),
    )
    if page_entries is None:
        return None
    start = max(int(offset), 0)
    selected_entries = page_entries[start:] if limit is None else page_entries[start : start + max(int(limit), 0)]
    if not selected_entries:
        return []
    provider_ids_by_key, price_ids_by_key = await serving_override(
        "_version_three_forward_page_ids",
        _version_three_forward_page_ids,
    )(
        session,
        serving_tables,
        selected_entries,
    )
    return _version_three_forward_page_payloads(
        selected_entries,
        code_metadata,
        provider_ids_by_key,
        price_ids_by_key,
        network_names,
        len(selected_entries),
        0,
    )


async def _version_three_forward_page_rows(
    session,
    serving_tables: PTG2ServingTables,
    *,
    code_metadata: Mapping[str, Any],
    source_trace_set_hash: str | None,
    network_names: list[str],
    limit: int,
    offset: int,
    descending: bool = False,
) -> list[dict[str, Any]] | None:
    """Materialize one bounded code page without scanning the full forward block."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    if descending:
        return None
    page_end = max(int(offset), 0) + max(int(limit), 0)
    if page_end > PTG2_SERVING_BINARY_V3_PAGE_ROWS:
        return None
    code_key = code_metadata.get("code_key")
    if code_key is None:
        return None
    page_entries = await serving_override("lookup_shared_code_page_from_db", lookup_shared_code_page_from_db)(
        session,
        serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        int(code_key),
        source_count=serving_override("_required_source_count", _required_source_count)(serving_tables),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    if page_entries is None:
        return None
    total_rows = int(code_metadata.get("rate_count") or 0)
    if total_rows <= 0 or len(page_entries) != min(total_rows, PTG2_SERVING_BINARY_V3_PAGE_ROWS):
        raise PTG2ManifestArtifactError("PTG2 v3 forward page has an invalid row count")
    start = max(int(offset), 0)
    selected_entries = page_entries[start : start + max(int(limit), 0)]
    provider_ids_by_key, price_ids_by_key = await serving_override(
        "_version_three_forward_page_ids",
        _version_three_forward_page_ids,
    )(
        session,
        serving_tables,
        selected_entries,
    )
    return _version_three_forward_page_payloads(
        selected_entries,
        code_metadata,
        provider_ids_by_key,
        price_ids_by_key,
        network_names,
        len(selected_entries),
        0,
    )


async def _shared_rows_for_code(
    session,
    serving_tables: PTG2ServingTables,
    **request_options: Any,
) -> list[dict[str, Any]] | None:
    """Read strict shared code rows and materialize only one page."""
    request = _SharedCodeRowsRequest(**request_options)
    code_data = request.code_data
    provider_set_keys = request.provider_set_keys
    provider_pages_by_key = request.provider_pages_by_key
    source_trace_set_hash = request.source_trace_set_hash
    network_names = request.network_names
    limit = request.limit
    offset = request.offset
    descending = request.descending
    scan_budget = request.scan_budget
    code_key = code_data.get("code_key")
    if code_key is None:
        return None
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    if provider_set_keys is None and limit is not None:
        prefix_rows = await _shared_code_prefix_rows(
            session,
            serving_tables,
            request,
            int(code_key),
        )
        if prefix_rows is not None:
            return prefix_rows
    return await serving_override("_full_shared_code_rows", _full_shared_code_rows)(
        session,
        serving_tables,
        code_data=code_data,
        provider_set_keys=provider_set_keys,
        provider_pages_by_key=provider_pages_by_key,
        source_trace_set_hash=source_trace_set_hash,
        network_names=network_names,
        limit=limit,
        offset=offset,
        descending=descending,
        scan_budget=scan_budget,
    )


async def _shared_code_prefix_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _SharedCodeRowsRequest,
    code_key: int,
) -> list[dict[str, Any]] | None:
    """Read one bounded forward prefix before falling back to the full block."""

    page_rows = await serving_override("_version_three_forward_page_rows", _version_three_forward_page_rows)(
        session,
        serving_tables,
        code_metadata=request.code_data,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=int(request.limit or 0),
        offset=request.offset,
        descending=request.descending,
    )
    if page_rows is not None:
        return page_rows
    prefix_end = max(int(request.offset), 0) + max(int(request.limit or 0), 0)
    if prefix_end == 0:
        return None
    prefix_rows = await serving_override("lookup_code_prefix_rows_from_db", lookup_code_prefix_rows_from_db)(
        session,
        code_key,
        limit=prefix_end,
        descending=request.descending,
        shared_snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        source_count=serving_override("_required_source_count", _required_source_count)(serving_tables),
        scan_budget=request.scan_budget,
        **serving_override("_version_three_forward_lookup_hints", _version_three_forward_lookup_hints)(serving_tables),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    if not prefix_rows:
        await serving_override("_raise_missing_v3_block", _raise_missing_v3_block)(session, serving_tables, code_key)
        return []
    selected_rows = prefix_rows[max(int(request.offset), 0) : prefix_end]
    provider_ids_by_key = await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
        session,
        serving_tables,
        [selected_row.provider_set_key for selected_row in selected_rows],
    )
    selected_keys = {selected_row.provider_set_key for selected_row in selected_rows}
    if set(provider_ids_by_key) != selected_keys:
        raise PTG2ManifestArtifactError("PTG2 v3 provider-set dictionary is missing a prefix-referenced key")
    response_row_fn = serving_override("_shared_forward_response_row", _shared_forward_response_row)
    return [
        response_row_fn(
            selected_row,
            provider_ids_by_key[selected_row.provider_set_key],
            request.code_data,
            request.source_trace_set_hash,
            request.network_names,
        )
        for selected_row in selected_rows
    ]


async def _version_three_provider_filter_scope(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_keys: Iterable[int] | None,
    source_trace_set_hash: str | None,
    network_names: list[str],
    *,
    descending: bool,
    scan_budget: ForwardReadBudget | None = None,
) -> _ManifestCodeReadScope:
    """Normalize one provider filter and read its bounded page projection."""

    normalized_keys = (
        tuple(sorted({int(provider_set_key) for provider_set_key in provider_set_keys}))
        if provider_set_keys is not None
        else None
    )
    page_set_limit = serving_override(
        "_PTG2_VERSION_THREE_PAGE_PROVIDER_SET_LIMIT",
        _PTG2_VERSION_THREE_PAGE_PROVIDER_SET_LIMIT,
    )
    uses_provider_pages = bool(normalized_keys and len(normalized_keys) <= page_set_limit and not descending)
    if uses_provider_pages:
        _claim_forward_page_capacity(scan_budget, len(normalized_keys or ()))
    provider_pages_by_key = (
        await serving_override(
            "_version_three_provider_pages_for_keys",
            _version_three_provider_pages_for_keys,
        )(
            session,
            serving_tables,
            normalized_keys,
        )
        if uses_provider_pages
        else None
    )
    return _ManifestCodeReadScope(
        provider_set_keys=normalized_keys,
        provider_pages_by_key=provider_pages_by_key,
        source_trace_set_hash=source_trace_set_hash,
        network_names=network_names,
        descending=descending,
        scan_budget=scan_budget,
    )


async def _shared_rows_for_scope(
    session,
    serving_tables: PTG2ServingTables,
    code_data: Mapping[str, Any],
    read_scope: _ManifestCodeReadScope,
    *,
    limit: int | None,
    offset: int,
) -> list[dict[str, Any]] | None:
    """Read one code with a provider projection shared across variants."""

    try:
        return await serving_override("_shared_rows_for_code", _shared_rows_for_code)(
            session,
            serving_tables,
            code_data=code_data,
            provider_set_keys=read_scope.provider_set_keys,
            provider_pages_by_key=read_scope.provider_pages_by_key,
            source_trace_set_hash=read_scope.source_trace_set_hash,
            network_names=read_scope.network_names,
            limit=limit,
            offset=offset,
            descending=read_scope.descending,
            scan_budget=read_scope.scan_budget,
        )
    except ForwardReadBudgetExceeded as exc:
        raise PTG2OnlineWorkBudgetExceeded("forward_scan") from exc


async def _read_manifest_code_groups(
    session,
    serving_tables: PTG2ServingTables,
    logical_rows_by_code_key: Mapping[int, Sequence[Mapping[str, Any]]],
    read_scope: _ManifestCodeReadScope,
    per_code_limit: int | None,
) -> list[dict[str, Any]] | None:
    """Read admitted physical codes and clone their logical identities."""

    rows_for_scope_fn = serving_override("_shared_rows_for_scope", _shared_rows_for_scope)
    combined_rows: list[dict[str, Any]] = []
    for logical_code_rows in logical_rows_by_code_key.values():
        variant_rows = await rows_for_scope_fn(
            session,
            serving_tables,
            logical_code_rows[0],
            read_scope,
            limit=per_code_limit,
            offset=0,
        )
        if variant_rows is None:
            return None
        declared_rate_count = _manifest_code_group_rate_count(logical_code_rows)
        admitted_row_count = declared_rate_count if per_code_limit is None else min(per_code_limit, declared_rate_count)
        if len(variant_rows) > admitted_row_count:
            raise PTG2ManifestArtifactError("PTG2 code variant exceeds its declared rate count")
        for logical_code_row in logical_code_rows:
            combined_rows.extend(
                {
                    **variant_row,
                    "plan_id": logical_code_row.get("plan_id"),
                    "plan_market_type": logical_code_row.get("plan_market_type"),
                }
                for variant_row in variant_rows
            )
    return combined_rows


async def _read_manifest_code_merge(
    session,
    serving_tables: PTG2ServingTables,
    merge_scope: _ManifestCodeMergeScope,
) -> list[dict[str, Any]] | None:
    """Read all admitted physical code groups under one provider scope."""

    uses_fast_code_pages = bool(
        merge_scope.provider_set_keys is None
        and merge_scope.per_code_limit is not None
        and merge_scope.per_code_limit <= PTG2_SERVING_BINARY_V3_PAGE_ROWS
        and not merge_scope.descending
    )
    if uses_fast_code_pages:
        _claim_forward_page_capacity(
            merge_scope.scan_budget,
            len(merge_scope.logical_rows_by_code_key),
        )
    read_scope = await _version_three_provider_filter_scope(
        session,
        serving_tables,
        merge_scope.provider_set_keys,
        merge_scope.source_trace_set_hash,
        merge_scope.network_names,
        descending=merge_scope.descending,
        scan_budget=merge_scope.scan_budget,
    )
    return await serving_override("_read_manifest_code_groups", _read_manifest_code_groups)(
        session,
        serving_tables,
        merge_scope.logical_rows_by_code_key,
        read_scope,
        merge_scope.per_code_limit,
    )


def _manifest_code_merge_window(
    combined_rows: list[dict[str, Any]],
    *,
    start: int,
    limit: int | None,
    descending: bool,
) -> list[dict[str, Any]]:
    """Sort admitted logical rows and retain only the requested window."""

    combined_rows.sort(
        key=lambda merged_row: _manifest_response_row_order_for_direction(
            merged_row,
            descending=descending,
        )
    )
    if limit is None:
        return combined_rows[start:]
    return combined_rows[start : start + max(int(limit), 0)]


async def _merge_manifest_code_variant_rows(
    session,
    serving_tables: PTG2ServingTables,
    **request_options: Any,
) -> list[dict[str, Any]] | None:
    """Merge one ordered serving window across compatible persisted code forms."""

    request = _ManifestCodeVariantRequest(**request_options)
    code_rows = request.code_rows
    provider_set_keys = request.provider_set_keys
    source_trace_set_hash = request.source_trace_set_hash
    network_names = request.network_names
    limit = request.limit
    offset = request.offset
    descending = request.descending
    scan_budget = request.scan_budget
    retained_row_count = request.retained_row_count
    start = max(int(offset), 0)
    if limit is not None and max(int(limit), 0) == 0:
        return []
    per_code_limit = None if limit is None else start + max(int(limit), 0)
    logical_rows_by_code_key = _manifest_code_rows_by_key(code_rows)
    if not logical_rows_by_code_key:
        return []
    row_reservation = _reserve_manifest_code_merge_capacity(
        scan_budget,
        logical_rows_by_code_key,
        per_code_limit,
        retained_row_count,
    )
    try:
        combined_rows = await serving_override("_read_manifest_code_merge", _read_manifest_code_merge)(
            session,
            serving_tables,
            _ManifestCodeMergeScope(
                logical_rows_by_code_key=logical_rows_by_code_key,
                provider_set_keys=provider_set_keys,
                source_trace_set_hash=source_trace_set_hash,
                network_names=network_names,
                per_code_limit=per_code_limit,
                descending=descending,
                scan_budget=scan_budget,
            ),
        )
        if combined_rows is None:
            return None
        return _manifest_code_merge_window(
            combined_rows,
            start=start,
            limit=limit,
            descending=descending,
        )
    finally:
        if scan_budget is not None and row_reservation is not None:
            scan_budget.release_row_capacity(
                read_rows=row_reservation[0],
                result_rows=row_reservation[1],
            )


async def _version_three_projected_code_rows(
    session,
    serving_tables: PTG2ServingTables,
    code_data: Mapping[str, Any],
    provider_pages_by_key: Mapping[int, PTG2V3ProviderPage] | None,
    network_names: list[str],
    limit: int | None,
    offset: int,
    descending: bool,
) -> tuple[list[dict[str, Any]] | None, Mapping[int, int] | None]:
    """Use complete provider pages or return counts for the full-block fallback."""

    if provider_pages_by_key is None:
        return None, None
    projected_rows = await serving_override(
        "_version_three_provider_filtered_page_rows",
        _version_three_provider_filtered_page_rows,
    )(
        session,
        serving_tables,
        code_metadata=code_data,
        provider_pages_by_key=provider_pages_by_key,
        network_names=network_names,
        limit=limit,
        offset=offset,
        descending=descending,
    )
    if projected_rows is not None:
        return projected_rows, None
    return None, {
        provider_set_key: provider_page.provider_count
        for provider_set_key, provider_page in provider_pages_by_key.items()
    }


async def _selected_shared_forward_rows(
    session,
    serving_tables: PTG2ServingTables,
    code_key: int,
    selection: _SharedForwardSelection,
):
    """Retain a bounded prefix unless the caller requests the full block."""

    if selection.limit is None:
        return await serving_override("_lookup_shared_forward_rows", _lookup_shared_forward_rows)(
            session,
            serving_tables,
            code_key,
            provider_set_keys=selection.provider_set_keys,
            provider_counts_by_key=selection.provider_counts_by_key,
            scan_budget=selection.scan_budget,
        )
    prefix_end = max(int(selection.offset), 0) + max(
        int(selection.limit),
        0,
    )
    if prefix_end == 0:
        return ()
    return await serving_override("_lookup_shared_forward_prefix_rows", _lookup_shared_forward_prefix_rows)(
        session,
        serving_tables,
        code_key,
        provider_set_keys=selection.provider_set_keys,
        provider_counts_by_key=selection.provider_counts_by_key,
        limit=prefix_end,
        descending=selection.descending,
        scan_budget=selection.scan_budget,
    )


async def _full_shared_code_rows(
    session,
    serving_tables: PTG2ServingTables,
    **request_options: Any,
) -> list[dict[str, Any]]:
    """Read and materialize an authoritative complete by-code block."""

    request = _SharedCodeRowsRequest(**request_options)
    code_key = int(request.code_data["code_key"])
    projected_rows, provider_counts_by_key = await serving_override(
        "_version_three_projected_code_rows",
        _version_three_projected_code_rows,
    )(
        session,
        serving_tables,
        request.code_data,
        request.provider_pages_by_key,
        request.network_names,
        request.limit,
        request.offset,
        request.descending,
    )
    if projected_rows is not None:
        return projected_rows
    forward_rows = await _selected_shared_forward_rows(
        session,
        serving_tables,
        code_key,
        _SharedForwardSelection(
            provider_set_keys=request.provider_set_keys,
            provider_counts_by_key=provider_counts_by_key,
            limit=request.limit,
            offset=request.offset,
            descending=request.descending,
            scan_budget=request.scan_budget,
        ),
    )
    if not forward_rows:
        await serving_override("_raise_missing_v3_block", _raise_missing_v3_block)(session, serving_tables, code_key)
        return []
    provider_set_ids_by_key = await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
        session,
        serving_tables,
        [forward_entry.provider_set_key for forward_entry in forward_rows],
    )
    if set(provider_set_ids_by_key) != {forward_entry.provider_set_key for forward_entry in forward_rows}:
        raise PTG2ManifestArtifactError("PTG2 v3 provider-set dictionary is missing a referenced key")
    return serving_override("_materialize_full_shared_rows", _materialize_full_shared_rows)(
        forward_rows,
        provider_set_ids_by_key,
        request.code_data,
        request.source_trace_set_hash,
        request.network_names,
        request.limit,
        request.offset,
        request.descending,
    )


async def _manifest_reverse_code_rows(
    session,
    serving_tables: PTG2ServingTables,
    **request_options: Any,
) -> list[dict[str, Any]] | None:
    """Query strict V3 code metadata for a provider-reverse selection window."""

    request = _ManifestReverseCodeRequest.from_options(request_options)
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    scope_join_sql, filters, params, plan_order = serving_override(
        "_shared_v3_code_scope_sql",
        _shared_v3_code_scope_sql,
    )(
        serving_tables,
        requested_plan=request.requested_plan,
        plan_market_type=request.plan_market_type,
    )
    filters.append("code_metadata.snapshot_key = :shared_snapshot_key")
    params["shared_snapshot_key"] = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
        serving_tables
    )
    normalized_code_keys = sorted(
        {int(code_key_value) for code_key_value in request.code_keys or () if code_key_value is not None}
    )
    if normalized_code_keys:
        filters.append("code_metadata.code_key = ANY(CAST(:code_keys AS integer[]))")
        params["code_keys"] = normalized_code_keys
    _append_manifest_reported_code_filter(
        filters,
        params,
        code=request.code_value,
        code_system=request.code_system,
        code_context=request.code_context,
    )
    _append_provider_reverse_text_filter(filters, params, request.q_text)
    where_sql = "WHERE " + " AND ".join(filters) if filters else ""
    window_sql = ""
    if request.limit_rows is not None:
        window_sql = "LIMIT :code_row_limit OFFSET :code_row_offset"
        params["code_row_limit"] = max(int(request.limit_rows), 0)
        params["code_row_offset"] = max(int(request.offset_rows or 0), 0)
    return await _execute_manifest_reverse_code_rows(
        session,
        serving_tables,
        scope_join_sql=scope_join_sql,
        where_sql=where_sql,
        window_sql=window_sql,
        plan_order=plan_order,
        params=params,
    )
