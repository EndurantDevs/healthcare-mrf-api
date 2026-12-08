# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable multi-network Trilogy capture, Stage 2 medical NPI resolution, and M5 NDJSON staging."""

from __future__ import annotations

import asyncio
import gc
import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.trilogy_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    DIRECT_CONCURRENCY,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_ORIGIN_REQUESTS,
    MAX_PROXY_CONCURRENCY,
    NETWORK_SPECS,
    ORG_NAME,
    OWNER_ID,
    PAGE_LENGTH,
    PREFIX,
    RESOURCE_TYPES,
    SEARCH_TAB_SPECS,
    SOURCE_ID,
    TRANSPORT,
    URN,
    TrilogyNetworkSpec,
    TrilogySearchSlice,
    TrilogySearchTabSpec,
    require,
)
from process.trilogy_directory_http import TrilogyHTTPTransport
from process.trilogy_directory_normalization import (
    TrilogyNormalizationSummary,
    TrilogyRosterIndex,
    extract_roster_index,
    write_normalized_families,
)
from process.trilogy_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.trilogy_directory_store import (
    CompletedTrilogyCapture,
    TrilogyCaptureStore,
    TrilogyCheckpointDB,
    configured_root,
)
from process.vsp_directory_contract import canonical_json

__all__ = [
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "ORG_NAME",
    "OWNER_ID",
    "PREFIX",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "CompletedTrilogyCapture",
    "TrilogyCaptureOptions",
    "TrilogyCaptureStore",
    "candidate_write_scope",
    "capture_trilogy_directory",
    "configured_root",
]


@dataclass(frozen=True)
class TrilogyCaptureOptions:
    """Optional dependency overrides for deterministic unit testing and bounded runs."""

    artifact_root: Path | None = None
    network_specs: tuple[TrilogyNetworkSpec, ...] = NETWORK_SPECS
    tab_specs: tuple[TrilogySearchTabSpec, ...] = SEARCH_TAB_SPECS
    page_length: int = PAGE_LENGTH
    max_concurrency: int | None = None
    max_requests: int = MAX_ORIGIN_REQUESTS
    npi_resolver: Any = None
    http_transport_factory: Any = TrilogyHTTPTransport
    transport_overrides: dict[str, Any] | None = None


async def _emit_progress(progress_callback: Any, event_by_field: dict[str, Any]) -> None:
    if progress_callback is None:
        return
    maybe_coro = progress_callback(event_by_field)
    if asyncio.iscoroutine(maybe_coro):
        await maybe_coro


def _capture_scope(options: TrilogyCaptureOptions) -> dict[str, Any]:
    owners = sorted({spec.owner_id for spec in options.network_specs})
    tabs = sorted({(tab.query_type, tab.first_select, tab.tab_label, tab.category) for tab in options.tab_specs})
    return {
        "owners": owners,
        "tabs": [list(tab_fields) for tab_fields in tabs],
    }


def _tab_key(owner_id: str, tab_spec: TrilogySearchTabSpec) -> str:
    return f"{owner_id}|{tab_spec.query_type}|{tab_spec.first_select}"


def _worker_pool_size(proxy_binding: Any, options: TrilogyCaptureOptions, work_count: int) -> int:
    default_cap = MAX_PROXY_CONCURRENCY if proxy_binding is not None else DIRECT_CONCURRENCY
    cap = default_cap if options.max_concurrency is None else max(1, int(options.max_concurrency))
    return max(1, min(cap, max(1, work_count)))


async def _run_worker_pool(worker_fn: Any, worker_count: int) -> None:
    tasks = [asyncio.create_task(worker_fn()) for _ in range(worker_count)]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def _discover_autocomplete_slices(
    checkpoint_db: TrilogyCheckpointDB,
    transport: TrilogyHTTPTransport,
    options: TrilogyCaptureOptions,
    *,
    proxy_binding: Any,
    check_cancel: Any,
) -> None:
    done_keys = checkpoint_db.completed_tab_keys()
    pending_tabs = [
        (network_spec.owner_id, tab_spec, _tab_key(network_spec.owner_id, tab_spec))
        for network_spec in options.network_specs
        for tab_spec in options.tab_specs
        if _tab_key(network_spec.owner_id, tab_spec) not in done_keys
    ]
    if not pending_tabs:
        return

    queue: asyncio.Queue[tuple[str, TrilogySearchTabSpec, str]] = asyncio.Queue()
    for tab_task in pending_tabs:
        queue.put_nowait(tab_task)

    async def _worker() -> None:
        session = transport.make_worker_session()
        try:
            while True:
                await check_cancel()
                try:
                    owner_id, tab_spec, tab_key = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                slices, sha256_hex = await session.fetch_autocomplete_options(tab_spec, owner_id)
                checkpoint_db.record_discovered_tab(
                    tab_key,
                    owner_id=owner_id,
                    query_type=tab_spec.query_type,
                    first_select=tab_spec.first_select,
                    slices=slices,
                    sha256_hex=sha256_hex,
                )
        finally:
            await session.close()

    worker_count = _worker_pool_size(proxy_binding, options, len(pending_tabs))
    await _run_worker_pool(_worker, worker_count)


async def _enumerate_one_slice(
    session: Any,
    checkpoint_db: TrilogyCheckpointDB,
    search_slice: TrilogySearchSlice,
    *,
    start_offset: int,
    pages_done: int,
    page_length: int,
    check_cancel: Any,
) -> None:
    if start_offset > 0 or pages_done > 0:
        checkpoint_db.reset_incomplete_slice(search_slice.slice_key)
    current_start = 0
    draw = 1
    while True:
        await check_cancel()
        page, sha256_hex = await session.fetch_provider_page(
            search_slice,
            draw=draw,
            start=current_start,
            length=page_length,
        )
        next_start = current_start + len(page.entries)
        require(
            page.records_filtered >= next_start,
            "trilogy_directory_page_count_regressed",
        )
        require(
            len(page.entries) > 0 or next_start >= page.records_filtered,
            "trilogy_directory_page_incomplete_empty",
        )
        is_complete = next_start >= page.records_filtered
        checkpoint_db.record_slice_page(
            search_slice,
            start_offset=current_start,
            page=page,
            sha256_hex=sha256_hex,
            is_complete=is_complete,
        )
        if is_complete:
            return
        current_start = next_start
        draw += 1


async def _enumerate_pending_slices(
    checkpoint_db: TrilogyCheckpointDB,
    transport: TrilogyHTTPTransport,
    options: TrilogyCaptureOptions,
    *,
    proxy_binding: Any,
    progress_callback: Any,
    check_cancel: Any,
) -> None:
    pending_list = checkpoint_db.pending_slices()
    if not pending_list:
        return

    queue: asyncio.Queue[tuple[TrilogySearchSlice, int, int]] = asyncio.Queue()
    for slice_task in pending_list:
        queue.put_nowait(slice_task)
    progress_by_key = {"completed_slices": 0}

    async def _worker() -> None:
        session = transport.make_worker_session()
        try:
            while True:
                await check_cancel()
                try:
                    search_slice, start_offset, pages_done = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                await _enumerate_one_slice(
                    session,
                    checkpoint_db,
                    search_slice,
                    start_offset=start_offset,
                    pages_done=pages_done,
                    page_length=options.page_length,
                    check_cancel=check_cancel,
                )
                progress_by_key["completed_slices"] += 1
                completed_now = progress_by_key["completed_slices"]
                if completed_now % 25 == 0 or completed_now == len(pending_list):
                    await _emit_progress(
                        progress_callback,
                        {
                            "phase": "enumerate_trilogy_slices",
                            "completed_slices": completed_now,
                            "pending_slices": len(pending_list),
                        },
                    )
        finally:
            await session.close()

    worker_count = _worker_pool_size(proxy_binding, options, len(pending_list))
    await _run_worker_pool(_worker, worker_count)


async def _ensure_raw_enumeration(
    checkpoint_db: TrilogyCheckpointDB,
    *,
    proxy_binding: Any,
    pause: Any,
    options: TrilogyCaptureOptions,
    progress_callback: Any,
    check_cancel: Any,
) -> tuple[dict[str, Any], dict[str, Any], bool]:
    if checkpoint_db.get_meta("raw_enumeration_complete") is True:
        stats_by_field = checkpoint_db.summary_stats()
        return stats_by_field, {"egress_mode": "retained", "origin_requests": 0}, True

    await _emit_progress(progress_callback, {"phase": "discover_trilogy_tabs"})
    transport = options.http_transport_factory(
        proxy_binding,
        pause=pause,
        max_requests=options.max_requests,
        max_concurrency=options.max_concurrency,
        cancel_check=check_cancel,
        overrides_by_key=options.transport_overrides,
    )
    await _discover_autocomplete_slices(
        checkpoint_db, transport, options, proxy_binding=proxy_binding, check_cancel=check_cancel
    )
    await _emit_progress(progress_callback, {"phase": "enumerate_trilogy_slices"})
    await _enumerate_pending_slices(
        checkpoint_db,
        transport,
        options,
        proxy_binding=proxy_binding,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
    )
    stats_by_field = checkpoint_db.summary_stats()
    require(
        stats_by_field["total_slices"] > 0 and stats_by_field["raw_entry_count"] > 0, "trilogy_directory_capture_empty"
    )
    checkpoint_db.set_meta("raw_enumeration_complete", True)
    return stats_by_field, transport.transport_snapshot(), False


async def _resolve_missing_clinician_npis(
    directory: Any,
    roster: TrilogyRosterIndex,
    *,
    options: TrilogyCaptureOptions,
    check_cancel: Any,
) -> dict[tuple[str, str], tuple[str | None, str]]:
    if not roster.unresolved_clinician_entries:
        return {}
    if options.npi_resolver is not None:
        resolved_tuples = await options.npi_resolver(roster.offices_by_id, roster.unresolved_clinician_entries)
        return {(office_id, provider_id): (npi, tier) for office_id, provider_id, npi, tier in resolved_tuples}

    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    reference_index = await load_reference_index_from_db(
        directory, roster.offices_by_id, roster.unresolved_clinician_entries, keys_by_office, check_cancel
    )
    await check_cancel()
    resolved_tuples = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.unresolved_clinician_entries, keys_by_office, reference_index
    )
    return {(office_id, provider_id): (npi, tier) for office_id, provider_id, npi, tier in resolved_tuples}


def _build_complete_manifest(
    store: TrilogyCaptureStore,
    enumeration_stats: dict[str, Any],
    transport_stats: dict[str, Any],
    summary: TrilogyNormalizationSummary,
    *,
    scope_by_field: dict[str, Any],
    is_retained_reuse: bool,
) -> dict[str, Any]:
    capture_sha256 = hashlib.sha256(
        canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "raw_sha256": enumeration_stats["raw_sha256"],
                "outputs_by_family": {
                    family: {
                        "count": summary.outputs_by_family[family]["count"],
                        "sha256": summary.outputs_by_family[family]["sha256"],
                    }
                    for family in RESOURCE_TYPES
                },
            }
        ).encode("utf-8")
    ).hexdigest()
    return {
        "adapter_id": ADAPTER_ID,
        "source_id": SOURCE_ID,
        "root_run_id": store.root_run_id,
        "capture_id": store.capture_id,
        "capture_scope": scope_by_field,
        "normalized_output_only": True,
        "retained_raw_reused": is_retained_reuse,
        "origin_requests": 0 if is_retained_reuse else int(transport_stats.get("origin_requests", 0)),
        "raw_sha256": enumeration_stats["raw_sha256"],
        "capture_sha256": capture_sha256,
        "enumeration_stats": {
            "total_slices": enumeration_stats["total_slices"],
            "completed_slices": enumeration_stats["completed_slices"],
            "pages_fetched": enumeration_stats["pages_fetched"],
            "rows_fetched": enumeration_stats["rows_fetched"],
            "raw_entry_count": enumeration_stats["raw_entry_count"],
            "raw_entries_by_owner": enumeration_stats["raw_entries_by_owner"],
        },
        "transport": transport_stats,
        "networks_observed": list(summary.networks_observed),
        "total_offices": summary.total_offices,
        "facility_only_offices": summary.facility_only_offices,
        "clinician_office_pairs": summary.clinician_office_pairs,
        "clinician_npi_fill": {
            "with_valid_npi": summary.clinician_offices_with_npi,
            "without_npi": summary.clinician_offices_without_npi,
        },
        "npi_resolution_by_tier": summary.npi_resolution_by_tier,
        "resource_counts": summary.resource_counts,
        "outputs_by_family": summary.outputs_by_family,
        "completed_at": datetime.now(UTC).isoformat(),
    }


async def _load_enumerated_roster(
    store: TrilogyCaptureStore,
    *,
    proxy_binding: Any,
    pause: Any,
    options: TrilogyCaptureOptions,
    progress_callback: Any,
    check_cancel: Any,
    require_retained: bool,
) -> tuple[TrilogyRosterIndex, dict[str, Any], dict[str, Any], bool]:
    scope_by_field = _capture_scope(options)
    identity_by_field = {
        "source_id": SOURCE_ID,
        "adapter_id": ADAPTER_ID,
        "root_run_id": store.root_run_id,
        "owners": scope_by_field["owners"],
        "tabs": scope_by_field["tabs"],
    }
    checkpoint_db = TrilogyCheckpointDB(store.sqlite_path, identity_by_field, is_retained_required=require_retained)
    try:
        enumeration_stats, transport_stats, is_retained_reuse = await _ensure_raw_enumeration(
            checkpoint_db,
            proxy_binding=proxy_binding,
            pause=pause,
            options=options,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
        )
        await check_cancel()
        roster = extract_roster_index(checkpoint_db.iter_raw_entries())
    finally:
        checkpoint_db.close()
    require(len(roster.offices_by_id) > 0, "trilogy_directory_capture_empty")
    return roster, enumeration_stats, transport_stats, is_retained_reuse


async def _finalize_trilogy_capture(
    store: TrilogyCaptureStore,
    directory: Any,
    *,
    proxy_binding: Any,
    pause: Any,
    options: TrilogyCaptureOptions,
    progress_callback: Any,
    check_cancel: Any,
    require_retained: bool,
) -> CompletedTrilogyCapture:
    roster, enumeration_stats, transport_stats, is_retained_reuse = await _load_enumerated_roster(
        store,
        proxy_binding=proxy_binding,
        pause=pause,
        options=options,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
        require_retained=require_retained,
    )
    await _emit_progress(
        progress_callback,
        {
            "phase": "resolve_medical_npis",
            "total_offices": len(roster.offices_by_id),
            "clinician_office_pairs": roster.clinician_office_pairs,
            "unresolved_clinician_pairs": len(roster.unresolved_clinician_entries),
        },
    )
    resolutions_by_pair = await _resolve_missing_clinician_npis(
        directory, roster, options=options, check_cancel=check_cancel
    )
    await check_cancel()
    await _emit_progress(progress_callback, {"phase": "normalize_m5_resources"})
    summary = write_normalized_families(store.normalized_dir, roster, resolutions_by_pair)
    del roster, resolutions_by_pair
    gc.collect()
    manifest_by_field = _build_complete_manifest(
        store,
        enumeration_stats,
        transport_stats,
        summary,
        scope_by_field=_capture_scope(options),
        is_retained_reuse=is_retained_reuse,
    )
    store.write_complete(manifest_by_field)
    await _emit_progress(
        progress_callback,
        {
            "trilogy_npi_resolution": summary.npi_resolution_by_tier,
            "trilogy_resource_counts": summary.resource_counts,
        },
    )
    return CompletedTrilogyCapture(path=store.path, manifest_by_field=manifest_by_field, capture_id=store.capture_id)


async def capture_trilogy_directory(
    *,
    directory: Any,
    root_run_id: str,
    proxy_binding: Any = None,
    pause: Any = None,
    progress_callback: Any = None,
    cancel_check: Any = None,
    require_retained: bool = False,
    options: TrilogyCaptureOptions | None = None,
) -> CompletedTrilogyCapture:
    """Capture all Trilogy networks with resumable checkpointing, resolve medical NPIs, and stage M5 NDJSON."""

    async def _default_cancel() -> None:
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved_options = TrilogyCaptureOptions() if options is None else options
    store_root = configured_root() if resolved_options.artifact_root is None else Path(resolved_options.artifact_root)
    store = TrilogyCaptureStore(store_root, root_run_id, require_retained=require_retained)
    scope_by_field = _capture_scope(resolved_options)
    store.acquire_lock()
    try:
        if completed_manifest := store.load_complete():
            require(
                completed_manifest.get("capture_scope") == scope_by_field,
                "trilogy_directory_capture_scope_changed",
            )
            return CompletedTrilogyCapture(
                path=store.path, manifest_by_field=completed_manifest, capture_id=store.capture_id
            )
        return await _finalize_trilogy_capture(
            store,
            directory,
            proxy_binding=proxy_binding,
            pause=pause,
            options=resolved_options,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
            require_retained=require_retained,
        )
    finally:
        store.release_lock()
