# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable multi-egress HTML capture, adaptive slicing, and Stage 2 medical NPI resolution for APN (NAMCI)."""

from __future__ import annotations

import asyncio
import gc
import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from process.apn_namci_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    FIND_FACILITY_URL,
    FIND_PROVIDER_URL,
    ORG_NAME,
    OWNER_ID,
    PREFIX,
    RESOURCE_TYPES,
    SLICE_SUBDIVISION_THRESHOLD,
    SOURCE_ID,
    TRANSPORT,
    URN,
    NamciFormSpec,
    NamciProfile,
    NamciSearchSlice,
    build_profile_url,
    build_search_url,
    child_slices_for,
    initial_slices_for_form,
    parse_profile_html,
    parse_search_form,
    parse_search_results_html,
    require,
)
from process.apn_namci_directory_http import ApnNamciHTTPTransport, ApnNamciTransportConfig
from process.apn_namci_directory_normalization import (
    NamciNormalizationSummary,
    extract_namci_roster,
    write_normalized_families,
)
from process.apn_namci_directory_npi_resolution import (
    compute_office_address_keys,
    load_medical_reference_index_from_db,
    resolve_medical_clinicians_from_index,
)
from process.apn_namci_directory_store import (
    ApnNamciCaptureStore,
    CompletedApnNamciCapture,
    configured_root,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.vsp_directory_contract import canonical_json

_PROFILE_COMMIT_BATCH = 50
_SLICE_PROGRESS_EVERY = 25
_PROFILE_PROGRESS_EVERY = 100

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
    "ApnNamciCaptureOptions",
    "ApnNamciCaptureStore",
    "CompletedApnNamciCapture",
    "candidate_write_scope",
    "capture_apn_namci_directory",
    "configured_root",
]


@dataclass(frozen=True)
class ApnNamciCaptureOptions:
    """Optional continuation mode, tuning, and dependency overrides."""

    artifact_root: Path | None = None
    transport_factory: Any = None
    transport_config: ApnNamciTransportConfig | None = None
    subdivision_threshold: int = SLICE_SUBDIVISION_THRESHOLD
    npi_resolver: Any = None
    allow_incomplete_resume: bool = False


async def _emit_progress(progress_callback, event_by_field: dict[str, Any]) -> None:
    if progress_callback is None:
        return
    maybe_coro = progress_callback(event_by_field)
    if asyncio.iscoroutine(maybe_coro):
        await maybe_coro


def _default_transport(proxy_binding, *, pause_callback, cancel_check, config: ApnNamciTransportConfig | None):
    return ApnNamciHTTPTransport(
        proxy_binding,
        pause_callback=pause_callback,
        cancel_check=cancel_check,
        config=config,
    )


async def _ensure_forms_and_initial_slices(
    store: ApnNamciCaptureStore,
    transport,
    *,
    progress_callback,
    check_cancel,
) -> dict[str, NamciFormSpec]:
    forms_by_kind: dict[str, NamciFormSpec] = {}
    for kind, form_url in (("provider", FIND_PROVIDER_URL), ("facility", FIND_FACILITY_URL)):
        await check_cancel()
        existing_form = store.read_form(kind)
        if existing_form is not None:
            store.enqueue_slices(initial_slices_for_form(existing_form))
            forms_by_kind[kind] = existing_form
            continue
        await _emit_progress(progress_callback, {"phase": f"fetch_{kind}_form"})
        html_text, html_sha256 = await transport.fetch_html(form_url, referer=ENDPOINT_SCOPE)
        form_spec = parse_search_form(html_text, kind=kind)
        store.write_form_and_slices(form_spec, html_sha256, initial_slices_for_form(form_spec))
        forms_by_kind[kind] = form_spec
    return forms_by_kind


@dataclass
class _SliceDrainState:
    """Mutable coordinator state shared across concurrent slice discovery workers."""

    work_queue: asyncio.Queue[NamciSearchSlice]
    enqueued_keys: set[str]
    done_event: asyncio.Event
    in_flight: int = 0
    completed_count: int = 0
    worker_error: BaseException | None = None
    is_shutting_down: bool = False


async def _process_one_slice(
    store: ApnNamciCaptureStore,
    transport,
    forms_by_kind: dict[str, NamciFormSpec],
    search_slice: NamciSearchSlice,
    state: _SliceDrainState,
    *,
    subdivision_threshold: int,
    progress_callback,
) -> None:
    form_spec = forms_by_kind[search_slice.kind]
    referer = FIND_PROVIDER_URL if search_slice.kind == "provider" else FIND_FACILITY_URL
    search_url = build_search_url(form_spec, search_slice)
    html_text, html_sha256 = await transport.fetch_html(search_url, referer=referer)
    discovered = parse_search_results_html(html_text, kind=search_slice.kind)
    child_slices = child_slices_for(search_slice) if len(discovered) >= subdivision_threshold else ()
    store.commit_slice_outcome(search_slice, discovered, html_sha256, child_slices=child_slices)
    for child in child_slices:
        if child.slice_key not in state.enqueued_keys:
            state.enqueued_keys.add(child.slice_key)
            state.work_queue.put_nowait(child)
    state.completed_count += 1
    if state.completed_count % _SLICE_PROGRESS_EVERY == 0:
        await _emit_progress(
            progress_callback,
            {
                "phase": "discover_slices",
                "slices_completed": state.completed_count,
                "queue_size": state.work_queue.qsize(),
            },
        )


async def _slice_worker_loop(
    store: ApnNamciCaptureStore,
    transport,
    forms_by_kind: dict[str, NamciFormSpec],
    state: _SliceDrainState,
    *,
    subdivision_threshold: int,
    progress_callback,
    check_cancel,
) -> None:
    while state.worker_error is None:
        try:
            search_slice = state.work_queue.get_nowait()
        except asyncio.QueueEmpty:
            if state.in_flight == 0:
                state.done_event.set()
                return
            await asyncio.sleep(0.01)
            continue
        state.in_flight += 1
        try:
            await check_cancel()
            await _process_one_slice(
                store,
                transport,
                forms_by_kind,
                search_slice,
                state,
                subdivision_threshold=subdivision_threshold,
                progress_callback=progress_callback,
            )
        except asyncio.CancelledError as exc:
            if not state.is_shutting_down and state.worker_error is None:
                state.worker_error = exc
                state.done_event.set()
            raise
        except BaseException as exc:
            if state.worker_error is None:
                state.worker_error = exc
            state.done_event.set()
            return
        finally:
            state.in_flight -= 1
            state.work_queue.task_done()
            if state.work_queue.empty() and state.in_flight == 0:
                state.done_event.set()


async def _drain_search_slices(
    store: ApnNamciCaptureStore,
    transport,
    forms_by_kind: dict[str, NamciFormSpec],
    *,
    subdivision_threshold: int,
    progress_callback,
    check_cancel,
) -> None:
    """Concurrently execute pending slices and adaptively subdivide saturated slices."""
    pending = store.pending_slices()
    if not pending:
        return
    work_queue: asyncio.Queue[NamciSearchSlice] = asyncio.Queue()
    enqueued_keys: set[str] = set()
    for search_slice in pending:
        enqueued_keys.add(search_slice.slice_key)
        work_queue.put_nowait(search_slice)
    state = _SliceDrainState(work_queue=work_queue, enqueued_keys=enqueued_keys, done_event=asyncio.Event())
    active_workers = max(1, min(int(getattr(transport, "worker_concurrency", 6)), len(pending) + 26))
    tasks = [
        asyncio.create_task(
            _slice_worker_loop(
                store,
                transport,
                forms_by_kind,
                state,
                subdivision_threshold=subdivision_threshold,
                progress_callback=progress_callback,
                check_cancel=check_cancel,
            )
        )
        for _ in range(active_workers)
    ]
    try:
        await state.done_event.wait()
    finally:
        state.is_shutting_down = True
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    if state.worker_error is not None:
        raise state.worker_error


@dataclass
class _ProfileFetchState:
    """Mutable coordinator state for batched profile fetching."""

    pending_commits: list[tuple[NamciProfile, str]]
    fetched_count: int = 0
    total_count: int = 0


async def _profile_worker_loop(
    store: ApnNamciCaptureStore,
    transport,
    job_iter,
    state: _ProfileFetchState,
    *,
    progress_callback,
    check_cancel,
) -> None:
    while True:
        try:
            kind, record_id, profile_path = next(job_iter)
        except StopIteration:
            return
        await check_cancel()
        referer = FIND_PROVIDER_URL if kind == "provider" else FIND_FACILITY_URL
        profile_url = build_profile_url(kind, record_id, profile_path)
        html_text, html_sha256 = await transport.fetch_html(profile_url, referer=referer)
        parsed_profile = parse_profile_html(html_text, kind=kind, record_id=record_id)
        state.pending_commits.append((parsed_profile, html_sha256))
        state.fetched_count += 1
        if len(state.pending_commits) >= _PROFILE_COMMIT_BATCH:
            batch = state.pending_commits[:]
            state.pending_commits.clear()
            store.commit_profiles(batch)
        if state.fetched_count % _PROFILE_PROGRESS_EVERY == 0:
            await _emit_progress(
                progress_callback,
                {
                    "phase": "fetch_profiles",
                    "profiles_fetched": state.fetched_count,
                    "profiles_total": state.total_count,
                },
            )


async def _fetch_pending_profiles(
    store: ApnNamciCaptureStore,
    transport,
    *,
    progress_callback,
    check_cancel,
) -> None:
    """Fetch and checkpoint unique provider and facility profiles concurrently."""
    profile_jobs = store.pending_profile_targets()
    if not profile_jobs:
        return
    job_iter = iter(profile_jobs)
    worker_count = max(1, min(int(getattr(transport, "worker_concurrency", 6)), len(profile_jobs)))
    state = _ProfileFetchState(pending_commits=[], total_count=len(profile_jobs))
    tasks = [
        asyncio.create_task(
            _profile_worker_loop(
                store, transport, job_iter, state, progress_callback=progress_callback, check_cancel=check_cancel
            )
        )
        for _ in range(worker_count)
    ]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if state.pending_commits:
            store.commit_profiles(state.pending_commits)
            state.pending_commits.clear()
        raise
    if state.pending_commits:
        store.commit_profiles(state.pending_commits)


async def _run_raw_transport_capture(
    store: ApnNamciCaptureStore,
    transport,
    *,
    subdivision_threshold: int,
    progress_callback,
    check_cancel,
) -> tuple[int, dict[str, Any]]:
    async with transport:
        forms_by_kind = await _ensure_forms_and_initial_slices(
            store, transport, progress_callback=progress_callback, check_cancel=check_cancel
        )
        await _emit_progress(progress_callback, {"phase": "discover_slices"})
        await _drain_search_slices(
            store,
            transport,
            forms_by_kind,
            subdivision_threshold=subdivision_threshold,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
        )
        await _emit_progress(progress_callback, {"phase": "fetch_profiles"})
        await _fetch_pending_profiles(store, transport, progress_callback=progress_callback, check_cancel=check_cancel)
        telemetry_by_metric = store.discovery_telemetry()
        require(telemetry_by_metric["discovered_providers"] > 0, "apn_namci_directory_providers_empty")
        origin_requests = int(getattr(transport, "origin_requests", 0))
        transport_metrics = (
            transport.transport_snapshot()
            if callable(getattr(transport, "transport_snapshot", None))
            else {"origin_requests": origin_requests}
        )
        return origin_requests, transport_metrics


def _extract_roster_from_store(store: ApnNamciCaptureStore):
    discovered_rows = store.read_all_discovered()
    profiles_by_key = store.read_all_profiles()
    return extract_namci_roster(discovered_rows, profiles_by_key)


def _is_publishable_roster(roster) -> bool:
    return bool(roster.offices_by_id and roster.provider_count > 0 and roster.clinician_office_pairs > 0)


async def _ensure_raw_capture(
    store: ApnNamciCaptureStore,
    *,
    proxy_binding,
    pause_callback,
    options: ApnNamciCaptureOptions,
    progress_callback,
    check_cancel,
) -> tuple[dict[str, Any], dict[str, Any], bool, Any]:
    if store.is_raw_complete():
        receipt_by_field = store.verify_retained_raw_receipt()
        roster = _extract_roster_from_store(store)
        require(_is_publishable_roster(roster), "apn_namci_directory_roster_unpublishable")
        return receipt_by_field, {"retained_raw_reused": True}, True, roster
    can_resume_incomplete = store.allow_incomplete_resume and store.has_resumable_checkpoint()
    require(not store.require_retained or can_resume_incomplete, "apn_namci_directory_retained_capture_required")

    factory = options.transport_factory
    transport = (
        factory(proxy_binding, pause_callback=pause_callback, cancel_check=check_cancel)
        if factory is not None
        else _default_transport(
            proxy_binding,
            pause_callback=pause_callback,
            cancel_check=check_cancel,
            config=options.transport_config,
        )
    )
    is_marked_complete = False
    try:
        origin_requests, transport_metrics = await _run_raw_transport_capture(
            store,
            transport,
            subdivision_threshold=options.subdivision_threshold,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
        )
        roster = _extract_roster_from_store(store)
        if not _is_publishable_roster(roster):
            store.reset_incomplete_capture()
            require(False, "apn_namci_directory_roster_unpublishable")
        receipt_by_field = store.mark_raw_complete(origin_requests=origin_requests)
        is_marked_complete = True
    finally:
        if not is_marked_complete:
            store.record_origin_requests(int(getattr(transport, "origin_requests", 0)))
    return receipt_by_field, transport_metrics, False, roster


async def _resolve_clinician_npis(
    directory,
    roster,
    *,
    options: ApnNamciCaptureOptions,
    check_cancel,
) -> dict[tuple[str, str], tuple[str | None, str]]:
    if not roster.clinician_entries:
        return {}
    if options.npi_resolver is not None:
        resolved_tuples = await options.npi_resolver(roster.offices_by_id, roster.clinician_entries)
        return {(office_id, provider_id): (npi, tier) for office_id, provider_id, npi, tier in resolved_tuples}

    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    reference_index = await load_medical_reference_index_from_db(
        directory, roster.offices_by_id, roster.clinician_entries, keys_by_office, check_cancel
    )
    await check_cancel()
    resolved_tuples = resolve_medical_clinicians_from_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, reference_index
    )
    return {(office_id, provider_id): (npi, tier) for office_id, provider_id, npi, tier in resolved_tuples}


def _build_complete_manifest(
    store: ApnNamciCaptureStore,
    receipt_by_field: dict[str, Any],
    transport_metrics_by_name: dict[str, Any],
    summary: NamciNormalizationSummary,
    *,
    is_retained_reuse: bool,
) -> dict[str, Any]:
    capture_sha256 = hashlib.sha256(
        canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "raw_sha256": receipt_by_field["raw_sha256"],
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
        "normalized_output_only": True,
        "retained_raw_reused": is_retained_reuse,
        "origin_requests": 0 if is_retained_reuse else int(receipt_by_field["origin_requests"]),
        "raw_sha256": receipt_by_field["raw_sha256"],
        "capture_sha256": capture_sha256,
        "discovery_telemetry": store.discovery_telemetry(),
        "transport_metrics": transport_metrics_by_name,
        "total_offices": summary.total_offices,
        "provider_count": summary.provider_count,
        "facility_count": summary.facility_count,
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


async def _finalize_apn_namci_capture(
    store: ApnNamciCaptureStore,
    directory,
    *,
    proxy_binding,
    pause_callback,
    resolved: ApnNamciCaptureOptions,
    progress_callback,
    check_cancel,
) -> CompletedApnNamciCapture:
    receipt_by_field, transport_metrics, is_retained_reuse, roster = await _ensure_raw_capture(
        store,
        proxy_binding=proxy_binding,
        pause_callback=pause_callback,
        options=resolved,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
    )
    await check_cancel()
    await _emit_progress(
        progress_callback,
        {
            "phase": "resolve_medical_npis",
            "total_offices": len(roster.offices_by_id),
            "clinician_office_pairs": roster.clinician_office_pairs,
        },
    )
    resolutions_by_pair = await _resolve_clinician_npis(directory, roster, options=resolved, check_cancel=check_cancel)
    await check_cancel()
    await _emit_progress(progress_callback, {"phase": "normalize_m5_resources"})
    summary = write_normalized_families(store.normalized_dir, roster, resolutions_by_pair)
    del roster, resolutions_by_pair
    gc.collect()
    require(
        all(summary.resource_counts.get(family, 0) > 0 for family in RESOURCE_TYPES),
        "apn_namci_directory_roster_unpublishable",
    )
    manifest_by_field = _build_complete_manifest(
        store,
        receipt_by_field,
        transport_metrics,
        summary,
        is_retained_reuse=is_retained_reuse,
    )
    store.write_complete(manifest_by_field)
    await _emit_progress(
        progress_callback,
        {
            "apn_namci_npi_resolution": summary.npi_resolution_by_tier,
            "apn_namci_resource_counts": summary.resource_counts,
        },
    )
    return CompletedApnNamciCapture(path=store.path, manifest_by_field=manifest_by_field, capture_id=store.capture_id)


async def capture_apn_namci_directory(
    *,
    directory,
    root_run_id: str,
    proxy_binding=None,
    pause_callback=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: ApnNamciCaptureOptions | None = None,
) -> CompletedApnNamciCapture:
    """Capture APN (NAMCI) providers and facilities with resumable SQLite checkpointing and M5 staging."""

    async def _default_cancel() -> None:
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = ApnNamciCaptureOptions() if options is None else options
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = ApnNamciCaptureStore(
        store_root,
        root_run_id,
        require_retained=require_retained,
        allow_incomplete_resume=resolved.allow_incomplete_resume,
    )
    store.acquire_lock()
    try:
        if completed_manifest := store.load_complete():
            return CompletedApnNamciCapture(
                path=store.path, manifest_by_field=completed_manifest, capture_id=store.capture_id
            )
        return await _finalize_apn_namci_capture(
            store,
            directory,
            proxy_binding=proxy_binding,
            pause_callback=pause_callback,
            resolved=resolved,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
        )
    finally:
        store.release_lock()
