# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable multi-network capture, zero-fetch retry, and Stage-2 NPI resolution for PHP KC."""

from __future__ import annotations

import asyncio
import gc
import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiohttp

from process.phpkc_directory_contract import (
    ADAPTER_ID,
    ANCHORS_BY_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    KC_ANCHOR,
    MAX_PREFIX_DEPTH,
    NETWORK_SPECS,
    ORG_NAME,
    PREFIX,
    PREFIX_ALPHABET,
    PROVIDER_TYPE_IDS,
    REMOTE_COVERAGE_MILES_THRESHOLD,
    RESOURCE_TYPES,
    SOURCE_ID,
    SPECIALTY_BATCH_SIZE,
    SUBDIVIDE_ROW_THRESHOLD,
    SUPPLEMENTAL_ANCHORS,
    TRANSPORT,
    URN,
    PhpkcNetworkSpec,
    PhpkcSliceOversizedError,
    haversine_miles,
    parse_provider_search_response,
    parse_search_entry,
    parse_specialty_list_response,
    require,
)
from process.phpkc_directory_http import PhpkcHTTPTransport
from process.phpkc_directory_normalization import (
    PhpkcNormalizationSummary,
    PhpkcRosterIndex,
    extract_roster_index,
    write_normalized_families,
)
from process.phpkc_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.phpkc_directory_store import (
    CompletedPhpkcCapture,
    PhpkcCaptureStore,
    PhpkcSliceSpec,
    compute_capture_sha256,
    configured_root,
    make_slice_key,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.vsp_directory_contract import canonical_json

__all__ = [
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "ORG_NAME",
    "PREFIX",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "CompletedPhpkcCapture",
    "PhpkcCaptureOptions",
    "PhpkcCaptureStore",
    "candidate_write_scope",
    "capture_phpkc_directory",
    "configured_root",
]


@dataclass(frozen=True)
class PhpkcCaptureOptions:
    """Optional dependency and scope overrides for deterministic unit testing."""

    artifact_root: Path | None = None
    session: aiohttp.ClientSession | None = None
    transport_factory: Any = PhpkcHTTPTransport
    transport_overrides: dict[str, Any] | None = None
    network_specs: tuple[PhpkcNetworkSpec, ...] = NETWORK_SPECS
    include_blank_specialty_fallback: bool = False
    specialty_batch_size: int = SPECIALTY_BATCH_SIZE
    check_regional_anchors: bool = True
    force_regional_anchors: bool = False
    subdivide_row_threshold: int = SUBDIVIDE_ROW_THRESHOLD
    npi_resolver: Any = None


async def _emit_progress(progress_callback: Any, event_by_field: dict[str, Any]) -> None:
    if progress_callback is None:
        return
    maybe_coro = progress_callback(event_by_field)
    if asyncio.iscoroutine(maybe_coro):
        await maybe_coro


def _build_anchor_slices(
    network_specs: tuple[PhpkcNetworkSpec, ...],
    specialties_by_type: dict[str, list[str]],
    anchor_id: str,
    *,
    include_blank_fallback: bool,
    specialty_batch_size: int = SPECIALTY_BATCH_SIZE,
) -> list[PhpkcSliceSpec]:
    batch_size = max(1, int(specialty_batch_size))
    planned_slices: list[PhpkcSliceSpec] = []
    for spec in network_specs:
        specialty_ids = list(specialties_by_type.get(spec.provider_type_id, ()))
        for offset in range(0, len(specialty_ids), batch_size):
            batched_specialty_id = ",".join(specialty_ids[offset : offset + batch_size])
            planned_slices.append(
                PhpkcSliceSpec(
                    slice_key=make_slice_key(spec.directory_id, batched_specialty_id, "", anchor_id),
                    directory_id=spec.directory_id,
                    provider_type_id=spec.provider_type_id,
                    specialty_id=batched_specialty_id,
                    name_prefix="",
                    anchor_id=anchor_id,
                )
            )
        if include_blank_fallback:
            for prefix_char in PREFIX_ALPHABET:
                planned_slices.append(
                    PhpkcSliceSpec(
                        slice_key=make_slice_key(spec.directory_id, "", prefix_char, anchor_id),
                        directory_id=spec.directory_id,
                        provider_type_id=spec.provider_type_id,
                        specialty_id="",
                        name_prefix=prefix_char,
                        anchor_id=anchor_id,
                    )
                )
    return planned_slices


def _specialty_parts(specialty_id: str) -> list[str]:
    return [part for part in specialty_id.split(",") if part]


def _can_subdivide_slice(slice_spec: PhpkcSliceSpec) -> bool:
    if len(_specialty_parts(slice_spec.specialty_id)) > 1:
        return True
    return len(slice_spec.name_prefix) < MAX_PREFIX_DEPTH


def _child_prefix_slices(parent_spec: PhpkcSliceSpec) -> list[PhpkcSliceSpec]:
    return [
        PhpkcSliceSpec(
            slice_key=make_slice_key(
                parent_spec.directory_id,
                parent_spec.specialty_id,
                parent_spec.name_prefix + next_char,
                parent_spec.anchor_id,
            ),
            directory_id=parent_spec.directory_id,
            provider_type_id=parent_spec.provider_type_id,
            specialty_id=parent_spec.specialty_id,
            name_prefix=parent_spec.name_prefix + next_char,
            anchor_id=parent_spec.anchor_id,
        )
        for next_char in PREFIX_ALPHABET
    ]


def _subdivide_slice(slice_spec: PhpkcSliceSpec) -> list[PhpkcSliceSpec]:
    parts = _specialty_parts(slice_spec.specialty_id)
    if len(parts) > 1:
        midpoint = len(parts) // 2
        return [
            PhpkcSliceSpec(
                slice_key=make_slice_key(
                    slice_spec.directory_id,
                    ",".join(child_parts),
                    slice_spec.name_prefix,
                    slice_spec.anchor_id,
                ),
                directory_id=slice_spec.directory_id,
                provider_type_id=slice_spec.provider_type_id,
                specialty_id=",".join(child_parts),
                name_prefix=slice_spec.name_prefix,
                anchor_id=slice_spec.anchor_id,
            )
            for child_parts in (parts[:midpoint], parts[midpoint:])
        ]
    if len(slice_spec.name_prefix) < MAX_PREFIX_DEPTH:
        return _child_prefix_slices(slice_spec)
    return []


async def _ensure_specialties(
    store: PhpkcCaptureStore,
    transport: Any,
    network_specs: tuple[PhpkcNetworkSpec, ...],
    check_cancel: Any,
) -> dict[str, list[str]]:
    if cached_json := store.get_meta("specialties_json"):
        decoded = json.loads(cached_json)
        require(type(decoded) is dict, "phpkc_directory_raw_corrupted")
        return {str(key): [str(val) for val in vals] for key, vals in decoded.items()}

    needed_types = tuple(pt for pt in PROVIDER_TYPE_IDS if any(spec.provider_type_id == pt for spec in network_specs))
    specialties_by_type: dict[str, list[str]] = {}
    for provider_type_id in needed_types:
        await check_cancel()
        raw_bytes = await transport.fetch_specialties(provider_type_id)
        parsed_specs = parse_specialty_list_response(raw_bytes)
        specialties_by_type[provider_type_id] = [item.specialty_id for item in parsed_specs]
    store.set_meta("specialties_json", canonical_json(specialties_by_type))
    return specialties_by_type


async def _execute_slice(
    store: PhpkcCaptureStore,
    transport: Any,
    slice_spec: PhpkcSliceSpec,
    *,
    subdivide_threshold: int,
) -> list[PhpkcSliceSpec]:
    anchor = ANCHORS_BY_ID[slice_spec.anchor_id]
    can_subdivide = _can_subdivide_slice(slice_spec)
    is_batched_specialty = len(_specialty_parts(slice_spec.specialty_id)) > 1
    try:
        raw_bytes = await transport.fetch_search_slice(
            directory_id=slice_spec.directory_id,
            provider_type_id=slice_spec.provider_type_id,
            specialty_id=slice_spec.specialty_id,
            last_or_facility_name=slice_spec.name_prefix,
            anchor=anchor,
            slice_key=slice_spec.slice_key,
            allow_timeout_subdivide=is_batched_specialty,
        )
    except PhpkcSliceOversizedError:
        if not can_subdivide:
            raise
        children = _subdivide_slice(slice_spec)
        store.mark_slice_subdivided(slice_spec.slice_key, children)
        return children

    validated_entries = parse_provider_search_response(raw_bytes, directory_id=slice_spec.directory_id)
    if can_subdivide and len(validated_entries) >= subdivide_threshold:
        children = _subdivide_slice(slice_spec)
        store.mark_slice_subdivided(slice_spec.slice_key, children)
        return children

    response_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    store.record_slice_done(slice_spec, validated_entries, response_sha256)
    return []


async def _drain_pending_slices(
    store: PhpkcCaptureStore,
    transport: Any,
    *,
    subdivide_threshold: int,
    check_cancel: Any,
    progress_callback: Any,
) -> None:
    pending_list = store.pending_slices()
    if not pending_list:
        return
    queue: asyncio.Queue[PhpkcSliceSpec] = asyncio.Queue()
    for slice_spec in pending_list:
        queue.put_nowait(slice_spec)

    worker_count = max(1, min(int(getattr(transport, "recommended_concurrency", 4)), len(pending_list)))
    completed_counts = [0]

    async def _worker() -> None:
        while True:
            await check_cancel()
            try:
                current_slice = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                child_specs = await _execute_slice(
                    store, transport, current_slice, subdivide_threshold=subdivide_threshold
                )
                for child in child_specs:
                    queue.put_nowait(child)
                completed_counts[0] += 1
                if completed_counts[0] % 10 == 0:
                    await _emit_progress(
                        progress_callback,
                        {"phase": "sweep_slices", **store.slice_progress_counts()},
                    )
            finally:
                queue.task_done()

    try:
        async with asyncio.TaskGroup() as task_group:
            for _ in range(worker_count):
                task_group.create_task(_worker())
    except ExceptionGroup as failure:
        raise failure.exceptions[0] from None


def _max_distance_from_kc(store: PhpkcCaptureStore) -> float:
    furthest_miles = 0.0
    for directory_id, raw_entry in store.iter_raw_entries():
        parsed = parse_search_entry(raw_entry, directory_id=directory_id)
        clinic = parsed.clinic
        if clinic.latitude is None or clinic.longitude is None:
            continue
        distance_miles = haversine_miles(KC_ANCHOR.latitude, KC_ANCHOR.longitude, clinic.latitude, clinic.longitude)
        if distance_miles > furthest_miles:
            furthest_miles = distance_miles
    return furthest_miles


async def _sweep_regional_anchors_if_needed(
    store: PhpkcCaptureStore,
    transport: Any,
    specialties_by_type: dict[str, list[str]],
    *,
    options: PhpkcCaptureOptions,
    progress_callback: Any,
    check_cancel: Any,
) -> None:
    if not options.check_regional_anchors or store.get_meta("regional_anchors_checked") == "1":
        return
    needs_regional = options.force_regional_anchors or (_max_distance_from_kc(store) < REMOTE_COVERAGE_MILES_THRESHOLD)
    if needs_regional:
        extra_slices: list[PhpkcSliceSpec] = []
        for anchor in SUPPLEMENTAL_ANCHORS:
            extra_slices.extend(
                _build_anchor_slices(
                    options.network_specs,
                    specialties_by_type,
                    anchor.anchor_id,
                    include_blank_fallback=options.include_blank_specialty_fallback,
                    specialty_batch_size=options.specialty_batch_size,
                )
            )
        store.enqueue_slices(extra_slices)
        await _emit_progress(progress_callback, {"phase": "sweep_regional_anchors", **store.slice_progress_counts()})
        await _drain_pending_slices(
            store,
            transport,
            subdivide_threshold=options.subdivide_row_threshold,
            check_cancel=check_cancel,
            progress_callback=progress_callback,
        )
    store.set_meta("regional_anchors_checked", "1")


def _ensure_kc_slices_planned(
    store: PhpkcCaptureStore,
    specialties_by_type: dict[str, list[str]],
    options: PhpkcCaptureOptions,
) -> None:
    if store.get_meta("kc_slices_planned") == "1":
        return
    kc_slices = _build_anchor_slices(
        options.network_specs,
        specialties_by_type,
        KC_ANCHOR.anchor_id,
        include_blank_fallback=options.include_blank_specialty_fallback,
        specialty_batch_size=options.specialty_batch_size,
    )
    store.enqueue_slices(kc_slices)
    store.set_meta("kc_slices_planned", "1")


async def _run_raw_sweep(
    store: PhpkcCaptureStore,
    *,
    proxy_binding: Any,
    pause: Any,
    options: PhpkcCaptureOptions,
    progress_callback: Any,
    check_cancel: Any,
) -> tuple[str, int, dict[str, Any]]:
    """Run specialty discovery, KC slice sweeps, optional regional anchors, and seal raw SQLite."""
    owned_session = aiohttp.ClientSession() if options.session is None else None
    client_session = owned_session if owned_session is not None else options.session
    try:
        transport = options.transport_factory(
            client_session,
            proxy_binding,
            pause=pause,
            cancel_check=check_cancel,
            overrides_by_key=options.transport_overrides,
        )
        await _emit_progress(progress_callback, {"phase": "discover_specialties"})
        specialties_by_type = await _ensure_specialties(store, transport, options.network_specs, check_cancel)
        _ensure_kc_slices_planned(store, specialties_by_type, options)
        await _emit_progress(progress_callback, {"phase": "sweep_kc_slices", **store.slice_progress_counts()})
        await _drain_pending_slices(
            store,
            transport,
            subdivide_threshold=options.subdivide_row_threshold,
            check_cancel=check_cancel,
            progress_callback=progress_callback,
        )
        await _sweep_regional_anchors_if_needed(
            store,
            transport,
            specialties_by_type,
            options=options,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
        )
        origin_requests = int(getattr(transport, "origin_requests", 0))
        snapshot_fn = getattr(transport, "transport_snapshot", None)
        transport_stats = snapshot_fn() if callable(snapshot_fn) else {"origin_requests": origin_requests}
    finally:
        if owned_session is not None:
            await owned_session.close()

    progress_counts = store.slice_progress_counts()
    require(progress_counts["pending"] == 0, "phpkc_directory_slices_incomplete")
    require(progress_counts["raw_entries"] > 0, "phpkc_directory_capture_empty")
    raw_sha256 = store.compute_raw_digest()
    store.mark_raw_complete(raw_sha256, origin_requests)
    return raw_sha256, origin_requests, transport_stats


async def _ensure_raw_capture(
    store: PhpkcCaptureStore,
    *,
    proxy_binding: Any,
    pause: Any,
    options: PhpkcCaptureOptions,
    progress_callback: Any,
    check_cancel: Any,
) -> tuple[str, int, bool, dict[str, Any]]:
    if store.is_raw_complete():
        stored_sha256 = store.get_meta("raw_sha256")
        computed_sha256 = store.compute_raw_digest()
        require(bool(stored_sha256) and stored_sha256 == computed_sha256, "phpkc_directory_raw_digest_mismatch")
        return computed_sha256, 0, True, {"origin_requests": 0, "retained_raw_reused": True}
    raw_sha256, origin_requests, transport_stats = await _run_raw_sweep(
        store,
        proxy_binding=proxy_binding,
        pause=pause,
        options=options,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
    )
    return raw_sha256, origin_requests, False, transport_stats


async def _resolve_clinician_npis(
    directory: Any,
    roster: PhpkcRosterIndex,
    *,
    options: PhpkcCaptureOptions,
    check_cancel: Any,
) -> dict[tuple[str, str], tuple[str | None, str]]:
    if not roster.clinician_entries:
        return {}
    if options.npi_resolver is not None:
        resolved_tuples = await options.npi_resolver(roster.offices_by_id, roster.clinician_entries)
        return {(office_id, provider_key): (npi, tier) for office_id, provider_key, npi, tier in resolved_tuples}

    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    reference_index = await load_reference_index_from_db(
        directory, roster.offices_by_id, roster.clinician_entries, keys_by_office, check_cancel
    )
    await check_cancel()
    resolved_tuples = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, reference_index
    )
    return {(office_id, provider_key): (npi, tier) for office_id, provider_key, npi, tier in resolved_tuples}


def _build_complete_manifest(
    store: PhpkcCaptureStore,
    roster: PhpkcRosterIndex,
    summary: PhpkcNormalizationSummary,
    *,
    raw_sha256: str,
    origin_requests: int,
    is_retained_reuse: bool,
    transport_stats: dict[str, Any],
) -> dict[str, Any]:
    capture_sha256 = compute_capture_sha256(raw_sha256, summary.outputs_by_family)
    return {
        "adapter_id": ADAPTER_ID,
        "source_id": SOURCE_ID,
        "root_run_id": store.root_run_id,
        "capture_id": store.capture_id,
        "normalized_output_only": True,
        "retained_raw_reused": is_retained_reuse,
        "origin_requests": origin_requests,
        "raw_sha256": raw_sha256,
        "capture_sha256": capture_sha256,
        "slice_counts": store.slice_progress_counts(),
        "network_entry_counts": roster.network_entry_counts,
        "nucc_from_address1_count": roster.nucc_from_address1_count,
        "omitted_unusable_clinicians": roster.omitted_unusable_clinicians,
        "distinct_states": list(roster.distinct_states),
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
        "transport": transport_stats,
        "completed_at": datetime.now(UTC).isoformat(),
    }


async def _finalize_phpkc_capture(
    store: PhpkcCaptureStore,
    directory: Any,
    *,
    proxy_binding: Any,
    pause: Any,
    resolved: PhpkcCaptureOptions,
    progress_callback: Any,
    check_cancel: Any,
) -> CompletedPhpkcCapture:
    store.open_db()
    raw_sha256, origin_requests, is_retained_reuse, transport_stats = await _ensure_raw_capture(
        store,
        proxy_binding=proxy_binding,
        pause=pause,
        options=resolved,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
    )
    await check_cancel()
    parsed_entries = [
        parse_search_entry(raw_entry, directory_id=directory_id) for directory_id, raw_entry in store.iter_raw_entries()
    ]
    roster = extract_roster_index(parsed_entries)
    del parsed_entries
    require(len(roster.offices_by_id) > 0, "phpkc_directory_offices_empty")
    await _emit_progress(
        progress_callback,
        {
            "phase": "resolve_npis",
            "total_offices": len(roster.offices_by_id),
            "clinician_office_pairs": roster.clinician_office_pairs,
        },
    )
    resolutions_by_pair = await _resolve_clinician_npis(directory, roster, options=resolved, check_cancel=check_cancel)
    await check_cancel()
    await _emit_progress(progress_callback, {"phase": "normalize_m5_resources"})
    summary = write_normalized_families(store.normalized_dir, roster, resolutions_by_pair)
    manifest_by_field = _build_complete_manifest(
        store,
        roster,
        summary,
        raw_sha256=raw_sha256,
        origin_requests=origin_requests,
        is_retained_reuse=is_retained_reuse,
        transport_stats=transport_stats,
    )
    del roster, resolutions_by_pair
    gc.collect()
    store.write_complete(manifest_by_field)
    await _emit_progress(
        progress_callback,
        {
            "phpkc_npi_resolution": summary.npi_resolution_by_tier,
            "phpkc_resource_counts": summary.resource_counts,
        },
    )
    return CompletedPhpkcCapture(path=store.path, manifest_by_field=manifest_by_field, capture_id=store.capture_id)


async def capture_phpkc_directory(
    *,
    directory: Any,
    root_run_id: str,
    proxy_binding: Any = None,
    pause: Any = None,
    progress_callback: Any = None,
    cancel_check: Any = None,
    require_retained: bool = False,
    options: PhpkcCaptureOptions | None = None,
) -> CompletedPhpkcCapture:
    """Capture all five PHP KC networks with SQLite resumability, resolve NPIs, and stage M5 NDJSON."""

    async def _default_cancel() -> None:
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = PhpkcCaptureOptions() if options is None else options
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = PhpkcCaptureStore(store_root, root_run_id, require_retained=require_retained)
    store.acquire_lock()
    try:
        if completed_manifest := store.load_complete():
            return CompletedPhpkcCapture(
                path=store.path, manifest_by_field=completed_manifest, capture_id=store.capture_id
            )
        return await _finalize_phpkc_capture(
            store,
            directory,
            proxy_binding=proxy_binding,
            pause=pause,
            resolved=resolved,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
        )
    finally:
        store.release_lock()
