# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive multi-network capture, SQLite checkpointing, and Stage-2 NPI resolution for Zelis."""

from __future__ import annotations

import asyncio
import gc
import hashlib
import string
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.vsp_directory_contract import canonical_json
from process.zelis_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_ORIGIN_REQUESTS,
    MAX_PROXY_CONCURRENCY,
    NETWORK_SPECS,
    ORG_NAME,
    PREFIX,
    RESOURCE_TYPES,
    RESULT_CAP_THRESHOLD,
    SOURCE_ID,
    TRANSPORT,
    URN,
    build_counties_url,
    build_search_url,
    build_states_url,
    network_spec_for_slug,
    parse_counties_response,
    parse_search_response,
    parse_states_response,
    require,
)
from process.zelis_directory_http import ZelisHTTPTransport
from process.zelis_directory_normalization import (
    ZelisNormalizationSummary,
    extract_roster_index,
    write_normalized_families,
)
from process.zelis_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.zelis_directory_store import (
    CompletedZelisCapture,
    ZelisCaptureStore,
    ZelisPartition,
    configured_root,
    make_partition_key,
)

_LETTERS = tuple(string.ascii_uppercase)
_NON_SENTINEL_LETTERS = tuple(ch for ch in _LETTERS if ch != "X")
_X_TWO_LETTER_PREFIXES = tuple("X" + ch for ch in _LETTERS)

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
    "CompletedZelisCapture",
    "ZelisCaptureOptions",
    "ZelisCaptureStore",
    "ZelisHTTPTransport",
    "candidate_write_scope",
    "capture_zelis_directory",
    "configured_root",
]


@dataclass(frozen=True)
class ZelisCaptureOptions:
    """Optional configuration and dependency overrides for deterministic unit testing."""

    artifact_root: Path | None = None
    network_slugs: tuple[str, ...] | None = None
    max_concurrency: int = MAX_PROXY_CONCURRENCY
    max_origin_requests: int = MAX_ORIGIN_REQUESTS
    transport_factory: Any = ZelisHTTPTransport
    http_overrides_by_key: dict[str, Any] | None = None
    npi_resolver: Any = None
    cap_threshold: int = RESULT_CAP_THRESHOLD


async def _emit_progress(progress_callback, event_by_field: dict[str, Any]) -> None:
    if progress_callback is None:
        return
    maybe_coro = progress_callback(event_by_field)
    if asyncio.iscoroutine(maybe_coro):
        await maybe_coro


def _resolve_network_slugs(options: ZelisCaptureOptions) -> tuple[str, ...]:
    if options.network_slugs is None:
        return tuple(spec.slug for spec in NETWORK_SPECS)
    slugs = tuple(dict.fromkeys(options.network_slugs))
    require(bool(slugs), "zelis_directory_networks_empty")
    for slug in slugs:
        network_spec_for_slug(slug)
    return slugs


def _plan_identity(network_slugs: tuple[str, ...]) -> str:
    return canonical_json(
        {
            "adapter_id": ADAPTER_ID,
            "coverage_mode": COVERAGE_MODE,
            "networks": list(network_slugs),
        }
    )


def _child_letter_partitions(partition: ZelisPartition, prefixes: list[str], next_depth: int) -> list[ZelisPartition]:
    return [
        ZelisPartition(
            partition_key=make_partition_key(
                partition.network_slug, partition.search_kind, partition.state_code, partition.county, prefix
            ),
            network_slug=partition.network_slug,
            search_kind=partition.search_kind,
            state_code=partition.state_code,
            county=partition.county,
            name_prefix=prefix,
            depth=next_depth,
        )
        for prefix in prefixes
    ]


def _child_county_partitions(partition: ZelisPartition, counties: tuple[str, ...]) -> list[ZelisPartition]:
    return [
        ZelisPartition(
            partition_key=make_partition_key(
                partition.network_slug, partition.search_kind, partition.state_code, county_name, ""
            ),
            network_slug=partition.network_slug,
            search_kind=partition.search_kind,
            state_code=partition.state_code,
            county=county_name,
            name_prefix="",
            depth=1,
        )
        for county_name in counties
    ]


class _AdaptivePartitionRunner:
    """Drive state -> county -> letter -> 2-letter adaptive partitioning with SQLite persistence."""

    def __init__(
        self,
        store: ZelisCaptureStore,
        transport,
        network_slugs: tuple[str, ...],
        *,
        options: ZelisCaptureOptions,
        progress_callback,
        check_cancel,
    ):
        self.store = store
        self.transport = transport
        self.network_slugs = network_slugs
        self.options = options
        self.progress_callback = progress_callback
        self.check_cancel = check_cancel
        self.state_id_by_code: dict[str, int] = {}
        self._county_locks_by_state: dict[int, asyncio.Lock] = {}
        self._store_lock = asyncio.Lock()

    async def _ensure_states(self) -> None:
        states = self.store.load_states()
        if not states:
            await _emit_progress(self.progress_callback, {"phase": "discover_states"})
            raw_bytes, _sha = await self.transport.get_json_bytes(build_states_url())
            states = parse_states_response(raw_bytes)
            self.store.save_states(states)
        self.state_id_by_code = {state.state_code: state.state_id for state in states}
        seed_partitions: list[ZelisPartition] = []
        for slug in self.network_slugs:
            net_spec = network_spec_for_slug(slug)
            for search_kind in net_spec.search_kinds:
                for state in states:
                    seed_partitions.append(
                        ZelisPartition(
                            partition_key=make_partition_key(slug, search_kind, state.state_code, "", ""),
                            network_slug=slug,
                            search_kind=search_kind,
                            state_code=state.state_code,
                            county="",
                            name_prefix="",
                            depth=0,
                        )
                    )
        self.store.enqueue_partitions(seed_partitions)

    async def _get_state_counties(self, state_code: str) -> tuple[str, ...]:
        state_id = self.state_id_by_code[state_code]
        lock = self._county_locks_by_state.setdefault(state_id, asyncio.Lock())
        async with lock:
            async with self._store_lock:
                if self.store.has_counties_loaded(state_id):
                    return self.store.load_counties(state_id)
            raw_bytes, _sha = await self.transport.get_json_bytes(build_counties_url(state_id))
            counties = parse_counties_response(raw_bytes)
            async with self._store_lock:
                self.store.save_counties(state_id, counties)
            return counties

    async def _subdivide_partition(self, partition: ZelisPartition) -> list[ZelisPartition]:
        if partition.depth == 0:
            counties = await self._get_state_counties(partition.state_code)
            if counties:
                return _child_county_partitions(partition, counties)
            # Zelis treats literal "X" as an empty parameter, so expand X directly to XA..XZ.
            return [
                *_child_letter_partitions(partition, list(_NON_SENTINEL_LETTERS), next_depth=1),
                *_child_letter_partitions(partition, list(_X_TWO_LETTER_PREFIXES), next_depth=3),
            ]
        if partition.depth == 1 and not partition.name_prefix:
            return [
                *_child_letter_partitions(partition, list(_NON_SENTINEL_LETTERS), next_depth=2),
                *_child_letter_partitions(partition, list(_X_TWO_LETTER_PREFIXES), next_depth=3),
            ]
        if partition.depth <= 2 and len(partition.name_prefix) == 1:
            two_letter_prefixes = [partition.name_prefix + ch for ch in _LETTERS]
            return _child_letter_partitions(partition, two_letter_prefixes, next_depth=3)
        return []

    async def _process_one_partition(self, partition: ZelisPartition, queue: asyncio.Queue) -> None:
        await self.check_cancel()
        net_spec = network_spec_for_slug(partition.network_slug)
        url = build_search_url(
            net_spec,
            partition.search_kind,
            partition.state_code,
            county=partition.county,
            name_prefix=partition.name_prefix,
        )
        raw_bytes, response_sha256 = await self.transport.get_json_bytes(url)
        entries = parse_search_response(raw_bytes)
        child_partitions: list[ZelisPartition] = []
        status = "complete"
        if len(entries) >= self.options.cap_threshold:
            child_partitions = await self._subdivide_partition(partition)
            if child_partitions:
                status = "split"
        async with self._store_lock:
            self.store.record_partition_outcome(
                partition,
                entries,
                status=status,
                response_sha256=response_sha256,
                child_partitions=child_partitions,
            )
        for child in child_partitions:
            queue.put_nowait(child)

    async def execute_partitions(self) -> None:
        """Execute all pending adaptive partitions with bounded concurrency."""
        await self._ensure_states()
        pending = self.store.pending_partitions()
        if not pending:
            return
        await _emit_progress(
            self.progress_callback,
            {"phase": "capture_partitions", "pending_partitions": len(pending)},
        )
        queue: asyncio.Queue[ZelisPartition] = asyncio.Queue()
        for part in pending:
            queue.put_nowait(part)

        worker_count = max(1, min(int(self.options.max_concurrency), max(1, len(pending))))

        async def _worker() -> None:
            while True:
                try:
                    partition = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    await self._process_one_partition(partition, queue)
                finally:
                    queue.task_done()

        while not queue.empty():
            batch_workers = max(1, min(worker_count, queue.qsize()))
            try:
                async with asyncio.TaskGroup() as group:
                    for _ in range(batch_workers):
                        group.create_task(_worker())
            except ExceptionGroup as exc_group:
                raise exc_group.exceptions[0] from None


async def _close_transport(transport) -> None:
    if close_fn := getattr(transport, "close", None):
        maybe_coro = close_fn()
        if asyncio.iscoroutine(maybe_coro):
            await maybe_coro


async def _ensure_raw_capture(
    store: ZelisCaptureStore,
    network_slugs: tuple[str, ...],
    *,
    proxy_binding,
    pause,
    options: ZelisCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> tuple[bool, dict[str, Any]]:
    if store.get_meta("capture_complete") == "1":
        return True, {"origin_requests": 0, "proxy_deferrals": 0, "distinct_proxies_used": 0}
    require(not require_retained or store.has_existing_checkpoint, "zelis_directory_retained_capture_required")

    prior_requests = int(store.get_meta("origin_requests", "0") or "0")
    require(prior_requests <= options.max_origin_requests, "zelis_directory_request_budget_exceeded")
    remaining_requests = options.max_origin_requests - prior_requests

    def _persist_request_count(attempt_requests: int) -> None:
        recorded = int(store.get_meta("origin_requests", "0") or "0")
        updated = max(recorded, prior_requests + max(0, int(attempt_requests)))
        if updated > recorded:
            store.set_meta("origin_requests", str(updated))

    http_overrides_by_key = dict(options.http_overrides_by_key or {})
    http_overrides_by_key.setdefault("on_request_reserve", _persist_request_count)
    transport = options.transport_factory(
        proxy_binding,
        pause=pause,
        max_requests=remaining_requests,
        max_concurrency=options.max_concurrency,
        cancel_check=check_cancel,
        overrides_by_key=http_overrides_by_key,
    )
    try:
        runner = _AdaptivePartitionRunner(
            store,
            transport,
            network_slugs,
            options=options,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
        )
        await runner.execute_partitions()
        _persist_request_count(int(getattr(transport, "origin_requests", 0)))
        total_requests = int(store.get_meta("origin_requests", "0") or "0")
        store.set_meta("capture_complete", "1")
        snapshot_fn = getattr(transport, "transport_snapshot", None)
        transport_stats = dict(snapshot_fn()) if callable(snapshot_fn) else {}
        transport_stats["origin_requests"] = total_requests
        return False, transport_stats
    finally:
        try:
            _persist_request_count(int(getattr(transport, "origin_requests", 0)))
        finally:
            await _close_transport(transport)


async def _resolve_clinician_npis(
    directory,
    roster,
    *,
    options: ZelisCaptureOptions,
    check_cancel,
) -> dict[tuple[str, str], tuple[str | None, str]]:
    if not roster.clinician_entries:
        return {}
    if options.npi_resolver is not None:
        resolved_tuples = await options.npi_resolver(roster.offices_by_id, roster.clinician_entries)
        return {(office_id, provider_id): (npi, tier) for office_id, provider_id, npi, tier in resolved_tuples}

    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    reference_index = await load_reference_index_from_db(
        directory, roster.offices_by_id, roster.clinician_entries, keys_by_office, check_cancel
    )
    await check_cancel()
    resolved_tuples = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, reference_index
    )
    return {(office_id, provider_id): (npi, tier) for office_id, provider_id, npi, tier in resolved_tuples}


def _build_complete_manifest(
    store: ZelisCaptureStore,
    network_slugs: tuple[str, ...],
    roster,
    summary: ZelisNormalizationSummary,
    *,
    is_retained_reuse: bool,
    transport_stats_by_field: dict[str, Any],
) -> dict[str, Any]:
    raw_sha256 = store.raw_digest()
    capture_sha256 = hashlib.sha256(
        canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "raw_sha256": raw_sha256,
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
        "networks_captured": list(network_slugs),
        "origin_requests": 0 if is_retained_reuse else int(store.get_meta("origin_requests", "0") or "0"),
        "raw_sha256": raw_sha256,
        "capture_sha256": capture_sha256,
        "partition_summary": store.partition_summary(),
        "transport_summary": transport_stats_by_field,
        "source_entry_counts": {
            "raw_rows_processed": roster.raw_rows_processed,
            "clinician_rows_processed": roster.clinician_rows_processed,
            "facility_hospital_rows_processed": roster.facility_hospital_rows_processed,
        },
        "total_offices": summary.total_offices,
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


async def _finalize_zelis_capture(
    store: ZelisCaptureStore,
    directory,
    *,
    proxy_binding,
    pause,
    options: ZelisCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> CompletedZelisCapture:
    network_slugs = _resolve_network_slugs(options)
    is_retained_reuse, transport_stats = await _ensure_raw_capture(
        store,
        network_slugs,
        proxy_binding=proxy_binding,
        pause=pause,
        options=options,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
        require_retained=require_retained,
    )
    await check_cancel()
    roster = extract_roster_index(store.iter_raw_entries())
    await _emit_progress(
        progress_callback,
        {
            "phase": "resolve_zelis_npis",
            "total_offices": len(roster.offices_by_id),
            "clinician_office_pairs": len(roster.clinician_entries),
        },
    )
    resolutions_by_pair = await _resolve_clinician_npis(directory, roster, options=options, check_cancel=check_cancel)
    await check_cancel()
    await _emit_progress(progress_callback, {"phase": "normalize_m5_resources"})
    summary = write_normalized_families(store.normalized_dir, roster, resolutions_by_pair)
    manifest_by_field = _build_complete_manifest(
        store,
        network_slugs,
        roster,
        summary,
        is_retained_reuse=is_retained_reuse,
        transport_stats_by_field=transport_stats,
    )
    del roster, resolutions_by_pair
    gc.collect()
    store.write_complete(manifest_by_field)
    await _emit_progress(
        progress_callback,
        {
            "zelis_npi_resolution": summary.npi_resolution_by_tier,
            "zelis_resource_counts": summary.resource_counts,
        },
    )
    return CompletedZelisCapture(path=store.path, manifest_by_field=manifest_by_field, capture_id=store.capture_id)


async def capture_zelis_directory(
    *,
    directory,
    root_run_id: str,
    proxy_binding=None,
    pause=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: ZelisCaptureOptions | None = None,
) -> CompletedZelisCapture:
    """Capture all Zelis public networks adaptively, resolve NPIs, and stage Plan-Net M5 NDJSON."""

    async def _default_cancel() -> None:
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = ZelisCaptureOptions() if options is None else options
    network_slugs = _resolve_network_slugs(resolved)
    plan_identity = _plan_identity(network_slugs)
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = ZelisCaptureStore(store_root, root_run_id, plan_identity, require_retained=require_retained)
    store.acquire_lock()
    try:
        if completed_manifest := store.load_complete():
            return CompletedZelisCapture(
                path=store.path, manifest_by_field=completed_manifest, capture_id=store.capture_id
            )
        return await _finalize_zelis_capture(
            store,
            directory,
            proxy_binding=proxy_binding,
            pause=pause,
            options=resolved,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
            require_retained=require_retained,
        )
    finally:
        store.release_lock()
