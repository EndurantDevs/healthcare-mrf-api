# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable complete capture for the United Concordia dental directory."""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import aiohttp

from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.united_concordia_dental_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    JURISDICTIONS,
    MAX_PROXY_CONCURRENCY,
    NETWORK_SPECS,
    ORG_NAME,
    PAGE_SIZE,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    CountyPageQuery,
    parse_counties_response,
    parse_search_response,
    require,
    universe_digest,
)
from process.united_concordia_dental_directory_http import UnitedConcordiaHTTP
from process.united_concordia_dental_directory_normalization import UnitedConcordiaNormalizationAccumulator
from process.united_concordia_dental_directory_store import UnitedConcordiaCaptureStore, configured_root
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json

_PROGRESS_INTERVAL = 250


@dataclass(frozen=True)
class CompletedUnitedConcordiaCapture:
    """Immutable verified normalized output ready for isolated candidate COPY."""

    path: Path
    manifest: dict
    capture_id: str

    @property
    def proof(self) -> dict:
        """Return compact capture proof without provider rows or credentials."""
        return self.manifest["proof"]

    @property
    def resource_counts(self) -> dict[str, int]:
        """Return exact normalized resource counts across all M5 families."""
        return self.proof["resource_counts"]

    def iter_resources(self):
        """Stream sorted M5 resources while verifying each NDJSON digest and order."""
        proof_map = {key: field_val for key, field_val in self.proof.items() if key != "capture_sha256"}
        manifest_map = {**self.manifest, "proof": proof_map}
        require(
            self.manifest.get("capture_id") == self.capture_id
            and self.manifest.get("source_id") == SOURCE_ID
            and self.manifest.get("adapter_id") == ADAPTER_ID,
            "ucci_dental_capture_identity_changed",
        )
        require(
            hashlib.sha256(canonical_json(manifest_map).encode()).hexdigest() == self.proof["capture_sha256"],
            "ucci_dental_capture_manifest_changed",
        )
        require(set(self.resource_counts) == set(RESOURCE_TYPES), "ucci_dental_normalized_families_invalid")
        previous = None
        for family in sorted(RESOURCE_TYPES):
            descriptor = self.manifest["outputs"].get(family)
            if descriptor is None:
                require(self.resource_counts[family] == 0, "ucci_dental_normalized_output_missing")
                continue
            require(
                descriptor["filename"] == f"{family}-{descriptor['sha256']}.ndjson"
                and len(descriptor["sha256"]) == 64
                and all(ch in "0123456789abcdef" for ch in descriptor["sha256"]),
                "ucci_dental_normalized_output_invalid",
            )
            digest, count = hashlib.sha256(), 0
            with (self.path / "normalized" / descriptor["filename"]).open("rb") as stream:
                for line in stream:
                    digest.update(line)
                    resource = strict_json(line)
                    key = (resource.get("resourceType"), resource.get("id"))
                    require(
                        key[0] == family and type(key[1]) is str and (previous is None or key > previous),
                        "ucci_dental_normalized_order_invalid",
                    )
                    previous = key
                    count += 1
                    yield resource
            require(
                count == self.resource_counts[family] and digest.hexdigest() == descriptor["sha256"],
                "ucci_dental_normalized_output_changed",
            )


class _CaptureMetrics:
    """Track county enumeration, origin fetches, cache hits, and row totals."""

    def __init__(self, total_jurisdictions: int, total_networks: int):
        self.total_jurisdictions = total_jurisdictions
        self.total_networks = total_networks
        self.total_county_slices = 0
        self.completed_county_slices = 0
        self.last_reported_slices = 0
        self.origin_requests = 0
        self.cached_requests = 0
        self.extra_pages = 0
        self.total_rows_expected = 0
        self.total_rows_captured = 0


def _client_max_concurrency(http_client) -> int:
    return max(1, int(getattr(http_client, "max_concurrency", 1)))


async def _fetch_counties_or_replay(
    store: UnitedConcordiaCaptureStore,
    http_client: UnitedConcordiaHTTP,
    state: str,
    metrics: _CaptureMetrics,
) -> tuple[str, ...]:
    cached = store.lookup_counties(state)
    if cached is not None:
        metrics.cached_requests += 1
        decoded, _meta = cached
        return parse_counties_response(decoded)
    decoded, raw, provenance = await http_client.get_counties(state)
    counties = parse_counties_response(decoded)
    store.retain(raw, provenance)
    metrics.origin_requests += 1
    return counties


def _validate_page_window(query: CountyPageQuery, page):
    expected_rows = max(0, min(query.last, page.match_count) - query.first + 1)
    require(len(page.rows) == expected_rows, "ucci_dental_county_rows_incomplete")
    return page


async def _fetch_page_or_replay(
    query: CountyPageQuery,
    store: UnitedConcordiaCaptureStore,
    http_client: UnitedConcordiaHTTP,
    metrics: _CaptureMetrics,
):
    """Return one validated county page from retained SQLite or origin HTTP."""
    cached = store.lookup_page(query)
    if cached is not None:
        metrics.cached_requests += 1
        decoded, _meta = cached
        return _validate_page_window(query, parse_search_response(decoded))
    decoded, raw, provenance = await http_client.get_county_page(query)
    page = _validate_page_window(query, parse_search_response(decoded))
    store.retain(raw, provenance, commit=False)
    metrics.origin_requests += 1
    return page


async def _report_progress(callback, *, phase: str, metrics: _CaptureMetrics, accumulator=None, http_client=None):
    if callback is None:
        return
    progress_map = {
        "phase": phase,
        "completed_county_slices": metrics.completed_county_slices,
        "total_county_slices": metrics.total_county_slices,
        "origin_requests": metrics.origin_requests,
        "cached_requests": metrics.cached_requests,
        "extra_pages": metrics.extra_pages,
        "rows_captured": metrics.total_rows_captured,
        "practitioners_observed": 0 if accumulator is None else len(accumulator.practitioners),
        "locations_observed": 0 if accumulator is None else len(accumulator.locations),
    }
    if http_client is not None:
        progress_map["transport"] = http_client.transport_snapshot()
    await callback(progress_map)


def _finalize_capture(store: UnitedConcordiaCaptureStore, accumulator, metrics: _CaptureMetrics, *, transport=None):
    require(metrics.total_rows_captured == metrics.total_rows_expected, "ucci_dental_row_total_mismatch")
    require(
        metrics.completed_county_slices == metrics.total_county_slices,
        "ucci_dental_county_slice_total_mismatch",
    )
    outputs_by_family = {}
    counts_by_family = {}
    for family in sorted(RESOURCE_TYPES):
        descriptor = store.write_normalized_stream(family, accumulator.iter_family(family))
        counts_by_family[family] = descriptor["count"]
        if descriptor["count"] > 0:
            outputs_by_family[family] = descriptor
    proof_map = {
        "adapter_id": ADAPTER_ID,
        "normalized_output_only": True,
        "universe_sha256": store.universe_sha256,
        "total_jurisdictions": metrics.total_jurisdictions,
        "total_networks": metrics.total_networks,
        "county_slices_completed": metrics.completed_county_slices,
        "total_county_slices": metrics.total_county_slices,
        "origin_requests": metrics.origin_requests,
        "cached_requests": metrics.cached_requests,
        "extra_pages": metrics.extra_pages,
        "total_rows_expected": metrics.total_rows_expected,
        "total_rows_captured": metrics.total_rows_captured,
        "edition_as_of": datetime.now(UTC).date().isoformat(),
        "normalization_stats": dict(sorted(accumulator.stats.items())),
        "network_counts": accumulator.network_counts(),
        "resource_counts": counts_by_family,
    }
    if transport is not None:
        proof_map["transport"] = transport
    manifest_map = {
        "capture_id": store.capture_id,
        "source_id": SOURCE_ID,
        "adapter_id": ADAPTER_ID,
        "completed_at": datetime.now(UTC).isoformat(),
        "outputs": outputs_by_family,
        "proof": proof_map,
    }
    proof_map["capture_sha256"] = hashlib.sha256(canonical_json(manifest_map).encode()).hexdigest()
    store.write_complete(manifest_map)
    return CompletedUnitedConcordiaCapture(path=store.path, manifest=manifest_map, capture_id=store.capture_id)


async def _wait_existing_pause(store: UnitedConcordiaCaptureStore, http_client, proxy_binding):
    pause_state = store.pause_state()
    if pause_state is None:
        return
    cooldowns = pause_state.get("cooldowns")
    if (
        proxy_binding is not None
        and isinstance(cooldowns, (list, dict))
        and bool(cooldowns)
        and callable(getattr(proxy_binding, "restore_cooldowns", None))
    ):
        proxy_binding.restore_cooldowns(cooldowns)
    remaining = (datetime.fromisoformat(pause_state["not_before"]) - datetime.now(UTC)).total_seconds()
    if remaining > 0.0 and callable(getattr(http_client, "wait", None)):
        await http_client.wait(remaining)


async def _resolve_counties_by_state(
    jurisdictions: tuple[str, ...],
    store: UnitedConcordiaCaptureStore,
    client: UnitedConcordiaHTTP,
    metrics: _CaptureMetrics,
    cancel_check,
) -> dict[str, tuple[str, ...]]:
    counties_by_state: dict[str, tuple[str, ...]] = {}
    for state in jurisdictions:
        await cancel_check()
        counties = await _fetch_counties_or_replay(store, client, state, metrics)
        if counties:
            counties_by_state[state] = counties
    return counties_by_state


def _remaining_page_queries(first_query: CountyPageQuery, match_count: int):
    start = PAGE_SIZE + 1
    while start <= match_count:
        end = min(match_count, start + PAGE_SIZE - 1)
        yield CountyPageQuery(first_query.network_key, first_query.state, first_query.county, start, end)
        start = end + 1


async def _capture_remaining_pages(
    first_query: CountyPageQuery,
    match_count: int,
    first_rows_len: int,
    store: UnitedConcordiaCaptureStore,
    client: UnitedConcordiaHTTP,
    metrics: _CaptureMetrics,
    cancel_check,
):
    captured_for_slice = first_rows_len
    for query in _remaining_page_queries(first_query, match_count):
        await cancel_check()
        page = await _fetch_page_or_replay(query, store, client, metrics)
        metrics.extra_pages += 1
        if page.match_count != match_count:
            store.delete_county_slice(first_query.network_key, first_query.state, first_query.county)
            require(False, "ucci_dental_county_total_changed")
        captured_for_slice += len(page.rows)
        metrics.total_rows_captured += len(page.rows)
    require(captured_for_slice == match_count, "ucci_dental_county_rows_incomplete")


async def _capture_one_slice(
    query: CountyPageQuery,
    store: UnitedConcordiaCaptureStore,
    client: UnitedConcordiaHTTP,
    metrics: _CaptureMetrics,
    cancel_check,
):
    await cancel_check()
    page = await _fetch_page_or_replay(query, store, client, metrics)
    metrics.total_rows_expected += page.match_count
    metrics.total_rows_captured += len(page.rows)
    if page.match_count > len(page.rows):
        await _capture_remaining_pages(
            query,
            page.match_count,
            len(page.rows),
            store,
            client,
            metrics,
            cancel_check,
        )
    metrics.completed_county_slices += 1


async def _execute_county_sweeps(
    first_queries: tuple[CountyPageQuery, ...],
    store: UnitedConcordiaCaptureStore,
    client: UnitedConcordiaHTTP,
    metrics: _CaptureMetrics,
    *,
    progress_callback,
    cancel_check,
):
    """Stream county slices through a continuous bounded worker pool without holding normalized RAM."""
    worker_count = min(max(1, _client_max_concurrency(client)), len(first_queries))
    query_iter = iter(first_queries)

    async def _worker():
        for query in query_iter:
            await _capture_one_slice(query, store, client, metrics, cancel_check)
            if metrics.completed_county_slices - metrics.last_reported_slices >= _PROGRESS_INTERVAL:
                metrics.last_reported_slices = metrics.completed_county_slices
                store.flush()
                await _report_progress(progress_callback, phase="capturing", metrics=metrics, http_client=client)
                await asyncio.sleep(0)

    tasks = [asyncio.create_task(_worker()) for _ in range(worker_count)]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    finally:
        store.flush()


def _load_retained_page(store: UnitedConcordiaCaptureStore, query: CountyPageQuery):
    cached = store.lookup_page(query)
    require(cached is not None, "ucci_dental_retained_capture_required")
    return _validate_page_window(query, parse_search_response(cached[0]))


async def _normalize_captured_slices(
    first_queries: tuple[CountyPageQuery, ...],
    store: UnitedConcordiaCaptureStore,
    cancel_check,
) -> UnitedConcordiaNormalizationAccumulator:
    """Replay retained SQLite pages in exact deterministic order into the compact M5 accumulator."""
    accumulator = UnitedConcordiaNormalizationAccumulator()
    replayed_pages = 0
    await cancel_check()
    for first_query in first_queries:
        await cancel_check()
        first_page = _load_retained_page(store, first_query)
        for provider_record in first_page.rows:
            accumulator.ingest_row(first_query.network_key, provider_record)
        replayed_pages += 1
        if replayed_pages % _PROGRESS_INTERVAL == 0:
            await asyncio.sleep(0)
        for extra_query in _remaining_page_queries(first_query, first_page.match_count):
            await cancel_check()
            extra_page = _load_retained_page(store, extra_query)
            require(extra_page.match_count == first_page.match_count, "ucci_dental_county_total_changed")
            for provider_record in extra_page.rows:
                accumulator.ingest_row(first_query.network_key, provider_record)
            replayed_pages += 1
            if replayed_pages % _PROGRESS_INTERVAL == 0:
                await asyncio.sleep(0)
    await cancel_check()
    return accumulator


async def _noop_cancel():
    return None


@dataclass(frozen=True)
class UnitedConcordiaCaptureOptions:
    """Optional overrides for capture hooks, storage root, and deterministic testing."""

    artifact_root: Path | str | None = None
    networks: tuple[str, ...] | None = None
    jurisdictions: tuple[str, ...] | None = None
    http_client: object | None = None
    on_pause: object | None = None


async def _collect_with_session(
    networks: tuple[str, ...],
    jurisdictions: tuple[str, ...],
    store: UnitedConcordiaCaptureStore,
    proxy_binding,
    options: UnitedConcordiaCaptureOptions,
    *,
    progress_callback,
    cancel_check,
):
    metrics = _CaptureMetrics(len(jurisdictions), len(networks))

    async def _record_pause(boundary: str, cooldowns):
        await store.pause(boundary, cooldowns)
        if options.on_pause is not None:
            await options.on_pause(boundary, cooldowns)

    owned_session = (
        aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=max(4, MAX_PROXY_CONCURRENCY * 2), limit_per_host=0),
            trust_env=False,
        )
        if options.http_client is None
        else None
    )
    transport = None
    try:
        client = (
            UnitedConcordiaHTTP(owned_session, proxy_binding, pause=_record_pause, cancel_check=cancel_check)
            if options.http_client is None
            else options.http_client
        )
        await _wait_existing_pause(store, client, proxy_binding)
        counties_by_state = await _resolve_counties_by_state(jurisdictions, store, client, metrics, cancel_check)
        first_queries = tuple(
            CountyPageQuery(net_key, state, county, 1, PAGE_SIZE)
            for net_key in networks
            for state in jurisdictions
            for county in counties_by_state.get(state, ())
        )
        require(bool(first_queries), "ucci_dental_queries_empty")
        metrics.total_county_slices = len(first_queries)
        await _execute_county_sweeps(
            first_queries,
            store,
            client,
            metrics,
            progress_callback=progress_callback,
            cancel_check=cancel_check,
        )
        transport = client.transport_snapshot() if hasattr(client, "transport_snapshot") else None
        await _report_progress(progress_callback, phase="normalizing", metrics=metrics, http_client=client)
    finally:
        if owned_session is not None:
            await owned_session.close()
    accumulator = await _normalize_captured_slices(first_queries, store, cancel_check)
    return _finalize_capture(store, accumulator, metrics, transport=transport)


async def capture_united_concordia_directory(
    *,
    root_run_id: str,
    proxy_binding=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: UnitedConcordiaCaptureOptions | None = None,
):
    """Capture all configured United Concordia dental networks and normalize to M5."""
    active_cancel = cancel_check or _noop_cancel
    resolved = UnitedConcordiaCaptureOptions() if options is None else options
    networks = (
        tuple(spec.network_key for spec in NETWORK_SPECS) if resolved.networks is None else tuple(resolved.networks)
    )
    jurisdictions = JURISDICTIONS if resolved.jurisdictions is None else tuple(resolved.jurisdictions)
    require(bool(networks) and bool(jurisdictions), "ucci_dental_queries_empty")
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = UnitedConcordiaCaptureStore(
        store_root,
        root_run_id,
        universe_sha256=universe_digest(networks, jurisdictions),
        require_retained=require_retained,
    )
    store.acquire()
    try:
        completed = store.load_complete()
        if completed is not None:
            return CompletedUnitedConcordiaCapture(path=store.path, manifest=completed, capture_id=store.capture_id)
        return await _collect_with_session(
            networks,
            jurisdictions,
            store,
            proxy_binding,
            resolved,
            progress_callback=progress_callback,
            cancel_check=active_cancel,
        )
    finally:
        store.release()


__all__ = [
    "ADAPTER_ID",
    "CompletedUnitedConcordiaCapture",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "ORG_NAME",
    "PREFIX",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "UnitedConcordiaCaptureOptions",
    "candidate_write_scope",
    "capture_united_concordia_directory",
]
