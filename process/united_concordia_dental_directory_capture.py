# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable complete capture for the United Concordia dental directory."""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import batched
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
        self.origin_requests = 0
        self.cached_requests = 0
        self.extra_pages = 0
        self.total_rows_expected = 0
        self.total_rows_captured = 0


def _client_max_concurrency(http_client) -> int:
    return max(1, int(getattr(http_client, "max_concurrency", 1)))


def _client_pipeline_concurrency(http_client) -> int:
    return max(1, int(getattr(http_client, "pipeline_concurrency", _client_max_concurrency(http_client))))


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


async def _fetch_pages_batch_or_replay(
    batch_queries: tuple[CountyPageQuery, ...],
    store: UnitedConcordiaCaptureStore,
    http_client: UnitedConcordiaHTTP,
    metrics: _CaptureMetrics,
    cancel_check,
):
    """Fetch uncached county pages concurrently across proxy slots while preserving batch order."""
    max_conc = _client_max_concurrency(http_client)
    if len(batch_queries) <= 1 or max_conc <= 1:
        pages = []
        for query in batch_queries:
            await cancel_check()
            cached = store.lookup_page(query)
            if cached is not None:
                metrics.cached_requests += 1
                decoded, _meta = cached
                pages.append((query, _validate_page_window(query, parse_search_response(decoded))))
            else:
                decoded, raw, provenance = await http_client.get_county_page(query)
                page = _validate_page_window(query, parse_search_response(decoded))
                store.retain(raw, provenance)
                metrics.origin_requests += 1
                pages.append((query, page))
        return pages
    resolved_by_index = {}
    pending_queries = []
    for index, query in enumerate(batch_queries):
        cached = store.lookup_page(query)
        if cached is not None:
            metrics.cached_requests += 1
            decoded, _meta = cached
            resolved_by_index[index] = (query, _validate_page_window(query, parse_search_response(decoded)))
        else:
            pending_queries.append((index, query))
    gate = asyncio.Semaphore(max_conc)

    async def _fetch_one(index: int, query: CountyPageQuery):
        async with gate:
            await cancel_check()
            decoded, raw, provenance = await http_client.get_county_page(query)
            page = _validate_page_window(query, parse_search_response(decoded))
            store.retain(raw, provenance)
            metrics.origin_requests += 1
            return index, query, page

    tasks = [asyncio.create_task(_fetch_one(index, query)) for index, query in pending_queries]
    try:
        for index, query, page in await asyncio.gather(*tasks):
            resolved_by_index[index] = (query, page)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    return [resolved_by_index[index] for index in range(len(batch_queries))]


async def _report_progress(callback, *, phase: str, metrics: _CaptureMetrics, accumulator, http_client=None):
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
        "practitioners_observed": len(accumulator.practitioners),
        "locations_observed": len(accumulator.locations),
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


async def _fetch_remaining_pages(
    first_query: CountyPageQuery,
    match_count: int,
    first_rows_len: int,
    store: UnitedConcordiaCaptureStore,
    client: UnitedConcordiaHTTP,
    accumulator: UnitedConcordiaNormalizationAccumulator,
    metrics: _CaptureMetrics,
    cancel_check,
):
    captured_for_slice = first_rows_len
    batch_size = _client_pipeline_concurrency(client)
    for chunk in batched(_remaining_page_queries(first_query, match_count), batch_size):
        await cancel_check()
        for query, page in await _fetch_pages_batch_or_replay(tuple(chunk), store, client, metrics, cancel_check):
            metrics.extra_pages += 1
            if page.match_count != match_count:
                store.delete_county_slice(first_query.network_key, first_query.state, first_query.county)
                require(False, "ucci_dental_county_total_changed")
            _validate_page_window(query, page)
            captured_for_slice += len(page.rows)
            metrics.total_rows_captured += len(page.rows)
            for provider_record in page.rows:
                accumulator.ingest_row(first_query.network_key, provider_record)
    require(captured_for_slice == match_count, "ucci_dental_county_rows_incomplete")


async def _execute_county_sweeps(
    first_queries: tuple[CountyPageQuery, ...],
    store: UnitedConcordiaCaptureStore,
    client: UnitedConcordiaHTTP,
    accumulator: UnitedConcordiaNormalizationAccumulator,
    metrics: _CaptureMetrics,
    *,
    progress_callback,
    cancel_check,
):
    batch_size = _client_pipeline_concurrency(client)
    last_reported = 0
    for query_chunk in batched(first_queries, batch_size):
        await cancel_check()
        batch_pages = await _fetch_pages_batch_or_replay(tuple(query_chunk), store, client, metrics, cancel_check)
        for query, page in batch_pages:
            _validate_page_window(query, page)
            metrics.total_rows_expected += page.match_count
            metrics.total_rows_captured += len(page.rows)
            for provider_record in page.rows:
                accumulator.ingest_row(query.network_key, provider_record)
            if page.match_count > len(page.rows):
                await _fetch_remaining_pages(
                    query,
                    page.match_count,
                    len(page.rows),
                    store,
                    client,
                    accumulator,
                    metrics,
                    cancel_check,
                )
            metrics.completed_county_slices += 1
        if metrics.completed_county_slices - last_reported >= _PROGRESS_INTERVAL:
            last_reported = metrics.completed_county_slices
            await _report_progress(
                progress_callback, phase="capturing", metrics=metrics, accumulator=accumulator, http_client=client
            )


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
    accumulator = UnitedConcordiaNormalizationAccumulator()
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
            accumulator,
            metrics,
            progress_callback=progress_callback,
            cancel_check=cancel_check,
        )
        await _report_progress(
            progress_callback, phase="normalizing", metrics=metrics, accumulator=accumulator, http_client=client
        )
        transport = client.transport_snapshot() if hasattr(client, "transport_snapshot") else None
        return _finalize_capture(store, accumulator, metrics, transport=transport)
    finally:
        if owned_session is not None:
            await owned_session.close()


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
