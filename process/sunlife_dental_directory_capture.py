# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable complete capture for the Sun Life commercial dental directory."""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import batched
from pathlib import Path

import aiohttp

from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.sunlife_dental_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    INDIVIDUAL_SPECIALIST_CODES,
    MAX_LIMIT,
    MAX_PROXY_CONCURRENCY,
    ORG_NAME,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    SPEC_ALL,
    SPEC_ALL_SPECIALISTS,
    SPEC_GENERAL,
    TRANSPORT,
    URN,
    SearchQuery,
    base_queries,
    parse_search_response,
    require,
    universe_digest,
)
from process.sunlife_dental_directory_http import SunLifeHTTP
from process.sunlife_dental_directory_normalization import SunLifeNormalizationAccumulator
from process.sunlife_dental_directory_store import SunLifeCaptureStore, configured_root
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json

_PROGRESS_INTERVAL = 10


@dataclass(frozen=True)
class CompletedSunLifeCapture:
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
            "sunlife_dental_capture_identity_changed",
        )
        require(
            hashlib.sha256(canonical_json(manifest_map).encode()).hexdigest() == self.proof["capture_sha256"],
            "sunlife_dental_capture_manifest_changed",
        )
        require(set(self.resource_counts) == set(RESOURCE_TYPES), "sunlife_dental_normalized_families_invalid")
        previous = None
        for family in sorted(RESOURCE_TYPES):
            descriptor = self.manifest["outputs"].get(family)
            if descriptor is None:
                require(self.resource_counts[family] == 0, "sunlife_dental_normalized_output_missing")
                continue
            require(
                descriptor["filename"] == f"{family}-{descriptor['sha256']}.ndjson"
                and len(descriptor["sha256"]) == 64
                and all(ch in "0123456789abcdef" for ch in descriptor["sha256"]),
                "sunlife_dental_normalized_output_invalid",
            )
            digest, count = hashlib.sha256(), 0
            with (self.path / "normalized" / descriptor["filename"]).open("rb") as stream:
                for line in stream:
                    digest.update(line)
                    resource = strict_json(line)
                    key = (resource.get("resourceType"), resource.get("id"))
                    require(
                        key[0] == family and type(key[1]) is str and (previous is None or key > previous),
                        "sunlife_dental_normalized_order_invalid",
                    )
                    previous = key
                    count += 1
                    yield resource
            require(
                count == self.resource_counts[family] and digest.hexdigest() == descriptor["sha256"],
                "sunlife_dental_normalized_output_changed",
            )


class _CaptureMetrics:
    """Track origin fetches, cache hits, exact specialty splits, and edition dates."""

    def __init__(self, total_base_queries: int):
        self.total_base_queries = total_base_queries
        self.completed_base_queries = 0
        self.origin_requests = 0
        self.cached_requests = 0
        self.split_parents = 0
        self.split_leaf_queries = 0
        self.total_rows_expected = 0
        self.total_rows_captured = 0
        self.updated_dates: set[str] = set()


async def _fetch_or_replay(
    store: SunLifeCaptureStore, http_client: SunLifeHTTP, query: SearchQuery, metrics: _CaptureMetrics
):
    cached = store.lookup(query)
    if cached is not None:
        metrics.cached_requests += 1
        decoded, _meta = cached
        return parse_search_response(decoded, query.plan_number)
    decoded, raw, provenance = await http_client.post_search(query)
    page = parse_search_response(decoded, query.plan_number)
    store.retain(raw, provenance)
    metrics.origin_requests += 1
    return page


def _client_max_concurrency(http_client) -> int:
    return max(1, int(getattr(http_client, "max_concurrency", 1)))


def _client_pipeline_concurrency(http_client) -> int:
    return max(1, int(getattr(http_client, "pipeline_concurrency", _client_max_concurrency(http_client))))


async def _fetch_batch_or_replay(
    batch_queries: tuple[SearchQuery, ...],
    store: SunLifeCaptureStore,
    http_client: SunLifeHTTP,
    metrics: _CaptureMetrics,
    cancel_check,
):
    """Fetch uncached queries concurrently across proxy slots while preserving batch order."""
    max_conc = _client_max_concurrency(http_client)
    if len(batch_queries) <= 1 or max_conc <= 1:
        pages = []
        for query in batch_queries:
            await cancel_check()
            pages.append((query, await _fetch_or_replay(store, http_client, query, metrics)))
        return pages
    resolved_by_index = {}
    pending_queries = []
    for index, query in enumerate(batch_queries):
        cached = store.lookup(query)
        if cached is not None:
            metrics.cached_requests += 1
            decoded, _meta = cached
            resolved_by_index[index] = (query, parse_search_response(decoded, query.plan_number))
        else:
            pending_queries.append((index, query))
    gate = asyncio.Semaphore(max_conc)

    async def _fetch_one(index: int, query: SearchQuery):
        async with gate:
            await cancel_check()
            decoded, raw, provenance = await http_client.post_search(query)
            page = parse_search_response(decoded, query.plan_number)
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


async def _resolve_specialty_splits(
    parent_query: SearchQuery,
    parent_total: int,
    store: SunLifeCaptureStore,
    http_client: SunLifeHTTP,
    accumulator: SunLifeNormalizationAccumulator,
    metrics: _CaptureMetrics,
    cancel_check,
):
    """Split a capped state slice into exact specialty partitions and verify totals."""
    metrics.split_parents += 1
    leaf_total = 0
    level1_queries = tuple(
        SearchQuery(parent_query.plan_number, parent_query.from_state, parent_query.plan_state, code, MAX_LIMIT)
        for code in (SPEC_GENERAL, SPEC_ALL_SPECIALISTS)
    )
    level1_pages = await _fetch_batch_or_replay(level1_queries, store, http_client, metrics, cancel_check)
    for child_query, child_page in level1_pages:
        metrics.split_leaf_queries += 1
        if child_page.last_updated_iso:
            metrics.updated_dates.add(child_page.last_updated_iso)
        if not child_page.is_capped:
            leaf_total += child_page.total_count
            metrics.total_rows_captured += len(child_page.rows)
            for dentist_record in child_page.rows:
                accumulator.ingest_row(parent_query.plan_number, dentist_record)
            continue
        require(child_query.spec_code == SPEC_ALL_SPECIALISTS, "sunlife_dental_partition_capped")
        spec_sum = 0
        indiv_queries = tuple(
            SearchQuery(parent_query.plan_number, parent_query.from_state, parent_query.plan_state, code, MAX_LIMIT)
            for code in INDIVIDUAL_SPECIALIST_CODES
        )
        for _indiv_query, indiv_page in await _fetch_batch_or_replay(
            indiv_queries, store, http_client, metrics, cancel_check
        ):
            metrics.split_leaf_queries += 1
            require(not indiv_page.is_capped, "sunlife_dental_partition_capped")
            if indiv_page.last_updated_iso:
                metrics.updated_dates.add(indiv_page.last_updated_iso)
            spec_sum += indiv_page.total_count
            metrics.total_rows_captured += len(indiv_page.rows)
            for dentist_record in indiv_page.rows:
                accumulator.ingest_row(parent_query.plan_number, dentist_record)
        require(spec_sum == child_page.total_count, "sunlife_dental_specialist_partition_mismatch")
        leaf_total += spec_sum
    require(leaf_total == parent_total, "sunlife_dental_partition_total_mismatch")


async def _report_progress(callback, *, phase: str, metrics: _CaptureMetrics, accumulator, http_client=None):
    if callback is None:
        return
    progress_map = {
        "phase": phase,
        "completed_base_queries": metrics.completed_base_queries,
        "total_base_queries": metrics.total_base_queries,
        "origin_requests": metrics.origin_requests,
        "cached_requests": metrics.cached_requests,
        "split_parents": metrics.split_parents,
        "rows_captured": metrics.total_rows_captured,
        "practitioners_observed": len(accumulator.practitioners),
        "locations_observed": len(accumulator.locations),
    }
    if http_client is not None:
        progress_map["transport"] = http_client.transport_snapshot()
    await callback(progress_map)


def _finalize_capture(store: SunLifeCaptureStore, accumulator, metrics: _CaptureMetrics, *, transport=None):
    require(metrics.total_rows_captured == metrics.total_rows_expected, "sunlife_dental_row_total_mismatch")
    outputs_by_family = {}
    counts_by_family = {}
    for family in sorted(RESOURCE_TYPES):
        descriptor = store.write_normalized_stream(family, accumulator.iter_family(family))
        counts_by_family[family] = descriptor["count"]
        if descriptor["count"] > 0:
            outputs_by_family[family] = descriptor
    updated_dates = sorted(metrics.updated_dates)
    proof_map = {
        "adapter_id": ADAPTER_ID,
        "normalized_output_only": True,
        "universe_sha256": store.universe_sha256,
        "base_queries_completed": metrics.completed_base_queries,
        "total_base_queries": metrics.total_base_queries,
        "origin_requests": metrics.origin_requests,
        "cached_requests": metrics.cached_requests,
        "split_parents": metrics.split_parents,
        "split_leaf_queries": metrics.split_leaf_queries,
        "total_rows_expected": metrics.total_rows_expected,
        "total_rows_captured": metrics.total_rows_captured,
        "last_updated_dates": updated_dates,
        "edition_as_of": updated_dates[-1] if updated_dates else None,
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
    return CompletedSunLifeCapture(path=store.path, manifest=manifest_map, capture_id=store.capture_id)


async def _wait_existing_pause(store: SunLifeCaptureStore, http_client, proxy_binding):
    pause_state = store.pause_state()
    if pause_state is None:
        return
    cooldowns = pause_state.get("cooldowns")
    if (
        proxy_binding is not None
        and isinstance(cooldowns, list)
        and callable(getattr(proxy_binding, "restore_cooldowns", None))
    ):
        proxy_binding.restore_cooldowns(cooldowns)
    remaining = (datetime.fromisoformat(pause_state["not_before"]) - datetime.now(UTC)).total_seconds()
    if remaining > 0.0 and callable(getattr(http_client, "wait", None)):
        await http_client.wait(remaining)


async def _execute_capture_queries(
    query_list: tuple[SearchQuery, ...],
    store: SunLifeCaptureStore,
    client: SunLifeHTTP,
    accumulator: SunLifeNormalizationAccumulator,
    metrics: _CaptureMetrics,
    *,
    progress_callback,
    cancel_check,
):
    batch_size = _client_pipeline_concurrency(client)
    last_reported = 0
    for query_chunk in batched(query_list, batch_size):
        await cancel_check()
        batch_pages = await _fetch_batch_or_replay(query_chunk, store, client, metrics, cancel_check)
        for query, page in batch_pages:
            if page.last_updated_iso:
                metrics.updated_dates.add(page.last_updated_iso)
            metrics.total_rows_expected += page.total_count
            if page.is_capped:
                require(query.spec_code == SPEC_ALL, "sunlife_dental_partition_capped")
                await _resolve_specialty_splits(
                    query, page.total_count, store, client, accumulator, metrics, cancel_check
                )
            else:
                metrics.total_rows_captured += len(page.rows)
                for dentist_record in page.rows:
                    accumulator.ingest_row(query.plan_number, dentist_record)
            metrics.completed_base_queries += 1
        if metrics.completed_base_queries - last_reported >= _PROGRESS_INTERVAL:
            last_reported = metrics.completed_base_queries
            await _report_progress(
                progress_callback, phase="capturing", metrics=metrics, accumulator=accumulator, http_client=client
            )


async def _noop_cancel():
    return None


@dataclass(frozen=True)
class SunLifeCaptureOptions:
    """Optional overrides for capture hooks, storage root, and deterministic testing."""

    artifact_root: Path | str | None = None
    queries: tuple[SearchQuery, ...] | None = None
    http_client: object | None = None
    on_pause: object | None = None


async def _collect_with_session(
    query_list: tuple[SearchQuery, ...],
    store: SunLifeCaptureStore,
    proxy_binding,
    options: SunLifeCaptureOptions,
    *,
    progress_callback,
    cancel_check,
):
    accumulator = SunLifeNormalizationAccumulator()
    metrics = _CaptureMetrics(len(query_list))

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
            SunLifeHTTP(owned_session, proxy_binding, pause=_record_pause, cancel_check=cancel_check)
            if options.http_client is None
            else options.http_client
        )
        await _wait_existing_pause(store, client, proxy_binding)
        await _execute_capture_queries(
            query_list,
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


async def capture_sunlife_directory(
    *,
    root_run_id: str,
    proxy_binding=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: SunLifeCaptureOptions | None = None,
):
    """Capture all configured Sun Life commercial PPO and DHMO networks and normalize to M5."""
    active_cancel = cancel_check or _noop_cancel
    resolved = SunLifeCaptureOptions() if options is None else options
    query_list = base_queries() if resolved.queries is None else tuple(resolved.queries)
    require(bool(query_list), "sunlife_dental_queries_empty")
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = SunLifeCaptureStore(
        store_root, root_run_id, universe_sha256=universe_digest(query_list), require_retained=require_retained
    )
    store.acquire()
    try:
        completed = store.load_complete()
        if completed is not None:
            return CompletedSunLifeCapture(path=store.path, manifest=completed, capture_id=store.capture_id)
        return await _collect_with_session(
            query_list,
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
    "CompletedSunLifeCapture",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "ORG_NAME",
    "PREFIX",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "SunLifeCaptureOptions",
    "TRANSPORT",
    "URN",
    "candidate_write_scope",
    "capture_sunlife_directory",
]
