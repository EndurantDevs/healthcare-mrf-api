# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable minimal-request capture for the Beam Benefits dental provider directory."""

from __future__ import annotations

import asyncio
import hashlib
import math
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiohttp

from process.beam_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_PROXY_CONCURRENCY,
    MAX_RADIUS,
    MAX_UNGEOCODABLE_ZIPS,
    MIN_RADIUS,
    ORG_NAME,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    is_out_of_network,
    is_ungeocodable_response,
    parse_search_response,
    require,
    search_url,
)
from process.beam_directory_http import BeamHTTP
from process.beam_directory_normalization import normalize_beam_practices
from process.beam_directory_planner import (
    SPLIT_FILTER_ORDER,
    BeamCoverPlanner,
    load_census_zctas,
    next_split_queries,
    required_self_radius,
    select_verification_zips,
    universe_digest,
)
from process.beam_directory_store import BeamCaptureStore, configured_root
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json

_PROGRESS_INTERVAL = 25
_OFF_PLAN_VERIFICATION_COUNT = 100
_SAME_ZIP_DISTANCE_TOLERANCE = 1e-6


@dataclass(frozen=True)
class CompletedBeamCapture:
    """Immutable verified normalized output ready for candidate COPY."""

    path: Path
    manifest: dict
    capture_id: str

    @property
    def proof(self):
        """Return compact capture proof without provider rows or secrets."""
        return self.manifest["proof"]

    @property
    def resource_counts(self):
        """Return exact normalized resource counts across all M5 families."""
        return self.proof["resource_counts"]

    def iter_resources(self):
        """Stream sorted M5 resources while verifying each NDJSON file's digest and order."""
        proof_map = {key: field_val for key, field_val in self.proof.items() if key != "capture_sha256"}
        manifest_map = {**self.manifest, "proof": proof_map}
        require(
            self.manifest.get("capture_id") == self.capture_id
            and self.manifest.get("source_id") == SOURCE_ID
            and self.manifest.get("adapter_id") == ADAPTER_ID,
            "beam_capture_identity_changed",
        )
        require(
            hashlib.sha256(canonical_json(manifest_map).encode()).hexdigest() == self.proof["capture_sha256"],
            "beam_capture_manifest_changed",
        )
        require(set(self.resource_counts) == set(RESOURCE_TYPES), "beam_normalized_families_invalid")
        previous = None
        for family in sorted(RESOURCE_TYPES):
            descriptor = self.manifest["outputs"].get(family)
            if descriptor is None:
                require(self.resource_counts[family] == 0, "beam_normalized_output_missing")
                continue
            require(
                descriptor["filename"] == f"{family}-{descriptor['sha256']}.ndjson"
                and len(descriptor["sha256"]) == 64
                and all(ch in "0123456789abcdef" for ch in descriptor["sha256"]),
                "beam_normalized_output_invalid",
            )
            digest, count = hashlib.sha256(), 0
            with (self.path / "normalized" / descriptor["filename"]).open("rb") as stream:
                for line in stream:
                    digest.update(line)
                    resource = strict_json(line)
                    key = (resource.get("resourceType"), resource.get("id"))
                    require(
                        key[0] == family and type(key[1]) is str and (previous is None or key > previous),
                        "beam_normalized_order_invalid",
                    )
                    previous = key
                    count += 1
                    yield resource
            require(
                count == self.resource_counts[family] and digest.hexdigest() == descriptor["sha256"],
                "beam_normalized_output_changed",
            )


class _BeamCaptureAccumulator:
    """Track deduplicated practices, access points, and request metrics across the sweep."""

    def __init__(self):
        self.practices: dict[str, dict] = {}
        self.certified_practices: set[str] = set()
        self.access_points: dict[str, dict[str, dict]] = {}
        self.origin_requests = 0
        self.cached_requests = 0
        self.cover_queries = 0
        self.capped_queries = 0
        self.r1_split_zips = 0
        self.r1_split_queries = 0
        self.same_zip_zero_distance_count = 0
        self.same_zip_nonzero_distance_count = 0
        self.ungeocodable_zips: list[str] = []

    def has_verified_zip_centroid_model(self):
        """Return True when same-ZIP observations verify zero-distance ZIP-centroid indexing."""
        return self.same_zip_zero_distance_count > 0 and self.same_zip_nonzero_distance_count == 0

    def has_observed_street_distance_model(self):
        """Return True when same-ZIP observations show street-coordinate distance indexing."""
        return self.same_zip_nonzero_distance_count > 0

    def record_same_zip_distances(self, page, query_zip):
        """Track whether practices in query_zip sit at distance 0 (ZIP centroid) or farther."""
        for practice in page.practices:
            attrs = practice["attributes"]
            postal = str((attrs.get("address") or {}).get("zip") or "").strip()[:5]
            if postal != query_zip:
                continue
            if float(attrs["distance_away"]) <= _SAME_ZIP_DISTANCE_TOLERANCE:
                self.same_zip_zero_distance_count += 1
            else:
                self.same_zip_nonzero_distance_count += 1

    def record_page(self, page, *, query_zip=None):
        """Ingest practices and access points; mark strictly inner practices as certified."""
        if query_zip is not None:
            self.record_same_zip_distances(page, query_zip)
        for practice in page.practices:
            practice_id = practice["id"].strip()
            attrs = practice["attributes"]
            distance = float(attrs["distance_away"])
            is_certified = (not page.is_capped) or (page.max_distance is not None and distance < page.max_distance)
            if practice_id not in self.practices or (is_certified and practice_id not in self.certified_practices):
                self.practices[practice_id] = {
                    "practice_name": attrs.get("practice_name"),
                    "address": attrs.get("address"),
                    "handicap_accessible": attrs.get("handicap_accessible"),
                }
            if is_certified:
                self.certified_practices.add(practice_id)
            ap_map = self.access_points.setdefault(practice_id, {})
            for ap_entry in attrs.get("access_points") or ():
                if isinstance(ap_entry, dict):
                    data = ap_entry.get("data") if "data" in ap_entry else ap_entry
                    ap_id = str((data or {}).get("id") or "").strip() if isinstance(data, dict) else ""
                    if ap_id:
                        ap_map[ap_id] = ap_entry

    def active_pairs_for_practice(self, practice):
        """Return active non-OON (practice_id, access_point_id) pairs from one practice payload."""
        practice_id = practice["id"].strip()
        pairs = []
        for ap_entry in practice["attributes"].get("access_points") or ():
            data = ap_entry.get("data") if isinstance(ap_entry, dict) and "data" in ap_entry else ap_entry
            if not isinstance(data, dict):
                continue
            ap_id = str(data.get("id") or "").strip()
            attrs = data.get("attributes")
            if not ap_id or not isinstance(attrs, dict):
                continue
            source_tag = str(attrs.get("network_source") or "").strip().lower()
            if source_tag and source_tag != "beam":
                continue
            if is_out_of_network(attrs.get("network_id"), attrs.get("network_name")):
                continue
            pairs.append((practice_id, ap_id))
        return pairs


async def _fetch_or_replay(store, http_client, url, accumulator):
    cached = store.lookup(url)
    if cached is not None:
        accumulator.cached_requests += 1
        decoded, metadata = cached
        return decoded, metadata["http_status"]
    decoded, raw, provenance = await http_client.get_json(url)
    store.retain(raw, provenance)
    accumulator.origin_requests += 1
    return decoded, provenance["http_status"]


def _client_max_concurrency(http_client) -> int:
    return max(1, int(getattr(http_client, "max_concurrency", 1)))


def _client_pipeline_concurrency(http_client) -> int:
    return max(1, int(getattr(http_client, "pipeline_concurrency", _client_max_concurrency(http_client))))


def _client_transport_snapshot(http_client):
    snapshot_fn = getattr(http_client, "transport_snapshot", None)
    return snapshot_fn() if callable(snapshot_fn) else None


async def _fetch_many_or_replay(url_targets, store, http_client, accumulator, cancel_check):
    """Resolve independent (request_target, url) pairs concurrently while preserving input order."""
    if len(url_targets) <= 1 or _client_max_concurrency(http_client) <= 1:
        resolved_responses = []
        for request_target, url in url_targets:
            await cancel_check()
            decoded, status = await _fetch_or_replay(store, http_client, url, accumulator)
            resolved_responses.append((request_target, decoded, status))
        return resolved_responses
    resolved_by_index = {}
    pending_fetches = []
    for index, (request_target, url) in enumerate(url_targets):
        cached = store.lookup(url)
        if cached is not None:
            accumulator.cached_requests += 1
            decoded, metadata = cached
            resolved_by_index[index] = (request_target, decoded, metadata["http_status"])
        else:
            pending_fetches.append((index, request_target, url))
    gate = asyncio.Semaphore(_client_max_concurrency(http_client))

    async def _fetch_one(index, request_target, url):
        async with gate:
            await cancel_check()
            decoded, raw, provenance = await http_client.get_json(url)
            store.retain(raw, provenance)
            accumulator.origin_requests += 1
            return index, request_target, decoded, provenance["http_status"]

    tasks = [
        asyncio.create_task(_fetch_one(index, request_target, url)) for index, request_target, url in pending_fetches
    ]
    try:
        for index, request_target, decoded, status in await asyncio.gather(*tasks):
            resolved_by_index[index] = (request_target, decoded, status)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    return [resolved_by_index[index] for index in range(len(url_targets))]


async def _resolve_r1_splits(
    zip_code, store, http_client, accumulator, cancel_check, *, split_radius=MIN_RADIUS, required_radius=0.0
):
    """Split a capped single-ZIP query recursively along server filter dimensions."""
    accumulator.r1_split_zips += 1
    split_queries = list(next_split_queries(zip_code, {}, radius=split_radius))
    while split_queries:
        await cancel_check()
        url_targets = [
            (split_query, search_url(split_query[0], split_query[1], split_query[2])) for split_query in split_queries
        ]
        fetched_responses = await _fetch_many_or_replay(url_targets, store, http_client, accumulator, cancel_check)
        next_queries = []
        for (target_zip, radius, filters), decoded, status in fetched_responses:
            accumulator.r1_split_queries += 1
            require(status == 200, "beam_r1_split_status_invalid")
            page = parse_search_response(decoded)
            accumulator.record_page(page, query_zip=target_zip)
            d_max = 0.0 if page.max_distance is None else page.max_distance
            if page.is_capped and (d_max == 0.0 or d_max < required_radius):
                if d_max > 0.0 and radius > MIN_RADIUS and len(filters) >= len(SPLIT_FILTER_ORDER):
                    continue
                next_queries.extend(next_split_queries(target_zip, filters, radius=radius))
        split_queries = next_queries


def _count_unseen_page_access_points(page, accumulator) -> int:
    unseen = 0
    for practice in page.practices:
        distance = float(practice["attributes"]["distance_away"])
        if page.is_capped and (page.max_distance is None or distance >= page.max_distance):
            continue
        for practice_id, ap_id in accumulator.active_pairs_for_practice(practice):
            if ap_id not in accumulator.access_points.get(practice_id, {}):
                unseen += 1
    return unseen


async def _verify_off_plan_completeness(
    points, planner, store, http_client, accumulator, *, verification_count, cancel_check
):
    """Probe deterministic off-plan ZCTAs at r=1 and require zero unseen active access points."""
    if verification_count <= 0:
        return {"checked_zips": 0, "missed_zips": [], "unseen_access_points": 0}
    candidates = list(
        select_verification_zips(
            points,
            planner.queried,
            count=min(len(points), verification_count + 25),
            excluded_zips=planner.unqueryable,
        )
    )
    checked = 0
    missed_zips = []
    unseen_count = 0
    cursor = 0
    while checked < verification_count and cursor < len(candidates):
        needed = verification_count - checked
        batch_zips = candidates[cursor : cursor + needed]
        cursor += len(batch_zips)
        url_items = [(zip_code, search_url(zip_code, MIN_RADIUS)) for zip_code in batch_zips]
        for zip_code, decoded, status in await _fetch_many_or_replay(
            url_items, store, http_client, accumulator, cancel_check
        ):
            if checked >= verification_count:
                break
            if is_ungeocodable_response(status, decoded):
                continue
            page = parse_search_response(decoded)
            accumulator.record_same_zip_distances(page, zip_code)
            checked += 1
            zip_missed = _count_unseen_page_access_points(page, accumulator)
            unseen_count += zip_missed
            if zip_missed > 0:
                missed_zips.append(zip_code)
    require(unseen_count == 0, "beam_off_plan_completeness_failed")
    return {"checked_zips": checked, "missed_zips": missed_zips, "unseen_access_points": unseen_count}


async def _report_progress(callback, *, phase, planner, accumulator, http_client=None):
    if callback is None:
        return
    total_zctas = len(planner.points)
    covered_zctas = total_zctas - len(planner.uncovered)
    transport = _client_transport_snapshot(http_client) if http_client is not None else None
    progress_map = {
        "phase": phase,
        "total_zctas": total_zctas,
        "covered_zctas": covered_zctas,
        "uncovered_zctas": len(planner.uncovered),
        "cover_queries": accumulator.cover_queries,
        "origin_requests": accumulator.origin_requests,
        "cached_requests": accumulator.cached_requests,
        "capped_queries": accumulator.capped_queries,
        "practices_observed": len(accumulator.practices),
    }
    if transport is not None:
        progress_map["transport"] = transport
    await callback(progress_map)


def _require_complete_coverage(planner, accumulator):
    """Reject finalization whenever any queryable ZCTA remains uncovered or fallback evidence fails."""
    uncovered_queryable = planner.uncovered - planner.unqueryable
    is_fallback_valid = not planner.zip_centroid_fallback_zips or accumulator.has_verified_zip_centroid_model()
    is_bounded_valid = not planner.max_radius_bounded_zips or accumulator.has_observed_street_distance_model()
    require(
        not planner.max_radius_incomplete and not uncovered_queryable and is_fallback_valid and is_bounded_valid,
        "beam_capture_coverage_incomplete",
    )


async def _resolve_max_radius_incomplete(planner, store, http_client, accumulator, *, cancel_check):
    """Resolve extent>MAX_RADIUS ZCTAs via verified ZIP-centroid fallback or uncapped MAX_RADIUS bound."""
    if not planner.max_radius_incomplete:
        return
    if not accumulator.has_verified_zip_centroid_model():
        if accumulator.has_observed_street_distance_model():
            for zip_code in sorted(planner.max_radius_incomplete):
                if zip_code in planner.max_radius_uncapped_zips:
                    planner.certify_max_radius_bounded(zip_code)
        return
    for zip_code in sorted(planner.max_radius_incomplete):
        await cancel_check()
        url = search_url(zip_code, MIN_RADIUS)
        decoded, status = await _fetch_or_replay(store, http_client, url, accumulator)
        if is_ungeocodable_response(status, decoded):
            planner.mark_ungeocodable(zip_code)
            accumulator.ungeocodable_zips.append(zip_code)
            require(len(accumulator.ungeocodable_zips) <= MAX_UNGEOCODABLE_ZIPS, "beam_ungeocodable_limit_exceeded")
            continue
        require(status == 200, "beam_fallback_status_invalid")
        page = parse_search_response(decoded)
        accumulator.record_page(page, query_zip=zip_code)
        if not accumulator.has_verified_zip_centroid_model():
            return
        d_max = 0.0 if page.max_distance is None else page.max_distance
        if page.is_capped and d_max == 0.0:
            await _resolve_r1_splits(zip_code, store, http_client, accumulator, cancel_check)
        if accumulator.has_verified_zip_centroid_model():
            planner.certify_max_radius_fallback(zip_code)


def _finalize_capture(store, bundle, planner, accumulator, verification, *, transport=None):
    _require_complete_coverage(planner, accumulator)
    outputs_by_family = {}
    for family in sorted(RESOURCE_TYPES):
        resources = bundle.resources_by_family[family]
        if resources:
            outputs_by_family[family] = store.write_normalized(family, resources)
    proof_map = {
        "adapter_id": ADAPTER_ID,
        "normalized_output_only": True,
        "universe_sha256": store.universe_sha256,
        "total_zctas": len(planner.points),
        "covered_zctas": len(planner.points) - len(planner.uncovered),
        "max_radius_incomplete_zips_count": len(planner.max_radius_incomplete),
        "max_radius_bounded_zips_count": len(planner.max_radius_bounded_zips),
        "uncovered_queryable_zips_count": len(planner.uncovered - planner.unqueryable),
        "zip_centroid_fallback_zips_count": len(planner.zip_centroid_fallback_zips),
        "same_zip_zero_distance_count": accumulator.same_zip_zero_distance_count,
        "same_zip_nonzero_distance_count": accumulator.same_zip_nonzero_distance_count,
        "ungeocodable_zips_count": len(accumulator.ungeocodable_zips),
        "cover_queries": accumulator.cover_queries,
        "capped_queries": accumulator.capped_queries,
        "r1_split_zips": accumulator.r1_split_zips,
        "r1_split_queries": accumulator.r1_split_queries,
        "origin_requests_final_attempt": accumulator.origin_requests,
        "cached_requests_final_attempt": accumulator.cached_requests,
        "total_cached_responses": store.cached_request_count(),
        "practices_observed": len(accumulator.practices),
        "certified_practices": len(accumulator.certified_practices),
        "resource_counts": bundle.counts_by_family,
        "network_counts": bundle.network_counts,
        "normalization_stats": bundle.stats,
        "off_plan_verification": verification,
        **({"transport": transport} if transport is not None else {}),
    }
    manifest_base_map = {
        "capture_id": store.capture_id,
        "source_id": SOURCE_ID,
        "adapter_id": ADAPTER_ID,
        "completed_at": datetime.now(UTC).isoformat(),
        "outputs": outputs_by_family,
        "proof": proof_map,
    }
    capture_sha256 = hashlib.sha256(canonical_json(manifest_base_map).encode()).hexdigest()
    manifest_map = {**manifest_base_map, "proof": {**proof_map, "capture_sha256": capture_sha256}}
    store.write_complete(manifest_map)
    return CompletedBeamCapture(path=store.path, manifest=manifest_map, capture_id=store.capture_id)


@dataclass(frozen=True)
class _CoverRuntime:
    """Shared state for sequential and pipelined cover-loop response application."""

    planner: BeamCoverPlanner
    store: BeamCaptureStore
    http_client: Any
    accumulator: _BeamCaptureAccumulator
    progress_callback: Any
    cancel_check: Any


async def _apply_cover_response(runtime: _CoverRuntime, zip_code, radius, decoded, status):
    planner = runtime.planner
    accumulator = runtime.accumulator
    accumulator.cover_queries += 1
    if is_ungeocodable_response(status, decoded):
        planner.mark_ungeocodable(zip_code)
        accumulator.ungeocodable_zips.append(zip_code)
        require(len(accumulator.ungeocodable_zips) <= MAX_UNGEOCODABLE_ZIPS, "beam_ungeocodable_limit_exceeded")
    else:
        page = parse_search_response(decoded)
        if page.is_capped:
            accumulator.capped_queries += 1
        accumulator.record_page(page, query_zip=zip_code)
        _newly_covered, needs_r1_split = planner.apply_result(zip_code, radius, page)
        if needs_r1_split:
            origin = planner.by_zip[zip_code]
            is_over_max = required_self_radius(origin) > MAX_RADIUS
            split_radius = (
                MIN_RADIUS if is_over_max else min(MAX_RADIUS, max(MIN_RADIUS, math.ceil(origin.extent_miles)))
            )
            await _resolve_r1_splits(
                zip_code,
                runtime.store,
                runtime.http_client,
                accumulator,
                runtime.cancel_check,
                split_radius=split_radius,
                required_radius=0.0 if is_over_max else required_self_radius(origin),
            )
            if is_over_max:
                planner.max_radius_incomplete.add(zip_code)
            else:
                planner.mark_covered(zip_code)
    if accumulator.cover_queries % _PROGRESS_INTERVAL == 0:
        await _report_progress(
            runtime.progress_callback,
            phase="cover",
            planner=planner,
            accumulator=accumulator,
            http_client=runtime.http_client,
        )


async def _fill_cover_pipeline(runtime: _CoverRuntime, in_flight_by_task, in_flight_radius_by_zip):
    while len(in_flight_by_task) < _client_pipeline_concurrency(runtime.http_client):
        step = runtime.planner.next_independent_query(in_flight_radius_by_zip)
        if step is None:
            return
        zip_code, radius = step
        url = search_url(zip_code, radius)
        cached = runtime.store.lookup(url)
        if cached is not None:
            runtime.accumulator.cached_requests += 1
            decoded, metadata = cached
            await _apply_cover_response(runtime, zip_code, radius, decoded, metadata["http_status"])
            continue
        in_flight_radius_by_zip[zip_code] = radius
        in_flight_by_task[asyncio.create_task(runtime.http_client.get_json(url))] = (zip_code, radius)


async def _run_cover_loop_concurrent(runtime: _CoverRuntime):
    in_flight_by_task: dict[asyncio.Task, tuple[str, int]] = {}
    in_flight_radius_by_zip: dict[str, int] = {}
    try:
        while True:
            await runtime.cancel_check()
            await _fill_cover_pipeline(runtime, in_flight_by_task, in_flight_radius_by_zip)
            if not in_flight_by_task:
                break
            done_tasks, _pending_tasks = await asyncio.wait(in_flight_by_task, return_when=asyncio.FIRST_COMPLETED)
            for completed_task in sorted(done_tasks, key=lambda task: in_flight_by_task[task]):
                zip_code, radius = in_flight_by_task.pop(completed_task)
                in_flight_radius_by_zip.pop(zip_code, None)
                decoded, raw, provenance = completed_task.result()
                runtime.store.retain(raw, provenance)
                runtime.accumulator.origin_requests += 1
                await _apply_cover_response(runtime, zip_code, radius, decoded, provenance["http_status"])
    finally:
        if in_flight_by_task:
            for pending_task in in_flight_by_task:
                if not pending_task.done():
                    pending_task.cancel()
            await asyncio.gather(*in_flight_by_task, return_exceptions=True)


async def _run_cover_loop(planner, store, http_client, accumulator, *, progress_callback, cancel_check):
    runtime = _CoverRuntime(
        planner=planner,
        store=store,
        http_client=http_client,
        accumulator=accumulator,
        progress_callback=progress_callback,
        cancel_check=cancel_check,
    )
    if _client_max_concurrency(http_client) > 1:
        await _run_cover_loop_concurrent(runtime)
        return
    while (step := planner.next_query()) is not None:
        await cancel_check()
        zip_code, radius = step
        url = search_url(zip_code, radius)
        decoded, status = await _fetch_or_replay(store, http_client, url, accumulator)
        await _apply_cover_response(runtime, zip_code, radius, decoded, status)


async def _wait_existing_pause(store, http_client, proxy_binding=None):
    pause_state = store.pause_state()
    if pause_state is None:
        return
    cooldowns = pause_state.get("cooldowns")
    if (
        proxy_binding is not None
        and isinstance(cooldowns, dict)
        and callable(getattr(proxy_binding, "restore_cooldowns", None))
        and cooldowns.get("pool_revision") == getattr(proxy_binding, "pool_revision", None)
    ):
        proxy_binding.restore_cooldowns(cooldowns)
    remaining = (datetime.fromisoformat(pause_state["not_before"]) - datetime.now(UTC)).total_seconds()
    if remaining > 0:
        await http_client.wait(remaining)


@dataclass(frozen=True)
class BeamCaptureOptions:
    """Optional overrides for deterministic capture testing and alternate ZCTA universes."""

    artifact_root: Path | str | None = None
    points: tuple | None = None
    session: object | None = None
    http_client_factory: object = BeamHTTP
    verification_count: int = _OFF_PLAN_VERIFICATION_COUNT


async def _collect_with_session(zcta_points, store, proxy_binding, options, progress_callback, check_cancel):
    planner = BeamCoverPlanner(zcta_points)
    accumulator = _BeamCaptureAccumulator()
    is_session_owned = options.session is None
    if is_session_owned:
        connector = aiohttp.TCPConnector(limit=max(4, MAX_PROXY_CONCURRENCY * 2), limit_per_host=0)
        client_session = aiohttp.ClientSession(connector=connector)
    else:
        client_session = options.session
    try:
        http_client = options.http_client_factory(
            client_session,
            proxy_binding,
            pause=store.pause,
            cancel_check=check_cancel,
        )
        await _wait_existing_pause(store, http_client, proxy_binding)
        await _run_cover_loop(
            planner,
            store,
            http_client,
            accumulator,
            progress_callback=progress_callback,
            cancel_check=check_cancel,
        )
        await _resolve_max_radius_incomplete(
            planner,
            store,
            http_client,
            accumulator,
            cancel_check=check_cancel,
        )
        _require_complete_coverage(planner, accumulator)
        await _report_progress(
            progress_callback, phase="verify", planner=planner, accumulator=accumulator, http_client=http_client
        )
        verification = await _verify_off_plan_completeness(
            zcta_points,
            planner,
            store,
            http_client,
            accumulator,
            verification_count=options.verification_count,
            cancel_check=check_cancel,
        )
        _require_complete_coverage(planner, accumulator)
        transport = _client_transport_snapshot(http_client)
    finally:
        if is_session_owned:
            await client_session.close()
    return planner, accumulator, verification, transport


async def capture_beam_directory(
    *,
    root_run_id,
    proxy_binding=None,
    progress_callback=None,
    cancel_check=None,
    require_retained=False,
    options=None,
):
    """Execute or resume a deterministic minimal-request Beam Benefits directory capture."""

    async def _default_cancel():
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = BeamCaptureOptions() if options is None else options
    zcta_points = load_census_zctas() if resolved.points is None else tuple(resolved.points)
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = BeamCaptureStore(
        store_root,
        root_run_id,
        universe_sha256=universe_digest(zcta_points),
        require_retained=require_retained,
    )
    store.acquire()
    try:
        completed = store.load_complete()
        if completed is not None:
            return CompletedBeamCapture(path=store.path, manifest=completed, capture_id=store.capture_id)
        planner, accumulator, verification, transport = await _collect_with_session(
            zcta_points, store, proxy_binding, resolved, progress_callback, check_cancel
        )
        require(bool(accumulator.practices), "beam_capture_empty")
        bundle = normalize_beam_practices(accumulator.practices, accumulator.access_points)
        require(
            bundle.counts_by_family["Organization"] > 0
            and bundle.counts_by_family["Location"] > 0
            and bundle.counts_by_family["Practitioner"] > 0
            and bundle.counts_by_family["PractitionerRole"] > 0,
            "beam_capture_empty",
        )
        return _finalize_capture(store, bundle, planner, accumulator, verification, transport=transport)
    finally:
        store.release()
