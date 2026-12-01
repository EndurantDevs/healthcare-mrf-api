# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable minimal-request ZCTA capture for the Principal Dental provider directory."""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiohttp

from process.principal_directory_contract import (
    ADAPTER_ID,
    DEFAULT_PAGE_LIMIT,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_PROXY_CONCURRENCY,
    MAX_UNGEOCODABLE_ZIPS,
    MAX_WINDOW_CARDS,
    MIN_RADIUS,
    ORG_NAME,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    PrincipalProviderCard,
    card_provenance_key,
    parse_search_html,
    request_signature,
    require,
)
from process.principal_directory_http import PrincipalHTTP, PrincipalWindowTimeout
from process.principal_directory_normalization import normalize_principal_cards
from process.principal_directory_planner import (
    PrincipalCoverPlanner,
    is_origin_geocode_valid,
    load_principal_zip_universe,
    select_verification_zips,
    universe_digest,
)
from process.principal_directory_store import PrincipalCaptureStore, configured_root
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json

_PROGRESS_INTERVAL = 25
_OFF_PLAN_VERIFICATION_COUNT = 60


@dataclass(frozen=True)
class CompletedPrincipalCapture:
    """Immutable verified normalized output ready for candidate COPY."""

    path: Path
    manifest_by_field: dict
    capture_id: str

    @property
    def proof(self) -> dict:
        """Return compact capture proof without provider rows or secrets."""
        return self.manifest_by_field["proof"]

    @property
    def resource_counts(self) -> dict[str, int]:
        """Return exact normalized resource counts across all M5 families."""
        return self.proof["resource_counts"]

    def iter_resources(self):
        """Stream sorted M5 resources while verifying each NDJSON file's digest and order."""
        proof_map = {key: val for key, val in self.proof.items() if key != "capture_sha256"}
        manifest_map = {**self.manifest_by_field, "proof": proof_map}
        require(
            self.manifest_by_field.get("capture_id") == self.capture_id
            and self.manifest_by_field.get("source_id") == SOURCE_ID
            and self.manifest_by_field.get("adapter_id") == ADAPTER_ID,
            "principal_capture_identity_changed",
        )
        require(
            hashlib.sha256(canonical_json(manifest_map).encode("utf-8")).hexdigest() == self.proof["capture_sha256"],
            "principal_capture_manifest_changed",
        )
        require(set(self.resource_counts) == set(RESOURCE_TYPES), "principal_normalized_families_invalid")
        previous = None
        for family in sorted(RESOURCE_TYPES):
            descriptor = self.manifest_by_field["outputs"].get(family)
            if descriptor is None:
                require(self.resource_counts[family] == 0, "principal_normalized_output_missing")
                continue
            require(
                descriptor["filename"] == f"{family}-{descriptor['sha256']}.ndjson"
                and len(descriptor["sha256"]) == 64
                and all(ch in "0123456789abcdef" for ch in descriptor["sha256"]),
                "principal_normalized_output_invalid",
            )
            digest, count = hashlib.sha256(), 0
            with (self.path / "normalized" / descriptor["filename"]).open("rb") as stream:
                for line in stream:
                    digest.update(line)
                    resource_map = strict_json(line)
                    key = (resource_map.get("resourceType"), resource_map.get("id"))
                    require(
                        key[0] == family and type(key[1]) is str and (previous is None or key > previous),
                        "principal_normalized_order_invalid",
                    )
                    previous = key
                    count += 1
                    yield resource_map
            require(
                count == self.resource_counts[family] and digest.hexdigest() == descriptor["sha256"],
                "principal_normalized_output_changed",
            )


class _PrincipalCaptureAccumulator:
    """Track deduplicated provider cards, DSO member IDs, and sweep counters."""

    def __init__(self):
        self.cards_by_key: dict[tuple[str, str], PrincipalProviderCard] = {}
        self.dso_member_ids_by_card: dict[tuple[str, str], set[str]] = {}
        self.last_updated_dates: set[str] = set()
        self.origin_requests = 0
        self.cached_requests = 0
        self.cover_windows = 0
        self.shrunk_windows = 0
        self.paginated_windows = 0
        self.ungeocodable_zips: list[str] = []

    def record_card(self, card: PrincipalProviderCard) -> None:
        """Retain the richest deduplicated card observation for (pfg_prov_id, location_id)."""
        key = card_provenance_key(card)
        existing = self.cards_by_key.get(key)
        if existing is None or (card.is_dso and len(card.dso_members) > len(existing.dso_members)):
            self.cards_by_key[key] = card
        if card.is_dso:
            member_ids = self.dso_member_ids_by_card.setdefault(key, set())
            member_ids.update(member.dso_member_id for member in card.dso_members)

    def record_page(self, page) -> set[str]:
        """Record all cards from one parsed search page and return observed 5-digit ZIPs."""
        if page.last_updated:
            self.last_updated_dates.add(page.last_updated)
        observed_zips: set[str] = set()
        for card in page.cards:
            self.record_card(card)
            postal5 = card.postal_code[:5]
            if len(postal5) == 5 and postal5.isdigit():
                observed_zips.add(postal5)
        return observed_zips


def _client_max_concurrency(http_client) -> int:
    return max(1, int(getattr(http_client, "max_concurrency", 1)))


def _client_pipeline_concurrency(http_client) -> int:
    return max(1, int(getattr(http_client, "pipeline_concurrency", _client_max_concurrency(http_client))))


def _client_transport_snapshot(http_client):
    snapshot_fn = getattr(http_client, "transport_snapshot", None)
    return snapshot_fn() if callable(snapshot_fn) else None


async def _fetch_page_or_replay(
    store: PrincipalCaptureStore,
    http_client,
    zip_code: str,
    radius: int,
    *,
    pagenum: int,
    pagelimit: int,
    accumulator: _PrincipalCaptureAccumulator,
    can_shrink_on_timeout: bool = False,
):
    signature = request_signature(zip_code, radius, pagenum=pagenum, pagelimit=pagelimit)
    cached = store.lookup(signature)
    if cached is not None:
        accumulator.cached_requests += 1
        html_text, _meta = cached
        return parse_search_html(
            html_text,
            expected_zip=zip_code,
            expected_miles=radius,
            expected_pagenum=pagenum,
        )
    html_text, raw_bytes, provenance_by_field = await http_client.post_search(
        zip_code,
        radius,
        pagenum=pagenum,
        pagelimit=pagelimit,
        can_shrink_on_timeout=can_shrink_on_timeout,
    )
    page = parse_search_html(
        html_text,
        expected_zip=zip_code,
        expected_miles=radius,
        expected_pagenum=pagenum,
    )
    store.retain(raw_bytes, provenance_by_field)
    accumulator.origin_requests += 1
    return page


@dataclass(frozen=True)
class _CoverRuntime:
    """Shared state for sequential and pipelined cover-loop execution."""

    planner: PrincipalCoverPlanner
    store: PrincipalCaptureStore
    http_client: Any
    accumulator: _PrincipalCaptureAccumulator
    pagelimit: int
    progress_callback: Any
    cancel_check: Any


async def _report_progress(callback, *, phase: str, planner: PrincipalCoverPlanner, accumulator, http_client=None):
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
        "cover_windows": accumulator.cover_windows,
        "shrunk_windows": accumulator.shrunk_windows,
        "origin_requests": accumulator.origin_requests,
        "cached_requests": accumulator.cached_requests,
        "cards_observed": len(accumulator.cards_by_key),
    }
    if transport is not None:
        progress_map["transport"] = transport
    await callback(progress_map)


async def _complete_window_from_page1(runtime: _CoverRuntime, zip_code: str, radius: int, page1) -> None:
    planner = runtime.planner
    accumulator = runtime.accumulator
    point = planner.points_by_zip[zip_code]
    if not is_origin_geocode_valid(point, page1.origin_lat, page1.origin_lng):
        planner.mark_ungeocodable(zip_code)
        accumulator.ungeocodable_zips.append(zip_code)
        require(len(accumulator.ungeocodable_zips) <= MAX_UNGEOCODABLE_ZIPS, "principal_ungeocodable_limit_exceeded")
        return
    if page1.max_cards > MAX_WINDOW_CARDS and radius > MIN_RADIUS:
        accumulator.shrunk_windows += 1
        planner.shrink_radius(zip_code, radius)
        return
    observed_zips = accumulator.record_page(page1)
    seen_cards = len(page1.cards)
    if page1.total_pages > 1:
        accumulator.paginated_windows += 1
        for next_page_num in range(2, page1.total_pages + 1):
            await runtime.cancel_check()
            next_page = await _fetch_page_or_replay(
                runtime.store,
                runtime.http_client,
                zip_code,
                radius,
                pagenum=next_page_num,
                pagelimit=runtime.pagelimit,
                accumulator=accumulator,
                can_shrink_on_timeout=False,
            )
            require(next_page.max_cards == page1.max_cards, "principal_window_count_drifted")
            observed_zips.update(accumulator.record_page(next_page))
            seen_cards += len(next_page.cards)
    require(seen_cards == page1.max_cards, "principal_window_incomplete")
    accumulator.cover_windows += 1
    planner.apply_complete_window(
        zip_code,
        radius,
        page1.origin_lat,
        page1.origin_lng,
        observed_zips=observed_zips,
    )
    if accumulator.cover_windows % _PROGRESS_INTERVAL == 0:
        await _report_progress(
            runtime.progress_callback,
            phase="cover",
            planner=planner,
            accumulator=accumulator,
            http_client=runtime.http_client,
        )


async def _fetch_first_page_task(runtime: _CoverRuntime, zip_code: str, radius: int):
    can_shrink = radius > MIN_RADIUS
    return await _fetch_page_or_replay(
        runtime.store,
        runtime.http_client,
        zip_code,
        radius,
        pagenum=1,
        pagelimit=runtime.pagelimit,
        accumulator=runtime.accumulator,
        can_shrink_on_timeout=can_shrink,
    )


async def _fill_cover_pipeline(runtime: _CoverRuntime, in_flight_by_task, in_flight_radius_by_zip) -> None:
    while len(in_flight_by_task) < _client_pipeline_concurrency(runtime.http_client):
        step = runtime.planner.next_independent_query(in_flight_radius_by_zip)
        if step is None:
            return
        zip_code, radius = step
        signature = request_signature(zip_code, radius, pagenum=1, pagelimit=runtime.pagelimit)
        cached = runtime.store.lookup(signature)
        if cached is not None:
            runtime.accumulator.cached_requests += 1
            html_text, _meta = cached
            page1 = parse_search_html(html_text, expected_zip=zip_code, expected_miles=radius, expected_pagenum=1)
            await _complete_window_from_page1(runtime, zip_code, radius, page1)
            continue
        in_flight_radius_by_zip[zip_code] = radius
        in_flight_by_task[asyncio.create_task(_fetch_first_page_task(runtime, zip_code, radius))] = (zip_code, radius)


async def _run_cover_loop_concurrent(runtime: _CoverRuntime) -> None:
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
                try:
                    page1 = completed_task.result()
                except PrincipalWindowTimeout:
                    runtime.accumulator.shrunk_windows += 1
                    runtime.planner.shrink_radius(zip_code, radius)
                    continue
                await _complete_window_from_page1(runtime, zip_code, radius, page1)
    finally:
        if in_flight_by_task:
            for pending_task in in_flight_by_task:
                if not pending_task.done():
                    pending_task.cancel()
            await asyncio.gather(*in_flight_by_task, return_exceptions=True)


async def _run_cover_loop(runtime: _CoverRuntime) -> None:
    if _client_max_concurrency(runtime.http_client) > 1:
        await _run_cover_loop_concurrent(runtime)
        return
    while (step := runtime.planner.next_query()) is not None:
        await runtime.cancel_check()
        zip_code, radius = step
        try:
            page1 = await _fetch_first_page_task(runtime, zip_code, radius)
        except PrincipalWindowTimeout:
            runtime.accumulator.shrunk_windows += 1
            runtime.planner.shrink_radius(zip_code, radius)
            continue
        await _complete_window_from_page1(runtime, zip_code, radius, page1)


def _count_unseen_page_cards(page, accumulator: _PrincipalCaptureAccumulator) -> int:
    unseen = 0
    for card in page.cards:
        key = card_provenance_key(card)
        if key not in accumulator.cards_by_key:
            unseen += 1
            continue
        if card.is_dso:
            known_members = accumulator.dso_member_ids_by_card.get(key, set())
            for member in card.dso_members:
                if member.dso_member_id not in known_members:
                    unseen += 1
    return unseen


async def _verify_off_plan_completeness(runtime: _CoverRuntime, *, verification_count: int) -> dict:
    """Probe stratified off-plan ZCTAs at r=1 and require zero unseen cards."""
    if verification_count <= 0:
        return {"checked_zips": 0, "missed_zips": [], "unseen_records": 0}
    candidates = list(
        select_verification_zips(
            runtime.planner.points,
            runtime.planner.queried,
            count=min(len(runtime.planner.points), verification_count + 20),
            excluded_zips=runtime.planner.unqueryable,
        )
    )
    checked = 0
    missed_zips: list[str] = []
    unseen_total = 0
    for zip_code in candidates:
        if checked >= verification_count:
            break
        await runtime.cancel_check()
        page1 = await _fetch_page_or_replay(
            runtime.store,
            runtime.http_client,
            zip_code,
            MIN_RADIUS,
            pagenum=1,
            pagelimit=runtime.pagelimit,
            accumulator=runtime.accumulator,
            can_shrink_on_timeout=False,
        )
        point = runtime.planner.points_by_zip[zip_code]
        if not is_origin_geocode_valid(point, page1.origin_lat, page1.origin_lng):
            continue
        checked += 1
        zip_missed = _count_unseen_page_cards(page1, runtime.accumulator)
        if page1.total_pages > 1:
            for next_page_num in range(2, page1.total_pages + 1):
                await runtime.cancel_check()
                next_page = await _fetch_page_or_replay(
                    runtime.store,
                    runtime.http_client,
                    zip_code,
                    MIN_RADIUS,
                    pagenum=next_page_num,
                    pagelimit=runtime.pagelimit,
                    accumulator=runtime.accumulator,
                    can_shrink_on_timeout=False,
                )
                zip_missed += _count_unseen_page_cards(next_page, runtime.accumulator)
        unseen_total += zip_missed
        if zip_missed > 0:
            missed_zips.append(zip_code)
    require(unseen_total == 0, "principal_off_plan_completeness_failed")
    return {"checked_zips": checked, "missed_zips": missed_zips, "unseen_records": unseen_total}


def _require_complete_coverage(planner: PrincipalCoverPlanner) -> None:
    uncovered_queryable = planner.uncovered - planner.unqueryable
    require(not uncovered_queryable, "principal_capture_coverage_incomplete")


async def _wait_existing_pause(store: PrincipalCaptureStore, http_client, proxy_binding=None) -> None:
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


def _finalize_capture(store, bundle, planner, accumulator, verification_by_field, *, transport=None):
    _require_complete_coverage(planner)
    outputs_by_family: dict[str, dict] = {}
    for family in sorted(RESOURCE_TYPES):
        family_resources = bundle.resources_by_family[family]
        if family_resources:
            outputs_by_family[family] = store.write_normalized(family, family_resources)
    proof_map = {
        "adapter_id": ADAPTER_ID,
        "normalized_output_only": True,
        "universe_sha256": store.universe_sha256,
        "total_zctas": len(planner.points),
        "covered_zctas": len(planner.points) - len(planner.uncovered),
        "uncovered_queryable_zips_count": len(planner.uncovered - planner.unqueryable),
        "ungeocodable_zips_count": len(accumulator.ungeocodable_zips),
        "cover_windows": accumulator.cover_windows,
        "shrunk_windows": accumulator.shrunk_windows,
        "paginated_windows": accumulator.paginated_windows,
        "origin_requests_final_attempt": accumulator.origin_requests,
        "cached_requests_final_attempt": accumulator.cached_requests,
        "total_cached_responses": store.cached_request_count(),
        "cards_observed": len(accumulator.cards_by_key),
        "directory_last_updated": sorted(accumulator.last_updated_dates),
        "resource_counts": bundle.counts_by_family,
        "network_counts": bundle.network_counts_by_org,
        "normalization_stats": bundle.stats_by_name,
        "off_plan_verification": verification_by_field,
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
    capture_sha256 = hashlib.sha256(canonical_json(manifest_base_map).encode("utf-8")).hexdigest()
    manifest_map = {**manifest_base_map, "proof": {**proof_map, "capture_sha256": capture_sha256}}
    store.write_complete(manifest_map)
    return CompletedPrincipalCapture(path=store.path, manifest_by_field=manifest_map, capture_id=store.capture_id)


@dataclass(frozen=True)
class PrincipalCaptureOptions:
    """Optional overrides for deterministic capture testing and alternate universes."""

    artifact_root: Path | str | None = None
    points: tuple | None = None
    session: object | None = None
    http_client_factory: object = PrincipalHTTP
    pagelimit: int = DEFAULT_PAGE_LIMIT
    verification_count: int = _OFF_PLAN_VERIFICATION_COUNT


async def _collect_with_session(zip_points, store, proxy_binding, options, progress_callback, check_cancel):
    planner = PrincipalCoverPlanner(zip_points)
    accumulator = _PrincipalCaptureAccumulator()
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
        runtime = _CoverRuntime(
            planner=planner,
            store=store,
            http_client=http_client,
            accumulator=accumulator,
            pagelimit=options.pagelimit,
            progress_callback=progress_callback,
            cancel_check=check_cancel,
        )
        await _wait_existing_pause(store, http_client, proxy_binding)
        await _run_cover_loop(runtime)
        _require_complete_coverage(planner)
        await _report_progress(
            progress_callback,
            phase="verify",
            planner=planner,
            accumulator=accumulator,
            http_client=http_client,
        )
        verification_by_field = await _verify_off_plan_completeness(
            runtime,
            verification_count=options.verification_count,
        )
        _require_complete_coverage(planner)
        transport = _client_transport_snapshot(http_client)
    finally:
        if is_session_owned:
            await client_session.close()
    return planner, accumulator, verification_by_field, transport


async def capture_principal_directory(
    *,
    root_run_id: str,
    proxy_binding=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: PrincipalCaptureOptions | None = None,
) -> CompletedPrincipalCapture:
    """Execute or resume a deterministic minimal-request Principal Dental capture."""

    async def _default_cancel():
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = PrincipalCaptureOptions() if options is None else options
    zip_points = load_principal_zip_universe() if resolved.points is None else tuple(resolved.points)
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = PrincipalCaptureStore(
        store_root,
        root_run_id,
        universe_sha256=universe_digest(zip_points),
        require_retained=require_retained,
    )
    store.acquire()
    try:
        completed = store.load_complete()
        if completed is not None:
            return CompletedPrincipalCapture(path=store.path, manifest_by_field=completed, capture_id=store.capture_id)
        planner, accumulator, verification_by_field, transport = await _collect_with_session(
            zip_points,
            store,
            proxy_binding,
            resolved,
            progress_callback,
            check_cancel,
        )
        require(bool(accumulator.cards_by_key), "principal_capture_empty")
        bundle = normalize_principal_cards(accumulator.cards_by_key)
        require(
            bundle.counts_by_family["Organization"] > 0
            and bundle.counts_by_family["Location"] > 0
            and bundle.counts_by_family["Practitioner"] > 0
            and bundle.counts_by_family["PractitionerRole"] > 0,
            "principal_capture_empty",
        )
        return _finalize_capture(store, bundle, planner, accumulator, verification_by_field, transport=transport)
    finally:
        store.release()
