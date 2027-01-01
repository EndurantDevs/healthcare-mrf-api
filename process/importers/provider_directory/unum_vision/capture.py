# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable nationwide capture for Unum First Look Vision via rotating US proxies."""

from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
from pathlib import Path
from tempfile import gettempdir

import aiohttp

from process.ext.source_http_proxy import SourceProxyError
from process.importers.provider_directory.unum_vision.contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_EMPTY_DETAIL_RATIO,
    MAX_ORIGIN_REQUESTS,
    MAX_PROXY_CONCURRENCY,
    MIN_EMPTY_DETAIL_ALLOWANCE,
    OFF_PLAN_SAMPLE_SIZE,
    ORG_NAME,
    PREFIX,
    RESOURCE_TYPES,
    SERVER_MAX_ROWS,
    SOURCE_ID,
    TRANSPORT,
    URN,
    certified_cover_radius_meters,
    require,
    window_key_for_center,
)
from process.importers.provider_directory.unum_vision.http import UnumVisionHTTP
from process.importers.provider_directory.unum_vision.normalization import normalize_and_stage
from process.importers.provider_directory.unum_vision.planner import (
    MAX_SUBDIVIDE_DEPTH,
    UnumVisionCoverPlanner,
    load_cover_cells,
    load_off_plan_centroids,
    universe_digest,
)
from process.importers.provider_directory.unum_vision.store import (
    MemberWindowRecord,
    UnumVisionCapture,
    is_initialized_capture,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_PATH = Path("/var/run/provider-directory/unum-first-look-vision/plan.json")
_DETAIL_BATCH_SIZE = 100
_PROGRESS_EVERY_WINDOWS = 25
_PROGRESS_EVERY_DETAILS = 250

__all__ = (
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
    "SearchPlan",
    "acquire_directory",
    "candidate_write_scope",
    "load_plan",
    "load_search_plan",
    "prepare_capture",
)


@dataclass(frozen=True)
class SearchPlan:
    """Validated capture configuration for Unum First Look Vision."""

    root: Path
    max_concurrency: int
    max_origin_requests: int
    off_plan_sample_size: int
    points: tuple
    off_plan_points: tuple
    identity: str


def _artifact_root():
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    resolved = configured.resolve()
    require(
        configured.is_absolute()
        and resolved != Path("/")
        and not resolved.is_relative_to(Path(gettempdir()).resolve()),
        "unum_vision_artifact_root_invalid",
    )
    return _directory(resolved / SOURCE_ID)


def _read_optional_plan_overrides(path):
    if path is None or not path.is_file():
        return {}
    raw_text = path.read_text(encoding="utf-8")
    parsed = json.loads(raw_text)
    require(isinstance(parsed, dict), "unum_vision_plan_invalid")
    return parsed


def load_plan(path=None, root=None, points=None, off_plan_points=None):
    """Build a deterministic capture plan using packaged US boundary tiles and optional overrides."""
    overrides_by_key = _read_optional_plan_overrides(path)
    resolved_root = _artifact_root() if root is None else Path(root)
    resolved_points = load_cover_cells() if points is None else tuple(points)
    if off_plan_points is not None:
        resolved_off_plan_points = tuple(off_plan_points)
    elif points is None:
        resolved_off_plan_points = load_off_plan_centroids()
    else:
        resolved_off_plan_points = ()
    max_concurrency = int(overrides_by_key.get("max_concurrency", MAX_PROXY_CONCURRENCY))
    max_requests = int(overrides_by_key.get("max_origin_requests", MAX_ORIGIN_REQUESTS))
    off_plan_size = int(overrides_by_key.get("off_plan_sample_size", OFF_PLAN_SAMPLE_SIZE))
    require(1 <= max_concurrency <= MAX_PROXY_CONCURRENCY, "unum_vision_plan_invalid")
    require(max_requests >= 10, "unum_vision_plan_invalid")
    require(0 <= off_plan_size <= 500, "unum_vision_plan_invalid")
    digest = universe_digest(resolved_points)
    identity = canonical_json([ADAPTER_ID, digest, off_plan_size])
    return SearchPlan(
        root=resolved_root,
        max_concurrency=max_concurrency,
        max_origin_requests=max_requests,
        off_plan_sample_size=off_plan_size,
        points=resolved_points,
        off_plan_points=resolved_off_plan_points,
        identity=identity,
    )


def load_search_plan():
    """Load the runtime capture plan from packaged centroids plus any mounted override file."""
    return load_plan(_PLAN_PATH if _PLAN_PATH.is_file() else None)


def _restore_planner_from_capture(planner, capture):
    replayed = 0
    for window in capture.iter_completed_windows():
        planner.apply_certified_disk(
            window["zip_code"],
            window["latitude"],
            window["longitude"],
            window["certified_radius_m"],
            is_uncapped=window["is_uncapped"],
        )
        replayed += 1
    return replayed


async def _gather_cancelling_siblings(coroutines):
    tasks = [asyncio.create_task(coro) for coro in coroutines]
    try:
        return await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def _run_bounded_workers(work_entries, concurrency, worker_fn):
    if not work_entries:
        return
    pending_iter = iter(work_entries)
    worker_count = min(max(1, concurrency), len(work_entries))

    async def _worker():
        for entry in pending_iter:
            await worker_fn(entry)

    await _gather_cancelling_siblings([_worker() for _ in range(worker_count)])


async def _fetch_and_persist_member_window(capture, planner, client, cell):
    win_key = window_key_for_center(cell.cell_id, cell.latitude, cell.longitude)
    entries, raw_bytes, sha256 = await client.fetch_member_window(win_key, cell.latitude, cell.longitude)
    is_uncapped = len(entries) < SERVER_MAX_ROWS
    certified_m = certified_cover_radius_meters(entries)
    if certified_m < cell.bound_meters:
        require(not is_uncapped and cell.depth < MAX_SUBDIVIDE_DEPTH, "unum_vision_window_unresolved_cap")
    capture.record_member_window(
        MemberWindowRecord(
            window_key=win_key,
            zip_code=cell.cell_id,
            latitude=cell.latitude,
            longitude=cell.longitude,
            entries=entries,
            certified_radius_m=certified_m,
            is_uncapped=is_uncapped,
            raw_bytes=raw_bytes,
            sha256=sha256,
        )
    )
    planner.apply_certified_disk(
        cell.cell_id,
        cell.latitude,
        cell.longitude,
        certified_m,
        is_uncapped=is_uncapped,
    )
    return 1


async def _run_member_cover_sweep(capture, planner, client, plan, cancel_check, progress):
    replayed = _restore_planner_from_capture(planner, capture)
    fetched_windows = 0
    while planner.uncovered_count > 0:
        await cancel_check()
        batch = planner.next_batch(min(plan.max_concurrency, 8))
        require(bool(batch), "unum_vision_cover_stalled")
        completed_counts = await _gather_cancelling_siblings(
            [_fetch_and_persist_member_window(capture, planner, client, cell) for cell in batch]
        )
        fetched_windows += sum(completed_counts)
        if fetched_windows % _PROGRESS_EVERY_WINDOWS == 0 or planner.uncovered_count == 0:
            await progress(
                {
                    **capture.progress(),
                    "unum_vision_uncovered_cells": planner.uncovered_count,
                    "unum_vision_replayed_windows": replayed,
                    **client.transport_snapshot(),
                }
            )
    return replayed, fetched_windows


def _missing_off_plan_ids(entries, planner, known_offices, known_pairs):
    checked_inside = 0
    missing_ids = []
    for entry in entries:
        lat_val, lon_val = entry["latitude"], entry["longitude"]
        has_coords = lat_val is not None and lon_val is not None
        if has_coords and not planner.is_inside_certified_disk(lat_val, lon_val):
            continue
        checked_inside += 1
        office_id = entry["practice_office_id"]
        if office_id not in known_offices:
            missing_ids.append(office_id)
            continue
        for provider_id, _display_name in entry["providers"]:
            if (office_id, provider_id) not in known_pairs:
                missing_ids.append(f"{office_id}:{provider_id}")
    return checked_inside, missing_ids


async def _run_off_plan_verification(capture, planner, client, plan, cancel_check):
    sample_points = planner.select_off_plan_points(plan.off_plan_sample_size)
    completed_zips = capture.completed_off_plan_zips()
    pending_points = [point for point in sample_points if point.zip_code not in completed_zips]
    if pending_points:
        known_offices = capture.known_office_ids()
        known_pairs = capture.known_provider_pairs()

        async def _probe_one(point):
            await cancel_check()
            probe_key = f"verify:{point.zip_code}"
            entries, _raw_bytes, _sha256 = await client.fetch_member_window(probe_key, point.latitude, point.longitude)
            checked_inside, missing_ids = _missing_off_plan_ids(entries, planner, known_offices, known_pairs)
            capture.record_off_plan_check(
                point.zip_code,
                point.latitude,
                point.longitude,
                len(entries),
                checked_inside,
                missing_ids,
            )

        await _run_bounded_workers(pending_points, min(plan.max_concurrency, 8), _probe_one)
    summary_by_field = capture.off_plan_summary()
    require(summary_by_field["missing_office_count"] == 0, "unum_vision_off_plan_missing_offices")
    return summary_by_field


async def _run_provider_detail_phase(capture, client, plan, cancel_check, progress):
    pending_pairs = capture.pending_detail_pairs()
    if not pending_pairs:
        _verify_detail_empty_ratio(capture)
        return 0
    fetched_counts = [0]
    buffered_details = []
    buffer_lock = asyncio.Lock()

    async def _fetch_one(pair):
        office_id, provider_id = pair
        await cancel_check()
        detail_by_field, sha256 = await client.fetch_provider_detail(provider_id, office_id)
        to_flush = None
        async with buffer_lock:
            buffered_details.append((office_id, provider_id, detail_by_field, sha256))
            fetched_counts[0] += 1
            current_fetched = fetched_counts[0]
            if len(buffered_details) >= _DETAIL_BATCH_SIZE:
                to_flush = buffered_details[:]
                buffered_details.clear()
        if to_flush:
            capture.record_provider_details_batch(to_flush)
        if current_fetched % _PROGRESS_EVERY_DETAILS == 0:
            await progress({**capture.progress(), **client.transport_snapshot()})

    try:
        await _run_bounded_workers(pending_pairs, plan.max_concurrency, _fetch_one)
    finally:
        if buffered_details:
            capture.record_provider_details_batch(buffered_details)
            buffered_details.clear()
    _verify_detail_empty_ratio(capture)
    await progress({**capture.progress(), **client.transport_snapshot()})
    return fetched_counts[0]


def _verify_detail_empty_ratio(capture):
    counts_by_status = capture.detail_counts()
    total_pairs = counts_by_status["total_pairs"]
    empty_count = counts_by_status["fetched_empty"]
    require(
        counts_by_status["fetched_ok"] + empty_count == total_pairs,
        "unum_vision_details_incomplete",
    )
    allowed_empty = max(MIN_EMPTY_DETAIL_ALLOWANCE, int(total_pairs * MAX_EMPTY_DETAIL_RATIO))
    require(empty_count <= allowed_empty, "unum_vision_empty_details_excessive")


async def prepare_capture(_directory, capture, proof_by_field, *, progress, cancel_check):
    """Stage normalized M5 FHIR resources deterministically when not yet materialized."""
    await cancel_check()
    if not capture.has_resource_blocks():
        telemetry_by_field = normalize_and_stage(capture)
    else:
        telemetry_by_field = capture.get_meta("normalization_telemetry") or {}
    summary_by_field = capture.summary(RESOURCE_TYPES)
    proof_by_field.update(telemetry_by_field)
    proof_by_field.update(summary_by_field)
    await progress({"unum_vision_resource_counts": summary_by_field["resource_counts"]})


async def _run_capture_phases(capture, planner, plan, binding, http_session, cancel_check, progress, pause):
    should_close_session = http_session is None
    session = aiohttp.ClientSession() if should_close_session else http_session
    try:
        client = UnumVisionHTTP(
            session,
            binding,
            pause=pause,
            max_requests=plan.max_origin_requests,
            cancel_check=cancel_check,
        )
        replayed, fetched_windows = await _run_member_cover_sweep(
            capture, planner, client, plan, cancel_check, progress
        )
        off_plan_proof = await _run_off_plan_verification(capture, planner, client, plan, cancel_check)
        fetched_details = await _run_provider_detail_phase(capture, client, plan, cancel_check, progress)
        transport_stats = client.transport_snapshot()
    finally:
        if should_close_session:
            await session.close()
    return {
        **capture.summary(RESOURCE_TYPES),
        "adapter_id": ADAPTER_ID,
        "coverage_mode": COVERAGE_MODE,
        "replayed_windows": replayed,
        "fetched_windows": fetched_windows,
        "fetched_details": fetched_details,
        "uncovered_zips": planner.uncovered_count,
        "off_plan_check": off_plan_proof,
        **transport_stats,
    }


@asynccontextmanager
async def acquire_directory(
    plan,
    root_run_id,
    binding,
    *,
    cancel_check,
    progress,
    pause,
    require_retained=False,
    http_session=None,
):
    """Acquire Unum First Look Vision inside the source lock with zero DB locks held."""
    require(
        isinstance(root_run_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id) is not None,
        "unum_vision_acquisition_root_invalid",
    )
    if binding is None:
        raise SourceProxyError("unum_vision_directory_authenticated_proxy_required")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    if lock.try_acquire() is None:
        raise ValueError("unum_vision_directory_capture_active")
    try:
        db_path = plan.root / root_run_id / "capture.sqlite3"
        has_file = db_path.is_file()
        require(has_file or not require_retained, "unum_vision_directory_retained_capture_required")
        _directory(db_path.parent)
        mode = "rw" if has_file else "rwc"
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode={mode}", uri=True)) as connection:
            is_fresh = not has_file or not is_initialized_capture(connection)
            require(not (is_fresh and require_retained), "unum_vision_directory_retained_capture_required")
            capture = UnumVisionCapture(connection, plan.identity, plan.max_origin_requests, is_fresh=is_fresh)
            planner = UnumVisionCoverPlanner(plan.points, off_plan_points=plan.off_plan_points)
            proof_by_field = await _run_capture_phases(
                capture, planner, plan, binding, http_session, cancel_check, progress, pause
            )
            yield capture, proof_by_field
    finally:
        lock.release()
