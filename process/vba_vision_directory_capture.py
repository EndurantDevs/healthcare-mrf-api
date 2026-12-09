# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable nationwide ZCTA-cover capture for VBA Vision with off-plan verification and NPPES resolution."""

from __future__ import annotations

import asyncio
import gc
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
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.superior_vision_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.vba_vision_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_ORIGIN_REQUESTS,
    MAX_PROXY_CONCURRENCY,
    MAX_UNKNOWN_ORIGINS,
    OFF_PLAN_DISTANCE_MILES,
    OFF_PLAN_SAMPLE_SIZE,
    ORG_NAME,
    PREFIX,
    RESOURCE_TYPES,
    SERVER_MAX_ROWS,
    SOURCE_ID,
    TRANSPORT,
    URN,
    VbaVisionDirectoryError,
    require,
)
from process.vba_vision_directory_http import VbaVisionHTTP, VbaWindowTimeout
from process.vba_vision_directory_normalization import (
    build_npi_resolution_inputs,
    normalize_and_stage,
)
from process.vba_vision_directory_planner import (
    VbaCoverPlanner,
    ZipPoint,
    is_origin_distance_consistent,
    load_vba_zip_universe,
    select_verification_zips,
    universe_digest,
)
from process.vba_vision_directory_store import VbaVisionCapture, is_initialized_capture
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_PATH = Path("/var/run/provider-directory/vba-vision/plan.json")
_PROGRESS_INTERVAL_ROUNDS = 5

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
    """Validated capture configuration for VBA Vision."""

    root: Path
    points: tuple[ZipPoint, ...]
    max_concurrency: int
    max_origin_requests: int
    off_plan_sample_size: int
    off_plan_radius_miles: int
    identity: str


def _artifact_root():
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    resolved = configured.resolve()
    require(
        configured.is_absolute()
        and resolved != Path("/")
        and not resolved.is_relative_to(Path(gettempdir()).resolve()),
        "vba_vision_artifact_root_invalid",
    )
    return _directory(resolved / SOURCE_ID)


def _read_optional_plan_overrides(path):
    if path is None or not path.is_file():
        return {}
    parsed = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(parsed, dict), "vba_vision_plan_invalid")
    return parsed


def load_plan(
    *,
    root=None,
    points=None,
    max_concurrency=MAX_PROXY_CONCURRENCY,
    max_origin_requests=MAX_ORIGIN_REQUESTS,
    off_plan_sample_size=OFF_PLAN_SAMPLE_SIZE,
    off_plan_radius_miles=OFF_PLAN_DISTANCE_MILES,
):
    """Build a validated SearchPlan with deterministic identity digest."""
    resolved_root = _artifact_root() if root is None else Path(root)
    resolved_points = load_vba_zip_universe() if points is None else tuple(points)
    require(bool(resolved_points), "vba_vision_zcta_empty")
    require(type(max_concurrency) is int and 1 <= max_concurrency <= MAX_PROXY_CONCURRENCY, "vba_vision_plan_invalid")
    require(type(max_origin_requests) is int and max_origin_requests > 0, "vba_vision_plan_invalid")
    require(type(off_plan_sample_size) is int and off_plan_sample_size >= 0, "vba_vision_plan_invalid")
    require(type(off_plan_radius_miles) is int and 1 <= off_plan_radius_miles <= 100, "vba_vision_plan_invalid")
    identity_by_field = {
        "adapter_id": ADAPTER_ID,
        "endpoint_scope": ENDPOINT_SCOPE,
        "universe_sha256": universe_digest(resolved_points),
        "off_plan_sample_size": off_plan_sample_size,
        "off_plan_radius_miles": off_plan_radius_miles,
    }
    identity = canonical_json(identity_by_field)
    return SearchPlan(
        root=resolved_root,
        points=resolved_points,
        max_concurrency=max_concurrency,
        max_origin_requests=max_origin_requests,
        off_plan_sample_size=off_plan_sample_size,
        off_plan_radius_miles=off_plan_radius_miles,
        identity=identity,
    )


def load_search_plan(path=_PLAN_PATH):
    """Load the runtime VBA Vision plan with optional operator overrides."""
    overrides = _read_optional_plan_overrides(path)
    return load_plan(
        max_concurrency=overrides.get("max_concurrency", MAX_PROXY_CONCURRENCY),
        max_origin_requests=overrides.get("max_origin_requests", MAX_ORIGIN_REQUESTS),
        off_plan_sample_size=overrides.get("off_plan_sample_size", OFF_PLAN_SAMPLE_SIZE),
        off_plan_radius_miles=overrides.get("off_plan_radius_miles", OFF_PLAN_DISTANCE_MILES),
    )


async def _gather_cancelling(coroutines):
    tasks = []
    try:
        for coroutine in coroutines:
            tasks.append(asyncio.create_task(coroutine))
        return await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        raise


def _replay_retained_state(capture, planner):
    for unknown_zip in capture.unknown_origin_zips():
        if unknown_zip in planner.points_by_zip:
            planner.mark_unknown_origin(unknown_zip)
    require(len(planner.unknown_origins) <= MAX_UNKNOWN_ORIGINS, "vba_vision_unknown_origins_exceeded")
    for zip_code, radius_miles, is_capped in capture.iter_completed_windows():
        if zip_code not in planner.points_by_zip:
            continue
        if is_capped:
            require(radius_miles > planner.min_covering_radius(zip_code), "vba_vision_min_radius_capped")
            planner.shrink_radius(zip_code, radius_miles)
        else:
            planner.apply_complete_window(zip_code, radius_miles)


async def _fetch_one_window(client, zip_code, radius_miles, min_radius, cancel_check):
    await cancel_check()
    try:
        entries, raw_bytes, sha256 = await client.fetch_window(
            zip_code,
            radius_miles,
            can_shrink_on_timeout=radius_miles > min_radius,
        )
        return zip_code, radius_miles, entries, raw_bytes, sha256, False
    except VbaWindowTimeout:
        return zip_code, radius_miles, (), b"", "", True


async def _verify_origin_geocode(client, origin_point, entries, points_by_zip):
    """Verify origin geocode consistency, using a wide liveness probe when narrow target centroids skew."""
    if is_origin_distance_consistent(origin_point, entries, points_by_zip):
        return
    liveness_entries, _liveness_sha256 = await client.fetch_liveness_probe(origin_point.zip_code)
    require(
        bool(liveness_entries) and is_origin_distance_consistent(origin_point, liveness_entries, points_by_zip),
        "vba_vision_origin_geocode_inconsistent",
    )


async def _handle_window_outcome(capture, client, planner, outcome_tuple, cancel_check):
    zip_code, radius_miles, entries, raw_bytes, sha256, is_timed_out = outcome_tuple
    min_radius = planner.min_covering_radius(zip_code)
    if is_timed_out:
        require(radius_miles > min_radius, "vba_vision_min_radius_timeout")
        planner.shrink_radius(zip_code, radius_miles)
        return

    if len(entries) >= SERVER_MAX_ROWS:
        capture.record_window(
            zip_code,
            radius_miles,
            is_capped=True,
            entries=entries,
            raw_bytes=raw_bytes,
            sha256=sha256,
        )
        require(radius_miles > min_radius, "vba_vision_min_radius_capped")
        planner.shrink_radius(zip_code, radius_miles)
        return

    origin_point = planner.points_by_zip[zip_code]
    if not entries:
        liveness_entries, liveness_sha256 = await client.fetch_liveness_probe(zip_code)
        if not liveness_entries:
            capture.record_unknown_origin(zip_code, liveness_sha256)
            planner.mark_unknown_origin(zip_code)
            require(len(planner.unknown_origins) <= MAX_UNKNOWN_ORIGINS, "vba_vision_unknown_origins_exceeded")
            return
        require(
            is_origin_distance_consistent(origin_point, liveness_entries, planner.points_by_zip),
            "vba_vision_origin_geocode_inconsistent",
        )
    else:
        await _verify_origin_geocode(client, origin_point, entries, planner.points_by_zip)

    capture.record_window(
        zip_code,
        radius_miles,
        is_capped=False,
        entries=entries,
        raw_bytes=raw_bytes,
        sha256=sha256,
    )
    planner.apply_complete_window(zip_code, radius_miles)
    await cancel_check()


async def _run_cover_sweep(capture, client, planner, plan, cancel_check, progress):
    round_count = 0
    while planner.uncovered_queryable_count() > 0:
        await cancel_check()
        batch = planner.next_batch(plan.max_concurrency)
        require(bool(batch), "vba_vision_cover_stalled")
        outcomes = await _gather_cancelling(
            _fetch_one_window(client, zip_code, radius_miles, planner.min_covering_radius(zip_code), cancel_check)
            for zip_code, radius_miles in batch
        )
        for outcome_tuple in outcomes:
            await _handle_window_outcome(capture, client, planner, outcome_tuple, cancel_check)
        round_count += 1
        if round_count % _PROGRESS_INTERVAL_ROUNDS == 0 or planner.uncovered_queryable_count() == 0:
            await progress(
                {
                    "vba_vision_uncovered_zips": planner.uncovered_queryable_count(),
                    "vba_vision_unknown_origins": len(planner.unknown_origins),
                    **capture.summary(RESOURCE_TYPES),
                    **client.transport_snapshot(),
                }
            )
    require(planner.uncovered_queryable_count() == 0, "vba_vision_uncovered_zips_remaining")


async def _probe_off_plan_zip(capture, client, planner, known_keys, zip_code, radius_miles, cancel_check):
    await cancel_check()
    entries, _sha256 = await client.fetch_off_plan_zip(zip_code, radius_miles)
    if not entries:
        liveness_entries, _liveness_sha = await client.fetch_liveness_probe(zip_code)
        if not liveness_entries:
            capture.record_off_plan_check(zip_code, radius_miles, 0, (), is_unknown_origin=True)
            return
    missing_keys = sorted({entry.entry_key for entry in entries if entry.entry_key not in known_keys})
    capture.record_off_plan_check(zip_code, radius_miles, len(entries), missing_keys, is_unknown_origin=False)


async def _run_off_plan_verification(capture, client, planner, plan, cancel_check):
    if plan.off_plan_sample_size <= 0:
        return capture.off_plan_summary()
    sample_zips = select_verification_zips(
        plan.points,
        planner.queried,
        count=plan.off_plan_sample_size,
        excluded_zips=planner.unknown_origins,
    )
    completed_zips = capture.completed_off_plan_zips()
    pending_zips = [zip_code for zip_code in sample_zips if zip_code not in completed_zips]
    if pending_zips:
        known_keys = capture.known_entry_keys()
        semaphore = asyncio.Semaphore(plan.max_concurrency)

        async def _bounded_probe(zip_code):
            async with semaphore:
                await _probe_off_plan_zip(
                    capture, client, planner, known_keys, zip_code, plan.off_plan_radius_miles, cancel_check
                )

        await _gather_cancelling(_bounded_probe(zip_code) for zip_code in pending_zips)
    summary_by_field = capture.off_plan_summary()
    require(summary_by_field["missing_entry_count"] == 0, "vba_vision_off_plan_missing_entries")
    return summary_by_field


async def prepare_capture(directory, capture, proof_by_field, *, progress, cancel_check):
    """Run Stage 2 read-only deterministic vision NPI resolution and stage Plan-Net M5 blocks."""
    await cancel_check()
    if not capture.has_npi_resolutions():
        entries = list(capture.iter_provider_entries())
        offices_by_id, clinician_entries = build_npi_resolution_inputs(entries)
        keys_by_office = compute_office_address_keys(offices_by_id)
        reference_index = await load_reference_index_from_db(
            directory, offices_by_id, clinician_entries, keys_by_office, cancel_check
        )
        await cancel_check()
        resolved_entries = resolve_clinicians_from_reference_index(
            offices_by_id, clinician_entries, keys_by_office, reference_index
        )
        resolved_triples = sorted((entry_key, npi, tier) for _office_id, entry_key, npi, tier in resolved_entries)
        capture.store_npi_resolutions(resolved_triples)
        del reference_index, keys_by_office, clinician_entries, offices_by_id, entries, resolved_entries
        gc.collect()
    if not capture.has_resource_blocks():
        telemetry_by_field = normalize_and_stage(capture)
        gc.collect()
    else:
        telemetry_by_field = capture.get_meta("normalization_telemetry") or {}
    summary_by_field = capture.summary(RESOURCE_TYPES)
    proof_by_field.update(telemetry_by_field)
    proof_by_field.update(summary_by_field)
    await progress(
        {
            "vba_vision_npi_resolution": summary_by_field["npi_resolution_by_tier"],
            "vba_vision_resource_counts": summary_by_field["resource_counts"],
        }
    )


async def _run_capture_phases(capture, plan, binding, http_session, cancel_check, progress, pause):
    planner = VbaCoverPlanner(plan.points)
    _replay_retained_state(capture, planner)
    should_close_session = http_session is None
    session = aiohttp.ClientSession() if should_close_session else http_session
    try:
        client = VbaVisionHTTP(
            session,
            binding,
            pause=pause,
            max_requests=plan.max_origin_requests,
            cancel_check=cancel_check,
        )
        await _run_cover_sweep(capture, client, planner, plan, cancel_check, progress)
        off_plan_proof = await _run_off_plan_verification(capture, client, planner, plan, cancel_check)
        transport_stats = client.transport_snapshot()
    finally:
        if should_close_session:
            await session.close()
    return {
        **capture.summary(RESOURCE_TYPES),
        "adapter_id": ADAPTER_ID,
        "coverage_mode": COVERAGE_MODE,
        "universe_zip_count": len(plan.points),
        "uncovered_queryable_zips_count": planner.uncovered_queryable_count(),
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
    """Acquire VBA Vision inside the source lock with zero PostgreSQL locks held."""
    require(
        isinstance(root_run_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id) is not None,
        "vba_vision_acquisition_root_invalid",
    )
    if binding is None:
        raise SourceProxyError("vba_vision_directory_authenticated_proxy_required")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    if lock.try_acquire() is None:
        raise VbaVisionDirectoryError("vba_vision_directory_capture_active")
    try:
        db_path = plan.root / root_run_id / "capture.sqlite3"
        has_file = db_path.is_file()
        require(has_file or not require_retained, "vba_vision_directory_retained_capture_required")
        _directory(db_path.parent)
        mode = "rw" if has_file else "rwc"
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode={mode}", uri=True)) as connection:
            is_fresh = not has_file or not is_initialized_capture(connection)
            require(not (is_fresh and require_retained), "vba_vision_directory_retained_capture_required")
            capture = VbaVisionCapture(connection, plan.identity, plan.max_origin_requests, is_fresh=is_fresh)
            proof_by_field = await _run_capture_phases(
                capture, plan, binding, http_session, cancel_check, progress, pause
            )
            yield capture, proof_by_field
    finally:
        lock.release()
