# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable nationwide ZCTA-cover capture for TruAssure Dental with NPPES resolution."""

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

from process.ameritas_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_rows_from_reference_index,
)
from process.ext.source_http_proxy import SourceProxyError
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.truassure_dental_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_ORIGIN_REQUESTS,
    MAX_PROXY_CONCURRENCY,
    MAX_RADIUS,
    MIN_RADIUS,
    OFF_PLAN_RADIUS_MILES,
    OFF_PLAN_SAMPLE_SIZE,
    ORG_NAME,
    PREFIX,
    R1_RETRY_MAX_ROWS,
    RESOURCE_TYPES,
    SERVER_MAX_ROWS,
    SOURCE_ID,
    TRANSPORT,
    URN,
    require,
)
from process.truassure_dental_directory_http import TruAssureDentalHTTP
from process.truassure_dental_directory_normalization import normalize_and_stage
from process.truassure_dental_directory_planner import (
    TruAssureCoverPlanner,
    load_census_zctas,
    select_verification_zips,
    universe_digest,
)
from process.truassure_dental_directory_store import (
    SearchWindowRecord,
    TruAssureDentalCapture,
    build_npi_candidate_entries,
    is_initialized_capture,
)
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_PATH = Path("/var/run/provider-directory/truassure-dental/plan.json")
_PROGRESS_EVERY_WINDOWS = 10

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
    """Validated capture configuration for TruAssure Dental."""

    root: Path
    points: tuple
    max_concurrency: int
    max_origin_requests: int
    off_plan_sample_size: int
    off_plan_zips: tuple[str, ...] | None
    identity: str


def _artifact_root():
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    resolved = configured.resolve()
    require(
        configured.is_absolute()
        and resolved != Path("/")
        and not resolved.is_relative_to(Path(gettempdir()).resolve()),
        "truassure_dental_artifact_root_invalid",
    )
    return _directory(resolved / SOURCE_ID)


def _read_optional_plan_overrides(path):
    if path is None or not path.is_file():
        return {}
    parsed = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(parsed, dict), "truassure_dental_plan_invalid")
    return parsed


def load_plan(path=None, root=None, *, points=None, off_plan_zips=None):
    """Build a deterministic capture plan with optional mounted overrides."""
    overrides_by_key = _read_optional_plan_overrides(path)
    resolved_root = _artifact_root() if root is None else Path(root)
    zcta_points = load_census_zctas() if points is None else tuple(points)
    require(bool(zcta_points), "truassure_dental_plan_invalid")
    max_concurrency = int(overrides_by_key.get("max_concurrency", MAX_PROXY_CONCURRENCY))
    max_requests = int(overrides_by_key.get("max_origin_requests", MAX_ORIGIN_REQUESTS))
    off_plan_size = int(overrides_by_key.get("off_plan_sample_size", OFF_PLAN_SAMPLE_SIZE))
    require(1 <= max_concurrency <= MAX_PROXY_CONCURRENCY, "truassure_dental_plan_invalid")
    require(max_requests >= 5, "truassure_dental_plan_invalid")
    require(0 <= off_plan_size <= 200, "truassure_dental_plan_invalid")
    resolved_off_plan = None if off_plan_zips is None else tuple(off_plan_zips)
    identity = canonical_json(
        [
            ADAPTER_ID,
            universe_digest(zcta_points),
            off_plan_size,
            list(resolved_off_plan) if resolved_off_plan is not None else None,
        ]
    )
    return SearchPlan(
        root=resolved_root,
        points=zcta_points,
        max_concurrency=max_concurrency,
        max_origin_requests=max_requests,
        off_plan_sample_size=off_plan_size,
        off_plan_zips=resolved_off_plan,
        identity=identity,
    )


def load_search_plan():
    """Load the runtime TruAssure capture plan from packaged Census ZCTAs plus any mounted overrides."""
    return load_plan(_PLAN_PATH if _PLAN_PATH.is_file() else None)


async def _ensure_tenant_id(capture, client, cancel_check):
    stored_tenant = capture.get_meta("tenant_id")
    if stored_tenant:
        client.set_tenant_id(stored_tenant)
        return stored_tenant
    await cancel_check()
    tenant_id, sha256 = await client.fetch_tenant_id()
    capture.set_meta("tenant_id", tenant_id)
    capture.set_meta("cognito_sha256", sha256)
    return tenant_id


def _replay_persisted_windows(capture, planner):
    r1_retry_zips = []
    for _window_key, zip_code, radius_miles, max_records, response in capture.iter_replay_windows():
        if zip_code not in planner.points_by_zip:
            continue
        if radius_miles == MIN_RADIUS and max_records == R1_RETRY_MAX_ROWS:
            if not response.is_capped and not response.is_ungeocodable:
                planner.mark_covered(zip_code)
            continue
        _newly_covered, needs_r1_retry = planner.apply_response(zip_code, radius_miles, response)
        if needs_r1_retry:
            r1_retry_zips.append(zip_code)
    return [
        zip_code
        for zip_code in dict.fromkeys(r1_retry_zips)
        if zip_code in planner.uncovered and zip_code not in planner.unqueryable
    ]


async def _run_r1_retry(capture, client, planner, zip_code, cancel_check):
    window_key = f"{zip_code}:{MIN_RADIUS}:{R1_RETRY_MAX_ROWS}"
    if not capture.has_window(window_key):
        await cancel_check()
        response, raw_bytes, sha256 = await client.fetch_dentist_locations(
            zip_code, MIN_RADIUS, max_records=R1_RETRY_MAX_ROWS
        )
        capture.record_search_window(
            SearchWindowRecord(window_key, zip_code, MIN_RADIUS, R1_RETRY_MAX_ROWS, response, raw_bytes, sha256)
        )
        require(not response.is_capped, "truassure_dental_r1_cap_exceeded")
        if response.is_ungeocodable:
            planner.mark_ungeocodable(zip_code)
            return
    planner.mark_covered(zip_code)


async def _execute_one_cover_window(capture, client, planner, zip_code, radius_miles, cancel_check):
    window_key = f"{zip_code}:{radius_miles}:{SERVER_MAX_ROWS}"
    await cancel_check()
    response, raw_bytes, sha256 = await client.fetch_dentist_locations(
        zip_code, radius_miles, max_records=SERVER_MAX_ROWS
    )
    capture.record_search_window(
        SearchWindowRecord(window_key, zip_code, radius_miles, SERVER_MAX_ROWS, response, raw_bytes, sha256)
    )
    _newly_covered, needs_r1_retry = planner.apply_response(zip_code, radius_miles, response)
    if needs_r1_retry:
        await _run_r1_retry(capture, client, planner, zip_code, cancel_check)


async def _run_zcta_cover_sweep(capture, client, plan, cancel_check, progress):
    planner = TruAssureCoverPlanner(plan.points)
    pending_r1_zips = _replay_persisted_windows(capture, planner)
    for zip_code in pending_r1_zips:
        await _run_r1_retry(capture, client, planner, zip_code, cancel_check)

    in_flight_radius_by_zip = {}
    tasks_by_zip = {}
    fetched_windows = 0

    try:
        while True:
            await cancel_check()
            while len(tasks_by_zip) < plan.max_concurrency:
                next_pair = planner.next_independent_query(in_flight_radius_by_zip)
                if next_pair is None:
                    break
                zip_code, radius_miles = next_pair
                in_flight_radius_by_zip[zip_code] = radius_miles
                tasks_by_zip[zip_code] = asyncio.create_task(
                    _execute_one_cover_window(capture, client, planner, zip_code, radius_miles, cancel_check)
                )
            if not tasks_by_zip:
                break
            done_tasks, _pending_tasks = await asyncio.wait(tasks_by_zip.values(), return_when=asyncio.FIRST_COMPLETED)
            for done_task in done_tasks:
                finished_zip = next(zip_code for zip_code, task in tasks_by_zip.items() if task is done_task)
                tasks_by_zip.pop(finished_zip, None)
                in_flight_radius_by_zip.pop(finished_zip, None)
                done_task.result()
                fetched_windows += 1
                if fetched_windows % _PROGRESS_EVERY_WINDOWS == 0:
                    await progress({**capture.progress(len(planner.uncovered)), **client.transport_snapshot()})
    except BaseException:
        for task in tasks_by_zip.values():
            if not task.done():
                task.cancel()
        if tasks_by_zip:
            await asyncio.gather(*tasks_by_zip.values(), return_exceptions=True)
        raise

    for large_zip in sorted(planner.max_radius_incomplete):
        window_key = f"{large_zip}:{MAX_RADIUS}:{SERVER_MAX_ROWS}"
        require(capture.has_window(window_key), "truassure_dental_large_zcta_missing")
        planner.certify_max_radius_fallback(large_zip)

    remaining_uncovered = planner.uncovered - planner.unqueryable
    require(not remaining_uncovered, "truassure_dental_cover_incomplete")
    return planner


async def _run_off_plan_verification(capture, client, plan, planner, cancel_check):
    if plan.off_plan_zips is not None:
        selected_zips = plan.off_plan_zips
    else:
        selected_zips = select_verification_zips(
            plan.points,
            planner.queried,
            count=plan.off_plan_sample_size,
            excluded_zips=planner.unqueryable,
        )
    completed_zips = capture.completed_off_plan_zips()
    pending_zips = [zip_code for zip_code in selected_zips if zip_code not in completed_zips]
    if pending_zips:
        known_keys = capture.known_row_keys()
        for zip_code in pending_zips:
            await cancel_check()
            response, _raw_bytes, _sha256 = await client.fetch_dentist_locations(
                zip_code, OFF_PLAN_RADIUS_MILES, max_records=SERVER_MAX_ROWS
            )
            if response.is_ungeocodable:
                capture.record_off_plan_check(zip_code, 0, [])
                continue
            missing_keys = [
                entry["row_key"]
                for entry in response.entries
                if entry["row_key"] not in known_keys
                and (not response.is_capped or entry["distance"] < (response.max_distance or 0.0))
            ]
            capture.record_off_plan_check(zip_code, len(response.entries), missing_keys)
    summary_by_field = capture.off_plan_summary()
    require(summary_by_field["missing_row_count"] == 0, "truassure_dental_off_plan_missing_rows")
    return summary_by_field


async def prepare_capture(directory, capture, proof_by_field, *, progress, cancel_check):
    """Run Stage 2 read-only NPPES resolution (with gender tie-break) and stage Plan-Net M5 blocks."""
    await cancel_check()
    if not capture.has_npi_resolutions():
        provider_entries = list(capture.iter_provider_rows())
        candidate_entries, row_key_by_ain = build_npi_candidate_entries(provider_entries)
        keys_by_office = compute_office_address_keys(candidate_entries)
        reference_index = await load_reference_index_from_db(directory, candidate_entries, keys_by_office, cancel_check)
        await cancel_check()
        resolved_pairs = resolve_rows_from_reference_index(candidate_entries, keys_by_office, reference_index)
        mapped_resolutions = [(row_key_by_ain[ain], npi, tier) for ain, npi, tier in resolved_pairs]
        capture.store_npi_resolutions(mapped_resolutions)
        del reference_index, keys_by_office, candidate_entries, provider_entries, resolved_pairs, mapped_resolutions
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
            "truassure_dental_npi_resolution": summary_by_field["npi_resolution_by_tier"],
            "truassure_dental_resource_counts": summary_by_field["resource_counts"],
        }
    )


async def _run_capture_phases(capture, plan, binding, http_session, cancel_check, progress, pause):
    should_close_session = http_session is None
    session = aiohttp.ClientSession() if should_close_session else http_session
    try:
        client = TruAssureDentalHTTP(
            session,
            binding,
            pause=pause,
            max_requests=plan.max_origin_requests,
            cancel_check=cancel_check,
        )
        await _ensure_tenant_id(capture, client, cancel_check)
        planner = await _run_zcta_cover_sweep(capture, client, plan, cancel_check, progress)
        off_plan_proof = await _run_off_plan_verification(capture, client, plan, planner, cancel_check)
        transport_stats = client.transport_snapshot()
    finally:
        if should_close_session:
            await session.close()
    return {
        **capture.summary(RESOURCE_TYPES),
        "adapter_id": ADAPTER_ID,
        "coverage_mode": COVERAGE_MODE,
        "zctas_total": len(plan.points),
        "zctas_queried": len(planner.queried),
        "zctas_unqueryable": len(planner.unqueryable),
        "zctas_max_radius_fallback": len(planner.zip_centroid_fallback_zips),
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
    """Acquire TruAssure Dental inside the source lock with zero DB locks held."""
    require(
        isinstance(root_run_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id) is not None,
        "truassure_dental_acquisition_root_invalid",
    )
    if binding is None:
        raise SourceProxyError("truassure_dental_directory_authenticated_proxy_required")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    if lock.try_acquire() is None:
        raise ValueError("truassure_dental_directory_capture_active")
    try:
        db_path = plan.root / root_run_id / "capture.sqlite3"
        has_file = db_path.is_file()
        require(has_file or not require_retained, "truassure_dental_directory_retained_capture_required")
        _directory(db_path.parent)
        mode = "rw" if has_file else "rwc"
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode={mode}", uri=True)) as connection:
            is_fresh = not has_file or not is_initialized_capture(connection)
            require(not (is_fresh and require_retained), "truassure_dental_directory_retained_capture_required")
            capture = TruAssureDentalCapture(connection, plan.identity, plan.max_origin_requests, is_fresh=is_fresh)
            proof_by_field = await _run_capture_phases(
                capture, plan, binding, http_session, cancel_check, progress, pause
            )
            yield capture, proof_by_field
    finally:
        lock.release()
