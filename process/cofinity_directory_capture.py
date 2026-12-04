# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable nationwide capture for Cofinity with county partitioning, detail NPI enrichment, and ZCTA verification."""

from __future__ import annotations

import asyncio
import csv
import gc
import gzip
import json
import os
import re
import sqlite3
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from tempfile import gettempdir

from process.cofinity_directory_contract import (
    ADAPTER_ID,
    COUNTY_SPLIT_THRESHOLD,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    LOCATION_TYPE_ALL,
    LOCATION_TYPE_HYBRID,
    LOCATION_TYPE_PHYSICAL,
    LOCATION_TYPE_VIRTUAL,
    MAX_ORIGIN_REQUESTS,
    MAX_PROXY_CONCURRENCY,
    MIN_COUNTY_COVERAGE_DENOMINATOR,
    MIN_COUNTY_COVERAGE_NUMERATOR,
    OFF_PLAN_MAX_PAGES_PER_ZIP,
    OFF_PLAN_RADIUS_MILES,
    OFF_PLAN_SAMPLE_SIZE,
    ORG_NAME,
    PAGE_CHUNK_SIZE,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    CofinitySearchSlice,
    make_slice_key,
    require,
)
from process.cofinity_directory_http import CofinityHTTPTransport
from process.cofinity_directory_normalization import normalize_and_stage
from process.cofinity_directory_store import CofinityCapture, is_initialized_capture
from process.ext.source_http_proxy import SourceProxyError
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_PATH = Path("/var/run/provider-directory/cofinity/plan.json")
_DEFAULT_ZCTA_PATH = Path(__file__).resolve().parents[1] / "support" / "zip" / "census-zcta-2024.tsv.gz"
_PROGRESS_EVERY_PAGES = 50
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
    """Validated capture configuration for Cofinity."""

    root: Path
    county_split_threshold: int
    page_chunk_size: int
    max_concurrency: int
    max_origin_requests: int
    off_plan_zips: tuple[str, ...]
    identity: str


def _artifact_root():
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    resolved = configured.resolve()
    require(
        configured.is_absolute()
        and resolved != Path("/")
        and not resolved.is_relative_to(Path(gettempdir()).resolve()),
        "cofinity_artifact_root_invalid",
    )
    return _directory(resolved / SOURCE_ID)


def _read_optional_plan_overrides(path):
    if path is None or not path.is_file():
        return {}
    parsed = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(parsed, dict), "cofinity_plan_invalid")
    return parsed


@cache
def load_off_plan_zips(sample_size=OFF_PLAN_SAMPLE_SIZE, zcta_path=None):
    """Select stratified Michigan ZCTAs (48xxx-49xxx) from the packaged Census ZCTA table."""
    if sample_size <= 0:
        return ()
    resolved_path = _DEFAULT_ZCTA_PATH if zcta_path is None else Path(zcta_path)
    opener = gzip.open if str(resolved_path).endswith(".gz") else open
    mi_zips = []
    with opener(resolved_path, "rt", encoding="utf-8", newline="") as stream:
        for entry_by_col in csv.DictReader(stream, delimiter="\t"):
            zip_code = (entry_by_col.get("zcta5") or "").strip()
            if len(zip_code) == 5 and zip_code.isdigit() and zip_code.startswith(("48", "49")):
                mi_zips.append(zip_code)
    mi_zips.sort()
    if len(mi_zips) <= sample_size:
        return tuple(mi_zips)
    step = len(mi_zips) / sample_size
    return tuple(mi_zips[int(idx * step)] for idx in range(sample_size))


def load_plan(path=None, root=None, off_plan_zips=None):
    """Build a deterministic capture plan with optional mounted overrides."""
    overrides_by_key = _read_optional_plan_overrides(path)
    resolved_root = _artifact_root() if root is None else Path(root)
    split_threshold = int(overrides_by_key.get("county_split_threshold", COUNTY_SPLIT_THRESHOLD))
    chunk_size = int(overrides_by_key.get("page_chunk_size", PAGE_CHUNK_SIZE))
    max_concurrency = int(overrides_by_key.get("max_concurrency", MAX_PROXY_CONCURRENCY))
    max_requests = int(overrides_by_key.get("max_origin_requests", MAX_ORIGIN_REQUESTS))
    off_plan_size = int(overrides_by_key.get("off_plan_sample_size", OFF_PLAN_SAMPLE_SIZE))
    require(split_threshold >= 1, "cofinity_plan_invalid")
    require(1 <= chunk_size <= 200, "cofinity_plan_invalid")
    require(1 <= max_concurrency <= MAX_PROXY_CONCURRENCY, "cofinity_plan_invalid")
    require(max_requests >= 20, "cofinity_plan_invalid")
    require(0 <= off_plan_size <= 200, "cofinity_plan_invalid")
    resolved_zips = tuple(off_plan_zips) if off_plan_zips is not None else load_off_plan_zips(off_plan_size)
    identity = canonical_json([ADAPTER_ID, split_threshold, list(resolved_zips)])
    return SearchPlan(
        root=resolved_root,
        county_split_threshold=split_threshold,
        page_chunk_size=chunk_size,
        max_concurrency=max_concurrency,
        max_origin_requests=max_requests,
        off_plan_zips=resolved_zips,
        identity=identity,
    )


def load_search_plan():
    """Load the runtime Cofinity capture plan from packaged defaults plus any mounted override file."""
    return load_plan(_PLAN_PATH if _PLAN_PATH.is_file() else None)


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


async def _run_session_workers(work_entries, transport, concurrency, handler):
    if not work_entries:
        return
    pending_iter = iter(work_entries)
    worker_count = min(max(1, concurrency), len(work_entries))

    async def _worker():
        worker_session = transport.make_worker_session()
        try:
            for work_unit in pending_iter:
                await handler(worker_session, work_unit)
        finally:
            await worker_session.close()

    await _gather_cancelling_siblings([_worker() for _ in range(worker_count)])


async def _ensure_states(capture, transport, cancel_check):
    existing_states = capture.get_meta("states")
    if existing_states is not None:
        return tuple(existing_states)
    await cancel_check()
    worker_session = transport.make_worker_session()
    try:
        states, sha256_hex = await worker_session.fetch_states()
    finally:
        await worker_session.close()
    capture.set_meta("states", list(states))
    capture.set_meta("states_sha256", sha256_hex)
    return states


async def _ensure_state_counties(capture, transport, state_code):
    """Fetch and persist the canonical list of counties for a large state."""
    county_meta_key = f"counties:{state_code}"
    counties = capture.get_meta(county_meta_key)
    if counties is not None:
        return counties
    worker_session = transport.make_worker_session()
    try:
        fetched_counties, _csha = await worker_session.fetch_counties(state_code)
    finally:
        await worker_session.close()
    counties = list(fetched_counties)
    capture.set_meta(county_meta_key, counties)
    return counties


async def _probe_state_location_split(capture, transport, state_code, state_total, cancel_check):
    """Verify exact additive LocationType partitioning and stage VirtualOnly/Hybrid page 0."""
    split_meta_key = f"location_split:{state_code}"
    split_counts_by_type = capture.get_meta(split_meta_key)
    if split_counts_by_type is not None:
        return split_counts_by_type
    split_counts_by_type = {}
    worker_session = transport.make_worker_session()
    try:
        for loc_type in (LOCATION_TYPE_PHYSICAL, LOCATION_TYPE_VIRTUAL, LOCATION_TYPE_HYBRID):
            await cancel_check()
            loc_slice = CofinitySearchSlice(
                slice_key=make_slice_key(state_code, "", loc_type),
                state_code=state_code,
                county_name="",
                location_type=loc_type,
            )
            page, raw_bytes, sha256_hex = await worker_session.fetch_slice_page(loc_slice, 0)
            require(page.current_page_index == 0, "cofinity_page_index_mismatch")
            split_counts_by_type[loc_type] = page.total_records
            if loc_type != LOCATION_TYPE_PHYSICAL:
                capture.record_slice(loc_slice, page.total_records, page.page_count)
                if page.total_records > 0:
                    capture.record_search_page(loc_slice, 0, page, raw_bytes, sha256_hex)
    finally:
        await worker_session.close()
    require(sum(split_counts_by_type.values()) == state_total, "cofinity_location_type_split_mismatch")
    capture.set_meta(split_meta_key, split_counts_by_type)
    return split_counts_by_type


async def _probe_state_county_slices(capture, transport, plan, state_code, counties, cancel_check):
    """Probe page 0 of every missing physical county slice for a large state."""
    pending_counties = [
        county_name
        for county_name in counties
        if capture.get_slice(make_slice_key(state_code, county_name, LOCATION_TYPE_PHYSICAL)) is None
    ]

    async def _probe_county(worker_session, county_name):
        await cancel_check()
        county_slice = CofinitySearchSlice(
            slice_key=make_slice_key(state_code, county_name, LOCATION_TYPE_PHYSICAL),
            state_code=state_code,
            county_name=county_name,
            location_type=LOCATION_TYPE_PHYSICAL,
        )
        page, raw_bytes, sha256_hex = await worker_session.fetch_slice_page(county_slice, 0)
        require(page.current_page_index == 0, "cofinity_page_index_mismatch")
        capture.record_slice(county_slice, page.total_records, page.page_count)
        if page.total_records > 0:
            capture.record_search_page(county_slice, 0, page, raw_bytes, sha256_hex)

    await _run_session_workers(pending_counties, transport, plan.max_concurrency, _probe_county)


async def _probe_large_state_counties(capture, transport, plan, state_code, state_total, cancel_check):
    """Partition a large state into exact Virtual/Hybrid slices plus disjoint Physical county slices."""
    counties = await _ensure_state_counties(capture, transport, state_code)
    split_counts_by_type = await _probe_state_location_split(capture, transport, state_code, state_total, cancel_check)
    await _probe_state_county_slices(capture, transport, plan, state_code, counties, cancel_check)
    county_sum = sum(
        (capture.get_slice(make_slice_key(state_code, cname, LOCATION_TYPE_PHYSICAL)) or {}).get("total_records", 0)
        for cname in counties
    )
    physical_total = int(split_counts_by_type[LOCATION_TYPE_PHYSICAL])
    require(
        county_sum <= physical_total
        and county_sum * MIN_COUNTY_COVERAGE_DENOMINATOR >= physical_total * MIN_COUNTY_COVERAGE_NUMERATOR,
        "cofinity_county_coverage_incomplete",
    )
    capture.set_meta(
        f"county_gap:{state_code}",
        {
            "state_physical_total": physical_total,
            "county_physical_sum": county_sum,
            "unmapped_gap": max(0, physical_total - county_sum),
        },
    )


async def _discover_slices(capture, transport, plan, states, cancel_check, progress):
    census_by_state = capture.get_meta("state_census") or {}
    pending_states = [st for st in states if st not in census_by_state]

    async def _probe_state(worker_session, state_code):
        await cancel_check()
        state_slice = CofinitySearchSlice(
            slice_key=make_slice_key(state_code, "", LOCATION_TYPE_ALL),
            state_code=state_code,
            county_name="",
            location_type=LOCATION_TYPE_ALL,
        )
        page, raw_bytes, sha256_hex = await worker_session.fetch_slice_page(state_slice, 0)
        require(page.current_page_index == 0, "cofinity_page_index_mismatch")
        census_by_state[state_code] = page.total_records
        if page.total_records <= plan.county_split_threshold:
            capture.record_slice(state_slice, page.total_records, page.page_count)
            if page.total_records > 0:
                capture.record_search_page(state_slice, 0, page, raw_bytes, sha256_hex)

    if pending_states:
        await _run_session_workers(pending_states, transport, plan.max_concurrency, _probe_state)
        capture.set_meta("state_census", census_by_state)
        await progress({"cofinity_states_probed": len(census_by_state), **transport.transport_snapshot()})

    large_states = sorted(st for st, count in census_by_state.items() if int(count) > plan.county_split_threshold)
    for state_code in large_states:
        await _probe_large_state_counties(
            capture, transport, plan, state_code, int(census_by_state[state_code]), cancel_check
        )
    require(sum(int(cnt) for cnt in census_by_state.values()) > 0, "cofinity_empty_directory")
    return census_by_state


def _build_pending_page_chunks(capture, chunk_size):
    chunks = []
    for slice_info in capture.list_slices():
        search_slice = slice_info["slice"]
        total_records = slice_info["total_records"]
        total_pages = slice_info["total_pages"]
        if total_records <= 0 or total_pages <= 0:
            continue
        completed = capture.completed_page_indices(search_slice.slice_key)
        pending_indices = [idx for idx in range(total_pages) if idx not in completed]
        for start in range(0, len(pending_indices), chunk_size):
            chunks.append((search_slice, total_records, total_pages, pending_indices[start : start + chunk_size]))
    return chunks


async def _run_slice_page_sweep(capture, transport, plan, cancel_check, progress):
    chunks = _build_pending_page_chunks(capture, plan.page_chunk_size)
    fetched_counts = [0]

    async def _fetch_chunk(worker_session, chunk_spec):
        search_slice, expected_records, expected_pages, page_indices = chunk_spec
        for page_index in page_indices:
            await cancel_check()
            page, raw_bytes, sha256_hex = await worker_session.fetch_slice_page(
                search_slice,
                page_index,
                total_records=expected_records,
                page_count=expected_pages,
            )
            require(page.current_page_index == page_index, "cofinity_page_index_mismatch")
            require(
                page.total_records == expected_records and page.page_count == expected_pages,
                "cofinity_slice_snapshot_drifted",
            )
            capture.record_search_page(search_slice, page_index, page, raw_bytes, sha256_hex)
            fetched_counts[0] += 1
            if fetched_counts[0] % _PROGRESS_EVERY_PAGES == 0:
                await progress({**capture.progress(), **transport.transport_snapshot()})

    await _run_session_workers(chunks, transport, plan.max_concurrency, _fetch_chunk)
    for slice_info in capture.list_slices():
        if slice_info["total_records"] <= 0:
            continue
        slice_key = slice_info["slice"].slice_key
        counts_by_page = capture.slice_page_card_counts(slice_key)
        require(len(counts_by_page) == slice_info["total_pages"], "cofinity_slice_pages_incomplete")
        require(sum(counts_by_page.values()) == slice_info["total_records"], "cofinity_slice_card_count_mismatch")
        require(
            capture.slice_distinct_key_count(slice_key) == slice_info["total_records"],
            "cofinity_slice_rows_incomplete",
        )


async def _run_detail_enrichment(capture, transport, plan, cancel_check, progress):
    pending_details = capture.pending_provider_details()
    fetched_counts = [0]

    async def _fetch_detail(worker_session, detail_spec):
        provider_id, sample_composite_key, virtual_check = detail_spec
        await cancel_check()
        detail, raw_bytes, sha256_hex = await worker_session.fetch_provider_detail(
            sample_composite_key, provider_id, virtual_check
        )
        capture.record_provider_detail(sample_composite_key, detail, raw_bytes, sha256_hex)
        fetched_counts[0] += 1
        if fetched_counts[0] % _PROGRESS_EVERY_DETAILS == 0:
            await progress({**capture.progress(), **transport.transport_snapshot()})

    await _run_session_workers(pending_details, transport, plan.max_concurrency, _fetch_detail)
    require(len(capture.pending_provider_details()) == 0, "cofinity_provider_details_incomplete")


def _off_plan_extra_page_indices(page_count):
    if page_count <= 1:
        return ()
    if page_count <= OFF_PLAN_MAX_PAGES_PER_ZIP:
        return tuple(range(1, page_count))
    return tuple(dict.fromkeys((page_count // 2, page_count - 1)))


async def _run_off_plan_verification(capture, transport, plan, cancel_check):
    completed_zips = capture.completed_off_plan_zips()
    pending_zips = [zip_code for zip_code in plan.off_plan_zips if zip_code not in completed_zips]
    if pending_zips:
        known_keys = capture.known_composite_keys()

        async def _probe_zip(worker_session, zip_code):
            await cancel_check()
            page_zero, _sha0 = await worker_session.fetch_zip_probe_page(
                zip_code, 0, expected_state="MI", radius_miles=OFF_PLAN_RADIUS_MILES
            )
            require(page_zero.current_page_index == 0, "cofinity_page_index_mismatch")
            total_returned = len(page_zero.cards)
            missing_keys = {card.composite_key for card in page_zero.cards if card.composite_key not in known_keys}
            for extra_index in _off_plan_extra_page_indices(page_zero.page_count):
                await cancel_check()
                extra_page, _sha = await worker_session.fetch_zip_probe_page(
                    zip_code,
                    extra_index,
                    expected_state="MI",
                    radius_miles=OFF_PLAN_RADIUS_MILES,
                    total_records=page_zero.total_records,
                    page_count=page_zero.page_count,
                )
                require(extra_page.current_page_index == extra_index, "cofinity_page_index_mismatch")
                total_returned += len(extra_page.cards)
                missing_keys.update(
                    card.composite_key for card in extra_page.cards if card.composite_key not in known_keys
                )
            capture.record_off_plan_check(zip_code, total_returned, page_zero.total_records, sorted(missing_keys))

        await _run_session_workers(pending_zips, transport, min(4, plan.max_concurrency), _probe_zip)

    summary_by_field = capture.off_plan_summary()
    mi_gap_info = capture.get_meta("county_gap:MI")
    allowed_gap = int(mi_gap_info.get("unmapped_gap", 0)) if isinstance(mi_gap_info, dict) else 0
    require(summary_by_field["missing_row_count"] <= allowed_gap, "cofinity_off_plan_missing_rows")
    return summary_by_field


async def prepare_capture(_directory, capture, proof_by_field, *, progress, cancel_check):
    """Project retained Cofinity rows and publisher NPI details into compressed Plan-Net M5 blocks."""
    await cancel_check()
    if not capture.has_resource_blocks():
        telemetry_by_field = normalize_and_stage(capture)
        gc.collect()
    else:
        telemetry_by_field = capture.get_meta("normalization_telemetry") or {}
    summary_by_field = capture.summary(RESOURCE_TYPES)
    proof_by_field.update(telemetry_by_field)
    proof_by_field.update(summary_by_field)
    await progress({"cofinity_resource_counts": summary_by_field["resource_counts"]})


async def _run_capture_phases(capture, plan, transport, cancel_check, progress):
    states = await _ensure_states(capture, transport, cancel_check)
    census_by_state = await _discover_slices(capture, transport, plan, states, cancel_check, progress)
    await _run_slice_page_sweep(capture, transport, plan, cancel_check, progress)
    await _run_detail_enrichment(capture, transport, plan, cancel_check, progress)
    off_plan_proof = await _run_off_plan_verification(capture, transport, plan, cancel_check)
    county_gaps_by_state = {
        st: capture.get_meta(f"county_gap:{st}")
        for st in census_by_state
        if capture.get_meta(f"county_gap:{st}") is not None
    }
    return {
        **capture.summary(RESOURCE_TYPES),
        "adapter_id": ADAPTER_ID,
        "coverage_mode": COVERAGE_MODE,
        "states_discovered": len(states),
        "state_census_total": sum(int(cnt) for cnt in census_by_state.values()),
        "county_gaps_by_state": county_gaps_by_state,
        "off_plan_check": off_plan_proof,
        **transport.transport_snapshot(),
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
    transport_overrides=None,
):
    """Acquire Cofinity inside the source lock with zero database locks held during HTTP capture."""
    require(
        isinstance(root_run_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id) is not None,
        "cofinity_acquisition_root_invalid",
    )
    if binding is None:
        raise SourceProxyError("cofinity_directory_authenticated_proxy_required")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    if lock.try_acquire() is None:
        raise ValueError("cofinity_directory_capture_active")
    try:
        db_path = plan.root / root_run_id / "capture.sqlite3"
        has_file = db_path.is_file()
        require(has_file or not require_retained, "cofinity_directory_retained_capture_required")
        _directory(db_path.parent)
        mode = "rw" if has_file else "rwc"
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode={mode}", uri=True)) as connection:
            is_fresh = not has_file or not is_initialized_capture(connection)
            require(not (is_fresh and require_retained), "cofinity_directory_retained_capture_required")
            capture = CofinityCapture(connection, plan.identity, plan.max_origin_requests, is_fresh=is_fresh)
            transport = CofinityHTTPTransport(
                binding,
                pause=pause,
                max_requests=plan.max_origin_requests,
                max_concurrency=plan.max_concurrency,
                cancel_check=cancel_check,
                overrides_by_key=transport_overrides,
            )
            proof_by_field = await _run_capture_phases(capture, plan, transport, cancel_check, progress)
            yield capture, proof_by_field
    finally:
        lock.release()
