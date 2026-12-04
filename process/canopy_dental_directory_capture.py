# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable nationwide capture for Canopy Insurance Dental with boundary reconciliation and NPPES resolution."""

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

import aiohttp

from process.ameritas_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_rows_from_reference_index,
)
from process.canopy_dental_directory_contract import (
    ADAPTER_ID,
    BOUNDARY_SEARCH_PAGE_SIZE,
    COVERAGE_MODE,
    DEFAULT_PAGE_SIZE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_ORIGIN_REQUESTS,
    MAX_PAGE_SIZE,
    MAX_PROXY_CONCURRENCY,
    OFF_PLAN_SAMPLE_SIZE,
    ORG_NAME,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    require,
    strip_provider_name_for_boundary_search,
)
from process.canopy_dental_directory_http import CanopyDentalHTTP
from process.canopy_dental_directory_normalization import normalize_and_stage
from process.canopy_dental_directory_store import (
    CanopyDentalCapture,
    build_npi_candidate_entries,
    is_initialized_capture,
)
from process.ext.source_http_proxy import SourceProxyError
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_PATH = Path("/var/run/provider-directory/canopy-dental/plan.json")
_DEFAULT_ZCTA_PATH = Path(__file__).resolve().parents[1] / "support" / "zip" / "census-zcta-2024.tsv.gz"
_PROGRESS_EVERY_PAGES = 10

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
    """Validated capture configuration for Canopy Insurance Dental."""

    root: Path
    page_size: int
    boundary_page_size: int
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
        "canopy_dental_artifact_root_invalid",
    )
    return _directory(resolved / SOURCE_ID)


def _read_optional_plan_overrides(path):
    if path is None or not path.is_file():
        return {}
    parsed = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(parsed, dict), "canopy_dental_plan_invalid")
    return parsed


@cache
def load_off_plan_zips(sample_size=OFF_PLAN_SAMPLE_SIZE, zcta_path=None):
    """Select stratified US ZCTAs deterministically from the packaged Census ZCTA table."""
    if sample_size <= 0:
        return ()
    resolved_path = _DEFAULT_ZCTA_PATH if zcta_path is None else Path(zcta_path)
    opener = gzip.open if str(resolved_path).endswith(".gz") else open
    all_zips = []
    with opener(resolved_path, "rt", encoding="utf-8", newline="") as stream:
        for entry in csv.DictReader(stream, delimiter="\t"):
            zip_code = (entry.get("zcta5") or "").strip()
            if len(zip_code) == 5 and zip_code.isdigit():
                all_zips.append(zip_code)
    all_zips.sort()
    if len(all_zips) <= sample_size:
        return tuple(all_zips)
    step = len(all_zips) / sample_size
    return tuple(all_zips[int(idx * step)] for idx in range(sample_size))


def load_plan(path=None, root=None, off_plan_zips=None):
    """Build a deterministic capture plan with optional mounted overrides."""
    overrides_by_key = _read_optional_plan_overrides(path)
    resolved_root = _artifact_root() if root is None else Path(root)
    page_size = int(overrides_by_key.get("page_size", DEFAULT_PAGE_SIZE))
    boundary_page_size = int(overrides_by_key.get("boundary_page_size", BOUNDARY_SEARCH_PAGE_SIZE))
    max_concurrency = int(overrides_by_key.get("max_concurrency", MAX_PROXY_CONCURRENCY))
    max_requests = int(overrides_by_key.get("max_origin_requests", MAX_ORIGIN_REQUESTS))
    off_plan_size = int(overrides_by_key.get("off_plan_sample_size", OFF_PLAN_SAMPLE_SIZE))
    require(1 <= page_size <= MAX_PAGE_SIZE, "canopy_dental_plan_invalid")
    require(1 <= boundary_page_size <= MAX_PAGE_SIZE, "canopy_dental_plan_invalid")
    require(1 <= max_concurrency <= MAX_PROXY_CONCURRENCY, "canopy_dental_plan_invalid")
    require(max_requests >= 10, "canopy_dental_plan_invalid")
    require(0 <= off_plan_size <= 200, "canopy_dental_plan_invalid")
    if off_plan_zips is not None:
        resolved_zips = tuple(off_plan_zips)
    else:
        resolved_zips = load_off_plan_zips(off_plan_size)
    identity = canonical_json([ADAPTER_ID, page_size, boundary_page_size, list(resolved_zips)])
    return SearchPlan(
        root=resolved_root,
        page_size=page_size,
        boundary_page_size=boundary_page_size,
        max_concurrency=max_concurrency,
        max_origin_requests=max_requests,
        off_plan_zips=resolved_zips,
        identity=identity,
    )


def load_search_plan():
    """Load the runtime Canopy capture plan from packaged defaults plus any mounted override file."""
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


async def _run_bounded_workers(work_entries, concurrency, worker_fn):
    if not work_entries:
        return
    pending_iter = iter(work_entries)
    worker_count = min(max(1, concurrency), len(work_entries))

    async def _worker():
        for entry in pending_iter:
            await worker_fn(entry)

    await _gather_cancelling_siblings([_worker() for _ in range(worker_count)])


async def _ensure_filters(capture, client, cancel_check):
    if capture.get_meta("filters_sha256") is not None:
        return
    await cancel_check()
    specialties, sha256 = await client.fetch_filters()
    capture.set_meta("filters_specialties", list(specialties))
    capture.set_meta("filters_sha256", sha256)


def _validate_page_totals(capture, page, expected_page_size):
    require(page.records_per_page == expected_page_size, "canopy_dental_page_size_mismatch")
    frozen_records = capture.get_meta("total_records")
    frozen_pages = capture.get_meta("total_pages")
    if frozen_records is None:
        require(page.total_records > 0 and page.total_pages >= 1, "canopy_dental_empty_directory")
        capture.set_meta("total_records", page.total_records)
        capture.set_meta("total_pages", page.total_pages)
        return page.total_records, page.total_pages
    require(
        page.total_records == frozen_records and page.total_pages == frozen_pages,
        "canopy_dental_snapshot_drifted",
    )
    return frozen_records, frozen_pages


async def _run_global_page_sweep(capture, client, plan, cancel_check, progress):
    completed_pages = capture.completed_page_numbers()
    if 1 not in completed_pages:
        await cancel_check()
        page_one, raw_bytes, sha256 = await client.fetch_global_page(1, plan.page_size)
        require(page_one.page_number == 1, "canopy_dental_page_number_mismatch")
        _validate_page_totals(capture, page_one, plan.page_size)
        capture.record_global_page(page_one, raw_bytes, sha256)
        completed_pages.add(1)
    total_pages = int(capture.get_meta("total_pages"))
    pending_pages = [num for num in range(1, total_pages + 1) if num not in completed_pages]
    fetched_pages = [0]

    async def _fetch_page(page_num):
        await cancel_check()
        page, raw_bytes, sha256 = await client.fetch_global_page(page_num, plan.page_size)
        require(page.page_number == page_num, "canopy_dental_page_number_mismatch")
        _validate_page_totals(capture, page, plan.page_size)
        capture.record_global_page(page, raw_bytes, sha256)
        fetched_pages[0] += 1
        if fetched_pages[0] % _PROGRESS_EVERY_PAGES == 0:
            await progress({**capture.progress(), **client.transport_snapshot()})

    await _run_bounded_workers(pending_pages, plan.max_concurrency, _fetch_page)
    require(len(capture.completed_page_numbers()) == total_pages, "canopy_dental_pages_incomplete")
    return total_pages


def detect_boundary_search_terms(page_boundaries, *, include_all_edges=False):
    """Collect stripped provider names at page boundaries to close non-deterministic ties."""
    search_terms = []
    seen_terms = set()
    for idx in range(len(page_boundaries) - 1):
        _left_num, _left_first, left_last = page_boundaries[idx]
        _right_num, right_first, _right_last = page_boundaries[idx + 1]
        left_term = strip_provider_name_for_boundary_search(left_last)
        right_term = strip_provider_name_for_boundary_search(right_first)
        candidates = ()
        if include_all_edges:
            candidates = (left_term, right_term)
        elif left_term and right_term and left_term.casefold() == right_term.casefold():
            candidates = (left_term,)
        for term in candidates:
            if term and term.casefold() not in seen_terms:
                seen_terms.add(term.casefold())
                search_terms.append(term)
    return tuple(search_terms)


def _boundary_offset_window(left_page_number, page_size):
    """Select a shifted (page_number, page_size) global window centered on left_page_number * page_size."""
    boundary_offset = left_page_number * page_size
    if page_size >= 2000:
        candidate_sizes = (3511, 3701, 4001)
    else:
        candidate_sizes = tuple(
            size
            for size in (page_size + 1, page_size + 2, page_size + 3, max(2, page_size - 1))
            if 2 <= size <= MAX_PAGE_SIZE
        )
    best_size = max(candidate_sizes, key=lambda size: min(boundary_offset % size, size - (boundary_offset % size)))
    return (boundary_offset // best_size) + 1, best_size


def _tied_pages_by_term(page_boundaries):
    pages_by_term = {}
    for idx in range(len(page_boundaries) - 1):
        left_num, _left_first, left_last = page_boundaries[idx]
        _right_num, right_first, _right_last = page_boundaries[idx + 1]
        left_term = strip_provider_name_for_boundary_search(left_last)
        right_term = strip_provider_name_for_boundary_search(right_first)
        if left_term and right_term and left_term.casefold() == right_term.casefold():
            pages_by_term.setdefault(left_term.casefold(), []).append(left_num)
    return pages_by_term


async def _reconcile_offset_window(capture, client, plan, left_page_number, cancel_check):
    alt_page, alt_size = _boundary_offset_window(left_page_number, plan.page_size)
    offset_key = f"__offset__:{alt_size}:{alt_page}"
    if capture.has_boundary_search_page(offset_key, 1):
        return
    await cancel_check()
    page, raw_bytes, sha256 = await client.fetch_global_page(alt_page, alt_size)
    require(page.page_number == alt_page, "canopy_dental_page_number_mismatch")
    require(page.records_per_page == alt_size, "canopy_dental_page_size_mismatch")
    expected_total = int(capture.get_meta("total_records") or 0)
    expected_alt_pages = (expected_total + alt_size - 1) // alt_size if expected_total else 0
    require(
        page.total_records == expected_total and page.total_pages == expected_alt_pages,
        "canopy_dental_snapshot_drifted",
    )
    capture.record_boundary_search_page(offset_key, page, raw_bytes, sha256, page_number=1)


async def _reconcile_one_boundary_term(capture, client, plan, term_spec, cancel_check):
    search_term, tied_pages = term_spec
    if not capture.has_boundary_search_page(search_term, 1):
        await cancel_check()
        page_one, raw_bytes, sha256 = await client.fetch_boundary_search(search_term, 1, plan.boundary_page_size)
        capture.record_boundary_search_page(search_term, page_one, raw_bytes, sha256, page_number=1)
    total_pages = capture.boundary_search_total_pages(search_term) or 0
    if total_pages == 0 and tied_pages:
        for left_page_number in tied_pages:
            await _reconcile_offset_window(capture, client, plan, left_page_number, cancel_check)
        return
    for page_num in range(2, total_pages + 1):
        if capture.has_boundary_search_page(search_term, page_num):
            continue
        await cancel_check()
        page, raw_bytes, sha256 = await client.fetch_boundary_search(search_term, page_num, plan.boundary_page_size)
        capture.record_boundary_search_page(search_term, page, raw_bytes, sha256, page_number=page_num)


async def _run_boundary_reconciliation(capture, client, plan, cancel_check):
    page_boundaries = capture.page_boundary_names()
    pages_by_term = _tied_pages_by_term(page_boundaries)
    terms = list(detect_boundary_search_terms(page_boundaries))
    if terms:
        term_specs = [(term, pages_by_term.get(term.casefold(), ())) for term in terms]
        await _run_bounded_workers(
            term_specs,
            plan.max_concurrency,
            lambda spec: _reconcile_one_boundary_term(capture, client, plan, spec, cancel_check),
        )
    expected_total = int(capture.get_meta("total_records") or 0)
    proven_duplicates = capture.proven_upstream_duplicates()
    if capture.provider_row_count() < max(0, expected_total - proven_duplicates):
        all_tied_pages = sorted({page_num for nums in pages_by_term.values() for page_num in nums})
        if all_tied_pages:
            await _run_bounded_workers(
                all_tied_pages,
                plan.max_concurrency,
                lambda page_num: _reconcile_offset_window(capture, client, plan, page_num, cancel_check),
            )
            proven_duplicates = capture.proven_upstream_duplicates()
    if capture.provider_row_count() < max(0, expected_total - proven_duplicates):
        reconciled_terms = {term.casefold() for term in terms}
        edge_terms = [
            term
            for term in detect_boundary_search_terms(page_boundaries, include_all_edges=True)
            if term.casefold() not in reconciled_terms
        ]
        if edge_terms:
            await _run_bounded_workers(
                [(term, ()) for term in edge_terms],
                plan.max_concurrency,
                lambda spec: _reconcile_one_boundary_term(capture, client, plan, spec, cancel_check),
            )
            terms.extend(edge_terms)
            proven_duplicates = capture.proven_upstream_duplicates()
    require(
        capture.provider_row_count() >= max(0, expected_total - proven_duplicates),
        "canopy_dental_boundary_rows_missing",
    )
    return len(terms), proven_duplicates


async def _probe_off_plan_zip(capture, client, known_ids, zip_code, cancel_check):
    await cancel_check()
    page_one, _sha256 = await client.fetch_off_plan_zip(zip_code, page_number=1)
    is_empty_zip = page_one.page_number == 0 and page_one.total_pages == 0 and page_one.total_records == 0
    require(page_one.page_number == 1 or is_empty_zip, "canopy_dental_page_number_mismatch")
    returned_rows = len(page_one.entries)
    missing_ids = {
        entry["provider_address_id"] for entry in page_one.entries if entry["provider_address_id"] not in known_ids
    }
    for page_num in range(2, page_one.total_pages + 1):
        await cancel_check()
        page, _page_sha = await client.fetch_off_plan_zip(zip_code, page_number=page_num)
        require(page.page_number == page_num, "canopy_dental_page_number_mismatch")
        require(
            page.total_pages == page_one.total_pages and page.total_records == page_one.total_records,
            "canopy_dental_off_plan_drifted",
        )
        returned_rows += len(page.entries)
        missing_ids.update(
            entry["provider_address_id"] for entry in page.entries if entry["provider_address_id"] not in known_ids
        )
    capture.record_off_plan_check(zip_code, returned_rows, page_one.total_records, sorted(missing_ids))


async def _run_off_plan_verification(capture, client, plan, cancel_check):
    completed_zips = capture.completed_off_plan_zips()
    pending_zips = [zip_code for zip_code in plan.off_plan_zips if zip_code not in completed_zips]
    if pending_zips:
        known_ids = capture.known_address_ids()
        await _run_bounded_workers(
            pending_zips,
            plan.max_concurrency,
            lambda zip_code: _probe_off_plan_zip(capture, client, known_ids, zip_code, cancel_check),
        )
    summary_by_field = capture.off_plan_summary()
    require(summary_by_field["missing_row_count"] == 0, "canopy_dental_off_plan_missing_rows")
    return summary_by_field


async def prepare_capture(directory, capture, proof_by_field, *, progress, cancel_check):
    """Run Stage 2 read-only NPPES resolution and project normalized Plan-Net M5 blocks."""
    await cancel_check()
    if not capture.has_npi_resolutions():
        provider_entries = list(capture.iter_provider_rows())
        candidate_entries, address_id_by_ain = build_npi_candidate_entries(provider_entries)
        keys_by_office = compute_office_address_keys(candidate_entries)
        reference_index = await load_reference_index_from_db(directory, candidate_entries, keys_by_office, cancel_check)
        await cancel_check()
        resolved_pairs = resolve_rows_from_reference_index(candidate_entries, keys_by_office, reference_index)
        mapped_resolutions = [(address_id_by_ain[ain], npi, tier) for ain, npi, tier in resolved_pairs]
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
            "canopy_dental_npi_resolution": summary_by_field["npi_resolution_by_tier"],
            "canopy_dental_resource_counts": summary_by_field["resource_counts"],
        }
    )


async def _run_capture_phases(capture, plan, binding, http_session, cancel_check, progress, pause):
    should_close_session = http_session is None
    session = aiohttp.ClientSession() if should_close_session else http_session
    try:
        client = CanopyDentalHTTP(
            session,
            binding,
            pause=pause,
            max_requests=plan.max_origin_requests,
            cancel_check=cancel_check,
        )
        await _ensure_filters(capture, client, cancel_check)
        total_pages = await _run_global_page_sweep(capture, client, plan, cancel_check, progress)
        reconciled_terms, proven_duplicates = await _run_boundary_reconciliation(capture, client, plan, cancel_check)
        off_plan_proof = await _run_off_plan_verification(capture, client, plan, cancel_check)
        transport_stats = client.transport_snapshot()
    finally:
        if should_close_session:
            await session.close()
    return {
        **capture.summary(RESOURCE_TYPES),
        "adapter_id": ADAPTER_ID,
        "coverage_mode": COVERAGE_MODE,
        "total_pages_expected": total_pages,
        "total_records_expected": int(capture.get_meta("total_records") or 0),
        "proven_upstream_duplicates": proven_duplicates,
        "boundary_terms_reconciled": reconciled_terms,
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
    """Acquire Canopy Insurance Dental inside the source lock with zero DB locks held."""
    require(
        isinstance(root_run_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id) is not None,
        "canopy_dental_acquisition_root_invalid",
    )
    if binding is None:
        raise SourceProxyError("canopy_dental_directory_authenticated_proxy_required")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    if lock.try_acquire() is None:
        raise ValueError("canopy_dental_directory_capture_active")
    try:
        db_path = plan.root / root_run_id / "capture.sqlite3"
        has_file = db_path.is_file()
        require(has_file or not require_retained, "canopy_dental_directory_retained_capture_required")
        _directory(db_path.parent)
        mode = "rw" if has_file else "rwc"
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode={mode}", uri=True)) as connection:
            is_fresh = not has_file or not is_initialized_capture(connection)
            require(not (is_fresh and require_retained), "canopy_dental_directory_retained_capture_required")
            capture = CanopyDentalCapture(connection, plan.identity, plan.max_origin_requests, is_fresh=is_fresh)
            proof_by_field = await _run_capture_phases(
                capture, plan, binding, http_session, cancel_check, progress, pause
            )
            yield capture, proof_by_field
    finally:
        lock.release()
