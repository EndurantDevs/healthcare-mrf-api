# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable 50-egress multi-network capture for First Health, FCOM, and Cofinity."""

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

from process.ext.source_http_proxy import SourceProxyError
from process.first_health_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    DEFAULT_OFF_PLAN_PROBES,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    INITIAL_PROXY_CONCURRENCY,
    MAX_CROSS_PAGE_TIE_BPS,
    MAX_ORIGIN_REQUESTS,
    MAX_PROXY_CONCURRENCY,
    MAX_SNAPSHOT_DRIFT_BPS,
    MAX_UNAVAILABLE_DETAIL_BPS,
    NETWORK_SPECS,
    OFF_PLAN_MAX_PAGES_PER_ZIP,
    OFF_PLAN_RADIUS_MILES,
    ORG_NAME,
    PAGE_CHUNK_SIZE,
    PREFIX,
    RESOURCE_TYPES,
    SEARCH_PAGE_CONCURRENCY,
    SOURCE_ID,
    TRANSPORT,
    UNAVAILABLE_DETAIL_SHA256_PREFIX,
    URN,
    CofinityProviderDetail,
    FirstHealthDetailControlPending,
    FirstHealthDetailUnavailable,
    FirstHealthOffPlanProbe,
    FirstHealthSearchSlice,
    make_slice_key,
    network_spec_for_slug,
    require,
)
from process.first_health_directory_http import FirstHealthHTTPTransport
from process.first_health_directory_normalization import normalize_and_stage
from process.first_health_directory_store import FirstHealthCapture, is_initialized_capture
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_PATH = Path("/var/run/provider-directory/first-health/plan.json")
_PAGE_BATCH_FLUSH_SIZE = 25
_DETAIL_BATCH_FLUSH_SIZE = 250
_WAL_CHECKPOINT_EVERY_PAGES = 500
_WAL_CHECKPOINT_EVERY_DETAILS = 5000
_PROGRESS_EVERY_PAGES = 100
_PROGRESS_EVERY_DETAILS = 2500
_MAX_COLD_START_DEFERS = 64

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
    """Validated multi-network capture configuration for First Health."""

    root: Path
    network_slugs: tuple[str, ...]
    page_chunk_size: int
    max_concurrency: int
    max_origin_requests: int
    off_plan_probes: tuple[FirstHealthOffPlanProbe, ...]
    identity: str


def _artifact_root():
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    resolved = configured.resolve()
    require(
        configured.is_absolute()
        and resolved != Path("/")
        and not resolved.is_relative_to(Path(gettempdir()).resolve()),
        "first_health_artifact_root_invalid",
    )
    return _directory(resolved / SOURCE_ID)


def _read_optional_plan_overrides(path):
    if path is None or not path.is_file():
        return {}
    parsed = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(parsed, dict), "first_health_plan_invalid")
    return parsed


def _parse_off_plan_probes(raw_probes, selected_slugs):
    if raw_probes is None:
        return tuple(probe for probe in DEFAULT_OFF_PLAN_PROBES if probe.network_slug in selected_slugs)
    probes = []
    for entry in raw_probes:
        if isinstance(entry, FirstHealthOffPlanProbe):
            if entry.network_slug in selected_slugs:
                probes.append(entry)
            continue
        require(isinstance(entry, dict), "first_health_plan_invalid")
        slug = str(entry.get("network_slug") or "")
        state_code = str(entry.get("state_code") or "").upper()
        zip_code = str(entry.get("zip_code") or "")
        network_spec_for_slug(slug)
        if slug in selected_slugs:
            probes.append(FirstHealthOffPlanProbe(slug, state_code, zip_code))
    return tuple(probes)


def load_plan(path=None, root=None, network_slugs=None, off_plan_probes=None):
    """Build a deterministic capture plan with optional mounted overrides."""
    overrides_by_key = _read_optional_plan_overrides(path)
    resolved_root = _artifact_root() if root is None else Path(root)
    raw_slugs = network_slugs if network_slugs is not None else overrides_by_key.get("network_slugs")
    if raw_slugs is None:
        resolved_slugs = tuple(spec.slug for spec in NETWORK_SPECS)
    else:
        resolved_slugs = tuple(dict.fromkeys(str(slug) for slug in raw_slugs))
    require(bool(resolved_slugs), "first_health_plan_invalid")
    for slug in resolved_slugs:
        network_spec_for_slug(slug)
    chunk_size = int(overrides_by_key.get("page_chunk_size", PAGE_CHUNK_SIZE))
    max_concurrency = int(overrides_by_key.get("max_concurrency", MAX_PROXY_CONCURRENCY))
    max_requests = int(overrides_by_key.get("max_origin_requests", MAX_ORIGIN_REQUESTS))
    probes = _parse_off_plan_probes(
        off_plan_probes if off_plan_probes is not None else overrides_by_key.get("off_plan_probes"),
        set(resolved_slugs),
    )
    require(
        chunk_size >= 1 and 1 <= max_concurrency <= 128 and max_requests >= 100,
        "first_health_plan_invalid",
    )
    identity_by_field = {
        "adapter_id": ADAPTER_ID,
        "coverage_mode": COVERAGE_MODE,
        "networks": list(resolved_slugs),
        "page_chunk_size": chunk_size,
        "off_plan_probes": [[probe.network_slug, probe.state_code, probe.zip_code] for probe in probes],
    }
    return SearchPlan(
        root=resolved_root,
        network_slugs=resolved_slugs,
        page_chunk_size=chunk_size,
        max_concurrency=max_concurrency,
        max_origin_requests=max_requests,
        off_plan_probes=probes,
        identity=canonical_json(identity_by_field),
    )


def load_search_plan():
    """Load the runtime First Health capture plan from the standard mount path if present."""
    return load_plan(_PLAN_PATH if _PLAN_PATH.is_file() else None)


async def _run_session_workers(work_units, transport, worker_count, handler):
    if not work_units:
        return
    queue: asyncio.Queue = asyncio.Queue()
    for work_unit in work_units:
        queue.put_nowait(work_unit)
    actual_workers = max(1, min(int(worker_count), len(work_units)))

    async def _worker(worker_index):
        worker_session = transport.make_worker_session(worker_id=f"fh-worker-{worker_index:03d}")
        try:
            while True:
                try:
                    work_unit = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    await handler(worker_session, work_unit, queue)
                finally:
                    queue.task_done()
        finally:
            await worker_session.close()

    tasks = [asyncio.create_task(_worker(idx)) for idx in range(actual_workers)]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def _ensure_states(capture, transport, cancel_check):
    existing_states = capture.get_meta("states")
    if existing_states is not None:
        return tuple(existing_states)
    await cancel_check()
    worker_session = transport.make_worker_session(worker_id="fh-worker-states")
    try:
        states, sha256_hex = await worker_session.fetch_states()
    finally:
        await worker_session.close()
    capture.set_meta("states", list(states))
    capture.set_meta("states_sha256", sha256_hex)
    return states


async def _discover_network_state_slices(capture, transport, plan, states, cancel_check, progress):
    """Probe page 0 of every (network, state) slice once and immediately stage page-0 cards."""
    pending_slices = []
    for network_slug in plan.network_slugs:
        for state_code in states:
            slice_key = make_slice_key(network_slug, state_code)
            if capture.get_slice(slice_key) is None:
                pending_slices.append(
                    FirstHealthSearchSlice(slice_key=slice_key, network_slug=network_slug, state_code=state_code)
                )

    probed_entries = []

    def _flush_discovery():
        if not probed_entries:
            return
        flush_entries = list(probed_entries)
        probed_entries.clear()
        page_entries = []
        for search_slice, page, sha256_hex in flush_entries:
            capture.record_slice(search_slice, page.total_records, page.page_count)
            if page.total_records > 0:
                page_entries.append((search_slice, 0, page, sha256_hex))
        capture.record_search_pages_batch(page_entries)

    async def _probe_slice(worker_session, search_slice, _queue):
        await cancel_check()
        page, sha256_hex = await worker_session.fetch_slice_page(search_slice, 0)
        require(page.current_page_index == 0, "first_health_page_index_mismatch")
        probed_entries.append((search_slice, page, sha256_hex))
        if len(probed_entries) >= _PAGE_BATCH_FLUSH_SIZE:
            _flush_discovery()

    if pending_slices:
        search_workers = min(plan.max_concurrency, SEARCH_PAGE_CONCURRENCY)
        transport.slots.set_phase_capacity(search_workers, initial_limit=search_workers)
        await _run_session_workers(pending_slices, transport, search_workers, _probe_slice)
        _flush_discovery()
        await progress({"first_health_slices_discovered": len(capture.list_slices()), **transport.transport_snapshot()})

    total_rows = sum(entry["total_records"] for entry in capture.list_slices())
    require(total_rows > 0, "first_health_empty_directory")


def _expected_slice_pages(capture, slice_entry):
    return capture.expected_slice_pages(
        slice_entry["slice"].slice_key,
        slice_entry["latest_records"],
        slice_entry["latest_pages"],
        slice_entry["drift_events"],
    )


class _SliceSweepState:
    """Shared per-slice pagination state reconciled across concurrent sweep workers."""

    def __init__(self, capture):
        entries = capture.list_slices()
        self.capture = capture
        self.latest_by_slice = {
            entry["slice"].slice_key: (entry["latest_records"], _expected_slice_pages(capture, entry))
            for entry in entries
        }
        self.max_pages_by_slice = {key: state[1] for key, state in self.latest_by_slice.items()}
        self.skipped_by_slice = {key: set() for key in self.latest_by_slice}
        self.buffered_page_keys = set()

    def record_skipped(self, slice_key, page_indices):
        """Remember tail indices skipped after a downward drift so regrowth can reschedule them."""
        self.skipped_by_slice[slice_key].update(page_indices)

    def reconcile(self, search_slice, page, queue):
        """Compare one response against shared slice state and reschedule newly required tail pages."""
        slice_key = search_slice.slice_key
        observed = (page.total_records, page.page_count)
        if observed == self.latest_by_slice[slice_key]:
            return
        self.capture.record_slice_drift(slice_key, page.total_records, page.page_count)
        self.latest_by_slice[slice_key] = observed
        prev_max = self.max_pages_by_slice.get(slice_key, page.page_count)
        reschedule_indices = set()
        if page.page_count > prev_max:
            reschedule_indices.update(range(prev_max, page.page_count))
            self.max_pages_by_slice[slice_key] = page.page_count
        skipped_set = self.skipped_by_slice[slice_key]
        reopened_indices = {idx for idx in skipped_set if idx < page.page_count}
        skipped_set.difference_update(reopened_indices)
        reschedule_indices.update(reopened_indices)
        if not reschedule_indices:
            return
        completed_set = self.capture.completed_page_indices(slice_key)
        pending_indices = sorted(
            idx
            for idx in reschedule_indices
            if idx not in completed_set and (slice_key, idx) not in self.buffered_page_keys
        )
        if pending_indices:
            queue.put_nowait((search_slice, page.total_records, page.page_count, pending_indices))


def _build_interleaved_page_chunks(capture, chunk_size):
    """Build contiguous page chunks interleaved round-robin across slices descending by size."""
    per_slice_queues = []
    for slice_entry in capture.list_slices():
        search_slice = slice_entry["slice"]
        total_records = slice_entry["latest_records"]
        total_pages = _expected_slice_pages(capture, slice_entry)
        if total_records <= 0 or total_pages <= 0:
            continue
        completed = capture.completed_page_indices(search_slice.slice_key)
        pending_indices = [idx for idx in range(total_pages) if idx not in completed]
        if not pending_indices:
            continue
        slice_chunks = [
            (search_slice, total_records, total_pages, pending_indices[start : start + chunk_size])
            for start in range(0, len(pending_indices), chunk_size)
        ]
        per_slice_queues.append(slice_chunks)
    interleaved_chunks = []
    round_index = 0
    while True:
        has_added_chunk = False
        for slice_chunks in per_slice_queues:
            if round_index < len(slice_chunks):
                interleaved_chunks.append(slice_chunks[round_index])
                has_added_chunk = True
        if not has_added_chunk:
            break
        round_index += 1
    return interleaved_chunks


def _verify_slice_completeness(capture):
    cross_page_tie_duplicates = 0
    for slice_entry in capture.list_slices():
        if slice_entry["latest_records"] <= 0:
            continue
        slice_key = slice_entry["slice"].slice_key
        counts_by_page = capture.slice_page_card_counts(slice_key)
        expected_pages = _expected_slice_pages(capture, slice_entry)
        latest_records = slice_entry["latest_records"]
        require(
            len(counts_by_page) >= expected_pages and all(idx in counts_by_page for idx in range(expected_pages)),
            "first_health_slice_pages_incomplete",
        )
        total_cards = sum(counts_by_page.values())
        if slice_entry["drift_events"] == 0:
            require(total_cards == latest_records, "first_health_slice_card_count_mismatch")
        distinct_keys = capture.slice_distinct_key_count(slice_key)
        cross_page_tie_duplicates += max(0, total_cards - distinct_keys)
        max_gap_bps = (
            MAX_CROSS_PAGE_TIE_BPS
            if slice_entry["drift_events"] == 0
            else MAX_CROSS_PAGE_TIE_BPS + MAX_SNAPSHOT_DRIFT_BPS
        )
        min_expected = latest_records * (10_000 - max_gap_bps)
        require(distinct_keys * 10_000 >= min_expected, "first_health_slice_rows_incomplete")
    return cross_page_tie_duplicates


async def _run_slice_page_sweep(capture, transport, plan, cancel_check, progress):
    chunks = _build_interleaved_page_chunks(capture, plan.page_chunk_size)
    pending_pages = []
    fetched_counts = [0]
    sweep_state = _SliceSweepState(capture)

    def _flush_pages(*, force_checkpoint=False):
        if pending_pages:
            flush_entries = list(pending_pages)
            pending_pages.clear()
            capture.record_search_pages_batch(flush_entries)
            sweep_state.buffered_page_keys.clear()
        if force_checkpoint:
            capture.checkpoint_wal()

    async def _fetch_chunk(worker_session, chunk_spec, queue):
        search_slice, _expected_records, _expected_pages, page_indices = chunk_spec
        slice_key = search_slice.slice_key
        for pos, page_index in enumerate(page_indices):
            await cancel_check()
            shared_records, shared_pages = sweep_state.latest_by_slice[slice_key]
            if page_index >= shared_pages:
                sweep_state.record_skipped(slice_key, page_indices[pos:])
                break
            page, sha256_hex = await worker_session.fetch_slice_page(
                search_slice,
                page_index,
                total_records=shared_records,
                page_count=shared_pages,
            )
            require(page.current_page_index == page_index, "first_health_page_index_mismatch")
            pending_pages.append((search_slice, page_index, page, sha256_hex))
            sweep_state.buffered_page_keys.add((slice_key, page_index))
            sweep_state.skipped_by_slice[slice_key].discard(page_index)
            sweep_state.reconcile(search_slice, page, queue)
            fetched_counts[0] += 1
            if len(pending_pages) >= _PAGE_BATCH_FLUSH_SIZE:
                _flush_pages(force_checkpoint=(fetched_counts[0] % _WAL_CHECKPOINT_EVERY_PAGES == 0))
            if fetched_counts[0] % _PROGRESS_EVERY_PAGES == 0:
                _flush_pages()
                await progress({**capture.progress(), **transport.transport_snapshot()})

    search_workers = min(plan.max_concurrency, SEARCH_PAGE_CONCURRENCY)
    transport.slots.set_phase_capacity(search_workers, initial_limit=search_workers)
    try:
        await _run_session_workers(chunks, transport, search_workers, _fetch_chunk)
    finally:
        _flush_pages(force_checkpoint=True)
    return _verify_slice_completeness(capture)


def _max_unavailable_details(total_providers):
    """Allow MAX_UNAVAILABLE_DETAIL_BPS (1.0%), with a 1-provider floor for small multi-provider captures (>= 2)."""
    if total_providers <= 1:
        return 0
    return max(1, (total_providers * MAX_UNAVAILABLE_DETAIL_BPS) // 10_000)


def _empty_unavailable_detail(provider_id):
    return CofinityProviderDetail(
        provider_id=provider_id,
        provider_type="",
        npi="",
        gender="",
        accepting_new_patients=None,
        medical_license="",
        practice_name="",
        ecp_flag="",
        specialties=(),
        board_certifications=(),
        hospital_affiliations=(),
        locations=(),
    )


async def _try_alternate_detail_keys(worker_session, capture, detail_spec, control_provider_fn, *, can_defer):
    provider_id, sample_composite_key, virtual_check = detail_spec
    last_sha256 = None
    for alt_key, alt_virtual_check in capture.alternate_detail_keys(provider_id, sample_composite_key, virtual_check):
        try:
            detail, sha256_hex = await worker_session.fetch_provider_detail(
                alt_key,
                provider_id,
                alt_virtual_check,
                control_provider_fn=control_provider_fn,
                can_defer_cold_start=can_defer,
            )
            return (alt_key, alt_virtual_check, detail, sha256_hex, True), last_sha256
        except FirstHealthDetailUnavailable as alt_error:
            last_sha256 = alt_error.response_sha256
        except FirstHealthDetailControlPending:
            last_sha256 = None
    return None, last_sha256


async def _fetch_detail_with_alternates(worker_session, capture, detail_spec, control_provider_fn, *, can_defer):
    provider_id, sample_composite_key, virtual_check = detail_spec
    try:
        detail, sha256_hex = await worker_session.fetch_provider_detail(
            sample_composite_key,
            provider_id,
            virtual_check,
            control_provider_fn=control_provider_fn,
            can_defer_cold_start=can_defer,
        )
        return sample_composite_key, virtual_check, detail, sha256_hex, True
    except FirstHealthDetailControlPending:
        alt_outcome, _alt_sha = await _try_alternate_detail_keys(
            worker_session, capture, detail_spec, control_provider_fn, can_defer=True
        )
        if alt_outcome is not None:
            return alt_outcome
        raise
    except FirstHealthDetailUnavailable as primary_error:
        alt_outcome, alt_sha = await _try_alternate_detail_keys(
            worker_session, capture, detail_spec, control_provider_fn, can_defer=False
        )
        if alt_outcome is not None:
            return alt_outcome
        sentinel_sha = f"{UNAVAILABLE_DETAIL_SHA256_PREFIX}{alt_sha or primary_error.response_sha256}"
        return sample_composite_key, virtual_check, _empty_unavailable_detail(provider_id), sentinel_sha, False


class _DetailBatchState:
    """Mutable progress, control-probe, and cold-start deferral state for detail enrichment."""

    def __init__(self, capture):
        self.capture = capture
        self.max_unavailable = _max_unavailable_details(capture.progress()["unique_providers"])
        self.unavailable_count = capture.unavailable_detail_count()
        self.healthy_control = capture.sample_healthy_detail_key()
        self.deferred_ids: set[str] = set()
        self.buffered_entries = []
        self.fetched_count = 0

    def flush(self, *, force_checkpoint=False):
        """Persist buffered provider details and optionally truncate the SQLite WAL."""
        if self.buffered_entries:
            entries = list(self.buffered_entries)
            self.buffered_entries.clear()
            self.capture.record_provider_details_batch(entries)
        if force_checkpoint:
            self.capture.checkpoint_wal()

    def can_defer(self, provider_id):
        """Return whether a cold-start detail error may be deferred once to seed a control record."""
        return (
            self.healthy_control is None
            and provider_id not in self.deferred_ids
            and len(self.deferred_ids) < _MAX_COLD_START_DEFERS
        )

    def record(self, provider_id, outcome):
        """Record one served or confirmed-unavailable detail outcome while enforcing the cap."""
        used_key, used_vc, detail, sha256_hex, is_served = outcome
        if is_served:
            self.healthy_control = (provider_id, used_key, used_vc)
        else:
            self.unavailable_count += 1
            require(
                self.unavailable_count <= self.max_unavailable,
                "first_health_provider_details_unavailable_limit_exceeded",
            )
        self.buffered_entries.append((used_key, detail, sha256_hex))
        self.fetched_count += 1


async def _run_detail_enrichment(capture, transport, plan, cancel_check, progress):
    """Fetch GetDetailedProviderInfo once per unique provider_id across all networks over 50 egress proxies."""
    pending_details = capture.pending_provider_details()
    batch_state = _DetailBatchState(capture)

    async def _fetch_detail(worker_session, detail_spec, queue):
        await cancel_check()
        provider_id = detail_spec[0]
        try:
            outcome = await _fetch_detail_with_alternates(
                worker_session,
                capture,
                detail_spec,
                lambda: batch_state.healthy_control,
                can_defer=batch_state.can_defer(provider_id),
            )
        except FirstHealthDetailControlPending:
            batch_state.deferred_ids.add(provider_id)
            queue.put_nowait(detail_spec)
            return
        batch_state.record(provider_id, outcome)
        if len(batch_state.buffered_entries) >= _DETAIL_BATCH_FLUSH_SIZE:
            batch_state.flush(force_checkpoint=(batch_state.fetched_count % _WAL_CHECKPOINT_EVERY_DETAILS == 0))
        if batch_state.fetched_count % _PROGRESS_EVERY_DETAILS == 0:
            batch_state.flush()
            await progress({**capture.progress(), **transport.transport_snapshot()})

    transport.slots.set_phase_capacity(
        plan.max_concurrency,
        initial_limit=min(plan.max_concurrency, INITIAL_PROXY_CONCURRENCY),
    )
    try:
        await _run_session_workers(pending_details, transport, plan.max_concurrency, _fetch_detail)
    finally:
        batch_state.flush(force_checkpoint=True)
    require(len(capture.pending_provider_details()) == 0, "first_health_provider_details_incomplete")
    require(
        capture.unavailable_detail_count() <= batch_state.max_unavailable,
        "first_health_provider_details_unavailable_limit_exceeded",
    )


def _off_plan_extra_page_indices(page_count):
    if page_count <= 1 or OFF_PLAN_MAX_PAGES_PER_ZIP <= 1:
        return ()
    if page_count <= OFF_PLAN_MAX_PAGES_PER_ZIP:
        return tuple(range(1, page_count))
    return tuple(dict.fromkeys((page_count // 2, page_count - 1)))


async def _run_off_plan_verification(capture, transport, plan, cancel_check):
    completed_keys = capture.completed_off_plan_keys()
    pending_probes = [
        probe for probe in plan.off_plan_probes if f"{probe.network_slug}|{probe.zip_code}" not in completed_keys
    ]
    if pending_probes:

        async def _probe_zip(worker_session, probe, _queue):
            await cancel_check()
            page_zero, _sha0 = await worker_session.fetch_zip_probe_page(
                probe.network_slug,
                probe.zip_code,
                0,
                expected_state=probe.state_code,
                radius_miles=OFF_PLAN_RADIUS_MILES,
            )
            require(page_zero.current_page_index == 0, "first_health_page_index_mismatch")
            total_returned = len(page_zero.cards)
            missing_keys = {
                card.composite_key
                for card in page_zero.cards
                if not capture.has_network_composite_key(probe.network_slug, card.composite_key)
            }
            for extra_index in _off_plan_extra_page_indices(page_zero.page_count):
                await cancel_check()
                extra_page, _sha = await worker_session.fetch_zip_probe_page(
                    probe.network_slug,
                    probe.zip_code,
                    extra_index,
                    expected_state=probe.state_code,
                    radius_miles=OFF_PLAN_RADIUS_MILES,
                    total_records=page_zero.total_records,
                    page_count=page_zero.page_count,
                )
                require(extra_page.current_page_index == extra_index, "first_health_page_index_mismatch")
                total_returned += len(extra_page.cards)
                missing_keys.update(
                    card.composite_key
                    for card in extra_page.cards
                    if not capture.has_network_composite_key(probe.network_slug, card.composite_key)
                )
            capture.record_off_plan_check(
                probe.network_slug, probe.zip_code, total_returned, page_zero.total_records, sorted(missing_keys)
            )

        await _run_session_workers(pending_probes, transport, min(8, plan.max_concurrency), _probe_zip)

    summary_by_field = capture.off_plan_summary()
    if plan.off_plan_probes:
        require(summary_by_field["checked_rows"] > 0, "first_health_off_plan_empty")
    max_missing = max(5, (summary_by_field["checked_rows"] * MAX_CROSS_PAGE_TIE_BPS + 9_999) // 10_000)
    require(summary_by_field["missing_row_count"] <= max_missing, "first_health_off_plan_missing_rows")
    return summary_by_field


async def prepare_capture(_directory, capture, proof_by_field, *, progress, cancel_check):
    """Project retained First Health multi-network rows and NPI details into compressed M5 blocks."""
    await cancel_check()
    if not capture.has_resource_blocks():
        telemetry_by_field = normalize_and_stage(capture)
        gc.collect()
    else:
        telemetry_by_field = capture.get_meta("normalization_telemetry") or {}
    summary_by_field = capture.summary(RESOURCE_TYPES)
    proof_by_field.update(telemetry_by_field)
    proof_by_field.update(summary_by_field)
    await progress({"first_health_resource_counts": summary_by_field["resource_counts"]})


async def _run_capture_phases(capture, plan, transport, cancel_check, progress):
    states = await _ensure_states(capture, transport, cancel_check)
    await _discover_network_state_slices(capture, transport, plan, states, cancel_check, progress)
    cross_page_tie_duplicates = await _run_slice_page_sweep(capture, transport, plan, cancel_check, progress)
    await _run_detail_enrichment(capture, transport, plan, cancel_check, progress)
    off_plan_proof = await _run_off_plan_verification(capture, transport, plan, cancel_check)
    slices_list = capture.list_slices()
    return {
        **capture.summary(RESOURCE_TYPES),
        "adapter_id": ADAPTER_ID,
        "coverage_mode": COVERAGE_MODE,
        "networks": list(plan.network_slugs),
        "states_discovered": len(states),
        "state_census_total": sum(int(entry["total_records"]) for entry in slices_list),
        "snapshot_drift_events": sum(int(entry["drift_events"]) for entry in slices_list),
        "cross_page_tie_duplicates": cross_page_tie_duplicates,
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
    """Acquire First Health networks inside the source lock with zero DB locks held during HTTP capture."""
    require(
        isinstance(root_run_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id) is not None,
        "first_health_acquisition_root_invalid",
    )
    if binding is None:
        raise SourceProxyError("first_health_directory_authenticated_proxy_required")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    if lock.try_acquire() is None:
        raise ValueError("first_health_directory_capture_active")
    try:
        db_path = plan.root / root_run_id / "capture.sqlite3"
        has_file = db_path.is_file()
        require(has_file or not require_retained, "first_health_directory_retained_capture_required")
        _directory(db_path.parent)
        mode = "rw" if has_file else "rwc"
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode={mode}", uri=True)) as connection:
            is_fresh = not has_file or not is_initialized_capture(connection)
            require(not (is_fresh and require_retained), "first_health_directory_retained_capture_required")
            capture = FirstHealthCapture(connection, plan.identity, plan.max_origin_requests, is_fresh=is_fresh)
            transport = FirstHealthHTTPTransport(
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
