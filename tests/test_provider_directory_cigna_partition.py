# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Cigna quantile _lastUpdated and bidirectional _sort=_id partitioning."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import datetime
import hashlib
import importlib
import urllib.parse

import pytest

from process import provider_directory_cigna as cigna

importer = importlib.import_module("process.provider_directory_fhir")

_RESOURCE_FIXTURE_EXTRAS_BY_TYPE = {
    "Location": lambda rid: {"name": f"Office {rid}", "address": {"state": "CA", "postalCode": "94105"}},
    "Organization": lambda rid: {"name": f"Org {rid}"},
    "Practitioner": lambda rid: {"name": [{"family": f"Doc{rid}"}]},
    "HealthcareService": lambda rid: {"name": f"Svc {rid}"},
    "PractitionerRole": lambda _rid: {"active": True},
}


def _utc(year, month, day, hour=0, minute=0, second=0, microsecond=0):
    return datetime.datetime(year, month, day, hour, minute, second, microsecond, tzinfo=datetime.UTC)


def _cigna_source_by_field():
    return {
        "source_id": "synthetic-cigna",
        "api_base": cigna.API_BASE,
        "canonical_api_base": cigna.API_BASE,
    }


def _checkpoint_context(owner_run_id="run_cigna_1", retry_of_run_id=None):
    return importer.PaginationCheckpointContext(
        canonical_api_base=cigna.API_BASE,
        source_scope_hash="cigna-scope-hash",
        source_ids=("synthetic-cigna",),
        owner_run_id=owner_run_id,
        retry_of_run_id=retry_of_run_id,
        acquisition_root_run_id=retry_of_run_id or owner_run_id,
        dataset_id="pdds_cigna_test",
        lineage_verified=retry_of_run_id is not None,
    )


def _fake_cigna_resource(resource_type: str, rid: str, last_updated: str) -> dict:
    """Build one minimal synthetic FHIR resource matching `resource_type`."""
    extra_builder = _RESOURCE_FIXTURE_EXTRAS_BY_TYPE.get(resource_type)
    extra_by_field = extra_builder(rid) if extra_builder is not None else {}
    return {
        "resourceType": resource_type,
        "id": rid,
        "meta": {"lastUpdated": last_updated},
        **extra_by_field,
    }


def _crd16_005_bundle() -> dict:
    return {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [
            {
                "resource": {
                    "resourceType": "OperationOutcome",
                    "issue": [{"severity": "fatal", "code": "processing", "diagnostics": "CRD16-005"}],
                }
            }
        ],
    }


class _InMemoryCignaServer:
    """Simulated Cigna FHIR server supporting `_lastUpdated=ge/lt`, `_sort=_id/-_id`, `_count`, `_getpages`."""

    def __init__(self, resource_type: str, fixture_resources: list[dict]):
        self.resource_type = resource_type
        self.fixture_resources = list(fixture_resources)
        self.cursors_by_token: dict[str, tuple[list[dict], int, int]] = {}
        self.cursor_seq = 0
        self.requested_urls: list[str] = []
        self.cursor_keys_seen: list[str | None] = []
        self.should_fail_count_100 = False
        self.corrupt_order_slice_ids: set[str] = set()

    def _filter_records(self, query_items: list[tuple[str, str]]) -> list[dict]:
        """Filter and sort fixture resources using Cigna `_lastUpdated` and `_sort` semantics."""
        lo_bound: datetime.datetime | None = None
        hi_bound: datetime.datetime | None = None
        sort_value = "_id"
        for key, param_value in query_items:
            if key == "_lastUpdated" and param_value.startswith("ge"):
                lo_bound = cigna.parse_utc_instant(param_value[2:])
            elif key == "_lastUpdated" and param_value.startswith("lt"):
                hi_bound = cigna.parse_utc_instant(param_value[2:])
            elif key == "_sort":
                sort_value = param_value
        matched_resources = [
            resource_doc
            for resource_doc in self.fixture_resources
            if (lo_bound is None or cigna.parse_utc_instant(resource_doc["meta"]["lastUpdated"]) >= lo_bound)
            and (hi_bound is None or cigna.parse_utc_instant(resource_doc["meta"]["lastUpdated"]) < hi_bound)
        ]
        is_descending = sort_value == "-_id"
        matched_resources.sort(key=lambda resource_doc: resource_doc["id"], reverse=is_descending)
        return matched_resources

    def _resolve_cursor_slice(self, query_items: list[tuple[str, str]], query_by_name: dict[str, str]):
        token = query_by_name.get("_getpages")
        if token is not None:
            return self.cursors_by_token.get(token)
        page_count = int(query_by_name.get("_count", "75"))
        filtered_resources = self._filter_records(query_items)
        self.cursor_seq += 1
        self.cursors_by_token[f"tok-{self.cursor_seq}"] = (filtered_resources, 0, page_count)
        return filtered_resources, 0, page_count

    def _build_page_bundle(self, filtered_resources: list[dict], offset: int, page_count: int) -> dict:
        page_resources = filtered_resources[offset : offset + page_count]
        cursor_key = importer.source_proxy.PARTITION_CURSOR_KEY.get() or ""
        if any(slice_id in cursor_key for slice_id in self.corrupt_order_slice_ids) and len(page_resources) >= 2:
            page_resources = list(reversed(page_resources))
        next_offset = offset + len(page_resources)
        bundle_by_field: dict = {
            "resourceType": "Bundle",
            "type": "searchset",
            "entry": [{"resource": resource_doc} for resource_doc in page_resources],
        }
        if next_offset < len(filtered_resources):
            self.cursor_seq += 1
            next_token = f"tok-{self.cursor_seq}"
            self.cursors_by_token[next_token] = (filtered_resources, next_offset, page_count)
            next_url = f"{cigna.API_BASE}/{self.resource_type}?_count={page_count}&_getpages={next_token}"
            bundle_by_field["link"] = [{"relation": "next", "url": next_url}]
        return bundle_by_field

    async def fetch_page(self, _source, url: str, *, timeout: int):
        """Serve one simulated Cigna FHIR search page."""
        self.requested_urls.append(url)
        self.cursor_keys_seen.append(importer.source_proxy.PARTITION_CURSOR_KEY.get())
        await asyncio.sleep(0)
        query_items = urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query, keep_blank_values=True)
        query_by_name = dict(query_items)
        page_count = int(query_by_name.get("_count", "75"))
        if self.should_fail_count_100 and page_count > 75:
            return 200, _crd16_005_bundle(), None, 12
        cursor_entry = self._resolve_cursor_slice(query_items, query_by_name)
        if cursor_entry is None:
            return 410, None, None, 10
        filtered_resources, offset, stored_count = cursor_entry
        return 200, self._build_page_bundle(filtered_resources, offset, stored_count), None, 10


def _install_checkpoint_mocks(monkeypatch, *, resume_state=None):
    saved_checkpoints: list[dict] = []

    @contextlib.asynccontextmanager
    async def fake_tx(_db, **_kwargs):
        yield

    async def fake_load(_ctx, _resource_type, start_url):
        return resume_state if resume_state is not None else importer.PaginationResumeState(start_url, 0, 0, ())

    async def fake_save(_ctx, _resource_type, **checkpoint):
        saved_checkpoints.append(copy.deepcopy(checkpoint))

    monkeypatch.setattr(importer, "source_checkpoint_transaction", fake_tx)
    monkeypatch.setattr(importer, "_load_or_initialize_pagination_checkpoint", fake_load)
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", fake_save)
    return saved_checkpoints


def _build_skewed_location_fixtures(count: int = 80) -> list[dict]:
    fixture_resources = []
    for index in range(count):
        rid = f"d16-{index:08x}"
        if index % 4 == 0:
            instant = _utc(2025, 3 + (index // 4) % 9, 10, 12, 0, index % 60)
        else:
            instant = _utc(2026, 11, 28, 16, 7, index % 60, (index * 1000) % 1_000_000)
        fixture_resources.append(_fake_cigna_resource("Location", rid, cigna.format_utc_instant(instant)))
    return fixture_resources


def _build_resumed_plan_by_field(cutpoint: str) -> dict:
    """Construct a persisted two-slice plan with one completed slice and one expired arm cursor."""
    completed_slice_by_field = {
        "id": "s00",
        "lo": None,
        "hi": cutpoint,
        "s": "c",
        "pc": 5,
        "mono": True,
        "asc": {"s": "c", "p": 2, "r": 10, "l": "d16-00000009", "u": None, "x": 0},
        "desc": {"s": "c", "p": 0, "r": 0, "l": None, "u": None, "x": 0},
    }
    expired_url = f"{cigna.API_BASE}/Location?_count=5&_getpages=expired-tok"
    active_slice_by_field = {
        "id": "s01",
        "lo": cutpoint,
        "hi": None,
        "s": "a",
        "pc": 5,
        "mono": True,
        "asc": {"s": "a", "p": 1, "r": 5, "l": "d16-0000000e", "u": expired_url, "x": 0},
        "desc": {"s": "a", "p": 0, "r": 0, "l": None, "u": None, "x": 0},
    }
    tail_by_field = {
        "since": cigna.format_utc_instant(_utc(2026, 12, 1)),
        "s": "a",
        "p": 0,
        "r": 0,
        "l": None,
        "u": None,
        "x": 0,
    }
    return {
        "version": 1,
        "resource": "Location",
        "mode": "quantile_bidirectional",
        "page_count": 5,
        "slices": [completed_slice_by_field, active_slice_by_field],
        "tail": tail_by_field,
    }


async def _run_cigna_test_scan(
    monkeypatch,
    resource_type: str,
    fetch_fn,
    *,
    page_count: int,
    run_id: str,
    retry_of_run_id: str | None = None,
    resume_state=None,
):
    saved_checkpoints = _install_checkpoint_mocks(monkeypatch, resume_state=resume_state)
    written_ids: set[str] = set()

    async def write_batch(_model, rows):
        written_ids.update(row["resource_id"] for row in rows)
        return len(rows)

    monkeypatch.setattr(importer, "_fetch_source_json", fetch_fn)
    scan_outcome = await importer._fetch_resource_rows(
        _cigna_source_by_field(),
        resource_type,
        per_resource_limit=0,
        page_limit=0,
        page_count=page_count,
        timeout=5,
        run_id=run_id,
        row_batch_handler=write_batch,
        row_batch_size=500,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context(run_id, retry_of_run_id),
    )
    return scan_outcome, written_ids, saved_checkpoints


def test_quantile_cutpoints_handle_burst_skew_and_identical_timestamps():
    """Verify skewed timestamp quantiles stay contiguous and identical stamps degrade safely."""
    stamps = [_utc(2025, 3 + offset, 10, 12, 0, 0) for offset in range(6)] + [
        _utc(2026, 11, 28, 16, 7, offset // 2, (offset % 2) * 500_000) for offset in range(14)
    ]
    cutpoints = cigna.compute_quantile_cutpoints(stamps, target_slices=5)
    assert len(cutpoints) == 4 and cutpoints == sorted(set(cutpoints))
    slices = cigna.build_slice_definitions(cutpoints)
    assert len(slices) == 5 and slices[0]["lo"] is None and slices[-1]["hi"] is None
    for index in range(len(slices) - 1):
        assert slices[index]["hi"] == slices[index + 1]["lo"]
    identical = [_utc(2026, 11, 28, 16, 7, 0)] * 20
    assert cigna.compute_quantile_cutpoints(identical, target_slices=8) == []
    assert cigna.build_slice_definitions([]) == [{"id": "s00", "lo": None, "hi": None}]


def test_cigna_page_count_caps_and_request_concurrency():
    """Verify per-resource Cigna page caps and connector concurrency reservation."""
    assert cigna.PAGE_COUNT_CAPS["Location"] == 100
    assert cigna.PAGE_COUNT_CAPS["HealthcareService"] == 100
    assert cigna.PAGE_COUNT_CAPS["PractitionerRole"] == 100
    assert cigna.PAGE_COUNT_CAPS["Practitioner"] == 100
    assert cigna.PAGE_COUNT_CAPS["Organization"] == 75
    assert cigna.request_concurrency(importer, [_cigna_source_by_field()]) == cigna.DEFAULT_PARTITION_CONCURRENCY + 8
    assert cigna.request_concurrency(importer, [{"api_base": "https://other.example/fhir"}]) == 1


@pytest.mark.asyncio
async def test_quantile_bidirectional_scan_captures_every_row_with_prefetch_and_tail_sweep(monkeypatch):
    """Verify quantile bidirectional scan captures all rows, prefetches pages, and sweeps live updates."""
    monkeypatch.setattr(cigna, "PARTITION_ENABLED_OVERRIDE", True)
    monkeypatch.setattr(cigna, "DEFAULT_PARTITION_SLICES", 4)
    monkeypatch.setattr(cigna, "DEFAULT_PARTITION_CONCURRENCY", 8)
    monkeypatch.setattr(cigna, "DEFAULT_PREFETCH_ENABLED", True)
    monkeypatch.setattr(cigna, "SAMPLE_PAGES_PER_DIRECTION", 2)

    mock_server = _InMemoryCignaServer("Location", _build_skewed_location_fixtures(80))
    tail_state_by_key = {"is_injected": False}

    async def fetch_with_midscan_update(source, url, *, timeout):
        if not tail_state_by_key["is_injected"] and "_lastUpdated=ge" in url and "_sort=" not in url:
            tail_state_by_key["is_injected"] = True
            future_ts = cigna.format_utc_instant(datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=5))
            mock_server.fixture_resources.append(_fake_cigna_resource("Location", "d16-ffffffff", future_ts))
        return await mock_server.fetch_page(source, url, timeout=timeout)

    scan_outcome, written_ids, saved_checkpoints = await _run_cigna_test_scan(
        monkeypatch, "Location", fetch_with_midscan_update, page_count=5, run_id="run_cigna_1"
    )

    assert scan_outcome.complete is True and scan_outcome.error is None
    assert scan_outcome.fetch_mode == "cigna_partitioned_bidirectional"
    assert written_ids == {resource_doc["id"] for resource_doc in mock_server.fixture_resources}
    assert "d16-ffffffff" in written_ids
    assert scan_outcome.page_prefetch_started > 0 and scan_outcome.page_prefetch_consumed > 0
    assert saved_checkpoints[-1]["next_url"] is None
    plan_by_field = saved_checkpoints[-1]["completeness"][cigna.PARTITION_PLAN_KEY]
    assert plan_by_field["mode"] == "quantile_bidirectional" and plan_by_field["tail"]["s"] == "c"
    assert plan_by_field["tail"]["r"] >= 1
    assert all(slice_entry["s"] == "c" for slice_entry in plan_by_field["slices"])
    arm_cursor_keys = {
        cursor_key for cursor_key in mock_server.cursor_keys_seen if cursor_key and ":cigna:s" in cursor_key
    }
    assert len(arm_cursor_keys) >= 4
    assert not any(task.get_name().startswith("cigna-prefetch-") and not task.done() for task in asyncio.all_tasks())


@pytest.mark.asyncio
async def test_bidirectional_only_resource_organization_meets_in_middle(monkeypatch):
    """Verify Organization scans bidirectionally without `_lastUpdated` quantile sampling."""
    monkeypatch.setattr(cigna, "PARTITION_ENABLED_OVERRIDE", True)
    fixture_resources = [
        _fake_cigna_resource(
            "Organization", f"d16-{index:08x}", cigna.format_utc_instant(_utc(2026, 11, 28, 12, 0, index % 60))
        )
        for index in range(30)
    ]
    mock_server = _InMemoryCignaServer("Organization", fixture_resources)
    saved_checkpoints = _install_checkpoint_mocks(monkeypatch)
    written_ids: set[str] = set()

    async def write_batch(_model, rows):
        written_ids.update(row["resource_id"] for row in rows)
        return len(rows)

    monkeypatch.setattr(importer, "_fetch_source_json", mock_server.fetch_page)
    scan_outcome = await importer._fetch_resource_rows(
        _cigna_source_by_field(),
        "Organization",
        per_resource_limit=0,
        page_limit=0,
        page_count=4,
        timeout=5,
        run_id="run_cigna_org",
        row_batch_handler=write_batch,
        row_batch_size=100,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context("run_cigna_org"),
    )

    assert scan_outcome.complete is True
    assert written_ids == {resource_doc["id"] for resource_doc in fixture_resources}
    plan_by_field = saved_checkpoints[-1]["completeness"][cigna.PARTITION_PLAN_KEY]
    assert (
        plan_by_field["mode"] == "bidirectional" and len(plan_by_field["slices"]) == 1 and plan_by_field["tail"] is None
    )


@pytest.mark.asyncio
async def test_count_100_crd16_005_downgrades_slice_to_75_and_completes(monkeypatch):
    """Verify `_count=100` OperationOutcome responses downgrade cleanly to `_count=75`."""
    monkeypatch.setattr(cigna, "PARTITION_ENABLED_OVERRIDE", True)
    monkeypatch.setattr(cigna, "DEFAULT_PARTITION_SLICES", 2)
    monkeypatch.setattr(cigna, "SAMPLE_PAGES_PER_DIRECTION", 1)

    fixture_resources = [
        _fake_cigna_resource(
            "Location", f"d16-{index:08x}", cigna.format_utc_instant(_utc(2026, 1 + (index % 10), 1, 0, 0, index % 60))
        )
        for index in range(180)
    ]
    mock_server = _InMemoryCignaServer("Location", fixture_resources)
    mock_server.should_fail_count_100 = True
    saved_checkpoints = _install_checkpoint_mocks(monkeypatch)
    written_ids: set[str] = set()

    async def write_batch(_model, rows):
        written_ids.update(row["resource_id"] for row in rows)
        return len(rows)

    monkeypatch.setattr(importer, "_fetch_source_json", mock_server.fetch_page)
    scan_outcome = await importer._fetch_resource_rows(
        _cigna_source_by_field(),
        "Location",
        per_resource_limit=0,
        page_limit=0,
        page_count=100,
        timeout=5,
        run_id="run_cigna_downgrade",
        row_batch_handler=write_batch,
        row_batch_size=500,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context("run_cigna_downgrade"),
    )

    assert scan_outcome.complete is True
    assert written_ids == {resource_doc["id"] for resource_doc in fixture_resources}
    assert saved_checkpoints[-1]["completeness"][cigna.PARTITION_PLAN_KEY]["page_count"] == 75


@pytest.mark.asyncio
async def test_resume_heals_expired_slice_cursor_and_skips_completed_slices(monkeypatch):
    """Verify resumed runs skip completed slices and self-heal an expired 410 arm cursor."""
    monkeypatch.setattr(cigna, "PARTITION_ENABLED_OVERRIDE", True)
    fixture_resources = [
        _fake_cigna_resource("Location", f"d16-{index:08x}", cigna.format_utc_instant(_utc(2026, 1 + (index // 10), 1)))
        for index in range(20)
    ]
    prior_plan_by_field = _build_resumed_plan_by_field(cigna.format_utc_instant(_utc(2026, 2, 1)))
    resume_state = importer.PaginationResumeState(
        next_url=f"{cigna.API_BASE}/Location?_count=5",
        pages_processed=3,
        rows_processed=15,
        recent_url_hashes=(),
        resumed=True,
        completeness={cigna.PARTITION_PLAN_KEY: prior_plan_by_field},
    )
    mock_server = _InMemoryCignaServer("Location", fixture_resources)
    saved_checkpoints = _install_checkpoint_mocks(monkeypatch, resume_state=resume_state)
    written_ids: set[str] = set()

    async def write_batch(_model, rows):
        written_ids.update(row["resource_id"] for row in rows)
        return len(rows)

    monkeypatch.setattr(importer, "_fetch_source_json", mock_server.fetch_page)
    scan_outcome = await importer._fetch_resource_rows(
        _cigna_source_by_field(),
        "Location",
        per_resource_limit=0,
        page_limit=0,
        page_count=5,
        timeout=5,
        run_id="run_cigna_retry",
        row_batch_handler=write_batch,
        row_batch_size=100,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context("run_cigna_retry", "run_cigna_1"),
    )

    assert scan_outcome.complete is True
    assert written_ids == {resource_doc["id"] for resource_doc in fixture_resources[10:]}
    assert saved_checkpoints[-1]["completeness"][cigna.PARTITION_PLAN_KEY]["slices"][1]["asc"]["x"] == 1


@pytest.mark.asyncio
async def test_non_monotonic_page_falls_back_to_exhaustive_asc_drain(monkeypatch):
    """Verify non-monotonic `_id` order disables descending arm and drains ascending exhaustively."""
    monkeypatch.setattr(cigna, "PARTITION_ENABLED_OVERRIDE", True)
    fixture_resources = [
        _fake_cigna_resource(
            "Organization", f"d16-{index:08x}", cigna.format_utc_instant(_utc(2026, 11, 28, 12, 0, index % 60))
        )
        for index in range(12)
    ]
    mock_server = _InMemoryCignaServer("Organization", fixture_resources)
    mock_server.corrupt_order_slice_ids.add("s00")
    saved_checkpoints = _install_checkpoint_mocks(monkeypatch)
    written_ids: set[str] = set()

    async def write_batch(_model, rows):
        written_ids.update(row["resource_id"] for row in rows)
        return len(rows)

    monkeypatch.setattr(importer, "_fetch_source_json", mock_server.fetch_page)
    scan_outcome = await importer._fetch_resource_rows(
        _cigna_source_by_field(),
        "Organization",
        per_resource_limit=0,
        page_limit=0,
        page_count=4,
        timeout=5,
        run_id="run_cigna_mono",
        row_batch_handler=write_batch,
        row_batch_size=100,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context("run_cigna_mono"),
    )

    assert scan_outcome.complete is True
    assert written_ids == {resource_doc["id"] for resource_doc in fixture_resources}
    assert saved_checkpoints[-1]["completeness"][cigna.PARTITION_PLAN_KEY]["slices"][0]["mono"] is False


def test_legacy_single_stream_resume_is_preserved_even_when_partition_enabled(monkeypatch):
    """Ensure retained single-stream checkpoints are not overwritten by partition scanning."""
    monkeypatch.setattr(cigna, "PARTITION_ENABLED_OVERRIDE", True)
    legacy_resume = importer.PaginationResumeState(
        next_url=f"{cigna.API_BASE}/Location?_getpages=legacy&_count=75",
        pages_processed=20,
        rows_processed=1500,
        recent_url_hashes=(),
        resumed=True,
        completeness={},
    )
    assert cigna.should_use_partition_scan(importer, _cigna_source_by_field(), "Location", legacy_resume) is False
    fresh_resume = importer.PaginationResumeState(
        next_url=f"{cigna.API_BASE}/Location?_count=100",
        pages_processed=0,
        rows_processed=0,
        recent_url_hashes=(),
        resumed=False,
        completeness={},
    )
    assert cigna.should_use_partition_scan(importer, _cigna_source_by_field(), "Location", fresh_resume) is True


def _build_tail_resume_plan_by_field(tail_since: str, *, reset_count: int = 0) -> dict:
    """Build a persisted plan with completed slices and an expired tail continuation cursor."""
    completed_slice_by_field = {
        "id": "s00",
        "lo": None,
        "hi": None,
        "s": "c",
        "pc": 5,
        "mono": True,
        "asc": {"s": "c", "p": 2, "r": 10, "l": "d16-00000009", "u": None, "x": 0},
        "desc": {"s": "c", "p": 0, "r": 0, "l": None, "u": None, "x": 0},
    }
    expired_tail_url = f"{cigna.API_BASE}/Location?_count=5&_getpages=expired-tail-tok"
    tail_by_field = {
        "since": tail_since,
        "s": "a",
        "p": 1,
        "r": 5,
        "l": None,
        "u": expired_tail_url,
        "x": reset_count,
    }
    return {
        "version": 1,
        "resource": "Location",
        "mode": "quantile_bidirectional",
        "page_count": 5,
        "slices": [completed_slice_by_field],
        "tail": tail_by_field,
    }


def _build_tail_fixture_resources() -> list[dict]:
    """Return pre-scan and post-scan Location fixtures for tail-sweep tests."""
    return [
        _fake_cigna_resource(
            "Location", f"d16-old-{index:04d}", cigna.format_utc_instant(_utc(2026, 11, 1, 0, 0, index))
        )
        for index in range(3)
    ] + [
        _fake_cigna_resource(
            "Location", f"d16-new-{index:04d}", cigna.format_utc_instant(_utc(2026, 12, 2, 0, 0, index))
        )
        for index in range(4)
    ]


@pytest.mark.asyncio
async def test_tail_sweep_expired_cursor_resets_to_tail_start_and_completes(monkeypatch):
    """Verify an expired tail continuation cursor resets to `tail.since` and completes."""
    monkeypatch.setattr(cigna, "PARTITION_ENABLED_OVERRIDE", True)
    tail_since = cigna.format_utc_instant(_utc(2026, 12, 1, 0, 0, 0))
    resume_state = importer.PaginationResumeState(
        next_url=f"{cigna.API_BASE}/Location?_count=5",
        pages_processed=3,
        rows_processed=15,
        recent_url_hashes=(),
        resumed=True,
        completeness={cigna.PARTITION_PLAN_KEY: _build_tail_resume_plan_by_field(tail_since, reset_count=0)},
    )
    mock_server = _InMemoryCignaServer("Location", _build_tail_fixture_resources())
    saved_checkpoints = _install_checkpoint_mocks(monkeypatch, resume_state=resume_state)
    written_ids: set[str] = set()

    async def write_batch(_model, rows):
        written_ids.update(row["resource_id"] for row in rows)
        return len(rows)

    monkeypatch.setattr(importer, "_fetch_source_json", mock_server.fetch_page)
    scan_outcome = await importer._fetch_resource_rows(
        _cigna_source_by_field(),
        "Location",
        per_resource_limit=0,
        page_limit=0,
        page_count=5,
        timeout=5,
        run_id="run_cigna_tail_retry",
        row_batch_handler=write_batch,
        row_batch_size=100,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context("run_cigna_tail_retry", "run_cigna_1"),
    )
    assert scan_outcome.complete is True
    assert written_ids == {f"d16-new-{index:04d}" for index in range(4)}
    final_tail_by_field = saved_checkpoints[-1]["completeness"][cigna.PARTITION_PLAN_KEY]["tail"]
    assert final_tail_by_field["s"] == "c"
    assert final_tail_by_field["x"] == 1
    assert final_tail_by_field["u"] is None


@pytest.mark.asyncio
async def test_tail_sweep_expired_cursor_stops_when_reset_budget_exhausted(monkeypatch):
    """Verify tail-sweep cursor reset stops cleanly once the bounded reset limit is reached."""
    monkeypatch.setattr(cigna, "PARTITION_ENABLED_OVERRIDE", True)
    tail_since = cigna.format_utc_instant(_utc(2026, 12, 1, 0, 0, 0))
    exhausted_resume = importer.PaginationResumeState(
        next_url=f"{cigna.API_BASE}/Location?_count=5",
        pages_processed=3,
        rows_processed=15,
        recent_url_hashes=(),
        resumed=True,
        completeness={cigna.PARTITION_PLAN_KEY: _build_tail_resume_plan_by_field(tail_since, reset_count=2)},
    )
    mock_server = _InMemoryCignaServer("Location", _build_tail_fixture_resources())
    _install_checkpoint_mocks(monkeypatch, resume_state=exhausted_resume)

    async def write_batch(_model, rows):
        return len(rows)

    monkeypatch.setattr(importer, "_fetch_source_json", mock_server.fetch_page)
    exhausted_outcome = await importer._fetch_resource_rows(
        _cigna_source_by_field(),
        "Location",
        per_resource_limit=0,
        page_limit=0,
        page_count=5,
        timeout=5,
        run_id="run_cigna_tail_exhausted",
        row_batch_handler=write_batch,
        row_batch_size=100,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context("run_cigna_tail_exhausted", "run_cigna_1"),
    )
    assert exhausted_outcome.complete is False


def test_provider_directory_override_checks_exact_host_not_substring():
    """Verify Cigna seed override matches exact hosts and ignores URL substring spoofs."""
    spoofed_seed_by_field = {
        "org_name": "Cigna Spoof Test",
        "api_base": "https://evil.example/https://fhir.cigna.com/ProviderDirectory/v1",
        "portal_url": "https://evil.example/?next=https://fhir.cigna.com",
        "source_url": "https://fhir.cigna.com.evil.example/ProviderDirectory/v1",
    }
    assert cigna.provider_directory_override(importer, spoofed_seed_by_field) is None

    portal_seed_by_field = {
        "org_name": "Cigna Healthcare",
        "api_base": "https://example.org/onboarding",
        "portal_url": "https://fhir.cigna.com/developer",
    }
    matched_by_field = cigna.provider_directory_override(importer, portal_seed_by_field)
    assert matched_by_field is not None
    assert matched_by_field["api_base"] == cigna.API_BASE

    availity_seed_by_field = {
        "org_name": "Unknown",
        "api_base": "https://apps.availity.com/availity/public-fhir/fhir/v1/cigna/r4/metadata",
    }
    availity_matched_by_field = cigna.provider_directory_override(importer, availity_seed_by_field)
    assert availity_matched_by_field is not None
    assert availity_matched_by_field["api_base"] == cigna.API_BASE


def test_cigna_rejects_overflow_timestamps_and_unbounded_interior_slices():
    """Verify overflow UTC offsets return None and interior unbounded slices fail validation."""
    assert cigna.parse_utc_instant("0001-01-01T00:00:00+00:01") is None
    unbounded_slice_by_field = {
        "id": "s00",
        "lo": None,
        "hi": None,
        "s": "a",
        "pc": 100,
        "mono": True,
        "asc": {"s": "a", "p": 0, "r": 0, "l": None, "u": None, "x": 0},
        "desc": {"s": "a", "p": 0, "r": 0, "l": None, "u": None, "x": 0},
    }
    bad_plan_by_field = {
        "version": 1,
        "resource": "Location",
        "mode": "quantile_bidirectional",
        "page_count": 100,
        "slices": [unbounded_slice_by_field, {**unbounded_slice_by_field, "id": "s01"}],
        "tail": None,
    }
    with pytest.raises(ValueError, match="cigna_partition_interior_slice_hi_required"):
        cigna.validate_plan(bad_plan_by_field, "Location", 100)
    with pytest.raises(ValueError, match="cigna_next_link_blank"):
        cigna.next_link(
            {"link": [{"relation": "next", "url": "   "}]}, f"{cigna.API_BASE}/Location?_count=100", "Location"
        )
    with pytest.raises(ValueError, match="cigna_next_link_out_of_scope"):
        cigna.next_link(
            {"link": [{"relation": "next", "url": f"{cigna.API_BASE}/Organization?_getpages=tok"}]},
            f"{cigna.API_BASE}/Location?_count=100",
            "Location",
        )
    assert (
        cigna.next_link(
            {"link": [{"relation": "next", "url": f"{cigna.API_BASE}?_getpages=tok"}]},
            f"{cigna.API_BASE}/Location?_count=100",
            "Location",
        )
        == f"{cigna.API_BASE}?_getpages=tok"
    )
    with pytest.raises(ValueError, match="cigna_partition_completed_slice_arms_incomplete"):
        cigna.validate_plan({**bad_plan_by_field, "slices": [{**unbounded_slice_by_field, "s": "c"}]}, "Location", 100)
    with pytest.raises(ValueError, match="cigna_partition_plan_mode_invalid"):
        cigna.validate_plan({**bad_plan_by_field, "mode": []}, "Location", 100)


def test_cigna_filtered_retry_fallback_and_legacy_checkpoint_hash():
    """Verify filtered tail queries skip empty retries, 100->75 fallback works, and legacy hash matches."""
    source_by_field = _cigna_source_by_field()
    assert cigna.empty_collection_retry_delays(importer, source_by_field, f"{cigna.API_BASE}/Location?_count=100")
    tail_url = f"{cigna.API_BASE}/Location?_lastUpdated=ge2026-12-01T00:00:00.000000Z&_count=100"
    assert cigna.empty_collection_retry_delays(importer, source_by_field, tail_url) == ()
    assert (
        cigna.is_oversized_page_outcome(
            importer,
            source_by_field,
            f"{cigna.API_BASE}/Location?_count=100",
            (200, {"resourceType": "OperationOutcome"}, importer.RESOURCE_SEARCH_OPERATION_OUTCOME_ERROR, 10),
        )
        is True
    )
    assert f"{cigna.API_BASE}/Location?_count=75" in importer._source_fetch_candidate_urls(
        f"{cigna.API_BASE}/Location?_count=100"
    )
    legacy_hash = hashlib.sha256(f"{cigna.API_BASE}/Practitioner?_count=75".encode()).hexdigest()
    active_checkpoint_by_field = {
        "start_url_hash": legacy_hash,
        "state": "active",
        "rows_processed": 150,
        "next_url": f"{cigna.API_BASE}/Practitioner?_count=75&_getpages=tok",
    }
    assert (
        cigna.checkpoint_start_hash(
            "Practitioner", f"{cigna.API_BASE}/Practitioner?_count=100", active_checkpoint_by_field
        )
        == legacy_hash
    )


@pytest.mark.asyncio
async def test_partition_scan_checks_resource_cancellation_contract(monkeypatch):
    """Verify partition scanning awaits `_raise_if_resource_import_cancelled` when cancel_ctx is set."""
    monkeypatch.setattr(cigna, "PARTITION_ENABLED_OVERRIDE", True)
    observed_calls: list[tuple[object, object]] = []

    async def fake_raise_cancelled(ctx, task):
        observed_calls.append((ctx, task))
        raise asyncio.CancelledError("cancelled")

    monkeypatch.setattr(importer, "_raise_if_resource_import_cancelled", fake_raise_cancelled)
    _install_checkpoint_mocks(monkeypatch)
    with pytest.raises(asyncio.CancelledError):
        await importer._fetch_resource_rows(
            _cigna_source_by_field(),
            "Organization",
            per_resource_limit=0,
            page_limit=0,
            page_count=5,
            timeout=5,
            run_id="run_cigna_cancel",
            retain_rows=False,
            cancel_ctx="ctx-token",
            cancel_task="task-token",
            pagination_checkpoint=_checkpoint_context("run_cigna_cancel"),
        )
    assert observed_calls == [("ctx-token", "task-token")]
