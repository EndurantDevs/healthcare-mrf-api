# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synthetic unit tests for VBA Vision capture, shrinking, liveness probes, off-plan verification, and resume."""

import asyncio
import sqlite3
import ssl
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlparse

import pytest

from process import vba_vision_directory_capture as capture_mod
from process.superior_vision_directory_npi_resolution import empty_reference_index
from process.vba_vision_directory_contract import (
    LIVENESS_RADIUS,
    SERVER_MAX_ROWS,
    VbaDirectoryEntry,
    VbaVisionDirectoryError,
)
from process.vba_vision_directory_planner import ZipPoint
from process.vba_vision_directory_store import VbaVisionCapture


def _page_html(rows):
    body = "".join(
        f"<tr><td class='colname'><b>{name}</b><br />{street}<br />{csz}</td>"
        f"<td class='coldegree'>{deg}</td>"
        f"<td class='coltele'>{phone}</td>"
        f"<td align='center' class='coldist'>{dist}</td>"
        '<td align="center"><a href="http://maps.example.test">View Map</a></td></tr>'
        for name, street, csz, deg, phone, dist in rows
    )
    return (
        "<!doctype html><html><head><title>VBA Doctor Search</title></head><body>"
        "<h1>Provider Search Results</h1>"
        '<table class="fdtable">'
        '<tr><td colspan="5"><span>Notice</span></td></tr>'
        "<tr class='fdtablehdrrow'><th>Provider Name & Address</th><th>Degree</th>"
        "<th>Telephone Number</th><th>Distance</th><th>&nbsp;</th></tr>"
        f"{body}</table></body></html>"
    ).encode("utf-8")


class _FakeContent:
    def __init__(self, raw_bytes):
        self._raw = raw_bytes

    async def iter_chunked(self, _size):
        yield self._raw


class _FakeResponse:
    def __init__(self, status, raw_bytes, headers=None):
        self.status = status
        self.headers = headers or {}
        self.content = _FakeContent(raw_bytes)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, handler):
        self.handler = handler
        self.calls = []

    def get(self, url, **_kwargs):
        self.calls.append(url)
        status, raw_bytes, headers = self.handler(url)
        return _FakeResponse(status, raw_bytes, headers)


class _FakeProxyBinding:
    def __init__(self):
        self.tls = ssl.create_default_context()
        self.deferred = []

    def select(self, _url, _cursor, exclude_ids=frozenset()):
        return SimpleNamespace(
            proxy_id="egress-1",
            request_options={"proxy": "http://proxy.example.test:8080", "ssl": self.tls},
        )

    def defer(self, proxy_id, until):
        self.deferred.append((proxy_id, until))

    def cooldown_snapshot(self):
        return {}


def _capture_fixture_handler(url):
    row_a = ("Doe, Jane", "100 Main St", "Pittsburgh, PA 15219", "OD", "412-555-0100", "0.1")
    row_b = ("Acme Optical,   *", "200 Oak St", "Pittsburgh, PA 15219", "", "412-555-0101", "0.2")
    if "Z=00001" in url:
        return 200, _page_html([]), {}
    if "Z=96910" in url and f"D={LIVENESS_RADIUS}" in url:
        hi_row = ("Island Eye,   *", "1 Beach Rd", "Honolulu, HI 96813", "", "808-555-0100", "3800.0")
        return 200, _page_html([hi_row]), {}
    if "Z=96910" in url:
        return 200, _page_html([]), {}
    if "Z=15219&D=400" in url:
        return 200, _page_html([row_a, row_b]), {}
    if "Z=15219&D=200" in url:
        return 200, _page_html([row_a]), {}
    return 200, _page_html([]), {}


@pytest.mark.asyncio
async def test_acquire_directory_shrinks_capped_window_and_resumes(tmp_path, monkeypatch):
    """Cover shrinking on cap, liveness check for unknown vs valid-empty ZIP, and zero-fetch resume."""
    monkeypatch.setattr(capture_mod, "SERVER_MAX_ROWS", 2)
    points = (
        ZipPoint("15219", 40.4406, -79.9959, 1.5),
        ZipPoint("00001", 40.4420, -79.9920, 1.0),
        ZipPoint("96910", 13.4757, 144.7489, 5.0),
    )
    plan = capture_mod.load_plan(
        root=tmp_path, points=points, max_concurrency=2, off_plan_sample_size=1, off_plan_radius_miles=10
    )
    binding = _FakeProxyBinding()
    callbacks_by_name = {"cancel_check": AsyncMock(), "progress": AsyncMock(), "pause": AsyncMock()}

    async with capture_mod.acquire_directory(
        plan, "root-test-1", binding, http_session=_FakeSession(_capture_fixture_handler), **callbacks_by_name
    ) as (cap, proof):
        assert proof["uncovered_queryable_zips_count"] == 0
        assert proof["windows_capped"] == 1
        assert proof["captured_entries"] == 1
        assert proof["off_plan_check"]["missing_entry_count"] == 0
        assert len(cap.known_entry_keys()) == 1

    resume_session = _FakeSession(lambda _url: (_ for _ in ()).throw(AssertionError("should_not_refetch")))
    async with capture_mod.acquire_directory(
        plan, "root-test-1", binding, require_retained=True, http_session=resume_session, **callbacks_by_name
    ) as (_cap, resumed_proof):
        assert resumed_proof["origin_requests"] == 0
        assert resumed_proof["captured_entries"] == 1
    assert resume_session.calls == []


@pytest.mark.asyncio
async def test_acquire_directory_fails_closed_on_missing_off_plan_entry(tmp_path):
    """Fail closed if an off-plan ZCTA returns an entry absent from the captured set."""
    points = (
        ZipPoint("15219", 40.4406, -79.9959, 1.5),
        ZipPoint("15222", 40.4450, -79.9900, 1.5),
    )
    row_captured = ("Doe, Jane", "100 Main St", "Pittsburgh, PA 15219", "OD", "412-555-0100", "0.1")
    row_missed = ("Ghost, Pat", "999 Missed Rd", "Pittsburgh, PA 15222", "MD", "412-555-0199", "0.5")

    def handler(url):
        return (
            (200, _page_html([row_captured, row_missed]), {})
            if "D=10" in url
            else (200, _page_html([row_captured]), {})
        )

    plan = capture_mod.load_plan(
        root=tmp_path, points=points, max_concurrency=1, off_plan_sample_size=1, off_plan_radius_miles=10
    )
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_off_plan_missing_entries"):
        async with capture_mod.acquire_directory(
            plan,
            "root-test-missing",
            _FakeProxyBinding(),
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=_FakeSession(handler),
        ):
            pytest.fail("expected_vba_vision_off_plan_missing_entries")


@pytest.mark.asyncio
async def test_replay_rechecks_unknown_origin_limit(tmp_path, monkeypatch):
    """Enforce MAX_UNKNOWN_ORIGINS on retry after restoring retained unknown origins."""
    monkeypatch.setattr(capture_mod, "MAX_UNKNOWN_ORIGINS", 1)
    points = (
        ZipPoint("00001", 40.4406, -79.9959, 1.0),
        ZipPoint("00002", 42.3601, -71.0589, 1.0),
    )
    plan = capture_mod.load_plan(root=tmp_path, points=points, max_concurrency=1, off_plan_sample_size=0)
    callbacks_by_name = {"cancel_check": AsyncMock(), "progress": AsyncMock(), "pause": AsyncMock()}

    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_unknown_origins_exceeded"):
        async with capture_mod.acquire_directory(
            plan,
            "root-unk-limit",
            _FakeProxyBinding(),
            http_session=_FakeSession(lambda _u: (200, _page_html([]), {})),
            **callbacks_by_name,
        ):
            pytest.fail("expected_vba_vision_unknown_origins_exceeded")

    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_unknown_origins_exceeded"):
        async with capture_mod.acquire_directory(
            plan,
            "root-unk-limit",
            _FakeProxyBinding(),
            http_session=_FakeSession(lambda _u: (200, _page_html([]), {})),
            **callbacks_by_name,
        ):
            pytest.fail("expected_vba_vision_unknown_origins_exceeded_on_retry")


@pytest.mark.asyncio
async def test_gather_cancelling_cancels_siblings_before_returning():
    """Cancel and await running sibling tasks before propagating a child exception."""
    started = asyncio.Event()
    cancellation_events = []

    async def slow_sibling():
        started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancellation_events.append("cancelled")
            raise

    async def failing_sibling():
        await started.wait()
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await capture_mod._gather_cancelling([slow_sibling(), failing_sibling()])
    assert cancellation_events == ["cancelled"]


@pytest.mark.asyncio
async def test_prepare_capture_consumes_real_npi_resolver_tuples(monkeypatch):
    """Exercise prepare_capture with the real four-tuple resolver output rather than a dict stub."""
    conn = sqlite3.connect(":memory:")
    capture = VbaVisionCapture(conn, "plan-prep", 100, is_fresh=True)
    entry = VbaDirectoryEntry(
        entry_key="ek-clin-1",
        office_key="ok-office-1",
        is_clinician=True,
        is_retail_marker=False,
        raw_name="Doe, Jane",
        display_name="Doe, Jane",
        degree="OD",
        street="100 Main St",
        city="Pittsburgh",
        state="PA",
        zip5="15219",
        postal_code="15219",
        phone="412-555-0100",
        distance_miles=0.2,
    )
    capture.record_window("15219", 10, is_capped=False, entries=[entry], raw_bytes=b"<html/>", sha256="b" * 64)

    async def fake_load_ref(*_args):
        return empty_reference_index()

    monkeypatch.setattr(capture_mod, "load_reference_index_from_db", fake_load_ref)
    proof_by_field = {}
    await capture_mod.prepare_capture(object(), capture, proof_by_field, progress=AsyncMock(), cancel_check=AsyncMock())
    assert capture.has_npi_resolutions() and capture.has_resource_blocks()
    assert capture.npi_resolutions_by_key() == {"ek-clin-1": (None, "unmatched")}
    assert proof_by_field["resource_counts"]["Practitioner"] == 1
    assert proof_by_field["resource_counts"]["PractitionerRole"] == 1
    conn.close()


@pytest.mark.asyncio
async def test_narrow_target_centroid_skew_recovers_via_liveness_probe(tmp_path):
    """Accept a valid origin when narrow results skew on one target centroid but wide liveness matches."""
    points = (
        ZipPoint("99734", 70.4226, -149.2997, 13.3),
        ZipPoint("99735", 70.4100, -149.3000, 1.0),
        ZipPoint("99701", 67.3758, -149.7280, 19.8),
        ZipPoint("99503", 61.1872, -149.8936, 3.0),
    )
    plan = capture_mod.load_plan(root=tmp_path, points=points, max_concurrency=1, off_plan_sample_size=0)
    fairbanks_row = ("Optical Shop, *", "100 Main St", "Fairbanks, AK 99701", "", "907-555-0100", "375.4")
    anchorage_row = ("Anchorage Eye, *", "200 Oak Ave", "Anchorage, AK 99503", "", "907-555-0101", "623.0")
    liveness_calls = []

    def handler(url):
        params = parse_qs(urlparse(url).query)
        zip_code = params["Z"][0]
        radius = int(params["D"][0])
        if zip_code == "99734" and radius < LIVENESS_RADIUS:
            return 200, _page_html([fairbanks_row]), {}
        if zip_code == "99734" and radius == LIVENESS_RADIUS:
            liveness_calls.append(zip_code)
            return 200, _page_html([fairbanks_row, anchorage_row]), {}
        local_row = ("Anchorage Eye, *", "200 Oak Ave", "Anchorage, AK 99503", "", "907-555-0101", "1.0")
        return 200, _page_html([local_row]), {}

    async with capture_mod.acquire_directory(
        plan,
        "root-ak-liveness",
        _FakeProxyBinding(),
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        http_session=_FakeSession(handler),
    ) as (_capture, proof):
        assert proof["uncovered_queryable_zips_count"] == 0
        assert liveness_calls == ["99734"]


@pytest.mark.asyncio
async def test_inconsistent_origin_still_fails_closed_after_liveness_probe(tmp_path):
    """Fail closed when both the narrow window and wide liveness probe disagree with the origin."""
    points = (
        ZipPoint("99734", 70.4226, -149.2997, 13.3),
        ZipPoint("15219", 40.4406, -79.9959, 1.0),
    )
    plan = capture_mod.load_plan(root=tmp_path, points=points, max_concurrency=1, off_plan_sample_size=0)
    wrong_row = ("Pittsburgh Eye, *", "100 Main St", "Pittsburgh, PA 15219", "", "412-555-0100", "0.5")

    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_origin_geocode_inconsistent"):
        async with capture_mod.acquire_directory(
            plan,
            "root-wrong-origin",
            _FakeProxyBinding(),
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=_FakeSession(lambda _u: (200, _page_html([wrong_row]), {})),
        ):
            pytest.fail("expected_vba_vision_origin_geocode_inconsistent")
