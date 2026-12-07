# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for 50-egress First Health capture, request minimization, drift safety, and zero-fetch retries."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections import Counter

import aiohttp
import pytest

from process.cofinity_directory_contract import CofinitySearchPage
from process.ext.source_http_proxy import SourceProxySelection
from process.first_health_directory_capture import (
    _SliceSweepState,
    _verify_slice_completeness,
    acquire_directory,
    load_plan,
    prepare_capture,
)
from process.first_health_directory_contract import (
    FirstHealthOffPlanProbe,
    FirstHealthSearchSlice,
    parse_search_result_html,
)
from process.first_health_directory_http import FirstHealthHTTPTransport
from process.first_health_directory_store import FirstHealthCapture


def _card_html(composite_key, name, practice, street, city_state_zip, *, ptype_id="1"):
    return (
        "<div class='panel panelBodyStyle'>"
        f"<a onclick=\"ShowHideDetails('{composite_key}','ExtendedProviderInfo','false','')\" "
        f'aria-label="Details about {name}">{name}</a>'
        f"<a onclick=\"CompareProviders('{composite_key}','x','{ptype_id}','Physician')\">Compare</a>"
        '<div class="disclaimer col-md-3">'
        f'<div style="font-weight:bold">{practice}</div>'
        f'<div style="font-weight:bold">{street}</div>'
        f'<div style="font-weight:bold">{city_state_zip}</div>'
        "</div>"
        '<div class="disclaimer col-md-3">'
        '<div style="font-weight:bold">555-234-5678</div>'
        '<div style="font-weight:bold">Specialty Type : Family Medicine</div>'
        '<div style="font-weight:bold">Primary Care Provider: Yes</div>'
        "</div>"
        '<div class="disclaimer col-md-3"></div>'
        "</div>"
    )


def _result_page_html(cards, *, total_records, page_index, page_size=20, forgery_value="verify-1234567890abcdef"):
    page_count = 0 if total_records == 0 else (total_records + page_size - 1) // page_size
    hidden = (
        f'<input id="forgeryToken" value="{forgery_value}" />'
        f'<input id="ProviderCount" type="hidden" value="{total_records}" />'
        f'<input id="PageCount" type="hidden" value="{page_count}" />'
        f'<input id="PageSize" type="hidden" value="{page_size}" />'
        f'<input id="CurrentPageIndex" type="hidden" value="{page_index}" />'
        '<input id="SortField" type="hidden" value="LastName" />'
    )
    return f"<html><body>{hidden}{''.join(cards)}</body></html>"


def _detail_html(provider_id, npi, *, provider_type="Physician", practice="Clinic One"):
    return (
        "<div><h3>ACCEPTING NEW PATIENTS</h3><table>"
        f"<tr><th>Provider Number</th><td>{provider_id}</td></tr>"
        f"<tr><th>Provider Type</th><td>{provider_type}</td></tr>"
        f"<tr><th>National Provider Identifier (NPI) Number:</th><td>{npi}</td></tr>"
        "<tr><th>Gender</th><td>Female</td></tr>"
        f"<tr><th>Practice Name</th><td>{practice}</td></tr>"
        "<tr><th>Specialty Type/Service Type</th><td>Family Medicine</td></tr>"
        "<tr><th>Address</th><td>100 Main St<br/>Austin<br/>TX<br/>78701</td></tr>"
        "<tr><th>County</th><td>Travis</td></tr>"
        "<tr><th>ADA Accessible</th><td>Yes</td></tr>"
        "</table></div>"
    )


class _FakeResponse:
    def __init__(self, status, body_bytes):
        self.status = status
        self.headers = {"Content-Encoding": "identity"}
        self._body = body_bytes
        self.content = self

    async def iter_chunked(self, _size):
        await asyncio.sleep(0)
        yield self._body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _RoundRobin50ProxyBinding:
    """Deterministic 50-egress round-robin mock mirroring source_http_proxy._sticky_proxy_id."""

    def __init__(self, count=50):
        self.proxy_ids = [f"egress-{idx}" for idx in range(1, count + 1)]
        self._assignments = {}
        self._next = 0
        self.latency_observations = []

    def select(self, _url, cursor_key, exclude_ids=frozenset()):
        existing = self._assignments.get(cursor_key)
        if existing and existing not in exclude_ids:
            return SourceProxySelection(existing, {})
        for offset in range(len(self.proxy_ids)):
            candidate = self.proxy_ids[(self._next + offset) % len(self.proxy_ids)]
            if candidate not in exclude_ids:
                self._next = (self._next + offset + 1) % len(self.proxy_ids)
                self._assignments[cursor_key] = candidate
                return SourceProxySelection(candidate, {})
        raise RuntimeError("no_proxy")

    def observe_latency(self, proxy_id, elapsed_ms):
        self.latency_observations.append((proxy_id, elapsed_ms))

    def cooldown_snapshot(self):
        return {
            "version": 1,
            "pool_revision": "test-proxy-pool",
            "origin": "https://providerlocator.firsthealth.com",
            "cooldowns": [],
        }


class _FakeFirstHealthSession:
    """One stateful simulated ASP.NET session bound to a fake First Health server."""

    def __init__(self, server):
        self.server = server
        self.net_code = ""
        self.state = ""
        self.zip_code = ""
        self.page_index = 0
        self.is_initialized = False
        self.is_refined = False

    def _serve_search_result(self):
        assert self.is_initialized and self.is_refined
        slug = {"": "first-health", "FCOM": "first-choice-midwest", "COFI": "cofinity"}[self.net_code]
        if self.zip_code:
            cards = self.server.slices_by_key.get(f"ZIP|{slug}|{self.zip_code}", [])
            return _FakeResponse(200, _result_page_html(cards, total_records=len(cards), page_index=0).encode("utf-8"))
        slice_key = f"{slug}|{self.state}"
        cards = list(self.server.slices_by_key.get(slice_key, []))
        if self.server.drift_on_slice == slice_key and self.page_index == 1 and not self.server.drift_triggered:
            self.server.drift_triggered = True
            cards.append(
                _card_html(
                    "999999_1_111111111", "Zeta  Added", "Added Clinic", "99 New Rd", f"Austin, {self.state} 78701"
                )
            )
            self.server.slices_by_key[slice_key] = cards
        elif self.server.shrink_on_slice == slice_key and self.page_index == 1 and not self.server.drift_triggered:
            self.server.drift_triggered = True
            cards.pop()
            self.server.slices_by_key[slice_key] = cards
        self.server.page_fetches[(slice_key, self.page_index)] += 1
        page_cards = cards[self.page_index * 20 : (self.page_index + 1) * 20]
        html_bytes = _result_page_html(page_cards, total_records=len(cards), page_index=self.page_index).encode("utf-8")
        return _FakeResponse(200, html_bytes)

    def request(self, _method, url, **kwargs):
        """Route one simulated locator HTTP call and track request counts."""
        path = url.split("providerlocator.firsthealth.com", 1)[1]
        self.server.endpoint_counts[path] += 1
        raw_body = kwargs.get("data")
        body_by_key = json.loads(raw_body.decode("utf-8")) if raw_body else {}
        if path == "/LocateProvider/SelectNetworkType":
            self.is_initialized = True
            return _FakeResponse(200, b'<input id="forgeryToken" value="tok-1234567890abcdef" />')
        if path == "/LocateProvider/SaveSearchRequestToSession":
            search_by_field = body_by_key.get("search") or {}
            self.net_code = search_by_field.get("ClientSpecificCode", "")
            self.state = search_by_field.get("State", "")
            self.zip_code = search_by_field.get("Zipcode", "")
            self.page_index = 0
            return _FakeResponse(200, b"")
        if path == "/LocateProvider/SaveRefineRequestToSession":
            self.is_refined = True
            return _FakeResponse(200, b"")
        if path == "/LocateProvider/SaveSortingPagingInfoToSession":
            paging_by_field = body_by_key.get("sortingPagingInfo") or {}
            self.page_index = int(paging_by_field.get("CurrentPageIndex", "0"))
            return _FakeResponse(200, b"")
        if path == "/LocateProvider/GetState":
            return _FakeResponse(200, json.dumps([{"StateCode": st} for st in self.server.states]).encode("utf-8"))
        if path == "/LocateProvider/LocateProviderSearchResult/":
            return self._serve_search_result()
        if path == "/LocateProvider/GetDetailedProviderInfo":
            provider_key = body_by_key["providerNumber"]
            pid = provider_key.split("_")[0]
            self.server.detail_calls_by_pid[pid] += 1
            self.server.detail_calls_by_key[provider_key] += 1
            if provider_key in self.server.error_detail_keys or pid in self.server.error_detail_pids:
                return _FakeResponse(200, b'{"error":"An error occurred while processing your request."}')
            return _FakeResponse(200, self.server.details_by_pid[pid].encode("utf-8"))
        raise AssertionError(f"unexpected path {path}")

    async def close(self):
        return None


class _FakeFirstHealthServer:
    """Stateful session simulator validating minimal SaveRefine, page-0 no-double-fetch, and detail dedup."""

    def __init__(self, states, slices_by_key, details_by_pid, *, drift_on_slice=None, shrink_on_slice=None):
        self.states = states
        self.slices_by_key = slices_by_key
        self.details_by_pid = details_by_pid
        self.drift_on_slice = drift_on_slice
        self.shrink_on_slice = shrink_on_slice
        self.error_detail_keys = set()
        self.error_detail_pids = set()
        self.drift_triggered = False
        self.endpoint_counts = Counter()
        self.detail_calls_by_pid = Counter()
        self.detail_calls_by_key = Counter()
        self.page_fetches = Counter()

    def make_session(self):
        """Create one isolated simulated ASP.NET session."""
        return _FakeFirstHealthSession(self)


def _make_valid_npi(seed_num):
    """Compute a deterministic Luhn-valid 10-digit US NPI (80840 prefix) for tests."""
    body = f"{100000000 + seed_num:09d}"
    digits = [int(ch) for ch in "80840" + body]
    total = 0
    for idx, digit in enumerate(reversed(digits)):
        if idx % 2 == 0:
            doubled = digit * 2
            total += doubled - 9 if doubled > 9 else doubled
        else:
            total += digit
    check = (10 - (total % 10)) % 10
    return f"{body}{check}"


def _synthetic_universe(state_count=20):
    """Build a 3-network synthetic First Health universe with shared providers across networks."""
    states = [f"{chr(65 + idx // 10)}{chr(65 + idx % 10)}" for idx in range(state_count)]
    slices_by_key = {}
    details_by_pid = {}
    shared_card = _card_html(
        "100001_10_123456789", "Adams  Alice MD", "Shared Health", "100 Main St", f"Austin, {states[0]} 78701"
    )
    details_by_pid["100001"] = _detail_html("100001", _make_valid_npi(1), practice="Shared Health")
    state0_cards = [shared_card]
    for offset in range(1, 40):
        pid = str(200000 + offset)
        state0_cards.append(
            _card_html(
                f"{pid}_{offset}_123456789",
                f"Doc{offset:02d}  Jane MD",
                "Shared Health",
                f"{offset} Oak St",
                f"Austin, {states[0]} 78701",
            )
        )
        details_by_pid[pid] = _detail_html(pid, _make_valid_npi(offset + 1), practice="Shared Health")
    slices_by_key[f"first-health|{states[0]}"] = state0_cards
    slices_by_key[f"first-choice-midwest|{states[0]}"] = [shared_card]
    slices_by_key[f"cofinity|{states[0]}"] = [shared_card]
    for st_idx, st_code in enumerate(states[1:], start=1):
        pid = str(300000 + st_idx)
        slices_by_key[f"first-health|{st_code}"] = [
            _card_html(
                f"{pid}_1_999888777",
                f"State{st_idx:02d}  Bob MD",
                "Regional Clinic",
                f"{st_idx} Elm St",
                f"Denver, {st_code} 80202",
            )
        ]
        details_by_pid[pid] = _detail_html(pid, _make_valid_npi(100 + st_idx), practice="Regional Clinic")
    details_by_pid["999999"] = _detail_html("999999", _make_valid_npi(999), practice="Added Clinic")
    for slug in ("first-health", "first-choice-midwest", "cofinity"):
        slices_by_key[f"ZIP|{slug}|78701"] = [shared_card]
    return states, slices_by_key, details_by_pid


async def _async_zero_wait(_seconds):
    return None


async def _noop(*_args):
    return None


@pytest.mark.asyncio
async def test_capture_uses_all_50_proxies_deduplicates_details_and_handles_drift(tmp_path):
    """Prove 50-egress round-robin usage, minimal requests, drift tail-page enqueueing, and zero-fetch replay."""
    states, slices_by_key, details_by_pid = _synthetic_universe(state_count=20)
    server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid, drift_on_slice=f"first-health|{states[0]}")
    binding = _RoundRobin50ProxyBinding(count=50)
    probes = tuple(
        FirstHealthOffPlanProbe(slug, states[0], "78701")
        for slug in ("first-health", "first-choice-midwest", "cofinity")
    )
    plan = load_plan(root=tmp_path, off_plan_probes=probes)
    overrides_by_key = {"session_factory": server.make_session, "wait": _async_zero_wait, "min_interval": 0.0}

    async with acquire_directory(
        plan,
        "run-50-egress",
        binding,
        cancel_check=_noop,
        progress=_noop,
        pause=_noop,
        transport_overrides=overrides_by_key,
    ) as (capture, proof):
        assert proof["distinct_proxies_used"] == 50
        assert server.endpoint_counts["/LocateProvider/GetState"] == 1
        assert all(count == 1 for count in server.page_fetches.values())
        assert (f"first-health|{states[0]}", 2) in server.page_fetches
        assert proof["snapshot_drift_events"] == 1
        assert server.detail_calls_by_pid["100001"] == 1
        assert all(count == 1 for count in server.detail_calls_by_pid.values())
        assert len(binding.latency_observations) == len(server.detail_calls_by_pid)
        assert proof["off_plan_check"]["missing_row_count"] == 0
        await prepare_capture(None, capture, proof, progress=_noop, cancel_check=_noop)
        assert proof["resource_counts"]["Organization"] >= 4
        assert proof["resource_counts"]["Practitioner"] == 60

    requests_before_replay = sum(server.endpoint_counts.values())
    async with acquire_directory(
        plan,
        "run-50-egress",
        binding,
        cancel_check=_noop,
        progress=_noop,
        pause=_noop,
        require_retained=True,
        transport_overrides=overrides_by_key,
    ) as (retained_capture, replay_proof):
        assert sum(server.endpoint_counts.values()) == requests_before_replay
        assert replay_proof["origin_requests"] == 0
        await prepare_capture(None, retained_capture, replay_proof, progress=_noop, cancel_check=_noop)
        assert replay_proof["resource_counts"]["Practitioner"] == 60


@pytest.mark.asyncio
async def test_acquire_requires_proxy_binding(tmp_path):
    """Fail closed when no authenticated proxy binding is provided."""
    plan = load_plan(root=tmp_path, off_plan_probes=())
    with pytest.raises(Exception, match="first_health_directory_authenticated_proxy_required"):
        async with acquire_directory(plan, "run-no-proxy", None, cancel_check=_noop, progress=_noop, pause=_noop):
            raise AssertionError("proxy binding guard did not trigger")


class _DeferTrackingBinding(_RoundRobin50ProxyBinding):
    def __init__(self):
        super().__init__(count=50)
        self.deferred = []

    def defer(self, proxy_id, boundary):
        self.deferred.append((proxy_id, boundary))


class _FaultInjectingSession:
    def __init__(self, inner, server, faults):
        self._inner = inner
        self._server = server
        self._faults = faults

    def request(self, method, url, **kwargs):
        if (
            "/LocateProvider/SelectNetworkType" in url
            and self._server.endpoint_counts["/LocateProvider/GetState"] >= 1
            and self._faults
        ):
            fault = self._faults.pop(0)
            if fault == "proxy_err":
                raise aiohttp.ClientConnectorError(
                    aiohttp.client_reqrep.ConnectionKey("proxy.invalid", 8080, False, True, None, None, None),
                    OSError("proxy refused"),
                )
            if fault == "timeout":
                raise TimeoutError("origin timed out")
            return _FakeResponse(503, b"Service Unavailable")
        return self._inner.request(method, url, **kwargs)

    async def close(self):
        await self._inner.close()


@pytest.mark.asyncio
async def test_transient_503_does_not_defer_proxy_and_recovers_past_eight_attempts(tmp_path):
    """Verify origin 503/timeouts skip proxy deferral while proxy errors defer and outages recover cleanly."""
    states, slices_by_key, details_by_pid = _synthetic_universe(state_count=1)
    server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid)
    faults = ["proxy_err", "timeout"] + ["503"] * 20
    binding = _DeferTrackingBinding()
    plan = load_plan(root=tmp_path, network_slugs=("first-health",), off_plan_probes=())
    overrides_by_key = {
        "session_factory": lambda: _FaultInjectingSession(server.make_session(), server, faults),
        "wait": _async_zero_wait,
        "min_interval": 0.0,
    }
    async with acquire_directory(
        plan,
        "run-flaky-503",
        binding,
        cancel_check=_noop,
        progress=_noop,
        pause=_noop,
        transport_overrides=overrides_by_key,
    ) as (_capture, proof):
        assert faults == []
        assert proof["transient_failures"] >= 22
        assert proof["outage_pauses"] >= 1
        assert proof["outage_probes"] >= 1
        assert proof["proxy_deferrals"] == 1
        assert len(binding.deferred) == 1


@pytest.mark.asyncio
async def test_cross_page_tie_duplicates_bounded_and_excessive_gaps_fail(tmp_path):
    """Accept bounded upstream ORDER BY tie overlap across pages while rejecting excessive key loss."""
    states, slices_by_key, details_by_pid = _synthetic_universe(state_count=1)
    target_slice = f"first-health|{states[0]}"
    tie_cards = list(slices_by_key[target_slice])
    tie_cards[20] = tie_cards[19]
    slices_by_key[target_slice] = tie_cards
    server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid)
    binding = _RoundRobin50ProxyBinding(count=50)
    plan = load_plan(root=tmp_path, off_plan_probes=())
    overrides_by_key = {"session_factory": server.make_session, "wait": _async_zero_wait, "min_interval": 0.0}
    async with acquire_directory(
        plan,
        "run-tie-bounded",
        binding,
        cancel_check=_noop,
        progress=_noop,
        pause=_noop,
        transport_overrides=overrides_by_key,
    ) as (_capture, proof):
        assert proof["cross_page_tie_duplicates"] == 1

    broken_cards = list(slices_by_key[target_slice])
    for idx in range(6):
        broken_cards[20 + idx] = broken_cards[idx]
    slices_by_key[target_slice] = broken_cards
    broken_server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid)
    broken_overrides_by_key = {
        "session_factory": broken_server.make_session,
        "wait": _async_zero_wait,
        "min_interval": 0.0,
    }
    with pytest.raises(Exception, match="first_health_slice_rows_incomplete"):
        async with acquire_directory(
            plan,
            "run-tie-excessive",
            binding,
            cancel_check=_noop,
            progress=_noop,
            pause=_noop,
            transport_overrides=broken_overrides_by_key,
        ):
            raise AssertionError("excessive cross-page key loss was not rejected")


def _assert_incomplete_slice_guards(retained_capture, target_slice):
    insert_page_sql = (
        "INSERT INTO search_pages"
        "(slice_key, page_index, total_records, total_pages, card_count, sha256, fetched_at) "
        "VALUES(?, ?, ?, ?, ?, 'deadbeef', '2026-01-01T00:00:00+00:00')"
    )
    with retained_capture.connection:
        retained_capture.connection.execute(
            "DELETE FROM search_pages WHERE slice_key = ? AND page_index = 1",
            (target_slice,),
        )
        retained_capture.connection.execute(insert_page_sql, (target_slice, 2, 41, 3, 1))
    with pytest.raises(Exception, match="first_health_slice_pages_incomplete"):
        _verify_slice_completeness(retained_capture)

    with retained_capture.connection:
        retained_capture.connection.execute(
            "DELETE FROM search_pages WHERE slice_key = ? AND page_index = 2",
            (target_slice,),
        )
        retained_capture.connection.execute(insert_page_sql, (target_slice, 1, 40, 2, 20))
        retained_capture.connection.execute(
            "UPDATE slices SET drift_events = 0, latest_pages = 3 WHERE slice_key = ?",
            (target_slice,),
        )
    with pytest.raises(Exception, match="first_health_slice_pages_incomplete"):
        _verify_slice_completeness(retained_capture)


@pytest.mark.asyncio
async def test_downward_slice_drift_and_stale_retained_high_water_mark_complete_cleanly(tmp_path):
    """Accept downward page-count drift during sweep and on retained checkpoints with stale latest_pages."""
    states, slices_by_key, details_by_pid = _synthetic_universe(state_count=1)
    target_slice = f"first-health|{states[0]}"
    slices_by_key[target_slice].append(
        _card_html("999999_1_111111111", "Zeta  Tail", "Tail Clinic", "99 Tail Rd", f"Austin, {states[0]} 78701")
    )
    server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid, shrink_on_slice=target_slice)
    binding = _RoundRobin50ProxyBinding(count=10)
    plan = load_plan(root=tmp_path, network_slugs=("first-health",), off_plan_probes=())
    overrides_by_key = {"session_factory": server.make_session, "wait": _async_zero_wait, "min_interval": 0.0}

    async with acquire_directory(
        plan,
        "run-shrink-drift",
        binding,
        cancel_check=_noop,
        progress=_noop,
        pause=_noop,
        transport_overrides=overrides_by_key,
    ) as (capture, proof):
        assert proof["snapshot_drift_events"] == 1
        assert (target_slice, 2) not in server.page_fetches
        assert capture.get_slice(target_slice)["latest_records"] == 40
        assert capture.get_slice(target_slice)["latest_pages"] == 2
        assert proof["pages_expected"] == 2
        assert proof["pages_fetched"] == 2
        with capture.connection:
            capture.connection.execute("UPDATE slices SET latest_pages = 3 WHERE slice_key = ?", (target_slice,))

    requests_before_replay = sum(server.endpoint_counts.values())
    async with acquire_directory(
        plan,
        "run-shrink-drift",
        binding,
        cancel_check=_noop,
        progress=_noop,
        pause=_noop,
        require_retained=True,
        transport_overrides=overrides_by_key,
    ) as (retained_capture, replay_proof):
        assert sum(server.endpoint_counts.values()) == requests_before_replay
        assert replay_proof["origin_requests"] == 0
        assert replay_proof["pages_expected"] == 2
        assert replay_proof["pages_fetched"] == 2
        _assert_incomplete_slice_guards(retained_capture, target_slice)


@pytest.mark.asyncio
async def test_page_size_geometry_enforced_and_retained_nondefault_page_count_preserved(tmp_path):
    """Reject non-20 live PageSize and preserve stored total_pages on drifted legacy checkpoints."""
    sample_cards = [
        _card_html(f"{400000 + idx}_1_111111111", f"Doc{idx}  Ann MD", "Clinic", f"{idx} St", "Austin, TX 78701")
        for idx in range(10)
    ]
    bad_html = _result_page_html(sample_cards, total_records=40, page_index=0, page_size=10)
    with pytest.raises(Exception, match="first_health_page_size_mismatch"):
        parse_search_result_html(bad_html, expected_state="TX")

    states, slices_by_key, details_by_pid = _synthetic_universe(state_count=1)
    target_slice = f"first-health|{states[0]}"
    server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid)
    plan = load_plan(root=tmp_path, network_slugs=("first-health",), off_plan_probes=())
    overrides_by_key = {"session_factory": server.make_session, "wait": _async_zero_wait, "min_interval": 0.0}
    async with acquire_directory(
        plan,
        "run-legacy-ps10",
        _RoundRobin50ProxyBinding(count=4),
        cancel_check=_noop,
        progress=_noop,
        pause=_noop,
        transport_overrides=overrides_by_key,
    ) as (capture, _proof):
        with capture.connection:
            capture.connection.execute(
                "UPDATE slices SET latest_records = 40, latest_pages = 4, drift_events = 1 WHERE slice_key = ?",
                (target_slice,),
            )
            capture.connection.execute(
                "UPDATE search_pages SET total_records = 40, total_pages = 4 WHERE slice_key = ?",
                (target_slice,),
            )
        assert capture.progress()["pages_expected"] == 4
        with pytest.raises(Exception, match="first_health_slice_pages_incomplete"):
            _verify_slice_completeness(capture)


def test_shrink_then_regrow_reschedules_skipped_tail_page(tmp_path):
    """Reconcile sibling worker observations against shared slice state and reschedule skipped pages."""
    conn = sqlite3.connect(str(tmp_path / "capture.sqlite3"))
    try:
        capture = FirstHealthCapture(conn, "plan-id", 1000, is_fresh=True)
        target_slice = FirstHealthSearchSlice(slice_key="first-health|AA", network_slug="first-health", state_code="AA")
        capture.record_slice(target_slice, 121, 7)
        sweep_state = _SliceSweepState(capture)
        queue: asyncio.Queue = asyncio.Queue()

        shrunk_page = CofinitySearchPage(120, 6, 20, 5, "LastName", ())
        sweep_state.reconcile(target_slice, shrunk_page, queue)
        sweep_state.record_skipped(target_slice.slice_key, [6])
        assert capture.get_slice(target_slice.slice_key)["latest_pages"] == 6
        assert queue.empty()

        regrown_page = CofinitySearchPage(121, 7, 20, 4, "LastName", ())
        sweep_state.reconcile(target_slice, regrown_page, queue)
        assert capture.get_slice(target_slice.slice_key)["latest_pages"] == 7
        assert queue.qsize() == 1
        _slice, rec, pages, indices = queue.get_nowait()
        assert (rec, pages, indices) == (121, 7, [6])
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_unservable_detail_prefers_non_hospital_fallback_and_replays_cleanly(tmp_path):
    """Recover valid details from alternate keys and preserve bounded unservable facilities on replay."""
    states, slices_by_key, details_by_pid = _synthetic_universe(state_count=1)
    target_slice = f"first-health|{states[0]}"
    slices_by_key[target_slice].extend(
        [
            _card_html(
                "880001_1_111111111", "Multi Facility", "Multi Clinic", "1 Rd", "Austin, AA 78701", ptype_id="2"
            ),
            _card_html(
                "880001_2_111111111", "Multi Facility", "Multi Clinic", "2 Rd", "Austin, AA 78701", ptype_id="0"
            ),
            _card_html("880002_1_222222222", "Alt Key Hosp", "Alt Hosp", "3 Rd", "Austin, AA 78701", ptype_id="2"),
            _card_html("880002_2_222222222", "Alt Key Hosp", "Alt Hosp", "4 Rd", "Austin, AA 78701", ptype_id="2"),
            _card_html("880003_1_333333333", "Broken Hosp", "Broken Hosp", "5 Rd", "Austin, AA 78701", ptype_id="2"),
        ]
    )
    details_by_pid["880001"] = _detail_html("880001", _make_valid_npi(801), practice="Multi Clinic")
    details_by_pid["880002"] = _detail_html("880002", _make_valid_npi(802), practice="Alt Hosp")
    server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid)
    server.error_detail_keys = {"880001_1_111111111", "880002_1_222222222"}
    server.error_detail_pids = {"880003"}
    plan = load_plan(root=tmp_path, network_slugs=("first-health",), off_plan_probes=())
    options_by_name = {
        "cancel_check": _noop,
        "progress": _noop,
        "pause": _noop,
        "transport_overrides": {"session_factory": server.make_session, "wait": _async_zero_wait, "min_interval": 0.0},
    }
    binding = _RoundRobin50ProxyBinding(count=50)

    async with acquire_directory(plan, "run-unservable-ok", binding, **options_by_name) as (capture, proof):
        assert server.detail_calls_by_key["880001_1_111111111"] == 0
        assert server.detail_calls_by_key["880001_2_111111111"] >= 1
        assert server.detail_calls_by_key["880002_2_222222222"] >= 1
        assert proof["details_unavailable"] == 1
        assert proof["details_fetched"] == 42
        await prepare_capture(None, capture, proof, progress=_noop, cancel_check=_noop)
        assert proof["resource_counts"]["Organization"] >= 5

    requests_before = sum(server.endpoint_counts.values())
    async with acquire_directory(plan, "run-unservable-ok", binding, require_retained=True, **options_by_name) as (
        _retained,
        replay_proof,
    ):
        assert sum(server.endpoint_counts.values()) == requests_before
        assert replay_proof["details_unavailable"] == 1


@pytest.mark.asyncio
async def test_unservable_detail_fails_closed_on_outage_or_over_cap(tmp_path):
    """Fail closed when control probes also error (outage) or when unavailable details exceed the cap."""
    states, slices_by_key, details_by_pid = _synthetic_universe(state_count=1)
    plan = load_plan(root=tmp_path, network_slugs=("first-health",), off_plan_probes=())
    binding = _RoundRobin50ProxyBinding(count=50)

    outage_server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid)
    outage_server.error_detail_pids = set(details_by_pid)
    with pytest.raises(Exception, match="first_health_request_retries_exhausted"):
        async with acquire_directory(
            plan,
            "run-detail-outage",
            binding,
            cancel_check=_noop,
            progress=_noop,
            pause=_noop,
            transport_overrides={
                "session_factory": outage_server.make_session,
                "wait": _async_zero_wait,
                "min_interval": 0.0,
            },
        ):
            raise AssertionError("global detail error JSON outage was not rejected")

    cap_server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid)
    cap_server.error_detail_pids = {"200038", "200039"}
    with pytest.raises(Exception, match="first_health_provider_details_unavailable_limit_exceeded"):
        async with acquire_directory(
            plan,
            "run-detail-over-cap",
            binding,
            cancel_check=_noop,
            progress=_noop,
            pause=_noop,
            transport_overrides={
                "session_factory": cap_server.make_session,
                "wait": _async_zero_wait,
                "min_interval": 0.0,
            },
        ):
            raise AssertionError("over-cap unavailable details were not rejected")


@pytest.mark.asyncio
async def test_cold_start_detail_error_recovers_alternate_and_defers_for_control(tmp_path):
    """Recover on cold start (empty provider_details, single worker) via alternates and deferred control."""
    states, slices_by_key, details_by_pid = _synthetic_universe(state_count=1)
    target_slice = f"first-health|{states[0]}"
    slices_by_key[target_slice].extend(
        [
            _card_html("000000_1_222222222", "Cold Bad Hosp", "Cold Bad", "3 Rd", "Austin, AA 78701", ptype_id="2"),
            _card_html("000001_1_111111111", "Cold Alt Hosp", "Cold Alt", "1 Rd", "Austin, AA 78701", ptype_id="2"),
            _card_html("000001_2_111111111", "Cold Alt Hosp", "Cold Alt", "2 Rd", "Austin, AA 78701", ptype_id="2"),
        ]
    )
    details_by_pid["000001"] = _detail_html("000001", _make_valid_npi(901), practice="Cold Alt")
    server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid)
    server.error_detail_keys = {"000001_1_111111111"}
    server.error_detail_pids = {"000000"}
    plan_file = tmp_path / "plan.json"
    plan_file.write_text(json.dumps({"max_concurrency": 1}), encoding="utf-8")
    plan = load_plan(path=plan_file, root=tmp_path, network_slugs=("first-health",), off_plan_probes=())
    options_by_name = {
        "cancel_check": _noop,
        "progress": _noop,
        "pause": _noop,
        "transport_overrides": {"session_factory": server.make_session, "wait": _async_zero_wait, "min_interval": 0.0},
    }
    async with acquire_directory(plan, "run-cold-start", _RoundRobin50ProxyBinding(count=50), **options_by_name) as (
        _capture,
        proof,
    ):
        assert server.detail_calls_by_key["000001_2_111111111"] >= 1
        assert server.detail_calls_by_key["000000_1_222222222"] == 3
        assert proof["details_unavailable"] == 1
        assert proof["details_fetched"] == 41


@pytest.mark.asyncio
async def test_virtual_check_alternates_and_two_controls(tmp_path):
    """Preserve same-key virtual_check alternates, catch malformed control HTML, and require two controls."""
    conn = sqlite3.connect(str(tmp_path / "alt.sqlite3"))
    try:
        capture = FirstHealthCapture(conn, "plan-id", 1000, is_fresh=True)
        for net_slug, virtual_val in (("first-health", ""), ("cofinity", "virtual")):
            conn.execute(
                "INSERT INTO provider_network_rows VALUES(?, '55_1_9', '55', '1', '9', 'AA', '2', 'H', 'H', "
                "'1 St', '', 'City', 'AA', '78701', '', '[]', '[]', 0, 0, ?, '')",
                (net_slug, virtual_val),
            )
        assert capture.alternate_detail_keys("55", "55_1_9", "") == [("55_1_9", "virtual")]
    finally:
        conn.close()

    states, slices_by_key, details_by_pid = _synthetic_universe(state_count=1)
    server = _FakeFirstHealthServer(states, slices_by_key, details_by_pid)
    server.error_detail_pids = {"200001"}
    details_by_pid["100001"] = _detail_html("999999", _make_valid_npi(1), practice="Wrong Id")
    transport = FirstHealthHTTPTransport(
        _RoundRobin50ProxyBinding(count=50),
        pause=_noop,
        overrides_by_key={"session_factory": server.make_session, "wait": _async_zero_wait, "min_interval": 0.0},
    )
    worker = transport.make_worker_session(worker_id="w-ctrl")
    try:
        with pytest.raises(Exception, match="first_health_request_retries_exhausted"):
            await worker.fetch_provider_detail(
                "200001_1_123456789",
                "200001",
                "",
                control_provider_fn=lambda: ("100001", "100001_10_123456789", ""),
            )
        assert server.detail_calls_by_pid["100001"] == 24
    finally:
        await worker.close()
