# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Davis Vision capture flow: session handoff, splits, off-plan check, detail queue, and retry."""

import asyncio
import gzip
import json
import sqlite3
import ssl
import zlib
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import davis_vision_directory_capture as davis_capture
from process.davis_vision_directory_capture import SearchPlan, acquire_directory
from process.davis_vision_directory_store import DavisVisionCapture
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.vsp_directory_contract import canonical_json
from tests.test_davis_vision_directory_normalization import (
    SYNTH_CLINICIAN_NPI,
    SYNTH_OFFICE_NPI,
    make_synthetic_detail,
    make_synthetic_row,
)


def _assert_no_secrets_retained(db_path, forbidden_tokens):
    text_fragments = []
    with closing(sqlite3.connect(db_path)) as conn:
        for table in ("edition", "request", "attempts", "window_audit", "capture_meta"):
            rows = conn.execute(f"SELECT * FROM {table}").fetchall()
            text_fragments.extend(val for row in rows for val in row if isinstance(val, str))
        for query in (
            "SELECT body FROM request WHERE body IS NOT NULL",
            "SELECT payload FROM provider_row",
            "SELECT body FROM resource_block",
        ):
            blobs = conn.execute(query).fetchall()
            text_fragments.extend(zlib.decompress(blob).decode("utf-8", errors="replace") for (blob,) in blobs)
    combined = "\n".join(text_fragments)
    for token in forbidden_tokens:
        assert token not in combined


class _FakeHeaders(dict):
    def getall(self, key, default=()):
        val = super().get(key)
        if val is None:
            return default
        return val if isinstance(val, (list, tuple)) else [val]


class _FakeContent:
    def __init__(self, body_bytes):
        self._body = body_bytes

    async def iter_chunked(self, _size):
        if self._body:
            yield self._body


class _FakeResponse:
    def __init__(self, status, body=b"", headers=None, content_type="application/json"):
        self.status = status
        self.headers = _FakeHeaders(headers or {})
        self.content_type = content_type
        self.content_length = len(body) if body else None
        self.content = _FakeContent(body)


def _envelope(payload_data):
    return json.dumps({"data": payload_data, "links": None, "meta": None}).encode("utf-8")


def _make_plan(tmp_path, *, jurisdictions=("WY",), sample_size=1, detail_rate=2.0, max_rate=8.0):
    identity = canonical_json(
        {"version": 1, "jurisdictions": list(jurisdictions), "off_plan_zip_sample_size": sample_size}
    )
    return SearchPlan(
        root=tmp_path,
        version=1,
        detail_requests_per_second=detail_rate,
        detail_max_requests_per_second=max_rate,
        max_concurrency=2,
        jurisdictions=jurisdictions,
        max_origin_requests=500,
        off_plan_zip_sample_size=sample_size,
        identity=identity,
    )


def _make_binding():
    tls_ctx = ssl.create_default_context()
    routes = [
        SimpleNamespace(
            proxy_id=f"egress-{idx}",
            request_options={"proxy": "https://proxy.example.test:443", "proxy_auth": object(), "ssl": tls_ctx},
        )
        for idx in range(1, 5)
    ]
    counter_list = [0]

    def _pick(_url, _exclude=frozenset()):
        chosen = routes[counter_list[0] % len(routes)]
        counter_list[0] += 1
        return chosen

    binding = Mock()
    binding.select_random_https.side_effect = _pick
    binding.cooldown_snapshot.return_value = {"cooldowns": []}
    return binding


def _install_fake_http(monkeypatch, handler):
    @asynccontextmanager
    async def create_session(**options):
        await options["connector"].close()

        @asynccontextmanager
        async def get(url, **kwargs):
            yield await handler("GET", url, kwargs)

        @asynccontextmanager
        async def post(url, **kwargs):
            yield await handler("POST", url, kwargs)

        yield SimpleNamespace(get=get, post=post)

    monkeypatch.setattr(davis_capture.aiohttp, "ClientSession", create_session)


def _ca_split_handler(calls, state_counters):
    """Simulate handoff, SessionTimeout, CA InternalError, county split, and detail calls."""
    row_office = make_synthetic_row(ProviderNumber="50001", ProviderAssociateNumber="000", State="CA", County="MONO")
    row_doc = make_synthetic_row(
        ProviderNumber="50001",
        ProviderAssociateNumber="001",
        FullName="JANE OPTOM",
        Title="OD",
        State="CA",
        County="MONO",
    )

    async def handler(method, url, kwargs):
        calls.append((method, url, kwargs.get("headers", {}).get("Cookie")))
        if method == "GET" and "MemberHandoff" in url:
            state_counters["handoff"] += 1
            return _FakeResponse(
                302,
                headers={
                    "Location": "/members/FindAProvider/Index",
                    "Set-Cookie": f"ASP.NET_SessionId=session-secret-tok-{state_counters['handoff']}; path=/",
                },
                content_type="text/html",
            )
        if method == "GET" and "FindAProvider/Index" in url:
            return _FakeResponse(
                200,
                body=b'<html>{"DoctorLocateServiceResult":{"StateList":[{"State":"CA"}]}}</html>',
                content_type="text/html",
            )
        body = json.loads(kwargs["data"].decode("utf-8"))
        if "GetTableColumnData" in url:
            return _FakeResponse(
                200,
                _envelope(
                    {
                        "findAProviderModel": {
                            "ProviderDisclaimerMessage": "Our provider listing is current as of Sunday, November 29, 2026."
                        }
                    }
                ),
            )
        if "PopulateFilters" in url:
            assert body.get("DoctorLocateServiceResult") == {"StateList": [{"State": "CA"}]}
            return _FakeResponse(
                200, _envelope({"DoctorLocateServiceResult": {"CountyList": ["MONO"], "CityList": []}})
            )
        if "PopulateTableResult" in url:
            if not state_counters["timed_out"]:
                state_counters["timed_out"] = 1
                return _FakeResponse(302, headers={"Location": "/members/SessionTimeout/Index"})
            if body["RequestData"]["State"] == "CA" and body["RequestData"]["County"] is None:
                return _FakeResponse(302, headers={"Location": "/members/InternalError/Index"})
            return _FakeResponse(200, _envelope({"recordsTotal": 2, "TableResult": [row_office, row_doc]}))
        if "GetDoctorDetails" in url:
            npi = SYNTH_OFFICE_NPI if body["ProviderAssociateNumber"] == "000" else SYNTH_CLINICIAN_NPI
            return _FakeResponse(200, _envelope(make_synthetic_detail(**body, ProviderNpiNumber=npi)))
        raise AssertionError(f"Unexpected call {method} {url}")

    return handler


@pytest.mark.asyncio
async def test_session_handoff_timeout_split_off_plan_and_retry_reuse(tmp_path, monkeypatch):
    """Exercise SessionTimeout re-handoff, InternalError -> county split, off-plan check, and retry=0 calls."""
    calls = []
    counters_by_name = {"handoff": 0, "timed_out": 0}
    _install_fake_http(monkeypatch, _ca_split_handler(calls, counters_by_name))
    monkeypatch.setattr(davis_capture, "_load_zip_inventory_by_state", lambda: {"CA": (("90001", 34.0, -118.2),)})

    plan = _make_plan(tmp_path, jurisdictions=("CA",), sample_size=1)
    binding = _make_binding()

    async with acquire_directory(
        plan,
        "root-ca",
        binding,
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        require_retained=False,
    ) as (cap, proof_by_field):
        assert proof_by_field["edition_date_start"] == "2026-11-29"
        assert proof_by_field["edition_date_end"] == "2026-11-29"
        assert proof_by_field["edition_date_changed"] is False
        assert proof_by_field["windows"]["split_windows"] == ["state:CA"]
        assert proof_by_field["off_plan_check"] == {"checked_zips": 1, "missing_zips": []}
        assert proof_by_field["worker_session_renews"] == 1
        assert proof_by_field["unique_pairs"] == 2
        assert cap.provider_row_count() == 2

    _assert_no_secrets_retained(tmp_path / "root-ca" / "capture.sqlite3", ("ASP.NET_SessionId", "session-secret-tok-"))

    calls_before_retry = len(calls)
    async with acquire_directory(
        plan,
        "root-ca",
        binding,
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        require_retained=True,
    ) as (_cap2, proof2):
        assert proof2["unique_pairs"] == 2
    assert len(calls) == calls_before_retry

    async with acquire_directory(
        plan,
        "root-ca-2",
        binding,
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        require_retained=False,
    ) as (_cap3, proof3):
        assert proof3["unique_pairs"] == 2
    assert len(calls) > calls_before_retry


@pytest.mark.asyncio
async def test_off_plan_missing_pair_fails_capture(tmp_path, monkeypatch):
    """Fail capture when an off-plan ZIP search finds a pair omitted by state windows."""
    row_office = make_synthetic_row(ProviderNumber="50001", ProviderAssociateNumber="000", State="WY")
    row_missed = make_synthetic_row(ProviderNumber="99999", ProviderAssociateNumber="000", State="WY")

    async def handler(method, url, kwargs):
        if method == "GET" and "MemberHandoff" in url:
            return _FakeResponse(
                200,
                body=b'{"DoctorLocateServiceResult": {}}',
                headers={"Set-Cookie": "ASP.NET_SessionId=s1"},
                content_type="text/html",
            )
        body = json.loads(kwargs["data"].decode("utf-8"))
        if "GetTableColumnData" in url:
            return _FakeResponse(200, _envelope({"findAProviderModel": {"ProviderDisclaimerMessage": ""}}))
        if "PopulateTableResult" in url:
            crit = body["RequestData"]
            result_rows = [row_office] if crit["State"] == "WY" else [row_office, row_missed]
            return _FakeResponse(200, _envelope({"recordsTotal": len(result_rows), "TableResult": result_rows}))
        raise AssertionError(url)

    _install_fake_http(monkeypatch, handler)
    monkeypatch.setattr(davis_capture, "_load_zip_inventory_by_state", lambda: {"WY": (("82001", 41.1, -104.8),)})
    plan = _make_plan(tmp_path, jurisdictions=("WY",), sample_size=1)
    with pytest.raises(ValueError, match="off_plan_missing_pairs:82001") as exc_info:
        async with acquire_directory(
            plan, "root-miss", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
        ):
            assert False, "expected missing pairs error"
    assert "82001" in str(exc_info.value)


def _split_test_handler(state_code, county_name, row_item, *, mismatch=False, pad_state=False):
    async def handler(method, url, kwargs):
        if method == "GET" and "MemberHandoff" in url:
            return _FakeResponse(
                200,
                body=b'{"DoctorLocateServiceResult": {}}',
                headers={"Set-Cookie": "ASP.NET_SessionId=s1"},
                content_type="text/html",
            )
        body = json.loads(kwargs["data"].decode("utf-8"))
        if "GetTableColumnData" in url:
            return _FakeResponse(200, _envelope({"findAProviderModel": {"ProviderDisclaimerMessage": ""}}))
        if "PopulateFilters" in url:
            return _FakeResponse(200, _envelope({"DoctorLocateServiceResult": {"CountyList": [county_name]}}))
        if "PopulateTableResult" in url:
            crit = body["RequestData"]
            if crit["State"] == state_code and crit["County"] is None:
                total = 99 if mismatch else 1
                extra = {"padding": "x" * 1000} if pad_state else {}
                return _FakeResponse(200, _envelope({"recordsTotal": total, "TableResult": [row_item], **extra}))
            return _FakeResponse(200, _envelope({"recordsTotal": 1, "TableResult": [row_item]}))
        if "GetDoctorDetails" in url:
            return _FakeResponse(200, _envelope(make_synthetic_detail(**body, ProviderNpiNumber=SYNTH_OFFICE_NPI)))
        raise AssertionError(url)

    return handler


@pytest.mark.asyncio
async def test_rows_mismatch_triggers_county_split(tmp_path, monkeypatch):
    """Trigger county split when recordsTotal disagrees with len(TableResult)."""
    row_office = make_synthetic_row(ProviderNumber="50001", ProviderAssociateNumber="000", State="WY", County="ALBANY")
    monkeypatch.setattr(davis_capture, "_SEARCH_MAX_BYTES", 2048)
    _install_fake_http(monkeypatch, _split_test_handler("WY", "ALBANY", row_office, mismatch=True))
    plan = _make_plan(tmp_path, jurisdictions=("WY",), sample_size=0)
    async with acquire_directory(
        plan, "root-split", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
    ) as (_cap, proof_by_field):
        assert proof_by_field["windows"]["split_windows"] == ["state:WY"]


@pytest.mark.asyncio
async def test_oversized_response_triggers_county_split(tmp_path, monkeypatch):
    """Trigger county split when a state search body exceeds the configured byte bound."""
    row_co = make_synthetic_row(ProviderNumber="50002", ProviderAssociateNumber="000", State="CO", County="DENVER")
    monkeypatch.setattr(davis_capture, "_SEARCH_MAX_BYTES", 1200)
    _install_fake_http(monkeypatch, _split_test_handler("CO", "DENVER", row_co, pad_state=True))
    plan = _make_plan(tmp_path, jurisdictions=("CO",), sample_size=0)
    async with acquire_directory(
        plan, "root-oversized", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
    ) as (_cap, proof_by_field):
        assert proof_by_field["windows"]["split_windows"] == ["state:CO"]


@pytest.mark.asyncio
async def test_detail_rate_adapts_on_success_and_honors_publisher_retry_after(tmp_path, monkeypatch):
    """The first throttled detail fences all new work, including a restarted capture."""
    row_office = make_synthetic_row(ProviderNumber="50001", ProviderAssociateNumber="000", State="WY")
    row_doc = make_synthetic_row(
        ProviderNumber="50001", ProviderAssociateNumber="001", FullName="JANE DOE", Title="OD", State="WY"
    )

    def _make_handler(throttle, attempts):
        async def handler(method, url, kwargs):
            if method == "GET" and "MemberHandoff" in url:
                return _FakeResponse(
                    200,
                    body=b'{"DoctorLocateServiceResult": {}}',
                    headers={"Set-Cookie": "ASP.NET_SessionId=s1"},
                    content_type="text/html",
                )
            body = json.loads(kwargs["data"].decode("utf-8"))
            if "GetTableColumnData" in url:
                return _FakeResponse(200, _envelope({"findAProviderModel": {"ProviderDisclaimerMessage": ""}}))
            if "PopulateTableResult" in url:
                return _FakeResponse(200, _envelope({"recordsTotal": 2, "TableResult": [row_office, row_doc]}))
            if "GetDoctorDetails" in url:
                attempts.append(body["ProviderAssociateNumber"])
                if throttle:
                    return _FakeResponse(429, headers={"Retry-After": "120"})
                npi = SYNTH_OFFICE_NPI if body["ProviderAssociateNumber"] == "000" else SYNTH_CLINICIAN_NPI
                return _FakeResponse(200, _envelope(make_synthetic_detail(**body, ProviderNpiNumber=npi)))
            raise AssertionError(url)

        return handler

    _install_fake_http(monkeypatch, _make_handler(False, []))
    plan_ok = _make_plan(tmp_path / "ok", jurisdictions=("WY",), sample_size=0, detail_rate=2.0, max_rate=8.0)
    async with acquire_directory(
        plan_ok, "root-up", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
    ) as (_cap, proof_ok):
        assert proof_ok["final_detail_rate_rps"] == round(1.0 / (0.5 * 0.99 * 0.99), 3)

    attempts = []
    _install_fake_http(monkeypatch, _make_handler(True, attempts))
    plan_lim = _make_plan(tmp_path / "lim", jurisdictions=("WY",), sample_size=0, detail_rate=4.0, max_rate=8.0)
    earliest_retry = datetime.now(UTC) + timedelta(seconds=120)
    pause = AsyncMock()
    for _ in range(2):
        with pytest.raises(SourceProxyUnavailable) as caught:
            async with acquire_directory(
                plan_lim, "root-rate", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=pause
            ):
                pytest.fail("A throttled capture yielded a dataset")
        assert datetime.fromisoformat(caught.value.retry_not_before) >= earliest_retry
        assert pause.await_args.args[0] == caught.value.retry_not_before
    assert len(attempts) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(("stage", "status"), [("handoff", 401), ("redirect", 403), ("action", 403)])
async def test_publisher_denial_stops_all_routes_and_future_runs(tmp_path, monkeypatch, stage, status):
    calls = []

    async def handler(method, url, kwargs):
        calls.append(url)
        if stage == "redirect" and len(calls) == 1:
            return _FakeResponse(302, headers={"Location": "/locator", "Set-Cookie": "session=test"})
        if stage == "action" and method == "GET":
            return _FakeResponse(200, headers={"Set-Cookie": "session=test"}, content_type="text/html")
        return _FakeResponse(status)

    _install_fake_http(monkeypatch, handler)
    plan = _make_plan(tmp_path)
    pause = AsyncMock()
    for run_id, error in (("initial", "access_denied"), ("next", "source_proxy_unavailable")):
        with pytest.raises(SourceProxyError, match=error):
            async with acquire_directory(
                plan, run_id, _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=pause
            ):
                pytest.fail("A denied capture yielded a dataset")
        assert pause.await_args.args[0] is None
    assert len(calls) == (1 if stage == "handoff" else 2)


@pytest.mark.asyncio
async def test_backoff_is_monotonic_for_slow_plans_and_extends_next_start(tmp_path):
    """Ensure slow (<1 rps) plans never speed up on 429 and waiting admission deadlines extend."""
    plan = _make_plan(tmp_path, jurisdictions=("WY",), sample_size=0, detail_rate=0.5, max_rate=8.0)
    with closing(sqlite3.connect(":memory:")) as conn:
        cap = DavisVisionCapture(conn, '["davis-vision-directory-json-v1","{}"]', 100, is_fresh=True)
        req = davis_capture.DavisVisionRequests(plan, cap, _make_binding(), AsyncMock(), AsyncMock(), SimpleNamespace())
        req.admission.next_start = req.admission.loop.time() + 0.1
        req._adjust_rate_on_limit()
        assert req.admission.interval == pytest.approx(3.0)
        assert req.admission.next_start >= req.admission.loop.time() + 2.5
        stricter = req.admission.loop.time() + 10.0
        req.admission.next_start = stricter
        req._adjust_rate_on_limit()
        assert req.admission.next_start == stricter


@pytest.mark.asyncio
async def test_handoff_rejects_off_origin_redirect_without_forwarding_cookie(tmp_path, monkeypatch):
    calls = []

    async def handler(method, url, kwargs):
        calls.append((method, url))
        return _FakeResponse(
            302,
            headers={"Location": "https://evil.example.test/collect", "Set-Cookie": "ASP.NET_SessionId=s1"},
            content_type="text/html",
        )

    _install_fake_http(monkeypatch, handler)
    plan = _make_plan(tmp_path, jurisdictions=("WY",), sample_size=0)
    with pytest.raises(SourceProxyError, match="handoff_redirect_invalid"):
        async with acquire_directory(
            plan, "root-redir", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
        ):
            assert False
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_gzip_decoded_overflow_triggers_split_and_corrupt_gzip_fails(tmp_path, monkeypatch):
    row_co = make_synthetic_row(ProviderNumber="50002", ProviderAssociateNumber="000", State="CO", County="DENVER")
    big_gz = gzip.compress(_envelope({"recordsTotal": 1, "TableResult": [row_co], "padding": "A" * 5000}))
    assert len(big_gz) < 512

    async def handler(method, url, kwargs):
        if method == "GET" and "MemberHandoff" in url:
            return _FakeResponse(
                200,
                body=b'{"DoctorLocateServiceResult": {}}',
                headers={"Set-Cookie": "ASP.NET_SessionId=s1"},
                content_type="text/html",
            )
        body = json.loads(kwargs["data"].decode("utf-8"))
        if "GetTableColumnData" in url:
            return _FakeResponse(200, _envelope({"findAProviderModel": {"ProviderDisclaimerMessage": ""}}))
        if "PopulateFilters" in url:
            return _FakeResponse(200, _envelope({"DoctorLocateServiceResult": {"CountyList": ["DENVER"]}}))
        if "PopulateTableResult" in url:
            if body["RequestData"]["County"] is None:
                return _FakeResponse(200, big_gz, headers={"Content-Encoding": "gzip"})
            return _FakeResponse(200, _envelope({"recordsTotal": 1, "TableResult": [row_co]}))
        if "GetDoctorDetails" in url:
            return _FakeResponse(200, _envelope(make_synthetic_detail(**body, ProviderNpiNumber=SYNTH_OFFICE_NPI)))
        raise AssertionError(url)

    monkeypatch.setattr(davis_capture, "_SEARCH_MAX_BYTES", 2048)
    _install_fake_http(monkeypatch, handler)
    plan = _make_plan(tmp_path / "split", jurisdictions=("CO",), sample_size=0)
    async with acquire_directory(
        plan, "root-gz", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
    ) as (_cap, proof):
        assert proof["windows"]["split_windows"] == ["state:CO"]

    async def bad_gz_handler(method, url, _kwargs):
        if method == "GET":
            return _FakeResponse(
                200,
                body=b'{"DoctorLocateServiceResult": {}}',
                headers={"Set-Cookie": "ASP.NET_SessionId=s1"},
                content_type="text/html",
            )
        if "GetTableColumnData" in url:
            return _FakeResponse(200, b"not-gzip", headers={"Content-Encoding": "gzip"})
        raise AssertionError(url)

    _install_fake_http(monkeypatch, bad_gz_handler)
    with pytest.raises(ValueError, match="gzip_invalid"):
        async with acquire_directory(
            _make_plan(tmp_path / "bad", jurisdictions=("WY",), sample_size=0),
            "root-bad-gz",
            _make_binding(),
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
        ):
            assert False


@pytest.mark.asyncio
async def test_session_timeout_on_final_attempt_raises_timeout_error(tmp_path, monkeypatch):
    monkeypatch.setattr(davis_capture.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(davis_capture, "_MAX_TRANSIENT_ATTEMPTS", 2)
    attempts = [0]

    async def handler(method, url, _kwargs):
        if method == "GET":
            return _FakeResponse(
                200,
                body=b'{"DoctorLocateServiceResult": {}}',
                headers={"Set-Cookie": "ASP.NET_SessionId=s1"},
                content_type="text/html",
            )
        attempts[0] += 1
        if attempts[0] == 1:
            return _FakeResponse(502)
        return _FakeResponse(302, headers={"Location": "/members/SessionTimeout/Index"})

    _install_fake_http(monkeypatch, handler)
    plan = _make_plan(tmp_path, jurisdictions=("WY",), sample_size=0)
    with pytest.raises(SourceProxyError, match="session_timeout"):
        async with acquire_directory(
            plan, "root-to", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
        ):
            assert False


@pytest.mark.asyncio
async def test_mismatched_detail_identity_rejected_live_and_retained(tmp_path, monkeypatch):
    row_office = make_synthetic_row(ProviderNumber="50001", ProviderAssociateNumber="000", State="WY")

    async def handler(method, url, _kwargs):
        if method == "GET":
            return _FakeResponse(
                200,
                body=b'{"DoctorLocateServiceResult": {}}',
                headers={"Set-Cookie": "ASP.NET_SessionId=s1"},
                content_type="text/html",
            )
        if "GetTableColumnData" in url:
            return _FakeResponse(200, _envelope({"findAProviderModel": {"ProviderDisclaimerMessage": ""}}))
        if "PopulateTableResult" in url:
            return _FakeResponse(200, _envelope({"recordsTotal": 1, "TableResult": [row_office]}))
        if "GetDoctorDetails" in url:
            wrong = make_synthetic_detail(ProviderNumber="50001", ProviderAssociateNumber="099")
            return _FakeResponse(200, _envelope(wrong))
        raise AssertionError(url)

    _install_fake_http(monkeypatch, handler)
    plan = _make_plan(tmp_path, jurisdictions=("WY",), sample_size=0)
    with pytest.raises(SourceProxyError, match="detail_identity_mismatch"):
        async with acquire_directory(
            plan, "root-id", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
        ):
            assert False

    db_path = tmp_path / "root-id" / "capture.sqlite3"
    key = canonical_json({"ProviderNumber": "50001", "ProviderAssociateNumber": "000"})
    wrong_raw = canonical_json(make_synthetic_detail(ProviderNumber="50001", ProviderAssociateNumber="099")).encode()
    with closing(sqlite3.connect(db_path)) as conn:
        cap = DavisVisionCapture(conn, canonical_json([davis_capture.ADAPTER_ID, plan.identity]), 100, is_fresh=False)
        cap.reserve("detail", key)
        cap.store("detail", key, wrong_raw)
        with pytest.raises(ValueError, match="detail_identity_mismatch"):
            await davis_capture._drain_detail_queue(cap, plan, AsyncMock(), AsyncMock(), AsyncMock())


def _filter_zip_recovery_handler(row_wy, state_calls, zip20_calls):
    async def handler(method, url, kwargs):
        if method == "GET":
            return _FakeResponse(
                200,
                body=b'{"DoctorLocateServiceResult": {}}',
                headers={"Set-Cookie": "ASP.NET_SessionId=s1"},
                content_type="text/html",
            )
        body = json.loads(kwargs["data"].decode("utf-8"))
        if "GetTableColumnData" in url:
            return _FakeResponse(200, _envelope({"findAProviderModel": {"ProviderDisclaimerMessage": ""}}))
        if "PopulateFilters" in url:
            return _FakeResponse(302, headers={"Location": "/members/InternalError/Index"})
        if "PopulateTableResult" in url:
            crit = body["RequestData"]
            if crit["State"] == "WY":
                state_calls[0] += 1
                if state_calls[0] == 1:
                    return _FakeResponse(200, _envelope({"recordsTotal": 99, "TableResult": [row_wy]}))
                if state_calls[0] == 2:
                    return _FakeResponse(200, _envelope({"recordsTotal": 1, "TableResult": [row_wy]}))
                return _FakeResponse(302, headers={"Location": "/members/InternalError/Index"})
            if crit["Miles"] == 20:
                zip20_calls[0] += 1
                return _FakeResponse(302, headers={"Location": "/members/InternalError/Index"})
            return _FakeResponse(200, _envelope({"recordsTotal": 1, "TableResult": [row_wy]}))
        if "GetDoctorDetails" in url:
            return _FakeResponse(200, _envelope(make_synthetic_detail(**body, ProviderNpiNumber=SYNTH_OFFICE_NPI)))
        raise AssertionError(url)

    return handler


@pytest.mark.asyncio
async def test_filter_error_retry_recovery_and_zip_resume_reuse(tmp_path, monkeypatch):
    """Cover filter->ZIP without failure poisoning, search retry before split, and superseded ZIP resume."""
    monkeypatch.setattr(davis_capture, "_load_zip_inventory_by_state", lambda: {"WY": (("82001", 41.1, -104.8),)})
    row_wy = make_synthetic_row(ProviderNumber="50001", ProviderAssociateNumber="000", State="WY")
    state_calls, zip20_calls = [0], [0]
    _install_fake_http(monkeypatch, _filter_zip_recovery_handler(row_wy, state_calls, zip20_calls))

    plan1 = _make_plan(tmp_path / "p1", jurisdictions=("WY",), sample_size=0)
    async with acquire_directory(
        plan1, "root-retry", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
    ) as (_cap, proof1):
        assert state_calls[0] == 2
        assert proof1["windows"]["split_windows"] == []

    plan2 = _make_plan(tmp_path / "p2", jurisdictions=("WY",), sample_size=0)
    async with acquire_directory(
        plan2, "root-zip", _make_binding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
    ) as (_cap2, proof2):
        assert proof2["windows"]["split_windows"] == ["state:WY"]
    prev_zip20 = zip20_calls[0]
    async with acquire_directory(
        plan2,
        "root-zip",
        _make_binding(),
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        require_retained=True,
    ) as (_cap3, proof3):
        assert proof3["unique_pairs"] == 1
    assert zip20_calls[0] == prev_zip20


@pytest.mark.asyncio
async def test_detail_worker_error_joins_siblings_and_drains_shielded_fetches(tmp_path):
    """Ensure failing detail batch cancels sibling tasks cleanly and drains pending_by_key."""
    plan = _make_plan(tmp_path, jurisdictions=("WY",), sample_size=0)
    with closing(sqlite3.connect(":memory:")) as conn:
        cap = DavisVisionCapture(conn, '["davis-vision-directory-json-v1","{}"]', 100, is_fresh=True)
        for anum in ("001", "002"):
            cap.record_provider_rows(
                [make_synthetic_row(ProviderNumber="50001", ProviderAssociateNumber=anum, State="WY")]
            )

        cancelled_flags = [False]

        async def fake_request(_kind, fields, **_kwargs):
            if fields["ProviderAssociateNumber"] == "001":
                await asyncio.sleep(0.01)
                raise SourceProxyError("boom")
            try:
                await asyncio.sleep(5.0)
            except asyncio.CancelledError:
                cancelled_flags[0] = True
                raise

        with pytest.raises(SourceProxyError, match="boom"):
            await davis_capture._drain_detail_queue(cap, plan, fake_request, AsyncMock(), AsyncMock())
        assert cancelled_flags[0] is True


@pytest.mark.asyncio
async def test_shielded_request_stays_registered_for_drain_after_waiter_cancel(tmp_path, monkeypatch):
    """Keep cancelled shielded request registered until its background fetch completes."""
    plan = _make_plan(tmp_path, jurisdictions=("WY",), sample_size=0)
    gate = asyncio.Event()
    finished_flags = [False]

    async def slow_fetch(*_args, **_kwargs):
        await gate.wait()
        finished_flags[0] = True
        return b"{}"

    with closing(sqlite3.connect(":memory:")) as conn:
        cap = DavisVisionCapture(conn, '["davis-vision-directory-json-v1","{}"]', 100, is_fresh=True)
        req = davis_capture.DavisVisionRequests(plan, cap, _make_binding(), AsyncMock(), AsyncMock(), SimpleNamespace())
        monkeypatch.setattr(req, "_fetch_and_store", slow_fetch)
        waiter = asyncio.create_task(req("columns", {"a": 1}))
        await asyncio.sleep(0.01)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        assert len(req.pending_by_key) == 1
        gate.set()
        await req.drain()
        assert finished_flags[0] is True
        assert req.pending_by_key == {}
