# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise Superior Vision plan validation, adaptive window splitting, holds, and Stage 2 prepare."""

import asyncio
import json
import ssl
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import superior_vision_directory_capture as cap_mod
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.superior_vision_directory_store import NETWORK_CODES


def _write_plan(tmp_path, overrides=None):
    plan_path = tmp_path / "plan.json"
    plan_by_field = {
        "version": 1,
        "requests_per_second": 10.0,
        "max_requests_per_second": 20.0,
        "max_concurrency": 2,
        "networks": ["S", "SVBV"],
        "jurisdictions": ["WY"],
        "max_origin_requests": 500,
        "off_plan_zip_sample_size": 2,
    }
    if overrides:
        plan_by_field.update(overrides)
    plan_path.write_text(json.dumps(plan_by_field), encoding="utf-8")
    return plan_path


def _office_entry(office_id, *, state="WY", city="CHEYENNE", zip_code="82001", provider_id=500):
    return {
        "Office": {
            "OfficeId": office_id,
            "OfficeName": f"Vision Office {office_id}",
            "Address1": f"{office_id} Main St",
            "Address2": None,
            "City": city,
            "State": state,
            "Zip": zip_code,
            "County": "LARAMIE",
            "ContactPhone": "3075550100",
            "ContactExt": None,
            "LATITUDE": 41.14,
            "LONGITUDE": -104.82,
            "WheelchairAccess": "Y",
            "Services": [{"Code": "REX", "Name": "Routine Exam"}],
            "OfficeHours": [],
        },
        "Providers": [
            {
                "ProviderId": provider_id,
                "ProviderFirstName": "Alice",
                "ProviderLastName": f"Optom{provider_id}",
                "ProviderType": "OD",
                "ShowInWebDirectory": "Y",
                "ProviderSpecialtyPrimary": "Optometrist",
                "ProviderSex": "F",
                "LanguagesSpoken": ["English"],
                "PrimaryLicenseNumber": "LIC1",
            }
        ],
    }


class _FakeRoute:
    def __init__(self, proxy_id):
        self.proxy_id = proxy_id
        ctx = ssl.create_default_context()
        self.request_options = {"proxy": "https://proxy.example:8443", "proxy_auth": object(), "ssl": ctx}


class _FakeBinding:
    def __init__(self, count=3):
        self.routes = [_FakeRoute(f"p{idx}") for idx in range(count)]
        self.deferred = []
        self._idx = 0

    def select_random_https(self, _url, exclude_ids=frozenset()):
        for route in self.routes:
            if route.proxy_id not in exclude_ids:
                return route
        raise SourceProxyUnavailable(None)

    def defer(self, proxy_id, boundary):
        self.deferred.append((proxy_id, boundary))

    def cooldown_snapshot(self):
        return {"cooldowns": [{"proxy_id": pid, "retry_not_before": str(b)} for pid, b in self.deferred]}


class _FakeResponse:
    def __init__(self, status, body_obj, headers=None, content_type="application/json"):
        self.status = status
        self._raw = body_obj if isinstance(body_obj, bytes) else json.dumps(body_obj).encode("utf-8")
        self.headers = headers or {}
        self.content_type = content_type
        self.content_length = len(self._raw)
        self.content = self

    async def iter_chunked(self, _size):
        yield self._raw

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, handler):
        self.handler = handler

    def get(self, url, *, params=None, **_kw):
        return self.handler("GET", url, params)

    def post(self, url, *, data=None, **_kw):
        return self.handler("POST", url, json.loads(data.decode("utf-8")))

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


def test_load_plan_defaults_and_validation(tmp_path):
    default_path = tmp_path / "default.json"
    default_path.write_text(
        json.dumps(
            {
                "version": 1,
                "requests_per_second": 2.0,
                "max_requests_per_second": 5.0,
                "max_concurrency": 4,
            }
        ),
        encoding="utf-8",
    )
    plan = cap_mod.load_plan(default_path, tmp_path / "artifacts")
    assert plan.networks == NETWORK_CODES
    assert len(plan.jurisdictions) == 56
    assert plan.off_plan_zip_sample_size == 60

    for bad_overrides, match in [
        ({"version": 2}, "version_invalid"),
        ({"networks": ["INVALID"]}, "networks_invalid"),
        ({"networks": ["S", "S"]}, "networks_duplicate"),
        ({"jurisdictions": ["ZZ"]}, "jurisdictions_invalid"),
        ({"jurisdictions": ["WY", "WY"]}, "jurisdictions_duplicate"),
        ({"requests_per_second": 10.0, "max_requests_per_second": 5.0}, "rate_invalid"),
        ({"max_concurrency": 0}, "concurrency_invalid"),
        ({"max_origin_requests": 1}, "budget_invalid"),
        ({"off_plan_zip_sample_size": 999}, "sample_size_invalid"),
        ({"unexpected": True}, "plan_invalid"),
    ]:
        with pytest.raises(ValueError, match=match):
            cap_mod.load_plan(_write_plan(tmp_path, bad_overrides), tmp_path / "artifacts")


def _make_split_handler(calls):
    def handler(method, url, body):
        calls.append((method, url, body))
        if method == "GET":
            return _FakeResponse(
                200,
                {
                    "success": True,
                    "data": [
                        {"city": "CHEYENNE", "county": "LARAMIE"},
                        {"city": "BURNS", "county": "LARAMIE"},
                        {"city": "LARAMIE", "county": "ALBANY"},
                    ],
                },
            )
        if body["Network"] == "SVBV":
            return _FakeResponse(200, {"success": True, "providers": [_office_entry(101, provider_id=601)]})
        if body["State"] == "WY" and not body["County"] and not body["City"]:
            return _FakeResponse(200, {"success": True, "providers": [_office_entry(101), _office_entry(102)]})
        if body["County"] == "ALBANY":
            albany_office = _office_entry(103, city="LARAMIE", zip_code="82070", provider_id=603)
            return _FakeResponse(200, {"success": True, "providers": [albany_office]})
        if body["County"] == "LARAMIE" and not body["City"]:
            return _FakeResponse(200, {"success": True, "providers": [_office_entry(101), _office_entry(102)]})
        if body["City"] == "CHEYENNE":
            return _FakeResponse(200, {"success": True, "providers": [_office_entry(101, provider_id=601)]})
        if body["City"] == "BURNS":
            burns_office = _office_entry(102, city="BURNS", provider_id=602)
            return _FakeResponse(200, {"success": True, "providers": [burns_office]})
        if body["ZipCode"]:
            return _FakeResponse(200, {"success": True, "providers": [_office_entry(101, provider_id=601)]})
        return _FakeResponse(200, {"success": True, "providers": []})

    return handler


@pytest.mark.asyncio
async def test_acquire_splits_capped_windows_and_reuses_retained(tmp_path, monkeypatch):
    """Split capped state and county windows into cities and reuse retained artifacts on retry."""
    plan = cap_mod.load_plan(
        _write_plan(tmp_path, {"networks": ["S", "SVBV"], "jurisdictions": ["WY"], "off_plan_zip_sample_size": 1}),
        tmp_path / "artifacts",
    )
    monkeypatch.setattr(cap_mod, "_MAX_OFFICES_PER_WINDOW", 2)
    monkeypatch.setattr(
        cap_mod,
        "_load_zip_inventory_by_state",
        lambda: {"WY": (("82001", "CHEYENNE", 41.14, -104.82), ("82070", "LARAMIE", 41.31, -105.59))},
    )
    calls = []
    monkeypatch.setattr(cap_mod.aiohttp, "ClientSession", lambda **_kw: _FakeSession(_make_split_handler(calls)))
    binding = _FakeBinding()
    progress, pause, cancel = AsyncMock(), AsyncMock(), AsyncMock()

    async with cap_mod.acquire_directory(
        plan, "root_1", binding, cancel_check=cancel, progress=progress, pause=pause
    ) as (capture, proof):
        assert proof["split_states"] == ["WY"]
        assert proof["off_plan_check"] == {"checked_zips": 1, "missing_offices": []}
        assert capture.office_networks_map() == {"101": ("S", "SVBV"), "102": ("S",), "103": ("S",)}
        await cap_mod.prepare_capture(
            SimpleNamespace(db=None, _schema=lambda: "mrf"), capture, proof, progress=progress, cancel_check=cancel
        )
        assert proof["resource_counts"]["Location"] == 3
        assert proof["resource_counts"]["Organization"] == 5

    first_call_count = len(calls)
    wy_state_s_calls = [
        body
        for method, _u, body in calls
        if method == "POST" and body["Network"] == "S" and body["State"] == "WY" and not body["County"]
    ]
    assert len(wy_state_s_calls) == 1
    async with cap_mod.acquire_directory(
        plan, "root_1", binding, cancel_check=cancel, progress=progress, pause=pause, require_retained=True
    ) as (capture2, proof2):
        await cap_mod.prepare_capture(
            SimpleNamespace(db=None, _schema=lambda: "mrf"), capture2, proof2, progress=progress, cancel_check=cancel
        )
        assert proof2["resource_counts"]["Location"] == 3
    assert len(calls) == first_call_count


@pytest.mark.asyncio
async def test_acquire_off_plan_check_rejects_missing_office(tmp_path, monkeypatch):
    plan = cap_mod.load_plan(
        _write_plan(tmp_path, {"networks": ["S"], "jurisdictions": ["WY"], "off_plan_zip_sample_size": 1}),
        tmp_path / "artifacts",
    )
    monkeypatch.setattr(
        cap_mod,
        "_load_zip_inventory_by_state",
        lambda: {"WY": (("82001", "CHEYENNE", 41.14, -104.82),)},
    )

    def handler(_method, _url, body):
        if body["State"] == "WY":
            return _FakeResponse(200, {"success": True, "providers": [_office_entry(101)]})
        return _FakeResponse(200, {"success": True, "providers": [_office_entry(101), _office_entry(999)]})

    monkeypatch.setattr(cap_mod.aiohttp, "ClientSession", lambda **_kw: _FakeSession(handler))
    with pytest.raises(ValueError, match="off_plan_missing_offices:S:82001"):
        async with cap_mod.acquire_directory(
            plan, "root_missing", _FakeBinding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
        ):
            pytest.fail("expected off-plan check failure")


@pytest.mark.asyncio
async def test_acquire_honors_publisher_403_and_429_holds_immediately(tmp_path, monkeypatch):
    for status_code, headers, expected_exc in [
        (403, {}, SourceProxyError),
        (429, {"Retry-After": "120"}, SourceProxyUnavailable),
    ]:
        plan = cap_mod.load_plan(
            _write_plan(tmp_path, {"networks": ["S"], "jurisdictions": ["WY", "RI"], "off_plan_zip_sample_size": 0}),
            tmp_path / f"artifacts_{status_code}",
        )
        attempts = []

        def handler(_method, _url, _body, code=status_code, hdrs=headers, seen=attempts):
            seen.append(code)
            return _FakeResponse(code, {"error": "blocked"}, headers=hdrs)

        monkeypatch.setattr(cap_mod.aiohttp, "ClientSession", lambda **_kw: _FakeSession(handler))
        pause = AsyncMock()
        with pytest.raises(expected_exc):
            async with cap_mod.acquire_directory(
                plan, f"root_{status_code}", _FakeBinding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=pause
            ):
                pytest.fail("expected publisher hold failure")
        assert len(attempts) == 1
        assert pause.await_count >= 1


@pytest.mark.asyncio
async def test_acquire_records_gap_when_zip_fallback_capped(tmp_path, monkeypatch):
    plan = cap_mod.load_plan(
        _write_plan(tmp_path, {"networks": ["S"], "jurisdictions": ["WY"], "off_plan_zip_sample_size": 0}),
        tmp_path / "artifacts_gap",
    )
    monkeypatch.setattr(cap_mod, "_MAX_OFFICES_PER_WINDOW", 2)
    monkeypatch.setattr(
        cap_mod,
        "_load_zip_inventory_by_state",
        lambda: {"WY": (("82001", "CHEYENNE", 41.14, -104.82),)},
    )

    def handler(method, _url, _body):
        if method == "GET":
            return _FakeResponse(200, b"<html>not json</html>", content_type="text/html")
        return _FakeResponse(200, {"success": True, "providers": [_office_entry(101), _office_entry(102)]})

    monkeypatch.setattr(cap_mod.aiohttp, "ClientSession", lambda **_kw: _FakeSession(handler))
    with pytest.raises(ValueError, match="coverage_incomplete"):
        async with cap_mod.acquire_directory(
            plan, "root_gap", _FakeBinding(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
        ):
            pytest.fail("expected coverage gap failure")


@pytest.mark.asyncio
async def test_acquire_splits_fast_on_timeout_and_fans_out_concurrently(tmp_path, monkeypatch):
    """Bound retries on splittable timeouts and run independent state windows concurrently."""
    plan = cap_mod.load_plan(
        _write_plan(
            tmp_path,
            {
                "requests_per_second": 25.0,
                "max_requests_per_second": 25.0,
                "max_concurrency": 3,
                "networks": ["S"],
                "jurisdictions": ["WY", "RI", "DC"],
                "off_plan_zip_sample_size": 0,
            },
        ),
        tmp_path / "artifacts_fast",
    )
    counts_by_metric = {"active": 0, "peak": 0, "wy_state_calls": 0}
    orig_sleep = asyncio.sleep

    async def _fast_sleep(delay):
        await orig_sleep(min(delay, 0.005))

    monkeypatch.setattr(cap_mod.asyncio, "sleep", _fast_sleep)

    class _SlowResponse(_FakeResponse):
        async def __aenter__(self):
            counts_by_metric["active"] += 1
            counts_by_metric["peak"] = max(counts_by_metric["peak"], counts_by_metric["active"])
            await orig_sleep(0.09)
            counts_by_metric["active"] -= 1
            return self

    class _TimeoutResponse:
        async def __aenter__(self):
            raise TimeoutError("simulated_state_timeout")

        async def __aexit__(self, *_exc):
            return False

    def handler(method, _url, body):
        if method == "GET":
            return _FakeResponse(200, {"success": True, "data": [{"city": "CHEYENNE", "county": "LARAMIE"}]})
        if body["State"] == "WY" and not body["County"]:
            counts_by_metric["wy_state_calls"] += 1
            return _TimeoutResponse()
        state = body["State"]
        office_id = ord(state[0]) * 100 + ord(state[1])
        return _SlowResponse(200, {"success": True, "providers": [_office_entry(office_id, state=state)]})

    monkeypatch.setattr(cap_mod.aiohttp, "ClientSession", lambda **_kw: _FakeSession(handler))
    async with cap_mod.acquire_directory(
        plan, "root_fast", _FakeBinding(count=4), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
    ) as (capture, proof):
        assert proof["split_states"] == ["WY"]
        assert counts_by_metric["wy_state_calls"] == cap_mod._SPLITTABLE_MAX_ATTEMPTS
        assert counts_by_metric["peak"] >= 2
        assert capture.progress()["captured_offices"] == 3
