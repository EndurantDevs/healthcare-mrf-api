# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for TruAssure Dental capture, replay/retry reuse, off-plan checks, and Stage 2."""

import gzip
import json
import ssl
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import truassure_dental_directory_capture as capture_mod
from process.truassure_dental_directory_contract import TruAssureDentalDirectoryError
from process.truassure_dental_directory_planner import ZctaPoint


class _FakeContent:
    def __init__(self, body_bytes):
        self._body = body_bytes

    async def iter_chunked(self, size):
        for offset in range(0, len(self._body), size):
            yield self._body[offset : offset + size]


class _FakeResponse:
    def __init__(self, status, body_bytes, headers_by_name=None):
        self.status = status
        self.headers = headers_by_name or {}
        self.content = _FakeContent(body_bytes)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, responder):
        self._responder = responder
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append(("GET", url, kwargs.get("headers"), None))
        status, body, headers_by_name = self._responder("GET", url, kwargs.get("headers"), None)
        return _FakeResponse(status, body, headers_by_name)

    def post(self, url, **kwargs):
        body_bytes = kwargs.get("data")
        self.calls.append(("POST", url, kwargs.get("headers"), body_bytes))
        status, body, headers_by_name = self._responder("POST", url, kwargs.get("headers"), body_bytes)
        return _FakeResponse(status, body, headers_by_name)


class _FakeProxyBinding:
    def __init__(self):
        self.ssl_context = ssl.create_default_context()
        self.deferred = []

    def select(self, _url, _cursor, exclude_ids=frozenset()):
        return SimpleNamespace(
            proxy_id="proxy-1",
            request_options={"proxy": "http://127.0.0.1:8888", "ssl": self.ssl_context},
        )

    def defer(self, proxy_id, retry_not_before):
        assert isinstance(proxy_id, str) and proxy_id
        assert isinstance(retry_not_before, str) and retry_not_before.endswith("Z")
        self.deferred.append((proxy_id, retry_not_before))

    def cooldown_snapshot(self):
        return {"deferred": len(self.deferred)}


def _raw_location(facility_id, last_name, distance=1.0):
    return {
        "facilityID": facility_id,
        "firstName": "ALICE",
        "middleInitial": "M",
        "lastName": last_name,
        "suffix": "",
        "gender": "Female",
        "genderCode": "F",
        "businessName": "SYNTHETIC DENTAL",
        "addressOne": "100 OAK ST",
        "addressTwo": "",
        "city": "CHICAGO",
        "stateCode": "IL",
        "zip": "60601",
        "telephoneNumber": "3125550100",
        "latitude": 41.8853,
        "longitude": -87.6217,
        "distance": distance,
        "handicappedAccessible": "Y",
        "specialties": ["General Dentistry"],
        "products": [{"productType": "DenteMax", "acceptsNewPatient": True}],
    }


def _json_bytes(body_by_field, *, compress=False):
    encoded = json.dumps(body_by_field).encode("utf-8")
    if compress:
        return gzip.compress(encoded), {"Content-Encoding": "gzip"}
    return encoded, {}


@pytest.mark.asyncio
async def test_acquire_covers_zctas_passes_off_plan_and_reuses_on_retry(tmp_path):
    """Discover tenant, cover ZCTAs via POST with required headers, pass off-plan check, and reuse with 0 fetches."""
    row_a = _raw_location("FAC-1", "ADAMS", distance=0.8)
    row_b = _raw_location("FAC-2", "BAKER", distance=1.5)
    points = (
        ZctaPoint("60601", 41.8853, -87.6217, 1.0),
        ZctaPoint("60602", 41.8832, -87.6324, 1.0),
    )

    def _responder(method, url, headers_by_name, body_bytes):
        if method == "GET":
            body, resp_headers = _json_bytes({"keyspring.tenant.id": "TAIC"})
            return 200, body, resp_headers
        assert headers_by_name["tenantId"] == "TAIC"
        assert headers_by_name["clientId"] == "TAIC"
        assert headers_by_name["transactionId"]
        req_by_field = json.loads(body_bytes.decode("utf-8"))
        assert req_by_field["zipCode"] in {"60601", "60602"}
        body, resp_headers = _json_bytes(
            {
                "originatingLatitude": 41.8853,
                "originatingLongitude": -87.6217,
                "listOfLocations": [row_a, row_b],
            },
            compress=True,
        )
        return 200, body, resp_headers

    plan = capture_mod.load_plan(root=tmp_path / "artifacts", points=points, off_plan_zips=("60602",))
    session = _FakeSession(_responder)
    binding = _FakeProxyBinding()

    async with capture_mod.acquire_directory(
        plan,
        "root-run-1",
        binding,
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        http_session=session,
    ) as (capture, proof_by_field):
        assert capture.provider_row_count() == 2
        assert proof_by_field["zctas_queried"] == 1
        assert proof_by_field["off_plan_check"]["checked_zips"] == 1
        assert proof_by_field["off_plan_check"]["missing_row_count"] == 0
    assert len(session.calls) == 3  # cognito + 1 cover window + 1 off-plan check

    retry_session = _FakeSession(lambda *_args: pytest.fail("should_not_fetch_on_retained_retry"))
    async with capture_mod.acquire_directory(
        plan,
        "root-run-1",
        binding,
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        require_retained=True,
        http_session=retry_session,
    ) as (capture, proof_by_field):
        assert capture.provider_row_count() == 2
        assert proof_by_field["origin_requests"] == 0


@pytest.mark.asyncio
async def test_acquire_fails_closed_on_off_plan_missing_row(tmp_path):
    """Fail closed when an off-plan verification ZIP returns a clinician absent from the cover."""
    row_a = _raw_location("FAC-1", "ADAMS", distance=0.8)
    row_missing = _raw_location("FAC-99", "ZEBRA", distance=1.2)
    points = (ZctaPoint("60601", 41.8853, -87.6217, 1.0),)

    def _responder(method, _url, _headers, body_bytes):
        if method == "GET":
            body, resp_headers = _json_bytes({"keyspring.tenant.id": "TAIC"})
            return 200, body, resp_headers
        req_by_field = json.loads(body_bytes.decode("utf-8"))
        rows = [row_a, row_missing] if req_by_field["maximumDistance"] == "5" else [row_a]
        body, resp_headers = _json_bytes(
            {"originatingLatitude": 41.8853, "originatingLongitude": -87.6217, "listOfLocations": rows}
        )
        return 200, body, resp_headers

    plan = capture_mod.load_plan(root=tmp_path / "missing-artifacts", points=points, off_plan_zips=("60601",))
    with pytest.raises(TruAssureDentalDirectoryError, match="truassure_dental_off_plan_missing_rows"):
        async with capture_mod.acquire_directory(
            plan,
            "missing-root",
            _FakeProxyBinding(),
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=_FakeSession(_responder),
        ):
            pytest.fail("expected_off_plan_missing_row_error")


@pytest.mark.asyncio
async def test_prepare_capture_runs_nppes_resolution_and_stages_m5_resources(tmp_path, monkeypatch):
    """Run Stage 2 NPPES lookup and Plan-Net M5 normalization cleanly against a retained capture."""
    row_a = _raw_location("FAC-1", "ADAMS", distance=0.8)
    points = (ZctaPoint("60601", 41.8853, -87.6217, 1.0),)

    def _responder(method, _url, _headers, _body_bytes):
        if method == "GET":
            body, resp_headers = _json_bytes({"keyspring.tenant.id": "TAIC"})
            return 200, body, resp_headers
        body, resp_headers = _json_bytes(
            {"originatingLatitude": 41.8853, "originatingLongitude": -87.6217, "listOfLocations": [row_a]}
        )
        return 200, body, resp_headers

    async def _fake_load_ref(_directory, _candidates, _keys_by_office, _cancel_check):
        return SimpleNamespace()

    def _fake_resolve(candidates, _keys_by_office, _reference_index):
        assert candidates[0]["gender"] == "F"
        return [(candidates[0]["ain"], "1234567893", "nppes_exact")]

    monkeypatch.setattr(capture_mod, "load_reference_index_from_db", _fake_load_ref)
    monkeypatch.setattr(capture_mod, "resolve_rows_from_reference_index", _fake_resolve)

    plan = capture_mod.load_plan(root=tmp_path / "stage2-artifacts", points=points, off_plan_zips=())
    progress = AsyncMock()
    async with capture_mod.acquire_directory(
        plan,
        "stage2-root",
        _FakeProxyBinding(),
        cancel_check=AsyncMock(),
        progress=progress,
        pause=AsyncMock(),
        http_session=_FakeSession(_responder),
    ) as (capture, proof_by_field):
        await capture_mod.prepare_capture(
            SimpleNamespace(), capture, proof_by_field, progress=progress, cancel_check=AsyncMock()
        )
        assert capture.has_npi_resolutions() and capture.has_resource_blocks()
        assert proof_by_field["npi_resolution_by_tier"] == {"nppes_exact": 1}
        assert proof_by_field["resource_counts"]["Practitioner"] == 1
        assert proof_by_field["resource_counts"]["PractitionerRole"] == 1


@pytest.mark.asyncio
async def test_proxy_deferral_uses_real_source_proxy_binding(monkeypatch):
    """Defer transient proxy failures using the exact SourceProxyBinding(proxy_id, iso_z) contract."""
    from process.ext import source_http_proxy as proxy
    from process.truassure_dental_directory_contract import ENDPOINT_SCOPE, SOURCE_ID
    from process.truassure_dental_directory_http import TruAssureDentalHTTP

    policy_by_field = {
        "version": 1,
        "revision": "policy-1",
        "sources": [{"source_id": SOURCE_ID, "endpoint_scope": ENDPOINT_SCOPE, "use_proxy": True}],
    }
    pool_by_field = {
        "version": 1,
        "revision": "pool-1",
        "proxies": [
            {"id": f"route-{suffix}", "url": f"https://synthetic-user:synthetic-password@proxy.example:{port}"}
            for suffix, port in (("a", 8401), ("b", 8402))
        ],
    }
    monkeypatch.setenv(proxy.POLICY_ENV, json.dumps(policy_by_field))
    monkeypatch.setenv(proxy.POOL_ENV, json.dumps(pool_by_field))
    binding = proxy.SourceProxyConfig.from_environment().bind(SOURCE_ID, ENDPOINT_SCOPE)

    attempts = [0]

    def _responder(method, _url, _headers, _body_bytes):
        if method == "GET":
            body, resp_headers = _json_bytes({"keyspring.tenant.id": "TAIC"})
            return 200, body, resp_headers
        attempts[0] += 1
        if attempts[0] == 1:
            body, resp_headers = _json_bytes({"error": "temporary"})
            return 503, body, resp_headers
        body, resp_headers = _json_bytes(
            {
                "originatingLatitude": 41.8853,
                "originatingLongitude": -87.6217,
                "listOfLocations": [_raw_location("FAC-1", "ADAMS", distance=0.8)],
            }
        )
        return 200, body, resp_headers

    client = TruAssureDentalHTTP(
        _FakeSession(_responder),
        binding,
        pause=AsyncMock(),
        sleep=AsyncMock(),
        cancel_check=AsyncMock(),
    )
    tenant_id, _sha = await client.fetch_tenant_id()
    assert tenant_id == "TAIC"
    response, _raw, _sha2 = await client.fetch_dentist_locations("60601", 25)
    assert len(response.entries) == 1
    assert attempts[0] == 2
    assert client.proxy_deferrals == 1
    cooldowns = binding.cooldown_snapshot()["cooldowns"]
    assert len(cooldowns) == 1
    assert cooldowns[0]["proxy_id"] in {"route-a", "route-b"}
    assert cooldowns[0]["retry_not_before"].endswith("Z")
