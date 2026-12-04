# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Canopy Insurance Dental capture, boundary reconciliation, retry reuse, and Stage 2."""

import gzip
import json
import ssl
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlparse

import pytest

from process import canopy_dental_directory_capture as capture_mod
from process.canopy_dental_directory_contract import CanopyDentalDirectoryError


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
        self.urls = []

    def get(self, url, **_kwargs):
        self.urls.append(url)
        status, body, headers_by_name = self._responder(url)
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


def _raw_row(addr_id, provider_name, zip_code="78701", network="DenteMax Plus", raw_npi="DMLN00010001"):
    return {
        "ProviderId": addr_id,
        "ProviderType": 1,
        "ProviderAddressId": addr_id,
        "LocationId": 500,
        "NPI": raw_npi,
        "ProviderName": provider_name,
        "Specialty": "General Dentistry",
        "PracticeName": "SYNTHETIC DENTAL",
        "AddressLine1": "100 OAK ST",
        "AddressLine2": "",
        "City": "AUSTIN",
        "County": "TRAVIS",
        "State": "TX",
        "ZipCode": zip_code,
        "PhoneNumber": "5125550100",
        "FaxNumber": "",
        "Latitude": 30.2672,
        "Longitude": -97.7431,
        "Distance": 0.5,
        "Network": network,
    }


def _json_bytes(payload_by_field, *, compress=False):
    encoded = json.dumps(payload_by_field).encode("utf-8")
    if compress:
        return gzip.compress(encoded), {"Content-Encoding": "gzip"}
    return encoded, {}


def _search_envelope(page_number, per_page, total_pages, total_records, rows, *, compress=False):
    return _json_bytes(
        {
            "ProviderSearchResults": {
                "PageNumber": page_number,
                "RecordsPerPage": per_page,
                "TotalPages": total_pages,
                "TotalRecords": total_records,
                "Results": rows,
            }
        },
        compress=compress,
    )


def _boundary_tie_responder(row_a, row_b1, row_b2, row_b3):
    def _responder(url):
        parsed = urlparse(url)
        if parsed.path.endswith("/filters"):
            body, headers_by_name = _json_bytes({"SpecialtyOptions": [{"Name": "General Dentistry"}]})
            return 200, body, headers_by_name
        params_by_key = {key: vals[0] for key, vals in parse_qs(parsed.query).items()}
        if "Search" in params_by_key:
            assert params_by_key["Search"] == "BAKER, BETH"
            body, headers_by_name = _search_envelope(1, 500, 1, 3, [row_b1, row_b2, row_b3])
            return 200, body, headers_by_name
        if "ZipCode" in params_by_key:
            body, headers_by_name = _search_envelope(1, 500, 1, 2, [row_a, row_b3])
            return 200, body, headers_by_name
        page_num = int(params_by_key["PageNumber"])
        rows_for_page = [row_a, row_b1] if page_num == 1 else [row_b1, row_b2]
        body, headers_by_name = _search_envelope(page_num, 2, 2, 4, rows_for_page, compress=(page_num == 2))
        return 200, body, headers_by_name

    return _responder


@pytest.mark.asyncio
async def test_acquire_reconciles_boundary_ties_verifies_off_plan_and_reuses_on_retry(tmp_path):
    """Recover a row dropped by non-deterministic boundary sort, pass off-plan check, and reuse with 0 fetches."""
    row_a = _raw_row("11111111-1111-1111-1111-111111111111", "ADAMS, ALEX DDS")
    row_b1 = _raw_row("22222222-2222-2222-2222-222222222222", "BAKER, BETH DDS")
    row_b2 = _raw_row("33333333-3333-3333-3333-333333333333", "BAKER, BETH DDS")
    row_b3 = _raw_row("44444444-4444-4444-4444-444444444444", "BAKER, BETH DDS")

    plan_override = tmp_path / "plan.json"
    plan_override.write_text(json.dumps({"page_size": 2, "max_concurrency": 2}), encoding="utf-8")
    plan = capture_mod.load_plan(plan_override, root=tmp_path / "artifacts", off_plan_zips=("78701",))
    session = _FakeSession(_boundary_tie_responder(row_a, row_b1, row_b2, row_b3))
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
        assert capture.provider_row_count() == 4
        assert proof_by_field["boundary_terms_reconciled"] == 1
        assert proof_by_field["off_plan_check"]["checked_zips"] == 1
        assert proof_by_field["off_plan_check"]["missing_row_count"] == 0
    assert len(session.urls) == 5

    retry_session = _FakeSession(lambda _url: pytest.fail("should_not_fetch_on_retained_retry"))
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
        assert capture.provider_row_count() == 4
        assert proof_by_field["origin_requests"] == 0


@pytest.mark.asyncio
async def test_acquire_fails_closed_on_snapshot_drift(tmp_path):
    """Fail closed when TotalRecords drifts between global pages."""
    row_a = _raw_row("11111111-1111-1111-1111-111111111111", "ADAMS, ALEX DDS")
    row_b = _raw_row("22222222-2222-2222-2222-222222222222", "CARTER, CHRIS DDS")

    def _drift_responder(url):
        if urlparse(url).path.endswith("/filters"):
            body, headers_by_name = _json_bytes({"SpecialtyOptions": [{"Name": "General Dentistry"}]})
            return 200, body, headers_by_name
        page_num = int(parse_qs(urlparse(url).query)["PageNumber"][0])
        body, headers_by_name = _search_envelope(
            page_num, 1, 2, 2 if page_num == 1 else 3, [row_a if page_num == 1 else row_b]
        )
        return 200, body, headers_by_name

    plan_override = tmp_path / "drift-plan.json"
    plan_override.write_text(json.dumps({"page_size": 1, "max_concurrency": 1}), encoding="utf-8")
    plan = capture_mod.load_plan(plan_override, root=tmp_path / "drift-artifacts", off_plan_zips=("78701",))
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_snapshot_drifted"):
        async with capture_mod.acquire_directory(
            plan,
            "drift-root",
            _FakeProxyBinding(),
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=_FakeSession(_drift_responder),
        ):
            pytest.fail("expected_snapshot_drift_error")


@pytest.mark.asyncio
async def test_acquire_fails_closed_on_off_plan_missing_row(tmp_path):
    """Fail closed when an independent ZIP probe exposes a row missing from global capture."""
    row_a = _raw_row("11111111-1111-1111-1111-111111111111", "ADAMS, ALEX DDS")
    row_missing = _raw_row("99999999-9999-9999-9999-999999999999", "ZEBRA, ZOE DDS")

    def _missing_off_plan_responder(url):
        parsed = urlparse(url)
        if parsed.path.endswith("/filters"):
            body, headers_by_name = _json_bytes({"SpecialtyOptions": [{"Name": "General Dentistry"}]})
            return 200, body, headers_by_name
        if "ZipCode" in parse_qs(parsed.query):
            body, headers_by_name = _search_envelope(1, 500, 1, 2, [row_a, row_missing])
            return 200, body, headers_by_name
        body, headers_by_name = _search_envelope(1, 10, 1, 1, [row_a])
        return 200, body, headers_by_name

    off_plan_override = tmp_path / "offplan.json"
    off_plan_override.write_text(json.dumps({"page_size": 10, "max_concurrency": 1}), encoding="utf-8")
    off_plan = capture_mod.load_plan(off_plan_override, root=tmp_path / "offplan-artifacts", off_plan_zips=("78701",))
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_off_plan_missing_rows"):
        async with capture_mod.acquire_directory(
            off_plan,
            "offplan-root",
            _FakeProxyBinding(),
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=_FakeSession(_missing_off_plan_responder),
        ):
            pytest.fail("expected_off_plan_missing_row_error")


@pytest.mark.asyncio
async def test_acquire_off_plan_paginates_and_catches_missing_row_on_later_page(tmp_path):
    """Paginate multi-page ZIP probes and fail closed if a missing row appears after page 1."""
    row_a = _raw_row("11111111-1111-1111-1111-111111111111", "ADAMS, ALEX DDS")
    row_missing = _raw_row("99999999-9999-9999-9999-999999999999", "ZEBRA, ZOE DDS")

    def _multipage_off_plan_responder(url):
        parsed = urlparse(url)
        if parsed.path.endswith("/filters"):
            body, headers_by_name = _json_bytes({"SpecialtyOptions": [{"Name": "General Dentistry"}]})
            return 200, body, headers_by_name
        params_by_key = {key: vals[0] for key, vals in parse_qs(parsed.query).items()}
        if "ZipCode" in params_by_key:
            page_num = int(params_by_key["PageNumber"])
            rows = [row_a] if page_num == 1 else [row_missing]
            body, headers_by_name = _search_envelope(page_num, 500, 2, 2, rows)
            return 200, body, headers_by_name
        body, headers_by_name = _search_envelope(1, 10, 1, 1, [row_a])
        return 200, body, headers_by_name

    override_path = tmp_path / "multipage.json"
    override_path.write_text(json.dumps({"page_size": 10, "max_concurrency": 1}), encoding="utf-8")
    plan = capture_mod.load_plan(override_path, root=tmp_path / "multipage-artifacts", off_plan_zips=("78701",))
    session = _FakeSession(_multipage_off_plan_responder)
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_off_plan_missing_rows"):
        async with capture_mod.acquire_directory(
            plan,
            "multipage-root",
            _FakeProxyBinding(),
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=session,
        ):
            pytest.fail("expected_multipage_off_plan_missing_row_error")
    assert any("ZipCode=78701" in url and "PageNumber=2" in url for url in session.urls)


@pytest.mark.asyncio
async def test_prepare_capture_runs_nppes_resolution_and_stages_m5_resources(tmp_path, monkeypatch):
    """Run Stage 2 NPPES lookup and M5 normalization cleanly against a retained SQLite capture."""
    row_a = _raw_row("11111111-1111-1111-1111-111111111111", "ADAMS, ALEX DDS")

    def _responder(url):
        if urlparse(url).path.endswith("/filters"):
            body, headers_by_name = _json_bytes({"SpecialtyOptions": [{"Name": "General Dentistry"}]})
            return 200, body, headers_by_name
        body, headers_by_name = _json_bytes(
            {
                "ProviderSearchResults": {
                    "PageNumber": 1,
                    "RecordsPerPage": 10,
                    "TotalPages": 1,
                    "TotalRecords": 1,
                    "Results": [row_a],
                }
            }
        )
        return 200, body, headers_by_name

    async def _fake_load_ref(_directory, _candidates, _keys_by_office, _cancel_check):
        return SimpleNamespace()

    def _fake_resolve(candidates, _keys_by_office, _reference_index):
        return [(candidates[0]["ain"], "1234567893", "nppes_exact")]

    monkeypatch.setattr(capture_mod, "load_reference_index_from_db", _fake_load_ref)
    monkeypatch.setattr(capture_mod, "resolve_rows_from_reference_index", _fake_resolve)

    plan_override = tmp_path / "stage2.json"
    plan_override.write_text(json.dumps({"page_size": 10, "max_concurrency": 1}), encoding="utf-8")
    plan = capture_mod.load_plan(plan_override, root=tmp_path / "stage2-artifacts", off_plan_zips=())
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
        assert capture.has_npi_resolutions()
        assert capture.has_resource_blocks()
        assert proof_by_field["npi_resolution_by_tier"] == {"nppes_exact": 1}
        assert proof_by_field["resource_counts"]["Practitioner"] == 1
        assert proof_by_field["resource_counts"]["PractitionerRole"] == 1


@pytest.mark.asyncio
async def test_proxy_deferral_uses_real_source_proxy_binding(monkeypatch):
    """Defer transient proxy failures using the exact SourceProxyBinding(proxy_id, iso_z) contract."""
    from process.canopy_dental_directory_contract import ENDPOINT_SCOPE, SOURCE_ID
    from process.canopy_dental_directory_http import CanopyDentalHTTP
    from process.ext import source_http_proxy as proxy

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

    def _responder(_url):
        attempts[0] += 1
        if attempts[0] == 1:
            body, headers_by_name = _json_bytes({"error": "temporary"})
            return 503, body, headers_by_name
        body, headers_by_name = _json_bytes({"SpecialtyOptions": [{"Name": "General Dentistry"}]})
        return 200, body, headers_by_name

    client = CanopyDentalHTTP(
        _FakeSession(_responder),
        binding,
        pause=AsyncMock(),
        sleep=AsyncMock(),
        cancel_check=AsyncMock(),
    )
    specialties, _sha = await client.fetch_filters()
    assert specialties == ("General Dentistry",)
    assert attempts[0] == 2
    assert client.proxy_deferrals == 1
    cooldowns = binding.cooldown_snapshot()["cooldowns"]
    assert len(cooldowns) == 1
    assert cooldowns[0]["proxy_id"] in {"route-a", "route-b"}
    assert cooldowns[0]["retry_not_before"].endswith("Z")


def _offset_window_responder(all_rows):
    row_a, row_b1, _row_b2, row_b3 = all_rows

    def _responder(url):
        parsed = urlparse(url)
        if parsed.path.endswith("/filters"):
            body, headers_by_name = _json_bytes({"SpecialtyOptions": [{"Name": "General Dentistry"}]})
            return 200, body, headers_by_name
        params_by_key = {key: vals[0] for key, vals in parse_qs(parsed.query).items()}
        if "Search" in params_by_key or "ZipCode" in params_by_key:
            body, headers_by_name = _search_envelope(0, int(params_by_key["ResultsPerPage"]), 0, 0, [])
            return 200, body, headers_by_name
        page_num = int(params_by_key["PageNumber"])
        per_page = int(params_by_key["ResultsPerPage"])
        if per_page == 2:
            rows = [row_a, row_b1] if page_num == 1 else [row_b1, row_b3]
            body, headers_by_name = _search_envelope(page_num, 2, 2, 4, rows)
            return 200, body, headers_by_name
        start = (page_num - 1) * per_page
        sliced = all_rows[start : start + per_page]
        total_pages = (len(all_rows) + per_page - 1) // per_page
        body, headers_by_name = _search_envelope(page_num, per_page, total_pages, len(all_rows), sliced)
        return 200, body, headers_by_name

    return _responder


@pytest.mark.asyncio
async def test_zero_result_boundary_search_falls_back_to_offset_window(tmp_path):
    """Recover boundary rows via shifted global window when Search= returns PageNumber=0, and allow empty ZIP probes."""
    all_rows = [
        _raw_row("11111111-1111-1111-1111-111111111111", "ADAMS, ALEX DDS"),
        _raw_row("22222222-2222-2222-2222-222222222222", "DE LA, PAT DDS"),
        _raw_row("33333333-3333-3333-3333-333333333333", "DE LA, PAT DDS"),
        _raw_row("44444444-4444-4444-4444-444444444444", "DE LA, PAT DDS"),
    ]
    responder = _offset_window_responder(all_rows)

    plan_override = tmp_path / "offset-plan.json"
    plan_override.write_text(json.dumps({"page_size": 2, "boundary_page_size": 10, "max_concurrency": 1}))
    plan = capture_mod.load_plan(plan_override, root=tmp_path / "artifacts", off_plan_zips=("99999",))
    session = _FakeSession(responder)
    async with capture_mod.acquire_directory(
        plan,
        "offset-root",
        _FakeProxyBinding(),
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        http_session=session,
    ) as (capture, proof_by_field):
        assert capture.provider_row_count() == 4
        assert proof_by_field["proven_upstream_duplicates"] == 0
        assert proof_by_field["off_plan_check"]["checked_zips"] == 1
        assert proof_by_field["off_plan_check"]["missing_row_count"] == 0
    expected_alt_page, expected_alt_size = capture_mod._boundary_offset_window(1, 2)
    assert any(
        f"ResultsPerPage={expected_alt_size}" in url and f"PageNumber={expected_alt_page}" in url
        for url in session.urls
    )

    retry_session = _FakeSession(responder)
    async with capture_mod.acquire_directory(
        plan,
        "offset-root",
        _FakeProxyBinding(),
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        require_retained=True,
        http_session=retry_session,
    ) as (capture, _proof):
        assert capture.provider_row_count() == 4
    assert retry_session.urls == []


@pytest.mark.asyncio
async def test_proven_within_page_upstream_duplicates_do_not_fail_completeness_check(tmp_path):
    """Account for exact duplicate ProviderAddressId rows emitted within a single Canopy page."""
    row_a = _raw_row("11111111-1111-1111-1111-111111111111", "ADAMS, ALEX DDS", network="Dentanet")
    row_b = _raw_row("22222222-2222-2222-2222-222222222222", "BAKER, BLAIR DDS", network="DenteMax Plus")

    def _responder(url):
        if urlparse(url).path.endswith("/filters"):
            body, headers_by_name = _json_bytes({"SpecialtyOptions": [{"Name": "General Dentistry"}]})
            return 200, body, headers_by_name
        body, headers_by_name = _search_envelope(1, 10, 1, 3, [row_a, row_a, row_b])
        return 200, body, headers_by_name

    plan_override = tmp_path / "dup-plan.json"
    plan_override.write_text(json.dumps({"page_size": 10, "boundary_page_size": 10, "max_concurrency": 1}))
    plan = capture_mod.load_plan(plan_override, root=tmp_path / "artifacts", off_plan_zips=())
    async with capture_mod.acquire_directory(
        plan,
        "dup-root",
        _FakeProxyBinding(),
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        http_session=_FakeSession(_responder),
    ) as (capture, proof_by_field):
        assert capture.provider_row_count() == 2
        assert proof_by_field["total_records_expected"] == 3
        assert proof_by_field["proven_upstream_duplicates"] == 1


@pytest.mark.asyncio
async def test_upstream_duplicates_sum_disjoint_pages_with_exact_case(tmp_path):
    """Sum duplicate slots across disjoint global pages while matching primary-key case sensitivity."""
    row_a = _raw_row("AAAABBBB-1111-1111-1111-111111111111", "ADAMS, ALEX DDS", network="Dentanet")
    row_a_lower = _raw_row("aaaabbbb-1111-1111-1111-111111111111", "BAKER, BLAIR DDS", network="Dentanet")
    row_b = _raw_row("22222222-2222-2222-2222-222222222222", "CARTER, CASEY DDS", network="DenteMax Plus")
    row_c = _raw_row("33333333-3333-3333-3333-333333333333", "CLARK, CORA DDS", network="DenteMax Plus")
    row_d = _raw_row("44444444-4444-4444-4444-444444444444", "DAVIS, DANA DDS", network="DenteMax Plus")
    pages_by_num = {
        1: [row_a, row_a, row_a_lower],
        2: [row_b, row_c, row_d],
        3: [row_a, row_a],
    }

    def _responder(url):
        parsed = urlparse(url)
        if parsed.path.endswith("/filters"):
            body, headers_by_name = _json_bytes({"SpecialtyOptions": [{"Name": "General Dentistry"}]})
            return 200, body, headers_by_name
        params_by_key = {key: vals[0] for key, vals in parse_qs(parsed.query).items()}
        page_num = int(params_by_key["PageNumber"])
        body, headers_by_name = _search_envelope(page_num, 3, 3, 8, pages_by_num[page_num])
        return 200, body, headers_by_name

    plan_override = tmp_path / "case-dup-plan.json"
    plan_override.write_text(json.dumps({"page_size": 3, "boundary_page_size": 10, "max_concurrency": 1}))
    plan = capture_mod.load_plan(plan_override, root=tmp_path / "artifacts", off_plan_zips=())
    async with capture_mod.acquire_directory(
        plan,
        "case-dup-root",
        _FakeProxyBinding(),
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        http_session=_FakeSession(_responder),
    ) as (capture, proof_by_field):
        assert capture.provider_row_count() == 5
        assert proof_by_field["total_records_expected"] == 8
        assert proof_by_field["proven_upstream_duplicates"] == 3
