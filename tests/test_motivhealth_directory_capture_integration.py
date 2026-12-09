# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, pagination, retry reuse, HTTP error handling, and integration tests for MotivHealth."""

from __future__ import annotations

import asyncio
import gzip
import importlib
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import aiohttp
import pytest

from process import motivhealth_directory_capture as motivhealth_capture
from process import motivhealth_directory_integration as motivhealth_directory
from process.motivhealth_directory_capture import (
    MotivHealthCaptureOptions,
    MotivHealthCaptureStore,
    MotivHealthHTTPClient,
    capture_motivhealth_directory,
)
from process.motivhealth_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    NETWORK_SPECS_BY_CODE,
    ORIGIN_URL,
    REFERER_URL,
    REQUIRES_PROXY,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    MotivHealthDirectoryError,
)

directory = importlib.import_module("process.provider_directory_fhir")


def _stub_provider_map(
    provider_id: str,
    name: str,
    specialty: tuple[str, str],
    office_name: str,
    address_by_field: dict[str, object],
    degree: str,
    *,
    is_accepting: bool = True,
) -> dict[str, object]:
    return {
        "id": provider_id,
        "name": name,
        "specialty": [{"name": specialty[0], "taxonomyCode": specialty[1]}],
        "officeName": office_name,
        "address": address_by_field,
        "degrees": [degree],
        "acceptingNewPatients": is_accepting,
    }


def _stub_address_map(street: str, net_code: str, phone: str, lat: float, lon: float) -> dict[str, object]:
    return {
        "street": street,
        "city": "Salt Lake City" if net_code != "TAC" else "Denver",
        "state": "UT" if net_code != "TAC" else "CO",
        "zip": "84101" if net_code != "TAC" else "80202",
        "phone": phone,
        "latitude": lat,
        "longitude": lon,
    }


class _StubMotivHealthHTTP:
    def __init__(self, *, page_size: int = 2):
        self._page_size = page_size
        self.origin_requests = 0
        self.requested_urls: list[str] = []

    async def fetch_json_bytes(self, raw_url: str) -> bytes:
        self.origin_requests += 1
        self.requested_urls.append(raw_url)
        parts = urlsplit(raw_url)
        params_by_name = parse_qs(parts.query)
        if parts.path.endswith("/SearchProviders/AllSpecialties"):
            return json.dumps([{"name": "Neurology", "taxonomyCode": "2084N0400X", "score": None}]).encode("utf-8")
        if parts.path.endswith("/SearchFacilities/AllSpecialties"):
            return json.dumps([{"name": "Hospital", "taxonomyCode": "282N00000X", "score": None}]).encode("utf-8")
        if parts.path.endswith("/SearchProviders/ProviderResults"):
            net_code = params_by_name["NetworkId"][0]
            term = params_by_name["SearchTerm"][0]
            page_num = int(params_by_name["page"][0])
            return self._provider_page_bytes(net_code, term, page_num)
        if parts.path.endswith("/SearchFacilities/facilityResults"):
            net_code = params_by_name["NetworkId"][0]
            term = params_by_name["SearchTerm"][0]
            return self._facility_page_bytes(net_code, term)
        raise AssertionError(f"Unexpected URL requested: {raw_url}")

    def _provider_page_bytes(self, net_code: str, term: str, page_num: int) -> bytes:
        neuro_addr = _stub_address_map("100 Medical Way", net_code, "8015550101", 40.76, -111.89)
        if term != "a":
            single_entry = _stub_provider_map(
                "1952830416",
                "JORY LIANG, MD",
                ("Vascular Neurology", "2084V0102X"),
                f"{net_code} Neuro Clinic",
                neuro_addr,
                "MD",
            )
            return json.dumps(
                {
                    "totalRecords": 1,
                    "totalPages": 1,
                    "pageSize": self._page_size,
                    "pageNumber": 1,
                    "providers": [single_entry],
                }
            ).encode("utf-8")
        all_entries = [
            _stub_provider_map(
                "1952830416",
                "JORY LIANG, MD",
                ("Neurology", "2084N0400X"),
                f"{net_code} Neuro Clinic",
                neuro_addr,
                "MD",
            ),
            _stub_provider_map(
                "1497725501",
                "MICHAEL ZYZDA, DPM",
                ("Podiatry", "213ES0103X"),
                f"{net_code} Foot Clinic",
                _stub_address_map("200 Foot Ln", net_code, "8015550102", 40.77, -111.88),
                "DPM",
                is_accepting=False,
            ),
            _stub_provider_map(
                "1043577125",
                "BETTY LIU, MD",
                ("Family Practice", "207Q00000X"),
                f"{net_code} Family Clinic",
                _stub_address_map("300 Main St", net_code, "8015550103", 40.75, -111.87),
                "MD",
            ),
        ]
        start_idx = (page_num - 1) * self._page_size
        page_slice = all_entries[start_idx : start_idx + self._page_size]
        return json.dumps(
            {
                "totalRecords": len(all_entries),
                "totalPages": 2,
                "pageSize": self._page_size,
                "pageNumber": page_num,
                "providers": page_slice,
            }
        ).encode("utf-8")

    def _facility_page_bytes(self, net_code: str, term: str) -> bytes:
        city = "Salt Lake City" if net_code != "TAC" else "Denver"
        state = "UT" if net_code != "TAC" else "CO"
        zip_code = "84102" if net_code != "TAC" else "80202"
        fac_id = "0" if term == "a" else ("1568904100" if net_code == "TAC" else "189980")
        return json.dumps(
            {
                "totalRecords": 1,
                "totalPages": 1,
                "pageSize": self._page_size,
                "pageNumber": 1,
                "facilities": [
                    {
                        "id": fac_id,
                        "name": f"{net_code} General Hospital",
                        "facilityType": [{"name": "Hospital", "taxonomyCode": "282N00000X"}],
                        "address": {
                            "street": "500 Hospital Blvd",
                            "city": city,
                            "state": state,
                            "zip": zip_code,
                            "phone": "8015550199",
                            "latitude": 40.765,
                            "longitude": -111.861,
                        },
                    }
                ],
            }
        ).encode("utf-8")


def _forbid_http(*_args, **_kwargs):
    raise AssertionError("retry must not construct HTTP client when retained capture exists")


class _FakeChunkedContent:
    def __init__(self, chunks: list[bytes]):
        self._chunks = chunks

    async def iter_chunked(self, _size: int):
        for chunk in self._chunks:
            yield chunk


class _FakeResponse:
    def __init__(
        self,
        status: int,
        body: bytes = b"{}",
        content_type: str = "application/json",
        retry_after: str | None = None,
    ):
        self.status = status
        self.headers = {"Content-Type": content_type}
        if retry_after is not None:
            self.headers["Retry-After"] = retry_after
        self.content = _FakeChunkedContent([body])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, responses: list[_FakeResponse | Exception]):
        self._responses = list(responses)
        self.calls: list[dict[str, object]] = []

    def get(self, url, **kwargs):
        self.calls.append({"url": url, **kwargs})
        next_response = self._responses.pop(0)
        if isinstance(next_response, Exception):
            raise next_response
        return next_response


@pytest.mark.asyncio
async def test_http_client_retries_transient_headers_and_holds_on_403(monkeypatch):
    sleep_delays: list[float] = []

    async def _record_sleep(seconds: float):
        sleep_delays.append(seconds)

    monkeypatch.setattr(motivhealth_capture.asyncio, "sleep", _record_sleep)
    sample_url = "https://api.motivhealth.com/search/v1/SearchProviders/AllSpecialties?networkId=MOT"

    session_retry = _FakeSession(
        [
            _FakeResponse(429, b"rate limited", "text/plain", retry_after="3"),
            _FakeResponse(503, b"busy", "text/plain"),
            _FakeResponse(200, b'[{"name":"Neurology"}]'),
        ]
    )
    client = MotivHealthHTTPClient(session_retry, max_concurrency=4)
    fetched = await client.fetch_json_bytes(sample_url)
    assert fetched == b'[{"name":"Neurology"}]'
    assert client.origin_requests == 3
    assert sleep_delays == [3.0, 2.0]
    first_headers = session_retry.calls[0]["headers"]
    assert first_headers["Origin"] == ORIGIN_URL
    assert first_headers["Referer"] == REFERER_URL
    assert session_retry.calls[0]["allow_redirects"] is False

    session_hold = _FakeSession([_FakeResponse(403, b"forbidden", "text/html")])
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_publisher_hold:http_403"):
        await MotivHealthHTTPClient(session_hold).fetch_json_bytes(sample_url)
    assert len(session_hold.calls) == 1

    session_html = _FakeSession([_FakeResponse(200, b"<html>404</html>", "text/html")])
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_response_not_json"):
        await MotivHealthHTTPClient(session_html).fetch_json_bytes(sample_url)

    session_err = _FakeSession(
        [
            aiohttp.ClientError("boom"),
            aiohttp.ClientError("boom"),
            aiohttp.ClientError("boom"),
            aiohttp.ClientError("boom"),
        ]
    )
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_transport_failed"):
        await MotivHealthHTTPClient(session_err).fetch_json_bytes(sample_url)


@pytest.mark.asyncio
async def test_http_client_rejects_oversized_response(monkeypatch):
    monkeypatch.setattr(motivhealth_capture, "MAX_RESPONSE_BYTES", 32)
    sample_url = "https://api.motivhealth.com/search/v1/SearchProviders/AllSpecialties?networkId=MOT"
    session = _FakeSession([_FakeResponse(200, b"[" + b"x" * 64 + b"]")])
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_response_too_large"):
        await MotivHealthHTTPClient(session).fetch_json_bytes(sample_url)


@pytest.mark.asyncio
async def test_capture_paginates_merges_and_reuses_retained_zero_http(tmp_path):
    artifact_root = tmp_path / "artifacts"
    stub_http = _StubMotivHealthHTTP(page_size=2)
    progress_events: list[dict[str, object]] = []
    two_networks = (NETWORK_SPECS_BY_CODE["MOT"], NETWORK_SPECS_BY_CODE["TAC"])

    completed = await capture_motivhealth_directory(
        root_run_id="root-motiv-1",
        progress_callback=progress_events.append,
        options=MotivHealthCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: stub_http,
            network_specs=two_networks,
            page_size=2,
            max_concurrency=4,
            alphabet_terms=("a",),
        ),
    )
    assert any("page=2" in url for url in stub_http.requested_urls)
    assert completed.proof["origin_requests"] == stub_http.origin_requests
    assert completed.proof["retained_raw_reused"] is False
    assert completed.proof["network_codes"] == ["MOT", "TAC"]
    assert completed.resource_counts["Practitioner"] == 3
    assert completed.resource_counts["PractitionerRole"] == 6
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())
    assert any(event.get("phase") == "fetch_network" for event in progress_events)

    # Retry 1: reuses complete.json with zero HTTP calls.
    reused_complete = await capture_motivhealth_directory(
        root_run_id="root-motiv-1",
        require_retained=True,
        options=MotivHealthCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=_forbid_http,
            network_specs=two_networks,
        ),
    )
    assert reused_complete.proof == completed.proof

    # Retry 2: remove complete.json; must reuse raw/directory_snapshot.json.gz with zero HTTP calls.
    (completed.path / "complete.json").unlink()
    reused_raw = await capture_motivhealth_directory(
        root_run_id="root-motiv-1",
        require_retained=True,
        options=MotivHealthCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=_forbid_http,
            network_specs=two_networks,
        ),
    )
    assert reused_raw.proof["retained_raw_reused"] is True
    assert reused_raw.proof["origin_requests"] == 0
    assert reused_raw.proof["capture_sha256"] == completed.proof["capture_sha256"]


@pytest.mark.asyncio
async def test_capture_fails_closed_when_retained_missing_or_corrupted(tmp_path):
    artifact_root = tmp_path / "artifacts"
    two_networks = (NETWORK_SPECS_BY_CODE["MOT"], NETWORK_SPECS_BY_CODE["TAC"])
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_retained_capture_required"):
        await capture_motivhealth_directory(
            root_run_id="missing-root",
            require_retained=True,
            options=MotivHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=_forbid_http,
                network_specs=two_networks,
            ),
        )

    completed = await capture_motivhealth_directory(
        root_run_id="tamper-root",
        options=MotivHealthCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: _StubMotivHealthHTTP(page_size=2),
            network_specs=two_networks,
            page_size=2,
            alphabet_terms=("a",),
        ),
    )
    (completed.path / "complete.json").unlink()
    (completed.path / "raw" / "directory_snapshot.json.gz").write_bytes(b"\x1f\x8b" + b"corrupt")
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_raw_corrupted"):
        await capture_motivhealth_directory(
            root_run_id="tamper-root",
            require_retained=True,
            options=MotivHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=_forbid_http,
                network_specs=two_networks,
            ),
        )


def test_configured_root_rejects_missing_or_temp_root(monkeypatch, tmp_path):
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", raising=False)
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_artifact_root_required"):
        motivhealth_capture.configured_root()

    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(tmp_path))
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_artifact_root_invalid"):
        motivhealth_capture.configured_root()


def test_integration_identity_selection_and_task_contract():
    source_record_map = motivhealth_directory.source_row("2026-12-08T00:00:00Z")
    assert REQUIRES_PROXY is False
    assert motivhealth_directory.REQUIRES_PROXY is False
    assert motivhealth_directory.is_explicit_selection([SOURCE_ID]) is True
    assert motivhealth_directory.is_explicit_selection(["other"]) is False
    with pytest.raises(ValueError, match="motivhealth_directory_single_source_required"):
        motivhealth_directory.is_explicit_selection([SOURCE_ID, "other"])

    assert motivhealth_directory.is_source(source_record_map) is True
    assert motivhealth_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }

    motivhealth_directory.require_task(
        {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": False, "import_resources": True},
        test_mode=False,
    )
    with pytest.raises(ValueError, match="motivhealth_directory_acquisition_mode_invalid"):
        motivhealth_directory.require_task(
            {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": True, "import_resources": True},
            test_mode=False,
        )


def _stage_source_record_map() -> dict[str, object]:
    return {
        **motivhealth_directory.source_row("2026-12-08T00:00:00Z"),
        "_endpoint_dataset_id": "ds-1",
        "_resource_hash_contract": "v2",
        "_semantic_projection_as_of": "2026-12-08",
        "_pagination_checkpoint_context": SimpleNamespace(
            acquisition_root_run_id="root-stage-1",
            dataset_id="ds-1",
            retry_of_run_id=None,
        ),
    }


@pytest.mark.asyncio
async def test_import_group_stages_m5_resources(monkeypatch, tmp_path):
    completed = await capture_motivhealth_directory(
        root_run_id="root-stage-1",
        options=MotivHealthCaptureOptions(
            artifact_root=tmp_path / "artifacts",
            http_client_factory=lambda *_a, **_kw: _StubMotivHealthHTTP(page_size=2),
            network_specs=(NETWORK_SPECS_BY_CODE["MOT"], NETWORK_SPECS_BY_CODE["TAC"]),
            page_size=2,
            alphabet_terms=("a",),
        ),
    )

    async def _fake_capture(**_kwargs):
        return completed

    @asynccontextmanager
    async def _fake_write_scope(_db):
        yield

    monkeypatch.setattr(directory, "FHIR_FETCH_MODES", directory.FHIR_FETCH_MODES | {TRANSPORT})
    monkeypatch.setattr(motivhealth_directory.capture, "capture_motivhealth_directory", _fake_capture)
    monkeypatch.setattr(motivhealth_directory.capture, "candidate_write_scope", _fake_write_scope)
    proxy_scope = SimpleNamespace(enabled=lambda _rec: False, credentials={}, expected_binding=None, bindings={})
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: proxy_scope)
    monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _rec: None)

    persisted_by_model: dict[str, int] = {}

    async def _fake_persist(model, entries):
        name = getattr(model, "__name__", str(model))
        persisted_by_model[name] = persisted_by_model.get(name, 0) + len(entries)
        return len(entries)

    async def _cancel_check():
        return None

    summary = await motivhealth_directory.import_group(
        directory,
        _stage_source_record_map(),
        run_id="run-1",
        persist=_fake_persist,
        progress_callback=None,
        cancel_check=_cancel_check,
    )
    assert summary[0] == [SOURCE_ID]
    assert summary[2] == completed.resource_counts
    assert sum(persisted_by_model.values()) == sum(completed.resource_counts.values())


@pytest.mark.asyncio
async def test_import_group_rejects_stray_proxy_binding(monkeypatch):
    bad_scope = SimpleNamespace(
        enabled=lambda _rec: False,
        credentials={},
        expected_binding=object(),
        bindings={SOURCE_ID: object()},
    )
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: bad_scope)
    monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _rec: None)

    async def _noop(*_args, **_kwargs):
        return 0

    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_binding_changed"):
        await motivhealth_directory.import_group(
            directory,
            _stage_source_record_map(),
            run_id="run-2",
            persist=_noop,
            progress_callback=None,
            cancel_check=_noop,
        )


class _WrongPageMotivHealthHTTP(_StubMotivHealthHTTP):
    def _provider_page_bytes(self, net_code: str, term: str, page_num: int) -> bytes:
        payload = json.loads(super()._provider_page_bytes(net_code, term, page_num))
        if term == "a" and page_num == 2:
            payload["pageNumber"] = 1
        return json.dumps(payload).encode("utf-8")


@pytest.mark.asyncio
async def test_capture_rejects_wrong_page_number(tmp_path):
    artifact_root = tmp_path / "artifacts"
    single_network = (NETWORK_SPECS_BY_CODE["MOT"],)
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_page_mismatch"):
        await capture_motivhealth_directory(
            root_run_id="wrong-page-root",
            options=MotivHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=lambda *_a, **_kw: _WrongPageMotivHealthHTTP(page_size=2),
                network_specs=single_network,
                page_size=2,
                alphabet_terms=("a",),
            ),
        )
    store = MotivHealthCaptureStore(artifact_root, "wrong-page-root")
    assert not store.complete_path.exists()


class _PaginatedCountHTTP(_StubMotivHealthHTTP):
    def __init__(self, *, total_records: int, page_size: int = 2):
        super().__init__(page_size=page_size)
        self._total_records = total_records

    def _provider_page_bytes(self, net_code: str, term: str, page_num: int) -> bytes:
        if term != "a":
            return super()._provider_page_bytes(net_code, term, page_num)
        addr = _stub_address_map("100 Medical Way", net_code, "8015550101", 40.76, -111.89)
        start_idx = (page_num - 1) * self._page_size
        end_idx = min(self._total_records, start_idx + self._page_size)
        entries = [
            _stub_provider_map(
                f"NON-NPI-{idx}",
                f"CLINICIAN{idx} SMITH, MD",
                ("Neurology", "2084N0400X"),
                f"{net_code} Clinic {idx}",
                addr,
                "MD",
            )
            for idx in range(start_idx, end_idx)
        ]
        total_pages = (self._total_records + self._page_size - 1) // self._page_size
        return json.dumps(
            {
                "totalRecords": self._total_records,
                "totalPages": total_pages,
                "pageSize": self._page_size,
                "pageNumber": page_num,
                "providers": entries,
            }
        ).encode("utf-8")


@pytest.mark.asyncio
async def test_capture_page_limit_truncation_fails_and_exact_fit_succeeds(monkeypatch, tmp_path):
    monkeypatch.setattr(motivhealth_capture, "MAX_PAGES_PER_TERM", 2)
    artifact_root = tmp_path / "artifacts"
    single_network = (NETWORK_SPECS_BY_CODE["MOT"],)

    completed = await capture_motivhealth_directory(
        root_run_id="exact-page-fit-root",
        options=MotivHealthCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: _PaginatedCountHTTP(total_records=4, page_size=2),
            network_specs=single_network,
            page_size=2,
            alphabet_terms=("a",),
        ),
    )
    assert completed.path.joinpath("complete.json").is_file()

    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_page_limit_exceeded"):
        await capture_motivhealth_directory(
            root_run_id="truncated-pages-root",
            options=MotivHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=lambda *_a, **_kw: _PaginatedCountHTTP(total_records=5, page_size=2),
                network_specs=single_network,
                page_size=2,
                alphabet_terms=("a",),
            ),
        )
    truncated_store = MotivHealthCaptureStore(artifact_root, "truncated-pages-root")
    assert not truncated_store.complete_path.exists()


class _HoldSiblingHTTP:
    def __init__(self):
        self.origin_requests = 0
        self.active_siblings = 0
        self.cancelled_terms: set[str] = set()
        self.siblings_started = asyncio.Event()
        self._started_siblings = 0

    async def fetch_json_bytes(self, raw_url: str) -> bytes:
        self.origin_requests += 1
        parts = urlsplit(raw_url)
        if parts.path.endswith("/SearchProviders/AllSpecialties"):
            return json.dumps([]).encode("utf-8")
        if parts.path.endswith("/SearchFacilities/AllSpecialties"):
            return json.dumps([]).encode("utf-8")
        term = parse_qs(parts.query)["SearchTerm"][0]
        if term == "a":
            await self.siblings_started.wait()
            raise MotivHealthDirectoryError("motivhealth_directory_publisher_hold:http_403")
        self.active_siblings += 1
        self._started_siblings += 1
        if self._started_siblings >= 2:
            self.siblings_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled_terms.add(term)
            raise
        finally:
            self.active_siblings -= 1
        return b"{}"


@pytest.mark.asyncio
async def test_capture_cancels_and_awaits_sibling_tasks_on_hold(tmp_path):
    artifact_root = tmp_path / "artifacts"
    hold_http = _HoldSiblingHTTP()
    single_network = (NETWORK_SPECS_BY_CODE["MOT"],)

    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_publisher_hold:http_403"):
        await capture_motivhealth_directory(
            root_run_id="hold-cancel-root",
            options=MotivHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=lambda *_a, **_kw: hold_http,
                network_specs=single_network,
                max_concurrency=4,
                alphabet_terms=("a", "b", "c"),
            ),
        )
    assert hold_http.active_siblings == 0
    assert hold_http.cancelled_terms == {"b", "c"}

    store = MotivHealthCaptureStore(artifact_root, "hold-cancel-root")
    store.acquire_lock()
    store.release_lock()


@pytest.mark.asyncio
async def test_capture_recovers_from_orphan_raw_gzip_without_receipt(tmp_path):
    artifact_root = tmp_path / "artifacts"
    single_network = (NETWORK_SPECS_BY_CODE["MOT"],)
    store = MotivHealthCaptureStore(artifact_root, "orphan-raw-root")
    store.raw_dir.mkdir(parents=True, exist_ok=True)
    store.raw_gz_path.write_bytes(gzip.compress(b'{"stale":true}\n', mtime=0))

    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_retained_capture_required"):
        await capture_motivhealth_directory(
            root_run_id="orphan-raw-root",
            require_retained=True,
            options=MotivHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=_forbid_http,
                network_specs=single_network,
            ),
        )

    completed = await capture_motivhealth_directory(
        root_run_id="orphan-raw-root",
        require_retained=False,
        options=MotivHealthCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: _StubMotivHealthHTTP(page_size=2),
            network_specs=single_network,
            page_size=2,
            alphabet_terms=("a",),
        ),
    )
    assert store.raw_receipt_path.is_file()
    assert completed.path.joinpath("complete.json").is_file()
    assert completed.proof["retained_raw_reused"] is False


class _EmptyIntermediatePageHTTP(_PaginatedCountHTTP):
    def _provider_page_bytes(self, net_code: str, term: str, page_num: int) -> bytes:
        payload = json.loads(super()._provider_page_bytes(net_code, term, page_num))
        if term == "a" and page_num == 2:
            payload["providers"] = []
        return json.dumps(payload).encode("utf-8")


@pytest.mark.asyncio
async def test_capture_rejects_empty_intermediate_page_when_more_records_remain(tmp_path):
    artifact_root = tmp_path / "artifacts"
    single_network = (NETWORK_SPECS_BY_CODE["MOT"],)
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_empty_page_truncated"):
        await capture_motivhealth_directory(
            root_run_id="empty-intermediate-page-root",
            options=MotivHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=lambda *_a, **_kw: _EmptyIntermediatePageHTTP(total_records=6, page_size=2),
                network_specs=single_network,
                page_size=2,
                alphabet_terms=("a",),
            ),
        )
    store = MotivHealthCaptureStore(artifact_root, "empty-intermediate-page-root")
    assert not store.complete_path.exists()


class _SearchWindowHTTP(_StubMotivHealthHTTP):
    def __init__(
        self,
        *,
        overflow_primary_specialty: bool = False,
        overflow_primary_facility: bool = False,
        overflow_child_term: str | None = None,
    ):
        super().__init__(page_size=2)
        self._overflow_primary_specialty = overflow_primary_specialty
        self._overflow_primary_facility = overflow_primary_facility
        self._overflow_child_term = overflow_child_term
        self.provider_requests: list[tuple[str, int]] = []
        self._last_facility_page_num = 1

    async def fetch_json_bytes(self, raw_url: str) -> bytes:
        parts = urlsplit(raw_url)
        if parts.path.endswith("/SearchFacilities/facilityResults"):
            self._last_facility_page_num = int(parse_qs(parts.query)["page"][0])
        return await super().fetch_json_bytes(raw_url)

    def _provider_page_bytes(self, net_code: str, term: str, page_num: int) -> bytes:
        self.provider_requests.append((term, page_num))
        if page_num > 2:
            return json.dumps(
                {"totalRecords": -1, "totalPages": 0, "pageSize": 2, "pageNumber": page_num, "providers": []}
            ).encode("utf-8")
        addr = _stub_address_map("100 Medical Way", net_code, "8015550101", 40.76, -111.89)
        if term == "Neurology" and self._overflow_primary_specialty:
            total = 6
        elif term == "m" or (self._overflow_child_term is not None and term == self._overflow_child_term):
            total = 6
        elif term == "m a":
            extra = _stub_provider_map(
                "1245319599",
                "MARIA ADAMS, MD",
                ("Internal Medicine", "207R00000X"),
                f"{net_code} Subdivided Clinic",
                addr,
                "MD",
            )
            return json.dumps(
                {"totalRecords": 1, "totalPages": 1, "pageSize": 2, "pageNumber": 1, "providers": [extra]}
            ).encode("utf-8")
        else:
            return super()._provider_page_bytes(net_code, term, page_num)
        start_idx = (page_num - 1) * 2
        entries = [
            _stub_provider_map(
                f"NON-NPI-{term}-{idx}",
                f"CLINICIAN{idx} {term.upper()}, MD",
                ("Neurology", "2084N0400X"),
                f"{net_code} Clinic {term}",
                addr,
                "MD",
            )
            for idx in range(start_idx, min(total, start_idx + 2))
        ]
        return json.dumps(
            {
                "totalRecords": total,
                "totalPages": 3,
                "pageSize": 2,
                "pageNumber": page_num,
                "providers": entries,
            }
        ).encode("utf-8")

    def _facility_page_bytes(self, net_code: str, term: str) -> bytes:
        if term == "Hospital" and self._overflow_primary_facility:
            payload = json.loads(super()._facility_page_bytes(net_code, term))
            payload["totalRecords"] = 6
            payload["totalPages"] = 3
            payload["pageNumber"] = self._last_facility_page_num
            return json.dumps(payload).encode("utf-8")
        return super()._facility_page_bytes(net_code, term)


@pytest.mark.asyncio
async def test_capture_subdivides_capped_supplemental_term_and_avoids_out_of_window_pages(monkeypatch, tmp_path):
    monkeypatch.setattr(motivhealth_capture, "MAX_SEARCH_WINDOW_RECORDS", 4)
    artifact_root = tmp_path / "artifacts"
    window_http = _SearchWindowHTTP()

    completed = await capture_motivhealth_directory(
        root_run_id="window-subdivide-root",
        options=MotivHealthCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: window_http,
            network_specs=(NETWORK_SPECS_BY_CODE["TAC"],),
            page_size=2,
            alphabet_terms=("m",),
        ),
    )
    assert completed.path.joinpath("complete.json").is_file()
    assert all(page_num <= 2 for _term, page_num in window_http.provider_requests)
    requested_terms = {term for term, _page_num in window_http.provider_requests}
    assert {"m", "m a", "m s", "m z"}.issubset(requested_terms)
    assert "m m" not in requested_terms
    practitioners = [res for res in completed.iter_resources() if res["resourceType"] == "Practitioner"]
    assert any(
        any(ident.get("value") == "1245319599" for ident in practitioner.get("identifier", ()))
        for practitioner in practitioners
    )


@pytest.mark.asyncio
async def test_capture_fails_closed_when_subdivided_child_term_exceeds_search_window(monkeypatch, tmp_path):
    monkeypatch.setattr(motivhealth_capture, "MAX_SEARCH_WINDOW_RECORDS", 4)
    artifact_root = tmp_path / "artifacts"
    window_http = _SearchWindowHTTP(overflow_child_term="m s")

    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_search_window_exceeded"):
        await capture_motivhealth_directory(
            root_run_id="capped-child-window-root",
            options=MotivHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=lambda *_a, **_kw: window_http,
                network_specs=(NETWORK_SPECS_BY_CODE["TAC"],),
                page_size=2,
                alphabet_terms=("m",),
            ),
        )
    assert all(page_num <= 2 for _term, page_num in window_http.provider_requests)
    assert not MotivHealthCaptureStore(artifact_root, "capped-child-window-root").complete_path.exists()


@pytest.mark.asyncio
async def test_capture_fails_closed_when_primary_specialty_exceeds_search_window(monkeypatch, tmp_path):
    monkeypatch.setattr(motivhealth_capture, "MAX_SEARCH_WINDOW_RECORDS", 4)
    artifact_root = tmp_path / "artifacts"
    single_network = (NETWORK_SPECS_BY_CODE["TAC"],)

    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_search_window_exceeded"):
        await capture_motivhealth_directory(
            root_run_id="primary-provider-window-root",
            options=MotivHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=lambda *_a, **_kw: _SearchWindowHTTP(overflow_primary_specialty=True),
                network_specs=single_network,
                page_size=2,
                alphabet_terms=("a",),
            ),
        )
    assert not MotivHealthCaptureStore(artifact_root, "primary-provider-window-root").complete_path.exists()

    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_search_window_exceeded"):
        await capture_motivhealth_directory(
            root_run_id="primary-facility-window-root",
            options=MotivHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=lambda *_a, **_kw: _SearchWindowHTTP(overflow_primary_facility=True),
                network_specs=single_network,
                page_size=2,
                alphabet_terms=("a",),
            ),
        )
    assert not MotivHealthCaptureStore(artifact_root, "primary-facility-window-root").complete_path.exists()
