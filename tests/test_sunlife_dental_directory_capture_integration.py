# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Sun Life Dental resumable capture, specialty splits, and integration."""

from __future__ import annotations

import gzip
import hashlib
import json
import ssl
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from process import sunlife_dental_directory_integration as sunlife_directory
from process.sunlife_dental_directory_capture import SunLifeCaptureOptions, capture_sunlife_directory
from process.sunlife_dental_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    RESOURCE_TYPES,
    SOURCE_ID,
    SPEC_ALL,
    SPEC_ALL_SPECIALISTS,
    SPEC_GENERAL,
    SearchQuery,
    SunLifeDirectoryError,
)
from process.sunlife_dental_directory_http import SunLifeHTTP


def _envelope(rows, *, record_count=None, updated="11/28/2026"):
    if record_count is None:
        record_count = f"{len(rows)} out of {len(rows)}"
    return {
        "httpResponseCode": 200,
        "responseCode": 0,
        "responseMessage": "ok",
        "payload": {
            "response": {
                "successCode": "successful",
                "message": "Everything worked",
                "recordCount": record_count,
                "lastUpdatedDate": updated,
                "dentistDetailsList": rows,
            }
        },
    }


def _row(plan_number: str, npi: str, spec: str, label: str, city: str, state: str):
    return {
        "networkNumber": plan_number,
        "npi": npi,
        "dentistId": f"{plan_number}-{npi[-4:]}",
        "fname": "ALEX",
        "mname": "",
        "lname": "SAMPLE",
        "suffix": "",
        "gender": "M",
        "statelic": "LIC-1",
        "facilityName": f"SAMPLE DENTAL {city}",
        "facilityNumber": "0001001" if plan_number == "23" else "",
        "addr1": "10 OAK ST",
        "addr2": "",
        "city": city,
        "state": state,
        "zip": "10001",
        "latitude": "40.7505",
        "longitude": "-73.9934",
        "phone": "(212) 555-0101",
        "email": "",
        "languages": "ENGLISH",
        "openFlag": "Y",
        "accessFlag": "Y",
        "xhoursFlag": "N",
        "sbaFlag": "",
        "specialty": spec,
        "specLabel": label,
    }


class _FakeSunLifeHTTP:
    def __init__(self, responses_by_tuple):
        self._responses = responses_by_tuple
        self.calls = []

    def transport_snapshot(self):
        return {"mode": "proxy_pool", "limit": 1, "capacity": 1}

    async def post_search(self, query: SearchQuery):
        tuple_key = (query.plan_number, query.from_state, query.plan_state, query.spec_code)
        self.calls.append(tuple_key)
        decoded = self._responses[tuple_key]
        raw = json.dumps(decoded, separators=(",", ":")).encode("utf-8")
        return (
            decoded,
            raw,
            {
                "request_key": query.key(),
                "plan_number": query.plan_number,
                "from_state": query.from_state,
                "plan_state": query.plan_state,
                "spec_code": query.spec_code,
                "max_limit": query.max_limit,
                "http_status": 200,
                "sha256": hashlib.sha256(raw).hexdigest(),
                "byte_count": len(raw),
                "observed_at": datetime.now(UTC).isoformat(),
            },
        )


class _FakeProxyBinding:
    def __init__(self, ssl_ctx):
        self.ssl_ctx = ssl_ctx
        self.deferred_records = []
        self.seen_excludes = []

    def select(self, _url, _cursor, *, exclude_ids=frozenset()):
        self.seen_excludes.append(set(exclude_ids))
        proxy_id = "p2" if "p1" in exclude_ids else "p1"
        return SimpleNamespace(
            proxy_id=proxy_id,
            request_options={"proxy": f"http://{proxy_id}.example.test:8000", "ssl": self.ssl_ctx},
        )

    def defer(self, proxy_id, boundary):
        self.deferred_records.append((proxy_id, boundary))

    def cooldown_snapshot(self):
        return [{"proxy_id": pid, "not_before": boundary} for pid, boundary in self.deferred_records]


class _FakeGzipSession:
    def __init__(self, gzip_bytes: bytes):
        self.gzip_bytes = gzip_bytes
        self.post_calls = []

    def post(self, url, **kwargs):
        self.post_calls.append((url, kwargs))
        if len(self.post_calls) == 1:
            return _FakeHttpResponse(429, {"Retry-After": "10"}, b"")
        return _FakeHttpResponse(
            200,
            {"Content-Encoding": "gzip", "Content-Length": str(len(self.gzip_bytes))},
            self.gzip_bytes,
        )


class _FakeHttpResponse:
    def __init__(self, status: int, headers: dict, body: bytes):
        self.status = status
        self.headers = headers
        self._body = body
        self.content = self

    async def iter_chunked(self, _size):
        yield self._body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


def _sample_task_params():
    return {
        "source_ids": [SOURCE_ID],
        "provider_directory_endpoint_scope": ENDPOINT_SCOPE,
        "include_supplemental_catalogs": True,
        "full_refresh": True,
        "import_resources": True,
        "probe": False,
    }


@pytest.mark.asyncio
async def test_capture_splits_capped_state_and_replays_zero_origin_requests_on_retry(tmp_path):
    """Split capped states via 00+66, verify totals, and replay retained capture with zero HTTP calls."""
    row_gen = _row("47", "1234567893", "00", "General Dentist", "LOS ANGELES", "CA")
    row_spec = _row("47", "1245319599", "20", "Orthodontist", "SAN DIEGO", "CA")
    row_dhmo = _row("23", "1234567893", "00", "General Dentist", "NEWARK", "NJ")
    responses_by_slice = {
        ("47", "CA", "", SPEC_ALL): _envelope([row_gen], record_count="1 out of 2"),
        ("47", "CA", "", SPEC_GENERAL): _envelope([row_gen], record_count="1 out of 1"),
        ("47", "CA", "", SPEC_ALL_SPECIALISTS): _envelope([row_spec], record_count="1 out of 1"),
        ("23", "", "23_NY", SPEC_ALL): _envelope([row_dhmo], record_count="1 out of 1"),
    }
    queries = (SearchQuery("47", "CA", ""), SearchQuery("23", "", "23_NY"))
    http_first = _FakeSunLifeHTTP(responses_by_slice)
    completed = await capture_sunlife_directory(
        root_run_id="run_" + "a" * 32,
        options=SunLifeCaptureOptions(artifact_root=tmp_path, queries=queries, http_client=http_first),
    )
    assert completed.proof["split_parents"] == 1
    assert completed.proof["split_leaf_queries"] == 2
    assert completed.proof["origin_requests"] == 4
    assert completed.proof["total_rows_expected"] == 3
    assert completed.proof["total_rows_captured"] == 3
    assert completed.proof["edition_as_of"] == "2026-11-28"
    resources = list(completed.iter_resources())
    assert len(resources) == sum(completed.resource_counts.values())
    assert completed.resource_counts["Practitioner"] == 2
    assert completed.resource_counts["PractitionerRole"] == 3

    http_retry = _FakeSunLifeHTTP({})
    replayed = await capture_sunlife_directory(
        root_run_id="run_" + "a" * 32,
        require_retained=True,
        options=SunLifeCaptureOptions(artifact_root=tmp_path, queries=queries, http_client=http_retry),
    )
    assert replayed.proof == completed.proof
    assert http_retry.calls == []


@pytest.mark.asyncio
async def test_capture_rejects_specialty_partition_total_mismatch(tmp_path):
    """Fail loudly if 00 + 66 totals diverge from the parent state total."""
    row_gen = _row("47", "1234567893", "00", "General Dentist", "LOS ANGELES", "CA")
    responses_by_slice = {
        ("47", "CA", "", SPEC_ALL): _envelope([row_gen], record_count="1 out of 3"),
        ("47", "CA", "", SPEC_GENERAL): _envelope([row_gen], record_count="1 out of 1"),
        ("47", "CA", "", SPEC_ALL_SPECIALISTS): _envelope([], record_count="0 out of 0"),
    }
    with pytest.raises(SunLifeDirectoryError, match="sunlife_dental_partition_total_mismatch"):
        await capture_sunlife_directory(
            root_run_id="run_" + "b" * 32,
            options=SunLifeCaptureOptions(
                artifact_root=tmp_path,
                queries=(SearchQuery("47", "CA", ""),),
                http_client=_FakeSunLifeHTTP(responses_by_slice),
            ),
        )


def _sample_admitted_run(run_id: str):
    return {
        "run_id": run_id,
        "importer": "provider-directory-fhir",
        "status": "queued",
        "retry_of_run_id": None,
        "metrics": {
            "queue": "arq:ProviderDirectoryFHIR",
            "function": "control_single_job_start",
            "job_id": f"provider_directory_start_{run_id}",
        },
        "params": _sample_task_params(),
    }


def test_sunlife_worker_route_and_proxy_admission(monkeypatch):
    """Require both dedicated worker route and approved proxy policy for Sun Life launches."""
    from api import provider_directory_source_worker as worker

    assert sunlife_directory.REQUIRES_PROXY is True
    task_params_by_name = _sample_task_params()
    direct_policy = SimpleNamespace(use_proxy=lambda *_: False, has_enabled_sources=False)
    proxied_policy = SimpleNamespace(use_proxy=lambda sid, ep: sid == SOURCE_ID and ep == ENDPOINT_SCOPE)
    with pytest.raises(ValueError, match="sunlife_dental_directory_worker_proxy_route_required"):
        worker._require_selected_directory_route(task_params_by_name, None, proxied_policy)
    with pytest.raises(ValueError, match="sunlife_dental_directory_worker_proxy_route_required"):
        worker._require_selected_directory_route(task_params_by_name, {"source_id": SOURCE_ID}, direct_policy)
    worker._require_selected_directory_route(task_params_by_name, {"source_id": SOURCE_ID}, proxied_policy)

    synthetic_image = "ghcr.io/example/worker@sha256:" + "c" * 64
    routes = [
        {
            "root_run_id": None,
            "source_id": SOURCE_ID,
            "endpoint_scope": ENDPOINT_SCOPE,
            "image": synthetic_image,
            "secret_name": "example-sunlife-source-v1",
            "allow_retained_retries": True,
        }
    ]
    proxy_policy_by_field = {
        "version": 1,
        "revision": "source-proxy-policy-v1",
        "sources": [{"source_id": SOURCE_ID, "endpoint_scope": ENDPOINT_SCOPE, "use_proxy": True}],
    }
    monkeypatch.setenv(worker.ROUTES_ENV, json.dumps(routes))
    monkeypatch.setenv(worker.PROXY_POLICY_ENV, json.dumps(proxy_policy_by_field))
    monkeypatch.setenv(worker.PROXY_POOL_REVISION_ENV, "source-proxy-pool-v2")
    monkeypatch.setenv(worker.PROXY_POOL_SECRET_ENV, "example-source-proxy-pool")
    admitted = worker.admit_fhir_source_worker_launch(_sample_admitted_run("run_" + "1" * 32))
    assert (admitted.image, admitted.secret_name, admitted.source_id, admitted.endpoint_scope) == (
        synthetic_image,
        "example-sunlife-source-v1",
        SOURCE_ID,
        ENDPOINT_SCOPE,
    )
    assert (admitted.policy_revision, admitted.pool_revision, admitted.pool_secret_name) == (
        "source-proxy-policy-v1",
        "source-proxy-pool-v2",
        "example-source-proxy-pool",
    )
    assert sunlife_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": "sunlife_dental_directory_json",
        "resources": list(RESOURCE_TYPES),
    }


@pytest.mark.asyncio
async def test_sunlife_http_uses_proxy_binding_defers_429_and_decodes_gzip():
    """Verify SunLifeHTTP routes through proxy request_options, defers throttled proxies, and decodes gzip."""
    payload_bytes = json.dumps(_envelope([_row("47", "1234567893", "00", "General Dentist", "DOVER", "DE")])).encode()
    binding = _FakeProxyBinding(ssl.create_default_context())
    session = _FakeGzipSession(gzip.compress(payload_bytes))

    async def _noop(*_args):
        return None

    client = SunLifeHTTP(session, binding, pause=_noop, sleep=_noop)
    decoded, raw, provenance = await client.post_search(SearchQuery("47", "DE", ""))
    assert raw == payload_bytes
    assert decoded["responseCode"] == 0
    assert provenance["proxy_id"] == "p2"
    assert len(binding.deferred_records) == 1 and binding.deferred_records[0][0] == "p1"
    assert binding.seen_excludes == [set(), {"p1"}]
    assert session.post_calls[0][1]["auto_decompress"] is False
    assert session.post_calls[0][1]["proxy"] == "http://p1.example.test:8000"
    assert session.post_calls[1][1]["proxy"] == "http://p2.example.test:8000"


def _mock_directory(fake_binding):
    scope = SimpleNamespace(
        enabled=lambda _record: True,
        credentials={},
        expected_binding=None,
        bindings={SOURCE_ID: fake_binding},
        record_destination_hold=lambda *_a: None,
    )
    return SimpleNamespace(
        db=None,
        source_proxy=SimpleNamespace(current_run=lambda: scope),
        _credential_spec_for_source=lambda _record: None,
        FHIRAcquisitionContext=lambda **kwargs: SimpleNamespace(**kwargs),
        parse_fhir_resource=lambda _sid, resource, **_kw: (resource["resourceType"], resource),
    )


@pytest.mark.asyncio
async def test_import_group_persists_m5_resources_with_proxy_transport(monkeypatch, tmp_path):
    """Stream normalized M5 resources through parse_fhir_resource and require proxy binding."""
    row_gen = _row("47", "1234567893", "00", "General Dentist", "DOVER", "DE")
    completed = await capture_sunlife_directory(
        root_run_id="run_" + "d" * 32,
        options=SunLifeCaptureOptions(
            artifact_root=tmp_path,
            queries=(SearchQuery("47", "DE", ""),),
            http_client=_FakeSunLifeHTTP({("47", "DE", "", SPEC_ALL): _envelope([row_gen], record_count="1 out of 1")}),
        ),
    )
    captured_proxies = []

    async def fake_capture(**kwargs):
        captured_proxies.append(kwargs.get("proxy_binding"))
        return completed

    monkeypatch.setattr(sunlife_directory.capture, "capture_sunlife_directory", fake_capture)
    source_by_field = {
        **sunlife_directory.source_row(datetime.now(UTC)),
        "_pagination_checkpoint_context": SimpleNamespace(
            acquisition_root_run_id="run_" + "d" * 32, dataset_id="dataset_1", retry_of_run_id=None
        ),
        "_endpoint_dataset_id": "dataset_1",
        "_resource_hash_contract": "canonical_v2",
    }
    persisted_by_model = {}

    async def persist(model, parsed_batch):
        persisted_by_model.setdefault(model, []).extend(parsed_batch)
        return len(parsed_batch)

    async def noop_cancel():
        return None

    fake_binding = SimpleNamespace(select=lambda *_a, **_kw: None)
    source_ids, diagnostics, written, *_rest = await sunlife_directory.import_group(
        _mock_directory(fake_binding),
        source_by_field,
        run_id="run_" + "d" * 32,
        persist=persist,
        progress_callback=None,
        cancel_check=noop_cancel,
    )
    assert captured_proxies == [fake_binding]
    assert source_ids == [SOURCE_ID]
    assert written == completed.resource_counts
    assert all(diagnostics[family]["complete"] is True for family in RESOURCE_TYPES)
    assert sum(len(batch) for batch in persisted_by_model.values()) == sum(written.values())
