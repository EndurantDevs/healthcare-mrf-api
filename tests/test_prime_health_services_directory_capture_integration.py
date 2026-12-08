# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end adaptive capture, subdivision, resume, retry reuse, and integration tests for Prime Health."""

from __future__ import annotations

import asyncio
import importlib
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace

import aiohttp
import pytest

from process import prime_health_services_directory_capture as phs_capture
from process import prime_health_services_directory_integration as phs_integration
from process.prime_health_services_directory_capture import (
    PrimeHealthCaptureOptions,
    PrimeHealthFetchOutcome,
    PrimeHealthHTTPClient,
    capture_prime_health_services_directory,
)
from process.prime_health_services_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    PrimeHealthServicesDirectoryError,
    PrimeHealthZipPoint,
    network_spec_for_slug,
)

directory = importlib.import_module("process.provider_directory_fhir")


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
        body: bytes = b'{"directoryName":"Test","results":[]}',
        content_type: str = "application/json; charset=utf-8",
        headers_by_name: dict[str, str] | None = None,
    ):
        self.status = status
        self.headers = {"Content-Type": content_type, **(headers_by_name or {})}
        self.content = _FakeChunkedContent([body])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, responses: list[_FakeResponse | Exception]):
        self._responses = list(responses)
        self.calls: list[dict[str, object]] = []

    def post(self, url, **kwargs):
        self.calls.append({"url": url, **kwargs})
        next_response = self._responses.pop(0)
        if isinstance(next_response, Exception):
            raise next_response
        return next_response


def _sample_json_bytes(network_slug: str, zip_code: str) -> bytes:
    entries: list[dict[str, object]] = [
        {
            "locationId": 43205958,
            "providerType": "Physician",
            "facilityName": "KENTOF, GIL P",
            "groups": ["DR GIL CENTER"],
            "taxIds": ["621500483"],
            "npis": ["1114054905"],
            "address1": "222 WATSON GLN",
            "address2": None,
            "city": "FRANKLIN",
            "state": "TN",
            "zip": "37064",
            "county": "Williamson",
            "phone": "6157940800",
            "fax": None,
            "latitude": 35.9250637,
            "longitude": -86.8688899,
            "taxonomyType": "Physicians",
            "typeClassification": "Medical Practitioners",
            "specialization": "Chiropractor",
            "isPreferred": False,
        },
        {
            "locationId": 26079427,
            "providerType": "Hospital",
            "facilityName": "Franklin General Hospital",
            "groups": ["Franklin Health System"],
            "taxIds": ["912151670"],
            "npis": ["1720031701"],
            "address1": "100 HOSPITAL WAY",
            "address2": None,
            "city": "FRANKLIN",
            "state": "TN",
            "zip": zip_code,
            "county": "Williamson",
            "phone": "6155550100",
            "fax": None,
            "latitude": 35.9201,
            "longitude": -86.8601,
            "taxonomyType": "Hospital",
            "typeClassification": "Hospital",
            "specialization": None,
            "isPreferred": True,
        },
    ]
    return json.dumps({"directoryName": f"Net-{network_slug}", "results": entries}).encode("utf-8")


class _StubAdaptiveHTTP:
    """Stub client that forces subdivision on radius=100 for network B and rate-limits once on PON."""

    def __init__(self, *, fail_after_calls: int | None = None):
        self.origin_requests = 0
        self.calls: list[tuple[str, str, int]] = []
        self._did_rate_limit_pon = False
        self._fail_after_calls = fail_after_calls

    async def fetch_circle(self, circle, network_spec):
        self.origin_requests += 1
        self.calls.append((network_spec.slug, circle.center.zip_code, circle.radius_miles))
        if self._fail_after_calls is not None and self.origin_requests > self._fail_after_calls:
            raise RuntimeError("simulated_interruption")
        if network_spec.slug == "B" and circle.radius_miles == 100:
            return PrimeHealthFetchOutcome(
                error_code="prime_health_services_directory_timeout",
                is_subdividable=True,
            )
        if network_spec.slug == "PON" and not self._did_rate_limit_pon:
            self._did_rate_limit_pon = True
            return PrimeHealthFetchOutcome(
                error_code="prime_health_services_directory_http_429",
                is_rate_limited=True,
                retry_after_seconds=0.5,
            )
        return PrimeHealthFetchOutcome(body_bytes=_sample_json_bytes(network_spec.slug, circle.center.zip_code))


def _forbid_http(*_args, **_kwargs):
    raise AssertionError("retry must not construct HTTP client when retained capture exists")


@pytest.mark.asyncio
async def test_http_client_headers_holds_timeouts_and_oversized(monkeypatch):
    """Verify PrimeHealthHTTPClient sends required headers and classifies 403/429/504/timeout/oversized."""
    circle = SimpleNamespace(
        circle_id="PON|r25|37067",
        network_slug="PON",
        center=PrimeHealthZipPoint("37067", "Franklin", "TN", 35.9251, -86.8689),
        radius_miles=25,
    )
    pon = network_spec_for_slug("PON")

    ok_body = _sample_json_bytes("PON", "37067")
    session_ok = _FakeSession([_FakeResponse(200, ok_body)])
    client_ok = PrimeHealthHTTPClient(session_ok)
    outcome_ok = await client_ok.fetch_circle(circle, pon)
    assert outcome_ok.body_bytes == ok_body
    assert client_ok.origin_requests == 1
    sent_headers = session_ok.calls[0]["headers"]
    assert sent_headers["X-Client-Slug"] == "primehealthpon"
    assert session_ok.calls[0]["json"]["directoryId"] == 2293
    assert session_ok.calls[0]["allow_redirects"] is False

    session_403 = _FakeSession([_FakeResponse(403, b"blocked", "text/html")])
    with pytest.raises(
        PrimeHealthServicesDirectoryError, match="prime_health_services_directory_publisher_hold:http_403"
    ):
        await PrimeHealthHTTPClient(session_403).fetch_circle(circle, pon)

    session_429 = _FakeSession([_FakeResponse(429, b"slow", "text/plain", headers_by_name={"Retry-After": "2"})])
    outcome_429 = await PrimeHealthHTTPClient(session_429).fetch_circle(circle, pon)
    assert outcome_429.is_rate_limited is True
    assert outcome_429.retry_after_seconds == 2.0

    session_504 = _FakeSession([_FakeResponse(504, b"timeout", "text/html")])
    outcome_504 = await PrimeHealthHTTPClient(session_504).fetch_circle(circle, pon)
    assert outcome_504.is_subdividable is True

    session_timeout = _FakeSession([TimeoutError("read timed out")])
    outcome_timeout = await PrimeHealthHTTPClient(session_timeout).fetch_circle(circle, pon)
    assert outcome_timeout.is_subdividable is True
    assert outcome_timeout.error_code == "prime_health_services_directory_timeout"

    session_err = _FakeSession([aiohttp.ClientError("reset")])
    outcome_err = await PrimeHealthHTTPClient(session_err).fetch_circle(circle, pon)
    assert outcome_err.is_subdividable is True

    monkeypatch.setattr(phs_capture, "MAX_RESPONSE_BYTES", 32)
    session_big = _FakeSession([_FakeResponse(200, b'{"results":["' + b"x" * 64 + b'"]}')])
    with pytest.raises(PrimeHealthServicesDirectoryError, match="prime_health_services_directory_response_too_large"):
        await PrimeHealthHTTPClient(session_big).fetch_circle(circle, pon)


def _mini_capture_opts(artifact_root, factory, zip_points, *, init_conc: int = 2, max_conc: int = 3):
    return PrimeHealthCaptureOptions(
        artifact_root=artifact_root,
        http_client_factory=factory,
        zip_points=zip_points,
        is_presplit_dense_metros=False,
        initial_concurrency=init_conc,
        max_concurrency=max_conc,
    )


@pytest.mark.asyncio
async def test_adaptive_subdivision_resumable_capture_and_zero_fetch_retry(monkeypatch, tmp_path):
    """Verify adaptive subdivision, interruption resume, complete.json reuse, and SQLite zero-fetch retry."""

    async def _no_sleep(_seconds):
        return None

    monkeypatch.setattr(phs_capture.asyncio, "sleep", _no_sleep)
    artifact_root = tmp_path / "artifacts"
    mini_points = (
        PrimeHealthZipPoint("37067", "Franklin", "TN", 35.9251, -86.8689),
        PrimeHealthZipPoint("37201", "Nashville", "TN", 36.1627, -86.7816),
        PrimeHealthZipPoint("78701", "Austin", "TX", 30.2711, -97.7437),
    )
    interrupting_http = _StubAdaptiveHTTP(fail_after_calls=2)
    with pytest.raises(RuntimeError, match="simulated_interruption"):
        await capture_prime_health_services_directory(
            root_run_id="root-phs-1",
            options=_mini_capture_opts(
                artifact_root, lambda *_a, **_kw: interrupting_http, mini_points, init_conc=1, max_conc=2
            ),
        )

    resuming_http = _StubAdaptiveHTTP()
    progress_events: list[dict[str, object]] = []
    completed = await capture_prime_health_services_directory(
        root_run_id="root-phs-1",
        progress_callback=progress_events.append,
        options=_mini_capture_opts(artifact_root, lambda *_a, **_kw: resuming_http, mini_points),
    )
    assert completed.proof["circle_coverage"]["is_complete"] is True
    assert completed.proof["circle_coverage"]["subdivided_circles"] >= 1
    assert any(slug == "B" and radius == 50 for slug, _zip, radius in resuming_http.calls)
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())
    assert any(event.get("phase") == "capture_circles" for event in progress_events)

    retained_opts = _mini_capture_opts(artifact_root, _forbid_http, mini_points)
    reused_complete = await capture_prime_health_services_directory(
        root_run_id="root-phs-1", require_retained=True, options=retained_opts
    )
    assert reused_complete.proof == completed.proof
    (completed.path / "complete.json").unlink()
    reused_sqlite = await capture_prime_health_services_directory(
        root_run_id="root-phs-1", require_retained=True, options=retained_opts
    )
    assert reused_sqlite.proof["retained_sqlite_reused"] is True
    assert reused_sqlite.proof["origin_requests"] == 0
    assert reused_sqlite.proof["capture_sha256"] == completed.proof["capture_sha256"]


@pytest.mark.asyncio
async def test_capture_fails_closed_when_retained_missing(tmp_path):
    """Fail closed when require_retained=True has no retained capture on disk."""
    with pytest.raises(
        PrimeHealthServicesDirectoryError,
        match="prime_health_services_directory_retained_capture_required",
    ):
        await capture_prime_health_services_directory(
            root_run_id="missing-root",
            require_retained=True,
            options=PrimeHealthCaptureOptions(
                artifact_root=tmp_path / "artifacts",
                http_client_factory=_forbid_http,
            ),
        )


def test_configured_root_rejects_missing_or_temp_root(monkeypatch, tmp_path):
    """Reject missing or temporary artifact roots."""
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", raising=False)
    with pytest.raises(
        PrimeHealthServicesDirectoryError,
        match="prime_health_services_directory_artifact_root_required",
    ):
        phs_capture.configured_root()

    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(tmp_path))
    with pytest.raises(
        PrimeHealthServicesDirectoryError,
        match="prime_health_services_directory_artifact_root_invalid",
    ):
        phs_capture.configured_root()


def _fake_integration_directory():
    proxy_scope = SimpleNamespace(
        enabled=lambda _entry: False,
        credentials={},
        expected_binding=None,
        bindings={},
    )
    return SimpleNamespace(
        db=object(),
        source_proxy=SimpleNamespace(current_run=lambda: proxy_scope),
        _credential_spec_for_source=lambda _entry: None,
        FHIRAcquisitionContext=directory.FHIRAcquisitionContext,
        parse_fhir_resource=directory.parse_fhir_resource,
    )


def test_integration_contract_selection_and_task_guards():
    """Verify source_row registration, explicit selection, endpoint contract, and task validation."""
    source_entry = phs_integration.source_row("2026-12-08T00:00:00Z")
    assert phs_integration.is_explicit_selection([SOURCE_ID]) is True
    assert phs_integration.is_explicit_selection(["other"]) is False
    assert phs_integration.is_source(source_entry) is True
    assert source_entry["seed_source"] == ENTRY_ID
    assert phs_integration.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }
    phs_integration.require_task(
        {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": False, "import_resources": True},
        test_mode=False,
    )


def _prepared_source_map(source_entry: dict[str, object]) -> dict[str, object]:
    return {
        **source_entry,
        "_endpoint_dataset_id": "ds-phs-1",
        "_resource_hash_contract": "v1",
        "_semantic_projection_as_of": "2026-12-08",
        "_pagination_checkpoint_context": SimpleNamespace(
            acquisition_root_run_id="root-phs-int-1", dataset_id="ds-phs-1", retry_of_run_id=None
        ),
    }


@pytest.mark.asyncio
async def test_integration_import_group_persists_all_five_families(monkeypatch, tmp_path):
    """Verify direct egress _proxy and full import_group persistence across all five M5 families."""
    monkeypatch.setattr(directory, "FHIR_FETCH_MODES", frozenset(directory.FHIR_FETCH_MODES) | {TRANSPORT})

    async def _no_sleep(_seconds):
        return None

    monkeypatch.setattr(phs_capture.asyncio, "sleep", _no_sleep)
    zip_points = (
        PrimeHealthZipPoint("37067", "Franklin", "TN", 35.9251, -86.8689),
        PrimeHealthZipPoint("78701", "Austin", "TX", 30.2711, -97.7437),
    )
    completed = await capture_prime_health_services_directory(
        root_run_id="root-phs-int-1",
        options=_mini_capture_opts(tmp_path / "artifacts", lambda *_a, **_kw: _StubAdaptiveHTTP(), zip_points),
    )

    async def _fake_capture(**_kwargs):
        return completed

    @asynccontextmanager
    async def _noop_scope(_db):
        yield

    monkeypatch.setattr(phs_integration.capture, "capture_prime_health_services_directory", _fake_capture)
    monkeypatch.setattr(phs_integration.capture, "candidate_write_scope", _noop_scope)
    persisted_by_model: dict[object, int] = {}

    async def _fake_persist(model, candidate_entries):
        persisted_by_model[model] = persisted_by_model.get(model, 0) + len(candidate_entries)
        return len(candidate_entries)

    async def _no_cancel():
        return None

    source_ids, diagnostics_by_family, written_by_family, *_rest = await phs_integration.import_group(
        _fake_integration_directory(),
        _prepared_source_map(phs_integration.source_row("2026-12-08T00:00:00Z")),
        run_id="run-phs-int-1",
        persist=_fake_persist,
        progress_callback=None,
        cancel_check=_no_cancel,
    )
    assert source_ids == [SOURCE_ID]
    assert written_by_family == completed.resource_counts
    assert sum(persisted_by_model.values()) == sum(written_by_family.values())
    assert all(diag["complete"] is True for diag in diagnostics_by_family.values())


def test_aimd_retry_after_floor_preserved_across_sibling_successes():
    """Preserve the largest accepted Retry-After floor across sibling successes in the same batch."""
    aimd = phs_capture._AimdController(initial_concurrency=5, max_concurrency=6)
    aimd.on_throttle(retry_after_seconds=4.0)
    aimd.on_throttle(retry_after_seconds=12.0)
    for _ in range(4):
        aimd.on_success()

    assert aimd.backoff_seconds < 12.0
    assert aimd.next_delay_seconds == 12.0
    assert aimd.consume_next_delay() == 12.0
    assert aimd.retry_after_floor_seconds == 0.0


def test_plan_identity_changes_with_networks_states_and_circle_params():
    """Ensure checkpoint plan identity changes when networks, states, or circle parameters differ."""
    tn_point = PrimeHealthZipPoint("37067", "Franklin", "TN", 35.9251, -86.8689)
    tx_point = PrimeHealthZipPoint("78701", "Austin", "TX", 30.2711, -97.7437)
    base_specs = (network_spec_for_slug("B"),)
    alt_specs = (network_spec_for_slug("B"), network_spec_for_slug("W"))

    base_id = phs_capture._plan_identity(base_specs, (tn_point,), is_presplit_dense_metros=False)
    diff_net = phs_capture._plan_identity(alt_specs, (tn_point,), is_presplit_dense_metros=False)
    diff_state = phs_capture._plan_identity(base_specs, (tn_point, tx_point), is_presplit_dense_metros=False)
    diff_presplit = phs_capture._plan_identity(base_specs, (tn_point,), is_presplit_dense_metros=True)

    assert len({base_id, diff_net, diff_state, diff_presplit}) == 4


class _PublisherHoldStubHTTP:
    """Stub client where the first circle raises HTTP 403 hold while a sibling task is still pending."""

    def __init__(self):
        self.origin_requests = 0
        self.sibling_cancelled = False
        self._first_started = False

    async def fetch_circle(self, _circle, _network_spec):
        self.origin_requests += 1
        if not self._first_started:
            self._first_started = True
            await asyncio.sleep(0)
            raise PrimeHealthServicesDirectoryError("prime_health_services_directory_publisher_hold:http_403")
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            self.sibling_cancelled = True
            raise
        return PrimeHealthFetchOutcome(body_bytes=b'{"directoryName":"Ok","results":[]}')


class _BatchSizeProbeHTTP:
    """Stub client that records dispatched batch sizes for remaining-budget capping checks."""

    def __init__(self):
        self.origin_requests = 0
        self.calls = 0

    async def fetch_circle(self, circle, network_spec):
        self.origin_requests += 1
        self.calls += 1
        return PrimeHealthFetchOutcome(body_bytes=_sample_json_bytes(network_spec.slug, circle.center.zip_code))


@pytest.mark.asyncio
async def test_capture_reserves_budget_before_dispatch_cancels_siblings_and_caps_batch(tmp_path):
    """Reserve request budget before dispatch, cancel siblings on 403 hold, and clamp batch to remaining budget."""
    artifact_root = tmp_path / "artifacts"
    points = (
        PrimeHealthZipPoint("37067", "Franklin", "TN", 35.9251, -86.8689),
        PrimeHealthZipPoint("78701", "Austin", "TX", 30.2711, -97.7437),
    )
    hold_http = _PublisherHoldStubHTTP()
    specs = (network_spec_for_slug("B"), network_spec_for_slug("W"))
    with pytest.raises(
        PrimeHealthServicesDirectoryError,
        match="prime_health_services_directory_publisher_hold:http_403",
    ):
        await capture_prime_health_services_directory(
            root_run_id="root-phs-hold",
            options=PrimeHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=lambda *_a, **_kw: hold_http,
                network_specs=specs,
                zip_points=points,
                is_presplit_dense_metros=False,
                initial_concurrency=2,
                max_concurrency=2,
                max_origin_requests=10,
            ),
        )
    assert hold_http.sibling_cancelled is True

    store = phs_capture.PrimeHealthCaptureStore(artifact_root, "root-phs-hold")
    plan_id = phs_capture._plan_identity(specs, points, is_presplit_dense_metros=False)
    capture_db = store.open_db(plan_id)
    try:
        assert capture_db.origin_requests() == 2
    finally:
        capture_db.close()

    probe_http = _BatchSizeProbeHTTP()
    with pytest.raises(
        PrimeHealthServicesDirectoryError,
        match="prime_health_services_directory_request_budget_exceeded",
    ):
        await capture_prime_health_services_directory(
            root_run_id="root-phs-budget",
            options=PrimeHealthCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=lambda *_a, **_kw: probe_http,
                network_specs=specs,
                zip_points=points,
                is_presplit_dense_metros=False,
                initial_concurrency=5,
                max_concurrency=6,
                max_origin_requests=3,
            ),
        )
    assert probe_http.calls == 3
