# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive subdivision, 50-egress proxy rotation/fail-closed, replay, and integration tests for Zelis."""

from __future__ import annotations

import gzip
import importlib
import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import unquote

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process import zelis_directory_capture as zelis_capture
from process import zelis_directory_integration as zelis_directory
from process.ext.source_http_proxy import (
    POLICY_ENV,
    POOL_ENV,
    SourceProxyConfig,
    SourceProxySelection,
    SourceProxyUnavailable,
)
from process.zelis_directory_capture import ZelisCaptureOptions, capture_zelis_directory
from process.zelis_directory_contract import (
    ACCEPT_HEADER,
    ADAPTER_ID,
    BROWSER_USER_AGENT,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    ORIGIN_URL,
    REFERER_URL,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    ZelisDirectoryError,
    build_states_url,
    parse_provider_entry,
)
from process.zelis_directory_http import ZelisHTTPTransport
from process.zelis_directory_store import ZelisCaptureStore, ZelisPartition, make_partition_key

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
        body: bytes = b"[]",
        *,
        content_type: str = "application/json",
        headers: dict[str, str] | None = None,
    ):
        self.status = status
        self.headers = {"Content-Type": content_type, **(headers or {})}
        self.content = _FakeChunkedContent([body])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeProxyBinding:
    def __init__(self, proxy_ids: list[str]):
        self._proxy_ids = list(proxy_ids)
        self.deferred: list[tuple[str, str]] = []
        self.observed_latencies: list[tuple[str, float]] = []
        self._deferred_ids: set[str] = set()

    def select(self, _target_url: str, _cursor_key: str, excluded_ids: frozenset[str]) -> SourceProxySelection:
        eligible_ids = [pid for pid in self._proxy_ids if pid not in excluded_ids and pid not in self._deferred_ids]
        if not eligible_ids:
            raise SourceProxyUnavailable(None)
        chosen = eligible_ids[0]
        return SourceProxySelection(proxy_id=chosen, request_options={"proxy": f"https://{chosen}.proxy.test:8443"})

    def defer(self, proxy_id: str, boundary: str) -> None:
        self._deferred_ids.add(proxy_id)
        self.deferred.append((proxy_id, boundary))

    def observe_latency(self, proxy_id: str, elapsed_ms: float) -> None:
        self.observed_latencies.append((proxy_id, elapsed_ms))

    def cooldown_snapshot(self) -> dict[str, str]:
        return {pid: boundary for pid, boundary in self.deferred}


class _FakeSession:
    def __init__(self, handler):
        self._handler = handler
        self.calls: list[dict[str, object]] = []

    def get(self, url: str, **kwargs):
        self.calls.append({"url": url, **kwargs})
        return self._handler(url, kwargs)


def _make_provider_entry(
    first: str, last: str, *, state: str, county: str, is_hospital: bool = False
) -> dict[str, str]:
    if is_hospital:
        return {
            "providername": f"{last} MEDICAL CENTER",
            "providerfirstname": "",
            "providerlastname": "",
            "provideraddress": "100 HOSPITAL DR",
            "providercity": "METRO",
            "providerstate": state,
            "providerzip": "90001",
            "providerphone": "5550001111",
            "providertype": "Hospital",
            "providercounty": county,
        }
    return {
        "providername": f"{first} {last}, MD",
        "providerfirstname": first,
        "providerlastname": last,
        "provideraddress": f"10 {last} ST",
        "providercity": "METRO",
        "providerstate": state,
        "providerzip": "90001",
        "providerphone": "5550002222",
        "providertype": "Family Medicine",
        "providergender": "F",
        "provideracceptnewpatients": "Y",
        "providercounty": county,
    }


def _ca_physician_stub_entries(county: str, prefix: str) -> list[dict[str, str]]:
    if county == "X":
        return [
            _make_provider_entry("ALICE", "ADAMS", state="CA", county="LOS ANGELES"),
            _make_provider_entry("AMY", "ANDERSON", state="CA", county="LOS ANGELES"),
        ]
    if county == "NAPA":
        return [_make_provider_entry("NORA", "NAPA", state="CA", county="NAPA")]
    entries_by_prefix = {
        "X": [
            _make_provider_entry("ALICE", "ADAMS", state="CA", county="LOS ANGELES"),
            _make_provider_entry("AMY", "ANDERSON", state="CA", county="LOS ANGELES"),
        ],
        "A": [
            _make_provider_entry("ALICE", "ADAMS", state="CA", county="LOS ANGELES"),
            _make_provider_entry("AARON", "AARONSON", state="CA", county="LOS ANGELES"),
        ],
        "AA": [_make_provider_entry("AARON", "AARONSON", state="CA", county="LOS ANGELES")],
        "AD": [_make_provider_entry("ALICE", "ADAMS", state="CA", county="LOS ANGELES")],
        "B": [_make_provider_entry("BOB", "BAKER", state="CA", county="LOS ANGELES")],
        "XU": [_make_provider_entry("WEI", "XU", state="CA", county="LOS ANGELES")],
    }
    return entries_by_prefix.get(prefix, []) if county == "LOS ANGELES" else []


class _AdaptiveStubTransport:
    """Deterministic stub transport exercising state -> county -> letter -> 2-letter subdivision."""

    def __init__(self, requested_urls: list[str]):
        self.origin_requests = 0
        self._requested_urls = requested_urls

    async def get_json_bytes(self, url: str) -> tuple[bytes, str]:
        """Return synthetic state, county, and search JSON payloads based on Zelis URL segments."""
        self.origin_requests += 1
        self._requested_urls.append(url)
        if url.endswith("/api/state/GetStateShortName/"):
            body = json.dumps(
                [{"stateID": 1, "states": "AK"}, {"stateID": 2, "states": "WY"}, {"stateID": 3, "states": "CA"}]
            ).encode("utf-8")
            return body, "a" * 64
        if url.endswith("/api/state/GetCounties/3"):
            return json.dumps([{"county": "LOS ANGELES"}, {"county": "NAPA"}]).encode("utf-8"), "b" * 64

        parts = url.split("/location/")[1].split("/")
        endpoint = url.split("/api/directory/")[1].split("/location/")[0]
        state, county, prefix = parts[2], unquote(parts[3]), unquote(parts[6])
        if state == "AK":
            return b"[]", "c" * 64
        if state == "WY":
            if endpoint == "providersearch":
                return json.dumps([_make_provider_entry("JANE", "WYOMING", state="WY", county="LARAMIE")]).encode(
                    "utf-8"
                ), "d" * 64
            if endpoint == "hospitalsearch":
                return json.dumps(
                    [_make_provider_entry("", "WYOMING", state="WY", county="LARAMIE", is_hospital=True)]
                ).encode("utf-8"), "e" * 64
            return b"[]", "f" * 64
        if state == "CA" and endpoint == "providersearch":
            return json.dumps(_ca_physician_stub_entries(county, prefix)).encode("utf-8"), "1" * 64
        if state == "CA" and endpoint == "faciltitysearch":
            return json.dumps(
                [_make_provider_entry("", "PACIFIC", state="CA", county="NAPA", is_hospital=True)]
            ).encode("utf-8"), "9" * 64
        return b"[]", "0" * 64

    def transport_snapshot(self) -> dict[str, int]:
        """Return synthetic transport metrics."""
        return {"origin_requests": self.origin_requests, "proxy_deferrals": 0, "distinct_proxies_used": 1}


@pytest.mark.asyncio
async def test_proxy_headers_rotation_and_fail_closed_exhaustion() -> None:
    """Verify mandatory headers, proxy rotation on 403/429/HTML challenge, and fail-closed exhaustion."""
    binding = _FakeProxyBinding(["p1", "p2", "p3"])
    pauses: list[tuple[str, dict]] = []

    async def _pause(boundary: str, cooldowns: dict) -> None:
        pauses.append((boundary, cooldowns))

    async def _no_wait(_seconds: float) -> None:
        return None

    responses_by_proxy = {
        "https://p1.proxy.test:8443": _FakeResponse(403, b"Forbidden", content_type="text/html"),
        "https://p2.proxy.test:8443": _FakeResponse(429, b"Rate Limited", headers={"Retry-After": "15"}),
        "https://p3.proxy.test:8443": _FakeResponse(200, b'[{"stateID": 1, "states": "WY"}]'),
    }
    session = _FakeSession(lambda _url, kwargs: responses_by_proxy[kwargs["proxy"]])
    transport = ZelisHTTPTransport(
        binding, pause=_pause, overrides_by_key={"session": session, "wait": _no_wait, "min_interval": 0.0}
    )
    body, _sha = await transport.get_json_bytes(build_states_url())
    assert json.loads(body.decode("utf-8")) == [{"stateID": 1, "states": "WY"}]
    assert len(session.calls) == 3
    for call in session.calls:
        headers_map = call["headers"]
        assert headers_map["User-Agent"] == BROWSER_USER_AGENT
        assert headers_map["Origin"] == ORIGIN_URL
        assert headers_map["Referer"] == REFERER_URL
        assert headers_map["Accept"] == ACCEPT_HEADER
    assert [pid for pid, _ in binding.deferred] == ["p1", "p2"]
    assert len(pauses) == 1

    all_blocked_binding = _FakeProxyBinding(["p1", "p2"])
    blocked_session = _FakeSession(
        lambda _url, kwargs: (
            _FakeResponse(403, b"Access Denied", content_type="text/html")
            if kwargs["proxy"] == "https://p1.proxy.test:8443"
            else _FakeResponse(200, b"<html><body>Challenge</body></html>", content_type="text/html")
        )
    )
    blocked_transport = ZelisHTTPTransport(
        all_blocked_binding,
        pause=_pause,
        overrides_by_key={"session": blocked_session, "wait": _no_wait, "min_interval": 0.0},
    )
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_all_proxies_challenged"):
        await blocked_transport.get_json_bytes(build_states_url())
    assert [pid for pid, _ in all_blocked_binding.deferred] == ["p1", "p2"]


def _forbid_transport(*_args, **_kwargs):
    raise AssertionError("retry must not construct transport when retained capture exists")


async def _stub_adams_npi(_offices_by_id, clinician_entries):
    return [
        (oid, pid, "1234567893" if cmap["ProviderLastName"] == "ADAMS" else None, "tier_1a_address_key")
        for oid, pid, _state, cmap in clinician_entries
    ]


@pytest.mark.asyncio
async def test_adaptive_subdivision_and_retained_replay(tmp_path: Path) -> None:
    """Verify state -> county -> letter -> 2-letter subdivision and zero-fetch retained replay."""
    requested_urls: list[str] = []
    options = ZelisCaptureOptions(
        artifact_root=tmp_path,
        network_slugs=("4most-medical",),
        max_concurrency=4,
        transport_factory=lambda *_a, **_kw: _AdaptiveStubTransport(requested_urls),
        npi_resolver=_stub_adams_npi,
        cap_threshold=2,
    )
    completed = await capture_zelis_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="run-zelis-adaptive-1",
        proxy_binding=_FakeProxyBinding(["p1"]),
        options=options,
    )
    assert not any("/GetCounties/1" in url or "/GetCounties/2" in url for url in requested_urls)
    assert sum("/GetCounties/3" in url for url in requested_urls) == 1
    assert any("/faciltitysearch/location/1/8/CA/X/" in url for url in requested_urls)
    assert any("/providersearch/location/1/8/CA/LOS%20ANGELES/X/X/AA/X/X/X/0" in url for url in requested_urls)
    assert any("/providersearch/location/1/8/CA/LOS%20ANGELES/X/X/XU/X/X/X/0" in url for url in requested_urls)

    prac_surnames = {
        entry["name"][0]["family"] for entry in completed.iter_resources() if entry["resourceType"] == "Practitioner"
    }
    assert prac_surnames == {"WYOMING", "NAPA", "ADAMS", "ANDERSON", "AARONSON", "BAKER", "XU"}
    assert completed.proof["partition_summary"]["partitions_pending"] == 0
    assert completed.proof["partition_summary"]["partitions_split"] == 3

    replay_options = ZelisCaptureOptions(
        artifact_root=tmp_path,
        network_slugs=("4most-medical",),
        transport_factory=_forbid_transport,
        npi_resolver=_stub_adams_npi,
        cap_threshold=2,
    )
    replayed = await capture_zelis_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="run-zelis-adaptive-1",
        proxy_binding=_FakeProxyBinding(["p1"]),
        require_retained=True,
        options=replay_options,
    )
    assert replayed.capture_id == completed.capture_id
    assert replayed.resource_counts == completed.resource_counts

    with pytest.raises(ZelisDirectoryError, match="zelis_directory_retained_capture_required"):
        await capture_zelis_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="run-zelis-missing",
            proxy_binding=_FakeProxyBinding(["p1"]),
            require_retained=True,
            options=replay_options,
        )


def test_registration_hooks_and_proxy_requirement(monkeypatch) -> None:
    """Verify Zelis is wired into all 4 registration hooks and enforces REQUIRES_PROXY."""
    assert zelis_directory.REQUIRES_PROXY is True
    assert zelis_directory in source_selection.LOCATOR_ADAPTERS
    assert SOURCE_ID in source_selection.DIRECTORY_SOURCE_IDS
    assert TRANSPORT in source_selection.DIRECTORY_FETCH_MODES

    source_map = zelis_directory.source_row("2026-04-01T00:00:00Z")
    assert zelis_directory.is_source(source_map) is True
    assert source_selection.search_directory_adapter(source_map) is zelis_directory
    assert source_selection.requires_verified_session(directory, source_map) is True
    assert zelis_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }

    checkpoint = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        canonical_api_base=ENDPOINT_SCOPE,
        retry_of_run_id="run-parent",
    )
    assert failure_control.retry_locator(checkpoint) is zelis_capture

    monkeypatch.setattr(
        "api.provider_directory_sources.has_fresh_source_route",
        lambda sid, scope: sid == SOURCE_ID and scope == ENDPOINT_SCOPE,
    )
    catalog_map = provider_directory_source_catalog()
    zelis_entries = [entry for entry in catalog_map["items"] if entry["entry_id"] == ENTRY_ID]
    assert len(zelis_entries) == 1
    assert zelis_entries[0]["owner_id"] == "zelis"
    assert zelis_entries[0]["source_ids"] == [SOURCE_ID]
    assert zelis_entries[0]["canonical_base"] == ENDPOINT_SCOPE
    assert zelis_entries[0]["resource_profile"] == "M5"
    assert zelis_entries[0]["runnable"] is True


class _FlakyResumeTransport:
    """Fail once on WY physician search to verify SQLite checkpoint resumption."""

    def __init__(self, seen_urls: list[str], fail_state_by_key: dict[str, int]):
        self.origin_requests = 0
        self._seen_urls = seen_urls
        self._fail_state_by_key = fail_state_by_key

    async def get_json_bytes(self, url: str) -> tuple[bytes, str]:
        """Serve AK/WY payloads and inject one interruption on WY providersearch."""
        self.origin_requests += 1
        self._seen_urls.append(url)
        if url.endswith("/api/state/GetStateShortName/"):
            return json.dumps([{"stateID": 1, "states": "AK"}, {"stateID": 2, "states": "WY"}]).encode(
                "utf-8"
            ), "a" * 64
        if "/WY/" in url and "providersearch" in url and self._fail_state_by_key["remaining"] > 0:
            self._fail_state_by_key["remaining"] -= 1
            raise ZelisDirectoryError("zelis_directory_simulated_interrupt")
        if "/AK/" in url and "providersearch" in url:
            return json.dumps([_make_provider_entry("JANE", "ALASKA", state="AK", county="ANCHORAGE")]).encode(
                "utf-8"
            ), "b" * 64
        if "/WY/" in url and "hospitalsearch" in url:
            return json.dumps(
                [_make_provider_entry("", "WYOMING", state="WY", county="LARAMIE", is_hospital=True)]
            ).encode("utf-8"), "c" * 64
        return b"[]", "d" * 64

    def transport_snapshot(self) -> dict[str, int]:
        """Return synthetic transport metrics."""
        return {"origin_requests": self.origin_requests, "proxy_deferrals": 0, "distinct_proxies_used": 1}


async def _async_return(completed_capture):
    return completed_capture


async def _verify_import_group_proxy_and_persist(monkeypatch, completed) -> None:
    source_record_map = {
        **zelis_directory.source_row("2026-04-01T00:00:00Z"),
        "_endpoint_dataset_id": "ds-zelis-1",
        "_resource_hash_contract": "canonical-v1",
        "_pagination_checkpoint_context": SimpleNamespace(
            acquisition_root_run_id="run-zelis-resume-1",
            dataset_id="ds-zelis-1",
            retry_of_run_id="run-zelis-resume-1",
        ),
    }
    persisted_by_model: dict[str, int] = {}

    async def _noop_cancel() -> None:
        return None

    async def _persist(model, entries) -> int:
        model_name = getattr(model, "__name__", str(model))
        persisted_by_model[model_name] = persisted_by_model.get(model_name, 0) + len(entries)
        return len(entries)

    no_proxy_scope = SimpleNamespace(credentials={}, bindings={}, enabled=lambda _r: False)
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: no_proxy_scope)
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_proxy_required"):
        await zelis_directory.import_group(
            directory,
            source_record_map,
            run_id="run-zelis-resume-2",
            persist=_persist,
            progress_callback=None,
            cancel_check=_noop_cancel,
        )

    valid_scope = SimpleNamespace(
        credentials={},
        bindings={SOURCE_ID: _FakeProxyBinding(["p1"])},
        enabled=lambda _r: True,
        record_destination_hold=lambda _b, _c: None,
    )
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: valid_scope)
    monkeypatch.setattr(zelis_capture, "capture_zelis_directory", lambda **_kwargs: _async_return(completed))
    source_ids, diagnostics_by_family, written_by_family, *_rest = await zelis_directory.import_group(
        directory,
        source_record_map,
        run_id="run-zelis-resume-2",
        persist=_persist,
        progress_callback=None,
        cancel_check=_noop_cancel,
    )
    assert source_ids == [SOURCE_ID]
    assert written_by_family == completed.resource_counts
    assert all(written_by_family[family] > 0 for family in RESOURCE_TYPES)
    assert all(diagnostics_by_family[family]["complete"] is True for family in RESOURCE_TYPES)
    assert sum(persisted_by_model.values()) == sum(written_by_family.values())


@pytest.mark.asyncio
async def test_resumable_capture_and_import_group_persistence(tmp_path: Path, monkeypatch) -> None:
    """Verify interrupted capture resumes only pending partitions and import_group persists M5."""
    seen_urls: list[str] = []
    fail_state_by_key = {"remaining": 1}

    async def _stub_npi(_offices, clinician_entries):
        return [(oid, pid, "1234567893", "tier_1a_address_key") for oid, pid, _st, _c in clinician_entries]

    opts = ZelisCaptureOptions(
        artifact_root=tmp_path,
        network_slugs=("4most-medical",),
        max_concurrency=1,
        transport_factory=lambda *_a, **_kw: _FlakyResumeTransport(seen_urls, fail_state_by_key),
        npi_resolver=_stub_npi,
    )
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_simulated_interrupt"):
        await capture_zelis_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="run-zelis-resume-1",
            proxy_binding=_FakeProxyBinding(["p1"]),
            options=opts,
        )
    initial_urls = list(seen_urls)
    assert any("/GetStateShortName/" in url for url in initial_urls)
    assert any("/providersearch/location/1/8/AK/" in url for url in initial_urls)
    seen_urls.clear()

    completed = await capture_zelis_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="run-zelis-resume-1",
        proxy_binding=_FakeProxyBinding(["p1"]),
        require_retained=True,
        options=opts,
    )
    assert not any("/GetStateShortName/" in url for url in seen_urls)
    assert not any("/providersearch/location/1/8/AK/" in url for url in seen_urls)
    assert any("/WY/" in url for url in seen_urls)
    assert completed.proof["origin_requests"] == len(initial_urls) + len(seen_urls)

    await _verify_import_group_proxy_and_persist(monkeypatch, completed)


def _real_proxy_binding(monkeypatch, proxy_ids: list[str]):
    policy_by_field = {
        "version": 1,
        "revision": "pol-zelis-1",
        "sources": [{"source_id": SOURCE_ID, "endpoint_scope": ENDPOINT_SCOPE, "use_proxy": True}],
    }
    pool_by_field = {
        "version": 1,
        "revision": "pool-zelis-1",
        "proxies": [{"id": pid, "url": f"https://user:pass@{pid}.proxy.test:8443"} for pid in proxy_ids],
    }
    monkeypatch.setenv(POLICY_ENV, json.dumps(policy_by_field))
    monkeypatch.setenv(POOL_ENV, json.dumps(pool_by_field))
    config = SourceProxyConfig.from_environment()
    binding = config.bind(SOURCE_ID, ENDPOINT_SCOPE)
    assert binding is not None
    return config, binding


@pytest.mark.asyncio
async def test_proxy_stateless_selection_and_429_cooldown_wait(monkeypatch) -> None:
    """Verify non-sticky proxy selection and bounded wait on mixed 403/429 pool cooldown."""
    config, binding = _real_proxy_binding(monkeypatch, ["p1", "p2"])
    session = _FakeSession(lambda _url, _kw: _FakeResponse(200, b'[{"stateID": 1, "states": "WY"}]'))

    async def _no_wait(_seconds: float) -> None:
        return None

    transport = ZelisHTTPTransport(
        binding, overrides_by_key={"session": session, "wait": _no_wait, "min_interval": 0.0}
    )
    for _ in range(5):
        await transport.get_json_bytes(build_states_url())
    assert config._assignments_by_cursor == {}

    config_mix, binding_mix = _real_proxy_binding(monkeypatch, ["p1", "p2"])
    binding_mix.defer("p2", (datetime.now(UTC) + timedelta(seconds=10)).isoformat().replace("+00:00", "Z"))
    waited_seconds: list[float] = []

    async def _advance_cooldown(seconds: float) -> None:
        waited_seconds.append(seconds)
        config_mix._cooldowns_by_route[(("https", "providerdirectoryapi.ns.zelis.com", 443), "p2")] = datetime.now(
            UTC
        ) - timedelta(seconds=1)

    mix_session = _FakeSession(
        lambda _url, kwargs: (
            _FakeResponse(403, b"Blocked", content_type="text/html")
            if "p1.proxy.test" in kwargs["proxy"]
            else _FakeResponse(200, b'[{"stateID": 1, "states": "WY"}]')
        )
    )
    mix_transport = ZelisHTTPTransport(
        binding_mix,
        overrides_by_key={"session": mix_session, "wait": _advance_cooldown, "min_interval": 0.0},
    )
    body, _sha = await mix_transport.get_json_bytes(build_states_url())
    assert json.loads(body.decode("utf-8")) == [{"stateID": 1, "states": "WY"}]
    assert len(waited_seconds) == 1 and waited_seconds[0] >= 5.0


@pytest.mark.asyncio
async def test_proxy_recheck_blocks_dispatch_after_wait_deferral(monkeypatch) -> None:
    """Verify routes deferred during pacing waits are rejected before session.get."""
    _cfg_wait, binding_wait = _real_proxy_binding(monkeypatch, ["p1", "p2"])
    sent_proxies: list[str] = []

    async def _no_wait(_seconds: float) -> None:
        return None

    def _wait_session_handler(_url: str, kwargs: dict) -> _FakeResponse:
        sent_proxies.append(str(kwargs["proxy"]))
        return _FakeResponse(200, b'[{"stateID": 1, "states": "WY"}]')

    wait_transport = ZelisHTTPTransport(
        binding_wait,
        overrides_by_key={
            "session": _FakeSession(_wait_session_handler),
            "wait": _no_wait,
            "min_interval": 0.01,
            "clock": lambda: 100.0,
        },
    )
    first_selection = wait_transport._select_from_binding(build_states_url(), set())
    wait_hook_calls: list[bool] = []

    async def _defer_during_wait(_seconds: float) -> None:
        wait_hook_calls.append(True)
        binding_wait.defer(
            first_selection.proxy_id,
            (datetime.now(UTC) + timedelta(seconds=60)).isoformat().replace("+00:00", "Z"),
        )

    wait_transport.wait = _defer_during_wait
    await wait_transport.slots.reserve_send_delay()
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_proxy_throttled"):
        await wait_transport._send_once(build_states_url(), first_selection)
    assert wait_hook_calls == [True]
    assert sent_proxies == []
    assert wait_transport.origin_requests == 0


@pytest.mark.asyncio
async def test_challenge_rotation_limit_distinguished_from_pool_exhaustion(monkeypatch) -> None:
    """Verify hitting rotation cap with eligible routes left raises retries_exhausted, not all_challenged."""
    _cfg, binding = _real_proxy_binding(monkeypatch, ["p1", "p2", "p3", "p4"])

    async def _no_wait(_seconds: float) -> None:
        return None

    blocked_session = _FakeSession(lambda _url, _kw: _FakeResponse(403, b"Blocked", content_type="text/html"))
    transport = ZelisHTTPTransport(
        binding,
        overrides_by_key={
            "session": blocked_session,
            "wait": _no_wait,
            "min_interval": 0.0,
            "max_challenge_rotations": 2,
        },
    )
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_request_retries_exhausted"):
        await transport.get_json_bytes(build_states_url())
    assert len(blocked_session.calls) == 2

    _cfg_small, binding_small = _real_proxy_binding(monkeypatch, ["p1", "p2"])
    small_transport = ZelisHTTPTransport(
        binding_small,
        overrides_by_key={
            "session": blocked_session,
            "wait": _no_wait,
            "min_interval": 0.0,
            "max_challenge_rotations": 2,
        },
    )
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_all_proxies_challenged"):
        await small_transport.get_json_bytes(build_states_url())


async def _stub_single_npi(_offices, clinician_entries):
    return [(oid, pid, "1234567893", "tier_1a_address_key") for oid, pid, _st, _c in clinician_entries]


@pytest.mark.asyncio
async def test_origin_budget_carryover_across_interrupted_attempts(tmp_path: Path) -> None:
    """Verify request counts persist across failures and reduce the resumed budget."""
    seen_urls: list[str] = []
    fail_state_by_key = {"remaining": 1}
    recorded_budgets: list[int] = []

    def _capturing_factory(*_args, **kwargs):
        recorded_budgets.append(int(kwargs["max_requests"]))
        return _FlakyResumeTransport(seen_urls, fail_state_by_key)

    opts = ZelisCaptureOptions(
        artifact_root=tmp_path,
        network_slugs=("4most-medical",),
        max_concurrency=1,
        max_origin_requests=20,
        transport_factory=_capturing_factory,
        npi_resolver=_stub_single_npi,
    )
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_simulated_interrupt"):
        await capture_zelis_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="run-zelis-budget-1",
            proxy_binding=_FakeProxyBinding(["p1"]),
            options=opts,
        )
    first_attempt_requests = len(seen_urls)
    assert recorded_budgets == [20]

    completed = await capture_zelis_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="run-zelis-budget-1",
        proxy_binding=_FakeProxyBinding(["p1"]),
        require_retained=True,
        options=opts,
    )
    assert recorded_budgets == [20, 20 - first_attempt_requests]
    assert completed.proof["origin_requests"] == len(seen_urls)


@pytest.mark.asyncio
async def test_corrupted_retained_gzip_regenerates_or_fails_closed(tmp_path: Path) -> None:
    """Verify tampered gzip files regenerate from intact SQLite and fail closed without it."""
    seen_urls: list[str] = []
    opts = ZelisCaptureOptions(
        artifact_root=tmp_path,
        network_slugs=("4most-medical",),
        max_concurrency=1,
        transport_factory=lambda *_a, **_kw: _FlakyResumeTransport(seen_urls, {"remaining": 0}),
        npi_resolver=_stub_single_npi,
    )
    completed = await capture_zelis_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="run-zelis-regen-1",
        proxy_binding=_FakeProxyBinding(["p1"]),
        options=opts,
    )
    loc_path = completed.path / "normalized" / "Location.ndjson.gz"
    with gzip.open(loc_path, "wb") as gz_handle:
        gz_handle.write(b'{"resourceType":"Location","id":"tampered"}\n')
    regen_opts = ZelisCaptureOptions(
        artifact_root=tmp_path,
        network_slugs=("4most-medical",),
        transport_factory=_forbid_transport,
        npi_resolver=_stub_single_npi,
    )
    regenerated = await capture_zelis_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="run-zelis-regen-1",
        proxy_binding=_FakeProxyBinding(["p1"]),
        require_retained=True,
        options=regen_opts,
    )
    assert regenerated.proof["retained_raw_reused"] is True
    assert regenerated.resource_counts == completed.resource_counts

    (regenerated.path / "capture.sqlite").unlink()
    with gzip.open(loc_path, "wb") as gz_handle:
        gz_handle.write(b'{"resourceType":"Location","id":"tampered-again"}\n')
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_normalized_output_changed"):
        await capture_zelis_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="run-zelis-regen-1",
            proxy_binding=_FakeProxyBinding(["p1"]),
            require_retained=True,
            options=regen_opts,
        )


def test_store_effective_state_dedup(tmp_path: Path) -> None:
    """Verify raw_rows keeps blank-state rows distinct per state while deduping explicit states."""
    store = ZelisCaptureStore(tmp_path, "run-store-state-1", "plan-v1")
    store.acquire_lock()
    try:
        blank_entry = parse_provider_entry(
            {
                "providername": "SHARED CLINIC",
                "provideraddress": "100 MAIN ST",
                "providercity": "PORTLAND",
                "providerstate": "",
                "providerzip": "97201",
            }
        )
        explicit_entry = parse_provider_entry(
            {
                "providername": "BORDER CLINIC",
                "provideraddress": "200 RIVER RD",
                "providercity": "VANCOUVER",
                "providerstate": "WA",
                "providerzip": "98660",
            }
        )
        or_part = ZelisPartition(
            make_partition_key("4most-medical", "facility", "OR", "", ""), "4most-medical", "facility", "OR", "", "", 0
        )
        wa_part = ZelisPartition(
            make_partition_key("4most-medical", "facility", "WA", "", ""), "4most-medical", "facility", "WA", "", "", 0
        )
        store.enqueue_partitions([or_part, wa_part])
        store.record_partition_outcome(
            or_part, [blank_entry, explicit_entry], status="complete", response_sha256="a" * 64, child_partitions=[]
        )
        store.record_partition_outcome(
            wa_part, [blank_entry, explicit_entry], status="complete", response_sha256="b" * 64, child_partitions=[]
        )
        raw_entries = list(store.iter_raw_entries())
        shared_states = sorted(st for _s, _k, st, entry in raw_entries if entry["providername"] == "SHARED CLINIC")
        border_states = sorted(st for _s, _k, st, entry in raw_entries if entry["providername"] == "BORDER CLINIC")
        assert shared_states == ["OR", "WA"]
        assert border_states == ["WA"]
    finally:
        store.release_lock()


class _TrackedSqliteConnection:
    def __init__(self, inner, closed_flags: list[bool]):
        self._inner = inner
        self._closed_flags = closed_flags

    def __getattr__(self, name: str):
        return getattr(self._inner, name)

    def __enter__(self):
        return self._inner.__enter__()

    def __exit__(self, *args):
        return self._inner.__exit__(*args)

    def close(self) -> None:
        self._closed_flags.append(True)
        self._inner.close()


def test_store_init_failure_closes_sqlite_connection(tmp_path: Path, monkeypatch) -> None:
    """Verify _open_db closes its local SQLite connection if capture_id mismatches."""
    seed_store = ZelisCaptureStore(tmp_path, "run-store-close-1", "plan-v1")
    seed_store.acquire_lock()
    try:
        seed_store.set_meta("capture_id", "mismatched-capture-id")
    finally:
        seed_store.release_lock()

    closed_flags: list[bool] = []
    real_connect = sqlite3.connect
    monkeypatch.setattr(
        sqlite3,
        "connect",
        lambda *args, **kwargs: _TrackedSqliteConnection(real_connect(*args, **kwargs), closed_flags),
    )
    bad_store = ZelisCaptureStore(tmp_path, "run-store-close-1", "plan-v1")
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_capture_identity_changed"):
        bad_store.acquire_lock()
    assert closed_flags == [True]
    assert bad_store.connection is None


@pytest.mark.asyncio
async def test_raw_checkpoint_tampering_fails_closed_and_preserves_manifest(tmp_path: Path) -> None:
    """Verify deleted or modified SQLite raw rows fail closed without deleting complete.json."""
    seen_urls: list[str] = []
    opts = ZelisCaptureOptions(
        artifact_root=tmp_path,
        network_slugs=("4most-medical",),
        max_concurrency=1,
        transport_factory=lambda *_a, **_kw: _FlakyResumeTransport(seen_urls, {"remaining": 0}),
        npi_resolver=_stub_single_npi,
    )
    completed = await capture_zelis_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="run-zelis-tamper-1",
        proxy_binding=_FakeProxyBinding(["p1"]),
        options=opts,
    )
    complete_path = completed.path / "complete.json"
    original_manifest = complete_path.read_text(encoding="utf-8")

    with sqlite3.connect(str(completed.path / "capture.sqlite")) as conn:
        first_row = conn.execute("SELECT rowid, entry_json FROM raw_rows LIMIT 1").fetchone()
        assert first_row is not None
        tampered_json = first_row[1].replace("ANCHORAGE", "TAMPERED")
        if tampered_json == first_row[1]:
            tampered_json = first_row[1].replace("LARAMIE", "TAMPERED")
        conn.execute("UPDATE raw_rows SET entry_json = ? WHERE rowid = ?", (tampered_json, first_row[0]))

    regen_opts = ZelisCaptureOptions(
        artifact_root=tmp_path,
        network_slugs=("4most-medical",),
        transport_factory=_forbid_transport,
        npi_resolver=_stub_single_npi,
    )
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_raw_checkpoint_changed"):
        await capture_zelis_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="run-zelis-tamper-1",
            proxy_binding=_FakeProxyBinding(["p1"]),
            require_retained=True,
            options=regen_opts,
        )
    assert complete_path.read_text(encoding="utf-8") == original_manifest

    with sqlite3.connect(str(completed.path / "capture.sqlite")) as conn:
        conn.execute("DELETE FROM raw_rows WHERE rowid = ?", (first_row[0],))
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_raw_checkpoint_changed"):
        await capture_zelis_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="run-zelis-tamper-1",
            proxy_binding=_FakeProxyBinding(["p1"]),
            require_retained=True,
            options=regen_opts,
        )
    assert complete_path.read_text(encoding="utf-8") == original_manifest


@pytest.mark.asyncio
async def test_transport_closes_even_when_request_count_persistence_fails(tmp_path: Path, monkeypatch) -> None:
    """Verify transport.close() runs even if SQLite request-count persistence raises in finally."""
    closed_flags: list[bool] = []

    class _ClosableFailingTransport:
        def __init__(self, *_args, **_kwargs):
            self.origin_requests = 1

        async def get_json_bytes(self, _url: str):
            raise ZelisDirectoryError("zelis_directory_simulated_interrupt")

        async def close(self) -> None:
            closed_flags.append(True)

    monkeypatch.setattr(
        ZelisCaptureStore, "set_meta", lambda *_a, **_kw: (_ for _ in ()).throw(sqlite3.OperationalError("readonly"))
    )
    opts = ZelisCaptureOptions(
        artifact_root=tmp_path,
        network_slugs=("4most-medical",),
        transport_factory=_ClosableFailingTransport,
        npi_resolver=_stub_single_npi,
    )
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        await capture_zelis_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="run-zelis-close-1",
            proxy_binding=_FakeProxyBinding(["p1"]),
            options=opts,
        )
    assert closed_flags == [True]
