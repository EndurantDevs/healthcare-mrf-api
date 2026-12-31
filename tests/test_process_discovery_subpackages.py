# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the extracted discovery http, sources, storage, orchestration, and resolver subpackages."""

from __future__ import annotations

import datetime as dt
import logging
import pickle
import subprocess
import sys
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from process import mrf_source_discovery as facade
from process.discovery import http as discovery_http
from process.discovery import orchestration as discovery_orchestration
from process.discovery import resolvers as discovery_resolvers
from process.discovery import sources as discovery_sources
from process.discovery import storage as discovery_storage
from process.discovery.models import CrawlTarget, SourceCandidate

_STANDALONE_SUBMODULES = (
    "process.discovery.http",
    "process.discovery.http.session",
    "process.discovery.http.json_io",
    "process.discovery.http.fetch",
    "process.discovery.sources",
    "process.discovery.sources.config",
    "process.discovery.sources.master_list",
    "process.discovery.sources.private_context",
    "process.discovery.storage",
    "process.discovery.storage.rows",
    "process.discovery.storage.toc_rows",
    "process.discovery.storage.persistence",
    "process.discovery.orchestration",
    "process.discovery.orchestration.dispatch",
    "process.discovery.orchestration.resolve_targets",
    "process.discovery.orchestration.batch",
    "process.discovery.orchestration.command",
    "process.discovery.resolvers.uhc_highmark",
    "process.discovery.resolvers.html_directories",
    "process.discovery.resolvers.wordpress_ebms",
    "process.discovery.resolvers.humana_fchn",
    "process.discovery.resolvers.socrata_cigna",
    "process.discovery.resolvers.bcbs_hcsc",
)


def test_extracted_subpackages_import_standalone_without_facade() -> None:
    """Every extracted discovery submodule imports without eagerly loading the facade."""
    script = "\n".join(
        [
            "import importlib, sys",
            f"for module_name in {_STANDALONE_SUBMODULES!r}:",
            "    importlib.import_module(module_name)",
            "assert 'process.mrf_source_discovery' not in sys.modules",
        ]
    )
    completed = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert completed.returncode == 0, completed.stderr


_EXPECTED_SUBPACKAGE_EXPORTS: tuple[tuple[Any, tuple[str, ...]], ...] = (
    (
        discovery_http,
        (
            "BROWSER_FALLBACK_USER_AGENT",
            "_default_ssl_context",
            "_tcp_connector",
            "_discovery_http_session",
            "_assert_fetch_url_allowed",
            "_assert_public_ip",
            "_head_url",
            "_is_signed",
            "_fetch_text",
            "_fetch_json",
            "_fetch_bytes",
            "_post_form_json_value",
            "_post_json",
            "_loads_mrf_json_value",
            "_json_values_from_zip_bytes",
        ),
    ),
    (
        discovery_sources,
        (
            "DEFAULT_SOURCE_CONFIG",
            "_repo_root",
            "_source_config_path",
            "_platform_resolver_config",
            "_load_seed_list_rows",
            "_private_query_expanded_candidates",
            "parse_master_list",
            "_load_candidates",
            "_is_candidate_text_filter_match",
        ),
    ),
    (
        discovery_storage,
        (
            "DISCOVERY_TABLES",
            "WRITE_BATCH_BYTES",
            "_candidate_to_rows",
            "_merge_payer_candidate_row",
            "_crawl_failed_observation",
            "_toc_plan_row",
            "_toc_file_row",
            "_toc_rows_from_content",
            "_toc_target_file_row",
            "_ensure_catalog_tables",
            "_retag_sources_for_discovery_run",
            "_store_observations",
            "_push_crawl_row_batches",
        ),
    ),
    (
        discovery_orchestration,
        (
            "DiscoverySourceProcessingOptions",
            "DiscoverySourceBatchContext",
            "_configured_crawl_targets",
            "_crawl_targets_for_source",
            "_resolve_crawl_targets",
            "_dedupe_source_rows_for_crawl",
            "_process_discovery_source_record",
            "_run_discovery_source_process",
            "_execute_discovery_source_batch",
            "_DiscoveryCommandState",
            "_execute_discovery_command",
        ),
    ),
    (
        discovery_resolvers,
        (
            "_resolve_uhc_blob_listing",
            "_highmark_script_crawl_targets",
            "_uhc_provider_crawl_targets",
            "_resolve_point32_azure_mrf_directory",
            "_resolve_html_delegated_mrf_links",
            "_resolve_html_mrf_links",
            "_resolve_json_mrf_directory_links",
            "_resolve_wordpress_elfinder_mrf_links",
            "_resolve_ebms_caa_directory",
            "_resolve_humana_pct_file_list",
            "_resolve_fchn_payor_search",
            "_resolve_socrata_data_json_mrf_catalog",
            "_parse_cigna_lookup_targets",
            "_resolve_hcsc_asomrf_landing",
            "_resolve_bcbs_asomrf_filelist",
            "_resolve_bcbs_global_solutions_mrf",
        ),
    ),
)


def test_facade_reexports_extracted_subpackage_objects() -> None:
    """Facade re-exports point directly to the objects owned by each subpackage."""
    for package, symbols in _EXPECTED_SUBPACKAGE_EXPORTS:
        for symbol in symbols:
            assert getattr(facade, symbol) is getattr(package, symbol)


def test_reverse_import_order_from_mrf_payer_identity_succeeds() -> None:
    """Importing process.mrf_payer_identity before the facade resolves all re-exports."""
    probe = (
        "import process.mrf_payer_identity as identity, process.mrf_source_discovery as facade; "
        "assert facade.SOURCE_IDENTITY_AMBIGUOUS == identity.SOURCE_IDENTITY_AMBIGUOUS; "
        "assert facade._store_candidates is identity.store_candidates"
    )
    completed = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=False)
    assert completed.returncode == 0, completed.stderr


def test_sources_repo_root_and_processing_options_pickle_roundtrip() -> None:
    """Extracted _repo_root locates the repository root and options pickle cleanly."""
    expected_root = Path(__file__).resolve().parents[1]
    assert discovery_sources._repo_root() == expected_root
    assert (discovery_sources._repo_root() / facade.DEFAULT_SOURCE_CONFIG).is_file()

    options = facade.DiscoverySourceProcessingOptions(
        test_mode=True,
        check_urls=False,
        crawl=True,
        observation_run_id="run-1",
        max_toc_bytes=1024,
        crawl_target_limit=5,
        target_concurrency=2,
        http_connection_limit=8,
        http_per_host_limit=2,
    )
    restored = pickle.loads(pickle.dumps(options))
    assert restored == options
    assert isinstance(restored, facade.DiscoverySourceProcessingOptions)
    assert isinstance(restored, discovery_orchestration.DiscoverySourceProcessingOptions)


@pytest.mark.asyncio
async def test_http_sources_storage_and_dispatch_respect_facade_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Monkeypatching facade helpers intercepts calls inside extracted subpackages."""
    monkeypatch.setattr(facade, "_incomplete_tls_chain_hosts", lambda: {"patched.example.test"})
    assert discovery_http._request_ssl_kwargs("https://patched.example.test/index.json") == {"ssl": False}
    assert discovery_http._request_ssl_kwargs("https://other.example.test/index.json") == {}

    monkeypatch.setattr(facade, "_canonical_or_none", lambda raw: f"canon::{raw}")
    fixed_now = dt.datetime(2026, 6, 1, 12, 0, 0)
    monkeypatch.setattr(facade, "_utc_now", lambda: fixed_now)
    obs = discovery_storage._crawl_skipped_observation({"source_id": "src-1"}, "https://a.test/toc.json", "skip", "r1")
    assert obs["canonical_url"] == "canon::https://a.test/toc.json"
    assert obs["checked_at"] == fixed_now

    monkeypatch.setattr(facade, "classify_hosting_platform", lambda _url: "patched_platform")
    payer_row, source_row = discovery_storage._candidate_to_rows(
        SourceCandidate(payer_name="Acme", provider="master-list", index_url="https://acme.test/mrf"),
        fixed_now,
    )
    assert payer_row["canonical_name"] == "Acme"
    assert source_row is not None
    assert source_row["hosting_platform"] == "patched_platform"
    assert source_row["canonical_url"] == "canon::https://acme.test/mrf"

    fake_resolver = AsyncMock(
        return_value=[CrawlTarget(source={"source_id": "s1"}, url="https://resolved.test/a.json")]
    )
    monkeypatch.setattr(facade, "_resolve_humana_pct_file_list", fake_resolver)
    dispatched = await discovery_orchestration._configured_crawl_targets(
        {"source_id": "s1"},
        "https://humana.test/list",
        AsyncMock(),
        {"type": "humana_pct_file_list"},
    )
    assert dispatched is not None
    assert [target.url for target in dispatched] == ["https://resolved.test/a.json"]
    fake_resolver.assert_awaited_once()


@pytest.mark.asyncio
async def test_extracted_resolvers_log_redacted_failures_to_facade_logger(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Extracted resolvers log redacted exception class names via the shared discovery logger."""
    caplog.set_level(logging.WARNING, logger="process.mrf_source_discovery")

    async def fail_fetch(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("upstream failed?token=topsecret123")

    monkeypatch.setattr(facade, "_fetch_json_value", fail_fetch)
    bcbs_target = await discovery_resolvers._bcbs_global_solutions_toc_target(
        {"display_name": "BCBS Global"},
        {"url": "https://groupadmin.bcbsglobalsolutions.com/transparency-in-coverage-toc-json.cfm?token=s1"},
        resolved_from_url="https://groupadmin.bcbsglobalsolutions.com/",
        resolver_type="bcbs_global_solutions_mrf",
        toc_max_bytes=1024,
        session=AsyncMock(),
    )
    assert bcbs_target is None
    assert caplog.record_tuples == [
        ("process.mrf_source_discovery", logging.WARNING, "BCBS Global TOC fetch failed (RuntimeError)")
    ]
    assert "topsecret123" not in caplog.text
    assert "s1" not in caplog.text

    caplog.clear()
    monkeypatch.setattr(
        facade,
        "_fetch_text",
        AsyncMock(
            side_effect=[
                '<a href="/payorsearch/home/payordetail/42?token=s2">Detail</a>',
                RuntimeError("detail 500?token=secret456"),
            ]
        ),
    )
    with pytest.raises(ValueError, match="no FCHN MRF links found"):
        await discovery_resolvers._resolve_fchn_payor_search(
            {"source_id": "fchn-1"},
            "https://fchn.example/search",
            {},
            AsyncMock(),
        )
    assert caplog.record_tuples == [
        ("process.mrf_source_discovery", logging.WARNING, "FCHN detail page fetch failed (RuntimeError)")
    ]
    assert "secret456" not in caplog.text
    assert "s2" not in caplog.text


def test_toc_target_plan_fields_preserves_original_types_and_ordering() -> None:
    """_toc_target_plan_fields keeps native non-string values without string coercion."""
    fields = discovery_storage._toc_target_plan_fields(
        {
            "plan_info": [
                {"plan_id": 123, "plan_name": "Alpha", "plan_market_type": 10},
                {"plan_id": 456, "plan_name": "Beta", "plan_market_type": 2},
            ]
        }
    )
    assert fields == {
        "plan_ids": [123, 456],
        "plan_names": ["Alpha", "Beta"],
        "market_types": [2, 10],
    }


@pytest.mark.asyncio
async def test_command_control_events_and_html_links_honor_facade_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Control-event hooks and HTML link extraction honor facade monkeypatches consistently."""
    emitted_statuses: list[str] = []
    flushed_run_ids: list[str] = []

    monkeypatch.setattr(
        facade, "_emit_discovery_control_event", lambda _ctx, *, status, **_kw: emitted_statuses.append(status)
    )
    monkeypatch.setattr(facade, "_flush_discovery_control_events", AsyncMock(side_effect=flushed_run_ids.append))
    monkeypatch.setattr(facade, "enqueue_live_progress", lambda **_kw: None)

    state = discovery_orchestration._DiscoveryCommandState(
        test_mode=True,
        provider=None,
        limit=1,
        source_entity_types=None,
        source_payer_query=None,
        dry_run=False,
        check_urls=False,
        crawl=False,
        probe_files=False,
        file_probe_limit=None,
        file_probe_types=None,
        file_probe_entity_types=None,
        file_probe_payer_query=None,
        max_toc_bytes=1024,
        concurrency=1,
        crawl_target_limit=None,
        run_id=None,
        retry_of_run_id=None,
        mrf_discovery_root_run_id=None,
    )
    discovery_orchestration._normalize_discovery_command_state(state)
    discovery_orchestration._initialize_discovery_command_context(state)
    discovery_orchestration._announce_discovery_run(state)
    await discovery_orchestration._publish_discovery_success(state, "succeeded", dt.datetime(2026, 6, 1, 12, 0, 0), 0)
    assert emitted_statuses == ["running", "succeeded"]
    assert flushed_run_ids == [state.control_run_id]

    patched_target = CrawlTarget(source={"source_id": "s1"}, url="https://patched.example.test/index.json")
    monkeypatch.setattr(facade, "_fetch_text", AsyncMock(return_value="<html></html>"))
    monkeypatch.setattr(facade, "_crawl_targets_from_html_mrf_links", lambda *_args, **_kw: [patched_target])
    resolved = await discovery_resolvers._resolve_html_mrf_links(
        {"source_id": "s1"}, "https://portal.example.test/mrf", {"follow_directory_links": False}, AsyncMock()
    )
    assert resolved == [patched_target]


@pytest.mark.asyncio
async def test_fetch_text_with_session_reevaluates_ssl_kwargs_on_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Browser fallback retry re-evaluates _request_ssl_kwargs instead of reusing stale TLS kwargs."""
    observed_ssl_kwargs: list[dict[str, Any]] = []
    ssl_results = iter([{"ssl": False}, {}])
    monkeypatch.setattr(facade, "_request_ssl_kwargs", lambda _url: next(ssl_results))
    monkeypatch.setattr(facade, "_tcp_connector", lambda **_kw: object())
    monkeypatch.setattr(facade, "_read_text_response", AsyncMock(return_value=(b'{"ok":true}', "utf-8")))

    class _FakeRespCtx:
        def __init__(self, should_fail: bool) -> None:
            self._should_fail = should_fail

        async def __aenter__(self) -> Any:
            if self._should_fail:
                raise discovery_http._BrowserFallbackRequired()
            return object()

        async def __aexit__(self, *_args: Any) -> None:
            return None

    class _FakeSession:
        timeout = None

        def __init__(self, should_fail: bool) -> None:
            self._should_fail = should_fail

        async def __aenter__(self) -> _FakeSession:
            return self

        async def __aexit__(self, *_args: Any) -> None:
            return None

        def get(self, _url: str, *, allow_redirects: bool = True, **kwargs: Any) -> _FakeRespCtx:
            assert allow_redirects is True
            observed_ssl_kwargs.append(dict(kwargs))
            return _FakeRespCtx(self._should_fail)

    monkeypatch.setattr(facade.aiohttp, "ClientSession", lambda **_kw: _FakeSession(should_fail=False))
    initial_session: Any = _FakeSession(should_fail=True)
    text = await discovery_http._fetch_text_with_session(
        "https://retry.example.test/index.json",
        max_bytes=1024,
        session=initial_session,
        expect_json=True,
    )
    assert text == '{"ok":true}'
    assert observed_ssl_kwargs == [{"ssl": False}, {}]
