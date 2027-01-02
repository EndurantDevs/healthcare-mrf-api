# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the decomposed ``process.discovery`` package and classifier parity."""

from __future__ import annotations

import datetime as dt
import importlib
import logging
import subprocess
import sys
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from process import discovery as discovery_pkg
from process import mrf_source_discovery as facade
from process.discovery import file_probing, platform_classifier, target_filtering, toc_inspection
from process.discovery.compat import discovery_logger, discovery_override
from process.discovery.models import CrawlTarget, DiscoveryResult, SourceCandidate
from process.discovery.resolvers import mymedicalshopper_ddp


def test_discovery_submodules_import_standalone_in_fresh_process() -> None:
    package_root = Path(discovery_pkg.__file__ or "").resolve().parent
    module_names = sorted(
        ".".join(path.relative_to(package_root.parents[1]).with_suffix("").parts).removesuffix(".__init__")
        for path in package_root.rglob("*.py")
    )
    assert len(module_names) >= 18
    script = "\n".join(f"import {name}" for name in module_names)
    completed = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert completed.returncode == 0, completed.stderr

    for module_name in (
        "process.discovery.compat",
        "process.discovery.models",
        "process.discovery.platform_rules",
        "process.discovery.platform_classifier",
        "process.discovery.target_filtering",
        "process.discovery.file_probing",
        "process.discovery.toc_inspection",
        "process.discovery.html_links",
        "process.discovery.resolvers.mymedicalshopper_ddp",
        "process.discovery.resolvers.healthsparq",
    ):
        probe = (
            f"import importlib, sys; importlib.import_module({module_name!r}); "
            "assert 'process.mrf_source_discovery' not in sys.modules"
        )
        result = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=False)
        assert result.returncode == 0, f"{module_name}: {result.stderr}"


def test_facade_reexports_match_discovery_package_objects() -> None:
    for symbol in (
        "SourceCandidate",
        "PrivateQueryContext",
        "DiscoveryResult",
        "CrawlTarget",
        "classify_hosting_platform",
        "_is_direct_toc_url",
        "_is_direct_mrf_body_url",
        "_is_non_tic_mrf_reference",
        "_is_source_row_importable",
        "_probe_mrf_file_heads",
        "_crawl_toc_metadata",
        "_parse_html_mrf_links",
    ):
        assert getattr(facade, symbol) is getattr(discovery_pkg, symbol)

    resolvers_pkg = importlib.import_module("process.discovery.resolvers")
    for resolver_name in (
        "_resolve_mymedicalshopper_talon_mrf",
        "_resolve_viva_health_mrf",
        "_resolve_magnacare_transparency_mrf",
        "_resolve_asr_health_benefits_mrf",
        "_resolve_auxiant_wordpress_directory",
        "_resolve_sapphire_static_query_toc_links",
        "_resolve_payercompass_mrf",
        "_resolve_webtpa_mrf_api",
        "_resolve_cmstic_file_info",
        "_resolve_github_repo_mrf",
        "_resolve_anthem_s3_mrf",
        "_resolve_meritain_mrf_search",
        "_resolve_healthcarebluebook_mrf",
        "_resolve_kaiser_monthly_inventory",
        "_resolve_triples_mtt_api",
        "_resolve_healthsparq_public_mrf",
        "_resolve_providence_mrf_api",
    ):
        assert getattr(facade, resolver_name) is getattr(resolvers_pkg, resolver_name)


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (None, None),
        ("", None),
        ("https://example.test/acadirectory/mrf_index.json", None),
        ("https://dentalexchange.guardiandirect.com/secure/json/index.json", None),
        ("https://mydental.guardianlife.com/secure/json/index.json", None),
        ("https://dentalexchange.guardiandirect.com/secure/json/other.json", "custom"),
        ("https://mrfsearch.meritain.com/search", "meritain_mrf_search"),
        ("https://www.bcbsnc.com/policies-best-practices/machine-readable-files/", "bcbsnc_aso_employer_search"),
        ("https://mrf.healthcarebluebook.com/12345", "healthcarebluebook_mrf"),
        ("https://clm.magnacare.com/transparency/index.json", "magnacare_transparency_mrf"),
        ("https://caa.ebms.com/directory", "ebms_caa_directory"),
        ("https://data.sccgov.org/data.json", "socrata_data_json_mrf_catalog"),
        ("https://plan.sapphiremrfhub.com/tocs/latest", "sapphire"),
        ("https://mrf.healthsparq.com/tenant/latest_metadata.json", "healthsparq_direct_metadata"),
        ("https://d3oz7y1cwsecds.cloudfront.net/member-prod/bcbsal", "direct_toc"),
        ("https://files.example.test/mrf/2026-01-01_example_index.json.gz", "direct_toc"),
        ("https://files.example.test/mrf/2026-01-01_in-network-rates.json.gz", "direct_mrf_body"),
        ("https://mrf.healthgram.com/", "healthgram"),
        ("https://github.com/example/mrf-repo", "github_repo_mrf"),
        ("https://github.com/only-owner", "custom"),
        ("https://developers.humana.com/resource/pctfileslist", "humana_pct_file_list"),
        ("https://developers.humana.com/cost-transparency/guide", "humana_pct_file_list"),
        ("https://www.anthem.com/machine-readable-file/search/", "anthem_s3_mrf"),
        ("https://healthy.kaiserpermanente.org/hawaii/front-door/machine-readable", "kaiser_hawaii_mrf_inventory"),
        ("https://healthy.kaiserpermanente.org/oregon/machine-readable", "kaiser_mrf_inventory"),
        ("https://www.kaiserpermanente.org/oregon/machine-readable", "html_delegated_mrf_links"),
        ("https://kaiserpermanente.org/oregon/machine-readable", "custom"),
        ("https://apatpa.com/disclosures/american-plan-administrators", "html_delegated_mrf_links"),
        ("https://apatpa.com/disclosures/other", "custom"),
        ("https://simplepayhealth.com", "html_delegated_mrf_links"),
        ("https://simplepayhealth.com/", "html_delegated_mrf_links"),
        ("https://simplepayhealth.com/other", "custom"),
        ("https://client.mrf.payercompass.com/files", "payercompass_mrf"),
        ("https://mrf.payercompass.com/files", "payercompass_mrf"),
        ("https://peakhealth.org/files/2026_index.zip", "direct_toc"),
        ("https://peakhealth.org/transparency/rates", "html_mrf_links"),
        ("https://www.healthplan.org/sample_mrfs", "healthplan_html_mrf_links"),
        ("https://mrf.mmsanalytics.com/", "html_mrf_links"),
        ("https://mrf.mmsanalytics.com/sub", "custom"),
        ("https://salud.grupotriples.com/wp-json/app/v1/mtt", "triples_mtt_api"),
        ("https://www.ibx.com/cmsticsvc/files", "cmstic_file_info"),
        ("https://www.ibx.com/transparency-in-coverage/plan-a?key=abc", "cmstic_keyed_toc_redirect"),
        ("https://transparency.auxiant.com/employer-page", "auxiant_wordpress"),
        ("https://transparency.auxiant.com/wp-admin/settings", "custom"),
        ("https://www.mymedicalshopper.com/mrf-search/diversified-group", "mymedicalshopper_talon_bounded"),
        ("https://www.mymedicalshopper.com/mrf-search/other-tpa", "mymedicalshopper_talon"),
        ("https://www.asrhealthbenefits.com/mrf", "asr_health_benefits"),
        ("https://asrhealthbenefits.com/mrf", "custom"),
        ("https://www.myhealthbenefits.com/myhealthbenefits/home/mrfs", "html_mrf_with_healthcarebluebook"),
        ("https://myhealthbenefits.com/myhealthbenefits/home/mrfs", "custom"),
        ("https://sub.lucenthealth.com/transparency-in-coverage/page", "html_mrf_with_healthcarebluebook"),
        ("https://example.test/files/tcr_directory.json", "json_mrf_directory_links"),
        ("https://example.test/files/mrf_directory.json", "direct_mrf_body"),
        ("https://example.test/files/other_directory.json", "custom"),
        ("https://example.test/asomrf", "bcbs_asomrf"),
        ("https://portal.changehealthcare.com/page", "change_healthcare"),
        ("https://bucket.s3.amazonaws.com/file", "s3"),
        ("https://bucket.s3.us-east-1.example.test/file", "s3"),
    ],
)
def test_declarative_classify_hosting_platform_rules(url: str | None, expected: str | None) -> None:
    assert platform_classifier.classify_hosting_platform(url) == expected


def test_discovery_override_and_logger_route_through_facade(monkeypatch: pytest.MonkeyPatch) -> None:
    assert discovery_logger() is logging.getLogger("process.mrf_source_discovery")

    sentinel_marker = object()
    assert discovery_override("_nonexistent_override_for_test", sentinel_marker) is sentinel_marker

    custom_now = dt.datetime(2026, 5, 1, 12, 0, 0)
    monkeypatch.setattr(facade, "_utc_now", lambda: custom_now)
    ws_url = mymedicalshopper_ddp._mymedicalshopper_sockjs_ws_url("https://catalog.example.test/mrf")
    assert ws_url.startswith("wss://catalog.example.test/sockjs/")

    monkeypatch.setattr(facade, "classify_hosting_platform", lambda _url: "sapphire")
    candidate = SourceCandidate(payer_name="Example", provider="curated", index_url="https://example.test/custom")
    assert target_filtering._candidate_source_query_expansion_rank(candidate) < len(
        facade.SOURCE_QUERY_EXPANSION_PLATFORM_RANK
    )

    monkeypatch.setattr(facade, "SOURCE_IDENTITY_AMBIGUOUS", "custom_ambiguous")
    result = DiscoveryResult(providers=["curated"], errors=[{"code": "custom_ambiguous"}])
    assert result.pending_identity_count == 1


@pytest.mark.asyncio
async def test_file_probing_respects_facade_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    pushed_batches: list[list[dict[str, Any]]] = []
    updated_batches: list[list[dict[str, Any]]] = []

    async def fake_push(rows: list[dict[str, Any]], *_args: Any, **_kwargs: Any) -> None:
        pushed_batches.append(list(rows))

    async def fake_update(rows: list[dict[str, Any]]) -> None:
        updated_batches.append(list(rows))

    monkeypatch.setattr(facade, "WRITE_BATCH_SIZE", 1)
    monkeypatch.setattr(facade, "push_objects", fake_push)
    monkeypatch.setattr(facade, "_update_mrf_file_probe_metadata", fake_update)
    await file_probing._flush_file_probe_rows([{"observation_id": "obs1"}], [{"mrf_file_id": "file1"}])
    assert pushed_batches == [[{"observation_id": "obs1"}]]
    assert updated_batches == [[{"mrf_file_id": "file1"}]]


@pytest.mark.asyncio
async def test_toc_inspection_respects_facade_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    batch_calls: list[tuple[list[dict[str, Any]], int]] = []

    async def fake_push_batches(
        _plans: list[dict[str, Any]],
        _files: list[dict[str, Any]],
        observations: list[dict[str, Any]],
        *,
        batch_size: int,
        row_write_timeout: float,
    ) -> None:
        batch_calls.append((list(observations), batch_size))

    monkeypatch.setattr(facade, "WRITE_BATCH_SIZE", 1)
    monkeypatch.setattr(facade, "_push_crawl_row_batches", fake_push_batches)
    crawl_target = CrawlTarget(source={"source_id": "src1"}, url="https://example.test/index.json")
    await toc_inspection._persist_incomplete_toc(crawl_target.source, crawl_target.url, ValueError("boom"), "run1")
    assert len(batch_calls) == 1
    assert batch_calls[0][1] == 1
    assert batch_calls[0][0][0]["url"] == crawl_target.url

    fake_stream = AsyncMock(return_value=(2, 3))
    monkeypatch.setattr(facade, "is_streaming_toc", lambda _t: True)
    monkeypatch.setattr(facade, "stream_toc_target", fake_stream)
    crawl_outcome = await toc_inspection._crawl_one_toc_target(
        crawl_target,
        session=AsyncMock(),
        max_toc_bytes=1024,
        run_id="run1",
    )
    assert isinstance(crawl_outcome, facade.PersistedTocResult)
    assert crawl_outcome.plan_count == 2
    assert crawl_outcome.file_count == 3


@pytest.mark.asyncio
async def test_additional_facade_overrides_and_cmstic_url_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(facade, "canonicalize_url", lambda raw: f"canon::{raw}")
    assert facade._canonical_or_none("https://example.test/a") == "canon::https://example.test/a"

    monkeypatch.setattr(facade, "_is_direct_toc_url", lambda _raw: True)
    assert facade.classify_hosting_platform("https://example.test/custom-page") == "direct_toc"

    monkeypatch.setattr(facade, "NON_IMPORTABLE_SOURCE_STATUSES", {"custom_blocked"})
    assert facade._is_source_row_importable({"status": "custom_blocked"}) is False

    monkeypatch.setattr(facade, "_html_link_candidates", lambda *_args, **_kwargs: [])
    assert facade._parse_html_mrf_links('<a href="/mrf.json">rates</a>', base_url="https://example.test") == []

    fake_rows = AsyncMock(return_value=([{"mrf_plan_id": "p1"}], [], 1))
    monkeypatch.setattr(facade, "is_streaming_toc", lambda _t: False)
    monkeypatch.setattr(facade, "_crawl_target_rows", fake_rows)
    crawl_target = CrawlTarget(source={"source_id": "src1"}, url="https://example.test/info.txt")
    crawl_outcome = await toc_inspection._crawl_one_toc_target(
        crawl_target, session=AsyncMock(), max_toc_bytes=1024, run_id="run1"
    )
    assert isinstance(crawl_outcome, tuple)
    plan_rows, file_rows, observations, _ = crawl_outcome
    assert plan_rows == [{"mrf_plan_id": "p1"}]
    assert file_rows == []
    assert len(observations) == 1
    fake_rows.assert_awaited_once()

    with pytest.raises(ValueError, match="Invalid IPv6 URL"):
        facade._cmstic_api_url("https://[bad", "ahpa")


@pytest.mark.asyncio
async def test_resolver_and_probing_facade_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    now = facade._utc_now()
    monkeypatch.setattr(facade, "_canonical_or_none", lambda raw: f"patched::{raw}")
    obs = facade._file_probe_observation(
        {"mrf_file_id": "f1", "url": "https://example.test/rates.json"},
        {"checked_at": now, "status": "ok"},
        "run1",
    )
    assert obs["canonical_url"] == "patched::https://example.test/rates.json"

    monkeypatch.setattr(facade, "_is_direct_mrf_body_url", lambda _url: True)
    assert facade._mrf_body_file_type_from_text("https://example.test/mrf/custom-endpoint") == "in-network"

    monkeypatch.setattr(
        facade,
        "_html_link_candidates",
        lambda *_args, **_kwargs: [
            {"url": "https://transparency-in-coverage.uhc.com/", "label": "UHC"},
            {"url": "https://p32mrf.z13.web.core.windows.net/", "label": "P32"},
        ],
    )
    assert facade._delegated_mrf_source_urls_from_html("", base_url="https://example.test/page") == [
        "https://transparency-in-coverage.uhc.com/"
    ]
    assert facade._point32_directory_urls_from_html("", base_url="https://example.test/page") == [
        "https://p32mrf.z13.web.core.windows.net/"
    ]
    monkeypatch.setattr(facade, "_html_link_candidates", lambda *_args, **_kwargs: [])
    assert (
        facade._parse_auxiant_page_links(
            '<a href="https://auxiant.test/in-network.json">rates</a>',
            base_url="https://auxiant.test/",
        )
        == []
    )

    monkeypatch.setattr(facade, "_crawl_target_context_metadata", lambda _target: {"company_name": "Patched Co"})
    annotated = facade._apply_crawl_context_to_file_rows(
        [{"url": "https://example.test/a.json", "metadata_json": {}}],
        CrawlTarget(source={"source_id": "s1"}, url="https://example.test/index.json"),
    )
    assert annotated[0]["metadata_json"]["company_name"] == "Patched Co"

    monkeypatch.setattr(facade, "_is_direct_toc_url", lambda _url: False)
    assert (
        facade._cmstic_keyed_toc_crawl_target(
            {"display_name": "Example"},
            "https://ahpa.cmstic.com/12345",
            final_url="https://cdn.example.test/index.json",
            resolver={},
            resolver_type="cmstic",
        )
        is None
    )
