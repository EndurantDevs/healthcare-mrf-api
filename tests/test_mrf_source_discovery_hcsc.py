# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import datetime as dt
import importlib
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

discovery = importlib.import_module("process.mrf_source_discovery")
payer_identity = importlib.import_module("process.mrf_payer_identity")

_HCSC_STATE_SPECS = (
    (
        "BCBS Illinois",
        "Blue Cross Blue Shield Illinois",
        "https://www.bcbsil.com/member/machine-readable-files",
        None,
        "https://ilmrfprod.blob.core.windows.net/toc/2026-12-01_Blue-Cross-and-Blue-Shield-of-Illinois_index.json",
        ("medical", "vision"),
    ),
    (
        "BCBS Montana",
        "Blue Cross Blue Shield Montana",
        "https://www.bcbsmt.com/member/machine-readable-files",
        "https://www.bcbsmt.com/member/policy-forms/machine-readable-file",
        "https://mtmrfprod.blob.core.windows.net/toc/2026-12-01_Blue-Cross-and-Blue-Shield-of-Montana_index.json",
        ("medical",),
    ),
    (
        "BCBS New Mexico",
        "Blue Cross Blue Shield New Mexico",
        "https://www.bcbsnm.com/member/machine-readable-files",
        "https://www.bcbsnm.com/member/policy-forms/machine-readable-file",
        "https://nmmrfprod.blob.core.windows.net/toc/2026-12-01_Blue-Cross-and-Blue-Shield-of-New-Mexico_index.json",
        ("medical", "vision"),
    ),
    (
        "BCBS Oklahoma",
        "Blue Cross Blue Shield Oklahoma",
        "https://www.bcbsok.com/member/machine-readable-files",
        "https://www.bcbsok.com/member/policy-forms/machine-readable-file",
        "https://okmrfprod.blob.core.windows.net/toc/2026-12-01_Blue-Cross-and-Blue-Shield-of-Oklahoma_index.json",
        ("medical", "vision"),
    ),
    (
        "BCBS Texas",
        "Blue Cross Blue Shield Texas",
        "https://www.bcbstx.com/member/machine-readable-files",
        "https://www.bcbstx.com/member/policy-forms/machine-readable-file",
        "https://txmrfprod.blob.core.windows.net/toc/2026-12-01_Blue-Cross-and-Blue-Shield-of-Texas_index.json",
        ("medical", "vision"),
    ),
)


def _synthetic_hcsc_state_html(payer_label: str, toc_url: str, prior_toc_url: str) -> str:
    escaped_prior_url = prior_toc_url.replace("/", "\\/")
    return f"""<!DOCTYPE html>
<html lang="en">
  <body>
    <main>
      <h1>{payer_label} Machine-Readable Files</h1>
      <p>
        Self-funded group plans are searched separately at
        <a href="/asomrf">ASO In-Network Machine-Readable Files</a>.
      </p>
      <nav>
        <a href="/member/policy-forms">Member Policy Forms</a>
        <a href="https://github.com/CMSgov/price-transparency-guide">CMS TiC Schema</a>
      </nav>
      <section>
        <h2>Fully Insured Monthly Table of Contents</h2>
        <ul>
          <li><a href="{toc_url}">Download Current Monthly Table of Contents (JSON)</a></li>
        </ul>
      </section>
      <script type="application/json">
        {{"archivedTocUrl": "{escaped_prior_url}"}}
      </script>
    </main>
  </body>
</html>
"""


@pytest.mark.parametrize(
    ("payer_name", "alias_name", "landing_url", "legacy_url", "toc_url", "benefit_lines"),
    _HCSC_STATE_SPECS,
)
def test_hcsc_fully_insured_platform_classification(
    payer_name,
    alias_name,
    landing_url,
    legacy_url,
    toc_url,
    benefit_lines,
):
    assert payer_name and alias_name and toc_url and benefit_lines
    bare_host_url = landing_url.replace("https://www.", "https://", 1)
    aso_url = landing_url.replace("/member/machine-readable-files", "/asomrf?EIN=260241222")

    assert discovery.classify_hosting_platform(landing_url) == "html_mrf_links"
    assert discovery.classify_hosting_platform(bare_host_url) == "html_mrf_links"
    assert discovery.classify_hosting_platform(aso_url) == "bcbs_asomrf"
    if legacy_url is not None:
        assert discovery.classify_hosting_platform(legacy_url) == "html_mrf_links"


@pytest.mark.asyncio
async def test_master_list_registers_hcsc_pages():
    candidates = await discovery._load_candidates("master-list", test_mode=True, limit=2000)
    importable_candidates = [
        candidate for candidate in candidates if discovery._is_candidate_importable_source(candidate)
    ]
    by_url = {candidate.index_url: candidate for candidate in importable_candidates}

    il_aso_url = "https://www.bcbsil.com/asomrf?EIN=260241222"
    assert il_aso_url in by_url
    assert by_url[il_aso_url].payer_name == "BCBS Illinois"
    assert by_url[il_aso_url].hosting_platform == "bcbs_asomrf"

    for payer_name, alias_name, landing_url, legacy_url, _toc_url, expected_benefits in _HCSC_STATE_SPECS:
        assert landing_url in by_url
        registered = by_url[landing_url]
        assert registered.payer_name == payer_name
        assert registered.hosting_platform == "html_mrf_links"
        assert registered.benefit_lines == expected_benefits
        assert alias_name in registered.aliases
        assert discovery._is_candidate_text_filter_match(
            registered,
            entity_types=(),
            payer_query=alias_name,
        )
        metadata_by_key = discovery._candidate_metadata(registered, registered.aliases)
        if legacy_url is not None:
            assert legacy_url not in by_url
            assert legacy_url in metadata_by_key["supersedes_urls"]


@pytest.mark.asyncio
async def test_hcsc_candidates_preserve_rerun_identity():
    candidates = await discovery._load_candidates("master-list", test_mode=True, limit=2000)
    catalog_candidates = [
        candidate
        for candidate in candidates
        if discovery._has_candidate_catalog_source(candidate)
        and any(
            token in (candidate.index_url or "")
            for token in ("bcbsil.com", "bcbsmt.com", "bcbsnm.com", "bcbsok.com", "bcbstx.com")
        )
    ]
    assert len(catalog_candidates) >= 6

    first_errors: list[dict[str, object]] = []
    resolved_first, matched_first = payer_identity._partition_source_matches(catalog_candidates, {}, first_errors)
    assert first_errors == []
    _payers_by_id, sources_by_id, _updates_by_id, _renames_by_id = payer_identity._prepare_candidate_rows(
        resolved_first,
        matched_first,
        {},
        dt.datetime(2026, 12, 1),
        "run_initial",
    )

    stored_by_locator: dict[tuple[str, str | None, str | None], list[dict[str, object]]] = {}
    for stored_source in sources_by_id.values():
        stored_by_locator.setdefault(payer_identity._stored_source_locator(stored_source), []).append(stored_source)

    rerun_errors: list[dict[str, object]] = []
    resolved_rerun, matched_rerun = payer_identity._partition_source_matches(
        catalog_candidates,
        stored_by_locator,
        rerun_errors,
    )
    assert rerun_errors == []
    assert len(resolved_rerun) == len(catalog_candidates)
    assert all(matched is not None for matched in matched_rerun)


class _LegacySourceSession:
    def __init__(self, stored_sources):
        self.stored_sources = stored_sources
        self.last_statement = None

    async def execute(self, statement):
        self.last_statement = statement
        return self

    def mappings(self):
        return self.stored_sources


def _seed_legacy_hcsc_sources():
    legacy_markdown = "\n".join(
        [
            "| Payer | Type | Public MRF TOC / landing URL | Notes |",
            "|---|---|---|---|",
            *(
                f"| {payer_name} | blue | {legacy_url} | observed current |"
                for payer_name, _alias, _landing, legacy_url, _toc, _benefits in _HCSC_STATE_SPECS
                if legacy_url is not None
            ),
        ]
    )
    stored_by_name = {}
    for index, candidate in enumerate(discovery.parse_master_list(legacy_markdown)):
        _payer_dict, source_dict = discovery._candidate_to_rows(
            candidate,
            dt.datetime(2026, 6, 1),
            payer_id=f"mrfpayer_legacy_{index}",
            source_id=f"mrfsource_legacy_{index}",
        )
        assert source_dict is not None
        source_dict["etag"] = f"legacy-etag-{index}"
        source_dict["metadata_json"]["catalog_paging_manifest"] = {"retained": index}
        stored_by_name[candidate.payer_name] = source_dict
    return stored_by_name


def _assert_migrated_hcsc_sources(legacy_by_name, migrated_by_id, updates_by_id):
    toc_entry = SimpleNamespace(reporting_entity_name="HCSC", reporting_entity_type="health insurance issuer")
    plan_spec_by_key = {"plan_id": "1234567890", "plan_id_type": "HIOS-PLAN-ID", "plan_name": "Gold PPO"}
    for payer_name, _alias, landing_url, legacy_url, _toc, _benefits in _HCSC_STATE_SPECS:
        if legacy_url is None:
            continue
        legacy_dict = legacy_by_name[payer_name]
        migrated_dict = migrated_by_id[legacy_dict["source_id"]]
        assert migrated_dict["payer_id"] == legacy_dict["payer_id"]
        assert migrated_dict["source_key"] == legacy_dict["source_key"]
        assert migrated_dict["index_url"] == landing_url
        assert migrated_dict["canonical_url"] == landing_url
        assert migrated_dict["etag"] is None
        assert (
            migrated_dict["metadata_json"]["catalog_paging_manifest"]
            == (legacy_dict["metadata_json"]["catalog_paging_manifest"])
        )
        assert updates_by_id[legacy_dict["source_id"]]["index_url"] == landing_url
        legacy_plan_id = discovery._toc_plan_row(legacy_dict, toc_entry, plan_spec_by_key)[0]
        migrated_plan_id = discovery._toc_plan_row(migrated_dict, toc_entry, plan_spec_by_key)[0]
        assert migrated_plan_id == legacy_plan_id


@pytest.mark.asyncio
async def test_hcsc_superseded_urls_migrate_identity():
    legacy_by_name = _seed_legacy_hcsc_sources()
    candidates = await discovery._load_candidates("master-list", test_mode=True, limit=2000)
    head_candidates = [
        candidate
        for candidate in candidates
        if candidate.payer_name in legacy_by_name and discovery._is_candidate_importable_source(candidate)
    ]
    assert len(head_candidates) == 4

    unrelated_candidate = discovery.SourceCandidate(
        payer_name="Unrelated Legacy Plan",
        provider="master-list",
        index_url="https://www.bcbsmt.com/member/policy-forms/machine-readable-file",
    )
    _unrelated_payer_dict, unrelated_source_dict = discovery._candidate_to_rows(
        unrelated_candidate,
        dt.datetime(2026, 6, 1),
        payer_id="mrfpayer_unrelated_legacy",
        source_id="mrfsource_unrelated_legacy",
    )
    assert unrelated_source_dict is not None
    fake_session = _LegacySourceSession([*legacy_by_name.values(), unrelated_source_dict])
    identity_errors: list[dict[str, object]] = []
    resolved, matched, row_payers_by_key = await payer_identity._match_existing_sources(
        fake_session,
        head_candidates,
        identity_errors=identity_errors,
    )
    assert identity_errors == []
    compiled_params = str(fake_session.last_statement.compile().params)
    assert "https://www.bcbsmt.com/member/policy-forms/machine-readable-file" in compiled_params

    _payers_by_id, migrated_by_id, updates_by_id, _renames_by_id = payer_identity._prepare_candidate_rows(
        resolved,
        matched,
        row_payers_by_key,
        dt.datetime(2026, 12, 9),
        "run_migrated",
    )
    _assert_migrated_hcsc_sources(legacy_by_name, migrated_by_id, updates_by_id)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("payer_name", "_alias_name", "landing_url", "_legacy_url", "toc_url", "_benefit_lines"),
    _HCSC_STATE_SPECS,
)
async def test_hcsc_html_extracts_azure_tocs(
    monkeypatch,
    payer_name,
    _alias_name,
    landing_url,
    _legacy_url,
    toc_url,
    _benefit_lines,
):
    prior_toc_url = toc_url.replace("/2026-12-01_", "/2026-11-01_")
    html_text = _synthetic_hcsc_state_html(payer_name, toc_url, prior_toc_url)
    fetch_text = AsyncMock(return_value=html_text)
    monkeypatch.setattr(discovery, "_fetch_text", fetch_text)
    resolver_by_key = discovery._source_config()["platform_resolvers"]["html_mrf_links"]
    source_by_field = {
        "source_id": "mrfsource_hcsc_fixture",
        "display_name": payer_name,
        "hosting_platform": "html_mrf_links",
    }

    crawl_targets = await discovery._resolve_html_mrf_links(
        source_by_field,
        landing_url,
        resolver_by_key,
        object(),
    )

    assert [crawl_target.url for crawl_target in crawl_targets] == [toc_url, prior_toc_url]
    assert all(crawl_target.resolved_from_url == landing_url for crawl_target in crawl_targets)
    assert all(crawl_target.metadata["target_kind"] == "toc_json" for crawl_target in crawl_targets)
    assert all(crawl_target.metadata["target_file_type"] == "table-of-contents" for crawl_target in crawl_targets)
    fetch_text.assert_awaited_once_with(
        landing_url, max_bytes=resolver_by_key["max_bytes"], session=fetch_text.await_args.kwargs["session"]
    )
