# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Platform resolver dispatch, direct targets, and fallback HTML target resolution."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.html_links import _parse_html_mrf_links
from process.discovery.http.fetch import _fetch_text
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _mrf_file_plan_label,
    _parse_size_bytes,
    _plan_info_from_label,
)
from process.discovery.platform_classifier import (
    _container_format,
    _is_direct_mrf_body_url,
    _is_direct_toc_url,
    _mrf_body_file_type_from_text,
    classify_hosting_platform,
)
from process.discovery.resolvers.auxiant_sapphire import (
    _parse_sapphire_toc_links,
    _resolve_sapphire_static_query_toc_links,
)
from process.discovery.resolvers.html_directories import _delegated_crawl_targets
from process.discovery.resolvers.uhc_highmark import (
    _highmark_script_crawl_targets,
    _uhc_provider_crawl_targets,
)
from process.discovery.sources.config import _platform_resolver_config

_ASYNC_CRAWL_RESOLVER_NAMES = {
    "kaiser_monthly_inventory": "_resolve_kaiser_monthly_inventory",
    "azure_mrf_listing": "_resolve_azure_mrf_listing",
    "triples_mtt_api": "_resolve_triples_mtt_api",
    "s3_xml_listing": "_resolve_s3_xml_listing",
    "cigna_static_mrf_lookup": "_resolve_cigna_static_mrf_lookup",
    "bcbs_global_solutions_mrf": "_resolve_bcbs_global_solutions_mrf",
    "bcbsnc_aso_employer_search": "_resolve_bcbsnc_aso_employer_search",
    "bcbs_asomrf_filelist": "_resolve_bcbs_asomrf_filelist",
    "meritain_mrf_search": "_resolve_meritain_mrf_search",
    "healthcarebluebook_mrf": "_resolve_healthcarebluebook_mrf",
    "ebms_caa_directory": "_resolve_ebms_caa_directory",
    "html_mrf_with_healthcarebluebook": "_resolve_html_mrf_with_healthcarebluebook",
    "healthgram_network_index": "_resolve_healthgram_network_index",
    "anthem_s3_mrf": "_resolve_anthem_s3_mrf",
    "hcsc_asomrf_landing": "_resolve_hcsc_asomrf_landing",
    "point32_azure_mrf_directory": "_resolve_point32_azure_mrf_directory",
    "html_delegated_mrf_links": "_resolve_html_delegated_mrf_links",
    "midlandschoice_mrf": "_resolve_midlandschoice_mrf",
    "wordpress_elfinder_mrf_links": "_resolve_wordpress_elfinder_mrf_links",
    "html_mrf_links": "_resolve_html_mrf_links",
    "socrata_data_json_mrf_catalog": "_resolve_socrata_data_json_mrf_catalog",
    "json_mrf_directory_links": "_resolve_json_mrf_directory_links",
    "healthspace_machine_readable_files": "_resolve_healthspace_machine_readable_files",
    "humana_pct_file_list": "_resolve_humana_pct_file_list",
    "fchn_payor_search": "_resolve_fchn_payor_search",
    "viva_health_mrf": "_resolve_viva_health_mrf",
    "healthez_benefits_mrf": "_resolve_healthez_benefits_mrf",
    "payercompass_mrf": "_resolve_payercompass_mrf",
    "webtpa_mrf_api": "_resolve_webtpa_mrf_api",
    "cmstic_file_info": "_resolve_cmstic_file_info",
    "cmstic_keyed_toc_redirect": "_resolve_cmstic_keyed_toc_redirect",
    "github_repo_mrf_tree": "_resolve_github_repo_mrf",
    "auxiant_wordpress_directory": "_resolve_auxiant_wordpress_directory",
    "healthsparq_direct_metadata": "_resolve_healthsparq_direct_metadata",
    "healthsparq_public_mrf": "_resolve_healthsparq_public_mrf",
    "providence_mrf_api": "_resolve_providence_mrf_api",
    "magnacare_transparency_mrf": "_resolve_magnacare_transparency_mrf",
    "mymedicalshopper_talon_mrf": "_resolve_mymedicalshopper_talon_mrf",
    "uhc_blob_listing": "_resolve_uhc_blob_listing",
}
_SYNC_CRAWL_RESOLVER_NAMES = {
    "bcbsma_monthly_tocs": "_bcbsma_monthly_toc_targets",
    "monthly_toc_templates": "_monthly_toc_targets",
    "asr_health_benefits_mrf": "_resolve_asr_health_benefits_mrf",
}


def _crawl_target_rank(target: CrawlTarget) -> tuple[int, str]:
    url = str(target.url or "").lower()
    if (target.metadata or {}).get("target_kind") == "file_reference":
        return 20, url
    if (target.metadata or {}).get("target_kind") == "source_landing_page":
        return 30, url
    if target.resolved_from_url:
        return 0, url
    if urlsplit(url).path.endswith(".json"):
        return 1, url
    return 10, url


def _direct_mrf_body_crawl_target(
    source_record: dict[str, Any],
    url: str,
    *,
    resolver: str = "direct_mrf_body",
) -> CrawlTarget | None:
    if not discovery_override("_is_direct_mrf_body_url", _is_direct_mrf_body_url)(url):
        return None
    file_type = _mrf_body_file_type_from_text(url, str(source_record.get("display_name") or ""))
    if file_type == "table-of-contents" or not file_type:
        return None
    label = (
        _mrf_file_plan_label(urlsplit(str(url or "")).path)
        or str(source_record.get("display_name") or "").strip()
        or Path(urlsplit(str(url or "")).path).name
        or "MRF file"
    )
    return CrawlTarget(
        source=source_record,
        url=url,
        label=label,
        metadata={
            "resolver": resolver,
            "target_kind": "file_reference",
            "target_file_type": file_type,
            "container_format": _container_format(url),
            "plan_info": _plan_info_from_label(label),
        },
    )


def _direct_toc_crawl_target(
    source: dict[str, Any],
    url: str,
    *,
    resolver: str = "direct_toc",
    target_max_bytes: int | None = None,
) -> CrawlTarget | None:
    if not discovery_override("_is_direct_toc_url", _is_direct_toc_url)(url):
        return None
    metadata: dict[str, Any] = {
        "resolver": resolver,
        "target_kind": "toc_json",
        "target_file_type": "table-of-contents",
        "file_name": Path(urlsplit(str(url or "")).path).name,
        "payer_name": source.get("display_name"),
    }
    if target_max_bytes:
        metadata["target_max_bytes"] = target_max_bytes
    return CrawlTarget(
        source=source,
        url=url,
        label=str(source.get("display_name") or ""),
        metadata=metadata,
    )


async def _configured_crawl_targets(
    source_row: dict[str, Any],
    url: str,
    session: aiohttp.ClientSession,
    resolver_by_key: dict[str, Any],
) -> list[CrawlTarget] | None:
    resolver_type = str(resolver_by_key.get("type") or "").strip()
    async_resolver_name = _ASYNC_CRAWL_RESOLVER_NAMES.get(resolver_type)
    if async_resolver_name:
        async_resolver = discovery_attr(async_resolver_name)
        return await async_resolver(source_row, url, resolver_by_key, session)
    sync_resolver_name = _SYNC_CRAWL_RESOLVER_NAMES.get(resolver_type)
    if sync_resolver_name:
        sync_resolver = discovery_attr(sync_resolver_name)
        return sync_resolver(source_row, url, resolver_by_key)
    if resolver_type == "direct_toc":
        crawl_target = _direct_toc_crawl_target(
            source_row,
            url,
            resolver=resolver_type,
            target_max_bytes=_parse_size_bytes(resolver_by_key.get("toc_max_bytes")),
        )
        if crawl_target:
            return [crawl_target]
        raise ValueError(f"no direct MRF TOC target found for {url}")
    if resolver_type == "direct_mrf_body":
        crawl_target = _direct_mrf_body_crawl_target(source_row, url, resolver=resolver_type)
        if crawl_target:
            return [crawl_target]
        raise ValueError(f"no direct MRF body target found for {url}")
    return None


async def _sapphire_html_crawl_targets(
    source_row: dict[str, Any],
    url: str,
    session: aiohttp.ClientSession,
    resolver_by_key: dict[str, Any],
) -> list[CrawlTarget]:
    if discovery_override("_is_direct_toc_url", _is_direct_toc_url)(url):
        return [
            CrawlTarget(
                source=source_row,
                url=url,
                label=str(source_row.get("display_name") or ""),
                resolved_from_url=url,
                metadata={
                    "resolver": "sapphire_html_tocs",
                    "file_name": Path(urlsplit(url).path).name,
                    "payer_name": source_row.get("display_name"),
                },
            )
        ]
    html_text = await discovery_override("_fetch_text", _fetch_text)(
        url,
        max_bytes=int(resolver_by_key.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    parsed_targets = discovery_override("_parse_sapphire_toc_links", _parse_sapphire_toc_links)(html_text, base_url=url)
    if not parsed_targets:
        parsed_targets = await discovery_override(
            "_resolve_sapphire_static_query_toc_links", _resolve_sapphire_static_query_toc_links
        )(url, resolver_by_key, session)
    if not parsed_targets:
        raise ValueError(f"no Sapphire TOC links found for {url}")
    return [
        CrawlTarget(
            source=source_row,
            url=str(parsed_target["url"]),
            label=str(parsed_target.get("label") or source_row.get("display_name") or ""),
            resolved_from_url=url,
            metadata={
                "resolver": "sapphire_html_tocs",
                "file_name": parsed_target.get("file_name"),
                "payer_name": parsed_target.get("payer_name"),
            },
        )
        for parsed_target in parsed_targets
    ]


async def _fallback_crawl_targets(
    source_row: dict[str, Any],
    url: str,
    session: aiohttp.ClientSession,
    target_limit: int | None,
) -> list[CrawlTarget]:
    direct_target = _direct_toc_crawl_target(source_row, url)
    if direct_target:
        return [direct_target]
    direct_target = _direct_mrf_body_crawl_target(source_row, url)
    if direct_target:
        return [direct_target]
    html_text = await discovery_override("_fetch_text", _fetch_text)(url, max_bytes=5 * 1024 * 1024, session=session)
    html_targets = [
        CrawlTarget(
            source=source_row,
            url=str(parsed_target["url"]),
            label=str(parsed_target.get("label") or source_row.get("display_name") or ""),
            resolved_from_url=url,
            metadata={
                "resolver": parsed_target.get("resolver"),
                "target_kind": parsed_target.get("target_kind"),
                "target_file_type": parsed_target.get("target_file_type"),
                "container_format": parsed_target.get("container_format"),
                "html_attr": parsed_target.get("html_attr"),
                "plan_info": parsed_target.get("plan_info"),
            },
        )
        for parsed_target in discovery_override("_parse_html_mrf_links", _parse_html_mrf_links)(html_text, base_url=url)
    ]
    if html_targets:
        return html_targets
    return await discovery_override("_delegated_crawl_targets", _delegated_crawl_targets)(
        source_row, url, html_text, session, target_limit
    )


async def _crawl_targets_for_source(
    source_row: dict[str, Any],
    url: str,
    session: aiohttp.ClientSession,
    *,
    target_limit: int | None = None,
) -> list[CrawlTarget]:
    """Resolve crawl targets for one source URL using its platform resolver."""
    platform = source_row.get("hosting_platform") or discovery_override(
        "classify_hosting_platform", classify_hosting_platform
    )(url)
    resolver_by_key = discovery_override("_platform_resolver_config", _platform_resolver_config)(
        str(platform) if platform else None
    )
    if resolver_by_key and target_limit and target_limit > 0:
        resolver_by_key = dict(resolver_by_key)
        existing_max_targets = _as_int(resolver_by_key.get("max_targets"))
        resolver_by_key["max_targets"] = (
            min(existing_max_targets, target_limit) if existing_max_targets else target_limit
        )
    configured_targets = await discovery_override("_configured_crawl_targets", _configured_crawl_targets)(
        source_row, url, session, resolver_by_key
    )
    if configured_targets is not None:
        return configured_targets
    resolver_type = str(resolver_by_key.get("type") or "").strip()
    if resolver_type == "highmark_hmhs_script":
        return await discovery_override("_highmark_script_crawl_targets", _highmark_script_crawl_targets)(
            source_row, url, session, resolver_by_key
        )
    if resolver_type == "uhc_provider_mrf_files":
        return await discovery_override("_uhc_provider_crawl_targets", _uhc_provider_crawl_targets)(
            source_row, url, session, resolver_by_key
        )
    if resolver_type == "sapphire_html_tocs":
        return await discovery_override("_sapphire_html_crawl_targets", _sapphire_html_crawl_targets)(
            source_row, url, session, resolver_by_key
        )
    return await discovery_override("_fallback_crawl_targets", _fallback_crawl_targets)(
        source_row, url, session, target_limit
    )
