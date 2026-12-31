# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HCSC ASO landing, BCBS ASO filelist, and BCBS Global Solutions resolvers."""

from __future__ import annotations

import html
import re
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_logger, discovery_override
from process.discovery.html_links import _hcsc_asomrf_urls_from_html, _html_link_candidates
from process.discovery.http.fetch import _fetch_json_value, _fetch_text
from process.discovery.models import (
    MAX_TOC_BYTES_DEFAULT,
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _parse_size_bytes,
)
from process.discovery.platform_classifier import _mrf_file_type_from_text
from process.mrf_toc_spool import IncompleteToc


def _limit_crawl_targets_round_robin(
    targets: list[CrawlTarget], metadata_key: str, limit: int | None
) -> list[CrawlTarget]:
    if not limit or limit <= 0 or len(targets) <= limit:
        return targets
    targets_by_bucket: dict[str, list[CrawlTarget]] = {}
    for target in targets:
        bucket_key = str((target.metadata or {}).get(metadata_key) or "")
        targets_by_bucket.setdefault(bucket_key, []).append(target)
    limited_targets: list[CrawlTarget] = []
    max_bucket_size = max(
        (len(bucket) for bucket in targets_by_bucket.values()),
        default=0,
    )
    for index in range(max_bucket_size):
        for bucket in targets_by_bucket.values():
            if index < len(bucket):
                limited_targets.append(bucket[index])
                if len(limited_targets) >= limit:
                    return limited_targets
    return limited_targets


def _parse_bcbs_asomrf_filelist_targets(
    filelist_payload: Any,
    *,
    filelist_url: str,
    source_row_dict: dict[str, Any],
    resolver: dict[str, Any],
) -> list[CrawlTarget]:
    if not isinstance(filelist_payload, list):
        raise ValueError("expected BCBS ASO filelist JSON array")
    toc_max_bytes = _parse_size_bytes(resolver.get("toc_max_bytes")) or 100 * 1024 * 1024
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    targets_by_url: dict[str, CrawlTarget] = {}
    for file_entry in filelist_payload:
        if not isinstance(file_entry, dict):
            continue
        file_url = str(file_entry.get("url") or "").strip()
        file_name = _clean_text(file_entry.get("name")) or Path(urlsplit(file_url).path).name
        if not file_url or _mrf_file_type_from_text(file_url, file_name) != "table-of-contents":
            continue
        metadata = {
            "resolver": "bcbs_asomrf_filelist",
            "target_kind": "toc_json",
            "target_file_type": "table-of-contents",
            "target_max_bytes": toc_max_bytes,
            "filelist_url": filelist_url,
            "file_name": file_name,
            "state": _clean_text(file_entry.get("state")),
            "ein": _clean_text(file_entry.get("ein")),
            "last_update_date": _clean_text(file_entry.get("last_update_date")),
        }
        key = canonical_or_none(file_url) or file_url
        targets_by_url[key] = CrawlTarget(
            source=source_row_dict,
            url=file_url,
            label=file_name or str(source_row_dict.get("display_name") or "BCBS ASO MRF index"),
            resolved_from_url=filelist_url,
            metadata={
                key: metadata_value for key, metadata_value in metadata.items() if metadata_value not in (None, "")
            },
        )
    crawl_targets = list(targets_by_url.values())
    return _limit_crawl_targets_round_robin(crawl_targets, "state", _as_int(resolver.get("max_targets")))


def _bcbs_asomrf_filelist_urls_from_html(html_text: str, *, base_url: str) -> list[str]:
    urls: list[str] = []
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=base_url):
        url = str(candidate.get("url") or "").strip()
        path = urlsplit(url).path.lower()
        if path.endswith("/content/dam/bcbs/mrf/si-filelist.json") and url not in urls:
            urls.append(url)
    for match in re.finditer(
        r"""(?P<quote>["'])(?P<path>/content/dam/bcbs/mrf/si-filelist\.json)(?P=quote)""",
        html_text or "",
        flags=re.I,
    ):
        url = urljoin(base_url, html.unescape(match.group("path")))
        if url not in urls:
            urls.append(url)
    return urls


async def _resolve_bcbs_asomrf_filelist(
    source_row: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    html_text = await discovery_override("_fetch_text", _fetch_text)(
        url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    filelist_urls = _bcbs_asomrf_filelist_urls_from_html(html_text, base_url=url)
    if not filelist_urls:
        raise ValueError(f"no BCBS ASO filelist URL found in {url}")
    fetch_json_value = discovery_override("_fetch_json_value", _fetch_json_value)
    crawl_targets: list[CrawlTarget] = []
    for filelist_url in filelist_urls:
        file_list_payload = await fetch_json_value(
            filelist_url,
            max_bytes=int(resolver.get("filelist_max_bytes") or 20 * 1024 * 1024),
            session=session,
        )
        crawl_targets.extend(
            _parse_bcbs_asomrf_filelist_targets(
                file_list_payload,
                filelist_url=filelist_url,
                source_row_dict=source_row,
                resolver=resolver,
            )
        )
    if not crawl_targets:
        raise ValueError(f"no BCBS ASO index URLs found from {url}")
    return crawl_targets


async def _resolve_hcsc_asomrf_landing(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    html_text = await discovery_override("_fetch_text", _fetch_text)(
        url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    state_urls = discovery_override("_hcsc_asomrf_urls_from_html", _hcsc_asomrf_urls_from_html)(html_text, base_url=url)
    max_state_pages = _as_int(resolver.get("max_state_pages")) or 10
    nested_resolver_by_field = dict(resolver)
    nested_resolver_by_field["type"] = "bcbs_asomrf_filelist"
    nested_resolver_by_field.pop("max_targets", None)
    resolve_asomrf = discovery_override("_resolve_bcbs_asomrf_filelist", _resolve_bcbs_asomrf_filelist)
    crawl_targets: list[CrawlTarget] = []
    for state_url in state_urls[:max_state_pages]:
        try:
            for delegated_target in await resolve_asomrf(source_record, state_url, nested_resolver_by_field, session):
                metadata = {
                    **dict(delegated_target.metadata or {}),
                    "resolver": "hcsc_asomrf_landing",
                    "delegated_resolver": (delegated_target.metadata or {}).get("resolver"),
                    "delegated_source_url": state_url,
                    "hcsc_landing_url": url,
                }
                crawl_targets.append(
                    CrawlTarget(
                        source=source_record,
                        url=delegated_target.url,
                        label=delegated_target.label,
                        resolved_from_url=delegated_target.resolved_from_url,
                        metadata=metadata,
                    )
                )
        except IncompleteToc:
            raise
        except Exception as exc:
            discovery_logger().warning("HCSC ASOMRF state page discovery failed (%s)", type(exc).__name__)
            continue
    crawl_targets = _limit_crawl_targets_round_robin(
        _dedupe_crawl_targets_by_url(crawl_targets),
        "state",
        _as_int(resolver.get("max_targets")),
    )
    if not crawl_targets:
        raise ValueError(f"no HCSC ASO MRF targets found for {url}")
    return crawl_targets


def _bcbs_global_toc_links_from_html(html_text: str, *, base_url: str) -> list[dict[str, str]]:
    links_by_url: dict[str, dict[str, str]] = {}
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=base_url):
        url = str(candidate.get("url") or "").strip()
        parsed = urlsplit(url)
        if parsed.netloc.lower() != "groupadmin.bcbsglobalsolutions.com":
            continue
        if parsed.path.lower() != "/transparency-in-coverage-toc-json.cfm":
            continue
        plan_type = (parse_qs(parsed.query).get("planType") or [""])[0].strip()
        label = _clean_text(candidate.get("label")) or plan_type or "BCBS Global TOC"
        key = canonical_or_none(url) or url
        links_by_url[key] = {"url": url, "plan_type": plan_type, "label": label}
    return list(links_by_url.values())


_bcbs_global_solutions_toc_links_from_html = _bcbs_global_toc_links_from_html


def _bcbs_global_landing_links_from_html(html_text: str, *, base_url: str) -> list[str]:
    urls: list[str] = []
    seen_urls: set[str] = set()
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=base_url):
        url = str(candidate.get("url") or "").strip()
        parsed = urlsplit(url)
        if parsed.netloc.lower() != "groupadmin.bcbsglobalsolutions.com":
            continue
        if parsed.path.lower() != "/transparency-in-coverage.cfm":
            continue
        key = canonical_or_none(url) or url
        if key in seen_urls:
            continue
        seen_urls.add(key)
        urls.append(url)
    return urls


_bcbs_global_solutions_landing_links_from_html = _bcbs_global_landing_links_from_html


def _is_bcbs_toc_in_network(payload: Any) -> bool:
    if not isinstance(payload, dict):
        return False
    reporting_structure = payload.get("reporting_structure")
    if not isinstance(reporting_structure, list):
        return False
    return any(
        isinstance(item, dict) and isinstance(item.get("in_network_files"), list) and bool(item.get("in_network_files"))
        for item in reporting_structure
    )


def _bcbs_global_solutions_first_plan_name(payload: Any) -> str | None:
    if not isinstance(payload, dict):
        return None
    for structure in payload.get("reporting_structure") or []:
        if not isinstance(structure, dict):
            continue
        for plan in structure.get("reporting_plans") or []:
            if not isinstance(plan, dict):
                continue
            name = _clean_text(plan.get("reporting_entity_name"))
            if name:
                return name
    return None


async def _bcbs_global_solutions_toc_links(
    url: str,
    *,
    max_pages: int,
    max_bytes: int,
    session: aiohttp.ClientSession,
) -> dict[str, dict[str, str]]:
    """Crawl bounded BCBS Global landing pages and collect distinct TOC links."""
    page_urls = [url]
    seen_pages: set[str] = set()
    toc_links_by_url: dict[str, dict[str, str]] = {}
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    fetch_text = discovery_override("_fetch_text", _fetch_text)
    while page_urls and len(seen_pages) < max_pages:
        page_url = page_urls.pop(0)
        page_key = canonical_or_none(page_url) or page_url
        if page_key in seen_pages:
            continue
        seen_pages.add(page_key)
        html_text = await fetch_text(page_url, max_bytes=max_bytes, session=session)
        for link in _bcbs_global_solutions_toc_links_from_html(html_text, base_url=page_url):
            link_url = str(link.get("url") or "")
            link_key = canonical_or_none(link_url) or link_url
            if link_key:
                toc_links_by_url[link_key] = link
        for landing_url in _bcbs_global_solutions_landing_links_from_html(html_text, base_url=page_url):
            landing_key = canonical_or_none(landing_url) or landing_url
            if landing_key not in seen_pages and landing_url not in page_urls:
                page_urls.append(landing_url)
    return toc_links_by_url


async def _bcbs_global_solutions_toc_target(
    source_row_dict: dict[str, Any],
    link: dict[str, str],
    *,
    resolved_from_url: str,
    resolver_type: str,
    toc_max_bytes: int,
    session: aiohttp.ClientSession,
) -> CrawlTarget | None:
    """Fetch one BCBS Global TOC and return a target only when it has network files."""
    toc_url = str(link.get("url") or "").strip()
    if not toc_url:
        return None
    try:
        toc_payload = await discovery_override("_fetch_json_value", _fetch_json_value)(
            toc_url, max_bytes=toc_max_bytes, session=session
        )
    except IncompleteToc:
        raise
    except Exception as exc:
        discovery_logger().warning("BCBS Global TOC fetch failed (%s)", type(exc).__name__)
        return None
    if not _is_bcbs_toc_in_network(toc_payload):
        return None
    plan_type = _clean_text(link.get("plan_type"))
    plan_name = _bcbs_global_solutions_first_plan_name(toc_payload)
    label = _clean_text(link.get("label")) or plan_name or plan_type
    return CrawlTarget(
        source=source_row_dict,
        url=toc_url,
        label=label or str(source_row_dict.get("display_name") or "BCBS Global TOC"),
        resolved_from_url=resolved_from_url,
        metadata={
            "resolver": resolver_type,
            "target_kind": "toc_json",
            "target_file_type": "table-of-contents",
            "target_max_bytes": toc_max_bytes,
            "plan_type": plan_type,
            "reporting_entity_name": _clean_text(toc_payload.get("reporting_entity_name")),
            "reporting_entity_type": _clean_text(toc_payload.get("reporting_entity_type")),
            "reporting_plan_name": plan_name,
        },
    )


async def _resolve_bcbs_global_solutions_mrf(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve BCBS Global Solutions pages into crawl targets."""
    resolver_type = str(resolver.get("type") or "bcbs_global_solutions_mrf")
    max_targets = _as_int(resolver.get("max_targets")) or 20
    default_toc_bytes = discovery_override("MAX_TOC_BYTES_DEFAULT", MAX_TOC_BYTES_DEFAULT)
    toc_max_bytes = _parse_size_bytes(resolver.get("toc_max_bytes")) or default_toc_bytes
    toc_links_by_url = await _bcbs_global_solutions_toc_links(
        url,
        max_pages=_as_int(resolver.get("max_pages")) or 5,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )

    crawl_targets: list[CrawlTarget] = []
    for link in toc_links_by_url.values():
        crawl_target = await _bcbs_global_solutions_toc_target(
            source_row_dict,
            link,
            resolved_from_url=url,
            resolver_type=resolver_type,
            toc_max_bytes=toc_max_bytes,
            session=session,
        )
        if crawl_target is not None:
            crawl_targets.append(crawl_target)
        if max_targets and len(crawl_targets) >= max_targets:
            break
    if not crawl_targets:
        raise ValueError(f"no BCBS Global Solutions TOCs found for {url}")
    return crawl_targets
