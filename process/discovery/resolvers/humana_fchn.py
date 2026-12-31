# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Humana PCT file-list and First Choice Health (FCHN) payor search resolvers."""

from __future__ import annotations

import html
import re
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_logger, discovery_override
from process.discovery.html_links import (
    _crawl_targets_from_html_mrf_links,
    _embedded_http_urls,
    _html_link_candidates,
)
from process.discovery.http.fetch import _fetch_json, _fetch_text
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _mrf_file_plan_label,
    _plan_info_from_label,
)
from process.discovery.platform_classifier import (
    _container_format,
    _mrf_body_file_type_from_text,
    _mrf_file_type_from_text,
)
from process.mrf_toc_spool import IncompleteToc


def _humana_pct_payload_rows(payload: dict[str, Any]) -> list[Any]:
    for key in ("aaData", "data", "rows"):
        rows = payload.get(key)
        if isinstance(rows, list):
            return rows
    return []


def _humana_pct_total_records(payload: dict[str, Any]) -> int | None:
    for key in ("iTotalDisplayRecords", "iTotalRecords", "recordsFiltered", "recordsTotal"):
        parsed = _as_int(payload.get(key))
        if parsed is not None:
            return parsed
    return None


def _humana_pct_row_text(row: Any) -> str:
    if isinstance(row, dict):
        return " ".join(str(value or "") for value in row.values())
    if isinstance(row, (list, tuple)):
        return " ".join(str(value or "") for value in row)
    return str(row or "")


def _humana_pct_file_name_from_row(row: Any) -> str | None:
    text = html.unescape(_humana_pct_row_text(row))
    for url in _embedded_http_urls(text):
        parsed = urlsplit(url)
        values = parse_qs(parsed.query).get("fileName") or parse_qs(parsed.query).get("filename")
        if values:
            return _clean_text(values[0])
        file_name = Path(parsed.path).name
        if file_name:
            return file_name
    for match in re.finditer(
        r"""(?P<name>[A-Za-z0-9._~%+ -]+(?:\.json(?:\.gz)?|\.zip|\.7z|\.csv(?:\.gz)?))""",
        text,
        flags=re.I,
    ):
        candidate = _clean_text(match.group("name"))
        if candidate:
            return candidate
    return None


def _humana_pct_download_url(base_url: str, resolver: dict[str, Any], file_name: str) -> str:
    download_path = str(resolver.get("download_path") or "/syntheticdata/Resource/DownloadTOCFile")
    return urljoin(base_url, download_path) + "?" + urlencode({"fileName": file_name})


def _humana_pct_targets_from_payload(
    source_row_dict: dict[str, Any],
    file_list_payload: dict[str, Any],
    *,
    api_url: str,
    resolver: dict[str, Any],
    resolver_type: str,
    include_body_files: bool = False,
    max_targets: int | None = None,
) -> list[CrawlTarget]:
    base_url = f"{urlsplit(api_url).scheme}://{urlsplit(api_url).netloc}/"
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    crawl_targets: list[CrawlTarget] = []
    seen_url_keys: set[str] = set()
    for file_row in _humana_pct_payload_rows(file_list_payload):
        file_name = _humana_pct_file_name_from_row(file_row)
        if not file_name:
            continue
        file_type = _mrf_file_type_from_text(file_name, _humana_pct_row_text(file_row))
        target_kind: str | None = None
        if file_type == "table-of-contents":
            target_kind = "toc_json"
        elif include_body_files:
            file_type = _mrf_body_file_type_from_text(file_name, _humana_pct_row_text(file_row))
            target_kind = "file_reference" if file_type else None
        if not target_kind or not file_type:
            continue
        url = _humana_pct_download_url(base_url, resolver, file_name)
        key = canonical_or_none(url) or url
        if key in seen_url_keys:
            continue
        seen_url_keys.add(key)
        metadata = {
            "resolver": resolver_type,
            "target_kind": target_kind,
            "target_file_type": file_type,
            "container_format": _container_format(file_name),
            "humana_file_name": file_name,
            "humana_api_url": api_url,
            "plan_info": (_plan_info_from_label(file_name) if target_kind == "file_reference" else []),
        }
        crawl_targets.append(
            CrawlTarget(
                source=source_row_dict,
                url=url,
                label=_mrf_file_plan_label(file_name) or file_name,
                resolved_from_url=api_url,
                metadata={
                    key: metadata_value
                    for key, metadata_value in metadata.items()
                    if metadata_value not in (None, "", [])
                },
            )
        )
        if max_targets and len(crawl_targets) >= max_targets:
            break
    return crawl_targets


async def _humana_pct_file_type_targets(
    source_row_dict: dict[str, Any],
    api_url: str,
    file_type: str,
    resolver: dict[str, Any],
    resolver_type: str,
    max_targets: int,
    existing_target_count: int,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Fetch bounded Humana PCT pages for one configured file type."""
    page_size = _as_int(resolver.get("page_size")) or 100
    max_pages = _as_int(resolver.get("max_pages")) or 25
    fetch_json = discovery_override("_fetch_json", _fetch_json)
    crawl_targets: list[CrawlTarget] = []
    for page in range(max_pages):
        start = page * page_size
        page_url = (
            api_url
            + "?"
            + urlencode(
                {
                    "fileType": file_type,
                    "iDisplayStart": start,
                    "iDisplayLength": page_size,
                    "sEcho": page + 1,
                }
            )
        )
        page_payload = await fetch_json(
            page_url,
            max_bytes=int(resolver.get("max_bytes") or 10 * 1024 * 1024),
            session=session,
        )
        page_rows = _humana_pct_payload_rows(page_payload)
        if not page_rows:
            break
        remaining = max_targets - existing_target_count - len(crawl_targets)
        if remaining <= 0:
            break
        crawl_targets.extend(
            _humana_pct_targets_from_payload(
                source_row_dict,
                page_payload,
                api_url=page_url,
                resolver=resolver,
                resolver_type=resolver_type,
                include_body_files=bool(resolver.get("include_body_files")),
                max_targets=remaining,
            )
        )
        total = _humana_pct_total_records(page_payload)
        if (total is not None and start + len(page_rows) >= total) or len(page_rows) < page_size:
            break
    return crawl_targets


async def _resolve_humana_pct_file_list(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve Humana PCT file-list endpoints into crawl targets."""
    resolver_type = str(resolver.get("type") or "humana_pct_file_list")
    api_url = str(resolver.get("api_url") or urljoin(url, "/syntheticdata/Resource/GetData"))
    file_types = [
        str(file_type_value).strip()
        for file_type_value in (resolver.get("file_types") or ["innetwork"])
        if str(file_type_value).strip()
    ]
    max_targets = _as_int(resolver.get("max_targets")) or 1000
    crawl_targets: list[CrawlTarget] = []
    for file_type in file_types:
        crawl_targets.extend(
            await _humana_pct_file_type_targets(
                source_row_dict,
                api_url,
                file_type,
                resolver,
                resolver_type,
                max_targets,
                len(crawl_targets),
                session,
            )
        )
        if len(crawl_targets) >= max_targets:
            break
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    if not crawl_targets:
        raise ValueError(f"no Humana PCT MRF targets found for {url}")
    return crawl_targets[:max_targets]


def _is_html_cloudflare_challenge(html_text: str) -> bool:
    lowered = str(html_text or "").lower()
    return (
        "cf-mitigated" in lowered
        or "__cf_chl" in lowered
        or "challenge-platform" in lowered
        or "<title>just a moment" in lowered
    )


def _fchn_payor_detail_urls_from_html(html_text: str, *, base_url: str) -> list[str]:
    urls: list[str] = []
    seen_urls: set[str] = set()
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=base_url):
        url = str(candidate.get("url") or "")
        path = urlsplit(url).path.lower()
        if "/payorsearch/home/payordetail/" not in path:
            continue
        key = canonical_or_none(url) or url
        if key in seen_urls:
            continue
        seen_urls.add(key)
        urls.append(url)
    return urls


def _fchn_targets_from_detail_html(
    source_record: dict[str, Any],
    html_text: str,
    *,
    detail_url: str,
    resolver_type: str,
) -> list[CrawlTarget]:
    crawl_targets = discovery_override("_crawl_targets_from_html_mrf_links", _crawl_targets_from_html_mrf_links)(
        source_record,
        html_text,
        base_url=detail_url,
        resolver=resolver_type,
    )
    enriched_targets: list[CrawlTarget] = []
    detail_id = next(
        (part for part in reversed([part for part in urlsplit(detail_url).path.split("/") if part]) if part.isdigit()),
        None,
    )
    for crawl_target in crawl_targets:
        metadata = {
            **dict(crawl_target.metadata or {}),
            "resolver": resolver_type,
            "fchn_detail_url": detail_url,
            "fchn_payor_detail_id": detail_id,
        }
        enriched_targets.append(
            CrawlTarget(
                source=source_record,
                url=crawl_target.url,
                label=crawl_target.label,
                resolved_from_url=crawl_target.resolved_from_url or detail_url,
                metadata={key: metadata_value for key, metadata_value in metadata.items() if metadata_value},
            )
        )
    return enriched_targets


async def _resolve_fchn_payor_search(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    resolver_type = str(resolver.get("type") or "fchn_payor_search")
    fetch_text = discovery_override("_fetch_text", _fetch_text)
    html_text = await fetch_text(
        url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    if _is_html_cloudflare_challenge(html_text):
        raise ValueError(f"cloudflare_challenge blocks FCHN MRF discovery for {url}")
    crawl_targets = _fchn_targets_from_detail_html(
        source_row_dict, html_text, detail_url=url, resolver_type=resolver_type
    )
    max_details = _as_int(resolver.get("max_details")) or 100
    max_targets = _as_int(resolver.get("max_targets")) or 1000
    detail_urls = _fchn_payor_detail_urls_from_html(html_text, base_url=url)
    detail_max_bytes = int(resolver.get("detail_max_bytes") or resolver.get("max_bytes") or 5 * 1024 * 1024)
    for detail_url in detail_urls[:max_details]:
        if len(crawl_targets) >= max_targets:
            break
        try:
            detail_html = await fetch_text(detail_url, max_bytes=detail_max_bytes, session=session)
        except IncompleteToc:
            raise
        except Exception as exc:
            discovery_logger().warning("FCHN detail page fetch failed (%s)", type(exc).__name__)
            continue
        if _is_html_cloudflare_challenge(detail_html):
            continue
        crawl_targets.extend(
            _fchn_targets_from_detail_html(
                source_row_dict,
                detail_html,
                detail_url=detail_url,
                resolver_type=resolver_type,
            )
        )
        crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    if not crawl_targets:
        raise ValueError(f"no FCHN MRF links found for {url}")
    return crawl_targets[:max_targets]
