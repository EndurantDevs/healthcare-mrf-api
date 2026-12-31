# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HTML directory, iframe, delegated landing, Point32, and JSON directory resolvers."""

from __future__ import annotations

import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_logger, discovery_override
from process.discovery.html_links import (
    _crawl_targets_from_html_mrf_links,
    _decode_embedded_url_text,
    _delegated_mrf_source_urls_from_html,
    _embedded_http_urls,
    _html_link_candidates,
    _html_mrf_frame_urls,
    _is_html_mrf_body_reference,
    _is_html_mrf_toc_url,
    _parse_html_mrf_links,
    _point32_directory_urls_from_html,
)
from process.discovery.http.fetch import _fetch_json, _fetch_text
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _mrf_file_plan_label,
    _parse_size_bytes,
    _plan_info_from_label,
    _source_target_payer_query,
)
from process.discovery.platform_classifier import (
    _container_format,
    _mrf_file_type_from_text,
    classify_hosting_platform,
)
from process.ext.utils import is_matching_host
from process.mrf_toc_spool import IncompleteToc


def _point32_contextual_targets(
    source_row: dict[str, Any],
    html_text: str,
    *,
    base_url: str,
    landing_url: str,
    directory_url: str | None = None,
) -> list[CrawlTarget]:
    """Bind Point32 crawl targets to landing and optional directory context."""
    crawl_targets: list[CrawlTarget] = []
    for crawl_target in discovery_override("_crawl_targets_from_html_mrf_links", _crawl_targets_from_html_mrf_links)(
        source_row,
        html_text,
        base_url=base_url,
        resolver="point32_azure_mrf_directory",
    ):
        metadata_by_field = {
            **dict(crawl_target.metadata or {}),
            "resolver": "point32_azure_mrf_directory",
            "point32_landing_url": landing_url,
        }
        if directory_url:
            metadata_by_field["point32_directory_url"] = directory_url
        crawl_targets.append(
            CrawlTarget(
                source=source_row,
                url=crawl_target.url,
                label=crawl_target.label,
                resolved_from_url=base_url,
                metadata=metadata_by_field,
            )
        )
    return crawl_targets


async def _resolve_point32_azure_mrf_directory(
    source_row: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve Point32 Azure directory pages into crawl targets."""
    crawl_targets: list[CrawlTarget] = []
    fetch_text = discovery_override("_fetch_text", _fetch_text)
    if urlsplit(url).netloc.lower().endswith(".web.core.windows.net"):
        directory_urls = [url]
    else:
        html_text = await fetch_text(
            url,
            max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
            session=session,
        )
        crawl_targets.extend(_point32_contextual_targets(source_row, html_text, base_url=url, landing_url=url))
        directory_urls = discovery_override("_point32_directory_urls_from_html", _point32_directory_urls_from_html)(
            html_text,
            base_url=url,
        )
        if not directory_urls:
            directory_urls = discovery_override("_html_mrf_directory_urls", _html_mrf_directory_urls)(
                html_text, base_url=url
            )
    max_directories = _as_int(resolver.get("max_directories")) or 5
    for directory_url in directory_urls[:max_directories]:
        directory_html = await fetch_text(
            directory_url,
            max_bytes=int(resolver.get("directory_max_bytes") or 50 * 1024 * 1024),
            session=session,
        )
        crawl_targets.extend(
            _point32_contextual_targets(
                source_row,
                directory_html,
                base_url=directory_url,
                landing_url=url,
                directory_url=directory_url,
            )
        )
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no Point32 Azure MRF directory targets found for {url}")
    return crawl_targets


def _delegated_crawl_target_with_context(
    source_record: dict[str, Any],
    delegated_target: CrawlTarget,
    delegated_url: str,
    platform: str | None,
    landing_url: str,
) -> CrawlTarget:
    """Bind one delegated target back to its original landing page."""
    metadata = {
        **dict(delegated_target.metadata or {}),
        "delegated_source_url": delegated_url,
        "delegated_source_platform": platform,
        "delegated_landing_url": landing_url,
    }
    return CrawlTarget(
        source=source_record,
        url=delegated_target.url,
        label=delegated_target.label,
        resolved_from_url=delegated_target.resolved_from_url or delegated_url,
        metadata=metadata,
    )


async def _resolve_html_delegated_mrf_links(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve direct and delegated links from an MRF landing page."""
    html_text = await discovery_override("_fetch_text", _fetch_text)(
        url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    crawl_targets = discovery_override("_crawl_targets_from_html_mrf_links", _crawl_targets_from_html_mrf_links)(
        source_record,
        html_text,
        base_url=url,
        resolver="html_delegated_mrf_links",
    )
    max_links = _as_int(resolver.get("max_links")) or 40
    delegated_urls = discovery_override("_delegated_mrf_source_urls_from_html", _delegated_mrf_source_urls_from_html)(
        html_text, base_url=url
    )
    for delegated_url in delegated_urls[:max_links]:
        platform = discovery_override("classify_hosting_platform", classify_hosting_platform)(delegated_url)
        nested_source_by_field = {
            **source_record,
            "hosting_platform": platform,
            "index_url": delegated_url,
            "human_url": delegated_url,
        }
        try:
            delegated_targets = await discovery_attr("_crawl_targets_for_source")(
                nested_source_by_field, delegated_url, session, target_limit=_as_int(resolver.get("max_targets"))
            )
        except IncompleteToc:
            raise
        except Exception as exc:
            discovery_logger().warning("Delegated MRF link discovery failed (%s)", type(exc).__name__)
            continue
        for delegated_target in delegated_targets:
            crawl_targets.append(
                _delegated_crawl_target_with_context(source_record, delegated_target, delegated_url, platform, url)
            )
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no delegated MRF links found for {url}")
    return crawl_targets


async def _delegated_crawl_targets(
    source_row: dict[str, Any],
    url: str,
    html_text: str,
    session: aiohttp.ClientSession,
    target_limit: int | None,
) -> list[CrawlTarget]:
    delegated_targets: list[CrawlTarget] = []
    delegated_urls = discovery_override("_delegated_mrf_source_urls_from_html", _delegated_mrf_source_urls_from_html)(
        html_text, base_url=url
    )
    classify_platform = discovery_override("classify_hosting_platform", classify_hosting_platform)
    crawl_for_source = discovery_attr("_crawl_targets_for_source")
    for delegated_url in delegated_urls:
        delegated_platform = classify_platform(delegated_url)
        if not delegated_platform:
            continue
        nested_targets = await crawl_for_source(
            {**source_row, "hosting_platform": delegated_platform},
            delegated_url,
            session,
            target_limit=target_limit,
        )
        for nested_target in nested_targets:
            metadata = dict(nested_target.metadata or {})
            metadata.setdefault("delegated_source_url", delegated_url)
            metadata.setdefault("delegated_source_platform", delegated_platform)
            delegated_targets.append(
                CrawlTarget(
                    source=source_row,
                    url=nested_target.url,
                    label=nested_target.label,
                    resolved_from_url=url,
                    metadata=metadata,
                )
            )
            if target_limit and target_limit > 0 and len(delegated_targets) >= target_limit:
                return delegated_targets[:target_limit]
    return _dedupe_crawl_targets_by_url(delegated_targets)


def _is_target_url_pattern_match(target: CrawlTarget, patterns: Iterable[Any]) -> bool:
    url = str(target.url or "")
    return any(str(pattern or "").strip() and re.search(str(pattern), url, flags=re.IGNORECASE) for pattern in patterns)


def _filter_crawl_targets_by_resolver_patterns(
    targets: list[CrawlTarget], resolver: dict[str, Any]
) -> list[CrawlTarget]:
    include_patterns = list(resolver.get("include_url_patterns") or [])
    exclude_patterns = list(resolver.get("exclude_url_patterns") or [])
    if include_patterns:
        targets = [target for target in targets if _is_target_url_pattern_match(target, include_patterns)]
    if exclude_patterns:
        targets = [target for target in targets if not _is_target_url_pattern_match(target, exclude_patterns)]
    return targets


def _crawl_target_with_context(
    crawl_target: CrawlTarget,
    **context: str,
) -> CrawlTarget:
    """Copy one crawl target while attaching directory or frame provenance."""
    return CrawlTarget(
        source=crawl_target.source,
        url=crawl_target.url,
        label=crawl_target.label,
        resolved_from_url=crawl_target.resolved_from_url,
        metadata={
            **dict(crawl_target.metadata or {}),
            **context,
        },
    )


async def _nested_html_directory_targets(
    source_row: dict[str, Any],
    directory_url: str,
    directory_html: str,
    *,
    resolver: dict[str, Any],
    target_max_bytes: int | None,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve the bounded second level of one HTML MRF directory."""
    nested_targets: list[CrawlTarget] = []
    nested_directory_urls = discovery_override("_html_mrf_directory_urls", _html_mrf_directory_urls)(
        directory_html,
        base_url=directory_url,
    )
    max_nested_directories = _as_int(resolver.get("max_nested_directories_per_directory")) or 5
    directory_max_bytes = int(resolver.get("directory_max_bytes") or resolver.get("max_bytes") or 5 * 1024 * 1024)
    fetch_text = discovery_override("_fetch_text", _fetch_text)
    for nested_directory_url in nested_directory_urls[:max_nested_directories]:
        try:
            nested_directory_html = await fetch_text(
                nested_directory_url, max_bytes=directory_max_bytes, session=session
            )
        except IncompleteToc:
            raise
        except Exception as exc:
            discovery_logger().warning("Nested HTML MRF directory fetch failed (%s)", type(exc).__name__)
            continue
        crawl_targets = discovery_override("_crawl_targets_from_html_mrf_links", _crawl_targets_from_html_mrf_links)(
            source_row,
            nested_directory_html,
            base_url=nested_directory_url,
            resolver="html_mrf_nested_directory_link",
            target_max_bytes=target_max_bytes,
        )
        nested_targets.extend(
            _crawl_target_with_context(
                crawl_target,
                directory_url=directory_url,
                nested_directory_url=nested_directory_url,
            )
            for crawl_target in crawl_targets
        )
    return nested_targets


async def _html_directory_targets(
    source_row: dict[str, Any],
    html_text: str,
    *,
    url: str,
    resolver: dict[str, Any],
    target_max_bytes: int | None,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve the bounded directory links advertised by one landing page."""
    crawl_targets: list[CrawlTarget] = []
    directory_urls = discovery_override("_html_mrf_directory_urls", _html_mrf_directory_urls)(html_text, base_url=url)
    max_directories = _as_int(resolver.get("max_directories")) or 10
    directory_max_bytes = int(resolver.get("directory_max_bytes") or resolver.get("max_bytes") or 5 * 1024 * 1024)
    fetch_text = discovery_override("_fetch_text", _fetch_text)
    for directory_url in directory_urls[:max_directories]:
        try:
            directory_html = await fetch_text(directory_url, max_bytes=directory_max_bytes, session=session)
        except IncompleteToc:
            raise
        except Exception as exc:
            discovery_logger().warning("HTML MRF directory fetch failed (%s)", type(exc).__name__)
            continue
        directory_targets = discovery_override(
            "_crawl_targets_from_html_mrf_links", _crawl_targets_from_html_mrf_links
        )(
            source_row,
            directory_html,
            base_url=directory_url,
            resolver="html_mrf_directory_link",
            target_max_bytes=target_max_bytes,
        )
        if not directory_targets:
            crawl_targets.extend(
                await _nested_html_directory_targets(
                    source_row,
                    directory_url,
                    directory_html,
                    resolver=resolver,
                    target_max_bytes=target_max_bytes,
                    session=session,
                )
            )
        crawl_targets.extend(
            _crawl_target_with_context(crawl_target, directory_url=directory_url) for crawl_target in directory_targets
        )
    return crawl_targets


async def _html_frame_targets(
    source_row: dict[str, Any],
    html_text: str,
    *,
    url: str,
    resolver: dict[str, Any],
    target_max_bytes: int | None,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve bounded iframe links when a landing page has no direct targets."""
    crawl_targets: list[CrawlTarget] = []
    frame_urls = discovery_override("_html_mrf_frame_urls", _html_mrf_frame_urls)(html_text, base_url=url)
    max_frames = _as_int(resolver.get("max_frames")) or 5
    frame_max_bytes = int(
        resolver.get("frame_max_bytes")
        or resolver.get("directory_max_bytes")
        or resolver.get("max_bytes")
        or 5 * 1024 * 1024
    )
    fetch_text = discovery_override("_fetch_text", _fetch_text)
    for frame_url in frame_urls[:max_frames]:
        try:
            frame_html = await fetch_text(frame_url, max_bytes=frame_max_bytes, session=session)
        except IncompleteToc:
            raise
        except Exception as exc:
            discovery_logger().warning("HTML MRF iframe fetch failed (%s)", type(exc).__name__)
            continue
        frame_targets = discovery_override("_crawl_targets_from_html_mrf_links", _crawl_targets_from_html_mrf_links)(
            source_row,
            frame_html,
            base_url=frame_url,
            resolver="html_mrf_frame_link",
            target_max_bytes=target_max_bytes,
        )
        crawl_targets.extend(
            _crawl_target_with_context(crawl_target, frame_url=frame_url) for crawl_target in frame_targets
        )
    return crawl_targets


def _finalize_html_mrf_targets(
    crawl_targets: list[CrawlTarget],
    source_row: dict[str, Any],
    resolver: dict[str, Any],
    *,
    url: str,
) -> list[CrawlTarget]:
    """Apply resolver filters, payer matching, and the final target bound."""
    crawl_targets = _filter_crawl_targets_by_resolver_patterns(crawl_targets, resolver)
    target_query = _source_target_payer_query(source_row)
    if target_query:
        matched_target = discovery_attr("_matched_query_expansion_target")
        crawl_targets = [
            matched
            for crawl_target in crawl_targets
            if (matched := matched_target(crawl_target, target_query)) is not None
        ]
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no direct HTML MRF links found for {url}")
    return crawl_targets


async def _resolve_html_mrf_links(
    source_row: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve an HTML MRF directory into crawl targets."""
    html_text = await discovery_override("_fetch_text", _fetch_text)(
        url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    target_max_bytes = _parse_size_bytes(resolver.get("toc_max_bytes"))
    crawl_targets = discovery_override("_crawl_targets_from_html_mrf_links", _crawl_targets_from_html_mrf_links)(
        source_row,
        html_text,
        base_url=url,
        resolver="html_mrf_links",
        target_max_bytes=target_max_bytes,
    )
    follow_directory_links = resolver.get("follow_directory_links", True) and (
        not crawl_targets or bool(resolver.get("follow_directory_links_when_targets"))
    )
    if follow_directory_links:
        crawl_targets.extend(
            await _html_directory_targets(
                source_row,
                html_text,
                url=url,
                resolver=resolver,
                target_max_bytes=target_max_bytes,
                session=session,
            )
        )
        crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    if not crawl_targets and resolver.get("follow_iframe_links", True):
        crawl_targets.extend(
            await _html_frame_targets(
                source_row,
                html_text,
                url=url,
                resolver=resolver,
                target_max_bytes=target_max_bytes,
                session=session,
            )
        )
        crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    return _finalize_html_mrf_targets(crawl_targets, source_row, resolver, url=url)


def _html_mrf_directory_urls(html_text: str, *, base_url: str) -> list[str]:
    """Extract likely MRF directory URLs from an HTML page."""
    urls: list[str] = []
    seen_urls: set[str] = set()
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    base_key = canonical_or_none(base_url) or base_url
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=base_url):
        url = str(candidate.get("url") or "")
        parsed = urlsplit(url)
        host, path = parsed.netloc.lower(), parsed.path.lower()
        file_name = Path(path).name
        text = f"{path} {_clean_text(candidate.get('label'))}".lower().replace("_", "-")
        if host == "github.com" and path.startswith("/cmsgov/price-transparency-guide"):
            continue
        if is_matching_host(host, "cms.gov") and "price-transparency" in path:
            continue
        is_azure_html_mrf_listing = (
            host.endswith(".blob.core.windows.net")
            and "mrf-output/" in path
            and file_name.endswith((".html", ".htm"))
            and "mrf" in text
        )
        autoindex_month_directory = (
            host in {"ehptransparency.org", "www.ehptransparency.org"}
            and path.endswith("/")
            and re.search(r"/[a-z]+-20\d{2}/?$", path.replace("_", "-"))
        )
        if not (path.endswith("/") or "." not in file_name or is_azure_html_mrf_listing or autoindex_month_directory):
            continue
        if not path.endswith("/") and "." not in file_name:
            base_host = urlsplit(base_url).netloc.lower()
            host = parsed.netloc.lower()
            if host != base_host and "mrf" not in f"{host} {path} {text}":
                continue
        if not autoindex_month_directory and not any(
            token in text
            for token in (
                "/mrf/",
                "mrf",
                "machine-readable",
                "machine readable",
                "transparency",
                "in-network",
                "out-of-network",
                "allowed",
                "toc",
                "table-of-contents",
            )
        ):
            continue
        key = canonical_or_none(url) or url
        if key == base_key or key in seen_urls:
            continue
        seen_urls.add(key)
        urls.append(url)
    return urls


def _parse_html_mrf_metadata_links(html_text: str, *, base_url: str) -> list[dict[str, Any]]:
    return [
        {
            "url": target["url"],
            "label": Path(urlsplit(str(target["url"])).path).name or target["label"],
        }
        for target in discovery_override("_parse_html_mrf_links", _parse_html_mrf_links)(html_text, base_url=base_url)
        if target.get("target_kind") == "metadata_text"
    ]


def _json_mrf_directory_links_from_html(html_text: str, *, base_url: str) -> list[str]:
    urls: list[str] = []
    seen_url_keys: set[str] = set()
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    candidates = [
        str(link_candidate.get("url") or "")
        for link_candidate in discovery_override("_html_link_candidates", _html_link_candidates)(
            html_text, base_url=base_url
        )
    ]
    candidates.extend(_embedded_http_urls(html_text))
    for url in candidates:
        parsed = urlsplit(url)
        path = parsed.path.lower()
        label = Path(path).name.lower()
        text = f"{path} {label}".replace("_", "-")
        if not path.endswith(".json"):
            continue
        if not any(
            token in text
            for token in (
                "directory",
                "mrf",
                "machine-readable",
                "transparency",
                "toc",
                "tcr",
            )
        ):
            continue
        key = canonical_or_none(url) or url
        if key in seen_url_keys:
            continue
        seen_url_keys.add(key)
        urls.append(url)
    return urls


def _embedded_mrf_urls(value: str, *, base_url: str | None = None) -> list[str]:
    urls = list(_embedded_http_urls(value))
    if base_url:
        relative_text = re.sub(
            r"https?://[^\s|)<>\"']+",
            " ",
            _decode_embedded_url_text(value),
        )
        for match in re.finditer(
            r"""(?<![A-Za-z0-9:/])(?P<url>/(?!/)[A-Za-z0-9._~!$&'()*+,;=:@%/-]+(?:\.json(?:\.gz)?|\.zip|\.7z|\.csv)(?:\?[A-Za-z0-9._~!$&'()*+,;=:@%/?-]+)?)""",
            relative_text,
        ):
            relative = match.group("url").strip()
            if not relative or relative.lower().startswith(("http://", "https://")):
                continue
            url = urljoin(base_url, relative)
            if url not in urls:
                urls.append(url)
    return urls


def _json_mrf_directory_crawl_target(
    source_row_dict: dict[str, Any],
    file_url: str,
    *,
    directory_url: str,
    resolver_type: str,
) -> CrawlTarget | None:
    """Build one typed crawl target from a JSON-directory file URL."""
    label = Path(urlsplit(file_url).path).name
    if _is_html_mrf_toc_url(file_url, label):
        target_kind = "toc_json"
        target_file_type = "table-of-contents"
    elif _is_html_mrf_body_reference(file_url, label):
        target_kind = "file_reference"
        target_file_type = _mrf_file_type_from_text(file_url, label)
    else:
        return None
    if not target_file_type:
        return None
    plan_info = _plan_info_from_label(label) if target_kind == "file_reference" else []
    metadata_by_field = {
        "resolver": resolver_type,
        "target_kind": target_kind,
        "target_file_type": target_file_type,
        "container_format": _container_format(file_url),
        "directory_url": directory_url,
        "plan_info": plan_info,
    }
    return CrawlTarget(
        source=source_row_dict,
        url=file_url,
        label=_mrf_file_plan_label(label) or label,
        resolved_from_url=directory_url,
        metadata={
            key: metadata_value
            for key, metadata_value in metadata_by_field.items()
            if metadata_value not in (None, "", [])
        },
    )


def _collect_json_mrf_directory_targets(
    source_row_dict: dict[str, Any],
    directory_value: Any,
    *,
    directory_url: str,
    resolver_type: str,
    crawl_targets: list[CrawlTarget],
    seen_url_keys: set[str],
) -> None:
    """Walk nested JSON values and collect unique MRF crawl targets."""
    if isinstance(directory_value, dict):
        for nested in directory_value.values():
            _collect_json_mrf_directory_targets(
                source_row_dict,
                nested,
                directory_url=directory_url,
                resolver_type=resolver_type,
                crawl_targets=crawl_targets,
                seen_url_keys=seen_url_keys,
            )
        return
    if isinstance(directory_value, list):
        for nested in directory_value:
            _collect_json_mrf_directory_targets(
                source_row_dict,
                nested,
                directory_url=directory_url,
                resolver_type=resolver_type,
                crawl_targets=crawl_targets,
                seen_url_keys=seen_url_keys,
            )
        return
    if not isinstance(directory_value, str):
        return
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    for file_url in _embedded_mrf_urls(directory_value, base_url=directory_url):
        url_key = canonical_or_none(file_url) or file_url
        if url_key in seen_url_keys:
            continue
        crawl_target = _json_mrf_directory_crawl_target(
            source_row_dict,
            file_url,
            directory_url=directory_url,
            resolver_type=resolver_type,
        )
        if crawl_target is None:
            continue
        seen_url_keys.add(url_key)
        crawl_targets.append(crawl_target)


def _json_mrf_directory_targets_from_payload(
    source_row_dict: dict[str, Any],
    directory_payload: Any,
    *,
    directory_url: str,
    resolver_type: str,
) -> list[CrawlTarget]:
    """Walk a JSON directory payload and build unique crawl targets."""
    crawl_targets: list[CrawlTarget] = []
    _collect_json_mrf_directory_targets(
        source_row_dict,
        directory_payload,
        directory_url=directory_url,
        resolver_type=resolver_type,
        crawl_targets=crawl_targets,
        seen_url_keys=set(),
    )
    return crawl_targets


async def _resolve_json_mrf_directory_links(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    if urlsplit(url).path.lower().endswith(".json"):
        directory_urls = [url]
    else:
        html_text = await discovery_override("_fetch_text", _fetch_text)(
            url,
            max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
            session=session,
        )
        directory_urls = _json_mrf_directory_links_from_html(html_text, base_url=url)
    max_directories = _as_int(resolver.get("max_directories")) or 20
    fetch_json = discovery_override("_fetch_json", _fetch_json)
    crawl_targets: list[CrawlTarget] = []
    for directory_url in directory_urls[:max_directories]:
        directory_payload = await fetch_json(
            directory_url,
            max_bytes=int(resolver.get("directory_max_bytes") or 20 * 1024 * 1024),
            session=session,
        )
        crawl_targets.extend(
            _json_mrf_directory_targets_from_payload(
                source_row_dict,
                directory_payload,
                directory_url=directory_url,
                resolver_type="json_mrf_directory_links",
            )
        )
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no JSON directory MRF targets found for {url}")
    return crawl_targets
