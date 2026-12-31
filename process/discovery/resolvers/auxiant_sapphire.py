# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Auxiant WordPress, Sapphire static-query, and HealthGram MRF discovery resolvers."""

from __future__ import annotations

import html
import json
import re
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, quote, urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.html_links import _html_link_candidates, _is_html_mrf_toc_url, _parse_html_mrf_links
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _domain,
    _truncate_text,
    _url_origin,
)
from process.discovery.platform_classifier import _container_format, _mrf_file_type_from_text, classify_hosting_platform
from process.mrf_toc_spool import IncompleteToc


def _wordpress_entry_content(html_text: str) -> str:
    match = re.search(
        r"""<div\b[^>]*class=(?P<quote>["'])(?=[^"']*\bentry-content\b)[^"']*(?P=quote)[^>]*>(?P<content>.*?)</div>\s*<!--\s*\.entry-content\s*-->""",
        html_text or "",
        flags=re.I | re.S,
    )
    return match.group("content") if match else (html_text or "")


def _auxiant_directory_url(url: str, resolver: dict[str, Any]) -> str:
    path = str(resolver.get("directory_path") or "/directory-of-data-sources/").strip() or "/directory-of-data-sources/"
    return urljoin(_url_origin(url) + "/", path.lstrip("/"))


def _auxiant_network_label(label: Any) -> str:
    return _clean_text(str(label or "").lstrip("*"))


def _auxiant_anchor_links(html_text: str, *, base_url: str) -> list[dict[str, str]]:
    links: list[dict[str, str]] = []
    for match in re.finditer(
        r"<a\b(?P<attrs>[^>]*)>(?P<label>.*?)</a\s*>",
        html_text or "",
        flags=re.I | re.S,
    ):
        href_match = re.search(
            r"""href\s*=\s*(?P<quote>["'])(?P<value>.*?)(?P=quote)""",
            match.group("attrs") or "",
            flags=re.I | re.S,
        )
        if not href_match:
            continue
        raw = html.unescape(str(href_match.group("value") or "")).strip()
        if not raw or raw.lower().startswith(("javascript:", "mailto:", "tel:", "#")):
            continue
        label = html.unescape(re.sub(r"<[^>]+>", " ", match.group("label") or "")).replace("\xa0", " ")
        label = re.sub(r"\s+", " ", label).strip()
        links.append({"url": urljoin(base_url, raw), "label": label})
    return links


def _parse_auxiant_directory_networks(
    html_text: str,
    *,
    base_url: str,
    data_available_only: bool = True,
) -> list[dict[str, Any]]:
    content = _wordpress_entry_content(html_text)
    base_host = _domain(base_url)
    network_by_url: dict[str, dict[str, Any]] = {}
    for candidate in _auxiant_anchor_links(content, base_url=base_url):
        raw_label = str(candidate.get("label") or "").strip()
        if not raw_label:
            continue
        is_data_available = raw_label.startswith("*")
        if data_available_only and not is_data_available:
            continue
        url = str(candidate.get("url") or "").strip()
        if _domain(url) != base_host:
            continue
        path = urlsplit(url).path.rstrip("/") + "/"
        if path in {"/", "/directory-of-data-sources/", "/implementation-in-process/"}:
            continue
        if path.startswith(("/wp-", "/index/")):
            continue
        label = _auxiant_network_label(raw_label)
        if not label:
            continue
        key = _canonical_or_none(url) or url
        previous = network_by_url.get(key)
        if previous and previous.get("data_available"):
            continue
        network_by_url[key] = {
            "url": url,
            "label": label,
            "data_available": is_data_available,
        }
    return list(network_by_url.values())


def _auxiant_download_extension(url: str | None, label: str | None = None) -> str | None:
    parsed = urlsplit(str(url or ""))
    text = f"{parsed.path} {parsed.query} {label or ''}".lower()
    for extension in (".json.gz", ".json.zip", ".zip", ".7z", ".json", ".csv", ".gz"):
        if extension in text:
            return extension
    return None


def _auxiant_container_format(url: str | None, label: str | None = None) -> str | None:
    detected = _container_format(url)
    if detected:
        return detected
    extension = _auxiant_download_extension(url, label)
    if extension in {".zip", ".json.zip"}:
        return "zip"
    if extension == ".7z":
        return "7z"
    if extension in {".json.gz", ".gz"}:
        return "gzip"
    return None


def _is_auxiant_download_link(url: str | None, label: str | None = None) -> bool:
    if not _auxiant_download_extension(url, label):
        return False
    parsed = urlsplit(str(url or ""))
    path = parsed.path.lower()
    if path.startswith(("/wp-content/", "/wp-includes/")):
        return False
    if path.startswith("/wp-admin/admin-ajax.php"):
        query_params_by_name = {key.lower(): value for key, value in parse_qsl(parsed.query, keep_blank_values=True)}
        return query_params_by_name.get("cmd") == "file"
    return True


def _auxiant_file_type(url: str | None, label: str | None = None) -> str:
    text = f"{url or ''} {label or ''}".lower().replace("_", "-")
    if any(
        token in text
        for token in (
            "allowed-amount",
            "allowed amount",
            "out-of-network",
            "out of network",
            "/oon/",
            " oon ",
            "oon-mrf",
        )
    ):
        return "allowed-amounts"
    if any(token in text for token in ("payer-drug", "prescription-drug", "pharmacy", " rx ", "/rx/")):
        return "payer-drug"
    return _mrf_file_type_from_text(url, label) or "in-network"


def _parse_auxiant_page_links(html_text: str, *, base_url: str) -> list[dict[str, Any]]:
    content = _wordpress_entry_content(html_text)
    base_host = _domain(base_url)
    link_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(content, base_url=base_url):
        if candidate.get("attr") != "href":
            continue
        url = str(candidate.get("url") or "").strip()
        if not url:
            continue
        label = _clean_text(candidate.get("label")) or Path(urlsplit(url).path).name or "MRF file"
        if "return to list" in label.lower():
            continue
        parsed = urlsplit(url)
        if _is_auxiant_download_link(url, label):
            key = ("file_reference", _canonical_or_none(url) or url)
            link_by_key[key] = {
                "url": url,
                "label": label,
                "target_kind": "file_reference",
                "target_file_type": _auxiant_file_type(url, label),
                "container_format": _auxiant_container_format(url, label),
            }
            continue
        if parsed.scheme in {"http", "https"} and _domain(url) != base_host:
            key = ("external_landing", _canonical_or_none(url) or url)
            link_by_key[key] = {
                "url": url,
                "label": label,
                "target_kind": "external_landing",
                "hosting_platform": discovery_override("classify_hosting_platform", classify_hosting_platform)(url),
            }
    return list(link_by_key.values())


def _auxiant_display_label(network_name: str) -> str:
    return f"Auxiant - {network_name}" if network_name else "Auxiant"


def _auxiant_direct_target(
    source: dict[str, Any],
    link: dict[str, Any],
    *,
    network_name: str,
    page_url: str,
    directory_url: str,
    resolver_type: str,
) -> CrawlTarget:
    return CrawlTarget(
        source=source,
        url=str(link["url"]),
        label=_auxiant_display_label(network_name),
        resolved_from_url=page_url,
        metadata={
            "resolver": resolver_type,
            "target_kind": "file_reference",
            "target_file_type": link.get("target_file_type"),
            "container_format": link.get("container_format"),
            "auxiant_network_name": network_name,
            "auxiant_network_url": page_url,
            "auxiant_directory_url": directory_url,
            "file_label": link.get("label"),
        },
    )


def _auxiant_landing_target(
    source_record: dict[str, Any],
    *,
    network_name: str,
    page_url: str,
    directory_url: str,
    landing_url: str,
    resolver_type: str,
    landing_label: str | None = None,
    nested_error: str | None = None,
) -> CrawlTarget:
    return CrawlTarget(
        source=source_record,
        url=landing_url,
        label=_auxiant_display_label(network_name),
        resolved_from_url=page_url,
        metadata={
            "resolver": resolver_type,
            "target_kind": "source_landing_page",
            "target_file_type": "source-landing-page",
            "auxiant_network_name": network_name,
            "auxiant_network_url": page_url,
            "auxiant_directory_url": directory_url,
            "external_source_url": landing_url if landing_url != page_url else None,
            "external_hosting_platform": discovery_override("classify_hosting_platform", classify_hosting_platform)(
                landing_url
            ),
            "landing_label": landing_label,
            "landing_reason": (
                "auxiant_page_without_file_links" if landing_url == page_url else "external_landing_no_concrete_targets"
            ),
            "nested_error": _truncate_text(nested_error, 500),
        },
    )


def _auxiant_annotated_target(
    nested_target: CrawlTarget,
    *,
    source_record: dict[str, Any],
    network_name: str,
    page_url: str,
    directory_url: str,
    external_url: str,
    resolver_type: str,
) -> CrawlTarget:
    metadata = dict(nested_target.metadata or {})
    nested_resolver = metadata.get("resolver")
    metadata.update(
        {
            "resolver": resolver_type,
            "nested_resolver": nested_resolver,
            "auxiant_network_name": network_name,
            "auxiant_network_url": page_url,
            "auxiant_directory_url": directory_url,
            "external_source_url": external_url,
            "external_hosting_platform": discovery_override("classify_hosting_platform", classify_hosting_platform)(
                external_url
            ),
            "nested_target_label": nested_target.label,
        }
    )
    return CrawlTarget(
        source=source_record,
        url=nested_target.url,
        label=_auxiant_display_label(network_name),
        resolved_from_url=nested_target.resolved_from_url or external_url,
        metadata=metadata,
    )


async def _auxiant_nested_link_targets(
    source_record: dict[str, Any],
    link: dict[str, Any],
    network_name: str,
    page_url: str,
    directory_url: str,
    resolver_type: str,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    external_url = str(link.get("url") or "").strip()
    if not external_url:
        return []
    nested_source_by_field = {
        **source_record,
        "hosting_platform": discovery_override("classify_hosting_platform", classify_hosting_platform)(external_url),
    }
    nested_error: str | None = None
    try:
        nested_targets = await discovery_attr("_crawl_targets_for_source")(
            nested_source_by_field, external_url, session
        )
    except IncompleteToc:
        raise
    except Exception as exc:
        nested_targets = []
        nested_error = f"{type(exc).__name__}: {exc}"
    if nested_targets:
        return [
            _auxiant_annotated_target(
                nested_target,
                source_record=source_record,
                network_name=network_name,
                page_url=page_url,
                directory_url=directory_url,
                external_url=external_url,
                resolver_type=resolver_type,
            )
            for nested_target in nested_targets
        ]
    return [
        _auxiant_landing_target(
            source_record,
            network_name=network_name,
            page_url=page_url,
            directory_url=directory_url,
            landing_url=external_url,
            resolver_type=resolver_type,
            landing_label=str(link.get("label") or ""),
            nested_error=nested_error,
        )
    ]


async def _auxiant_network_targets(
    source_record: dict[str, Any],
    network: dict[str, Any],
    directory_url: str,
    resolver_type: str,
    page_max_bytes: int,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    page_url = str(network["url"])
    network_name = str(network["label"])
    page_html = await discovery_attr("_fetch_text")(page_url, max_bytes=page_max_bytes, session=session)
    page_links = discovery_override("_parse_auxiant_page_links", _parse_auxiant_page_links)(
        page_html, base_url=page_url
    )
    crawl_targets: list[CrawlTarget] = []
    for link in page_links:
        if link.get("target_kind") == "file_reference":
            crawl_targets.append(
                _auxiant_direct_target(
                    source_record,
                    link,
                    network_name=network_name,
                    page_url=page_url,
                    directory_url=directory_url,
                    resolver_type=resolver_type,
                )
            )
        else:
            crawl_targets.extend(
                await _auxiant_nested_link_targets(
                    source_record,
                    link,
                    network_name,
                    page_url,
                    directory_url,
                    resolver_type,
                    session,
                )
            )
    if not page_links:
        crawl_targets.append(
            _auxiant_landing_target(
                source_record,
                network_name=network_name,
                page_url=page_url,
                directory_url=directory_url,
                landing_url=page_url,
                resolver_type=resolver_type,
                landing_label=network_name,
            )
        )
    return crawl_targets


async def _resolve_auxiant_wordpress_directory(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve Auxiant WordPress directory pages into crawl targets."""
    resolver_type = str(resolver.get("type") or "auxiant_wordpress_directory")
    directory_url = _auxiant_directory_url(url, resolver)
    directory_html = await discovery_attr("_fetch_text")(
        directory_url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    networks = discovery_override("_parse_auxiant_directory_networks", _parse_auxiant_directory_networks)(
        directory_html,
        base_url=directory_url,
        data_available_only=bool(resolver.get("data_available_only", True)),
    )
    max_networks = _as_int(resolver.get("max_networks"))
    if max_networks:
        networks = networks[:max_networks]
    crawl_targets: list[CrawlTarget] = []
    for link in discovery_override("_parse_auxiant_page_links", _parse_auxiant_page_links)(
        directory_html, base_url=directory_url
    ):
        if link.get("target_kind") == "file_reference":
            crawl_targets.append(
                _auxiant_direct_target(
                    source_record,
                    link,
                    network_name="Historical Out of Network Allowed Amounts",
                    page_url=directory_url,
                    directory_url=directory_url,
                    resolver_type=resolver_type,
                )
            )

    for network in networks:
        crawl_targets.extend(
            await _auxiant_network_targets(
                source_record,
                network,
                directory_url,
                resolver_type,
                int(resolver.get("page_max_bytes") or 10 * 1024 * 1024),
                session,
            )
        )
    if not crawl_targets:
        raise ValueError(f"no Auxiant network MRF links found for {directory_url}")
    return crawl_targets


def _sapphire_toc_target(
    raw_url: Any,
    *,
    base_url: str | None,
    label: Any = None,
    file_name: Any = None,
    payer_name: Any = None,
) -> dict[str, Any] | None:
    raw_url_text = html.unescape(str(raw_url or "")).strip()
    if not raw_url_text:
        return None
    url = urljoin(base_url or "", raw_url_text)
    path = urlsplit(url).path
    path_lower = path.lower()
    if "/tocs/" not in path_lower:
        return None
    inferred_file_name = str(file_name or Path(path).name or "").strip()
    inferred_payer_name = _clean_text(payer_name)
    clean_label = _clean_text(label)
    generic_labels = {
        "",
        "copy",
        "download",
        "duplicate",
        "file",
        "open",
        "view",
        inferred_file_name.lower(),
    }
    if clean_label.lower() in generic_labels:
        clean_label = ""
    inferred_label = (
        clean_label
        or inferred_payer_name
        or discovery_attr("_label_from_index_name")(inferred_file_name or Path(path).name)
    )
    if not _is_html_mrf_toc_url(url, inferred_file_name or inferred_label):
        return None
    target_by_field: dict[str, Any] = {
        "url": url,
        "label": inferred_label,
    }
    if inferred_file_name:
        target_by_field["file_name"] = inferred_file_name
    if inferred_payer_name:
        target_by_field["payer_name"] = inferred_payer_name
    return target_by_field


def _parse_sapphire_toc_links(html_text: str, *, base_url: str) -> list[dict[str, Any]]:
    target_by_url: dict[str, dict[str, Any]] = {}
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(
        html_text or "", base_url=base_url
    ):
        target = _sapphire_toc_target(
            candidate.get("url"),
            base_url=base_url,
            label=candidate.get("label"),
        )
        if not target:
            continue
        target_by_url[_canonical_or_none(str(target["url"])) or str(target["url"])] = target
    decoded_text = (html_text or "").replace("\\/", "/")
    for match in re.finditer(
        r"""(?P<quote>["'])(?P<url>(?:https?://[^"']+)?/tocs/[^"']+)(?P=quote)""",
        decoded_text,
        flags=re.I,
    ):
        raw = match.group("url")
        target = _sapphire_toc_target(raw, base_url=base_url)
        if not target:
            continue
        target_by_url.setdefault(
            _canonical_or_none(str(target["url"])) or str(target["url"]),
            target,
        )
    return list(target_by_url.values())


def _sapphire_origin_url(url: str) -> str:
    parsed = urlsplit(str(url or ""))
    if not parsed.scheme or not parsed.netloc:
        return url
    return f"{parsed.scheme}://{parsed.netloc}/"


def _sapphire_query_slug_variants(query: str | None) -> list[str]:
    raw = _clean_text(query)
    if not raw:
        return []
    normalized = raw.lower()
    replacement_by_suffix = {
        " incorporated": " inc",
        " limited liability company": " llc",
        " corporation": " corp",
        " company": " co",
    }
    for old, new in replacement_by_suffix.items():
        normalized = normalized.replace(old, new)
    tokens = re.findall(r"[a-z0-9]+", normalized)
    if not tokens:
        return []
    variants: list[list[str]] = [tokens]
    corporate_suffixes = {"inc", "llc", "ltd", "co", "corp", "corporation", "company"}
    if len(tokens) > 1 and tokens[-1] in corporate_suffixes:
        variants.append(tokens[:-1])
    elif len(tokens) > 1:
        variants.extend([tokens + [suffix] for suffix in ("inc", "llc", "corp", "co")])
    slugs: list[str] = []
    for variant in variants:
        for separator in ("-", "_"):
            slug = separator.join(variant).strip(separator)
            if slug and slug not in slugs:
                slugs.append(slug)
    return slugs[:12]


async def _sapphire_query_probe_targets(
    source_record: dict[str, Any],
    url: str,
    query: str | None,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    if discovery_override("classify_hosting_platform", classify_hosting_platform)(url) != "sapphire":
        return []
    origin = _sapphire_origin_url(url)
    crawl_targets: list[CrawlTarget] = []
    for slug in _sapphire_query_slug_variants(query):
        probe_url = urljoin(origin, f"tocs/current/{slug}")
        head = await discovery_attr("_head_url")(probe_url, session=session)
        if str(head.get("status") or "") != "ok":
            continue
        crawl_targets.append(
            CrawlTarget(
                source=source_record,
                url=probe_url,
                label=_clean_text(query) or discovery_attr("_label_from_index_name")(slug),
                resolved_from_url=url,
                metadata={
                    "resolver": "sapphire_html_tocs",
                    "file_name": slug,
                    "payer_name": _clean_text(query) or None,
                    "query_probe_slug": slug,
                },
            )
        )
    return crawl_targets


def _sapphire_page_data_url(url: str) -> str:
    return urljoin(_sapphire_origin_url(url), "page-data/index/page-data.json")


def _sapphire_static_query_url(url: str, query_hash: str) -> str:
    return urljoin(
        _sapphire_origin_url(url),
        f"page-data/sq/d/{quote(str(query_hash).strip(), safe='')}.json",
    )


def _sapphire_static_query_hashes(page_data_text: str | None) -> list[str]:
    hashes: list[str] = []
    try:
        payload = json.loads(page_data_text or "{}")
    except json.JSONDecodeError:
        payload = {}
    if isinstance(payload, dict):
        raw_hashes = payload.get("staticQueryHashes")
        if not isinstance(raw_hashes, list):
            result = payload.get("result")
            if isinstance(result, dict):
                raw_hashes = result.get("staticQueryHashes")
        if isinstance(raw_hashes, list):
            for item in raw_hashes:
                value = str(item or "").strip()
                if value:
                    hashes.append(value)
    if hashes:
        return list(dict.fromkeys(hashes))
    for match in re.finditer(
        r'"staticQueryHashes"\s*:\s*\[(?P<values>[^\]]*)\]',
        page_data_text or "",
        flags=re.I | re.S,
    ):
        for value in re.findall(r'"([^"]+)"', match.group("values")):
            value = value.strip()
            if value:
                hashes.append(value)
    return list(dict.fromkeys(hashes))


def _collect_sapphire_mapping_toc_links(
    node_by_field: dict[str, Any],
    target_by_url: dict[str, dict[str, Any]],
    base_url: str | None,
    context_by_field: dict[str, Any] | None,
) -> None:
    """Collect labeled TOC links from one Sapphire query mapping."""
    next_context_by_field = dict(context_by_field or {})
    for key in ("payer_name", "name", "label", "title", "file_name"):
        if node_by_field.get(key):
            next_context_by_field.setdefault(key, node_by_field.get(key))
    for key in ("url", "href", "publicURL", "downloadUrl", "path"):
        if not node_by_field.get(key):
            continue
        toc_target = _sapphire_toc_target(
            node_by_field.get(key),
            base_url=base_url,
            label=next_context_by_field.get("label")
            or next_context_by_field.get("title")
            or next_context_by_field.get("name"),
            file_name=next_context_by_field.get("file_name"),
            payer_name=next_context_by_field.get("payer_name"),
        )
        if toc_target:
            target_by_url.setdefault(
                _canonical_or_none(str(toc_target["url"])) or str(toc_target["url"]),
                toc_target,
            )
    for child in node_by_field.values():
        _collect_sapphire_query_toc_links(
            child,
            target_by_url,
            base_url,
            next_context_by_field,
        )


def _collect_sapphire_query_toc_links(
    node: Any,
    target_by_url: dict[str, dict[str, Any]],
    base_url: str | None,
    context_by_field: dict[str, Any] | None = None,
) -> None:
    """Recursively collect labeled TOC links from Sapphire query values."""
    if isinstance(node, dict):
        _collect_sapphire_mapping_toc_links(
            node,
            target_by_url,
            base_url,
            context_by_field,
        )
        return
    if isinstance(node, list):
        for child in node:
            _collect_sapphire_query_toc_links(
                child,
                target_by_url,
                base_url,
                context_by_field,
            )
        return
    if isinstance(node, str) and "/tocs/" in node:
        toc_target = _sapphire_toc_target(
            node,
            base_url=base_url,
            label=(
                context_by_field.get("label") or context_by_field.get("title") or context_by_field.get("name")
                if context_by_field
                else None
            ),
            file_name=(context_by_field.get("file_name") if context_by_field else None),
            payer_name=(context_by_field.get("payer_name") if context_by_field else None),
        )
        if toc_target:
            target_by_url.setdefault(
                _canonical_or_none(str(toc_target["url"])) or str(toc_target["url"]),
                toc_target,
            )


def _parse_sapphire_static_query_toc_links(
    query_text: str | None,
    *,
    base_url: str | None = None,
) -> list[dict[str, Any]]:
    """Parse Sapphire query JSON and collect TOC links."""
    try:
        query_payload_dict = json.loads(query_text or "{}")
    except json.JSONDecodeError:
        return []
    target_by_url: dict[str, dict[str, Any]] = {}
    _collect_sapphire_query_toc_links(
        query_payload_dict,
        target_by_url,
        base_url,
    )
    return list(target_by_url.values())


async def _resolve_sapphire_static_query_toc_links(
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[dict[str, Any]]:
    page_data_url = _sapphire_page_data_url(url)
    page_data_text = await discovery_attr("_fetch_text")(
        page_data_url,
        max_bytes=int(resolver.get("page_data_max_bytes") or 1024 * 1024),
        session=session,
        expect_json=True,
    )
    max_queries = _as_int(resolver.get("max_static_queries")) or 8
    max_targets = _as_int(resolver.get("max_targets"))
    targets_by_url: dict[str, dict[str, Any]] = {}
    for target_by_field in _parse_sapphire_static_query_toc_links(page_data_text, base_url=url):
        key = _canonical_or_none(str(target_by_field.get("url") or "")) or str(target_by_field.get("url") or "")
        if key:
            targets_by_url[key] = target_by_field
        if max_targets and len(targets_by_url) >= max_targets:
            return list(targets_by_url.values())
    if targets_by_url:
        return list(targets_by_url.values())
    for query_hash in _sapphire_static_query_hashes(page_data_text)[:max_queries]:
        query_text = await discovery_attr("_fetch_text")(
            _sapphire_static_query_url(url, query_hash),
            max_bytes=int(resolver.get("static_query_max_bytes") or 25 * 1024 * 1024),
            session=session,
            expect_json=True,
        )
        for target_by_field in _parse_sapphire_static_query_toc_links(query_text, base_url=url):
            key = _canonical_or_none(str(target_by_field.get("url") or "")) or str(target_by_field.get("url") or "")
            if key:
                targets_by_url[key] = target_by_field
            if max_targets and len(targets_by_url) >= max_targets:
                return list(targets_by_url.values())
    return list(targets_by_url.values())


def _parse_healthgram_network_pages(html_text: str, *, base_url: str) -> list[dict[str, Any]]:
    page_by_url: dict[str, dict[str, Any]] = {}
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=base_url):
        url = str(candidate.get("url") or "").strip()
        parsed = urlsplit(url)
        if parsed.netloc.lower() != "mrf.healthgram.com" or not re.match(
            r"^/network/[^/?#]+\.cfm$", parsed.path, flags=re.I
        ):
            continue
        label = _clean_text(candidate.get("label")) or Path(parsed.path).stem
        page_by_url[_canonical_or_none(url) or url] = {
            "url": url,
            "label": label,
        }
    return list(page_by_url.values())


async def _healthgram_network_page_targets(
    source_record: dict[str, Any],
    network_page: dict[str, Any],
    landing_url: str,
    landing_html: str,
    resolver: dict[str, Any],
    resolver_type: str,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve one Healthgram network page into TOC targets."""
    page_url = str(network_page.get("url") or "").strip()
    page_label = _clean_text(network_page.get("label")) or source_record.get("display_name") or "Healthgram"
    page_html = (
        landing_html
        if page_url == landing_url
        else await discovery_attr("_fetch_text")(
            page_url,
            max_bytes=int(resolver.get("network_page_max_bytes") or resolver.get("max_bytes") or 5 * 1024 * 1024),
            session=session,
        )
    )
    crawl_targets: list[CrawlTarget] = []
    for parsed_target in discovery_override("_parse_html_mrf_links", _parse_html_mrf_links)(
        page_html, base_url=page_url
    ):
        if parsed_target.get("target_file_type") != "table-of-contents":
            continue
        target_url = str(parsed_target.get("url") or "").strip()
        if not target_url:
            continue
        crawl_targets.append(
            CrawlTarget(
                source=source_record,
                url=target_url,
                label=page_label,
                resolved_from_url=page_url,
                metadata={
                    "resolver": resolver_type,
                    "target_kind": parsed_target.get("target_kind"),
                    "target_file_type": "table-of-contents",
                    "container_format": parsed_target.get("container_format"),
                    "html_attr": parsed_target.get("html_attr"),
                    "healthgram_index_label": _clean_text(parsed_target.get("label")),
                    "healthgram_landing_url": landing_url,
                    "healthgram_network_page_url": page_url,
                    "healthgram_network_name": page_label,
                },
            )
        )
    return crawl_targets


async def _resolve_healthgram_network_index(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve a Healthgram network index into crawl targets."""
    resolver_type = str(resolver.get("type") or "healthgram_network_index")
    html_text = await discovery_attr("_fetch_text")(
        url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    network_pages = _parse_healthgram_network_pages(html_text, base_url=url)
    if not network_pages:
        network_pages = [
            {
                "url": url,
                "label": source_record.get("display_name") or "Healthgram",
            }
        ]
    max_pages = _as_int(resolver.get("max_network_pages")) or 50
    targets_by_url: dict[str, CrawlTarget] = {}
    for network_page in network_pages[:max_pages]:
        page_targets = await _healthgram_network_page_targets(
            source_record,
            network_page,
            url,
            html_text,
            resolver,
            resolver_type,
            session,
        )
        for crawl_target in page_targets:
            url_key = _canonical_or_none(crawl_target.url) or crawl_target.url
            targets_by_url[url_key] = crawl_target
    crawl_targets = list(targets_by_url.values())
    if not crawl_targets:
        raise ValueError(f"no Healthgram network index links found for {url}")
    return crawl_targets
