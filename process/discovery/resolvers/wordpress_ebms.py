# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""WordPress elFinder AJAX and EBMS CAA directory MRF resolvers."""

from __future__ import annotations

import base64
import html
import re
from typing import Any
from urllib.parse import quote, urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_logger, discovery_override
from process.discovery.html_links import _crawl_targets_from_html_mrf_links, _html_link_candidates
from process.discovery.http.fetch import _fetch_text, _post_form_json_value
from process.discovery.http.session import BROWSER_FALLBACK_USER_AGENT, _tcp_connector
from process.discovery.models import (
    HTTP_READ_TIMEOUT,
    HTTP_TOTAL_TIMEOUT,
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _parse_size_bytes,
)
from process.discovery.platform_classifier import _container_format, _mrf_body_file_type_from_text
from process.discovery.resolvers.html_directories import _filter_crawl_targets_by_resolver_patterns
from process.mrf_toc_spool import IncompleteToc


def _wordpress_elfinder_js_string(value: str | None) -> str:
    text = html.unescape(str(value or "")).strip()
    return text.replace("\\/", "/").replace("\\u0026", "&")


def _wordpress_elfinder_configs_from_html(html_text: str, *, base_url: str) -> list[dict[str, str]]:
    text = html.unescape(str(html_text or ""))
    manager_configs: list[dict[str, str]] = []
    seen_manager_keys: set[tuple[str, str]] = set()
    data_key_pattern = re.compile(
        r"['\"]?data_key['\"]?\s*:\s*(?P<quote>['\"])(?P<value>[^'\"]+)(?P=quote)",
        flags=re.I,
    )
    url_pattern = re.compile(
        r"['\"]?url['\"]?\s*:\s*(?P<quote>['\"])(?P<value>.*?)(?P=quote)",
        flags=re.I | re.S,
    )
    nonce_pattern = re.compile(
        r"['\"]?_wpnonce['\"]?\s*:\s*(?P<quote>['\"])(?P<value>[^'\"]+)(?P=quote)",
        flags=re.I,
    )
    file_manager_pattern = re.compile(r"wp_file_manager_front([A-Za-z0-9_-]+)")
    for data_match in data_key_pattern.finditer(text):
        prefix = text[max(0, data_match.start() - 3000) : data_match.start()]
        suffix = text[data_match.start() : min(len(text), data_match.end() + 1000)]
        url_matches = list(url_pattern.finditer(prefix))
        nonce_matches = list(nonce_pattern.finditer(prefix + suffix))
        if not url_matches or not nonce_matches:
            continue
        service_url = urljoin(base_url, _wordpress_elfinder_js_string(url_matches[-1].group("value")))
        data_key = _wordpress_elfinder_js_string(data_match.group("value"))
        nonce = _wordpress_elfinder_js_string(nonce_matches[-1].group("value"))
        if not service_url or not data_key or not nonce:
            continue
        manager_key = (service_url, data_key)
        if manager_key in seen_manager_keys:
            continue
        seen_manager_keys.add(manager_key)
        file_manager_matches = list(file_manager_pattern.finditer(prefix))
        manager_config_by_field = {
            "url": service_url,
            "data_key": data_key,
            "nonce": nonce,
        }
        if file_manager_matches:
            manager_config_by_field["file_manager_id"] = file_manager_matches[-1].group(1)
        manager_configs.append(manager_config_by_field)
    return manager_configs


def _wordpress_elfinder_hash_path(hash_value: str | None) -> str | None:
    value = str(hash_value or "").strip()
    if "_" not in value:
        return None
    encoded = value.split("_", 1)[1]
    if not encoded:
        return None
    encoded += "=" * (-len(encoded) % 4)
    try:
        decoded = base64.urlsafe_b64decode(encoded.encode("ascii"))
    except ValueError, UnicodeEncodeError:
        return None
    return decoded.decode("utf-8", errors="replace")


def _wordpress_elfinder_root_url(payload: dict[str, Any]) -> str | None:
    cwd = payload.get("cwd") if isinstance(payload, dict) else None
    options = cwd.get("options") if isinstance(cwd, dict) else None
    root_url = options.get("url") if isinstance(options, dict) else None
    return _clean_text(root_url) or None


def _wordpress_elfinder_file_url(root_url: str | None, file_item: dict[str, Any]) -> str | None:
    direct_url = _clean_text(file_item.get("url"))
    if direct_url and urlsplit(direct_url).scheme in {"http", "https"}:
        return direct_url
    if not root_url:
        return None
    path = _wordpress_elfinder_hash_path(str(file_item.get("hash") or ""))
    if not path or path == "/":
        return None
    return urljoin(root_url.rstrip("/") + "/", quote(path.lstrip("/"), safe="/._-~"))


def _wordpress_elfinder_files(payload: dict[str, Any]) -> list[dict[str, Any]]:
    files = payload.get("files") if isinstance(payload, dict) else None
    if not isinstance(files, list):
        return []
    return [item for item in files if isinstance(item, dict)]


def _wordpress_elfinder_directory_hashes(payload: dict[str, Any]) -> list[str]:
    directory_hashes: list[str] = []
    seen_directory_hashes: set[str] = set()
    for file_entry in _wordpress_elfinder_files(payload):
        if str(file_entry.get("mime") or "").lower() != "directory":
            continue
        directory_hash = str(file_entry.get("hash") or "").strip()
        if not directory_hash or not file_entry.get("phash") or directory_hash in seen_directory_hashes:
            continue
        seen_directory_hashes.add(directory_hash)
        directory_hashes.append(directory_hash)
    return directory_hashes


def _wordpress_elfinder_targets_from_payload(
    source_row: dict[str, Any],
    directory_payload: dict[str, Any],
    *,
    root_url: str | None,
    resolved_from_url: str,
    resolver_type: str,
    file_manager_id: str | None,
) -> list[CrawlTarget]:
    crawl_targets: list[CrawlTarget] = []
    for file_entry in _wordpress_elfinder_files(directory_payload):
        if str(file_entry.get("mime") or "").lower() == "directory":
            continue
        file_name = _clean_text(file_entry.get("name")) or "MRF file"
        file_url = _wordpress_elfinder_file_url(root_url, file_entry)
        if not file_url:
            continue
        file_type = _mrf_body_file_type_from_text(file_url, file_name)
        if not file_type:
            continue
        file_path = _wordpress_elfinder_hash_path(str(file_entry.get("hash") or ""))
        metadata = {
            "resolver": resolver_type,
            "target_kind": "file_reference",
            "target_file_type": file_type,
            "container_format": _container_format(file_url),
            "wordpress_elfinder_hash": file_entry.get("hash"),
            "wordpress_elfinder_path": file_path,
            "wordpress_elfinder_mime": file_entry.get("mime"),
            "wordpress_elfinder_size": file_entry.get("size"),
            "wordpress_elfinder_file_manager_id": file_manager_id,
        }
        crawl_targets.append(
            CrawlTarget(
                source=source_row,
                url=file_url,
                label=file_name,
                resolved_from_url=resolved_from_url,
                metadata={
                    key: entry_value for key, entry_value in metadata.items() if entry_value not in (None, "", [])
                },
            )
        )
    return crawl_targets


def _wordpress_elfinder_target_sort_key(target: CrawlTarget) -> tuple[int, int, str]:
    file_type_rank = {
        "in-network": 0,
        "table-of-contents": 1,
        "allowed-amounts": 2,
    }.get(str((target.metadata or {}).get("target_file_type") or ""), 9)
    text = f"{target.label or ''} {target.url or ''}"
    date_match = re.search(r"(20\d{2})[-_](\d{2})[-_](\d{2})", text)
    date_rank = -int("".join(date_match.groups())) if date_match is not None else 0
    return (file_type_rank, date_rank, str(target.label or target.url or ""))


async def _wordpress_elfinder_open_payload(
    manager_config: dict[str, Any],
    target: str | None,
    max_bytes: int,
    browser_session: aiohttp.ClientSession,
) -> Any:
    request_fields_by_name = {
        "_wpnonce": manager_config["nonce"],
        "data_key": manager_config["data_key"],
        "cmd": "open",
    }
    if target is None:
        request_fields_by_name.update({"init": "1", "tree": "1"})
    else:
        request_fields_by_name["target"] = target
    return await discovery_override("_post_form_json_value", _post_form_json_value)(
        manager_config["url"],
        request_fields_by_name,
        max_bytes=max_bytes,
        session=browser_session,
    )


async def _wordpress_elfinder_manager_targets(
    source_row_dict: dict[str, Any],
    manager_config: dict[str, Any],
    resolver_type: str,
    ajax_max_bytes: int,
    max_directories: int,
    opened_directories: int,
    browser_session: aiohttp.ClientSession,
) -> tuple[list[CrawlTarget], int, Exception | None]:
    try:
        root_payload = await _wordpress_elfinder_open_payload(manager_config, None, ajax_max_bytes, browser_session)
    except IncompleteToc:
        raise
    except Exception as exc:
        return [], opened_directories, exc
    if not isinstance(root_payload, dict):
        return [], opened_directories, None
    root_url = _wordpress_elfinder_root_url(root_payload)
    crawl_targets = _wordpress_elfinder_targets_from_payload(
        source_row_dict,
        root_payload,
        root_url=root_url,
        resolved_from_url=manager_config["url"],
        resolver_type=resolver_type,
        file_manager_id=manager_config.get("file_manager_id"),
    )
    last_error: Exception | None = None
    for directory_hash in _wordpress_elfinder_directory_hashes(root_payload):
        if opened_directories >= max_directories:
            break
        opened_directories += 1
        try:
            directory_payload = await _wordpress_elfinder_open_payload(
                manager_config, directory_hash, ajax_max_bytes, browser_session
            )
        except IncompleteToc:
            raise
        except Exception as exc:
            last_error = exc
            continue
        if isinstance(directory_payload, dict):
            crawl_targets.extend(
                _wordpress_elfinder_targets_from_payload(
                    source_row_dict,
                    directory_payload,
                    root_url=root_url,
                    resolved_from_url=manager_config["url"],
                    resolver_type=resolver_type,
                    file_manager_id=manager_config.get("file_manager_id"),
                )
            )
    return crawl_targets, opened_directories, last_error


async def _resolve_wordpress_elfinder_mrf_links(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve WordPress elFinder AJAX listings into direct MRF file targets."""
    resolver_type = str(resolver.get("type") or "wordpress_elfinder_mrf_links")
    timeout = getattr(session, "timeout", None) or aiohttp.ClientTimeout(
        total=discovery_override("HTTP_TOTAL_TIMEOUT", HTTP_TOTAL_TIMEOUT),
        connect=15,
        sock_read=discovery_override("HTTP_READ_TIMEOUT", HTTP_READ_TIMEOUT),
    )
    request_headers_by_name = {
        "User-Agent": discovery_override("BROWSER_FALLBACK_USER_AGENT", BROWSER_FALLBACK_USER_AGENT),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }
    connector = discovery_override("_tcp_connector", _tcp_connector)(limit=0)
    async with aiohttp.ClientSession(
        headers=request_headers_by_name, timeout=timeout, connector=connector, trust_env=False
    ) as browser_session:
        html_text = await discovery_override("_fetch_text", _fetch_text)(
            url, max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024), session=browser_session
        )
        manager_configs = _wordpress_elfinder_configs_from_html(html_text, base_url=url)
        max_file_managers = _as_int(resolver.get("max_file_managers")) or len(manager_configs)
        ajax_max_bytes = int(
            resolver.get("ajax_max_bytes")
            or resolver.get("directory_max_bytes")
            or resolver.get("max_bytes")
            or 5 * 1024 * 1024
        )
        max_directories = _as_int(resolver.get("max_directories")) or 100
        max_targets = _as_int(resolver.get("max_targets"))
        crawl_targets: list[CrawlTarget] = []
        opened_directories = 0
        last_error: Exception | None = None
        for manager_config in manager_configs[:max_file_managers]:
            manager_targets, opened_directories, manager_error = await _wordpress_elfinder_manager_targets(
                source_row_dict,
                manager_config,
                resolver_type,
                ajax_max_bytes,
                max_directories,
                opened_directories,
                browser_session,
            )
            crawl_targets.extend(manager_targets)
            if manager_error is not None:
                last_error = manager_error
        crawl_targets = _filter_crawl_targets_by_resolver_patterns(
            _dedupe_crawl_targets_by_url(crawl_targets), resolver
        )
        crawl_targets = sorted(crawl_targets, key=_wordpress_elfinder_target_sort_key)
        if not crawl_targets:
            detail = f": {last_error}" if last_error else ""
            raise ValueError(f"no WordPress elFinder MRF links found for {url}{detail}")
        return crawl_targets[:max_targets] if max_targets and max_targets > 0 else crawl_targets


def _ebms_index_page_urls(html_text: str, *, base_url: str) -> list[tuple[str, str]]:
    urls: list[tuple[str, str]] = []
    seen_urls: set[str] = set()
    base_host = urlsplit(base_url).netloc.lower()
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    base_key = canonical_or_none(base_url) or base_url
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=base_url):
        url = str(candidate.get("url") or "")
        parsed = urlsplit(url)
        if parsed.netloc.lower() != base_host:
            continue
        if not parsed.path.lower().endswith("/index.html"):
            continue
        key = canonical_or_none(url) or url
        if key == base_key or key in seen_urls:
            continue
        seen_urls.add(key)
        urls.append((url, _clean_text(candidate.get("label"))))
    return urls


async def _ebms_page_targets(
    source_record: dict[str, Any],
    page_url: str,
    client_url: str,
    client_label: str,
    nested_url: str | None,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> tuple[list[CrawlTarget], str]:
    configured_max_bytes = (
        resolver.get("nested_page_max_bytes") or resolver.get("client_page_max_bytes")
        if nested_url
        else resolver.get("client_page_max_bytes")
    )
    max_bytes = int(configured_max_bytes or resolver.get("max_bytes") or 5 * 1024 * 1024)
    page_html = await discovery_override("_fetch_text", _fetch_text)(page_url, max_bytes=max_bytes, session=session)
    page_crawl_targets = discovery_override("_crawl_targets_from_html_mrf_links", _crawl_targets_from_html_mrf_links)(
        source_record,
        page_html,
        base_url=page_url,
        resolver="ebms_caa_directory",
        target_max_bytes=_parse_size_bytes(resolver.get("toc_max_bytes")),
    )
    enriched_targets: list[CrawlTarget] = []
    for page_target in page_crawl_targets:
        metadata = {
            **dict(page_target.metadata or {}),
            "resolver": "ebms_caa_directory",
            "ebms_client_url": client_url,
        }
        if client_label:
            metadata["ebms_client_label"] = client_label
        if nested_url:
            metadata["ebms_nested_url"] = nested_url
        enriched_targets.append(
            CrawlTarget(
                source=source_record,
                url=page_target.url,
                label=page_target.label,
                resolved_from_url=page_url,
                metadata=metadata,
            )
        )
    return enriched_targets, page_html


async def _ebms_client_targets(
    source_record: dict[str, Any],
    client_url: str,
    client_label: str,
    resolver: dict[str, Any],
    target_limit: int,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    page_targets_fn = discovery_override("_ebms_page_targets", _ebms_page_targets)
    try:
        client_targets, client_html = await page_targets_fn(
            source_record, client_url, client_url, client_label, None, resolver, session
        )
    except IncompleteToc:
        raise
    except Exception as exc:
        discovery_logger().warning("EBMS client page discovery failed (%s)", type(exc).__name__)
        return []
    if client_targets:
        return client_targets
    max_nested = _as_int(resolver.get("max_nested_pages_per_client")) or 20
    index_urls = discovery_override("_ebms_index_page_urls", _ebms_index_page_urls)(client_html, base_url=client_url)
    for nested_url, _nested_label in index_urls[:max_nested]:
        try:
            nested_targets, _nested_html = await page_targets_fn(
                source_record, nested_url, client_url, client_label, nested_url, resolver, session
            )
            client_targets.extend(nested_targets)
        except IncompleteToc:
            raise
        except Exception as exc:
            discovery_logger().warning("EBMS nested page discovery failed (%s)", type(exc).__name__)
            continue
        if len(client_targets) >= target_limit:
            break
    return client_targets


async def _resolve_ebms_caa_directory(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve EBMS CAA directory pages into crawl targets."""
    root_html = await discovery_override("_fetch_text", _fetch_text)(
        url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    resolver_by_key = {
        **resolver,
        "toc_max_bytes": _parse_size_bytes(resolver.get("toc_max_bytes")),
        "max_nested_pages_per_client": (_as_int(resolver.get("max_nested_pages_per_client")) or 20),
        "client_page_max_bytes": int(
            resolver.get("client_page_max_bytes") or resolver.get("max_bytes") or 5 * 1024 * 1024
        ),
        "nested_page_max_bytes": int(
            resolver.get("nested_page_max_bytes")
            or resolver.get("client_page_max_bytes")
            or resolver.get("max_bytes")
            or 5 * 1024 * 1024
        ),
    }
    max_targets = _as_int(resolver_by_key.get("max_targets")) or 5000
    max_clients = _as_int(resolver_by_key.get("max_clients")) or 500
    crawl_targets: list[CrawlTarget] = []
    client_urls = discovery_override("_ebms_index_page_urls", _ebms_index_page_urls)(root_html, base_url=url)
    for client_url, client_label in client_urls[:max_clients]:
        remaining = max_targets - len(crawl_targets)
        crawl_targets.extend(
            await discovery_override("_ebms_client_targets", _ebms_client_targets)(
                source_record,
                client_url,
                client_label,
                resolver_by_key,
                remaining,
                session,
            )
        )
        if len(crawl_targets) >= max_targets:
            break
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no EBMS CAA directory MRF links found for {url}")
    return crawl_targets
