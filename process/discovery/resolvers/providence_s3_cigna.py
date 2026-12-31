# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HealthSpace, HealthEZ, S3 XML listing, Cigna lookup, and Providence MRF resolvers."""

from __future__ import annotations

import html
import json
import re
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, quote, urlencode, urljoin, urlsplit
from xml.etree import ElementTree

import aiohttp

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.html_links import _html_link_candidates, _is_html_mrf_toc_url
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _mrf_file_plan_label,
    _plan_info_from_label,
)
from process.discovery.platform_classifier import _container_format, _is_non_tic_mrf_reference, _mrf_file_type_from_text
from process.mrf_toc_spool import IncompleteToc


def _xml_child_text(element: ElementTree.Element, child_name: str) -> str:
    for child in list(element):
        if child.tag.rsplit("}", 1)[-1] == child_name:
            return _clean_text(child.text)
    return ""


def _healthspace_session_id_from_html(html_text: str | None) -> str | None:
    for pattern in (
        r"HealthspaceSessionId['\"]\s*,\s*['\"](?P<session>[^'\"]+)['\"]",
        r"HealthspaceSessionId['\"]\]\s*=\s*['\"](?P<session>[^'\"]+)['\"]",
    ):
        match = re.search(pattern, html_text or "", flags=re.I)
        if match:
            return _clean_text(match.group("session")) or None
    return None


def _healthspace_execute_soap_envelope(
    *,
    session_id: str,
    operation_id: str,
    parameters_xml: str = "<hslist />",
) -> str:
    return (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<soap:Envelope xmlns:ns0="https://www.p2phealthcare.com" '
        'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
        'xmlns:xsd="http://www.w3.org/2001/XMLSchema" '
        'xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
        "<soap:Body><ns0:Execute>"
        f"<ns0:sessionId>{html.escape(session_id)}</ns0:sessionId>"
        f"<ns0:operationId>{html.escape(operation_id)}</ns0:operationId>"
        f"<ns0:parameters>{parameters_xml}</ns0:parameters>"
        "</ns0:Execute></soap:Body></soap:Envelope>"
    )


def _healthspace_mrf_target_from_element(
    source_row_dict: dict[str, Any],
    file_element: Any,
    *,
    resolved_from_url: str,
    resolver_type: str,
) -> CrawlTarget | None:
    """Build one crawl target from a HealthSpace SOAP file element."""
    url = _clean_text(file_element.attrib.get("FilePathURL"))
    file_name = _clean_text(file_element.attrib.get("FileName")) or Path(urlsplit(url).path).name
    if not url:
        return None
    file_type = _mrf_file_type_from_text(url, file_name)
    if not file_type and _is_non_tic_mrf_reference(url, file_name):
        return None
    if not file_type:
        return None
    target_kind = (
        "toc_json"
        if file_type == "table-of-contents" and urlsplit(url).path.lower().endswith((".json", ".json.gz"))
        else "file_reference"
    )
    company_id = _clean_text(file_element.attrib.get("CompanyId"))
    company_name = _clean_text(file_element.attrib.get("CompanyName"))
    plan_entries = (
        [
            {
                "plan_id": company_name,
                "plan_id_type": "healthspace_company_name",
                "plan_market_type": "group",
                "plan_name": company_name,
            }
        ]
        if company_name
        else []
    )
    return CrawlTarget(
        source=source_row_dict,
        url=url,
        label=company_name or _mrf_file_plan_label(file_name) or file_name,
        resolved_from_url=resolved_from_url,
        metadata={
            "resolver": resolver_type,
            "target_kind": target_kind,
            "target_file_type": file_type,
            "container_format": _container_format(url),
            "company_id": company_id,
            "company_name": company_name,
            "file_name": file_name,
            "plan_info": plan_entries,
        },
    )


def _healthspace_mrf_targets_from_soap(
    source_row_dict: dict[str, Any],
    soap_text: str,
    *,
    resolved_from_url: str,
    resolver: dict[str, Any],
) -> list[CrawlTarget]:
    """Parse HealthSpace SOAP metadata into crawl targets."""
    root = ElementTree.fromstring((soap_text or "").lstrip("\ufeff"))
    resolver_type = str(resolver.get("type") or "healthspace_machine_readable_files")
    crawl_targets: list[CrawlTarget] = []
    seen_urls: set[str] = set()
    for file_element in root.iter():
        if file_element.tag.rsplit("}", 1)[-1] != "MachineReadableFile":
            continue
        crawl_target = _healthspace_mrf_target_from_element(
            source_row_dict,
            file_element,
            resolved_from_url=resolved_from_url,
            resolver_type=resolver_type,
        )
        if crawl_target is None:
            continue
        url_key = _canonical_or_none(crawl_target.url) or crawl_target.url
        if url_key in seen_urls:
            continue
        seen_urls.add(url_key)
        crawl_targets.append(crawl_target)
    return crawl_targets


async def _resolve_healthspace_machine_readable_files(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    page_html = await discovery_attr("_fetch_text")(
        url,
        max_bytes=int(resolver.get("page_max_bytes") or 1024 * 1024),
        session=session,
    )
    session_id = _healthspace_session_id_from_html(page_html)
    if not session_id:
        raise ValueError("Healthspace public page did not expose a session id")
    service_url = urljoin(url, str(resolver.get("service_path") or "/Healthspace/Healthspace.svc"))
    operation_id = str(resolver.get("operation_id") or "P2PHC.Document.GetMachineReadableFiles")
    soap_text = await discovery_attr("_post_text")(
        service_url,
        _healthspace_execute_soap_envelope(
            session_id=session_id,
            operation_id=operation_id,
            parameters_xml=str(resolver.get("parameters_xml") or "<hslist />"),
        ),
        headers={
            "Content-Type": "text/xml",
            "SOAPAction": "https://www.p2phealthcare.com/IHealthspace/Execute",
        },
        max_bytes=int(resolver.get("max_bytes") or 10 * 1024 * 1024),
        session=session,
    )
    crawl_targets = _healthspace_mrf_targets_from_soap(
        source_row_dict,
        soap_text,
        resolved_from_url=service_url,
        resolver=resolver,
    )
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no Healthspace MRF targets found for {url}")
    return crawl_targets


def _healthez_outbound_file_type(url: str | None, label: str | None = None) -> str | None:
    parsed = urlsplit(str(url or ""))
    query_params_by_name = {key.lower(): value for key, value in parse_qsl(parsed.query)}
    file_type = str(query_params_by_name.get("filetype") or "").strip().lower()
    if file_type == "innetwork":
        return "in-network"
    if file_type == "outofnetwork":
        return "allowed-amounts"
    return _mrf_file_type_from_text(url, label)


def _healthez_normalized_outbound_url(url: str | None) -> str | None:
    parsed = urlsplit(str(url or ""))
    if not parsed.scheme or not parsed.netloc or not parsed.path.endswith("/api/outbound/latest"):
        return None
    pairs = parse_qsl(parsed.query, keep_blank_values=True)
    normalized_pairs: list[tuple[str, str]] = []
    has_network = any(key.lower() == "network" for key, _value in pairs)
    pending_network: str | None = None
    for key, value in pairs:
        if key.lower() == "groupname" and "=" in value:
            group_name, network = value.rsplit("=", 1)
            if network.upper() in {"AP", "AE"}:
                value = group_name
                if not has_network:
                    pending_network = network.upper()
        normalized_pairs.append((key, value))
    if pending_network:
        normalized_pairs.append(("network", pending_network))
    return parsed._replace(query=urlencode(normalized_pairs)).geturl()


def _healthez_plan_label(url: str, label: str | None) -> str:
    query_params_by_name = {key.lower(): value for key, value in parse_qsl(urlsplit(url).query)}
    network = str(query_params_by_name.get("network") or "").strip().upper()
    if network in {"AP", "AE"}:
        return f"HealthEZ {network}"
    cleaned = _clean_text(label)
    if cleaned and "machine readable" not in cleaned.lower():
        return cleaned
    return "HealthEZ"


def _healthez_targets_from_html(
    source_record: dict[str, Any],
    html_text: str,
    *,
    base_url: str,
    resolver_type: str,
) -> list[CrawlTarget]:
    crawl_targets: list[CrawlTarget] = []
    seen_urls: set[str] = set()
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=base_url):
        url = _healthez_normalized_outbound_url(str(candidate.get("url") or ""))
        if not url:
            continue
        file_type = _healthez_outbound_file_type(url, str(candidate.get("label") or ""))
        if file_type not in {"in-network", "allowed-amounts"}:
            continue
        key = _canonical_or_none(url) or url
        if key in seen_urls:
            continue
        seen_urls.add(key)
        label = _healthez_plan_label(url, str(candidate.get("label") or ""))
        crawl_targets.append(
            CrawlTarget(
                source=source_record,
                url=url,
                label=label,
                resolved_from_url=base_url,
                metadata={
                    "resolver": resolver_type,
                    "target_kind": "file_reference",
                    "target_file_type": file_type,
                    "container_format": "zip",
                    "plan_info": _plan_info_from_label(label),
                },
            )
        )
    return crawl_targets


async def _resolve_healthez_benefits_mrf(
    source: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    resolver_type = str(resolver.get("type") or "healthez_benefits_mrf")
    html_text = await discovery_attr("_fetch_text")(
        url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    targets = _healthez_targets_from_html(source, html_text, base_url=url, resolver_type=resolver_type)
    targets = _dedupe_crawl_targets_by_url(targets)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        targets = targets[:max_targets]
    if not targets:
        raise ValueError(f"no HealthEZ MRF targets found for {url}")
    return targets


def _s3_listing_prefixes(
    resolver: dict[str, Any],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    include_prefixes = tuple(
        str(object_element).strip()
        for object_element in (resolver.get("include_prefixes") or ())
        if str(object_element).strip()
    )
    exclude_prefixes = tuple(
        str(object_element).strip()
        for object_element in (resolver.get("exclude_prefixes") or ())
        if str(object_element).strip()
    )
    return include_prefixes, exclude_prefixes


def _s3_object_target(
    source_row_dict: dict[str, Any],
    object_element: ElementTree.Element,
    *,
    listing_url: str,
    public_base_url: str,
    resolver_type: str,
    prefixes: tuple[tuple[str, ...], tuple[str, ...]],
) -> CrawlTarget | None:
    if object_element.tag.rsplit("}", 1)[-1] != "Contents":
        return None
    object_key = _xml_child_text(object_element, "Key")
    include_prefixes, exclude_prefixes = prefixes
    if (
        not object_key
        or object_key.endswith("/")
        or (include_prefixes and not object_key.startswith(include_prefixes))
        or (exclude_prefixes and object_key.startswith(exclude_prefixes))
    ):
        return None
    file_url = f"{public_base_url}/{quote(object_key, safe='/')}"
    label = Path(object_key).name
    file_type = _mrf_file_type_from_text(file_url, label)
    if not file_type:
        return None
    return CrawlTarget(
        source=source_row_dict,
        url=file_url,
        label=_mrf_file_plan_label(label) or label,
        resolved_from_url=listing_url,
        metadata={
            "resolver": resolver_type,
            "target_kind": "file_reference",
            "target_file_type": file_type,
            "container_format": _container_format(file_url),
            "object_key": object_key,
            "content_length": _xml_child_text(object_element, "Size"),
            "etag": _xml_child_text(object_element, "ETag").strip('"'),
            "last_modified": _xml_child_text(object_element, "LastModified"),
        },
    )


def _s3_listing_targets_from_xml(
    source_row_dict: dict[str, Any],
    xml_text: str,
    *,
    listing_url: str,
    resolver: dict[str, Any],
) -> list[CrawlTarget]:
    """Parse one S3 XML page into bounded crawl targets and continuation state."""

    root = ElementTree.fromstring((xml_text or "").lstrip("\ufeff"))
    resolver_type = str(resolver.get("type") or "s3_xml_listing")
    public_base_url = str(resolver.get("public_base_url") or listing_url).rstrip("/")
    prefixes = _s3_listing_prefixes(resolver)
    target_by_url: dict[str, CrawlTarget] = {}
    for object_element in root.iter():
        target = _s3_object_target(
            source_row_dict,
            object_element,
            listing_url=listing_url,
            public_base_url=public_base_url,
            resolver_type=resolver_type,
            prefixes=prefixes,
        )
        if target is not None:
            key = _canonical_or_none(target.url) or target.url
            target_by_url.setdefault(key, target)
    return list(target_by_url.values())


_s3_xml_listing_targets_from_xml = _s3_listing_targets_from_xml


async def _resolve_s3_xml_listing(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    listing_urls = [
        str(listing_url_value).strip()
        for listing_url_value in (resolver.get("listing_urls") or [url])
        if str(listing_url_value).strip()
    ]
    crawl_targets: list[CrawlTarget] = []
    for listing_url in listing_urls:
        xml_text = await discovery_attr("_fetch_text")(
            listing_url,
            max_bytes=int(resolver.get("max_bytes") or 50 * 1024 * 1024),
            session=session,
        )
        crawl_targets.extend(
            _s3_xml_listing_targets_from_xml(
                source_row_dict,
                xml_text,
                listing_url=listing_url,
                resolver=resolver,
            )
        )
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    crawl_targets.sort(
        key=lambda target: str((target.metadata or {}).get("last_modified") or ""),
        reverse=True,
    )
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no S3 XML MRF listing targets found for {url}")
    return crawl_targets


async def _resolve_cigna_static_mrf_lookup(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    html_text = await discovery_attr("_fetch_text")(
        url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    lookup_urls = discovery_attr("_cigna_lookup_urls_from_html")(html_text, base_url=url, resolver=resolver)
    if not lookup_urls:
        raise ValueError(f"no Cigna MRF lookup URLs found in {url}")
    lookup_max_bytes = int(resolver.get("lookup_max_bytes") or 2 * 1024 * 1024)
    crawl_targets: list[CrawlTarget] = []
    for lookup_url in lookup_urls:
        lookup_payload = await discovery_attr("_fetch_json")(lookup_url, max_bytes=lookup_max_bytes, session=session)
        crawl_targets.extend(
            discovery_attr("_parse_cigna_lookup_targets")(
                lookup_payload,
                lookup_url=lookup_url,
                source_row_dict=source_row_dict,
                resolver=resolver,
            )
        )
    if not crawl_targets:
        raise ValueError(f"no Cigna MRF index URLs found from {url}")
    return crawl_targets


async def _fetch_json_with_headers(
    url: str,
    *,
    headers: dict[str, str],
    max_bytes: int,
    session: aiohttp.ClientSession,
) -> dict[str, Any]:
    await discovery_attr("_assert_fetch_url_allowed")(url)
    async with session.get(
        url, headers=headers, allow_redirects=True, **discovery_attr("_request_ssl_kwargs")(url)
    ) as resp:
        await discovery_attr("_assert_fetch_url_allowed")(str(resp.url))
        chunks: list[bytes] = []
        total = 0
        async for chunk in resp.content.iter_chunked(64 * 1024):
            total += len(chunk)
            if total > max_bytes:
                raise IncompleteToc(f"response exceeds {max_bytes} byte discovery limit")
            chunks.append(chunk)
        payload = json.loads(
            discovery_attr("_decode_response_body")(
                b"".join(chunks), charset=resp.charset or "utf-8", max_bytes=max_bytes
            )
        )
    if not isinstance(payload, dict):
        raise ValueError("expected JSON object")
    return payload


def _providence_toc_targets_from_payload(
    source_record: dict[str, Any],
    payload_by_field: dict[str, Any],
    *,
    api_url: str,
    resolver_type: str,
) -> list[CrawlTarget]:
    crawl_targets: list[CrawlTarget] = []
    for group in payload_by_field.get("groups") or []:
        if not isinstance(group, dict):
            continue
        group_id = _clean_text(group.get("group-id"))
        group_name = _clean_text(group.get("group-name"))
        for toc_entry in group.get("tocs") or []:
            if not isinstance(toc_entry, dict):
                continue
            toc_url = _clean_text(toc_entry.get("TOC_URL"))
            if not _is_html_mrf_toc_url(toc_url, Path(urlsplit(toc_url).path).name):
                continue
            metadata = {
                "resolver": resolver_type,
                "target_kind": "toc_json",
                "target_file_type": "table-of-contents",
                "group_id": group_id,
                "group_name": group_name,
                "providence_api_url": api_url,
                "plan_info": [
                    {
                        "plan_id": group_id or None,
                        "plan_id_type": "providence_group_id" if group_id else None,
                        "plan_market_type": "group",
                        "plan_name": group_name or None,
                    }
                ],
            }
            crawl_targets.append(
                CrawlTarget(
                    source=source_record,
                    url=toc_url,
                    label=Path(urlsplit(toc_url).path).name or group_name,
                    resolved_from_url=api_url,
                    metadata={
                        key: metadata_value
                        for key, metadata_value in metadata.items()
                        if metadata_value not in (None, "", [])
                    },
                )
            )
    return crawl_targets


async def _providence_groups_by_id(
    api_endpoint: str,
    group_queries: list[str],
    headers_by_name: dict[str, str],
    max_bytes: int,
    session: aiohttp.ClientSession,
) -> dict[str, dict[str, Any]]:
    """Fetch unique Providence groups in query-response order."""
    groups_by_id: dict[str, dict[str, Any]] = {}
    for query in group_queries:
        group_url = urljoin(api_endpoint.rstrip("/") + "/", "group/")
        group_url = f"{group_url}?{urlencode({'groupname': query})}"
        group_payload = await discovery_override("_fetch_json_with_headers", _fetch_json_with_headers)(
            group_url,
            headers=headers_by_name,
            max_bytes=max_bytes,
            session=session,
        )
        for group in group_payload.get("groups") or []:
            if not isinstance(group, dict):
                continue
            group_id = _clean_text(group.get("group-id"))
            if group_id:
                groups_by_id.setdefault(group_id, group)
    return groups_by_id


async def _providence_group_toc_targets(
    source_row_dict: dict[str, Any],
    api_endpoint: str,
    group_ids: list[str],
    headers_by_name: dict[str, str],
    max_bytes: int,
    resolver_type: str,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Fetch Providence TOC targets for an ordered group-id selection."""
    crawl_targets: list[CrawlTarget] = []
    for group_id in group_ids:
        toc_url = urljoin(api_endpoint.rstrip("/") + "/", "toc/")
        toc_url = f"{toc_url}?{urlencode({'groupid': group_id})}"
        toc_payload = await discovery_override("_fetch_json_with_headers", _fetch_json_with_headers)(
            toc_url,
            headers=headers_by_name,
            max_bytes=max_bytes,
            session=session,
        )
        crawl_targets.extend(
            _providence_toc_targets_from_payload(
                source_row_dict,
                toc_payload,
                api_url=toc_url,
                resolver_type=resolver_type,
            )
        )
    return crawl_targets


async def _resolve_providence_mrf_api(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve Providence configuration and API responses into MRF targets."""

    resolver_type = str(resolver.get("type") or "providence_mrf_api")
    config_url = urljoin(url, str(resolver.get("config_path") or "/config.json"))
    config = await discovery_attr("_fetch_json")(
        config_url,
        max_bytes=int(resolver.get("config_max_bytes") or 1024 * 1024),
        session=session,
    )
    api_endpoint = str(config.get("API_ENDPOINT") or "").strip()
    api_key = str(config.get("X_API_KEY") or "").strip()
    if not api_endpoint or not api_key:
        raise ValueError("Providence MRF config did not include API endpoint/key")
    max_bytes = int(resolver.get("max_bytes") or 10 * 1024 * 1024)
    headers_by_name = {"X-API-Key": api_key}
    group_queries = [
        str(query_value).strip()
        for query_value in (resolver.get("group_queries") or ["Individual and Family Plans"])
        if str(query_value).strip()
    ]
    groups_by_id = await _providence_groups_by_id(
        api_endpoint,
        group_queries,
        headers_by_name,
        max_bytes,
        session,
    )
    max_groups = _as_int(resolver.get("max_groups")) or 25
    crawl_targets = await _providence_group_toc_targets(
        source_row_dict,
        api_endpoint,
        list(groups_by_id)[:max_groups],
        headers_by_name,
        max_bytes,
        resolver_type,
        session,
    )
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no Providence MRF API targets found for {url}")
    return crawl_targets
