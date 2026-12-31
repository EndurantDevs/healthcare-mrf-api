# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Socrata data.json MRF catalog resolver and Cigna static lookup helpers."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_override
from process.discovery.html_links import _html_link_candidates
from process.discovery.http.fetch import _fetch_json
from process.discovery.models import (
    _MONTH_NAME_TO_NUMBER,
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _parse_size_bytes,
    _plan_info_from_label,
)
from process.discovery.platform_classifier import (
    _container_format,
    _is_direct_toc_url,
    _mrf_file_type_from_text,
)
from process.discovery.sources.master_list import _infer_benefit_lines_from_text


def _is_regex_config_match(value: Any, pattern: Any) -> bool:
    pattern_text = str(pattern or "").strip()
    if not pattern_text:
        return True
    try:
        return bool(re.search(pattern_text, str(value or "")))
    except re.error:
        return False


def _socrata_dataset_download(dataset: dict[str, Any]) -> tuple[str | None, str | None]:
    distributions = dataset.get("distribution") or []
    if not isinstance(distributions, list):
        return None, None
    candidates: list[tuple[str, str | None]] = []
    for distribution in distributions:
        if not isinstance(distribution, dict):
            continue
        download_url = str(distribution.get("downloadURL") or "").strip()
        if not download_url:
            continue
        media_type = str(distribution.get("mediaType") or "").strip() or None
        candidates.append((download_url, media_type))
    if not candidates:
        return None, None
    for download_url, media_type in candidates:
        media_text = str(media_type or "").lower()
        if "json" in media_text or "geo+json" in media_text:
            return download_url, media_type
    return candidates[0]


def _socrata_dataset_id(dataset: dict[str, Any], download_url: str | None) -> str | None:
    for value in (dataset.get("identifier"), dataset.get("landingPage"), download_url):
        parsed = urlsplit(str(value or ""))
        parts = [part for part in parsed.path.split("/") if part]
        for marker in ("views", "download", "d"):
            if marker in parts:
                index = parts.index(marker)
                if index + 1 < len(parts):
                    return parts[index + 1]
        if parts and re.fullmatch(r"[a-z0-9]{4}-[a-z0-9]{4}", parts[-1], flags=re.I):
            return parts[-1]
    return None


def _socrata_coverage_month(title: str) -> tuple[int, int] | None:
    for match in re.finditer(
        r"\b(?P<month>" + "|".join(_MONTH_NAME_TO_NUMBER) + r")\s+(?P<year>20\d{2})\b",
        str(title or ""),
        flags=re.I,
    ):
        return (
            int(match.group("year")),
            _MONTH_NAME_TO_NUMBER[match.group("month").lower()],
        )
    return None


def _socrata_file_type(title: str, description: str) -> str | None:
    text = f"{title} {description}".lower().replace("_", "-")
    if re.search(r"\bin[-\s]+network\s+rates?\b", text):
        return "in-network"
    if (
        re.search(r"\bout[-\s]+of[-\s]+network\s+allowed\s+amounts?\b", text)
        or re.search(r"\ballowed\s+amounts?\b", text)
        or "outside of the vhp network" in text
    ):
        return "allowed-amounts"
    return None


def _socrata_market_type(title: str) -> str | None:
    text = str(title or "").lower()
    if "employer group" in text or "commercial" in text or "ihss" in text:
        return "group"
    if "covered california" in text or "individual and family" in text:
        return "individual"
    return None


def _socrata_benefit_metadata(title: str, description: str, download_url: str) -> dict[str, Any]:
    lines = _infer_benefit_lines_from_text(title, description, download_url) or ("medical",)
    metadata: dict[str, Any] = {"benefit_lines": list(lines)}
    if len(lines) in {1}:
        metadata["benefit_line"] = lines[0]
    return metadata


def _socrata_dataset_contact_text(dataset: dict[str, Any]) -> str:
    contact = dataset.get("contactPoint") or {}
    publisher = dataset.get("publisher") or {}
    values = [
        contact.get("fn") if isinstance(contact, dict) else None,
        contact.get("hasEmail") if isinstance(contact, dict) else None,
        dataset.get("attribution"),
        publisher.get("name") if isinstance(publisher, dict) else None,
    ]
    return " ".join(str(value or "") for value in values)


def _is_socrata_dataset_match(dataset: dict[str, Any], resolver: dict[str, Any]) -> bool:
    title = _clean_text(dataset.get("title"))
    description = _clean_text(dataset.get("description"))
    if not title:
        return False
    if str(dataset.get("accessLevel") or "").lower() not in {"", "public"}:
        return False
    if not _socrata_file_type(title, description):
        return False
    if not _is_regex_config_match(title, resolver.get("title_regex")):
        return False
    if not _is_regex_config_match(_socrata_dataset_contact_text(dataset), resolver.get("contact_regex")):
        return False
    keyword_filters = [
        str(item or "").strip().lower() for item in (resolver.get("keyword_any") or []) if str(item or "").strip()
    ]
    if keyword_filters:
        keyword_text = " ".join(str(item or "").lower() for item in (dataset.get("keyword") or []))
        if not any(keyword in keyword_text for keyword in keyword_filters):
            return False
    download_url, _media_type = _socrata_dataset_download(dataset)
    return bool(download_url)


def _socrata_target_from_dataset(
    source_row_dict: dict[str, Any],
    dataset: dict[str, Any],
    *,
    catalog_url: str,
    resolver_type: str,
) -> CrawlTarget | None:
    title = _clean_text(dataset.get("title"))
    description = _clean_text(dataset.get("description"))
    download_url, media_type = _socrata_dataset_download(dataset)
    if not download_url:
        return None
    file_type = _socrata_file_type(title, description)
    if not file_type:
        return None
    dataset_id = _socrata_dataset_id(dataset, download_url)
    market_type = _socrata_market_type(title)
    plan_info = _plan_info_from_label(
        title,
        plan_id=dataset_id,
        plan_id_type="socrata_view_id" if dataset_id else None,
        market_type=market_type,
    )
    coverage_month = _socrata_coverage_month(title)
    benefit_metadata = _socrata_benefit_metadata(title, description, download_url)
    metadata = {
        "resolver": resolver_type,
        "target_kind": "file_reference",
        "target_file_type": file_type,
        "source_format": "json",
        "socrata_dataset_id": dataset_id,
        "socrata_landing_page": dataset.get("landingPage"),
        "socrata_media_type": media_type,
        "socrata_issued": dataset.get("issued"),
        "socrata_modified": dataset.get("modified"),
        "socrata_coverage_month": (f"{coverage_month[0]:04d}-{coverage_month[1]:02d}" if coverage_month else None),
        "reporting_entity_name": source_row_dict.get("display_name"),
        "reporting_entity_type": "health_insurance_issuer",
        "plan_info": plan_info,
        **benefit_metadata,
    }
    return CrawlTarget(
        source=source_row_dict,
        url=download_url,
        label=title,
        resolved_from_url=catalog_url,
        metadata={
            key: metadata_value for key, metadata_value in metadata.items() if metadata_value not in (None, "", [])
        },
    )


async def _resolve_socrata_data_json_mrf_catalog(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    resolver_type = str(resolver.get("type") or "socrata_data_json_mrf_catalog")
    catalog_payload = await discovery_override("_fetch_json", _fetch_json)(
        url,
        max_bytes=int(resolver.get("max_bytes") or 50 * 1024 * 1024),
        session=session,
    )
    datasets = [
        dataset_entry
        for dataset_entry in (catalog_payload.get("dataset") or [])
        if isinstance(dataset_entry, dict) and _is_socrata_dataset_match(dataset_entry, resolver)
    ]
    if resolver.get("latest_coverage_month_only"):
        coverage_months = [
            month
            for month in (
                _socrata_coverage_month(_clean_text(dataset_entry.get("title"))) for dataset_entry in datasets
            )
            if month
        ]
        if coverage_months:
            latest_month = max(coverage_months)
            datasets = [
                dataset_entry
                for dataset_entry in datasets
                if _socrata_coverage_month(_clean_text(dataset_entry.get("title"))) == latest_month
            ]
    crawl_targets: list[CrawlTarget] = []
    for dataset in sorted(datasets, key=lambda dataset_entry: _clean_text(dataset_entry.get("title"))):
        crawl_target = _socrata_target_from_dataset(
            source_row_dict,
            dataset,
            catalog_url=url,
            resolver_type=resolver_type,
        )
        if crawl_target:
            crawl_targets.append(crawl_target)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no Socrata MRF catalog files found for {url}")
    return crawl_targets


def _cigna_lookup_urls_from_html(html_text: str, *, base_url: str, resolver: dict[str, Any]) -> list[str]:
    urls: list[str] = []
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=base_url):
        attr = str(candidate.get("attr") or "").lower()
        url = str(candidate.get("url") or "").strip()
        path = urlsplit(url).path.lower()
        if "lookup" in attr or "/static/mrf/" in path:
            if path.endswith(".json") and url not in urls:
                urls.append(url)
    for path in resolver.get("lookup_paths") or ():
        url = urljoin(base_url, str(path))
        if url not in urls:
            urls.append(url)
    return urls


def _first_dict_value(item: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        value = item.get(key)
        if value not in (None, ""):
            return value
    return None


def _cigna_file_url(item: dict[str, Any]) -> str | None:
    value = _first_dict_value(item, ("url", "download_url", "downloadUrl", "location", "file_url", "fileUrl"))
    return str(value).strip() if value else None


def _cigna_group_value(file_item: dict[str, Any], group: dict[str, Any], keys: tuple[str, ...]) -> Any:
    return _first_dict_value(file_item, keys) or _first_dict_value(group, keys)


def _cigna_lookup_metadata(
    file_item: dict[str, Any],
    group: dict[str, Any],
    *,
    file_url: str,
    file_name: str,
    lookup_url: str,
    toc_max_bytes: int,
) -> dict[str, Any]:
    container_format = _container_format(file_url) or _container_format(file_name)
    return {
        "resolver": "cigna_static_mrf_lookup",
        "target_kind": "file_reference" if container_format == "zip" else "toc_json",
        "target_file_type": "table-of-contents",
        "container_format": container_format,
        "target_max_bytes": toc_max_bytes,
        "lookup_url": lookup_url,
        "file_name": file_name,
        "blob_size": _parse_size_bytes(
            _cigna_group_value(
                file_item,
                group,
                ("file_size", "fileSize", "size", "content_length", "contentLength"),
            )
        ),
        "reporting_entity_name": _cigna_group_value(
            file_item,
            group,
            ("reporting_entity_name", "reportingEntityName", "entity_name", "entityName"),
        ),
        "reporting_entity_type": _cigna_group_value(
            file_item,
            group,
            ("reporting_entity_type", "reportingEntityType", "entity_type", "entityType"),
        ),
        "last_updated_on": _cigna_group_value(file_item, group, ("last_updated_on", "lastUpdatedOn")),
        "reporting_month": _cigna_group_value(file_item, group, ("reporting_month", "reportingMonth")),
        "product_type": _cigna_group_value(file_item, group, ("product_type", "productType")),
    }


def _cigna_lookup_target(
    file_item: dict[str, Any],
    group: dict[str, Any],
    *,
    lookup_url: str,
    source_row_dict: dict[str, Any],
    toc_max_bytes: int,
) -> CrawlTarget | None:
    file_url = _cigna_file_url(file_item)
    if not file_url:
        return None
    file_url = urljoin(lookup_url, file_url)
    file_name = _clean_text(
        _cigna_group_value(file_item, group, ("file_name", "fileName", "name", "label"))
        or Path(urlsplit(file_url).path).name
    )
    is_direct_toc = discovery_override("_is_direct_toc_url", _is_direct_toc_url)
    if not (is_direct_toc(file_url) or _mrf_file_type_from_text(file_url, file_name) == "table-of-contents"):
        return None
    metadata = _cigna_lookup_metadata(
        file_item,
        group,
        file_url=file_url,
        file_name=file_name,
        lookup_url=lookup_url,
        toc_max_bytes=toc_max_bytes,
    )
    return CrawlTarget(
        source=source_row_dict,
        url=file_url,
        label=file_name or str(source_row_dict.get("display_name") or "Cigna MRF index"),
        resolved_from_url=lookup_url,
        metadata={key: metadata_value for key, metadata_value in metadata.items() if metadata_value not in (None, "")},
    )


def _parse_cigna_lookup_targets(
    lookup_payload: dict[str, Any],
    *,
    lookup_url: str,
    source_row_dict: dict[str, Any],
    resolver: dict[str, Any],
) -> list[CrawlTarget]:
    """Convert a Cigna lookup payload into crawl targets."""
    toc_max_bytes = _parse_size_bytes(resolver.get("toc_max_bytes")) or 100 * 1024 * 1024
    groups = lookup_payload.get("mrfs") if isinstance(lookup_payload.get("mrfs"), list) else None
    if groups is None:
        groups = lookup_payload.get("mrf") if isinstance(lookup_payload.get("mrf"), list) else None
    if groups is None:
        groups = [lookup_payload]
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    targets_by_url: dict[str, CrawlTarget] = {}
    for group in groups:
        if not isinstance(group, dict):
            continue
        files = group.get("files") if isinstance(group.get("files"), list) else None
        for file_item in files or [group]:
            if not isinstance(file_item, dict):
                continue
            crawl_target = _cigna_lookup_target(
                file_item,
                group,
                lookup_url=lookup_url,
                source_row_dict=source_row_dict,
                toc_max_bytes=toc_max_bytes,
            )
            if crawl_target is not None:
                key = canonical_or_none(crawl_target.url) or crawl_target.url
                targets_by_url[key] = crawl_target
    return list(targets_by_url.values())
