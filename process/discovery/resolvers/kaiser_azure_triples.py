# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Monthly TOC templates, Kaiser inventory, Azure listing, and Triple-S MTT resolvers."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit
from xml.etree import ElementTree

import aiohttp

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.html_links import _is_html_mrf_body_reference, _is_html_mrf_toc_url
from process.discovery.models import (
    CrawlTarget,
    _add_months,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _parse_size_bytes,
    _plan_info_from_label,
    _utc_now,
)
from process.discovery.platform_classifier import _container_format, _mrf_file_type_from_text


def _bcbsma_monthly_toc_targets(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    *,
    now: dt.datetime | None = None,
) -> list[CrawlTarget]:
    base_url = str(resolver.get("base_url") or url or "").strip()
    if not base_url:
        raise ValueError("BCBSMA resolver requires base_url or source URL")
    suffixes = [
        str(suffix_value).strip() for suffix_value in (resolver.get("toc_suffixes") or ()) if str(suffix_value).strip()
    ]
    if not suffixes:
        raise ValueError("BCBSMA resolver requires toc_suffixes")
    month_offsets = resolver.get("month_offsets")
    if not isinstance(month_offsets, list) or not month_offsets:
        month_offsets = [0]
    current = now or discovery_override("_utc_now", _utc_now)()
    crawl_targets: list[CrawlTarget] = []
    seen_urls: set[str] = set()
    for raw_offset in month_offsets:
        offset = _as_int(raw_offset)
        if offset is None:
            continue
        month_date = _add_months(current, offset)
        month_prefix = month_date.strftime("%Y-%m")
        month_start = month_date.strftime("%Y-%m-01")
        for suffix in suffixes:
            file_name = f"{month_prefix}{suffix}"
            target_url = urljoin(base_url.rstrip("/") + "/", file_name)
            key = _canonical_or_none(target_url) or target_url
            if key in seen_urls:
                continue
            seen_urls.add(key)
            crawl_targets.append(
                CrawlTarget(
                    source=source_record,
                    url=target_url,
                    label=file_name,
                    resolved_from_url=url,
                    metadata={
                        "resolver": "bcbsma_monthly_tocs",
                        "target_kind": "toc_json",
                        "target_file_type": "table-of-contents",
                        "month_start": month_start,
                        "file_name": file_name,
                        "issuer_slug": suffix.removeprefix("-01_").removesuffix("_index.json"),
                    },
                )
            )
    return crawl_targets


def _build_monthly_toc_crawl_target(
    source_row_dict: dict[str, Any],
    resolved_from_url: str,
    resolver: dict[str, Any],
    base_url: str,
    template: str,
    month_date: dt.datetime,
    target_max_bytes: int | None,
) -> CrawlTarget:
    """Build one configured monthly TOC target."""
    month_values_by_field = {
        "year": month_date.strftime("%Y"),
        "month": month_date.strftime("%m"),
        "month_start": month_date.strftime("%Y-%m-01"),
        "month_start_compact": month_date.strftime("%Y%m01"),
        "month_prefix": month_date.strftime("%Y-%m"),
        "yyyymm": month_date.strftime("%Y%m"),
    }
    file_path = template.format(**month_values_by_field)
    file_name = Path(urlsplit(file_path).path).name or file_path
    target_url = (
        file_path
        if file_path.startswith(("http://", "https://"))
        else urljoin(base_url.rstrip("/") + "/", file_path.lstrip("/"))
    )
    return CrawlTarget(
        source=source_row_dict,
        url=target_url,
        label=file_name,
        resolved_from_url=resolved_from_url,
        metadata={
            "resolver": str(resolver.get("type") or "monthly_toc"),
            "target_kind": "toc_json",
            "target_file_type": "table-of-contents",
            "month_start": month_values_by_field["month_start"],
            "file_name": file_name,
            "target_max_bytes": target_max_bytes,
        },
    )


def _monthly_toc_targets(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    *,
    now: dt.datetime | None = None,
) -> list[CrawlTarget]:
    """Generate crawl targets for configured monthly TOC files."""
    base_url = str(resolver.get("base_url") or url or "").strip()
    if not base_url:
        raise ValueError("monthly TOC resolver requires base_url or source URL")
    templates = [
        str(template_value).strip()
        for template_value in (resolver.get("file_templates") or ())
        if str(template_value).strip()
    ]
    if not templates:
        raise ValueError("monthly TOC resolver requires file_templates")
    month_offsets = resolver.get("month_offsets")
    if not isinstance(month_offsets, list) or not month_offsets:
        month_offsets = [0]
    current = now or discovery_override("_utc_now", _utc_now)()
    target_max_bytes = _parse_size_bytes(resolver.get("toc_max_bytes"))
    crawl_targets: list[CrawlTarget] = []
    seen_urls: set[str] = set()
    for raw_offset in month_offsets:
        offset = _as_int(raw_offset)
        if offset is None:
            continue
        for template in templates:
            crawl_target = _build_monthly_toc_crawl_target(
                source_row_dict,
                url,
                resolver,
                base_url,
                template,
                _add_months(current, offset),
                target_max_bytes,
            )
            url_key = _canonical_or_none(crawl_target.url) or crawl_target.url
            if url_key in seen_urls:
                continue
            seen_urls.add(url_key)
            crawl_targets.append(crawl_target)
    return crawl_targets


@dataclass(frozen=True)
class _KaiserInventoryContext:
    source_record: dict[str, Any]
    inventory_url: str
    inventory_base_url: str
    inventory_month: str
    category: str
    resolver_type: str
    toc_max_bytes: int
    include_external_data: bool
    configured_regions: frozenset[str]


def _kaiser_inventory_target_metadata(
    context: _KaiserInventoryContext,
    *,
    path_parts: list[str],
    file_name: str,
    file_type: str,
    region_code: str,
    size_bytes: int | None,
    target_url: str,
) -> dict[str, Any]:
    metadata_by_name = {
        "resolver": context.resolver_type,
        "target_kind": ("toc_json" if file_type == "table-of-contents" else "file_reference"),
        "target_file_type": file_type,
        "container_format": _container_format(target_url),
        "file_name": file_name,
        "size_bytes": size_bytes,
        "inventory_url": context.inventory_url,
        "inventory_month": context.inventory_month,
        "kaiser_region_code": region_code,
        "kaiser_inventory_category": context.category,
        "kaiser_state_file": path_parts[0].lower() == "state",
        "kaiser_external_data": path_parts[0].lower() == "externaldata",
        "plan_info": _plan_info_from_label(file_name),
        "target_max_bytes": (context.toc_max_bytes if file_type == "table-of-contents" else None),
    }
    return {
        metadata_key: metadata_value
        for metadata_key, metadata_value in metadata_by_name.items()
        if metadata_value not in (None, "", [], False)
    }


def _kaiser_inventory_target_from_line(
    context: _KaiserInventoryContext,
    raw_line: str,
) -> CrawlTarget | None:
    columns = raw_line.strip().rsplit(None, 1)
    if len(columns) != 2:
        return None
    relative_path, raw_size = columns
    path_parts = [part for part in relative_path.strip("/").split("/") if part]
    if len(path_parts) < 2:
        return None
    is_external_data = path_parts[0].lower() == "externaldata"
    if is_external_data and not context.include_external_data:
        return None
    region_code = (
        path_parts[1].lower() if path_parts[0].lower() == "state" and len(path_parts) > 2 else path_parts[0].lower()
    )
    if context.configured_regions and region_code not in context.configured_regions:
        return None
    file_name = path_parts[-1]
    file_type = _mrf_file_type_from_text(relative_path, file_name)
    if context.category == "outofnetwork":
        file_type = "allowed-amounts"
    if file_type not in {"table-of-contents", "in-network", "allowed-amounts"}:
        return None
    try:
        size_bytes = int(raw_size)
    except ValueError:
        size_bytes = None
    target_url = urljoin(context.inventory_base_url, relative_path.lstrip("/"))
    return CrawlTarget(
        source=context.source_record,
        url=target_url,
        label=file_name,
        resolved_from_url=context.inventory_url,
        metadata=_kaiser_inventory_target_metadata(
            context,
            path_parts=path_parts,
            file_name=file_name,
            file_type=file_type,
            region_code=region_code,
            size_bytes=size_bytes,
            target_url=target_url,
        ),
    )


def _kaiser_inventory_targets_from_text(
    source_record: dict[str, Any],
    inventory_text: str,
    *,
    inventory_url: str,
    inventory_month: str,
    category: str,
    resolver: dict[str, Any],
) -> list[CrawlTarget]:
    """Parse one Kaiser monthly inventory into typed crawl targets."""
    if category not in {"innetwork", "outofnetwork"}:
        raise ValueError(f"unsupported Kaiser inventory category: {category}")
    context = _KaiserInventoryContext(
        source_record=source_record,
        inventory_url=inventory_url,
        inventory_base_url=inventory_url.rsplit("/", 1)[0].rstrip("/") + "/",
        inventory_month=inventory_month,
        category=category,
        resolver_type=str(resolver.get("type") or "kaiser_monthly_inventory"),
        toc_max_bytes=(_parse_size_bytes(resolver.get("toc_max_bytes")) or 5 * 1024 * 1024),
        include_external_data=resolver.get("include_external_data") is True,
        configured_regions=frozenset(
            str(region_value or "").strip().lower()
            for region_value in (resolver.get("region_codes") or ())
            if str(region_value or "").strip()
        ),
    )
    return [
        crawl_target
        for raw_line in (inventory_text or "").splitlines()
        if (crawl_target := _kaiser_inventory_target_from_line(context, raw_line)) is not None
    ]


def _kaiser_inventory_months(resolver: dict[str, Any], *, now: dt.datetime | None = None) -> list[str]:
    month_offsets = resolver.get("month_offsets")
    if not isinstance(month_offsets, list) or not month_offsets:
        month_offsets = [0, -1]
    current = now or discovery_override("_utc_now", _utc_now)()
    months: list[str] = []
    for raw_offset in month_offsets:
        offset = _as_int(raw_offset)
        if offset is None:
            continue
        month = _add_months(current, offset).strftime("%Y-%m")
        if month not in months:
            months.append(month)
    return months


async def _resolve_kaiser_monthly_inventory(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve Kaiser's current regional in-network and allowed inventories."""
    base_url = str(resolver.get("base_url") or "https://healthy.kaiserpermanente.org/pricing/").rstrip("/")
    inventory_max_bytes = int(resolver.get("inventory_max_bytes") or 2 * 1024 * 1024)
    crawl_targets: list[CrawlTarget] = []
    for category in ("innetwork", "outofnetwork"):
        for inventory_month in _kaiser_inventory_months(resolver):
            inventory_url = f"{base_url}/{category}/{inventory_month}_List.txt"
            inventory_text = await discovery_attr("_fetch_text")(
                inventory_url,
                max_bytes=inventory_max_bytes,
                session=session,
            )
            category_targets = _kaiser_inventory_targets_from_text(
                source_record,
                inventory_text,
                inventory_url=inventory_url,
                inventory_month=inventory_month,
                category=category,
                resolver=resolver,
            )
            if category_targets:
                crawl_targets.extend(category_targets)
                break
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    max_targets = _as_int(resolver.get("max_targets"))
    crawl_targets = discovery_attr("_limit_crawl_targets_round_robin")(crawl_targets, "kaiser_region_code", max_targets)
    if not crawl_targets:
        raise ValueError(f"no Kaiser MRF inventory targets found for {url}")
    return crawl_targets


def _azure_mrf_listing_targets_from_xml(
    source_record: dict[str, Any],
    xml_text: str,
    *,
    listing_url: str,
    resolver: dict[str, Any],
) -> list[CrawlTarget]:
    root = ElementTree.fromstring((xml_text or "").lstrip("\ufeff"))
    container_url = _clean_text(root.attrib.get("ContainerName"))
    target_max_bytes = _parse_size_bytes(resolver.get("toc_max_bytes"))
    resolver_type = str(resolver.get("type") or "azure_mrf_listing")
    crawl_targets: list[CrawlTarget] = []
    seen_urls: set[str] = set()
    for blob in root.findall(".//Blob"):
        name = _clean_text(blob.findtext("Name"))
        file_url = _clean_text(blob.findtext("Url"))
        if not file_url and container_url and name:
            file_url = urljoin(container_url.rstrip("/") + "/", name.lstrip("/"))
        label = Path(urlsplit(file_url).path).name or name
        target_kind: str | None = None
        target_file_type: str | None = None
        if _is_html_mrf_toc_url(file_url, label):
            target_kind = "toc_json"
            target_file_type = "table-of-contents"
        elif _is_html_mrf_body_reference(file_url, label):
            target_kind = "file_reference"
            target_file_type = _mrf_file_type_from_text(file_url, label)
        if not file_url or not target_kind or not target_file_type:
            continue
        if resolver.get("skip_toc_targets") and target_kind == "toc_json":
            continue
        key = _canonical_or_none(file_url) or file_url
        if key in seen_urls:
            continue
        seen_urls.add(key)
        crawl_targets.append(
            CrawlTarget(
                source=source_record,
                url=file_url,
                label=label,
                resolved_from_url=listing_url,
                metadata={
                    "resolver": resolver_type,
                    "target_kind": target_kind,
                    "target_file_type": target_file_type,
                    "container_format": _container_format(file_url),
                    "blob_name": name,
                    "content_length": blob.findtext("Properties/Content-Length"),
                    "content_type": blob.findtext("Properties/Content-Type"),
                    "etag": blob.findtext("Properties/Etag"),
                    "last_modified": blob.findtext("Properties/Last-Modified"),
                    "target_max_bytes": (target_max_bytes if target_kind == "toc_json" else None),
                },
            )
        )
    crawl_targets.sort(key=_crawl_target_priority_key)
    return crawl_targets


def _crawl_target_priority_key(target: CrawlTarget) -> tuple[int, str]:
    metadata = target.metadata or {}
    file_type = str(metadata.get("target_file_type") or "")
    kind = str(metadata.get("target_kind") or "")
    priority = {
        "table-of-contents": 0,
        "in-network": 1,
        "allowed-amounts": 2,
        "payer-drug": 3,
    }.get(file_type, 9)
    if kind == "toc_json":
        priority = min(priority, 0)
    return priority, target.url


async def _resolve_azure_mrf_listing(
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
            max_bytes=int(resolver.get("max_bytes") or 10 * 1024 * 1024),
            session=session,
        )
        crawl_targets.extend(
            _azure_mrf_listing_targets_from_xml(
                source_row_dict,
                xml_text,
                listing_url=listing_url,
                resolver=resolver,
            )
        )
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no Azure MRF listing targets found for {url}")
    return crawl_targets


def _url_with_query_params(url: str, params: dict[str, Any]) -> str:
    parsed = urlsplit(str(url or ""))
    query_params_by_name = dict(parse_qsl(parsed.query, keep_blank_values=True))
    for key, value in params.items():
        query_params_by_name[str(key)] = "" if value is None else str(value)
    return parsed._replace(query=urlencode(query_params_by_name)).geturl()


def _triples_mtt_latest_year_month(payload: Any) -> tuple[str | None, str | None]:
    if not isinstance(payload, dict):
        return None, None
    selects = payload.get("selects")
    years: list[int] = []
    months: list[int] = []
    if isinstance(selects, dict):
        for item in selects.get("year") or ():
            try:
                years.append(int(str(item.get("year") or "").strip()))
            except AttributeError, TypeError, ValueError:
                continue
        for item in selects.get("month") or ():
            try:
                months.append(int(str(item.get("month") or "").strip()))
            except AttributeError, TypeError, ValueError:
                continue
    for item in payload.get("list") or ():
        if not isinstance(item, dict):
            continue
        try:
            years.append(int(str(item.get("year") or "").strip()))
            months.append(int(str(item.get("month") or "").strip()))
        except TypeError, ValueError:
            continue
    if not years or not months:
        return None, None
    return str(max(years)), f"{max(months):02d}"


def _latest_triples_file_entries(
    file_entries: list[dict[str, Any]],
    *,
    latest_month_only: bool,
) -> list[dict[str, Any]]:
    """Return the latest configured Triples file month when requested."""
    if not latest_month_only:
        return file_entries
    latest = max(
        (
            (str(file_entry.get("year") or ""), str(file_entry.get("month") or ""))
            for file_entry in file_entries
            if file_entry.get("url")
        ),
        default=None,
    )
    if latest is None:
        return file_entries
    return [
        file_entry
        for file_entry in file_entries
        if (str(file_entry.get("year") or ""), str(file_entry.get("month") or "")) == latest
    ]


def _triples_mtt_crawl_target(
    source_record: dict[str, Any],
    file_entry: dict[str, Any],
    *,
    resolved_from_url: str,
    resolver_type: str,
) -> CrawlTarget | None:
    """Build one typed Triples MTT crawl target."""
    file_url = _clean_text(file_entry.get("url"))
    label = _clean_text(file_entry.get("marketing")) or Path(urlsplit(file_url).path).name
    file_type = _mrf_file_type_from_text(file_url, label)
    if not file_url or not file_type:
        return None
    plan_name = " - ".join(
        part
        for part in (
            _clean_text(file_entry.get("plan")),
            _clean_text(file_entry.get("marketing")),
        )
        if part
    )
    return CrawlTarget(
        source=source_record,
        url=file_url,
        label=label,
        resolved_from_url=resolved_from_url,
        metadata={
            "resolver": resolver_type,
            "target_kind": ("toc_json" if file_type == "table-of-contents" else "file_reference"),
            "target_file_type": file_type,
            "container_format": _container_format(file_url),
            "triples_id": file_entry.get("id"),
            "network": file_entry.get("network"),
            "plan": file_entry.get("plan"),
            "year": file_entry.get("year"),
            "month": file_entry.get("month"),
            "marketing": file_entry.get("marketing"),
            "plan_info": [
                {
                    "plan_id": None,
                    "plan_id_type": None,
                    "plan_market_type": "group",
                    "plan_name": plan_name or None,
                }
            ],
        },
    )


def _triples_mtt_targets_from_payload(
    source_record: dict[str, Any],
    payload_by_field: Any,
    *,
    resolved_from_url: str,
    resolver: dict[str, Any],
) -> list[CrawlTarget]:
    """Convert a Triples MTT payload into crawl targets."""
    if not isinstance(payload_by_field, dict):
        return []
    resolver_type = str(resolver.get("type") or "triples_mtt_api")
    file_entries = [file_entry for file_entry in payload_by_field.get("list") or () if isinstance(file_entry, dict)]
    file_entries = _latest_triples_file_entries(
        file_entries,
        latest_month_only=resolver.get("latest_month_only", True),
    )
    crawl_targets: list[CrawlTarget] = []
    seen_urls: set[str] = set()
    for file_entry in file_entries:
        crawl_target = _triples_mtt_crawl_target(
            source_record,
            file_entry,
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
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    return crawl_targets


async def _resolve_triples_mtt_api(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    api_url = str(resolver.get("api_url") or url).strip()
    query_by_field = {
        "network": resolver.get("network") or "",
        "month": "",
        "year": "",
        "plan": resolver.get("plan") or "",
    }
    initial_url = _url_with_query_params(api_url, query_by_field)
    api_payload = await discovery_attr("_fetch_json_value")(
        initial_url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    resolved_from_url = initial_url
    if resolver.get("latest_month_only", True):
        year, month = _triples_mtt_latest_year_month(api_payload)
        if year and month:
            latest_url = _url_with_query_params(
                api_url,
                {
                    "network": resolver.get("network") or "",
                    "month": month,
                    "year": year,
                    "plan": resolver.get("plan") or "",
                },
            )
            api_payload = await discovery_attr("_fetch_json_value")(
                latest_url,
                max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
                session=session,
            )
            resolved_from_url = latest_url
    crawl_targets = _triples_mtt_targets_from_payload(
        source_row_dict,
        api_payload,
        resolved_from_url=resolved_from_url,
        resolver=resolver,
    )
    if not crawl_targets:
        raise ValueError(f"no Triple-S MTT targets found for {url}")
    return crawl_targets
