# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Meritain MRF search and HealthcareBluebook discovery resolvers."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_logger, discovery_override
from process.discovery.html_links import _html_link_candidates, _parse_html_mrf_links
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _domain,
    _plan_info_from_label,
    _source_target_payer_query,
    _strip_html_tags,
)
from process.discovery.platform_classifier import (
    _container_format,
    _is_direct_mrf_body_url,
    _mrf_file_type_from_text,
    classify_hosting_platform,
)
from process.discovery.resolvers.healthsparq import _healthsparq_public_params
from process.discovery.target_filtering import _is_search_value_query_match
from process.mrf_toc_spool import IncompleteToc


def _meritain_group_id_from_healthsparq_url(url: str | None) -> str | None:
    try:
        params = _healthsparq_public_params(str(url or ""))
    except ValueError:
        return None
    reporting_entity_type = str(params.get("reportingEntityType") or "").strip()
    match = re.search(r"\bTPA[_-](?P<group>\d+)\b", reporting_entity_type, flags=re.I)
    return match.group("group") if match else None


def _parse_meritain_mrf_search_targets(
    html_text: str,
    *,
    base_url: str,
    source_row_dict: dict[str, Any],
    resolver_type: str,
) -> list[CrawlTarget]:
    targets_by_url: dict[str, CrawlTarget] = {}
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=base_url):
        url = str(candidate.get("url") or "").strip()
        host = _domain(url) or ""
        if host not in {"health1.meritain.com", "health1.aetna.com"}:
            continue
        try:
            params = _healthsparq_public_params(url)
        except ValueError:
            continue
        if str(params.get("insurerCode") or "").upper() != "MERITAIN_I":
            continue
        group_id = _meritain_group_id_from_healthsparq_url(url)
        label = _clean_text(candidate.get("label")) or (f"Meritain group {group_id}" if group_id else "Meritain Health")
        plan_info = _plan_info_from_label(
            f"Meritain group {group_id}" if group_id else label,
            plan_id=group_id,
            plan_id_type="group_id" if group_id else None,
        )
        key = _canonical_or_none(url) or url
        targets_by_url[key] = CrawlTarget(
            source=source_row_dict,
            url=url,
            label=label,
            resolved_from_url=base_url,
            metadata={
                "resolver": resolver_type,
                "target_kind": "file_reference",
                "target_file_type": "table-of-contents",
                "source_format": "healthsparq_app",
                "insurer_code": params.get("insurerCode"),
                "brand_code": params.get("brandCode"),
                "reporting_entity_type": params.get("reportingEntityType"),
                "group_id": group_id,
                "plan_info": plan_info,
            },
        )
    return list(targets_by_url.values())


async def _resolve_meritain_mrf_search(
    source: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    resolver_type = str(resolver.get("type") or "meritain_mrf_search")
    html_text = await discovery_attr("_fetch_text")(
        url,
        max_bytes=int(resolver.get("max_bytes") or 20 * 1024 * 1024),
        session=session,
    )
    targets = _parse_meritain_mrf_search_targets(
        html_text,
        base_url=url,
        source_row_dict=source,
        resolver_type=resolver_type,
    )
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets:
        targets = targets[:max_targets]
    if not targets:
        raise ValueError(f"no Meritain Health group MRF links found for {url}")
    return targets


def _healthcarebluebook_file_type(type_text: Any, label: str, url: str) -> str | None:
    normalized = _clean_text(type_text).lower().replace("-", " ")
    if "table of contents" in normalized:
        return "table-of-contents"
    if "out of network" in normalized or normalized == "oon":
        return "allowed-amounts"
    if "in network" in normalized:
        return "in-network"
    return _mrf_file_type_from_text(url, label)


def _healthcarebluebook_source_format(url: str) -> str | None:
    path = urlsplit(url).path.lower()
    if path.endswith(".csv"):
        return "csv"
    if path.endswith(".7z"):
        return "7z"
    if path.endswith(".zip") or _domain(url) == "mrf.healthcarebluebook.com":
        return "zip"
    if path.endswith((".json.gz", ".gz")):
        return "gzip"
    if path.endswith(".json"):
        return "json"
    return None


def _html_enclosing_fragment(html_text: str, start: int, end: int) -> str:
    best = ""
    best_size: int | None = None
    for tag in ("tr", "li", "article", "section", "div"):
        pattern = re.compile(
            rf"<{tag}\b[^>]*>.*?</{tag}>",
            flags=re.I | re.S,
        )
        for match in pattern.finditer(html_text or ""):
            if match.start() > start or match.end() < end:
                continue
            size = match.end() - match.start()
            if best_size is None or size < best_size:
                best = match.group(0)
                best_size = size
    return best


def _healthcarebluebook_link_items_from_context(html_text: str, *, base_url: str) -> list[dict[str, Any]]:
    link_item_list: list[dict[str, Any]] = []
    seen_links: set[str] = set()
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(
        html_text or "", base_url=base_url
    ):
        link_url = str(candidate.get("url") or "").strip()
        if not link_url:
            continue
        if not (
            _is_healthcarebluebook_relative_file_url(link_url)
            or _is_direct_mrf_body_url(link_url)
            or discovery_override("classify_hosting_platform", classify_hosting_platform)(link_url)
        ):
            continue
        key = _canonical_or_none(link_url) or link_url
        if key in seen_links:
            continue
        seen_links.add(key)
        context_html = ""
        start = candidate.get("html_start")
        end = candidate.get("html_end")
        if isinstance(start, int) and isinstance(end, int):
            context_html = _html_enclosing_fragment(html_text or "", start, end)
        context_text = _strip_html_tags(context_html or html_text or "")
        label = _clean_text(candidate.get("label"))
        path_label = Path(urlsplit(link_url).path).name
        if context_text and (not label or label.lower() in {"download", "view", "open", "file"} or label == path_label):
            label = context_text or Path(urlsplit(link_url).path).name
        link_item_list.append({"url": link_url, "label": label, "text": label})
        link_item_list.append({"url": None, "label": context_text, "text": context_text})
    return link_item_list


def _healthcarebluebook_grid_items(html_text: str, *, base_url: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    pattern = re.compile(
        r"""<div\b[^>]*class=(?P<quote>["'])(?=[^"']*\bgrid-item\b)[^"']*(?P=quote)[^>]*>(?P<content>.*?)</div>""",
        flags=re.I | re.S,
    )
    for match in pattern.finditer(html_text or ""):
        content = match.group("content") or ""
        links = discovery_override("_html_link_candidates", _html_link_candidates)(content, base_url=base_url)
        link = next((item for item in links if item.get("url")), None)
        label = _strip_html_tags(content)
        items.append(
            {
                "url": str(link.get("url")) if link else None,
                "label": _clean_text(link.get("label")) if link else label,
                "text": label,
            }
        )
    if not items:
        items = _healthcarebluebook_link_items_from_context(html_text, base_url=base_url)
    return items


def _is_healthcarebluebook_relative_file_url(url: str) -> bool:
    parsed = urlsplit(url)
    return parsed.netloc.lower() == "mrf.healthcarebluebook.com" and bool(re.match(r"^/[^/]+/\d+/?$", parsed.path))


async def _is_healthcarebluebook_numeric_url_downloadable(
    url: str,
    session: aiohttp.ClientSession | None,
) -> bool:
    if not _is_healthcarebluebook_relative_file_url(url):
        return True
    probe = await discovery_attr("_head_url")(url, session=session)
    status = str(probe.get("status") or "")
    if status == "failed":
        return True
    final_url = str(probe.get("final_url") or url)
    if final_url != url and (_container_format(final_url) or _is_direct_mrf_body_url(final_url)):
        return True
    http_status = _as_int(probe.get("http_status"))
    if http_status in (404, 410):
        return False
    content_type = str(probe.get("content_type") or "").lower()
    if any(marker in content_type for marker in ("text/html", "application/xhtml", "xml")):
        return False
    return True


def _is_healthcarebluebook_item_query_match(
    item: dict[str, Any],
    *,
    link_url: str,
    label: str,
    type_text: Any,
    query: str | None,
) -> bool:
    if not query:
        return True
    return _is_search_value_query_match(
        [
            label,
            link_url,
            item.get("text"),
            type_text,
        ],
        query,
    )


def _annotate_healthcarebluebook_nested_target(
    nested_target: CrawlTarget,
    *,
    source_record: dict[str, Any],
    listing_url: str,
    link_url: str,
    label: str,
    file_type: str | None,
    resolver_type: str,
) -> CrawlTarget:
    metadata = dict(nested_target.metadata or {})
    nested_resolver = metadata.get("resolver")
    metadata.update(
        {
            "resolver": resolver_type,
            "nested_resolver": nested_resolver,
            "healthcarebluebook_listing_url": listing_url,
            "healthcarebluebook_link_url": link_url,
            "healthcarebluebook_link_label": label,
            "healthcarebluebook_file_type": file_type,
            "nested_target_label": nested_target.label,
        }
    )
    return CrawlTarget(
        source=source_record,
        url=nested_target.url,
        label=nested_target.label or label,
        resolved_from_url=nested_target.resolved_from_url or link_url,
        metadata=metadata,
    )


def _healthcarebluebook_item_values(
    listing_items: list[dict[str, Any]],
    index: int,
    target_query: str | None,
) -> tuple[str, str, Any, str] | None:
    listing_item = listing_items[index]
    link_url = str(listing_item.get("url") or "").strip()
    if not link_url:
        return None
    label = _clean_text(listing_item.get("label")) or Path(urlsplit(link_url).path).name or "MRF file"
    type_text = listing_items[index + 1].get("text") if index + 1 < len(listing_items) else ""
    file_type = _healthcarebluebook_file_type(type_text, label, link_url)
    if not file_type or not _is_healthcarebluebook_item_query_match(
        listing_item,
        link_url=link_url,
        label=label,
        type_text=type_text,
        query=target_query,
    ):
        return None
    return link_url, label, type_text, file_type


async def _healthcarebluebook_direct_target(
    source_record: dict[str, Any],
    listing_url: str,
    item_values: tuple[str, str, Any, str],
    resolver_type: str,
    session: aiohttp.ClientSession,
) -> CrawlTarget | None:
    link_url, label, type_text, file_type = item_values
    is_hbb_numeric_file = _is_healthcarebluebook_relative_file_url(link_url)
    if not (is_hbb_numeric_file or _is_direct_mrf_body_url(link_url)):
        return None
    if is_hbb_numeric_file and not await discovery_override(
        "_is_healthcarebluebook_numeric_url_downloadable", _is_healthcarebluebook_numeric_url_downloadable
    )(link_url, session):
        return None
    metadata = {
        "resolver": resolver_type,
        "target_kind": "file_reference",
        "target_file_type": file_type,
        "container_format": _container_format(link_url) or ("zip" if is_hbb_numeric_file else None),
        "source_format": _healthcarebluebook_source_format(link_url),
        "healthcarebluebook_listing_url": listing_url,
        "healthcarebluebook_file_type": _clean_text(type_text),
        "plan_info": _plan_info_from_label(label, infer_ein=True),
    }
    return CrawlTarget(
        source=source_record,
        url=link_url,
        label=label,
        resolved_from_url=listing_url,
        metadata={
            metadata_key: metadata_value
            for metadata_key, metadata_value in metadata.items()
            if metadata_value not in (None, "", [])
        },
    )


async def _healthcarebluebook_nested_targets(
    source_record: dict[str, Any],
    listing_url: str,
    item_values: tuple[str, str, Any, str],
    resolver_type: str,
    target_limit: int | None,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    link_url, label, _type_text, file_type = item_values
    nested_platform = discovery_override("classify_hosting_platform", classify_hosting_platform)(link_url)
    if not nested_platform:
        return []
    nested_source_by_field = {
        **source_record,
        "hosting_platform": nested_platform,
    }
    try:
        nested_targets = await discovery_attr("_crawl_targets_for_source")(
            nested_source_by_field, link_url, session, target_limit=target_limit
        )
    except IncompleteToc:
        raise
    except Exception as exc:
        discovery_logger().warning("HealthcareBluebook nested target discovery failed (%s)", type(exc).__name__)
        return []
    bounded_targets = nested_targets[:target_limit] if target_limit is not None else nested_targets
    return [
        discovery_override("_annotate_healthcarebluebook_nested_target", _annotate_healthcarebluebook_nested_target)(
            nested_target,
            source_record=source_record,
            listing_url=listing_url,
            link_url=link_url,
            label=label,
            file_type=file_type,
            resolver_type=resolver_type,
        )
        for nested_target in bounded_targets
    ]


async def _resolve_healthcarebluebook_mrf(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve Healthcare Bluebook grid data into crawl targets."""
    resolver_type = str(resolver.get("type") or "healthcarebluebook_mrf")
    html_text = await discovery_attr("_fetch_text")(
        url,
        max_bytes=int(resolver.get("max_bytes") or 10 * 1024 * 1024),
        session=session,
    )
    listing_items = _healthcarebluebook_grid_items(html_text, base_url=url)
    targets_by_url: dict[str, CrawlTarget] = {}
    max_targets = _as_int(resolver.get("max_targets"))
    target_query = _source_target_payer_query(source_record)
    for index in range(len(listing_items)):
        if max_targets and len(targets_by_url) >= max_targets:
            break
        item_values = _healthcarebluebook_item_values(listing_items, index, target_query)
        if item_values is None:
            continue
        direct_target = await _healthcarebluebook_direct_target(source_record, url, item_values, resolver_type, session)
        link_url = item_values[0]
        if _is_healthcarebluebook_relative_file_url(link_url) or _is_direct_mrf_body_url(link_url):
            if direct_target is not None:
                key = _canonical_or_none(direct_target.url) or direct_target.url
                targets_by_url[key] = direct_target
            continue
        nested_target_limit = max_targets - len(targets_by_url) if max_targets else None
        for annotated in await _healthcarebluebook_nested_targets(
            source_record,
            url,
            item_values,
            resolver_type,
            nested_target_limit,
            session,
        ):
            key = _canonical_or_none(annotated.url) or annotated.url
            targets_by_url[key] = annotated
            if max_targets and len(targets_by_url) >= max_targets:
                break
    crawl_targets = list(targets_by_url.values())
    if max_targets:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no Healthcare Bluebook MRF links found for {url}")
    return crawl_targets


def _html_mrf_direct_targets(
    source_record: dict[str, Any],
    landing_url: str,
    html_text: str,
    resolver_type: str,
) -> dict[str, CrawlTarget]:
    targets_by_url: dict[str, CrawlTarget] = {}
    for parsed_target in discovery_override("_parse_html_mrf_links", _parse_html_mrf_links)(
        html_text, base_url=landing_url
    ):
        target_url = str(parsed_target["url"])
        source_format = "csv" if urlsplit(target_url).path.lower().endswith(".csv") else None
        metadata = {
            "resolver": parsed_target.get("resolver") or resolver_type,
            "target_kind": parsed_target.get("target_kind"),
            "target_file_type": parsed_target.get("target_file_type"),
            "container_format": parsed_target.get("container_format"),
            "source_format": source_format,
            "html_attr": parsed_target.get("html_attr"),
            "landing_url": landing_url,
            "plan_info": parsed_target.get("plan_info"),
        }
        key = _canonical_or_none(target_url) or target_url
        targets_by_url[key] = CrawlTarget(
            source=source_record,
            url=target_url,
            label=str(parsed_target.get("label") or source_record.get("display_name") or ""),
            resolved_from_url=landing_url,
            metadata={
                metadata_key: metadata_value
                for metadata_key, metadata_value in metadata.items()
                if metadata_value not in (None, "")
            },
        )
    return targets_by_url


def _annotate_html_healthcarebluebook_target(
    nested_target: CrawlTarget,
    source_record: dict[str, Any],
    landing_url: str,
    link_url: str,
    resolver_type: str,
) -> CrawlTarget:
    metadata = dict(nested_target.metadata or {})
    metadata.update(
        {
            "resolver": resolver_type,
            "nested_resolver": metadata.get("resolver"),
            "landing_url": landing_url,
            "healthcarebluebook_url": link_url,
        }
    )
    return CrawlTarget(
        source=source_record,
        url=nested_target.url,
        label=nested_target.label,
        resolved_from_url=nested_target.resolved_from_url or link_url,
        metadata=metadata,
    )


async def _html_healthcarebluebook_targets(
    source_record: dict[str, Any],
    landing_url: str,
    html_text: str,
    resolver: dict[str, Any],
    resolver_type: str,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    crawl_targets: list[CrawlTarget] = []
    for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(
        html_text, base_url=landing_url
    ):
        link_url = str(candidate.get("url") or "").strip()
        if _domain(link_url) != "mrf.healthcarebluebook.com":
            continue
        nested_source_by_field = {
            **source_record,
            "hosting_platform": "healthcarebluebook_mrf",
        }
        nested_resolver_by_field: dict[str, Any] = discovery_attr("_platform_resolver_config")(
            "healthcarebluebook_mrf"
        ) or {"type": "healthcarebluebook_mrf"}
        max_targets = _as_int(resolver.get("max_targets"))
        if max_targets:
            existing_nested_max = _as_int(nested_resolver_by_field.get("max_targets"))
            nested_resolver_by_field["max_targets"] = (
                min(existing_nested_max, max_targets) if existing_nested_max else max_targets
            )
        try:
            nested_targets = await discovery_override(
                "_resolve_healthcarebluebook_mrf", _resolve_healthcarebluebook_mrf
            )(
                nested_source_by_field,
                link_url,
                nested_resolver_by_field,
                session,
            )
        except IncompleteToc:
            raise
        except Exception as exc:
            discovery_logger().debug(
                "failed to resolve nested Healthcare Bluebook MRF %s from %s: %s",
                link_url,
                landing_url,
                exc,
            )
            nested_targets = []
        crawl_targets.extend(
            _annotate_html_healthcarebluebook_target(nested_target, source_record, landing_url, link_url, resolver_type)
            for nested_target in nested_targets
        )
    return crawl_targets


async def _resolve_html_mrf_with_healthcarebluebook(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve an HTML MRF page and enrich targets with Healthcare Bluebook data."""
    resolver_type = str(resolver.get("type") or "html_mrf_with_healthcarebluebook")
    html_text = await discovery_attr("_fetch_text")(
        url,
        max_bytes=int(resolver.get("max_bytes") or 10 * 1024 * 1024),
        session=session,
    )
    targets_by_url = _html_mrf_direct_targets(source_record, url, html_text, resolver_type)
    for nested_target in await _html_healthcarebluebook_targets(
        source_record, url, html_text, resolver, resolver_type, session
    ):
        key = _canonical_or_none(nested_target.url) or nested_target.url
        targets_by_url[key] = nested_target
    crawl_targets = list(targets_by_url.values())
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no HTML or Healthcare Bluebook MRF links found for {url}")
    return crawl_targets
