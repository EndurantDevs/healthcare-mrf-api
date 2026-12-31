# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Highmark HMHS script, UHC blob listing, and UHC provider MRF resolvers."""

from __future__ import annotations

import html
import re
from typing import Any
from urllib.parse import urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_override
from process.discovery.http.fetch import _fetch_json, _fetch_text
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _clean_text,
    _source_target_payer_query,
    _utc_now,
)
from process.discovery.platform_classifier import (
    _container_format,
    _is_direct_mrf_body_url,
    _mrf_file_type_from_text,
)
from process.discovery.target_filtering import _is_search_value_query_match
from process.ext.utils import is_matching_host


def _current_month_start() -> str:
    return discovery_override("_utc_now", _utc_now)().date().replace(day=1).isoformat()


def _render_highmark_hmhs_path(path: str, *, month_start: str | None = None) -> str:
    rendered = str(path or "")
    date_value = month_start or _current_month_start()
    rendered = rendered.replace("?FIRST_DAY_CUR_MONTH", date_value)
    return rendered.replace("FIRST_DAY_CUR_MONTH", date_value)


def _parse_highmark_hmhs_script(
    script_text: str, *, base_url: str, month_start: str | None = None
) -> list[dict[str, Any]]:
    targets: list[dict[str, Any]] = []
    for match in re.finditer(
        r"\{\s*regName:\s*[\"'](?P<region>[^\"']*)[\"']\s*,\s*dl:\s*[\"'](?P<path>[^\"']+)[\"']\s*,\s*dt:\s*[\"'](?P<label>[^\"']*)[\"']\s*\}",
        script_text or "",
        flags=re.S,
    ):
        raw_path = html.unescape(match.group("path")).strip()
        if not raw_path:
            continue
        rendered_path = _render_highmark_hmhs_path(raw_path, month_start=month_start)
        targets.append(
            {
                "url": urljoin(base_url, rendered_path),
                "label": _clean_text(match.group("label")),
                "region": _clean_text(match.group("region")),
                "raw_path": raw_path,
                "rendered_path": rendered_path,
            }
        )
    return targets


async def _highmark_script_crawl_targets(
    source_row: dict[str, Any],
    url: str,
    session: aiohttp.ClientSession,
    resolver_by_key: dict[str, Any],
) -> list[CrawlTarget]:
    script_url = urljoin(url, str(resolver_by_key.get("script_path") or "/js/script.js"))
    script_text = await discovery_override("_fetch_text", _fetch_text)(
        script_url,
        max_bytes=int(resolver_by_key.get("max_bytes") or 1024 * 1024),
        session=session,
    )
    parsed_targets = _parse_highmark_hmhs_script(script_text, base_url=url)
    if not parsed_targets:
        raise ValueError(f"no Highmark HMHS index links found in {script_url}")
    return [
        CrawlTarget(
            source=source_row,
            url=str(parsed_target["url"]),
            label=str(parsed_target.get("label") or source_row.get("display_name") or ""),
            resolved_from_url=script_url,
            metadata={
                "resolver": "highmark_hmhs_script",
                "region": parsed_target.get("region"),
                "raw_path": parsed_target.get("raw_path"),
                "rendered_path": parsed_target.get("rendered_path"),
            },
        )
        for parsed_target in parsed_targets
    ]


def _label_from_index_name(name: str) -> str:
    label = re.sub(r"^\d{4}-\d{2}-\d{2}_", "", str(name or ""))
    label = re.sub(r"_index\.json(?:\?.*)?$", "", label, flags=re.I)
    label = label.replace("_", " ").replace("-", " ")
    return _clean_text(label).title()


def _parse_uhc_blob_listing(
    listing_payload: dict[str, Any],
) -> list[dict[str, Any]]:
    blobs = listing_payload.get("blobs") if isinstance(listing_payload, dict) else None
    if not isinstance(blobs, list):
        return []
    is_direct_body = discovery_override("_is_direct_mrf_body_url", _is_direct_mrf_body_url)
    blob_targets: list[dict[str, Any]] = []
    for blob in blobs:
        if not isinstance(blob, dict):
            continue
        name = str(blob.get("name") or "").strip()
        url = str(blob.get("downloadUrl") or "").strip()
        if not name or not url:
            continue
        lower_name = name.lower()
        has_direct_embedded_vision = (
            "uhc---embedded-vision_uhc-vision" in lower_name
            and is_direct_body(url)
            and _mrf_file_type_from_text(url, name) == "in-network"
        )
        if "_index.json" not in lower_name and not has_direct_embedded_vision:
            continue
        target_kind = "file_reference" if has_direct_embedded_vision else "toc_json"
        target_file_type = "in-network" if has_direct_embedded_vision else "table-of-contents"
        blob_targets.append(
            {
                "url": url,
                "label": ("UHC Vision" if has_direct_embedded_vision else _label_from_index_name(name)),
                "name": name,
                "size": _as_int(blob.get("size")),
                "target_kind": target_kind,
                "target_file_type": target_file_type,
                "container_format": _container_format(url),
            }
        )
    return blob_targets


def _uhc_blob_targets_matching_query(targets: list[dict[str, Any]], query: str | None) -> list[dict[str, Any]]:
    if not _clean_text(query):
        return targets
    return [
        target
        for target in targets
        if _is_search_value_query_match(
            (
                target.get("label"),
                target.get("name"),
                target.get("url"),
            ),
            query,
        )
    ]


async def _resolve_uhc_blob_listing(
    source_row: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    path_key = "optum_path_templates" if is_matching_host(url, "optum.com") else "path_templates"
    configured_paths = resolver.get(path_key)
    paths = [str(path) for path in configured_paths or () if str(path).strip()]
    target_query = _source_target_payer_query(source_row)
    max_targets = _as_int(resolver.get("max_targets"))
    fetch_json = discovery_override("_fetch_json", _fetch_json)
    crawl_targets: list[CrawlTarget] = []
    for path in paths:
        listing_url = urljoin(url, path)
        listing = await fetch_json(
            listing_url,
            max_bytes=int(resolver.get("max_bytes") or 64 * 1024 * 1024),
            session=session,
        )
        parsed_targets = _uhc_blob_targets_matching_query(_parse_uhc_blob_listing(listing), target_query)
        if max_targets and max_targets > 0:
            parsed_targets = parsed_targets[: max_targets - len(crawl_targets)]
        crawl_targets.extend(
            CrawlTarget(
                source=source_row,
                url=str(parsed_target["url"]),
                label=str(parsed_target.get("label") or source_row.get("display_name") or ""),
                resolved_from_url=listing_url,
                metadata={
                    "resolver": "uhc_blob_listing",
                    "blob_name": parsed_target.get("name"),
                    "blob_size": parsed_target.get("size"),
                    "target_kind": parsed_target.get("target_kind"),
                    "target_file_type": parsed_target.get("target_file_type"),
                    "container_format": parsed_target.get("container_format"),
                },
            )
            for parsed_target in parsed_targets
        )
        if max_targets and max_targets > 0 and len(crawl_targets) >= max_targets:
            break
    if not crawl_targets:
        suffix = f" matching target payer query {target_query!r}" if target_query else ""
        raise ValueError(f"no UHC blob index links found for {url}{suffix}")
    return crawl_targets


def _uhc_provider_mrf_collection_from_url(url: str | None) -> str:
    parts = [part.lower() for part in urlsplit(str(url or "")).path.strip("/").split("/") if part]
    if parts:
        if parts[0] in {"ifp", "cs"}:
            return parts[0]
        if len(parts) >= 4 and parts[:3] in (
            ["api", "files", "ui"],
            ["api", "stream", "ui"],
        ):
            collection = parts[3]
            if collection in {"ifp", "cs"}:
                return collection
    return "ifp"


def _uhc_provider_mrf_api_url(url: str | None) -> str:
    collection = _uhc_provider_mrf_collection_from_url(url)
    return f"https://providermrf.uhc.com/api/files/ui/{collection}/"


def _uhc_provider_mrf_stream_url(blob_path: Any) -> str | None:
    value = str(blob_path or "").strip().lstrip("/")
    if not value:
        return None
    return urljoin("https://providermrf.uhc.com/api/stream/", value)


def _uhc_provider_mrf_file_type(section: str) -> str | None:
    normalized = str(section or "").strip().lower()
    if normalized == "providers":
        return "provider-network"
    if normalized == "drugs":
        return "payer-drug"
    if normalized == "plans":
        return "plan-reference"
    return None


def _uhc_provider_mrf_label(name: str) -> str:
    label = re.sub(r"\.json(?:\.gz)?$", "", str(name or ""), flags=re.I)
    label = re.sub(r"^json[_-]", "", label, flags=re.I)
    label = label.replace("_", " ").replace("-", " ")
    return _clean_text(label).title()


def _uhc_provider_mrf_targets_from_payload(
    source_row: dict[str, Any],
    provider_file_payload: dict[str, Any],
    *,
    listing_url: str,
    resolver_type: str = "uhc_provider_mrf_files",
    max_targets: int | None = None,
) -> list[CrawlTarget]:
    crawl_targets: list[CrawlTarget] = []
    for section in ("providers", "drugs", "plans"):
        file_type = _uhc_provider_mrf_file_type(section)
        entries = provider_file_payload.get(section) if isinstance(provider_file_payload, dict) else None
        if not isinstance(entries, list) or not file_type:
            continue
        sorted_entries = sorted(
            (entry for entry in entries if isinstance(entry, dict)),
            key=lambda entry: str(entry.get("date") or ""),
            reverse=True,
        )
        for entry in sorted_entries:
            name = str(entry.get("name") or "").strip()
            if not name or name.lower() in {section, "filename"} or name.lower().endswith(".trig"):
                continue
            target_url = (
                str(entry.get("url") or "").strip() or _uhc_provider_mrf_stream_url(entry.get("blobPath")) or ""
            )
            if not target_url:
                continue
            crawl_targets.append(
                CrawlTarget(
                    source=source_row,
                    url=target_url,
                    label=_uhc_provider_mrf_label(name),
                    resolved_from_url=listing_url,
                    metadata={
                        "resolver": resolver_type,
                        "target_kind": "file_reference",
                        "target_file_type": file_type,
                        "container_format": _container_format(target_url),
                        "source_format": _container_format(target_url) or "json",
                        "uhc_provider_section": section,
                        "uhc_provider_file_name": name,
                        "uhc_provider_blob_path": entry.get("blobPath"),
                        "uhc_provider_file_date": entry.get("date"),
                        "uhc_provider_external": bool(entry.get("isExternal")),
                    },
                )
            )
            if max_targets and len(crawl_targets) >= max_targets:
                return crawl_targets
    return crawl_targets


async def _uhc_provider_crawl_targets(
    source_row: dict[str, Any],
    url: str,
    session: aiohttp.ClientSession,
    resolver_by_key: dict[str, Any],
) -> list[CrawlTarget]:
    listing_url = _uhc_provider_mrf_api_url(url)
    listing = await discovery_override("_fetch_json", _fetch_json)(
        listing_url,
        max_bytes=int(resolver_by_key.get("max_bytes") or 10 * 1024 * 1024),
        session=session,
    )
    crawl_targets = _uhc_provider_mrf_targets_from_payload(
        source_row,
        listing,
        listing_url=listing_url,
        resolver_type="uhc_provider_mrf_files",
        max_targets=_as_int(resolver_by_key.get("max_targets")),
    )
    if not crawl_targets:
        raise ValueError(f"no UHC provider MRF files found for {url}")
    return crawl_targets
