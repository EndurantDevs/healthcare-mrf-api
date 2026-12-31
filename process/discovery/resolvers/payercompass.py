# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PayerCompass MRF API and ZIP index discovery resolver."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlencode, urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_logger
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _mrf_file_plan_label,
    _parse_size_bytes,
)
from process.discovery.platform_classifier import _container_format, _mrf_file_type_from_text
from process.mrf_toc_spool import IncompleteToc


def _payercompass_file_type(frame: dict[str, Any], label: str | None = None) -> str:
    file_type = _as_int(frame.get("fileType"))
    if file_type in {1}:
        return "in-network"
    if file_type == 2:
        return "allowed-amounts"
    inferred = _mrf_file_type_from_text(label or "", label or "")
    return inferred or "in-network"


def _payercompass_download_url(base_url: str, resolver: dict[str, Any], file_id: str) -> str:
    download_path = str(resolver.get("download_path") or "/api/File/Download")
    download_url = urljoin(base_url, download_path)
    return f"{download_url}?{urlencode({'Id': file_id})}"


_PAYERCOMPASS_FILE_ID_KEYS = (
    "id",
    "fileId",
    "fileID",
    "file_id",
    "downloadId",
    "downloadID",
    "download_id",
    "guid",
    "fileGuid",
    "fileGUID",
)


_PAYERCOMPASS_FILE_NAME_KEYS = (
    "name",
    "fileName",
    "filename",
    "file_name",
    "displayName",
    "display_name",
    "label",
)


_PAYERCOMPASS_FILE_SIZE_KEYS = (
    "size",
    "fileSize",
    "file_size",
    "sizeBytes",
    "size_bytes",
    "contentLength",
    "content_length",
)


def _payercompass_value(item: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        value = item.get(key)
        if value not in (None, ""):
            return value
    return None


def _payercompass_target_for_file(
    source_row_dict: dict[str, Any],
    *,
    base_url: str,
    resolver: dict[str, Any],
    frame: dict[str, Any],
    file_item: dict[str, Any],
) -> CrawlTarget | None:
    file_id = str(_payercompass_value(file_item, _PAYERCOMPASS_FILE_ID_KEYS) or frame.get("id") or "").strip()
    if not file_id:
        return None
    file_name = str(
        _payercompass_value(file_item, _PAYERCOMPASS_FILE_NAME_KEYS) or frame.get("name") or file_id
    ).strip()
    file_type = _payercompass_file_type(frame, file_name)
    size_bytes = _parse_size_bytes(_payercompass_value(file_item, _PAYERCOMPASS_FILE_SIZE_KEYS))
    metadata = {
        "resolver": "payercompass_mrf",
        "target_kind": "file_reference",
        "target_file_type": file_type,
        "container_format": _container_format(file_name),
        "payercompass_file_id": file_id,
        "payercompass_file_name": file_name,
        "payercompass_timeframe_id": frame.get("id"),
        "payercompass_timeframe_name": frame.get("name"),
        "size_bytes": size_bytes,
    }
    return CrawlTarget(
        source=source_row_dict,
        url=_payercompass_download_url(base_url, resolver, file_id),
        label=_mrf_file_plan_label(file_name) or file_name,
        resolved_from_url=base_url,
        metadata={
            key: metadata_value for key, metadata_value in metadata.items() if metadata_value not in (None, "", [])
        },
    )


def _payercompass_file_list_items(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if not isinstance(payload, dict):
        return []
    if _payercompass_value(payload, _PAYERCOMPASS_FILE_ID_KEYS):
        return [payload]
    for key in (
        "files",
        "fileList",
        "file_list",
        "items",
        "data",
        "results",
        "result",
        "value",
    ):
        items = _payercompass_file_list_items(payload.get(key))
        if items:
            return items
    return []


def _payercompass_as_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, dict):
        return [value]
    return []


def _payercompass_file_name_from_value(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    parsed = urlsplit(text)
    if parsed.query:
        query = parse_qs(parsed.query)
        for key, values in query.items():
            if key.lower() not in {"id", "name", "file", "filename"}:
                continue
            for raw in values:
                candidate = unquote(str(raw or "")).strip()
                if candidate:
                    return candidate
    path_name = unquote(Path(parsed.path or text).name).strip()
    return path_name or text


def _payercompass_file_match_keys(*values: Any) -> set[str]:
    keys: set[str] = set()
    for value in values:
        for candidate in (value, _payercompass_file_name_from_value(value)):
            text = unquote(str(candidate or "")).strip()
            if not text:
                continue
            lower = text.lower()
            keys.add(lower)
            path_name = unquote(Path(urlsplit(text).path or text).name).strip().lower()
            if path_name:
                keys.add(path_name)
            for suffix in (".zip", ".gz"):
                if lower.endswith(suffix):
                    keys.add(lower[: -len(suffix)])
                if path_name.endswith(suffix):
                    keys.add(path_name[: -len(suffix)])
            for uuid_match in re.findall(
                r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
                lower,
                flags=re.I,
            ):
                keys.add(uuid_match.lower())
    return {key for key in keys if key}


def _payercompass_normalized_plan_info(plan: dict[str, Any]) -> dict[str, Any] | None:
    plan_id = _clean_text(plan.get("plan_id") or plan.get("planId"))
    plan_name = _clean_text(plan.get("plan_name") or plan.get("planName"))
    sponsor_name = _clean_text(
        plan.get("plan_sponsor_name")
        or plan.get("plan_sponser_name")
        or plan.get("sponsor_name")
        or plan.get("company_name")
        or plan.get("planSponsorName")
    )
    issuer_name = _clean_text(plan.get("issuer_name") or plan.get("issuerName"))
    if not any((plan_id, plan_name, sponsor_name, issuer_name)):
        return None
    normalized_plan_by_field = {
        "plan_id": plan_id or None,
        "plan_id_type": _clean_text(plan.get("plan_id_type") or plan.get("planIdType")) or None,
        "plan_market_type": _clean_text(
            plan.get("plan_market_type") or plan.get("planMarketType") or plan.get("market_type")
        )
        or "group",
        "plan_name": plan_name or None,
    }
    if sponsor_name:
        normalized_plan_by_field["plan_sponsor_name"] = sponsor_name
    if issuer_name:
        normalized_plan_by_field["issuer_name"] = issuer_name
    return normalized_plan_by_field


def _payercompass_plan_key(plan: dict[str, Any]) -> tuple[str, str, str, str, str]:
    return (
        str(plan.get("plan_id") or ""),
        str(plan.get("plan_id_type") or ""),
        str(plan.get("plan_market_type") or ""),
        str(plan.get("plan_name") or ""),
        str(plan.get("plan_sponsor_name") or plan.get("issuer_name") or ""),
    )


def _payercompass_add_plan_info(
    index: dict[str, list[dict[str, Any]]],
    key: str,
    plans: list[dict[str, Any]],
) -> None:
    if not key:
        return
    existing = index.setdefault(key, [])
    seen_plans = {_payercompass_plan_key(plan) for plan in existing}
    for plan in plans:
        plan_key = _payercompass_plan_key(plan)
        if plan_key in seen_plans:
            continue
        existing.append(plan)
        seen_plans.add(plan_key)


def _payercompass_plan_info_by_file_key(
    toc: dict[str, Any],
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str | None]]:
    plan_info_by_key: dict[str, list[dict[str, Any]]] = {}
    toc_metadata_by_field = {
        "reporting_entity_name": _clean_text(toc.get("reporting_entity_name")),
        "reporting_entity_type": _clean_text(toc.get("reporting_entity_type")),
    }
    for structure in _payercompass_as_list(toc.get("reporting_structure")):
        if not isinstance(structure, dict):
            continue
        plans = [
            normalized
            for raw_plan in _payercompass_as_list(structure.get("reporting_plans"))
            if isinstance(raw_plan, dict)
            for normalized in [_payercompass_normalized_plan_info(raw_plan)]
            if normalized
        ]
        if not plans:
            continue
        for file_entry in _payercompass_as_list(structure.get("in_network_files")):
            if not isinstance(file_entry, dict):
                continue
            keys = _payercompass_file_match_keys(file_entry.get("location"), file_entry.get("description"))
            for key in keys:
                _payercompass_add_plan_info(plan_info_by_key, key, plans)
    return plan_info_by_key, toc_metadata_by_field


def _is_payercompass_index_target(target: CrawlTarget) -> bool:
    metadata = target.metadata or {}
    file_name = str(metadata.get("payercompass_file_name") or target.label or "")
    normalized = file_name.lower()
    return (
        "index" in normalized and ".json" in normalized and str(metadata.get("container_format") or "").lower() == "zip"
    )


def _payercompass_target_match_keys(target: CrawlTarget) -> set[str]:
    metadata = target.metadata or {}
    return _payercompass_file_match_keys(
        target.url,
        target.label,
        metadata.get("payercompass_file_id"),
        metadata.get("payercompass_file_name"),
    )


async def _payercompass_plan_index(
    crawl_targets: list[CrawlTarget],
    *,
    index_fetch_max_bytes: int,
    session: aiohttp.ClientSession,
) -> tuple[
    dict[str, list[dict[str, Any]]],
    dict[str, str | None],
]:
    """Collect PayerCompass plan and TOC metadata indexes."""
    plan_info_by_key: dict[str, list[dict[str, Any]]] = {}
    toc_metadata_by_field: dict[str, str | None] = {}
    for crawl_target in crawl_targets:
        if not _is_payercompass_index_target(crawl_target):
            continue
        size_bytes = _parse_size_bytes((crawl_target.metadata or {}).get("size_bytes"))
        if size_bytes and size_bytes > index_fetch_max_bytes:
            continue
        try:
            toc_values = await discovery_attr("_fetch_zip_json_values")(
                crawl_target.url,
                max_bytes=index_fetch_max_bytes,
                session=session,
            )
        except IncompleteToc:
            raise
        except Exception as exc:
            discovery_logger().debug("failed to fetch PayerCompass index %s: %s", crawl_target.url, exc)
            continue
        for _member_name, toc in toc_values:
            if not isinstance(toc, dict):
                continue
            member_index, member_metadata = _payercompass_plan_info_by_file_key(toc)
            for key, plans in member_index.items():
                _payercompass_add_plan_info(plan_info_by_key, key, plans)
            for metadata_key, metadata_value in member_metadata.items():
                if metadata_value and not toc_metadata_by_field.get(metadata_key):
                    toc_metadata_by_field[metadata_key] = metadata_value
    return plan_info_by_key, toc_metadata_by_field


async def _enrich_payercompass_target_plan_info(
    crawl_targets: list[CrawlTarget],
    *,
    resolver: dict[str, Any],
    max_bytes: int,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Add index plan metadata to PayerCompass crawl targets."""
    index_fetch_max_bytes = (
        _as_int(resolver.get("index_max_bytes")) or _as_int(resolver.get("max_index_bytes")) or max_bytes
    )
    plan_info_by_key, toc_metadata_by_field = await _payercompass_plan_index(
        crawl_targets,
        index_fetch_max_bytes=index_fetch_max_bytes,
        session=session,
    )
    if not plan_info_by_key:
        return crawl_targets
    for crawl_target in crawl_targets:
        metadata = crawl_target.metadata or {}
        if metadata.get("target_file_type") != "in-network":
            continue
        if metadata.get("plan_info"):
            continue
        matched_plans: list[dict[str, Any]] = []
        seen_plan_keys: set[tuple[str, str, str, str, str]] = set()
        for key in _payercompass_target_match_keys(crawl_target):
            for plan in plan_info_by_key.get(key) or []:
                plan_key = _payercompass_plan_key(plan)
                if plan_key in seen_plan_keys:
                    continue
                matched_plans.append(plan)
                seen_plan_keys.add(plan_key)
        if not matched_plans:
            continue
        metadata["plan_info"] = matched_plans
        metadata["payercompass_plan_info_source"] = "index_toc"
        for metadata_key, metadata_value in toc_metadata_by_field.items():
            if metadata_value and not metadata.get(metadata_key):
                metadata[metadata_key] = metadata_value
    return crawl_targets


def _payercompass_targets_from_structure(
    source_row_dict: dict[str, Any],
    *,
    base_url: str,
    resolver: dict[str, Any],
    structure: dict[str, Any],
    file_lists: dict[str, list[dict[str, Any]]],
) -> list[CrawlTarget]:
    mrf_config = structure.get("mrfConfig") if isinstance(structure, dict) else None
    frames = (mrf_config or {}).get("timeFrames") if isinstance(mrf_config, dict) else []
    if not isinstance(frames, list):
        return []
    crawl_targets: list[CrawlTarget] = []
    max_timeframes = _as_int(resolver.get("max_timeframes")) or len(frames)
    for frame in frames[:max_timeframes]:
        if not isinstance(frame, dict):
            continue
        timeframe_id = str(frame.get("id") or "").strip()
        if not timeframe_id:
            continue
        file_entries = file_lists.get(timeframe_id) or []
        if not file_entries and (_as_int(frame.get("fileCount")) or 0) in {1}:
            file_entries = [{"id": timeframe_id, "name": str(frame.get("name") or timeframe_id)}]
        for file_item in file_entries:
            if not isinstance(file_item, dict):
                continue
            crawl_target = _payercompass_target_for_file(
                source_row_dict,
                base_url=base_url,
                resolver=resolver,
                frame=frame,
                file_item=file_item,
            )
            if crawl_target:
                crawl_targets.append(crawl_target)
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    return crawl_targets


async def _resolve_payercompass_mrf(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    structure_path = str(resolver.get("structure_path") or "/api/Home/GetStructureInfo")
    file_list_path = str(resolver.get("file_list_path") or "/api/File/List")
    structure_url = urljoin(url, structure_path)
    file_list_url = urljoin(url, file_list_path)
    max_bytes = int(resolver.get("max_bytes") or 10 * 1024 * 1024)
    structure = await discovery_attr("_post_json")(structure_url, {}, max_bytes=max_bytes, session=session)
    mrf_config = structure.get("mrfConfig") if isinstance(structure, dict) else None
    frames = (mrf_config or {}).get("timeFrames") if isinstance(mrf_config, dict) else []
    if not isinstance(frames, list):
        frames = []
    max_timeframes = _as_int(resolver.get("max_timeframes")) or len(frames)
    files_by_timeframe: dict[str, list[dict[str, Any]]] = {}
    for frame in frames[:max_timeframes]:
        if not isinstance(frame, dict):
            continue
        timeframe_id = str(frame.get("id") or "").strip()
        if not timeframe_id:
            continue
        file_list_payload = await discovery_attr("_post_json_value")(
            file_list_url,
            {"timeFrameId": timeframe_id},
            max_bytes=max_bytes,
            session=session,
        )
        files_by_timeframe[timeframe_id] = _payercompass_file_list_items(file_list_payload)
    crawl_targets = _payercompass_targets_from_structure(
        source_row_dict,
        base_url=url,
        resolver=resolver,
        structure=structure,
        file_lists=files_by_timeframe,
    )
    crawl_targets = await _enrich_payercompass_target_plan_info(
        crawl_targets,
        resolver=resolver,
        max_bytes=max_bytes,
        session=session,
    )
    if not crawl_targets:
        raise ValueError(f"no PayerCompass MRF files found for {url}")
    return crawl_targets
