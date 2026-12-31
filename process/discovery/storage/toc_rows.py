# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Table-of-contents, metadata-text, and crawl-target plan/file row builders."""

from __future__ import annotations

import datetime as dt
from typing import Any

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.http.session import _is_signed
from process.discovery.models import (
    MAX_TOC_BYTES_DEFAULT,
    CrawlTarget,
    _canonical_or_none,
    _clean_text,
    _first_http_url,
    _id,
    _metadata_plan_info,
    _parse_size_bytes,
    _truncate_text,
    _utc_now,
)
from process.discovery.platform_classifier import _container_format, _is_direct_mrf_body_url
from process.discovery.resolvers.healthsparq import _healthsparq_rows_from_metadata, _is_plan_info_query_match
from process.discovery.resolvers.viva_magnacare_asr import _crawl_target_context_metadata
from process.discovery.sources.master_list import _file_benefit_metadata
from process.mrf_discovery_toc_crawl import toc_rows_from_entries
from process.ptg_parts.source_jobs import parse_toc_catalog_entries


def _toc_plan_row(source_row_dict: dict[str, Any], entry: Any, plan: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Build one normalized plan row from a parsed table-of-contents entry."""
    plan_id = str(plan.get("plan_id") or "").strip()
    plan_name = plan.get("plan_name")
    market_type = plan.get("plan_market_type")
    plan_row_id = _id(
        "mrfplan",
        {
            "source": source_row_dict["source_id"],
            "plan_id": plan_id,
            "plan_name": plan_name,
            "market_type": market_type,
        },
    )
    utc_now = discovery_override("_utc_now", _utc_now)
    return plan_row_id, {
        "mrf_plan_id": plan_row_id,
        "payer_id": source_row_dict.get("payer_id"),
        "source_id": source_row_dict["source_id"],
        "plan_id": plan_id or None,
        "plan_id_type": plan.get("plan_id_type"),
        "plan_name": plan_name,
        "market_type": market_type,
        "reporting_entity_name": entry.reporting_entity_name,
        "reporting_entity_type": entry.reporting_entity_type,
        "metadata_json": {"raw_plan": plan},
        "first_seen_at": utc_now(),
        "last_seen_at": utc_now(),
    }


def _toc_file_row(
    source_row_dict: dict[str, Any],
    entry: Any,
    plan_info: list[dict[str, Any]],
    *,
    schema_version: str | None,
) -> dict[str, Any]:
    """Build one normalized file row from a parsed table-of-contents entry."""
    file_row_id = _id(
        "mrffile",
        {
            "source": source_row_dict["source_id"],
            "type": entry.source_type,
            "url": entry.canonical_url,
        },
    )
    utc_now = discovery_override("_utc_now", _utc_now)
    return {
        "mrf_file_id": file_row_id,
        "payer_id": source_row_dict.get("payer_id"),
        "source_id": source_row_dict["source_id"],
        "file_type": entry.source_type,
        "url": entry.original_url,
        "canonical_url": entry.canonical_url,
        "from_index_url": entry.from_index_url,
        "description": entry.description,
        "network_name": entry.description,
        "plan_ids": [plan.get("plan_id") for plan in plan_info if plan.get("plan_id")],
        "plan_names": [plan.get("plan_name") for plan in plan_info if plan.get("plan_name")],
        "market_types": sorted({market_type for plan in plan_info if (market_type := plan.get("plan_market_type"))}),
        "is_signed_url": _is_signed(entry.original_url),
        "size_bytes": None,
        "schema_version": schema_version,
        "metadata_json": {
            "container_format": _container_format(entry.original_url),
            **_file_benefit_metadata(
                source_row_dict,
                entry.original_url,
                entry.description,
                entry.reporting_entity_name,
            ),
            "domain": entry.domain,
            "reporting_entity_name": entry.reporting_entity_name,
            "plan_info": plan_info,
        },
        "first_seen_at": utc_now(),
        "last_seen_at": utc_now(),
    }


def _toc_rows_from_content(
    source_row_dict: dict[str, Any],
    url: str,
    toc: dict[str, Any],
    *,
    filter_to_target_query: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Convert TOC content into plan and file rows."""
    if isinstance(toc.get("files"), list):
        return discovery_override("_healthsparq_rows_from_metadata", _healthsparq_rows_from_metadata)(
            source_row_dict, url, toc
        )
    target_queries = discovery_attr("_source_payer_query_candidates")(source_row_dict)
    is_plan_match = discovery_override("_is_plan_info_query_match", _is_plan_info_query_match)
    predicate = None
    if filter_to_target_query and target_queries:
        predicate = lambda plan: is_plan_match(plan, target_queries)
    parse_entries = discovery_override("parse_toc_catalog_entries", parse_toc_catalog_entries)
    entries = (
        parse_entries(toc, str(url)) if predicate is None else parse_entries(toc, str(url), plan_predicate=predicate)
    )
    return discovery_override("toc_rows_from_entries", toc_rows_from_entries)(
        source_row_dict,
        entries,
        _truncate_text(toc.get("version"), 32),
        filter_to_target_query=filter_to_target_query,
    )


def _metadata_text_file_type(value: Any) -> str:
    text = str(value or "").strip().lower().replace("_", "-")
    if "allowed" in text:
        return "allowed-amounts"
    if "in-network" in text or "in network" in text:
        return "in-network"
    if "toc" in text or "table" in text:
        return "table-of-contents"
    return text or "unknown"


def _metadata_text_fields(line: str) -> dict[str, str]:
    text_by_field: dict[str, str] = {}
    for cell in line.split("|"):
        if ":" not in cell:
            continue
        key, value = cell.split(":", 1)
        key = _clean_text(key).lower()
        if key:
            text_by_field[key] = _clean_text(value)
    return text_by_field


def _metadata_text_plan_row(
    source_row_dict: dict[str, Any],
    url: str,
    line: str,
    fields_by_name: dict[str, str],
    now: dt.datetime,
) -> tuple[str, dict[str, Any]] | None:
    """Build one optional plan row from parsed text metadata."""
    plan_name = fields_by_name.get("plan name")
    sponsor_ein = fields_by_name.get("sponsor ein") or fields_by_name.get("ein")
    if not sponsor_ein and not plan_name:
        return None
    plan_row_id = _id(
        "mrfplan",
        {
            "source": source_row_dict["source_id"],
            "plan_id": sponsor_ein,
            "plan_name": plan_name,
            "metadata_url": url,
        },
    )
    return plan_row_id, {
        "mrf_plan_id": plan_row_id,
        "payer_id": source_row_dict.get("payer_id"),
        "source_id": source_row_dict["source_id"],
        "plan_id": sponsor_ein or None,
        "plan_id_type": "ein" if sponsor_ein else None,
        "plan_name": plan_name,
        "market_type": None,
        "reporting_entity_name": source_row_dict.get("display_name"),
        "reporting_entity_type": "third_party_administrator",
        "metadata_json": {"raw_line": line, "metadata_url": url},
        "first_seen_at": now,
        "last_seen_at": now,
    }


def _metadata_text_file_row(
    source_row_dict: dict[str, Any],
    url: str,
    line: str,
    file_url: str,
    fields_by_name: dict[str, str],
    now: dt.datetime,
) -> tuple[str, dict[str, Any]]:
    """Build one file row from parsed text metadata."""
    file_type = _metadata_text_file_type(fields_by_name.get("file scope") or fields_by_name.get("scope"))
    plan_name = fields_by_name.get("plan name")
    sponsor_ein = fields_by_name.get("sponsor ein") or fields_by_name.get("ein")
    canonical_url = discovery_override("_canonical_or_none", _canonical_or_none)(file_url) or file_url
    file_row_id = _id(
        "mrffile",
        {
            "source": source_row_dict["source_id"],
            "type": file_type,
            "url": canonical_url,
        },
    )
    return file_row_id, {
        "mrf_file_id": file_row_id,
        "payer_id": source_row_dict.get("payer_id"),
        "source_id": source_row_dict["source_id"],
        "file_type": file_type,
        "url": file_url,
        "canonical_url": canonical_url,
        "from_index_url": url,
        "description": plan_name,
        "network_name": plan_name,
        "plan_ids": [sponsor_ein] if sponsor_ein else [],
        "plan_names": [plan_name] if plan_name else [],
        "market_types": [],
        "is_signed_url": _is_signed(file_url),
        "size_bytes": None,
        "schema_version": None,
        "metadata_json": {
            "resolver": "html_metadata_text",
            "container_format": _container_format(file_url),
            **_file_benefit_metadata(source_row_dict, file_url, plan_name, line),
            "metadata_fields": fields_by_name,
            "metadata_url": url,
        },
        "first_seen_at": now,
        "last_seen_at": now,
    }


def _metadata_text_rows_from_content(
    source_row_dict: dict[str, Any], url: str, text: str
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse text metadata into normalized plan and file rows."""
    now = discovery_override("_utc_now", _utc_now)()
    is_direct_body = discovery_override("_is_direct_mrf_body_url", _is_direct_mrf_body_url)
    plan_rows_by_id: dict[str, dict[str, Any]] = {}
    file_rows_by_id: dict[str, dict[str, Any]] = {}
    for line in (text or "").splitlines():
        file_url = _first_http_url(line)
        if not file_url or not is_direct_body(file_url):
            continue
        fields_by_name = _metadata_text_fields(line)
        plan_row = _metadata_text_plan_row(
            source_row_dict,
            url,
            line,
            fields_by_name,
            now,
        )
        if plan_row is not None:
            plan_row_id, plan_row_by_field = plan_row
            plan_rows_by_id[plan_row_id] = plan_row_by_field
        file_row_id, file_row_by_field = _metadata_text_file_row(
            source_row_dict,
            url,
            line,
            file_url,
            fields_by_name,
            now,
        )
        file_rows_by_id[file_row_id] = file_row_by_field
    return list(plan_rows_by_id.values()), list(file_rows_by_id.values())


def _plan_rows_from_target_metadata(crawl_target: CrawlTarget) -> list[dict[str, Any]]:
    source_row = crawl_target.source
    metadata = dict(crawl_target.metadata or {})
    context_metadata = discovery_override("_crawl_target_context_metadata", _crawl_target_context_metadata)(
        crawl_target
    )
    plan_rows_by_id: dict[str, dict[str, Any]] = {}
    now = discovery_override("_utc_now", _utc_now)()
    for plan in _metadata_plan_info(metadata):
        plan_id = str(plan.get("plan_id") or "").strip()
        plan_name = (
            plan.get("plan_name") or plan.get("plan_sponsor_name") or plan.get("issuer_name") or crawl_target.label
        )
        market_type = plan.get("plan_market_type")
        row_id = _id(
            "mrfplan",
            {
                "source": source_row["source_id"],
                "plan_id": plan_id,
                "plan_name": plan_name,
                "market_type": market_type,
                "target_url": crawl_target.url,
            },
        )
        plan_rows_by_id[row_id] = {
            "mrf_plan_id": row_id,
            "payer_id": source_row.get("payer_id"),
            "source_id": source_row["source_id"],
            "plan_id": plan_id or None,
            "plan_id_type": plan.get("plan_id_type"),
            "plan_name": plan_name,
            "market_type": market_type,
            "reporting_entity_name": metadata.get("reporting_entity_name") or source_row.get("display_name"),
            "reporting_entity_type": metadata.get("reporting_entity_type") or "third_party_administrator",
            "metadata_json": {
                "raw_plan": plan,
                "resolver": metadata.get("resolver"),
                "target_url": crawl_target.url,
                "resolved_from_url": crawl_target.resolved_from_url,
                **context_metadata,
            },
            "first_seen_at": now,
            "last_seen_at": now,
        }
    return list(plan_rows_by_id.values())


def _target_fetch_max_bytes(target: CrawlTarget, default: int) -> int:
    metadata = target.metadata or {}
    for key in ("target_max_bytes", "max_bytes", "toc_max_bytes"):
        parsed = _parse_size_bytes(metadata.get(key))
        if parsed:
            return parsed
    return int(default or discovery_override("MAX_TOC_BYTES_DEFAULT", MAX_TOC_BYTES_DEFAULT))


def _toc_target_plan_fields(
    target_metadata_by_field: dict[str, Any],
) -> dict[str, list[Any]]:
    """Build normalized plan fields for a persisted TOC target row."""
    plan_info = _metadata_plan_info(target_metadata_by_field)
    return {
        "plan_ids": [plan_id for plan in plan_info if (plan_id := plan.get("plan_id"))],
        "plan_names": [plan_name for plan in plan_info if (plan_name := plan.get("plan_name"))],
        "market_types": sorted({market_type for plan in plan_info if (market_type := plan.get("plan_market_type"))}),
    }


def _toc_target_file_row(crawl_target: CrawlTarget) -> dict[str, Any]:
    """Convert a crawl target into a persisted TOC file row."""
    now = discovery_override("_utc_now", _utc_now)()
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    source_row = crawl_target.source
    target_metadata_by_field = {
        key: metadata_value
        for key, metadata_value in dict(crawl_target.metadata or {}).items()
        if metadata_value not in (None, "")
    }
    context_metadata = discovery_override("_crawl_target_context_metadata", _crawl_target_context_metadata)(
        crawl_target
    )
    file_type = str(target_metadata_by_field.get("target_file_type") or "table-of-contents")
    size_bytes = (
        _parse_size_bytes(target_metadata_by_field.get("blob_size"))
        or _parse_size_bytes(target_metadata_by_field.get("size_bytes"))
        or _parse_size_bytes(target_metadata_by_field.get("content_length"))
    )
    return {
        "mrf_file_id": _id(
            "mrffile",
            {
                "source": source_row["source_id"],
                "type": file_type,
                "url": canonical_or_none(crawl_target.url),
            },
        ),
        "payer_id": source_row.get("payer_id"),
        "source_id": source_row["source_id"],
        "file_type": file_type,
        "url": crawl_target.url,
        "canonical_url": canonical_or_none(crawl_target.url),
        "from_index_url": crawl_target.resolved_from_url,
        "description": crawl_target.label,
        "network_name": crawl_target.label,
        **_toc_target_plan_fields(target_metadata_by_field),
        "is_signed_url": _is_signed(crawl_target.url),
        "size_bytes": size_bytes,
        "etag": target_metadata_by_field.get("etag"),
        "last_modified": target_metadata_by_field.get("last_modified"),
        "schema_version": None,
        "metadata_json": {
            "container_format": target_metadata_by_field.get("container_format") or _container_format(crawl_target.url),
            "resolved_from_url": crawl_target.resolved_from_url,
            "target_label": crawl_target.label,
            **target_metadata_by_field,
            **context_metadata,
            **_file_benefit_metadata(
                source_row,
                crawl_target.url,
                crawl_target.label,
                crawl_target.resolved_from_url,
            ),
        },
        "first_seen_at": now,
        "last_seen_at": now,
    }
