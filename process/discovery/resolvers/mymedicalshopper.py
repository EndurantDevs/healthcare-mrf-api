# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""MyMedicalShopper / Talon DDP websocket MRF discovery resolver."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from process.discovery.compat import discovery_override
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _slug_label,
    _source_target_payer_query,
)
from process.discovery.resolvers.mymedicalshopper_ddp import _mymedicalshopper_ddp_call as _mymedicalshopper_ddp_call
from process.discovery.resolvers.mymedicalshopper_ddp import (
    _mymedicalshopper_ddp_connect as _mymedicalshopper_ddp_connect,
)
from process.discovery.resolvers.mymedicalshopper_ddp import _mymedicalshopper_ddp_recv as _mymedicalshopper_ddp_recv
from process.discovery.resolvers.mymedicalshopper_ddp import _mymedicalshopper_ddp_send as _mymedicalshopper_ddp_send
from process.discovery.resolvers.mymedicalshopper_ddp import (
    _mymedicalshopper_ddp_subscribe_collect as _mymedicalshopper_ddp_subscribe_collect,
)
from process.discovery.resolvers.mymedicalshopper_ddp import (
    _mymedicalshopper_sockjs_messages as _mymedicalshopper_sockjs_messages,
)
from process.discovery.resolvers.mymedicalshopper_ddp import (
    _mymedicalshopper_sockjs_ws_url as _mymedicalshopper_sockjs_ws_url,
)
from process.discovery.target_filtering import _is_search_value_query_match, _query_match_tokens


def _mymedicalshopper_entity_slug_from_url(url: str | None) -> str | None:
    parts = [part for part in urlsplit(str(url or "")).path.strip("/").split("/") if part]
    if len(parts) >= 2 and parts[0].lower() == "mrf-search":
        return parts[1]
    return None


def _mymedicalshopper_employer_slug_from_url(url: str | None) -> str | None:
    parts = [part for part in urlsplit(str(url or "")).path.strip("/").split("/") if part]
    if len(parts) >= 2 and parts[0].lower() == "mrf":
        return parts[1]
    return None


def _mymedicalshopper_group_id_from_employer_slug(slug: str | None) -> str | None:
    parts = [part for part in re.split(r"[-_]+", str(slug or "").strip()) if part]
    if parts:
        suffix = parts[-1].lower()
        if re.fullmatch(r"\d+", suffix):
            return suffix
        if re.fullmatch(r"[a-z]{1,8}\d{3,}", suffix):
            return suffix
    return None


def _mymedicalshopper_tpa_slug_from_employer_slug(slug: str | None) -> str | None:
    parts = [part for part in re.split(r"[-_]+", str(slug or "").strip()) if part]
    if len(parts) >= 2 and re.fullmatch(r"\d+", parts[-1]):
        return parts[-2]
    return None


def _mymedicalshopper_employer_selector(entity_slug: str, *, all_employers_searchable: bool) -> dict[str, Any]:
    selector_by_field: dict[str, Any] = {
        "tpaSlug": entity_slug,
        "status": "Enabled",
    }
    if not all_employers_searchable:
        selector_by_field["machineReadableFiles.makeMRFsSearchable"] = True
    return selector_by_field


def _mymedicalshopper_employer_search_pattern(query: str | None) -> str | None:
    clean_query = _clean_text(query).lower()
    if len(clean_query) < 3:
        return None
    tokens = _query_match_tokens(clean_query)
    if not tokens:
        return None
    return ".*".join(re.escape(token) for token in tokens)


def _mymedicalshopper_employer_search_selector(
    base_selector: dict[str, Any], query: str | None
) -> dict[str, Any] | None:
    pattern = _mymedicalshopper_employer_search_pattern(query)
    if not pattern:
        return None
    return {
        "$and": [
            dict(base_selector),
            {
                "$or": [
                    {"name": {"$regex": pattern, "$options": "i"}},
                    {"slug": {"$regex": pattern, "$options": "i"}},
                ]
            },
        ]
    }


def _mymedicalshopper_entity_employer_selectors(
    entity_slug: str,
    *,
    all_employers_searchable: bool,
    source: dict[str, Any] | None,
    resolver: dict[str, Any],
) -> list[dict[str, Any]]:
    base_selector = _mymedicalshopper_employer_selector(entity_slug, all_employers_searchable=all_employers_searchable)
    search_selector = _mymedicalshopper_employer_search_selector(
        base_selector, _source_target_payer_query(source or {})
    )
    if not search_selector:
        return [base_selector]
    selectors = [search_selector]
    if resolver.get("query_search_include_full_table"):
        selectors.append(base_selector)
    return selectors


def _mymedicalshopper_entity_config_from_messages(messages: list[dict[str, Any]], entity_slug: str) -> dict[str, Any]:
    for message in messages:
        if message.get("collection") != "thirdPartyAdministrators":
            continue
        raw_fields = message.get("fields")
        fields = raw_fields if isinstance(raw_fields, dict) else {}
        if str(fields.get("slug") or "").strip() == entity_slug:
            return dict(fields)
    return {}


def _mymedicalshopper_tpa_name_from_config(config: dict[str, Any], entity_slug: str | None) -> str | None:
    for key in (
        "name",
        "displayName",
        "display_name",
        "companyName",
        "company_name",
        "title",
    ):
        value = _clean_text(config.get(key))
        if value:
            return value
    return _slug_label(entity_slug)


def _mymedicalshopper_oid_value(value: Any) -> str:
    if isinstance(value, dict) and value.get("$type") == "oid":
        return str(value.get("$value") or "").strip()
    return str(value or "").strip()


def _mymedicalshopper_tabular_info_from_messages(
    messages: list[dict[str, Any]], table_id: str = "EntityMRFEmployers"
) -> dict[str, Any]:
    info_by_field: dict[str, Any] = {
        "ids": [],
        "records_total": 0,
        "records_filtered": 0,
    }
    for message in messages:
        if message.get("collection") != "tabular_records" or message.get("id") != table_id:
            continue
        raw_fields = message.get("fields")
        fields = raw_fields if isinstance(raw_fields, dict) else {}
        raw_ids = fields.get("ids")
        ids = raw_ids if isinstance(raw_ids, list) else []
        info_by_field["ids"] = ids
        info_by_field["records_total"] = _as_int(fields.get("recordsTotal")) or len(ids)
        info_by_field["records_filtered"] = _as_int(fields.get("recordsFiltered")) or info_by_field["records_total"]
    return info_by_field


def _mymedicalshopper_employer_docs_from_messages(
    messages: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    employer_by_slug: dict[str, dict[str, Any]] = {}
    for message in messages:
        if message.get("collection") != "employers" or message.get("msg") not in {
            "added",
            "changed",
        }:
            continue
        raw_fields = message.get("fields")
        fields = raw_fields if isinstance(raw_fields, dict) else {}
        slug = str(fields.get("slug") or "").strip()
        if not slug:
            continue
        employer_by_slug[slug] = {
            "_id": _mymedicalshopper_oid_value(message.get("id")),
            **fields,
        }
    return list(employer_by_slug.values())


def _mymedicalshopper_employer_search_values(employer: dict[str, Any]) -> list[Any]:
    return [
        employer.get("name"),
        employer.get("slug"),
        employer.get("groupId"),
        employer.get("group_id"),
        employer.get("ein"),
        employer.get("tpaName"),
        employer.get("tpa_name"),
    ]


def _has_mymedicalshopper_employer_query_match(employer: dict[str, Any], query: str | None) -> bool:
    return _is_search_value_query_match(_mymedicalshopper_employer_search_values(employer), query)


def _mymedicalshopper_query_fallback_max_employers(
    resolver: dict[str, Any],
    max_employers: int,
) -> int:
    configured = _as_int(resolver.get("query_search_fallback_max_employers"))
    fallback_max = configured if configured and configured > 0 else 500
    return max(1, min(max_employers, fallback_max))


@dataclass(frozen=True)
class _MmsEmployerQuery:
    entity_slug: str
    selector: dict[str, Any]
    selector_label: str
    fields: dict[str, int]
    page_size: int
    max_employers: int
    tpa_name: str | None
    timeout_seconds: float
    query_filter: str | None = None


@dataclass(frozen=True)
class _MmsEmployerDiscoveryContext:
    """Shared settings for one bounded MyMedicalShopper employer crawl."""

    entity_slug: str
    resolver: dict[str, Any]
    tpa_name: str | None
    target_query: str | None
    base_selector: dict[str, Any]
    search_selector: dict[str, Any] | None
    selectors: list[dict[str, Any]]
    fields: dict[str, int]
    page_size: int
    max_employers: int
    timeout_seconds: float


async def _mymedicalshopper_entity_employer_page(
    ws: aiohttp.ClientWebSocketResponse,
    employer_query: _MmsEmployerQuery,
    offset: int,
    batch_size: int,
) -> tuple[dict[str, Any], list[dict[str, Any]], int]:
    info_messages = await discovery_override(
        "_mymedicalshopper_ddp_subscribe_collect", _mymedicalshopper_ddp_subscribe_collect
    )(
        ws,
        name="tabular_getInfo",
        params=[
            "EntityMRFEmployers",
            employer_query.selector,
            [["name", "asc"]],
            offset,
            batch_size,
        ],
        sub_id=(f"mms-info-{employer_query.entity_slug}-{employer_query.selector_label}-{offset}"),
        timeout_seconds=employer_query.timeout_seconds,
    )
    table_info = _mymedicalshopper_tabular_info_from_messages(info_messages)
    employer_ids = [employer_id for employer_id in table_info.get("ids") or [] if employer_id]
    if not employer_ids:
        return table_info, [], 0
    doc_messages = await discovery_override(
        "_mymedicalshopper_ddp_subscribe_collect", _mymedicalshopper_ddp_subscribe_collect
    )(
        ws,
        name="entityMRFEmployers",
        params=["EntityMRFEmployers", employer_ids, employer_query.fields],
        sub_id=(f"mms-employers-{employer_query.entity_slug}-{employer_query.selector_label}-{offset}"),
        timeout_seconds=employer_query.timeout_seconds,
    )
    return (
        table_info,
        _mymedicalshopper_employer_docs_from_messages(doc_messages),
        len(employer_ids),
    )


async def _mymedicalshopper_entity_employers_for_query(
    ws: aiohttp.ClientWebSocketResponse,
    employer_query: _MmsEmployerQuery,
) -> dict[str, dict[str, Any]]:
    employers_by_slug: dict[str, dict[str, Any]] = {}
    offset = 0
    while offset < employer_query.max_employers and len(employers_by_slug) < employer_query.max_employers:
        batch_size = min(
            employer_query.page_size,
            employer_query.max_employers - len(employers_by_slug),
        )
        table_info, employer_docs, employer_id_count = await discovery_override(
            "_mymedicalshopper_entity_employer_page", _mymedicalshopper_entity_employer_page
        )(ws, employer_query, offset, batch_size)
        if not employer_docs:
            break
        for employer in employer_docs:
            if employer_query.query_filter and not _has_mymedicalshopper_employer_query_match(
                employer, employer_query.query_filter
            ):
                continue
            slug = str(employer.get("slug") or "").strip()
            if slug:
                employer_payload_dict = dict(employer)
                employer_payload_dict.setdefault("tpaSlug", employer_query.entity_slug)
                if employer_query.tpa_name:
                    employer_payload_dict.setdefault("tpaName", employer_query.tpa_name)
                employers_by_slug[slug] = employer_payload_dict
        offset += employer_id_count
        if offset >= (_as_int(table_info.get("records_filtered")) or employer_id_count):
            break
    return employers_by_slug


async def _mymedicalshopper_employer_discovery_context(
    ws: aiohttp.ClientWebSocketResponse,
    *,
    source_record: dict[str, Any] | None = None,
    entity_slug: str,
    resolver: dict[str, Any],
    timeout_seconds: float,
) -> _MmsEmployerDiscoveryContext:
    """Load bounded selector and paging settings for an entity employer crawl."""
    config_messages = await discovery_override(
        "_mymedicalshopper_ddp_subscribe_collect", _mymedicalshopper_ddp_subscribe_collect
    )(
        ws,
        name="entityMRFsConfig",
        params=[entity_slug],
        sub_id=f"mms-config-{entity_slug}",
        timeout_seconds=timeout_seconds,
    )
    config = _mymedicalshopper_entity_config_from_messages(config_messages, entity_slug)
    tpa_name = _mymedicalshopper_tpa_name_from_config(config, entity_slug)
    raw_mrf = config.get("machineReadableFiles")
    machine_readable_files = raw_mrf if isinstance(raw_mrf, dict) else {}
    all_employers_searchable = bool(machine_readable_files.get("allEmployersSearchable"))
    target_query = _source_target_payer_query(source_record or {})
    base_selector = _mymedicalshopper_employer_selector(entity_slug, all_employers_searchable=all_employers_searchable)
    search_selector = _mymedicalshopper_employer_search_selector(base_selector, target_query)
    selectors = _mymedicalshopper_entity_employer_selectors(
        entity_slug,
        all_employers_searchable=all_employers_searchable,
        source=source_record,
        resolver=resolver,
    )
    page_size = max(_as_int(resolver.get("page_size")) or 100, 1)
    max_employers = max(_as_int(resolver.get("max_employers")) or 10000, 1)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        max_employers = min(max_employers, max_targets)
    return _MmsEmployerDiscoveryContext(
        entity_slug=entity_slug,
        resolver=resolver,
        tpa_name=tpa_name,
        target_query=target_query,
        base_selector=base_selector,
        search_selector=search_selector,
        selectors=selectors,
        fields={
            "name": 1,
            "slug": 1,
            "tpaSlug": 1,
            "status": 1,
            "machineReadableFiles": 1,
            "groupId": 1,
            "ein": 1,
        },
        page_size=page_size,
        max_employers=max_employers,
        timeout_seconds=timeout_seconds,
    )


def _mymedicalshopper_employer_query(
    context: _MmsEmployerDiscoveryContext,
    *,
    selector: dict[str, Any],
    selector_label: str,
    max_employers: int | None = None,
) -> _MmsEmployerQuery:
    """Build one selector-specific query from shared employer crawl settings."""
    max_query_employers = max_employers or context.max_employers
    return _MmsEmployerQuery(
        entity_slug=context.entity_slug,
        selector=selector,
        selector_label=selector_label,
        fields=context.fields,
        page_size=min(context.page_size, max_query_employers),
        max_employers=max_query_employers,
        tpa_name=context.tpa_name,
        timeout_seconds=context.timeout_seconds,
        query_filter=context.target_query,
    )


async def _mymedicalshopper_entity_employers_for_context(
    ws: aiohttp.ClientWebSocketResponse,
    context: _MmsEmployerDiscoveryContext,
) -> dict[str, dict[str, Any]]:
    """Retrieve all bounded employer pages, including the targeted fallback query."""
    fetch_employers = discovery_override(
        "_mymedicalshopper_entity_employers_for_query", _mymedicalshopper_entity_employers_for_query
    )
    employers_by_slug: dict[str, dict[str, Any]] = {}
    for selector_index, selector in enumerate(context.selectors):
        employers_by_slug.update(
            await fetch_employers(
                ws,
                _mymedicalshopper_employer_query(context, selector=selector, selector_label=str(selector_index)),
            )
        )
    if (
        not employers_by_slug
        and context.target_query
        and context.search_selector is not None
        and not context.resolver.get("query_search_include_full_table")
    ):
        fallback_max_employers = _mymedicalshopper_query_fallback_max_employers(context.resolver, context.max_employers)
        employers_by_slug.update(
            await fetch_employers(
                ws,
                _mymedicalshopper_employer_query(
                    context,
                    selector=context.base_selector,
                    selector_label="query-fallback",
                    max_employers=fallback_max_employers,
                ),
            )
        )
    return employers_by_slug


async def _mymedicalshopper_entity_employers(
    ws: aiohttp.ClientWebSocketResponse,
    *,
    source_record: dict[str, Any] | None = None,
    entity_slug: str,
    resolver: dict[str, Any],
    timeout_seconds: float,
) -> list[dict[str, Any]]:
    """Retrieve employer records from a MyMedicalShopper websocket."""
    context = await _mymedicalshopper_employer_discovery_context(
        ws,
        source_record=source_record,
        entity_slug=entity_slug,
        resolver=resolver,
        timeout_seconds=timeout_seconds,
    )
    employers_by_slug = await _mymedicalshopper_entity_employers_for_context(ws, context)
    return list(employers_by_slug.values())


async def _mymedicalshopper_generated_for_employer(
    ws: aiohttp.ClientWebSocketResponse,
    *,
    employer_slug: str,
    timeout_seconds: float,
    max_plans: int | None = None,
) -> Any:
    plans = await discovery_override("_mymedicalshopper_ddp_call", _mymedicalshopper_ddp_call)(
        ws,
        method="getBenefitPlans",
        params=[{"employerSlug": employer_slug, "skipPlanDesign": True}],
        request_id=f"mms-plans-{employer_slug}",
        timeout_seconds=timeout_seconds,
    )
    if not isinstance(plans, list) or not plans:
        return []
    if max_plans and max_plans > 0:
        plans = plans[:max_plans]
    return await discovery_override("_mymedicalshopper_ddp_call", _mymedicalshopper_ddp_call)(
        ws,
        method="getGeneratedMRFInfoByPlan",
        params=[plans],
        request_id=f"mms-generated-{employer_slug}",
        timeout_seconds=timeout_seconds,
    )


def _mymedicalshopper_generated_entries(generated: Any) -> list[dict[str, Any]]:
    if isinstance(generated, list):
        return [item for item in generated if isinstance(item, dict)]
    if not isinstance(generated, dict):
        return []
    for key in ("mrfGeneratedPlans", "generatedPlans", "plans", "result"):
        value = generated.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
    return [generated]


def _mymedicalshopper_entry_plan_value(entry: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        value = entry.get(key)
        if value not in (None, ""):
            return value
    raw_plan = entry.get("plan")
    plan = raw_plan if isinstance(raw_plan, dict) else {}
    for key in keys:
        value = plan.get(key)
        if value not in (None, ""):
            return value
    return None


def _mymedicalshopper_entry_history(entry: dict[str, Any]) -> list[dict[str, Any]]:
    for key in ("mrfGeneratedInfo", "generatedMRFInfo", "mrfInfo", "history"):
        value = entry.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
    return []


def _mymedicalshopper_employer_target_context(employer: dict[str, Any], *, entity_slug: str | None) -> dict[str, Any]:
    """Return stable employer metadata shared by generated MRF targets."""
    employer_slug = str(employer.get("slug") or "").strip()
    employer_name = _clean_text(employer.get("name") or employer_slug)
    employer_id = _mymedicalshopper_oid_value(employer.get("_id") or employer.get("id")) or None
    group_id = str(
        employer.get("groupId") or employer.get("group_id") or ""
    ).strip() or _mymedicalshopper_group_id_from_employer_slug(employer_slug)
    tpa_slug = str(
        employer.get("tpaSlug") or employer.get("tpa_slug") or entity_slug or ""
    ).strip() or _mymedicalshopper_tpa_slug_from_employer_slug(employer_slug)
    tpa_name = _clean_text(employer.get("tpaName") or employer.get("tpa_name")) or _slug_label(tpa_slug)
    ein = str(employer.get("ein") or employer.get("EIN") or "").strip() or None
    return {
        "entity_slug": entity_slug or tpa_slug,
        "tpa_slug": tpa_slug,
        "tpa_name": tpa_name,
        "client_id": employer_id,
        "client_name": employer_name or None,
        "employer_id": employer_id or employer_slug or None,
        "employer_slug": employer_slug or None,
        "employer_name": employer_name or None,
        "group_id": group_id,
        "ein": ein,
    }


def _mymedicalshopper_generated_target(
    source_row_dict: dict[str, Any],
    entry: dict[str, Any],
    *,
    context: dict[str, Any],
    resolver_type: str,
    resolved_from_url: str,
) -> tuple[str, CrawlTarget] | None:
    """Convert one generated MyMedicalShopper record to its latest crawl target."""
    plan_id = _mymedicalshopper_entry_plan_value(entry, ("planId", "plan_id", "id", "_id"))
    plan_name = _clean_text(_mymedicalshopper_entry_plan_value(entry, ("planName", "plan_name", "name")) or "")
    history = _mymedicalshopper_entry_history(entry)
    latest = sorted(
        (
            generation_record
            for generation_record in history
            if generation_record.get("mrfGenerated") is True
            and str(generation_record.get("link") or "").strip().startswith(("http://", "https://"))
        ),
        key=lambda generation_record: str(generation_record.get("month") or ""),
        reverse=True,
    )
    if not latest:
        return None
    generation_record = latest[0]
    url = str(generation_record.get("link") or "").strip()
    canonical = _canonical_or_none(url) or url
    month = str(generation_record.get("month") or "").strip() or None
    label_parts = [part for part in (context["employer_name"], plan_name, month) if part]
    return canonical, CrawlTarget(
        source=source_row_dict,
        url=url,
        label=" - ".join(label_parts),
        resolved_from_url=resolved_from_url,
        metadata={
            "resolver": resolver_type,
            "target_file_type": "table-of-contents",
            **context,
            "group_number": context["group_id"],
            "plan_id": str(plan_id) if plan_id not in (None, "") else None,
            "plan_name": plan_name or None,
            "month": month,
            "history_month_count": len(history),
        },
    )


def _mymedicalshopper_targets_from_generated(
    source_row_dict: dict[str, Any],
    *,
    entity_slug: str | None,
    employer: dict[str, Any],
    generated: Any,
    resolver_type: str,
    resolved_from_url: str,
) -> list[CrawlTarget]:
    """Convert generated MyMedicalShopper records into crawl targets."""
    context = _mymedicalshopper_employer_target_context(employer, entity_slug=entity_slug)
    targets_by_url: dict[str, CrawlTarget] = {}
    for entry in _mymedicalshopper_generated_entries(generated):
        target_by_url = _mymedicalshopper_generated_target(
            source_row_dict,
            entry,
            context=context,
            resolver_type=resolver_type,
            resolved_from_url=resolved_from_url,
        )
        if target_by_url is None:
            continue
        canonical, target = target_by_url
        targets_by_url[canonical] = target
    return list(targets_by_url.values())


async def _mymedicalshopper_talon_employers(
    ws: aiohttp.ClientWebSocketResponse,
    *,
    source_record: dict[str, Any],
    entity_slug: str | None,
    employer_slug: str | None,
    resolver: dict[str, Any],
    timeout_seconds: float,
) -> list[dict[str, Any]]:
    """Load entity employers or construct the direct-employer representation."""
    if entity_slug:
        return await discovery_override("_mymedicalshopper_entity_employers", _mymedicalshopper_entity_employers)(
            ws,
            source_record=source_record,
            entity_slug=entity_slug,
            resolver=resolver,
            timeout_seconds=timeout_seconds,
        )
    employer_name = await discovery_override("_mymedicalshopper_ddp_call", _mymedicalshopper_ddp_call)(
        ws,
        method="getEmployerName",
        params=[employer_slug],
        request_id=f"mms-employer-name-{employer_slug}",
        timeout_seconds=timeout_seconds,
    )
    direct_tpa_slug = _mymedicalshopper_tpa_slug_from_employer_slug(employer_slug)
    return [
        {
            "slug": employer_slug,
            "name": employer_name,
            "tpaSlug": direct_tpa_slug,
            "tpaName": _slug_label(direct_tpa_slug),
            "groupId": _mymedicalshopper_group_id_from_employer_slug(employer_slug),
        }
    ]


async def _mymedicalshopper_talon_targets(
    ws: aiohttp.ClientWebSocketResponse,
    employers: list[dict[str, Any]],
    *,
    source_record: dict[str, Any],
    entity_slug: str | None,
    resolver: dict[str, Any],
    resolved_from_url: str,
    timeout_seconds: float,
) -> list[CrawlTarget]:
    """Fetch generated links for the bounded set of MyMedicalShopper employers."""
    max_plans = _as_int(resolver.get("max_plans_per_employer"))
    max_targets = _as_int(resolver.get("max_targets"))
    resolver_type = str(resolver.get("type") or "mymedicalshopper_talon_mrf")
    crawl_targets: list[CrawlTarget] = []
    for employer in employers:
        slug = str(employer.get("slug") or "").strip()
        if not slug:
            continue
        generated = await discovery_override(
            "_mymedicalshopper_generated_for_employer", _mymedicalshopper_generated_for_employer
        )(
            ws,
            employer_slug=slug,
            timeout_seconds=timeout_seconds,
            max_plans=max_plans,
        )
        crawl_targets.extend(
            _mymedicalshopper_targets_from_generated(
                source_record,
                entity_slug=entity_slug or str(employer.get("tpaSlug") or "").strip() or None,
                employer=employer,
                generated=generated,
                resolver_type=resolver_type,
                resolved_from_url=resolved_from_url,
            )
        )
        if max_targets and max_targets > 0 and len(crawl_targets) >= max_targets:
            return crawl_targets[:max_targets]
    return crawl_targets


async def _resolve_mymedicalshopper_talon_mrf(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve a MyMedicalShopper Talon MRF URL into crawl targets."""
    entity_slug = _mymedicalshopper_entity_slug_from_url(url)
    employer_slug = _mymedicalshopper_employer_slug_from_url(url)
    if not entity_slug and not employer_slug:
        raise ValueError(f"unsupported MyMedicalShopper MRF URL: {url}")
    timeout_seconds = float(_as_int(resolver.get("ddp_timeout_seconds")) or 30)
    ws = await discovery_override("_mymedicalshopper_ddp_connect", _mymedicalshopper_ddp_connect)(
        session, url, timeout_seconds=timeout_seconds
    )
    try:
        employers = await _mymedicalshopper_talon_employers(
            ws,
            source_record=source_record,
            entity_slug=entity_slug,
            employer_slug=employer_slug,
            resolver=resolver,
            timeout_seconds=timeout_seconds,
        )
        crawl_targets = await _mymedicalshopper_talon_targets(
            ws,
            employers,
            source_record=source_record,
            entity_slug=entity_slug,
            resolver=resolver,
            resolved_from_url=url,
            timeout_seconds=timeout_seconds,
        )
    finally:
        await ws.close()
    if not crawl_targets:
        raise ValueError(f"no generated MyMedicalShopper MRF links found for {url}")
    return crawl_targets
