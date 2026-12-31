# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HealthSparq metadata parsing, row builders, and public MRF resolvers."""

from __future__ import annotations

import datetime as dt
import html
import re
from collections.abc import Iterable
from typing import Any
from urllib.parse import parse_qsl, unquote, urlencode, urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_logger, discovery_override
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _id,
    _source_target_payer_query,
    _url_origin,
    _utc_now,
)
from process.discovery.platform_classifier import _container_format, classify_hosting_platform
from process.discovery.target_filtering import _is_search_value_query_match, _query_match_tokens
from process.mrf_toc_spool import IncompleteToc
from process.ptg_parts.healthsparq_source_jobs import healthsparq_plan_engine_hash


def _healthsparq_file_type(file_schema: Any) -> str:
    normalized = re.sub(r"[^a-z0-9]+", "_", str(file_schema or "").strip().lower()).strip("_")
    if normalized in {"in_network_rates", "in_network"}:
        return "in-network"
    if normalized in {"allowed_amounts", "allowed_amount"}:
        return "allowed-amounts"
    if normalized in {"table_of_contents", "toc"}:
        return "table-of-contents"
    if "drug" in normalized:
        return "payer-drug"
    return normalized.replace("_", "-") or "unknown"


def _healthsparq_file_url(metadata_url: str, file_path: Any) -> str:
    path = str(file_path or "").strip()
    if not path:
        return ""
    if path.startswith(("http://", "https://")):
        return path
    return urljoin(metadata_url.rsplit("/", 1)[0] + "/", path)


def _healthsparq_metadata_files(payload: dict[str, Any]) -> list[dict[str, Any]]:
    containers: list[Any] = [payload]
    data = payload.get("data") if isinstance(payload, dict) else None
    if isinstance(data, dict):
        containers.append(data)
    elif isinstance(data, list):
        containers.append({"items": data})
    for container in containers:
        if not isinstance(container, dict):
            continue
        for key in ("files", "items", "results"):
            files = container.get(key)
            if isinstance(files, list):
                return [item for item in files if isinstance(item, dict)]
    return []


def _healthsparq_value(file_item: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        value = file_item.get(key)
        if value not in (None, ""):
            return value
    return None


def _healthsparq_reporting_plans(file_item: dict[str, Any]) -> list[dict[str, Any]]:
    plans = _healthsparq_value(
        file_item,
        "reportingPlans",
        "reporting_plans",
        "plans",
        "planInfo",
        "plan_info",
    )
    return [plan for plan in (plans or []) if isinstance(plan, dict)]


def _healthsparq_plan_value(plan: dict[str, Any], *keys: str) -> Any:
    return _healthsparq_value(plan, *keys)


def _healthsparq_file_name(file_item: dict[str, Any]) -> str | None:
    return _clean_text(_healthsparq_value(file_item, "fileName", "file_name", "filename", "name"))


def _healthsparq_file_path(file_item: dict[str, Any]) -> Any:
    return _healthsparq_value(
        file_item,
        "filePath",
        "file_path",
        "path",
        "location",
        "url",
        "downloadUrl",
        "download_url",
        "href",
    )


def _healthsparq_file_schema(file_item: dict[str, Any]) -> Any:
    return _healthsparq_value(file_item, "fileSchema", "file_schema", "schema", "fileType", "file_type")


def _healthsparq_reporting_entity_name(file_item: dict[str, Any]) -> Any:
    return _healthsparq_value(file_item, "reportingEntityName", "reporting_entity_name", "reportingEntity")


def _healthsparq_reporting_entity_type(file_item: dict[str, Any]) -> Any:
    return _healthsparq_value(file_item, "reportingEntityType", "reporting_entity_type")


def _healthsparq_last_updated_on(file_item: dict[str, Any]) -> Any:
    return _healthsparq_value(file_item, "lastUpdatedOn", "last_updated_on", "updatedAt", "updated_at")


def _healthsparq_plan_row(
    source_row_dict: dict[str, Any],
    file_item: dict[str, Any],
    plan: dict[str, Any],
    normalized_plan: dict[str, Any],
    *,
    now: dt.datetime,
) -> tuple[str, dict[str, Any]]:
    """Build one normalized plan row from a HealthSparq reporting plan."""
    plan_id = str(_healthsparq_plan_value(plan, "planId", "plan_id") or "").strip()
    plan_name = normalized_plan.get("plan_name") or _healthsparq_plan_value(plan, "planName", "plan_name", "name")
    market_type = _healthsparq_plan_value(plan, "planMarketType", "plan_market_type", "marketType")
    plan_row_id = _id(
        "mrfplan",
        {
            "source": source_row_dict["source_id"],
            "plan_id": plan_id,
            "plan_name": plan_name,
            "market_type": market_type,
        },
    )
    return plan_row_id, {
        "mrf_plan_id": plan_row_id,
        "payer_id": source_row_dict.get("payer_id"),
        "source_id": source_row_dict["source_id"],
        "plan_id": plan_id or None,
        "plan_id_type": _healthsparq_plan_value(plan, "planIdType", "plan_id_type"),
        "plan_name": plan_name,
        "market_type": market_type,
        "reporting_entity_name": _healthsparq_reporting_entity_name(file_item),
        "reporting_entity_type": _healthsparq_reporting_entity_type(file_item),
        "metadata_json": {
            "raw_plan": plan,
            "resolver": "healthsparq_public_mrf",
            "plan_sponsor_name": normalized_plan.get("plan_sponsor_name"),
            "company_name": normalized_plan.get("company_name"),
        },
        "first_seen_at": now,
        "last_seen_at": now,
    }


def _healthsparq_market_types(plan_info: list[dict[str, Any]]) -> list[Any]:
    return sorted({m for plan in plan_info if (m := plan.get("plan_market_type")) is not None and m})


def _healthsparq_file_row(
    source_row_dict: dict[str, Any],
    file_item: dict[str, Any],
    file_url: str,
    *,
    metadata_url: str,
    plan_info: list[dict[str, Any]],
    now: dt.datetime,
) -> tuple[str, dict[str, Any]]:
    """Build one normalized MRF file row from a HealthSparq metadata file."""
    file_type = _healthsparq_file_type(_healthsparq_file_schema(file_item))
    canonical_url = _canonical_or_none(file_url) or file_url
    file_row_id = _id(
        "mrffile",
        {
            "source": source_row_dict["source_id"],
            "type": file_type,
            "url": canonical_url,
        },
    )
    file_name = _healthsparq_file_name(file_item)
    return file_row_id, {
        "mrf_file_id": file_row_id,
        "payer_id": source_row_dict.get("payer_id"),
        "source_id": source_row_dict["source_id"],
        "file_type": file_type,
        "url": file_url,
        "canonical_url": canonical_url,
        "from_index_url": metadata_url,
        "description": file_name,
        "network_name": file_name,
        "plan_ids": [plan.get("plan_id") for plan in plan_info if plan.get("plan_id")],
        "plan_names": [plan.get("plan_name") for plan in plan_info if plan.get("plan_name")],
        "market_types": _healthsparq_market_types(plan_info),
        "is_signed_url": discovery_attr("_is_signed")(file_url),
        "size_bytes": None,
        "schema_version": None,
        "metadata_json": {
            "resolver": "healthsparq_public_mrf",
            "container_format": _container_format(file_url),
            **discovery_attr("_file_benefit_metadata")(
                source_row_dict,
                file_url,
                file_name,
                _healthsparq_reporting_entity_name(file_item),
            ),
            "file_path": _healthsparq_file_path(file_item),
            "file_schema": _healthsparq_file_schema(file_item),
            "last_updated_on": _healthsparq_last_updated_on(file_item),
            "reporting_entity_name": _healthsparq_reporting_entity_name(file_item),
            "plan_info": plan_info,
        },
        "first_seen_at": now,
        "last_seen_at": now,
    }


def _healthsparq_rows_from_metadata(
    source_row_dict: dict[str, Any],
    metadata_url: str,
    metadata_payload: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Convert HealthSparq metadata into normalized plan and file rows."""
    files = _healthsparq_metadata_files(metadata_payload if isinstance(metadata_payload, dict) else {})
    now = discovery_override("_utc_now", _utc_now)()
    target_query = _source_target_payer_query(source_row_dict)
    plan_rows_by_id: dict[str, dict[str, Any]] = {}
    file_rows_by_id: dict[str, dict[str, Any]] = {}
    for file_item in files:
        file_url = _healthsparq_file_url(metadata_url, _healthsparq_file_path(file_item))
        if not file_url:
            continue
        plan_info = _healthsparq_plan_info(file_item, target_query=target_query)
        for plan, normalized_plan in zip(_healthsparq_reporting_plans(file_item), plan_info):
            plan_row_id, plan_row = _healthsparq_plan_row(
                source_row_dict,
                file_item,
                plan,
                normalized_plan,
                now=now,
            )
            plan_rows_by_id[plan_row_id] = plan_row
        file_row_id, file_row = _healthsparq_file_row(
            source_row_dict,
            file_item,
            file_url,
            metadata_url=metadata_url,
            plan_info=plan_info,
            now=now,
        )
        file_rows_by_id[file_row_id] = file_row
    return list(plan_rows_by_id.values()), list(file_rows_by_id.values())


def _healthsparq_public_params(url: str) -> dict[str, str]:
    raw = html.unescape(str(url or ""))
    parsed = urlsplit(raw)
    params_by_key: dict[str, str] = {}
    fragment = parsed.fragment
    match = re.search(r"^/?(?:one|public)/(?P<params>[^/?#]+)(?P<tail>.*)$", fragment)
    if match:
        route_params = match.group("params").split("/", 1)[0]
        params_by_key.update(
            {
                key: param_value
                for key, param_value in parse_qsl(route_params, keep_blank_values=False)
                if key and param_value
            }
        )
        tail = match.group("tail") or ""
        if "?" in tail:
            query_text = tail.split("?", 1)[1]
            params_by_key.update(
                {
                    key: param_value
                    for key, param_value in parse_qsl(query_text, keep_blank_values=False)
                    if key and param_value
                }
            )
    if not params_by_key:
        params_by_key.update(
            {
                key: param_value
                for key, param_value in parse_qsl(parsed.query, keep_blank_values=False)
                if key and param_value
            }
        )
    if "insurerCode" not in params_by_key or "brandCode" not in params_by_key:
        raise ValueError("HealthSparq public URL must include insurerCode and brandCode")
    return params_by_key


def _healthsparq_service_url(source_url: str, resolver: dict[str, Any], path_key: str) -> str:
    service_path = str(resolver.get("public_service_path") or "/healthsparq/public/service").strip()
    path = str(resolver.get(path_key) or "").strip()
    if not path:
        raise ValueError(f"HealthSparq resolver missing {path_key}")
    return urljoin(_url_origin(source_url) + "/", f"{service_path.strip('/')}/{path.lstrip('/')}")


def _healthsparq_tenant(params: dict[str, str], resolver: dict[str, Any] | None = None) -> str:
    resolver = resolver or {}
    raw_overrides = resolver.get("tenant_overrides")
    overrides = raw_overrides if isinstance(raw_overrides, dict) else {}
    insurer_code = str(params.get("insurerCode") or "").strip()
    for key in (insurer_code, insurer_code.upper(), insurer_code.lower()):
        override = str(overrides.get(key) or "").strip()
        if override:
            return override
    tenant = str(params.get("insurerCode") or "").strip().lower()
    tenant = re.sub(r"_i$", "", tenant)
    return re.sub(r"[^a-z0-9]+", "-", tenant).strip("-")


def _healthsparq_direct_metadata_url(resolver: dict[str, Any], params: dict[str, str]) -> str | None:
    if params.get("reportingEntityType"):
        return None
    template = str(resolver.get("metadata_url_template") or "").strip()
    if not template:
        return None
    tenant = _healthsparq_tenant(params, resolver)
    if not tenant:
        return None
    return template.format(tenant=tenant, insurerCode=params["insurerCode"], brandCode=params["brandCode"])


def _healthsparq_metadata_params_from_url(url: str) -> dict[str, str]:
    parsed = urlsplit(str(url or "").strip())
    parts = [unquote(part) for part in parsed.path.split("/") if part]
    for index, part in enumerate(parts[:-3]):
        if part != "prd" or parts[index + 1] != "mrf":
            continue
        insurer_code = parts[index + 2].strip()
        brand_code = parts[index + 3].strip()
        if insurer_code and brand_code:
            params_by_key = {"insurerCode": insurer_code, "brandCode": brand_code}
            params_by_key.update(
                {key: value for key, value in parse_qsl(parsed.query, keep_blank_values=False) if key and value}
            )
            return params_by_key
    raise ValueError("HealthSparq metadata URL must include /prd/mrf/{insurerCode}/{brandCode}/")


def _healthsparq_target(
    source: dict[str, Any],
    metadata_url: str,
    resolved_from_url: str,
    params: dict[str, str],
) -> CrawlTarget:
    return CrawlTarget(
        source=source,
        url=resolved_from_url if resolved_from_url else metadata_url,
        label=str(source.get("display_name") or params["brandCode"]),
        resolved_from_url=resolved_from_url,
        metadata={
            "resolver": "healthsparq_public_mrf",
            "target_kind": "source_landing_page",
            "target_file_type": "source-landing-page",
            "insurer_code": params["insurerCode"],
            "brand_code": params["brandCode"],
            "reporting_entity_type": params.get("reportingEntityType"),
            "search_term": params.get("searchTerm"),
            "source_format": "healthsparq_metadata",
            "metadata_url": metadata_url,
            "external_source_url": metadata_url,
            "external_hosting_platform": discovery_override("classify_hosting_platform", classify_hosting_platform)(
                metadata_url
            ),
            "landing_reason": "healthsparq_metadata_unexpanded",
        },
    )


def _healthsparq_query_plan_label(plan_name: Any, target_query: str | None) -> tuple[str | None, str | None]:
    raw_name = _clean_text(plan_name)
    query = _clean_text(target_query)
    if not raw_name:
        return None, None
    if not query or not _is_search_value_query_match([raw_name], query):
        return raw_name, None
    tokens = _query_match_tokens(query)
    if not tokens:
        return raw_name, query
    pattern = r".*?" + r"[^a-z0-9]*".join(re.escape(token) for token in tokens)
    match = re.search(pattern, raw_name, flags=re.I)
    if not match:
        return raw_name, query
    stripped = raw_name[match.end() :].strip(" \t\r\n-_:;|")
    return (stripped or raw_name), query


def _query_expanded_plan_info(
    plan_info: Iterable[dict[str, Any]],
    target_query: str | None,
    *,
    filter_to_target_query: bool = False,
    target_queries: Iterable[str] | None = None,
) -> list[dict[str, Any]]:
    """Normalize plan labels and retain plans matching any private identity."""
    query = _clean_text(target_query)
    query_values = _plan_info_query_values(target_queries or query)
    normalized_plans: list[dict[str, Any]] = []
    for raw_plan in plan_info:
        if not isinstance(raw_plan, dict):
            continue
        matching_query = _matching_plan_info_query(raw_plan, query_values)
        if filter_to_target_query and query_values and not matching_query:
            continue
        normalized_plan_dict = dict(raw_plan)
        plan_name, sponsor_name = _healthsparq_query_plan_label(
            normalized_plan_dict.get("plan_name") or normalized_plan_dict.get("planName"),
            matching_query or query,
        )
        if plan_name:
            normalized_plan_dict["plan_name"] = plan_name
        if matching_query and query:
            sponsor_name = query
        if sponsor_name:
            normalized_plan_dict.setdefault("plan_sponsor_name", sponsor_name)
            normalized_plan_dict.setdefault("company_name", sponsor_name)
        normalized_plans.append(normalized_plan_dict)
    return normalized_plans


def _plan_info_query_values(
    query: str | Iterable[str] | None,
) -> tuple[str, ...]:
    """Coerce one or many plan search values into a stable query tuple."""
    raw_queries = [query] if isinstance(query, str) or query is None else query
    return tuple(dict.fromkeys(_clean_text(query_value) for query_value in raw_queries if _clean_text(query_value)))


def _plan_info_search_values(plan: dict[str, Any]) -> tuple[Any, ...]:
    """Return the plan identity values eligible for target-query matching."""
    return (
        plan.get("plan_name"),
        plan.get("planName"),
        plan.get("plan_sponsor_name"),
        plan.get("plan_sponser_name"),
        plan.get("sponsor_name"),
        plan.get("issuer_name"),
        plan.get("company_name"),
        plan.get("plan_id"),
        plan.get("planId"),
        plan.get("plan_id_type"),
        plan.get("planIdType"),
        plan.get("plan_market_type"),
        plan.get("planMarketType"),
    )


def _matching_plan_info_query(plan: dict[str, Any], query: str | Iterable[str] | None) -> str | None:
    """Return the first employer identity that matches one reporting plan."""
    search_values = _plan_info_search_values(plan)
    return next(
        (
            query_value
            for query_value in _plan_info_query_values(query)
            if _is_search_value_query_match(search_values, query_value)
        ),
        None,
    )


def _is_plan_info_query_match(plan: dict[str, Any], query: str | Iterable[str] | None) -> bool:
    """Return whether a plan matches any requested employer identity."""
    query_values = _plan_info_query_values(query)
    return not query_values or bool(_matching_plan_info_query(plan, query_values))


def _healthsparq_plan_info(file_item: dict[str, Any], *, target_query: str | None = None) -> list[dict[str, Any]]:
    reporting_plans = _healthsparq_reporting_plans(file_item)
    plan_info_records: list[dict[str, Any]] = []
    for plan in reporting_plans:
        plan_name, sponsor_name = _healthsparq_query_plan_label(
            _healthsparq_plan_value(plan, "planName", "plan_name", "name"),
            target_query,
        )
        plan_info_by_field = {
            "plan_id": _healthsparq_plan_value(plan, "planId", "plan_id"),
            "plan_id_type": _healthsparq_plan_value(plan, "planIdType", "plan_id_type"),
            "plan_market_type": _healthsparq_plan_value(plan, "planMarketType", "plan_market_type", "marketType"),
            "plan_name": plan_name,
            "engine_plan_hash": healthsparq_plan_engine_hash(file_item, plan),
        }
        if sponsor_name:
            plan_info_by_field["plan_sponsor_name"] = sponsor_name
            plan_info_by_field["company_name"] = sponsor_name
        plan_info_records.append(plan_info_by_field)
    return plan_info_records


def _is_healthsparq_file_query_match(file_item: dict[str, Any], query: str | None) -> bool:
    if not query:
        return True
    return _is_search_value_query_match(
        [
            _healthsparq_file_name(file_item),
            _healthsparq_file_path(file_item),
            _healthsparq_reporting_entity_name(file_item),
            _healthsparq_reporting_entity_type(file_item),
            *(
                value
                for plan in _healthsparq_reporting_plans(file_item)
                for value in (
                    _healthsparq_plan_value(plan, "planName", "plan_name", "name"),
                    _healthsparq_plan_value(plan, "planId", "plan_id"),
                    _healthsparq_plan_value(plan, "planIdType", "plan_id_type"),
                    _healthsparq_plan_value(plan, "planMarketType", "plan_market_type", "marketType"),
                )
            ),
        ],
        query,
    )


def _healthsparq_targets_from_metadata(
    source_row_dict: dict[str, Any],
    metadata_url: str,
    metadata_payload: dict[str, Any],
    *,
    resolved_from_url: str,
    params: dict[str, str],
) -> list[CrawlTarget]:
    files = _healthsparq_metadata_files(metadata_payload if isinstance(metadata_payload, dict) else {})
    target_query = _source_target_payer_query(source_row_dict)
    targets_by_key: dict[tuple[str, str], CrawlTarget] = {}
    for file_item in files:
        if not _is_healthsparq_file_query_match(file_item, target_query):
            continue
        file_url = _healthsparq_file_url(metadata_url, _healthsparq_file_path(file_item))
        if not file_url:
            continue
        file_type = _healthsparq_file_type(_healthsparq_file_schema(file_item))
        if not file_type or file_type == "unknown":
            continue
        target_kind = "file_reference"
        file_name = _healthsparq_file_name(file_item)
        label = (
            file_name
            or _clean_text(_healthsparq_reporting_entity_name(file_item))
            or str(source_row_dict.get("display_name") or params["brandCode"])
        )
        metadata = {
            "resolver": "healthsparq_public_mrf",
            "target_kind": target_kind,
            "target_file_type": file_type,
            "container_format": _container_format(file_url),
            "insurer_code": params["insurerCode"],
            "brand_code": params["brandCode"],
            "reporting_entity_type": _healthsparq_reporting_entity_type(file_item) or params.get("reportingEntityType"),
            "reporting_entity_name": _healthsparq_reporting_entity_name(file_item),
            "search_term": params.get("searchTerm"),
            "source_format": "healthsparq_metadata",
            "metadata_url": metadata_url,
            "healthsparq_public_url": resolved_from_url,
            "file_path": _healthsparq_file_path(file_item),
            "file_schema": _healthsparq_file_schema(file_item),
            "last_updated_on": _healthsparq_last_updated_on(file_item),
            "plan_info": _healthsparq_plan_info(file_item, target_query=target_query),
        }
        key = (target_kind, _canonical_or_none(file_url) or file_url)
        targets_by_key[key] = CrawlTarget(
            source=source_row_dict,
            url=file_url,
            label=label,
            resolved_from_url=metadata_url,
            metadata=metadata,
        )
    return list(targets_by_key.values())


async def _resolve_healthsparq_direct_metadata(
    source: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    params = _healthsparq_metadata_params_from_url(url)
    try:
        payload = await discovery_attr("_fetch_json")(
            url, max_bytes=int(resolver.get("max_bytes") or 50 * 1024 * 1024), session=session
        )
    except IncompleteToc:
        raise
    except Exception as exc:
        discovery_logger().warning("HealthSparq metadata fetch failed (%s)", type(exc).__name__)
        return [_healthsparq_target(source, url, url, params)]
    targets = _healthsparq_targets_from_metadata(
        source,
        url,
        payload,
        resolved_from_url=url,
        params=params,
    )
    if targets:
        max_targets = _as_int(resolver.get("max_targets"))
        return targets[:max_targets] if max_targets else targets
    return [_healthsparq_target(source, url, url, params)]


async def _healthsparq_metadata_targets_or_fallback(
    source_row_dict: dict[str, Any],
    metadata_url: str,
    *,
    fallback_url: str,
    params: dict[str, Any],
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
    verify_metadata_url: bool,
) -> list[CrawlTarget]:
    """Read HealthSparq metadata and retain a fallback target when it is unavailable."""
    try:
        if verify_metadata_url:
            await discovery_attr("_assert_fetch_url_allowed")(metadata_url)
        metadata_payload = await discovery_attr("_fetch_json")(
            metadata_url, max_bytes=int(resolver.get("max_bytes") or 50 * 1024 * 1024), session=session
        )
    except IncompleteToc:
        raise
    except Exception as exc:
        discovery_logger().warning("HealthSparq fallback metadata fetch failed (%s)", type(exc).__name__)
        return [_healthsparq_target(source_row_dict, metadata_url, fallback_url, params)]
    crawl_targets = _healthsparq_targets_from_metadata(
        source_row_dict,
        metadata_url,
        metadata_payload,
        resolved_from_url=fallback_url,
        params=params,
    )
    if crawl_targets:
        max_targets = _as_int(resolver.get("max_targets"))
        return crawl_targets[:max_targets] if max_targets else crawl_targets
    return [_healthsparq_target(source_row_dict, metadata_url, fallback_url, params)]


async def _healthsparq_service_metadata_url(
    url: str,
    *,
    resolver: dict[str, Any],
    params: dict[str, Any],
    session: aiohttp.ClientSession,
) -> tuple[str, str]:
    """Authenticate to the public service and resolve its metadata URL."""
    login_url = _healthsparq_service_url(url, resolver, "login_path")
    login_query_by_key = {"_": str(int(discovery_override("_utc_now", _utc_now)().timestamp() * 1000)), **params}
    await discovery_attr("_fetch_json")(
        f"{login_url}?{urlencode(login_query_by_key)}",
        max_bytes=int(resolver.get("max_bytes") or 50 * 1024 * 1024),
        session=session,
    )
    mrf_all_url = _healthsparq_service_url(url, resolver, "mrf_all_path")
    api_payload_by_field = {
        key: param_value
        for key, param_value in params.items()
        if key
        in {
            "brandCode",
            "insurerCode",
            "reportingEntityType",
            "searchTerm",
            "productCode",
        }
        and param_value
    }
    api_payload_by_field = await discovery_attr("_post_json")(
        mrf_all_url,
        api_payload_by_field,
        max_bytes=int(resolver.get("max_bytes") or 50 * 1024 * 1024),
        session=session,
    )
    metadata_url = str(api_payload_by_field.get("url") or "").strip()
    if not metadata_url:
        raise ValueError("HealthSparq public MRF API did not return a metadata URL")
    return metadata_url, mrf_all_url


async def _resolve_healthsparq_public_mrf(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve HealthSparq public metadata into crawl targets."""
    params = _healthsparq_public_params(url)
    metadata_url = _healthsparq_direct_metadata_url(resolver, params)
    if metadata_url:
        return await _healthsparq_metadata_targets_or_fallback(
            source_row_dict,
            metadata_url,
            fallback_url=url,
            params=params,
            resolver=resolver,
            session=session,
            verify_metadata_url=True,
        )
    metadata_url, mrf_all_url = await _healthsparq_service_metadata_url(
        url,
        resolver=resolver,
        params=params,
        session=session,
    )
    return await _healthsparq_metadata_targets_or_fallback(
        source_row_dict,
        metadata_url,
        fallback_url=mrf_all_url,
        params=params,
        resolver=resolver,
        session=session,
        verify_metadata_url=False,
    )
