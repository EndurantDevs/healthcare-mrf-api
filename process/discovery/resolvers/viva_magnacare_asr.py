# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Viva Health, MagnaCare, and ASR Health Benefits MRF discovery resolvers."""

from __future__ import annotations

import html
import re
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.html_links import _delegated_mrf_source_urls_from_html
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _benefit_line_values,
    _canonical_or_none,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _metadata_plan_info,
    _normalize_benefit_lines,
    _parse_size_bytes,
    _slug_label,
    _strip_html_tags,
    _url_origin,
)
from process.discovery.platform_classifier import (
    _container_format,
    _mrf_body_file_type_from_text,
    classify_hosting_platform,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_employer_slug_from_url,
    _mymedicalshopper_group_id_from_employer_slug,
    _mymedicalshopper_tpa_slug_from_employer_slug,
)
from process.mrf_toc_spool import IncompleteToc
from process.ptg_parts.canonical import semantic_hash

_VIVA_HEALTH_COMMERCIAL_MRF_FILES: tuple[dict[str, str], ...] = (
    {
        "url": "https://www.vivahealth.com/files/mrf/viva-health-commercial-in-network-rates",
        "label": "VIVA Health Commercial in-network rates",
        "target_file_type": "in-network",
        "content_disposition_filename": "2026-06-01_vivahealthcommercial_in-network_rates.zip",
    },
    {
        "url": "https://www.vivahealth.com/files/mrf/viva-health-commercial-out-of-network-rates",
        "label": "VIVA Health Commercial allowed amounts",
        "target_file_type": "allowed-amounts",
        "content_disposition_filename": "2026-06-01_vivahealth_commercial_allowed-amounts.zip",
    },
)


def _viva_health_commercial_target(
    source: dict[str, Any], file_info: dict[str, str], *, resolved_from_url: str
) -> CrawlTarget:
    return CrawlTarget(
        source=source,
        url=file_info["url"],
        label=file_info["label"],
        resolved_from_url=resolved_from_url,
        metadata={
            "resolver": "viva_health_mrf",
            "target_kind": "file_reference",
            "target_file_type": file_info["target_file_type"],
            "container_format": "zip",
            "plan_market_type": "group",
            "network_name": "VIVA Health Commercial",
            "content_disposition_filename": file_info["content_disposition_filename"],
        },
    )


def _collect_viva_health_commercial_targets(source: dict[str, Any], url: str) -> list[CrawlTarget]:
    canonical_url = _canonical_or_none(url) or url
    targets: list[CrawlTarget] = []
    for file_info in _VIVA_HEALTH_COMMERCIAL_MRF_FILES:
        file_url = file_info["url"]
        if urlsplit(url).path.startswith("/files/mrf/") and (_canonical_or_none(file_url) or file_url) != canonical_url:
            continue
        targets.append(_viva_health_commercial_target(source, file_info, resolved_from_url=url))
    return targets


def _viva_health_employer_landing_target(
    source_row: dict[str, Any],
    *,
    employer_url: str,
    employer_page_url: str,
) -> CrawlTarget:
    employer_slug = _mymedicalshopper_employer_slug_from_url(employer_url)
    group_id = _mymedicalshopper_group_id_from_employer_slug(employer_slug)
    tpa_slug = _mymedicalshopper_tpa_slug_from_employer_slug(employer_slug) or ("viva-health" if group_id else None)
    employer_name = _slug_label(employer_slug)
    plan_info_rows = []
    if employer_name or group_id:
        plan_info_rows.append(
            {
                "plan_id": group_id,
                "plan_id_type": "group_number" if group_id else None,
                "plan_name": employer_name,
                "plan_market_type": "group",
            }
        )
    return CrawlTarget(
        source=source_row,
        url=employer_url,
        label=employer_name or "VIVA Health employer MRF page",
        resolved_from_url=employer_page_url,
        metadata={
            "resolver": "viva_health_mrf",
            "target_kind": "source_landing_page",
            "target_file_type": "source-landing-page",
            "external_source_url": employer_url,
            "external_hosting_platform": discovery_override("classify_hosting_platform", classify_hosting_platform)(
                employer_url
            ),
            "viva_employer_page_url": employer_page_url,
            "employer_slug": employer_slug,
            "employer_name": employer_name,
            "group_id": group_id,
            "group_number": group_id,
            "tpa_slug": tpa_slug,
            "tpa_name": _slug_label(tpa_slug),
            "landing_reason": "public_employer_mrf_page",
            "plan_info": plan_info_rows,
        },
    )


async def _collect_viva_health_employer_landing_targets(
    source: dict[str, Any],
    *,
    employer_page_url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    html_text = await discovery_attr("_fetch_text")(
        employer_page_url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    urls = discovery_override("_delegated_mrf_source_urls_from_html", _delegated_mrf_source_urls_from_html)(
        html_text, base_url=employer_page_url
    )
    max_links = _as_int(resolver.get("max_employer_links")) or 40
    return [
        _viva_health_employer_landing_target(source, employer_url=employer_url, employer_page_url=employer_page_url)
        for employer_url in urls[:max_links]
        if discovery_override("classify_hosting_platform", classify_hosting_platform)(employer_url)
        == "mymedicalshopper_talon"
    ]


async def _resolve_viva_health_mrf(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    path = urlsplit(url).path.rstrip("/").lower()
    crawl_targets: list[CrawlTarget] = []
    if path.startswith("/files/mrf/"):
        crawl_targets.extend(_collect_viva_health_commercial_targets(source_record, url))
        if not crawl_targets:
            raise ValueError(f"no VIVA Health commercial MRF target found for {url}")
        return crawl_targets
    if resolver.get("include_commercial_static", True):
        crawl_targets.extend(_collect_viva_health_commercial_targets(source_record, url))
    if resolver.get("include_employer_mrf_links", True):
        employer_url = urljoin(url, str(resolver.get("employer_path") or "/mrf/employers/"))
        try:
            employer_targets = await discovery_override(
                "_collect_viva_health_employer_landing_targets", _collect_viva_health_employer_landing_targets
            )(
                source_record,
                employer_page_url=employer_url,
                resolver=resolver,
                session=session,
            )
        except IncompleteToc:
            raise
        except Exception:
            employer_targets = []
        crawl_targets.extend(employer_targets)
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no VIVA Health MRF targets found for {url}")
    return crawl_targets


def _magnacare_results_url(base_url: str, search_term: str) -> str:
    parsed = urlsplit(str(base_url or ""))
    origin = f"{parsed.scheme or 'https'}://{parsed.netloc}"
    return f"{origin}/Transparency/magnacare/results?" + urlencode(
        {
            "filters": f"search-by:{search_term}",
            "orderBy": "",
            "pageNumber": "",
            "perPageCount": "0",
        }
    )


def _magnacare_download_url(base_url: str, run_history_id: str, ip_address: str) -> str:
    parsed = urlsplit(str(base_url or ""))
    origin = f"{parsed.scheme or 'https'}://{parsed.netloc}"
    return f"{origin}/Transparency/magnacare/download-file?" + urlencode(
        {"runHistoryID": run_history_id, "ipAddress": ip_address}
    )


def _magnacare_html_attrs(fragment: str) -> dict[str, str]:
    attributes_by_name: dict[str, str] = {}
    for match in re.finditer(
        r"""\b(?P<name>[a-zA-Z0-9_-]+)\s*=\s*(?P<quote>["'])(?P<value>.*?)(?P=quote)""",
        fragment or "",
        flags=re.S,
    ):
        attributes_by_name[match.group("name").lower()] = html.unescape(match.group("value"))
    return attributes_by_name


def _magnacare_file_type(
    *values: Any,
) -> str | None:
    text = " ".join(_clean_text(value) for value in values if value not in (None, ""))
    normalized = text.lower().replace("_", "-")
    if re.search(r"\bout[-\s]*network\b", normalized) or "out-of-network" in normalized:
        return "allowed-amounts"
    return _mrf_body_file_type_from_text(text, text)


def _magnacare_row_plan_info(row: dict[str, Any]) -> list[dict[str, Any]]:
    plan_id = _clean_text(row.get("plan_id"))
    plan_name = _clean_text(row.get("plan_name"))
    market_type = _clean_text(row.get("plan_market_type")).lower() or "group"
    if not plan_id and not plan_name:
        return []
    return [
        {
            "plan_id": plan_id
            or semantic_hash(
                {"plan_name": plan_name, "market_type": market_type},
                domain="magnacare_plan",
            )[:32],
            "plan_id_type": _clean_text(row.get("plan_id_type")) or None,
            "plan_market_type": market_type,
            "plan_name": plan_name or None,
        }
    ]


def _magnacare_result_rows(html_text: str) -> list[dict[str, Any]]:
    result_rows: list[dict[str, Any]] = []
    for row_match in re.finditer(
        r"<tr\b(?P<attrs>[^>]*)>(?P<body>.*?)</tr>",
        html_text or "",
        flags=re.I | re.S,
    ):
        attrs = row_match.group("attrs") or ""
        if "default" not in attrs.lower():
            continue
        body = row_match.group("body") or ""
        columns = [
            _strip_html_tags(match.group("body") or "")
            for match in re.finditer(r"<td\b[^>]*>(?P<body>.*?)</td>", body, flags=re.I | re.S)
        ]
        link_match = re.search(r"<a\b(?P<attrs>[^>]*)>", body, flags=re.I | re.S)
        if len(columns) < 7 or not link_match:
            continue
        link_attrs = _magnacare_html_attrs(link_match.group("attrs") or "")
        run_history_id = _clean_text(link_attrs.get("data-rhid"))
        result_rows.append(
            {
                "plan_id_type": columns[0],
                "plan_market_type": columns[1],
                "plan_id": columns[2],
                "plan_name": columns[3],
                "network_name": columns[4] or link_attrs.get("data-network"),
                "file_type_label": columns[5],
                "file_size": columns[6] or link_attrs.get("data-fsize"),
                "run_history_id": run_history_id,
                "file_name": _clean_text(link_attrs.get("data-fname")),
                "file_version": _clean_text(link_attrs.get("data-fversion")),
                "external_url": _clean_text(link_attrs.get("data-href")),
                "raw_ere": _clean_text(link_attrs.get("data-ere")),
            }
        )
    return result_rows


def _magnacare_target_key(row: dict[str, Any]) -> tuple[str, str, str, str]:
    return (
        _clean_text(row.get("run_history_id")),
        _clean_text(row.get("file_name")).lower(),
        _clean_text(row.get("network_name")).lower(),
        _clean_text(row.get("file_type_label")).lower(),
    )


def _magnacare_search_term_variants(value: Any) -> list[str]:
    text = _clean_text(value)
    if not text:
        return []
    spaced = re.sub(r"[_-]+", " ", text).strip()
    variants = [spaced or text]
    dba_match = re.search(r"\bdba\s+(?P<alias>.+)$", spaced, flags=re.I)
    if dba_match:
        variants.append(dba_match.group("alias").strip())
    if text != spaced:
        variants.append(text)
    return variants


def _magnacare_search_terms(source: dict[str, Any], resolver: dict[str, Any]) -> list[str]:
    metadata = dict((source or {}).get("metadata_json") or {})
    raw_value = metadata.get("raw")
    raw_metadata = raw_value if isinstance(raw_value, dict) else {}
    candidate_search_terms: list[str] = []
    for item in (
        metadata.get("target_payer_query"),
        raw_metadata.get("target_payer_query"),
        *(metadata.get("plan_names") or []),
    ):
        candidate_search_terms.extend(_magnacare_search_term_variants(item))
    candidate_search_terms.extend(resolver.get("search_terms") or ["magna", "employee", "benefit"])
    terms: list[str] = []
    seen_search_terms: set[str] = set()
    for item in candidate_search_terms:
        text = str(item or "").strip()
        key = text.lower()
        if not text or key in seen_search_terms:
            continue
        seen_search_terms.add(key)
        terms.append(text)
    return terms


async def _magnacare_grouped_results(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> dict[tuple[str, str, str, str], dict[str, Any]]:
    max_bytes = int(resolver.get("max_bytes") or 5 * 1024 * 1024)
    grouped_by_target_key: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    max_targets = _as_int(resolver.get("max_targets"))
    for search_term in _magnacare_search_terms(source_record, resolver):
        results_url = _magnacare_results_url(url, search_term)
        for result_row in _magnacare_result_rows(
            await discovery_attr("_fetch_text")(results_url, max_bytes=max_bytes, session=session)
        ):
            run_history_id = _clean_text(result_row.get("run_history_id"))
            if not run_history_id or run_history_id == "0":
                continue
            file_name = _clean_text(result_row.get("file_name"))
            file_type = _magnacare_file_type(
                result_row.get("file_type_label"),
                result_row.get("network_name"),
                file_name,
            )
            if not file_name or not file_type:
                continue
            grouped_result = grouped_by_target_key.setdefault(
                _magnacare_target_key(result_row),
                {
                    "row": result_row,
                    "search_terms": set(),
                    "plan_info": [],
                    "plan_keys": set(),
                    "results_urls": set(),
                    "file_type": file_type,
                },
            )
            grouped_result["search_terms"].add(search_term)
            grouped_result["results_urls"].add(results_url)
            for plan in _magnacare_row_plan_info(result_row):
                plan_key = (
                    plan.get("plan_id"),
                    plan.get("plan_id_type"),
                    plan.get("plan_market_type"),
                    plan.get("plan_name"),
                )
                if plan_key in grouped_result["plan_keys"]:
                    continue
                grouped_result["plan_keys"].add(plan_key)
                grouped_result["plan_info"].append(plan)
        if max_targets and len(grouped_by_target_key) >= max_targets:
            break
    return grouped_by_target_key


async def _magnacare_crawl_target(
    source_record: dict[str, Any],
    url: str,
    resolver_type: str,
    grouped_result: dict[str, Any],
    ip_address: str,
    max_bytes: int,
    session: aiohttp.ClientSession,
) -> CrawlTarget | None:
    result_row = grouped_result["row"]
    run_history_id = _clean_text(result_row.get("run_history_id"))
    dynamic_download_url = _magnacare_download_url(url, run_history_id, ip_address)
    download_payload = await discovery_attr("_fetch_json")(dynamic_download_url, max_bytes=max_bytes, session=session)
    file_url = _clean_text(download_payload.get("Data") if isinstance(download_payload, dict) else "")
    if not file_url.startswith(("http://", "https://")):
        return None
    file_name = _clean_text(result_row.get("file_name")) or Path(urlsplit(file_url).path).name
    network_name = _clean_text(result_row.get("network_name"))
    file_type = grouped_result["file_type"]
    label = " - ".join(
        part
        for part in (
            network_name,
            _clean_text(result_row.get("file_type_label")) or file_type,
            file_name,
        )
        if part
    )
    return CrawlTarget(
        source=source_record,
        url=file_url,
        label=label,
        resolved_from_url=url,
        metadata={
            "resolver": resolver_type,
            "target_kind": "file_reference",
            "target_file_type": file_type,
            "container_format": _container_format(file_url),
            "plan_info": grouped_result["plan_info"],
            "network_name": network_name or None,
            "file_name": file_name,
            "file_size": _clean_text(result_row.get("file_size")) or None,
            "size_bytes": _parse_size_bytes(result_row.get("file_size")),
            "schema_version": _clean_text(result_row.get("file_version")) or None,
            "run_history_id": run_history_id,
            "dynamic_download_url": dynamic_download_url,
            "search_terms": sorted(grouped_result["search_terms"]),
            "results_urls": sorted(grouped_result["results_urls"]),
            "reporting_entity_name": "MagnaCare and Brighton administered plans",
            "reporting_entity_type": "third_party_administrator",
        },
    )


async def _resolve_magnacare_transparency_mrf(
    source_record: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve MagnaCare transparency search results into crawl targets."""
    grouped_by_target_key = await _magnacare_grouped_results(source_record, url, resolver, session)
    if not grouped_by_target_key:
        raise ValueError(f"no MagnaCare transparency MRF rows found for {url}")
    resolver_type = str(resolver.get("type") or "magnacare_transparency_mrf")
    max_bytes = int(resolver.get("max_bytes") or 5 * 1024 * 1024)
    ip_address = str(resolver.get("download_ip_address") or "127.0.0.1")
    max_targets = _as_int(resolver.get("max_targets"))
    crawl_targets: list[CrawlTarget] = []
    for grouped_result in list(grouped_by_target_key.values())[: max_targets or len(grouped_by_target_key)]:
        crawl_target = await _magnacare_crawl_target(
            source_record,
            url,
            resolver_type,
            grouped_result,
            ip_address,
            max_bytes,
            session,
        )
        if crawl_target is not None:
            crawl_targets.append(crawl_target)
    if not crawl_targets:
        raise ValueError(f"no downloadable MagnaCare transparency MRF files found for {url}")
    return crawl_targets


def _asr_group_number_from_url(url: str | None) -> str | None:
    query_params_by_name = {
        key.lower(): value for key, value in parse_qsl(urlsplit(str(url or "")).query, keep_blank_values=True)
    }
    group_number = str(query_params_by_name.get("groupnumber") or query_params_by_name.get("g") or "").strip()
    return group_number or None


def _crawl_target_context_metadata(crawl_target: CrawlTarget) -> dict[str, Any]:
    metadata = dict(crawl_target.metadata or {})
    source_metadata_dict = dict((crawl_target.source or {}).get("metadata_json") or {})
    group_number = (
        str(metadata.get("group_number") or metadata.get("group_id") or "").strip()
        or _asr_group_number_from_url(crawl_target.url)
        or _asr_group_number_from_url(crawl_target.resolved_from_url)
    )
    context_metadata_dict: dict[str, Any] = {}
    benefit_lines = _normalize_benefit_lines(
        _benefit_line_values(metadata.get("benefit_lines"))
        + _benefit_line_values(metadata.get("benefit_line"))
        + _benefit_line_values(source_metadata_dict.get("benefit_lines"))
        + _benefit_line_values(source_metadata_dict.get("benefit_line"))
    )
    if benefit_lines:
        context_metadata_dict["benefit_lines"] = list(benefit_lines)
        if len(benefit_lines) in {1}:
            context_metadata_dict["benefit_line"] = benefit_lines[0]
    if group_number:
        context_metadata_dict["group_id"] = group_number
        context_metadata_dict["group_number"] = group_number
    if crawl_target.label:
        context_metadata_dict["target_label"] = str(crawl_target.label)
    for key in (
        "client_id",
        "client_name",
        "company_name",
        "evidence_url",
        "employer_id",
        "employer_name",
        "employer_slug",
        "entity_slug",
        "plan_sponsor_name",
        "sponsor_name",
        "tpa_slug",
        "tpa_name",
        "ein",
        "plan_id",
        "plan_name",
    ):
        metadata_text = str(metadata.get(key) or "").strip()
        if metadata_text:
            context_metadata_dict[key] = metadata_text
    if not context_metadata_dict.get("company_name"):
        source_display_name = str((crawl_target.source or {}).get("display_name") or "").strip()
        if source_display_name:
            context_metadata_dict["company_name"] = source_display_name
    return context_metadata_dict


def _apply_crawl_context_to_file_rows(file_rows: list[dict[str, Any]], target: CrawlTarget) -> list[dict[str, Any]]:
    context = discovery_override("_crawl_target_context_metadata", _crawl_target_context_metadata)(target)
    target_plan_info = _metadata_plan_info(dict(target.metadata or {}))
    if not context and not target_plan_info:
        return file_rows
    annotated_rows: list[dict[str, Any]] = []
    for row in file_rows:
        metadata = dict(row.get("metadata_json") or {})
        for key, value in context.items():
            metadata.setdefault(key, value)
        if target_plan_info:
            metadata = _merge_crawl_target_plan_info(metadata, target_plan_info)
        annotated_rows.append({**row, "metadata_json": metadata})
    return annotated_rows


_apply_crawl_target_context_to_file_rows = _apply_crawl_context_to_file_rows


def _plan_info_match_key(plan: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(plan.get("plan_id") or "").strip().lower(),
        _clean_text(plan.get("plan_name")).lower(),
        str(plan.get("plan_market_type") or plan.get("market_type") or "").strip().lower(),
    )


def _merge_crawl_target_plan_info(metadata: dict[str, Any], target_plan_info: list[dict[str, Any]]) -> dict[str, Any]:
    plan_info = metadata.get("plan_info")
    if not isinstance(plan_info, list):
        return metadata
    target_by_key = {_plan_info_match_key(plan): plan for plan in target_plan_info if isinstance(plan, dict)}
    if not target_by_key:
        return metadata
    merged_plans: list[Any] = []
    has_changed = False
    for plan in plan_info:
        if not isinstance(plan, dict):
            merged_plans.append(plan)
            continue
        next_plan_by_field = dict(plan)
        target_plan = target_by_key.get(_plan_info_match_key(next_plan_by_field)) or {}
        for key in (
            "engine_plan_hash",
            "issuer_name",
            "plan_sponsor_name",
            "company_name",
        ):
            if not next_plan_by_field.get(key) and target_plan.get(key):
                next_plan_by_field[key] = target_plan[key]
                has_changed = True
        merged_plans.append(next_plan_by_field)
    if not has_changed:
        return metadata
    return {**metadata, "plan_info": merged_plans}


def _asr_group_numbers_from_seed_list(seed_list_name: str | None) -> list[str]:
    return [row["group_number"] for row in _asr_seed_rows_from_seed_list(seed_list_name) if row.get("group_number")]


def _asr_seed_rows_from_seed_list(seed_list_name: str | None) -> list[dict[str, str]]:
    if not seed_list_name:
        return []
    seed_rows: list[dict[str, str]] = []
    for row in discovery_attr("_load_seed_list_rows")(seed_list_name):
        if str(row.get("status") or "").strip().lower() != "active":
            continue
        group_number = str(row.get("group_number") or "").strip()
        if not re.fullmatch(r"\d{4}", group_number):
            raise ValueError(f"ASR seed list {seed_list_name} contains a non-4-digit group number")
        seed_rows.append({**row, "group_number": group_number})
    return seed_rows


_ASR_SEED_CONTEXT_KEYS = (
    "company_name",
    "client_name",
    "employer_id",
    "employer_name",
    "employer_slug",
    "entity_slug",
    "ein",
    "plan_id",
    "plan_name",
    "plan_sponsor_name",
    "tpa_name",
    "tpa_slug",
    "evidence_url",
)


def _asr_seed_context_metadata(row: dict[str, Any]) -> dict[str, str]:
    metadata: dict[str, str] = {}
    for key in _ASR_SEED_CONTEXT_KEYS:
        value = str(row.get(key) or "").strip()
        if value:
            metadata[key] = value
    return metadata


def _asr_configured_group_numbers(resolver: dict[str, Any]) -> list[str]:
    group_numbers: list[str] = []
    group_numbers.extend(_asr_group_numbers_from_seed_list(str(resolver.get("seed_list") or "").strip() or None))
    group_numbers.extend(str(value).strip() for value in (resolver.get("group_numbers") or ()))
    for group_number in group_numbers:
        if group_number and not re.fullmatch(r"\d{4}", group_number):
            raise ValueError("ASR configured group numbers must be 4 digits")
    return group_numbers


def _asr_group_targets_for_source(url: str, resolver: dict[str, Any]) -> list[dict[str, Any]]:
    group_targets: list[dict[str, Any]] = []
    seen_group_numbers: set[str] = set()
    by_group: dict[str, dict[str, Any]] = {}

    def add_group(value: Any, metadata: dict[str, Any] | None = None) -> None:
        """Add a validated ASR group target, merging metadata for duplicates."""
        group_number = str(value or "").strip()
        if not group_number or group_number in seen_group_numbers:
            if group_number and metadata:
                by_group.get(group_number, {}).update(
                    {key: item for key, item in metadata.items() if item not in (None, "")}
                )
            return
        if not re.fullmatch(r"\d{4}", group_number):
            raise ValueError("ASR configured group numbers must be 4 digits")
        seen_group_numbers.add(group_number)
        target_by_field = {
            "group_number": group_number,
            **{key: item for key, item in (metadata or {}).items() if item not in (None, "")},
        }
        by_group[group_number] = target_by_field
        group_targets.append(target_by_field)

    add_group(_asr_group_number_from_url(url))
    for seed_row in _asr_seed_rows_from_seed_list(str(resolver.get("seed_list") or "").strip() or None):
        add_group(
            seed_row.get("group_number"),
            _asr_seed_context_metadata(seed_row),
        )
    for group_number in resolver.get("group_numbers") or ():
        if group_number and not re.fullmatch(r"\d{4}", str(group_number).strip()):
            raise ValueError("ASR configured group numbers must be 4 digits")
        add_group(group_number)
    return group_targets


def _asr_group_numbers_for_source(url: str, resolver: dict[str, Any]) -> list[str]:
    return [target["group_number"] for target in _asr_group_targets_for_source(url, resolver)]


def _asr_toc_url(base_url: str, resolver: dict[str, Any], group_number: str) -> str:
    toc_path = str(resolver.get("toc_path") or "/umbraco/surface/mrfdownload").strip()
    return (
        urljoin(_url_origin(base_url) + "/", toc_path.lstrip("/"))
        + "?"
        + urlencode({"fileType": "TableOfContents", "groupNumber": group_number})
    )


def _resolve_asr_health_benefits_mrf(
    source_record: dict[str, Any], url: str, resolver: dict[str, Any]
) -> list[CrawlTarget]:
    resolver_type = str(resolver.get("type") or "asr_health_benefits_mrf")
    crawl_targets: list[CrawlTarget] = []
    for group_target in _asr_group_targets_for_source(url, resolver):
        group_number = str(group_target["group_number"])
        context_metadata_by_field = {
            metadata_key: metadata_value
            for metadata_key, metadata_value in group_target.items()
            if metadata_key != "group_number" and metadata_value not in (None, "")
        }
        label = f"{source_record.get('display_name') or 'ASR Health Benefits'} group {group_number}"
        employer_label = (
            context_metadata_by_field.get("company_name")
            or context_metadata_by_field.get("employer_name")
            or context_metadata_by_field.get("client_name")
        )
        if employer_label:
            label = f"{label} - {employer_label}"
        crawl_targets.append(
            CrawlTarget(
                source=source_record,
                url=_asr_toc_url(url, resolver, group_number),
                label=label,
                resolved_from_url=url,
                metadata={
                    "resolver": resolver_type,
                    "target_file_type": "table-of-contents",
                    "group_number": group_number,
                    **context_metadata_by_field,
                },
            )
        )
    if not crawl_targets:
        raise ValueError("no ASR Health Benefits group numbers configured")
    return crawl_targets
