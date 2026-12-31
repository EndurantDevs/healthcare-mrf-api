# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""WebTPA, CMSTIC, and GitHub repository MRF discovery resolvers."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, urlencode, urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.html_links import _is_html_mrf_toc_url
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _mrf_file_plan_label,
    _parse_size_bytes,
    _plan_info_from_label,
)
from process.discovery.platform_classifier import (
    _container_format,
    _is_cmstic_keyed_toc_url,
    _is_direct_mrf_body_url,
    _is_direct_toc_url,
    _mrf_file_type_from_text,
)
from process.ext.utils import is_matching_host, normalized_url_hostname
from process.mrf_toc_spool import IncompleteToc


def _webtpa_api_base_url(url: str) -> str:
    parsed = urlsplit(str(url or "").strip())
    if not parsed.scheme or not parsed.netloc:
        raise ValueError(f"unsupported WebTPA MRF URL: {url}")
    return f"{parsed.scheme}://{parsed.netloc}/"


def _webtpa_plan_id(plan: dict[str, Any]) -> str | None:
    for key in ("mrfBenefitplanId", "benefitplanId", "planId", "id"):
        value = plan.get(key)
        if value not in (None, ""):
            return str(value)
    return None


def _webtpa_plan_name(plan: dict[str, Any]) -> str | None:
    for key in ("benefitplanNm", "benefitPlanName", "planName", "name"):
        value = _clean_text(plan.get(key))
        if value:
            return value
    return None


def _webtpa_file_id(record: dict[str, Any], file_type: str) -> str | None:
    keys = (
        ("mrfInNetworkRatesId", "inNetworkRatesId", "id")
        if file_type == "in-network"
        else ("mrfAllowedAmountsId", "allowedAmountsId", "id")
    )
    for key in keys:
        value = record.get(key)
        if value not in (None, ""):
            return str(value)
    return None


def _webtpa_record_location(record: dict[str, Any]) -> str | None:
    location = str(record.get("location") or record.get("url") or "").strip()
    return location if location.startswith(("http://", "https://")) else None


def _webtpa_record_target(
    source_record: dict[str, Any],
    *,
    plan: dict[str, Any],
    file_record: dict[str, Any],
    file_type: str,
    file_url: str,
    resolved_from_url: str,
) -> CrawlTarget | None:
    plan_id = _webtpa_plan_id(plan)
    plan_name = _webtpa_plan_name(plan)
    file_id = _webtpa_file_id(file_record, file_type)
    file_name = _clean_text(file_record.get("fileName") or file_record.get("name"))
    label = " - ".join(part for part in (plan_name, file_name) if part)
    plan_info_rows: list[dict[str, Any]] = []
    if plan_id or plan_name:
        plan_info_rows.append(
            {
                "plan_id": plan_id,
                "plan_id_type": "webtpa_mrf_benefitplan_id" if plan_id else None,
                "plan_name": plan_name,
            }
        )
    return CrawlTarget(
        source=source_record,
        url=file_url,
        label=label or file_name or plan_name or Path(urlsplit(file_url).path).name,
        resolved_from_url=resolved_from_url,
        metadata={
            "resolver": "webtpa_mrf_api",
            "target_kind": "file_reference",
            "target_file_type": file_type,
            "container_format": _container_format(file_url),
            "plan_info": plan_info_rows,
            "webtpa_plan_id": plan_id,
            "webtpa_file_id": file_id,
            "webtpa_file_name": file_name,
            "webtpa_record_type": file_record.get("type"),
        },
    )


def _webtpa_endpoint_specs(
    resolver: dict[str, Any],
) -> tuple[tuple[str, str, str], ...]:
    """Return the configured WebTPA file-list and location routes."""
    return (
        (
            "in-network",
            str(resolver.get("in_network_path_template") or "/machinereadablefile/plans/{plan_id}/in-network-rates"),
            str(
                resolver.get("in_network_location_path_template")
                or "/machinereadablefile/in-network-rates/{file_id}/location"
            ),
        ),
        (
            "allowed-amounts",
            str(
                resolver.get("allowed_amounts_path_template") or "/machinereadablefile/plans/{plan_id}/allowed-amounts"
            ),
            "",
        ),
    )


async def _webtpa_file_location(
    file_record: dict[str, Any],
    *,
    file_type: str,
    base_url: str,
    location_template: str,
    list_url: str,
    session: aiohttp.ClientSession,
) -> tuple[str | None, str]:
    """Resolve one WebTPA file record to its direct download location."""
    file_url = _webtpa_record_location(file_record)
    file_id = _webtpa_file_id(file_record, file_type)
    if file_url or file_type != "in-network" or not file_id:
        return file_url, list_url
    location_url = urljoin(
        base_url,
        location_template.format(file_id=quote(file_id)),
    )
    try:
        location_by_field = await discovery_attr("_fetch_json")(
            location_url,
            max_bytes=1024 * 1024,
            session=session,
        )
    except IncompleteToc:
        raise
    except Exception:
        location_by_field = {}
    if not isinstance(location_by_field, dict):
        return None, location_url
    return _webtpa_record_location(location_by_field), location_url


async def _webtpa_targets_for_plan(
    source_row_dict: dict[str, Any],
    plan: dict[str, Any],
    *,
    base_url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
    target_limit: int | None = None,
) -> list[CrawlTarget]:
    """Resolve supported targets, stopping before unnecessary API requests."""
    plan_id = _webtpa_plan_id(plan)
    if not plan_id:
        return []
    crawl_targets: list[CrawlTarget] = []
    for file_type, list_template, location_template in _webtpa_endpoint_specs(resolver):
        list_url = urljoin(base_url, list_template.format(plan_id=quote(plan_id)))
        file_records = await discovery_attr("_fetch_json_value")(
            list_url,
            max_bytes=int(resolver.get("max_bytes") or 50 * 1024 * 1024),
            session=session,
        )
        if not isinstance(file_records, list):
            continue
        for file_record in (api_entry for api_entry in file_records if isinstance(api_entry, dict)):
            file_url, resolved_from_url = await _webtpa_file_location(
                file_record,
                file_type=file_type,
                base_url=base_url,
                location_template=location_template,
                list_url=list_url,
                session=session,
            )
            if not file_url:
                continue
            crawl_target = _webtpa_record_target(
                source_row_dict,
                plan=plan,
                file_record=file_record,
                file_type=file_type,
                file_url=file_url,
                resolved_from_url=resolved_from_url,
            )
            if crawl_target:
                crawl_targets.append(crawl_target)
            if target_limit and len(crawl_targets) >= target_limit:
                return crawl_targets
    return crawl_targets


async def _resolve_webtpa_mrf_api(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    """Resolve WebTPA API responses into crawl targets."""
    base_url = _webtpa_api_base_url(url)
    plans_url = urljoin(base_url, str(resolver.get("plans_path") or ""))
    plans = await discovery_attr("_fetch_json_value")(
        plans_url,
        max_bytes=int(resolver.get("max_bytes") or 50 * 1024 * 1024),
        session=session,
    )
    if not isinstance(plans, list):
        raise ValueError(f"WebTPA plans endpoint did not return a list: {plans_url}")
    max_plans = _as_int(resolver.get("max_plans")) or len(plans)
    max_targets = _as_int(resolver.get("max_targets"))
    crawl_targets: list[CrawlTarget] = []
    for plan in [api_entry for api_entry in plans if isinstance(api_entry, dict)][:max_plans]:
        remaining_targets = max_targets - len(crawl_targets) if max_targets else None
        crawl_targets.extend(
            await _webtpa_targets_for_plan(
                source_row_dict,
                plan,
                base_url=base_url,
                resolver=resolver,
                session=session,
                target_limit=remaining_targets,
            )
        )
        if max_targets and len(crawl_targets) >= max_targets:
            return _dedupe_crawl_targets_by_url(crawl_targets)[:max_targets]
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no WebTPA MRF file targets found for {url}")
    return crawl_targets


def _cmstic_brand_from_url(url: str) -> str | None:
    parsed = urlsplit(str(url or ""))
    params = parse_qs(parsed.query)
    for key in ("brand", "brandCode"):
        values = params.get(key) or []
        for value in values:
            value = str(value or "").strip()
            if value:
                return value
    return None


def _cmstic_brand_candidates_from_url(url: str, resolver: dict[str, Any]) -> list[str]:
    host = normalized_url_hostname(url)
    brand = _cmstic_brand_from_url(url)
    if brand:
        return [brand]
    configured = resolver.get("default_brands_by_host")
    configured = configured if isinstance(configured, dict) else {}
    brands = configured.get(host) or configured.get(host.removeprefix("www."))
    if isinstance(brands, str):
        brands = [brands]
    if isinstance(brands, list):
        deduped_brands: list[str] = []
        seen_brands: set[str] = set()
        for item in brands:
            item = str(item or "").strip()
            if item and item not in seen_brands:
                seen_brands.add(item)
                deduped_brands.append(item)
        if deduped_brands:
            return deduped_brands
    if is_matching_host(host, "amerihealthnj.com"):
        return ["ahnj", "ahnjhmo"]
    if is_matching_host(host, "amerihealth.com"):
        return ["ahpa"]
    if is_matching_host(host, "ibx.com"):
        return ["qcc"]
    return []


def _cmstic_api_url(url: str, brand: str | None = None) -> str:
    urlsplit(str(url or ""))
    brand = str(brand or _cmstic_brand_from_url(url) or "").strip()
    if not brand:
        raise ValueError(f"CMSTIC URL is missing a brand parameter: {url}")
    if brand.lower() in {"ahnj", "ahnjhmo"}:
        base = "https://www.amerihealthnj.com/cmsticsvc/api/fi"
    elif brand.lower() == "ahpa":
        base = "https://www.amerihealth.com/cmsticsvc/api/fi"
    elif brand.lower() in {"qcc", "khpe", "bc", "iac"}:
        base = "https://www.ibx.com/cmsticsvc/api/fi"
    else:
        raise ValueError(f"unsupported CMSTIC host: {url}")
    return f"{base}?{urlencode({'brand': brand})}"


def _cmstic_keyed_toc_crawl_target(
    source_record: dict[str, Any],
    url: str,
    *,
    final_url: str,
    resolver: dict[str, Any],
    resolver_type: str,
) -> CrawlTarget | None:
    if not _is_cmstic_keyed_toc_url(url):
        return None
    if not discovery_override("_is_direct_toc_url", _is_direct_toc_url)(final_url):
        return None
    source_id = Path(urlsplit(str(url or "")).path.rstrip("/")).name
    toc_max_bytes = _parse_size_bytes(resolver.get("toc_max_bytes"))
    metadata = {
        "resolver": resolver_type,
        "target_kind": "toc_json",
        "target_file_type": "table-of-contents",
        "cmstic_source_id": source_id,
        "file_name": f"{source_id}_index.json" if source_id else None,
        "payer_name": source_record.get("display_name"),
    }
    if toc_max_bytes:
        metadata["target_max_bytes"] = toc_max_bytes
    return CrawlTarget(
        source=source_record,
        url=final_url,
        label=str(source_record.get("display_name") or source_id or ""),
        resolved_from_url=url,
        metadata=metadata,
    )


async def _resolve_cmstic_keyed_toc_redirect(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    if not _is_cmstic_keyed_toc_url(url):
        raise ValueError(f"unsupported CMSTIC keyed TOC URL: {url}")
    await discovery_attr("_assert_fetch_url_allowed")(url)
    async with session.head(url, allow_redirects=True, **discovery_attr("_request_ssl_kwargs")(url)) as resp:
        await discovery_attr("_assert_fetch_url_allowed")(str(resp.url))
        if resp.status >= 400:
            raise ValueError(f"CMSTIC keyed TOC redirect returned HTTP {resp.status}")
        final_url = str(resp.url)
        metadata = {
            "etag": resp.headers.get("ETag"),
            "last_modified": resp.headers.get("Last-Modified"),
            "content_length": resp.headers.get("Content-Length"),
            "content_type": resp.headers.get("Content-Type"),
        }
    crawl_target = _cmstic_keyed_toc_crawl_target(
        source_row_dict,
        url,
        final_url=final_url,
        resolver=resolver,
        resolver_type=str(resolver.get("type") or "cmstic_keyed_toc_redirect"),
    )
    if not crawl_target:
        raise ValueError(f"CMSTIC keyed TOC redirect did not resolve to a TOC: {url}")
    return [
        CrawlTarget(
            source=crawl_target.source,
            url=crawl_target.url,
            label=crawl_target.label,
            resolved_from_url=crawl_target.resolved_from_url,
            metadata={
                **crawl_target.metadata,
                **{key: metadata_value for key, metadata_value in metadata.items() if metadata_value},
            },
        )
    ]


def _cmstic_target_from_payload(
    source: dict[str, Any],
    payload: dict[str, Any],
    *,
    api_url: str,
    resolver_type: str,
) -> CrawlTarget | None:
    file_url = str(payload.get("url") or payload.get("href") or "").strip()
    if not file_url.startswith(("http://", "https://")):
        return None
    label = _clean_text(payload.get("name")) or Path(urlsplit(file_url).path).name
    if not _is_html_mrf_toc_url(file_url, label):
        return None
    return CrawlTarget(
        source=source,
        url=file_url,
        label=label,
        resolved_from_url=api_url,
        metadata={
            "resolver": resolver_type,
            "target_kind": "toc_json",
            "target_file_type": "table-of-contents",
            "container_format": _container_format(file_url),
            "cmstic_name": payload.get("name"),
            "cmstic_brand": _cmstic_brand_from_url(api_url),
        },
    )


async def _resolve_cmstic_file_info(
    source: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    targets: list[CrawlTarget] = []
    for brand in _cmstic_brand_candidates_from_url(url, resolver):
        api_url = _cmstic_api_url(url, brand)
        payload = await discovery_attr("_fetch_json")(
            api_url,
            max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
            session=session,
        )
        target = _cmstic_target_from_payload(source, payload, api_url=api_url, resolver_type="cmstic_file_info")
        if target:
            targets.append(target)
    targets = _dedupe_crawl_targets_by_url(targets)
    if not targets:
        raise ValueError(f"CMSTIC file-info response did not include a TOC: {url}")
    return targets


def _github_repo_parts_from_url(
    url: str | None,
) -> tuple[str, str, str | None, str | None]:
    parsed = urlsplit(str(url or "").strip())
    if parsed.netloc.lower() != "github.com":
        raise ValueError(f"unsupported GitHub MRF URL: {url}")
    parts = [part for part in parsed.path.strip("/").split("/") if part]
    if len(parts) < 2:
        raise ValueError(f"GitHub MRF URL must include owner and repo: {url}")
    owner, repo = parts[0], parts[1]
    branch: str | None = None
    path_prefix: str | None = None
    if len(parts) >= 4 and parts[2] in {"tree", "blob"}:
        branch = parts[3]
        if len(parts) > 4:
            path_prefix = "/".join(parts[4:]).strip("/") or None
    return owner, repo, branch, path_prefix


def _github_raw_url(owner: str, repo: str, branch: str, path: str) -> str:
    escaped_path = quote(path.strip("/"), safe="/")
    return f"https://raw.githubusercontent.com/{owner}/{repo}/{quote(branch, safe='')}/{escaped_path}"


def _github_mrf_plan_label(path: str) -> str | None:
    return _mrf_file_plan_label(path)


def _github_tree_mrf_target(
    source_record: dict[str, Any],
    *,
    owner: str,
    repo: str,
    branch: str,
    tree_entry: dict[str, Any],
    tree_url: str,
    resolver_type: str,
) -> CrawlTarget | None:
    if str(tree_entry.get("type") or "").lower() != "blob":
        return None
    path = str(tree_entry.get("path") or "").strip()
    if not path:
        return None
    raw_url = _github_raw_url(owner, repo, branch, path)
    label = _github_mrf_plan_label(path) or Path(path).name
    file_type: str | None = None
    target_kind: str | None = None
    if _is_html_mrf_toc_url(raw_url, label):
        file_type = "table-of-contents"
        target_kind = "toc_json"
    elif _is_direct_mrf_body_url(raw_url):
        file_type = _mrf_file_type_from_text(raw_url, label)
        target_kind = "file_reference"
    if not file_type or not target_kind:
        return None
    plan_info = _plan_info_from_label(label)
    return CrawlTarget(
        source=source_record,
        url=raw_url,
        label=label,
        resolved_from_url=tree_url,
        metadata={
            "resolver": resolver_type,
            "target_kind": target_kind,
            "target_file_type": file_type,
            "container_format": _container_format(raw_url),
            "github_owner": owner,
            "github_repo": repo,
            "github_branch": branch,
            "github_path": path,
            "github_sha": tree_entry.get("sha"),
            "blob_size": tree_entry.get("size"),
            "plan_info": plan_info,
        },
    )


async def _resolve_github_repo_mrf(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    resolver_type = str(resolver.get("type") or "github_repo_mrf_tree")
    owner, repo, branch, path_prefix = _github_repo_parts_from_url(url)
    repo_url = f"https://api.github.com/repos/{owner}/{repo}"
    if not branch:
        repo_payload = await discovery_attr("_fetch_json")(
            repo_url,
            max_bytes=int(resolver.get("repo_max_bytes") or 1024 * 1024),
            session=session,
        )
        branch = str(repo_payload.get("default_branch") or "main").strip() or "main"
    tree_url = f"https://api.github.com/repos/{owner}/{repo}/git/trees/{quote(branch, safe='')}?recursive=1"
    tree_payload = await discovery_attr("_fetch_json")(
        tree_url,
        max_bytes=int(resolver.get("tree_max_bytes") or 50 * 1024 * 1024),
        session=session,
    )
    tree = tree_payload.get("tree")
    if not isinstance(tree, list):
        raise ValueError(f"GitHub MRF tree response did not include file list for {owner}/{repo}")
    crawl_targets: list[CrawlTarget] = []
    prefix = (path_prefix or "").strip("/")
    for tree_entry in tree:
        if not isinstance(tree_entry, dict):
            continue
        path = str(tree_entry.get("path") or "")
        if prefix and path != prefix and not path.startswith(f"{prefix}/"):
            continue
        crawl_target = _github_tree_mrf_target(
            source_row_dict,
            owner=owner,
            repo=repo,
            branch=branch,
            tree_entry=tree_entry,
            tree_url=tree_url,
            resolver_type=resolver_type,
        )
        if crawl_target:
            crawl_targets.append(crawl_target)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no GitHub MRF files found for {owner}/{repo}")
    return crawl_targets
