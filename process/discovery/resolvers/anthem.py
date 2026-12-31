# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Anthem S3 employer search and monthly TOC MRF discovery resolver."""

from __future__ import annotations

import datetime as dt
import html
import re
from collections.abc import Iterable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_logger, discovery_override
from process.discovery.html_links import (
    _embedded_http_urls,
    _html_link_candidates,
)
from process.discovery.models import (
    CrawlTarget,
    _add_months,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _domain,
    _source_target_payer_query,
    _utc_now,
)
from process.discovery.platform_classifier import _container_format
from process.discovery.target_filtering import (
    _source_private_context_values,
    _source_query_context_metadata,
    _source_query_context_text,
)
from process.ext.utils import is_matching_host
from process.mrf_toc_spool import IncompleteToc


async def _resolve_anthem_s3_context_files(
    source_row: dict[str, Any],
    resolver_by_key: dict[str, Any],
    toc_patterns: list[tuple[str, str, str]],
    base_url: str,
    source_url: str,
    session: aiohttp.ClientSession,
) -> list[CrawlTarget] | None:
    employer_ein = _source_query_context_text(source_row, "query_context_employer_ein")
    employer_names = _anthem_s3_employer_name_queries(source_row)
    if not employer_ein and not employer_names:
        return None
    current_catalog_targets = _anthem_s3_toc_targets(
        source_row,
        base_url,
        toc_patterns,
        {**resolver_by_key, "month_offsets": [0]},
        source_url=source_url,
    )
    lookup_context = AnthemLookupContext(
        base_url=base_url,
        prefix=toc_patterns[0][0] if toc_patterns else "anthem",
        catalog_url=(current_catalog_targets[0].url if current_catalog_targets else None),
        resolver_by_key=resolver_by_key,
        source_url=source_url,
        session=session,
    )
    return await discovery_override("_resolve_anthem_s3_context", _resolve_anthem_s3_context)(
        source_row,
        employer_ein=employer_ein,
        employer_names=employer_names,
        lookup_context=lookup_context,
    )


async def _resolve_anthem_s3_mrf(
    source_row: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    html_text = await discovery_attr("_fetch_text")(
        url, max_bytes=int(resolver.get("max_bytes") or 1024 * 1024), session=session
    )
    script_urls = [
        str(candidate.get("url") or "")
        for candidate in discovery_override("_html_link_candidates", _html_link_candidates)(html_text, base_url=url)
        if urlsplit(str(candidate.get("url") or "")).path.endswith(".js")
        and "script" in Path(urlsplit(str(candidate.get("url") or "")).path).name.lower()
    ]
    configured_script = str(resolver.get("script_path") or "").strip()
    if configured_script:
        script_urls.append(urljoin(url, configured_script))
    script_text = ""
    for script_url in dict.fromkeys(script_urls):
        try:
            script_text = await discovery_attr("_fetch_text")(
                script_url, max_bytes=int(resolver.get("max_bytes") or 1024 * 1024), session=session
            )
            if script_text:
                break
        except IncompleteToc:
            raise
        except Exception as exc:
            discovery_logger().warning("Anthem S3 script fetch failed (%s)", type(exc).__name__)
            continue
    bases = discovery_override("_anthem_s3_bases_from_script", _anthem_s3_bases_from_script)(script_text)
    for status_url in discovery_override("_anthem_s3_status_urls_from_script", _anthem_s3_status_urls_from_script)(
        script_text
    ):
        head = await discovery_attr("_head_url")(status_url, session)
        if str(head.get("status") or "") == "ok":
            bases.insert(0, status_url.rsplit("/", 1)[0] + "/")
            break
    if not bases:
        bases = ["https://antm-pt-prod-dataz-nogbd-nophi-us-east1.s3.amazonaws.com/"]
    patterns = discovery_override("_anthem_s3_toc_patterns_from_script", _anthem_s3_toc_patterns_from_script)(
        script_text, source_url=url
    )
    context_targets = await discovery_override("_resolve_anthem_s3_context_files", _resolve_anthem_s3_context_files)(
        source_row, resolver, patterns, bases[0], url, session
    )
    if context_targets is not None:
        return context_targets
    crawl_targets = discovery_override("_anthem_s3_toc_targets", _anthem_s3_toc_targets)(
        source_row,
        bases[0],
        patterns,
        resolver,
        source_url=url,
    )
    if not crawl_targets:
        raise ValueError(f"no Anthem S3 TOC targets resolved for {url}")
    return crawl_targets


@dataclass(frozen=True)
class AnthemLookupContext:
    """Runtime URLs and limits shared by one employer lookup."""

    base_url: str
    prefix: str
    catalog_url: str | None
    resolver_by_key: dict[str, Any]
    source_url: str
    session: aiohttp.ClientSession | None


def _anthem_s3_employer_file_type(section_name: str) -> str | None:
    normalized = _clean_text(section_name).lower()
    if "out-of-network" in normalized or "allowed amount" in normalized:
        return "allowed-amounts"
    if "in-network" in normalized or "out-of-area" in normalized:
        return "in-network"
    return None


def _anthem_s3_employer_name_queries(source_row: dict[str, Any]) -> tuple[str, ...]:
    """Return private employer names suitable for Anthem's name index."""
    query_values = [
        _source_target_payer_query(source_row),
        _source_query_context_text(source_row, "query_context_employer_name"),
        *_source_private_context_values(source_row, "query_context_employer_aliases"),
    ]
    queries_by_key: dict[str, str] = {}
    for query_value in query_values:
        query = _clean_text(query_value)
        if query:
            queries_by_key.setdefault(query.lower(), query)
    return tuple(queries_by_key.values())


def _anthem_s3_name_index_key(query: str) -> str:
    normalized_query = _clean_text(query).lower()
    if normalized_query and "a" <= normalized_query[0] <= "z":
        return normalized_query[0]
    return "others"


def _anthem_s3_name_index_matches(
    name_index: dict[str, Any],
    queries: Iterable[str],
    *,
    index_url: str,
) -> list[dict[str, str]]:
    """Select valid EIN records using Anthem's case-insensitive substring rule."""
    normalized_queries = tuple(
        query for query in (_clean_text(query_value).lower() for query_value in queries) if query
    )
    matches_by_ein: dict[str, dict[str, str]] = {}
    for raw_record in name_index.get("namesearch") or []:
        if not isinstance(raw_record, dict):
            continue
        employer_name = _clean_text(raw_record.get("name"))
        normalized_name = employer_name.lower()
        if not employer_name or not any(query in normalized_name for query in normalized_queries):
            continue
        ein_digits = "".join(character for character in _clean_text(raw_record.get("ein")) if character.isdigit())
        if len(ein_digits) != 9:
            continue
        matches_by_ein.setdefault(
            ein_digits,
            {
                "ein": ein_digits,
                "name": employer_name,
                "name_index_url": index_url,
            },
        )
    return list(matches_by_ein.values())


async def _fetch_anthem_s3_name_matches(
    base_url: str,
    employer_names: Iterable[str],
    resolver_by_key: dict[str, Any],
    session: aiohttp.ClientSession | None,
) -> list[dict[str, str]]:
    minimum_length = _as_int(resolver_by_key.get("name_query_min_length")) or 3
    queries_by_index: dict[str, list[str]] = {}
    for employer_name in employer_names:
        normalized_name = _clean_text(employer_name)
        if len(normalized_name) < minimum_length:
            continue
        index_key = _anthem_s3_name_index_key(normalized_name)
        queries_by_index.setdefault(index_key, []).append(normalized_name)

    max_bytes = _as_int(resolver_by_key.get("name_index_max_bytes")) or 5 * 1024 * 1024
    max_matches = _as_int(resolver_by_key.get("max_name_matches")) or 50
    matches_by_ein: dict[str, dict[str, str]] = {}
    for index_key, index_queries in queries_by_index.items():
        index_url = urljoin(base_url.rstrip("/") + "/", f"namesearch/{index_key}.json")
        try:
            name_index = await discovery_attr("_fetch_json")(
                index_url,
                max_bytes=max_bytes,
                session=session,
            )
        except IncompleteToc:
            raise
        except (TimeoutError, aiohttp.ClientError, ValueError) as exc:
            raise ValueError(f"Anthem name index fetch failed for {index_url}") from exc
        for match in _anthem_s3_name_index_matches(
            name_index,
            index_queries,
            index_url=index_url,
        ):
            if match["ein"] in matches_by_ein:
                continue
            if len(matches_by_ein) >= max_matches:
                raise ValueError("Anthem name index result exceeds configured match limit")
            matches_by_ein[match["ein"]] = match
    return list(matches_by_ein.values())


def _anthem_s3_employer_identity(
    source_row: dict[str, Any],
    *,
    matched_employer_name: str | None = None,
    matched_ein: str | None = None,
) -> tuple[dict[str, Any], str, str, list[dict[str, Any]]]:
    context_by_key = _source_query_context_metadata(source_row)
    employer_name = _clean_text(
        context_by_key.get("employer_name") or _source_target_payer_query(source_row) or source_row.get("display_name")
    )
    employer_ein = _clean_text(
        context_by_key.get("ein") or _source_query_context_text(source_row, "query_context_employer_ein")
    )
    resolved_employer_name = _clean_text(matched_employer_name) or employer_name
    resolved_ein = _clean_text(matched_ein) or employer_ein
    plan_id = "".join(character for character in resolved_ein if character.isdigit())
    plan_records = [
        {
            "plan_id": plan_id or None,
            "plan_id_type": "ein" if plan_id else None,
            "plan_market_type": "group",
            "plan_name": resolved_employer_name,
            "plan_sponsor_name": resolved_employer_name,
            "issuer_name": source_row.get("display_name"),
        }
    ]
    return context_by_key, employer_name, employer_ein, plan_records


def _anthem_s3_employer_target_metadata(
    source_row: dict[str, Any],
    employer_result: dict[str, Any],
    *,
    lookup_url: str,
    lookup_context: AnthemLookupContext,
    matched_employer_name: str | None = None,
    matched_ein: str | None = None,
    name_index_url: str | None = None,
) -> tuple[dict[str, Any], str]:
    context_by_key, employer_name, employer_ein, plan_records = _anthem_s3_employer_identity(
        source_row,
        matched_employer_name=matched_employer_name,
        matched_ein=matched_ein,
    )
    resolved_employer_name = _clean_text(matched_employer_name) or employer_name
    resolved_ein = _clean_text(matched_ein) or employer_ein
    employer_match_by_key = {
        "name": resolved_employer_name,
        "ein": resolved_ein,
        "lookup_url": lookup_url,
        "name_index_url": name_index_url,
    }
    target_metadata_by_key = {
        **context_by_key,
        "resolver": "anthem_s3_employer_ein",
        "target_kind": "file_reference",
        "query_context_match": True,
        "query_context_match_scope": "employer_identity",
        "anthem_employer_lookup_url": lookup_url,
        "anthem_name_index_url": name_index_url,
        "anthem_catalog_url": lookup_context.catalog_url,
        "anthem_landing_url": lookup_context.source_url,
        "anthem_last_updated": employer_result.get("lastupdated"),
        "anthem_matched_employer_name": resolved_employer_name,
        "anthem_matched_ein": resolved_ein,
        "anthem_requested_employer_name": employer_name,
        "anthem_requested_ein": employer_ein,
        "anthem_employer_matches": [employer_match_by_key],
        "company_name": resolved_employer_name,
        "employer_name": resolved_employer_name,
        "ein": resolved_ein,
        "plan_info": plan_records,
    }
    return target_metadata_by_key, employer_name


def _anthem_s3_employer_targets(
    source_row: dict[str, Any],
    employer_result: dict[str, Any],
    *,
    lookup_url: str,
    lookup_context: AnthemLookupContext,
    matched_employer_name: str | None = None,
    matched_ein: str | None = None,
    name_index_url: str | None = None,
) -> list[CrawlTarget]:
    """Build employer-scoped MRF targets from an Anthem EIN lookup result."""
    target_metadata_by_key, employer_name = _anthem_s3_employer_target_metadata(
        source_row,
        employer_result,
        lookup_url=lookup_url,
        lookup_context=lookup_context,
        matched_employer_name=matched_employer_name,
        matched_ein=matched_ein,
        name_index_url=name_index_url,
    )
    max_targets = _as_int(lookup_context.resolver_by_key.get("max_targets")) or 1000
    crawl_targets: list[CrawlTarget] = []
    seen_urls: set[str] = set()
    for section_name, raw_items in employer_result.items():
        file_type = _anthem_s3_employer_file_type(str(section_name))
        if not file_type or not isinstance(raw_items, list):
            continue
        for raw_item in raw_items:
            if not isinstance(raw_item, dict):
                continue
            target_url = str(raw_item.get("url") or "").strip()
            if not target_url:
                continue
            key = _canonical_or_none(target_url) or target_url
            if key in seen_urls:
                continue
            seen_urls.add(key)
            label = _clean_text(raw_item.get("displayname")) or Path(urlsplit(target_url).path).name
            crawl_targets.append(
                CrawlTarget(
                    source=source_row,
                    url=target_url,
                    label=label or employer_name,
                    resolved_from_url=lookup_url,
                    metadata={
                        **target_metadata_by_key,
                        "target_file_type": file_type,
                        "container_format": _container_format(target_url),
                        "anthem_result_section": section_name,
                    },
                )
            )
            if len(crawl_targets) >= max_targets:
                return crawl_targets
    return crawl_targets


async def _resolve_anthem_s3_employer_files(
    source_row: dict[str, Any],
    *,
    employer_ein: str,
    lookup_context: AnthemLookupContext,
    matched_employer_name: str | None = None,
    name_index_url: str | None = None,
) -> list[CrawlTarget]:
    ein_digits = "".join(character for character in employer_ein if character.isdigit())
    if len(ein_digits) != 9:
        raise ValueError(f"invalid Anthem employer EIN: {employer_ein!r}")
    lookup_url = urljoin(
        lookup_context.base_url.rstrip("/") + "/",
        f"{lookup_context.prefix.strip('/')}/{ein_digits}.json",
    )
    try:
        employer_result = await discovery_attr("_fetch_json")(
            lookup_url,
            max_bytes=int(lookup_context.resolver_by_key.get("max_bytes") or 1024 * 1024),
            session=lookup_context.session,
        )
    except IncompleteToc:
        raise
    except (TimeoutError, aiohttp.ClientError, ValueError) as exc:
        raise ValueError(f"no current Anthem employer MRF result for EIN {employer_ein}") from exc
    crawl_targets = _anthem_s3_employer_targets(
        source_row,
        employer_result,
        lookup_url=lookup_url,
        lookup_context=lookup_context,
        matched_employer_name=matched_employer_name,
        matched_ein=ein_digits,
        name_index_url=name_index_url,
    )
    if not crawl_targets:
        raise ValueError(f"Anthem employer MRF result for EIN {employer_ein} has no file links")
    return crawl_targets


def _merge_anthem_plan_records(
    existing_records: Iterable[Any], incoming_records: Iterable[Any]
) -> list[dict[str, Any]]:
    """Merge plan records by their stable employer identity fields."""
    plan_records = [record for record in existing_records if isinstance(record, dict)]
    plan_keys = {
        (
            plan.get("plan_id"),
            plan.get("plan_name"),
            plan.get("plan_sponsor_name"),
        )
        for plan in plan_records
    }
    for plan in incoming_records:
        if not isinstance(plan, dict):
            continue
        plan_key = (
            plan.get("plan_id"),
            plan.get("plan_name"),
            plan.get("plan_sponsor_name"),
        )
        if plan_key not in plan_keys:
            plan_records.append(plan)
            plan_keys.add(plan_key)
    return plan_records


def _merge_anthem_employer_matches(
    existing_matches: Iterable[Any], incoming_matches: Iterable[Any]
) -> list[dict[str, Any]]:
    """Merge employer match records by current EIN."""
    employer_matches = [match for match in existing_matches if isinstance(match, dict)]
    known_match_eins = {match.get("ein") for match in employer_matches}
    for employer_match in incoming_matches:
        if not isinstance(employer_match, dict):
            continue
        if employer_match.get("ein") not in known_match_eins:
            employer_matches.append(employer_match)
            known_match_eins.add(employer_match.get("ein"))
    return employer_matches


def _anthem_employer_match_values(employer_matches: Iterable[dict[str, Any]], key: str) -> list[str]:
    """Return distinct non-empty values from employer match records."""
    return list(dict.fromkeys(_clean_text(match.get(key)) for match in employer_matches if _clean_text(match.get(key))))


def _apply_anthem_merged_identity(
    metadata_by_key: dict[str, Any], employer_matches: list[dict[str, Any]]
) -> dict[str, Any]:
    """Replace first-match scalars with complete merged identity metadata."""
    match_names = _anthem_employer_match_values(employer_matches, "name")
    match_eins = _anthem_employer_match_values(employer_matches, "ein")
    lookup_urls = _anthem_employer_match_values(employer_matches, "lookup_url")
    name_index_urls = _anthem_employer_match_values(employer_matches, "name_index_url")
    metadata_by_key["anthem_matched_employer_names"] = match_names
    metadata_by_key["anthem_matched_eins"] = match_eins
    metadata_by_key["anthem_employer_lookup_urls"] = lookup_urls
    metadata_by_key["anthem_name_index_urls"] = name_index_urls
    if len(match_names) == 1:
        metadata_by_key["anthem_matched_employer_name"] = match_names[0]
        metadata_by_key["company_name"] = match_names[0]
        metadata_by_key["employer_name"] = match_names[0]
    else:
        metadata_by_key.pop("anthem_matched_employer_name", None)
        requested_name = _clean_text(metadata_by_key.get("anthem_requested_employer_name"))
        for name_key in ("company_name", "employer_name"):
            if requested_name:
                metadata_by_key[name_key] = requested_name
            else:
                metadata_by_key.pop(name_key, None)
    if len(match_eins) == 1:
        metadata_by_key["anthem_matched_ein"] = match_eins[0]
        metadata_by_key["ein"] = match_eins[0]
    else:
        metadata_by_key.pop("anthem_matched_ein", None)
        metadata_by_key.pop("ein", None)
    for scalar_key, scalar_values in (
        ("anthem_employer_lookup_url", lookup_urls),
        ("anthem_name_index_url", name_index_urls),
    ):
        if len(scalar_values) == 1:
            metadata_by_key[scalar_key] = scalar_values[0]
        else:
            metadata_by_key.pop(scalar_key, None)
    return metadata_by_key


def _merge_anthem_target_metadata(
    existing_metadata: dict[str, Any], incoming_metadata: dict[str, Any]
) -> dict[str, Any]:
    """Merge plans and identity provenance for one shared MRF URL."""
    metadata_by_key = dict(existing_metadata)
    plan_records = _merge_anthem_plan_records(
        metadata_by_key.get("plan_info") or [],
        incoming_metadata.get("plan_info") or [],
    )
    employer_matches = _merge_anthem_employer_matches(
        metadata_by_key.get("anthem_employer_matches") or [],
        incoming_metadata.get("anthem_employer_matches") or [],
    )
    metadata_by_key["plan_info"] = plan_records
    metadata_by_key["anthem_employer_matches"] = employer_matches
    return _apply_anthem_merged_identity(metadata_by_key, employer_matches)


def _merge_anthem_s3_employer_targets(
    crawl_targets: Iterable[CrawlTarget],
) -> list[CrawlTarget]:
    """Merge shared carrier files without discarding matched employer plans."""
    targets_by_url: dict[str, CrawlTarget] = {}
    for crawl_target in crawl_targets:
        target_key = _canonical_or_none(crawl_target.url) or crawl_target.url
        existing_target = targets_by_url.get(target_key)
        if existing_target is None:
            targets_by_url[target_key] = crawl_target
            continue
        metadata_by_key = _merge_anthem_target_metadata(
            dict(existing_target.metadata or {}),
            dict(crawl_target.metadata or {}),
        )
        targets_by_url[target_key] = CrawlTarget(
            source=existing_target.source,
            url=existing_target.url,
            label=existing_target.label,
            resolved_from_url=(
                metadata_by_key.get("anthem_catalog_url")
                or metadata_by_key.get("anthem_landing_url")
                or existing_target.resolved_from_url
            ),
            metadata=metadata_by_key,
        )
    return list(targets_by_url.values())


async def _resolve_configured_anthem_s3_targets(
    source_row: dict[str, Any],
    employer_ein: str,
    lookup_context: AnthemLookupContext,
) -> list[CrawlTarget]:
    """Resolve a trusted configured EIN when it is valid and current."""
    configured_ein = "".join(character for character in employer_ein if character.isdigit())
    if len(configured_ein) != 9:
        return []
    try:
        return await discovery_override("_resolve_anthem_s3_employer_files", _resolve_anthem_s3_employer_files)(
            source_row,
            employer_ein=configured_ein,
            lookup_context=lookup_context,
        )
    except IncompleteToc:
        raise
    except ValueError:
        return []


def _mark_anthem_name_index_fallback(
    crawl_targets: Iterable[CrawlTarget],
) -> list[CrawlTarget]:
    """Mark direct-EIN results used while the optional name index was unavailable."""
    return [
        replace(
            crawl_target,
            metadata={
                **dict(crawl_target.metadata or {}),
                "anthem_name_index_status": "unavailable_direct_ein_fallback",
            },
        )
        for crawl_target in crawl_targets
    ]


def _strict_anthem_context_ein(
    source_row: dict[str, Any],
    configured_ein: str,
) -> str:
    """Return the trusted EIN when the private context requests exact lookup."""
    lookup_type = re.sub(
        r"[^a-z0-9]+",
        "_",
        _source_query_context_text(
            source_row,
            "query_context_lookup_type",
        ).lower(),
    ).strip("_")
    ein_digits = "".join(character for character in configured_ein if character.isdigit())
    if lookup_type == "employer_ein" and len(ein_digits) == 9:
        return ein_digits
    return ""


def _anthem_name_matches_for_context(
    source_row: dict[str, Any],
    configured_ein: str,
    name_matches: Iterable[dict[str, str]],
) -> tuple[str, list[dict[str, str]]]:
    """Restrict exact-EIN contexts while preserving normal name expansion."""
    strict_ein = _strict_anthem_context_ein(source_row, configured_ein)
    eligible_matches = list(name_matches)
    if strict_ein:
        eligible_matches = [name_match for name_match in eligible_matches if name_match["ein"] == strict_ein]
    return strict_ein, eligible_matches


def _anthem_candidate_matches(
    *,
    direct_targets: list[CrawlTarget],
    employer_ein: str,
    strict_ein: str,
    name_matches: Iterable[dict[str, str]],
) -> tuple[dict[str, dict[str, str]], set[str]]:
    """Validate resolved employer candidates before fetching their file lists."""
    candidates_by_ein = {name_match["ein"]: name_match for name_match in name_matches}
    indexed_eins = set(candidates_by_ein)
    if candidates_by_ein or direct_targets:
        return candidates_by_ein, indexed_eins
    if strict_ein:
        raise ValueError(f"no current Anthem employer MRF result for configured EIN {employer_ein}")
    if employer_ein:
        raise ValueError("no current Anthem employer MRF results matched context")
    raise ValueError("no current Anthem employer name-index match")


async def _resolve_anthem_candidate_targets(
    source_row: dict[str, Any],
    candidate_matches: Iterable[dict[str, str]],
    indexed_eins: set[str],
    lookup_context: AnthemLookupContext,
) -> list[CrawlTarget]:
    """Fetch every name-index candidate without accepting partial results."""
    resolved_targets: list[CrawlTarget] = []
    for candidate_match in candidate_matches:
        try:
            candidate_targets = await discovery_override(
                "_resolve_anthem_s3_employer_files", _resolve_anthem_s3_employer_files
            )(
                source_row,
                employer_ein=candidate_match["ein"],
                lookup_context=lookup_context,
                matched_employer_name=candidate_match.get("name"),
                name_index_url=candidate_match.get("name_index_url"),
            )
        except IncompleteToc:
            raise
        except ValueError as exc:
            if candidate_match["ein"] in indexed_eins:
                raise ValueError("Anthem name-index employer result could not be resolved") from exc
            continue
        resolved_targets.extend(candidate_targets)
    return resolved_targets


async def _resolve_anthem_s3_context(
    source_row: dict[str, Any],
    *,
    employer_ein: str,
    employer_names: Iterable[str],
    lookup_context: AnthemLookupContext,
) -> list[CrawlTarget]:
    """Resolve current employer EIN objects from Anthem's public name index."""
    direct_targets = await discovery_override(
        "_resolve_configured_anthem_s3_targets", _resolve_configured_anthem_s3_targets
    )(
        source_row,
        employer_ein,
        lookup_context,
    )
    configured_ein = "".join(character for character in employer_ein if character.isdigit())
    try:
        name_matches = await discovery_override("_fetch_anthem_s3_name_matches", _fetch_anthem_s3_name_matches)(
            lookup_context.base_url,
            employer_names,
            lookup_context.resolver_by_key,
            lookup_context.session,
        )
    except IncompleteToc:
        raise
    except ValueError:
        if direct_targets:
            return _mark_anthem_name_index_fallback(direct_targets)
        raise
    strict_ein, name_matches = _anthem_name_matches_for_context(
        source_row,
        employer_ein,
        name_matches,
    )
    candidates_by_ein, indexed_eins = _anthem_candidate_matches(
        direct_targets=direct_targets,
        employer_ein=employer_ein,
        strict_ein=strict_ein,
        name_matches=name_matches,
    )

    resolved_targets = list(direct_targets) if configured_ein not in indexed_eins else []
    resolved_targets.extend(
        await discovery_override("_resolve_anthem_candidate_targets", _resolve_anthem_candidate_targets)(
            source_row,
            candidates_by_ein.values(),
            indexed_eins,
            lookup_context,
        )
    )
    if not resolved_targets:
        raise ValueError("no current Anthem employer MRF results matched context")
    max_targets = _as_int(lookup_context.resolver_by_key.get("max_targets")) or 1000
    return _merge_anthem_s3_employer_targets(resolved_targets)[:max_targets]


def _anthem_status_urls_from_script(script_text: str) -> list[str]:
    return [
        url
        for url in _embedded_http_urls(script_text)
        if is_matching_host(url, "amazonaws.com", require_clean_http=True)
        and urlsplit(url).path.endswith("/status.json")
    ]


_anthem_s3_status_urls_from_script = _anthem_status_urls_from_script


def _anthem_s3_bases_from_script(script_text: str) -> list[str]:
    bases: list[str] = []
    seen_bases: set[str] = set()
    for match in re.finditer(
        r"""s3url\s*=\s*(?P<quote>["'])(?P<url>https?://.*?/)(?P=quote)""",
        script_text or "",
        flags=re.I,
    ):
        url = html.unescape(match.group("url"))
        key = _canonical_or_none(url) or url
        if key in seen_bases:
            continue
        seen_bases.add(key)
        bases.append(url)
    return bases


def _anthem_toc_patterns_from_script(script_text: str, *, source_url: str) -> list[tuple[str, str, str]]:
    patterns: list[tuple[str, str, str]] = []
    seen_patterns: set[tuple[str, str, str]] = set()
    regex = re.compile(
        r"""s3url\s*\+\s*["'](?P<prefix>[^"']+/)["']\s*\+\s*year\s*\+\s*["']-["']\s*\+\s*month\s*\+\s*["']-01_(?P<slug>[^"']+)_index\.json(?P<gzip>\.gz)?["']""",
        flags=re.I,
    )
    for match in regex.finditer(script_text or ""):
        pattern = (
            match.group("prefix").strip("/"),
            match.group("slug"),
            ".json.gz" if match.group("gzip") else ".json",
        )
        if pattern not in seen_patterns:
            seen_patterns.add(pattern)
            patterns.append(pattern)
    if patterns:
        return patterns
    host = _domain(source_url) or ""
    if "healthlink" in host:
        return [("healthlink", "healthlink", ".json")]
    return [("anthem", "anthem", ".json.gz")]


_anthem_s3_toc_patterns_from_script = _anthem_toc_patterns_from_script


def _anthem_s3_toc_targets(
    source_record: dict[str, Any],
    base_url: str,
    patterns: list[tuple[str, str, str]],
    resolver: dict[str, Any],
    *,
    source_url: str,
    now: dt.datetime | None = None,
) -> list[CrawlTarget]:
    month_offsets = resolver.get("month_offsets")
    if not isinstance(month_offsets, list) or not month_offsets:
        month_offsets = [0]
    crawl_targets: list[CrawlTarget] = []
    current = now or discovery_override("_utc_now", _utc_now)()
    for raw_offset in month_offsets:
        offset = _as_int(raw_offset)
        if offset is None:
            continue
        month_date = _add_months(current, offset)
        month_start = month_date.strftime("%Y-%m-01")
        for prefix, slug, extension in patterns:
            file_name = f"{month_start}_{slug}_index{extension}"
            target_url = urljoin(base_url.rstrip("/") + "/", f"{prefix.strip('/')}/{file_name}")
            crawl_targets.append(
                CrawlTarget(
                    source=source_record,
                    url=target_url,
                    label=file_name,
                    resolved_from_url=source_url,
                    metadata={
                        "resolver": "anthem_s3_mrf",
                        "target_kind": "toc_json",
                        "target_file_type": "table-of-contents",
                        "container_format": _container_format(target_url),
                        "month_start": month_start,
                        "s3_prefix": prefix,
                    },
                )
            )
    return _dedupe_crawl_targets_by_url(crawl_targets)
