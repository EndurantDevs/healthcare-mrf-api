# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Concurrent source-to-target resolution, query expansion matching, and crawl dedupe."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from process.discovery.compat import discovery_logger, discovery_override
from process.discovery.models import (
    DEFAULT_CONCURRENCY,
    TOC_LEVEL_QUERY_EXPANSION_RESOLVERS,
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _metadata_plan_info,
    _source_target_payer_query,
)
from process.discovery.orchestration.dispatch import _crawl_targets_for_source
from process.discovery.resolvers.auxiant_sapphire import _sapphire_query_probe_targets
from process.discovery.resolvers.healthsparq import (
    _healthsparq_direct_metadata_url,
    _healthsparq_public_params,
)
from process.discovery.sources.config import _platform_resolver_config
from process.discovery.storage.rows import _crawl_failed_observation, _crawl_skipped_observation
from process.discovery.target_filtering import (
    _is_search_value_query_match,
    _is_source_row_importable,
    _source_private_context_values,
    _source_query_context_text,
)
from process.discovery.toc_inspection import _persist_incomplete_toc
from process.live_progress import enqueue_live_progress
from process.mrf_discovery_toc_crawl import managed_resolver_results
from process.mrf_toc_spool import IncompleteToc

SOURCE_RESOLVE_TIMEOUT_SECONDS = 60.0


def _source_payer_query_candidates(source_row: dict[str, Any]) -> tuple[str, ...]:
    """Return scoped employer names and stable identifiers used to scan TOCs."""
    query_values: list[str] = []
    canonical_query = _source_target_payer_query(source_row)
    if canonical_query:
        query_values.append(canonical_query)
    employer_name = _source_query_context_text(source_row, "query_context_employer_name")
    if employer_name:
        query_values.append(employer_name)
    query_values.extend(_source_private_context_values(source_row, "query_context_employer_aliases"))
    for identifier_key in (
        "query_context_employer_ein",
        "query_context_carrier_policy_number",
    ):
        identifier = _source_query_context_text(source_row, identifier_key)
        if not identifier:
            continue
        query_values.append(identifier)
        identifier_digits = "".join(character for character in identifier if character.isdigit())
        if len(identifier_digits) >= 6 and identifier_digits != identifier:
            query_values.append(identifier_digits)
    queries_by_normalized_value: dict[str, str] = {}
    for query_value in query_values:
        normalized_query_value = _clean_text(query_value)
        if normalized_query_value:
            queries_by_normalized_value.setdefault(normalized_query_value.lower(), normalized_query_value)
    return tuple(queries_by_normalized_value.values())


def _crawl_target_search_values(target: CrawlTarget) -> list[Any]:
    metadata = dict(target.metadata or {})
    values: list[Any] = [
        target.label,
        target.url,
        target.resolved_from_url,
        metadata.get("file_name"),
        metadata.get("payer_name"),
        metadata.get("blob_name"),
        metadata.get("company_name"),
        metadata.get("employer_name"),
        metadata.get("employer_slug"),
        metadata.get("entity_slug"),
        metadata.get("target_label"),
    ]
    for plan in _metadata_plan_info(metadata):
        values.extend(
            [
                plan.get("plan_name"),
                plan.get("plan_sponsor_name"),
                plan.get("sponsor_name"),
                plan.get("issuer_name"),
                plan.get("company_name"),
            ]
        )
    return values


def _with_query_expansion_match(
    crawl_target: CrawlTarget,
    query: str | None,
    *,
    match_scope: str | None = None,
) -> CrawlTarget:
    """Annotate a crawl target accepted for a scoped payer query."""
    metadata = dict(crawl_target.metadata or {})
    metadata["target_payer_query"] = query
    metadata["query_expansion_match"] = True
    if match_scope:
        metadata["query_expansion_match_scope"] = match_scope
    return CrawlTarget(
        source=crawl_target.source,
        url=crawl_target.url,
        label=crawl_target.label,
        resolved_from_url=crawl_target.resolved_from_url,
        metadata=metadata,
    )


def _supports_toc_plan_query_scan(target: CrawlTarget) -> bool:
    resolver_type = str((target.metadata or {}).get("resolver") or "").strip()
    return resolver_type in discovery_override(
        "TOC_LEVEL_QUERY_EXPANSION_RESOLVERS", TOC_LEVEL_QUERY_EXPANSION_RESOLVERS
    )


def _matched_query_expansion_target(crawl_target: CrawlTarget, query: str | None) -> CrawlTarget | None:
    if not query:
        return crawl_target
    metadata = dict(crawl_target.metadata or {})
    is_resolver_context_match = metadata.get("query_context_match") is True
    if not is_resolver_context_match and not _is_search_value_query_match(
        _crawl_target_search_values(crawl_target), query
    ):
        return None
    if is_resolver_context_match:
        match_scope = "resolver_context"
    elif _supports_toc_plan_query_scan(crawl_target):
        match_scope = "toc_plan"
    else:
        match_scope = None
    return _with_query_expansion_match(
        crawl_target,
        query,
        match_scope=match_scope,
    )


def _toc_level_query_expansion_target(target: CrawlTarget, query: str | None) -> CrawlTarget:
    return _with_query_expansion_match(
        target,
        query,
        match_scope="toc_plan",
    )


def _filter_query_expansion_targets(
    targets: list[CrawlTarget],
    query: str | None,
    *,
    limit: int | None = None,
) -> list[CrawlTarget]:
    if not query:
        return targets[:limit] if limit and limit > 0 else targets
    matched_targets: list[CrawlTarget] = []
    for target in targets:
        matched = _matched_query_expansion_target(target, query)
        if matched is not None:
            matched_targets.append(matched)
        elif _supports_toc_plan_query_scan(target):
            matched_targets.append(_toc_level_query_expansion_target(target, query))
    matched_targets = _dedupe_crawl_targets_by_url(matched_targets)
    return matched_targets[:limit] if limit and limit > 0 else matched_targets


@dataclass(frozen=True)
class _CrawlTargetResolverContext:
    session: aiohttp.ClientSession
    run_id: str | None
    crawl_target_limit: int | None
    source_resolve_timeout: float
    semaphore: asyncio.Semaphore


async def _query_probe_targets(
    source_row: dict[str, Any],
    url_text: str,
    query: str | None,
    context: _CrawlTargetResolverContext,
) -> list[CrawlTarget]:
    if not query:
        return []
    try:
        probe_targets = await discovery_override("_sapphire_query_probe_targets", _sapphire_query_probe_targets)(
            source_row, url_text, query, context.session
        )
    except IncompleteToc:
        raise
    except Exception as exc:
        discovery_logger().warning("Sapphire query probe failed (%s)", type(exc).__name__)
        return []
    return [
        matched for target in probe_targets if (matched := _matched_query_expansion_target(target, query)) is not None
    ]


async def _resolve_one_crawl_source(
    idx: int,
    source_row: dict[str, Any],
    url: Any,
    context: _CrawlTargetResolverContext,
) -> tuple[int, list[CrawlTarget], list[dict[str, Any]]]:
    url_text = str(url)
    target_query = _source_target_payer_query(source_row)

    async def resolve_body() -> tuple[int, list[CrawlTarget], list[dict[str, Any]]]:
        """Expand and filter one source URL under the shared resolver context."""
        resolved_targets = await discovery_override("_crawl_targets_for_source", _crawl_targets_for_source)(
            source_row,
            url_text,
            context.session,
            target_limit=context.crawl_target_limit,
        )
        had_resolved_targets = bool(resolved_targets)
        if target_query:
            resolved_targets.extend(
                await discovery_override("_query_probe_targets", _query_probe_targets)(
                    source_row, url_text, target_query, context
                )
            )
            resolved_targets = _filter_query_expansion_targets(
                resolved_targets,
                target_query,
                limit=context.crawl_target_limit,
            )
        if resolved_targets:
            return idx, resolved_targets, []
        skip_reason = (
            "resolved crawl targets did not match the target payer query"
            if target_query and had_resolved_targets
            else "no configured resolver and URL is not a direct JSON TOC"
        )
        return idx, [], [_crawl_skipped_observation(source_row, url_text, skip_reason, context.run_id)]

    async with context.semaphore:
        try:
            if context.source_resolve_timeout > 0:
                return await asyncio.wait_for(resolve_body(), timeout=context.source_resolve_timeout)
            return await resolve_body()
        except TimeoutError as exc:
            return idx, [], [_crawl_failed_observation(source_row, url_text, exc, context.run_id)]
        except IncompleteToc as exc:
            await discovery_override("_persist_incomplete_toc", _persist_incomplete_toc)(
                source_row, url_text, exc, context.run_id
            )
            raise
        except Exception as exc:
            probe_targets = await discovery_override("_query_probe_targets", _query_probe_targets)(
                source_row, url_text, target_query, context
            )
            if probe_targets:
                return idx, probe_targets, []
            return idx, [], [_crawl_failed_observation(source_row, url_text, exc, context.run_id)]


def _source_progress_label(source: dict[str, Any], url: Any) -> str:
    label = str(source.get("display_name") or source.get("payer_name") or source.get("source_id") or "").strip()
    if not label:
        parsed = urlsplit(str(url or ""))
        label = parsed.netloc or str(url or "").strip() or "source"
    return re.sub(r"\s+", " ", label)[:80]


def _pending_source_progress_detail(pending_label_by_index: dict[int, str]) -> str | None:
    sample = list(pending_label_by_index.values())[:5]
    if not sample:
        return None
    remaining = len(pending_label_by_index) - len(sample)
    detail = f"waiting on: {', '.join(sample)}"
    return f"{detail} +{remaining}" if remaining > 0 else detail


async def _resolve_crawl_targets(
    source_rows: list[dict[str, Any]],
    *,
    session: aiohttp.ClientSession,
    run_id: str | None,
    progress_run_id: str | None = None,
    concurrency: int,
    crawl_target_limit: int | None = None,
) -> tuple[list[CrawlTarget], list[dict[str, Any]]]:
    """Resolve source URLs concurrently and return targets and observations."""
    source_items = [
        (idx, source_row, source_row.get("index_url") or source_row.get("human_url"))
        for idx, source_row in enumerate(source_rows)
        if source_row.get("index_url") or source_row.get("human_url")
    ]
    total = len(source_items)
    crawl_targets: list[CrawlTarget] = []
    observations: list[dict[str, Any]] = []
    pending_label_by_index = {idx: _source_progress_label(source_row, url) for idx, source_row, url in source_items}
    context = _CrawlTargetResolverContext(
        session=session,
        run_id=run_id,
        crawl_target_limit=crawl_target_limit,
        source_resolve_timeout=float(
            discovery_override("SOURCE_RESOLVE_TIMEOUT_SECONDS", SOURCE_RESOLVE_TIMEOUT_SECONDS)
        ),
        semaphore=asyncio.Semaphore(
            max(1, int(concurrency or discovery_override("DEFAULT_CONCURRENCY", DEFAULT_CONCURRENCY)))
        ),
    )
    tasks = [
        asyncio.create_task(_resolve_one_crawl_source(idx, source_row, url, context))
        for idx, source_row, url in source_items
    ]
    async with discovery_override("managed_resolver_results", managed_resolver_results)(tasks) as completed_tasks:
        for done, task in enumerate(completed_tasks, start=1):
            idx, resolved_targets, resolved_observations = await task
            pending_label_by_index.pop(idx, None)
            crawl_targets.extend(resolved_targets)
            observations.extend(resolved_observations)
            if progress_run_id:
                discovery_override("enqueue_live_progress", enqueue_live_progress)(
                    run_id=progress_run_id,
                    importer="mrf-source-discovery",
                    status="running",
                    phase="resolving source pages",
                    unit="sources",
                    done=done,
                    total=total,
                    message=f"resolved {done}/{total} source pages",
                    detail=_pending_source_progress_detail(pending_label_by_index),
                )
    return crawl_targets, observations


def _crawl_source_score(source: dict[str, Any]) -> tuple[int, int]:
    source_type = str(source.get("source_type") or "")
    seed_provider = str(source.get("seed_provider") or "")
    curation_score = 0
    if source_type == "curated_registry":
        curation_score += 100
    if seed_provider == "master-list":
        curation_score += 50
    return curation_score, _as_int(source.get("confidence")) or 0


def _crawl_source_identity_key(source: dict[str, Any]) -> str:
    url = str(source.get("index_url") or source.get("human_url") or "").strip()
    target_query = _source_target_payer_query(source)
    if not url:
        return str(source.get("source_id") or source.get("source_key") or "")
    resolver = discovery_override("_platform_resolver_config", _platform_resolver_config)(
        source.get("hosting_platform")
    )
    context_suffix = f"#target_payer_query={_clean_text(target_query).lower()}" if target_query else ""
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    if str(resolver.get("type") or "").strip() == "healthsparq_public_mrf":
        try:
            params = _healthsparq_public_params(url)
            metadata_url = _healthsparq_direct_metadata_url(resolver, params)
        except TypeError, ValueError:
            metadata_url = None
        if metadata_url:
            return f"{canonical_or_none(metadata_url) or metadata_url}{context_suffix}"
        return f"{url}{context_suffix}"
    return f"{canonical_or_none(url) or url}{context_suffix}"


def _dedupe_source_rows_for_crawl(
    source_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    by_url: dict[str, dict[str, Any]] = {}
    no_url_rows: list[dict[str, Any]] = []
    for source in source_rows:
        url = source.get("index_url") or source.get("human_url")
        if not url:
            no_url_rows.append(source)
            continue
        key = _crawl_source_identity_key(source)
        previous = by_url.get(key)
        if previous is None or _crawl_source_score(source) > _crawl_source_score(previous):
            by_url[key] = source
    return list(by_url.values()) + no_url_rows


def _crawl_representative_source_ids(
    source_rows: list[dict[str, Any]],
) -> frozenset[str]:
    """Select deterministic crawl owners without dropping checkpointed sources."""
    is_importable = discovery_override("_is_source_row_importable", _is_source_row_importable)
    crawl_eligible_source_rows = sorted(
        (
            source_row
            for source_row in source_rows
            if (source_row.get("index_url") or source_row.get("human_url")) and is_importable(source_row)
        ),
        key=lambda source_row: str(source_row.get("source_id") or ""),
    )
    return frozenset(
        str(source_row.get("source_id") or "").strip()
        for source_row in _dedupe_source_rows_for_crawl(crawl_eligible_source_rows)
        if str(source_row.get("source_id") or "").strip()
    )
