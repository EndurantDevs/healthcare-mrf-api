# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Payer, source, and URL-observation row builders for MRF source discovery."""

from __future__ import annotations

import datetime as dt
import uuid
from typing import Any

from process.discovery.compat import discovery_override
from process.discovery.models import (
    CrawlTarget,
    SourceCandidate,
    _canonical_or_none,
    _clean_text,
    _domain,
    _id,
    _normalize_source_tier,
    _slug,
    _utc_now,
)
from process.discovery.platform_classifier import classify_hosting_platform
from process.discovery.sources.master_list import (
    _candidate_target_payer_query,
    _candidate_target_payer_query_display,
    _master_list_note_values,
)

MRF_URL_OBSERVATION_NULLABLE_KEYS = (
    "canonical_url",
    "url_type",
    "http_status",
    "etag",
    "last_modified",
    "content_length",
    "content_type",
    "final_url",
    "checked_at",
    "error",
    "metadata_json",
)


def _candidate_payer_row(
    candidate: SourceCandidate,
    now: dt.datetime,
    payer_id: str,
    aliases: list[str],
    candidate_metadata: dict[str, Any],
) -> dict[str, Any]:
    """Build the payer row shared by every candidate source variant."""
    return {
        "payer_id": payer_id,
        "canonical_name": _clean_text(candidate.payer_name),
        "aliases": aliases,
        "parent_group": candidate.parent_group,
        "entity_type": candidate.entity_type,
        "states": list(candidate.states),
        "eins": list(candidate.eins),
        "lifecycle": "active",
        "source_coverage": list(candidate.source_coverage),
        "metadata_json": {
            "providers": [candidate.provider],
            **candidate_metadata,
        },
        "created_at": now,
        "updated_at": now,
    }


def _candidate_source_key(
    candidate: SourceCandidate,
    source_url: str,
    target_payer_query: str | None,
    source_id: str,
) -> str:
    """Build the stable human-readable key for one candidate source."""
    source_key_base = _slug(
        "-".join(
            identity_part
            for identity_part in (
                candidate.provider,
                candidate.payer_name,
                target_payer_query,
                _domain(source_url) or "",
            )
            if identity_part
        )
    )
    return f"{source_key_base[:80]}-{source_id[-12:]}"


def _candidate_source_row(
    candidate: SourceCandidate,
    now: dt.datetime,
    payer_id: str,
    source_id: str,
    source_url: str,
    target_payer_query: str | None,
    candidate_metadata: dict[str, Any],
    discovery_run_id: str | None,
) -> dict[str, Any]:
    """Build the persisted source row for one URL-bearing candidate."""
    source_metadata_dict = dict(candidate_metadata)
    normalized_discovery_run_id = _clean_text(discovery_run_id)
    if normalized_discovery_run_id:
        source_metadata_dict["discovery_run_id"] = normalized_discovery_run_id
    classify_platform = discovery_override("classify_hosting_platform", classify_hosting_platform)
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    return {
        "source_id": source_id,
        "payer_id": payer_id,
        "source_key": _candidate_source_key(candidate, source_url, target_payer_query, source_id),
        "display_name": _clean_text(candidate.payer_name),
        "source_type": candidate.source_type,
        "hosting_platform": candidate.hosting_platform or classify_platform(source_url),
        "access_model": candidate.access_model,
        "index_url": candidate.index_url,
        "human_url": candidate.human_url,
        "canonical_url": canonical_or_none(source_url),
        "domain": _domain(source_url),
        "status": candidate.status or "needs_review",
        "schema_version": None,
        "latest_index_date": candidate.latest_index_date,
        "num_plans": candidate.num_plans,
        "num_files": candidate.num_files,
        "num_indices": candidate.num_indices,
        "total_compressed_size": candidate.total_compressed_size,
        "provenance_url": candidate.source_url,
        "seed_provider": candidate.provider,
        "confidence": candidate.confidence,
        "license_status": candidate.license_status,
        "review_status": candidate.review_status,
        "metadata_json": source_metadata_dict,
        "created_at": now,
        "updated_at": now,
    }


def _candidate_metadata(candidate: SourceCandidate, aliases: list[str] | tuple[str, ...]) -> dict[str, Any]:
    target_payer_query = _candidate_target_payer_query_display(candidate)
    metadata: dict[str, Any] = {
        "aliases": list(aliases),
        "benefit_lines": list(candidate.benefit_lines),
        "source_tier": _normalize_source_tier(candidate.source_tier),
        "raw": candidate.raw_payload,
    }
    if target_payer_query:
        metadata["target_payer_query"] = target_payer_query
    optional_values_by_field = {
        "source_coverage": candidate.source_coverage,
        "vendor_names": candidate.vendor_names,
        "network_names": candidate.network_names,
        "plan_names": candidate.plan_names,
        "supersedes_urls": _master_list_note_values(
            (candidate.raw_payload or {}).get("notes") or "",
            r"supersedes[-_\s]*urls?",
        ),
    }
    for key, values in optional_values_by_field.items():
        cleaned_values = [_clean_text(value) for value in values if _clean_text(value)]
        if cleaned_values:
            metadata[key] = list(dict.fromkeys(cleaned_values))
    return metadata


def _candidate_to_rows(
    candidate: SourceCandidate,
    now: dt.datetime,
    *,
    discovery_run_id: str | None = None,
    payer_id: str | None = None,
    source_id: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Convert one source candidate into payer and source database rows."""
    payer_id = payer_id or f"mrfpayer_{uuid.uuid4().hex}"
    source_url = candidate.index_url or candidate.human_url
    aliases = sorted(
        {
            _clean_text(alias_text)
            for alias_text in (candidate.payer_name, *candidate.aliases)
            if _clean_text(alias_text)
        },
        key=str.lower,
    )
    candidate_metadata = _candidate_metadata(candidate, aliases)
    target_payer_query = _candidate_target_payer_query(candidate)
    source_id = source_id or f"mrfsource_{uuid.uuid4().hex}"
    payer_row_dict = _candidate_payer_row(candidate, now, payer_id, aliases, candidate_metadata)
    if not source_url:
        return payer_row_dict, None
    return payer_row_dict, _candidate_source_row(
        candidate,
        now,
        payer_id,
        source_id,
        source_url,
        target_payer_query,
        candidate_metadata,
        discovery_run_id,
    )


def _merge_payer_candidate_row(
    existing_payer_row: dict[str, Any],
    payer_row: dict[str, Any],
    candidate: SourceCandidate,
) -> None:
    """Merge one additional source candidate into its payer row."""
    existing_payer_row["aliases"] = sorted(
        set((existing_payer_row.get("aliases") or []) + (payer_row.get("aliases") or []))
    )
    existing_payer_row["source_coverage"] = sorted(
        set((existing_payer_row.get("source_coverage") or []) + (payer_row.get("source_coverage") or []))
    )
    existing_metadata_by_field = dict(existing_payer_row.get("metadata_json") or {})
    existing_metadata_by_field["benefit_lines"] = sorted(
        set((existing_metadata_by_field.get("benefit_lines") or []) + list(candidate.benefit_lines))
    )
    payer_metadata_by_field = payer_row.get("metadata_json") or {}
    for key in (
        "aliases",
        "source_coverage",
        "vendor_names",
        "network_names",
        "plan_names",
    ):
        existing_metadata_by_field[key] = sorted(
            set((existing_metadata_by_field.get(key) or []) + (payer_metadata_by_field.get(key) or []))
        )
    existing_metadata_by_field["source_tier"] = _normalize_source_tier(
        existing_metadata_by_field.get("source_tier") or payer_metadata_by_field.get("source_tier")
    )
    existing_payer_row["metadata_json"] = {
        **existing_metadata_by_field,
        "providers": sorted(set(existing_metadata_by_field.get("providers", []) + [candidate.provider])),
    }


def _crawl_skipped_observation(source: dict[str, Any], url: str, reason: str, run_id: str | None) -> dict[str, Any]:
    checked_at = discovery_override("_utc_now", _utc_now)()
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    return {
        "observation_id": _id(
            "mrfurlobs",
            {
                "source_id": source["source_id"],
                "url": url,
                "crawl_skipped": reason,
                "checked_at": checked_at.isoformat(),
            },
        ),
        "source_id": source["source_id"],
        "url": str(url),
        "canonical_url": canonical_or_none(str(url)),
        "url_type": "toc",
        "status": "crawl_skipped",
        "checked_at": checked_at,
        "error": reason,
        "metadata_json": {"run_id": run_id},
    }


def _crawl_failed_observation(source: dict[str, Any], url: str, exc: Exception, run_id: str | None) -> dict[str, Any]:
    checked_at = discovery_override("_utc_now", _utc_now)()
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    return {
        "observation_id": _id(
            "mrfurlobs",
            {
                "source_id": source["source_id"],
                "url": url,
                "crawl_error": str(exc),
                "checked_at": checked_at.isoformat(),
            },
        ),
        "source_id": source["source_id"],
        "url": str(url),
        "canonical_url": canonical_or_none(str(url)),
        "url_type": "toc",
        "status": "crawl_failed",
        "checked_at": checked_at,
        "error": str(exc),
        "metadata_json": {"run_id": run_id},
    }


def _crawl_ok_observation(target: CrawlTarget, *, run_id: str | None, plans: int, files: int) -> dict[str, Any]:
    checked_at = discovery_override("_utc_now", _utc_now)()
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)
    return {
        "observation_id": _id(
            "mrfurlobs",
            {
                "source_id": target.source["source_id"],
                "url": target.url,
                "crawl_ok": checked_at.isoformat(),
            },
        ),
        "source_id": target.source["source_id"],
        "url": target.url,
        "canonical_url": canonical_or_none(target.url),
        "url_type": "toc",
        "status": "ok",
        "checked_at": checked_at,
        "final_url": target.url,
        "metadata_json": {
            "run_id": run_id,
            "resolved_from_url": target.resolved_from_url,
            "target_label": target.label,
            "plans_discovered": plans,
            "files_discovered": files,
            **dict(target.metadata or {}),
        },
    }


def _normalize_url_observation_rows(rows: list[dict[str, Any]]) -> None:
    for row in rows:
        for key in MRF_URL_OBSERVATION_NULLABLE_KEYS:
            row.setdefault(key, None)
