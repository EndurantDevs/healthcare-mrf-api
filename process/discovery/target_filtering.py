# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Query matching, candidate filtering, and source-tier eligibility helpers."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import replace
from typing import Any
from urllib.parse import unquote, urlsplit

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.models import (
    LEGAL_ENTITY_QUERY_STOPWORDS,
    NON_IMPORTABLE_SOURCE_STATUSES,
    SOURCE_QUERY_EXPANSION_PLATFORM_RANK,
    SourceCandidate,
    _clean_text,
    _normalize_source_tier,
)
from process.discovery.platform_classifier import classify_hosting_platform


def _is_candidate_search_name_match(name: str, query: str) -> bool:
    text = _clean_text(name).lower()
    if not text:
        return False
    if query in text:
        return True
    tokens = re.findall(r"[a-z0-9]+", text)
    if len(tokens) >= 2 and len(text) >= 8 and text in query:
        return True
    return False


def _query_tokens(value: Any) -> tuple[str, ...]:
    return tuple(token.lower() for token in re.findall(r"[a-z0-9]+", _clean_text(value).lower()) if token)


def _query_match_tokens(value: Any) -> tuple[str, ...]:
    tokens = _query_tokens(value)
    stopwords = discovery_override("LEGAL_ENTITY_QUERY_STOPWORDS", LEGAL_ENTITY_QUERY_STOPWORDS)
    substantive_tokens = tuple(token for token in tokens if token not in stopwords)
    return substantive_tokens or tokens


def _query_token_variants(token: str) -> tuple[str, ...]:
    token = str(token or "").strip().lower()
    variants = [token] if token else []
    if len(token) > 4 and token.endswith("ies"):
        variants.append(f"{token[:-3]}y")
    elif len(token) > 4 and token.endswith("s") and not token.endswith(("ss", "us", "is")):
        variants.append(token[:-1])
    return tuple(dict.fromkeys(variant for variant in variants if variant))


def _search_match_text(value: Any) -> str:
    text = _clean_text(value).lower()
    parsed = urlsplit(str(value or "").strip())
    if parsed.scheme in {"http", "https"} and parsed.netloc:
        text = _clean_text(" ".join(part for part in (unquote(parsed.path), unquote(parsed.query)) if part)).lower()
    return text


def _is_search_value_query_match(values: Iterable[Any], query: str | None) -> bool:
    clean_query = _clean_text(query).lower()
    if not clean_query:
        return True
    query_tokens = _query_match_tokens(clean_query)
    for value in values:
        text = _search_match_text(value)
        if not text:
            continue
        if clean_query in text:
            return True
        if query_tokens:
            value_tokens = set(_query_tokens(text))
            token_variants = [_query_token_variants(token) for token in query_tokens]
            if all(any(variant in value_tokens for variant in variants) for variants in token_variants):
                return True
            if all(any(len(variant) >= 3 and variant in text for variant in variants) for variants in token_variants):
                return True
    return False


def _is_candidate_query_expansion_supported(candidate: SourceCandidate) -> bool:
    source_url = candidate.index_url or candidate.human_url
    classify_platform = discovery_override("classify_hosting_platform", classify_hosting_platform)
    platform = candidate.hosting_platform or classify_platform(source_url)
    if platform not in discovery_attr("_source_query_expansion_platforms")():
        return False
    if not discovery_attr("_platform_resolver_config")(platform):
        return False
    return bool(source_url)


def _candidate_source_query_expansion_rank(candidate: SourceCandidate) -> int:
    source_url = candidate.index_url or candidate.human_url
    classify_platform = discovery_override("classify_hosting_platform", classify_hosting_platform)
    platform = candidate.hosting_platform or classify_platform(source_url)
    rank_by_platform = discovery_override("SOURCE_QUERY_EXPANSION_PLATFORM_RANK", SOURCE_QUERY_EXPANSION_PLATFORM_RANK)
    return rank_by_platform.get(
        str(platform or ""),
        len(rank_by_platform),
    )


def _rank_query_expansion_candidates(
    candidates: list[SourceCandidate],
) -> list[SourceCandidate]:
    ranked_candidates = (
        (_candidate_source_query_expansion_rank(candidate), index, candidate)
        for index, candidate in enumerate(candidates)
    )
    return [
        candidate
        for _, _, candidate in sorted(
            ranked_candidates,
            key=lambda item: (item[0], item[1]),
        )
    ]


def _candidate_with_target_payer_query(candidate: SourceCandidate, query: str) -> SourceCandidate:
    return replace(
        candidate,
        raw_payload={
            **dict(candidate.raw_payload or {}),
            "target_payer_query": query,
            "query_expansion_source": True,
        },
    )


def _is_candidate_importable_source(candidate: SourceCandidate) -> bool:
    if not (candidate.index_url or candidate.human_url):
        return False
    if _normalize_source_tier(candidate.source_tier) != "mrf_importable":
        return False
    non_importable = discovery_override("NON_IMPORTABLE_SOURCE_STATUSES", NON_IMPORTABLE_SOURCE_STATUSES)
    return str(candidate.status or "").lower() not in non_importable


def _source_row_source_tier(row: dict[str, Any]) -> str:
    metadata = row.get("metadata_json") or {}
    if not isinstance(metadata, dict):
        metadata = {}
    return _normalize_source_tier(row.get("source_tier") or metadata.get("source_tier"))


def _is_source_row_importable(row: dict[str, Any]) -> bool:
    status = str(row.get("status") or "active").strip().lower()
    non_importable = discovery_override("NON_IMPORTABLE_SOURCE_STATUSES", NON_IMPORTABLE_SOURCE_STATUSES)
    return _source_row_source_tier(row) == "mrf_importable" and status not in non_importable


def _has_candidate_catalog_source(candidate: SourceCandidate) -> bool:
    if _is_candidate_importable_source(candidate):
        return True
    if not (candidate.index_url or candidate.human_url):
        return False
    if _normalize_source_tier(candidate.source_tier) == "mrf_importable":
        return False
    return str(candidate.status or "").lower() not in {"archived", "unsupported"}


def _discovery_run_mode(*, crawl: bool, check_urls: bool, probe_files: bool) -> str:
    modes = []
    if crawl:
        modes.append("crawl")
    if check_urls:
        modes.append("check_urls")
    if probe_files:
        modes.append("probe_files")
    return "+".join(modes) if modes else "seed"


_LEGACY_SOURCE_QUERY_CONTEXT_KEYS = {
    "query_context_employer_name": "private_context_employer_name",
    "query_context_employer_aliases": "private_context_employer_aliases",
    "query_context_employer_ein": "private_context_employer_ein",
    "query_context_erisa_plan_number": "private_context_erisa_plan_number",
    "query_context_carrier_policy_number": "private_context_carrier_policy_number",
    "query_context_carrier_region": "private_context_carrier_region",
    "query_context_lookup_type": "private_context_lookup_type",
    "query_context_evidence_plan_year": "private_context_evidence_plan_year",
    "query_context_verification_status": "private_context_verification_status",
}


def _source_query_context_value(source: dict[str, Any], key: str) -> Any:
    """Read a generic context value with compatibility for legacy rows."""
    metadata = dict((source or {}).get("metadata_json") or {})
    raw_value = metadata.get("raw")
    raw = raw_value if isinstance(raw_value, dict) else {}
    for candidate_key in (key, _LEGACY_SOURCE_QUERY_CONTEXT_KEYS.get(key)):
        if not candidate_key:
            continue
        context_value = metadata.get(candidate_key)
        if context_value in (None, ""):
            context_value = raw.get(candidate_key)
        if context_value not in (None, ""):
            return context_value
    return None


def _source_query_context_text(source: dict[str, Any], key: str) -> str:
    """Return one normalized source context scalar."""
    return _clean_text(_source_query_context_value(source, key))


def _source_private_context_values(source: dict[str, Any], key: str) -> tuple[str, ...]:
    """Return normalized list values from one source-context field."""
    context_value = _source_query_context_value(source, key)
    values = context_value if isinstance(context_value, (list, tuple, set)) else [context_value]
    return tuple(dict.fromkeys(_clean_text(item) for item in values if _clean_text(item)))


def _source_query_context_metadata(source: dict[str, Any]) -> dict[str, Any]:
    """Expose generic operator-supplied lookup context to source resolvers."""
    output_key_by_source_key = {
        "target_payer_query": "target_payer_query",
        "query_context_employer_name": "employer_name",
        "query_context_employer_aliases": "employer_aliases",
        "query_context_employer_ein": "ein",
        "query_context_erisa_plan_number": "erisa_plan_number",
        "query_context_carrier_policy_number": "carrier_policy_number",
        "query_context_carrier_region": "region",
        "query_context_lookup_type": "lookup_type",
        "query_context_evidence_plan_year": "evidence_plan_year",
        "query_context_verification_status": "verification_status",
    }
    context_by_key: dict[str, Any] = {}
    for source_key, output_key in output_key_by_source_key.items():
        context_value = _source_query_context_value(source, source_key)
        if isinstance(context_value, str):
            context_value = _clean_text(context_value)
        if context_value not in (None, ""):
            context_by_key[output_key] = context_value
    employer_aliases = context_by_key.get("employer_aliases")
    if employer_aliases:
        context_by_key["aliases"] = employer_aliases
    return context_by_key
