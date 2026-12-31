# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Master-list markdown parsing, benefit-line inference, and candidate filtering."""

from __future__ import annotations

import csv
import re
from typing import Any

from process.discovery.compat import discovery_override
from process.discovery.models import (
    DEFAULT_FILE_PROBE_TYPES,
    SourceCandidate,
    _benefit_line_values,
    _canonical_or_none,
    _clean_text,
    _http_urls,
    _is_placeholder_source_url,
    _normalize_benefit_lines,
    _normalize_source_tier,
)
from process.discovery.platform_classifier import classify_hosting_platform
from process.discovery.sources.config import _repo_root
from process.discovery.target_filtering import _is_candidate_search_name_match


def _master_list_url_cell(cells: list[str], type_value: str | None) -> tuple[str | None, str, str]:
    if len(cells) == 3:
        middle, tail = cells[1], cells[2]
        if _http_urls(middle) or _is_placeholder_source_url(middle) or middle.strip() in {"", "-", "—"}:
            return type_value, middle, tail
        return type_value, tail, ""
    second, third, fourth = cells[1], cells[2], cells[3]
    normalized_type = _normalize_entity_type(second) or type_value
    if _http_urls(third) or _is_placeholder_source_url(third) or third.strip() in {"", "-", "—"}:
        return normalized_type, third, fourth
    return normalized_type, fourth, ""


def _master_list_status(url: str | None, notes: str) -> str:
    if not url:
        return "needs_review"
    normalized = notes.lower()
    if "observed unsupported" in normalized:
        return "unsupported"
    if "observed archived" in normalized:
        return "archived"
    if "observed stale" in normalized:
        return "stale"
    return "active"


def _master_list_aliases(notes: str) -> tuple[str, ...]:
    return _master_list_note_values(notes, r"aliases?")


def _master_list_target_payer_query(notes: str) -> str | None:
    values = _master_list_note_values(notes, r"target[-_\s]*(?:payer[-_\s]*)?quer(?:y|ies)")
    return values[0] if values else None


def _master_list_note_values(notes: str, label_pattern: str) -> tuple[str, ...]:
    match = re.search(
        rf"\b{label_pattern}\s*:\s*(?P<values>[^;]+)",
        notes or "",
        flags=re.IGNORECASE,
    )
    if not match:
        return ()
    raw_values = match.group("values")
    try:
        parsed_values = next(csv.reader([raw_values], skipinitialspace=True))
    except csv.Error, StopIteration:
        parsed_values = raw_values.split(",")
    values: list[str] = []
    seen_values: set[str] = set()
    for raw_value in parsed_values:
        value = _clean_text(raw_value)
        if not value:
            continue
        key = value.lower()
        if key in seen_values:
            continue
        seen_values.add(key)
        values.append(value)
    return tuple(values)


def _master_list_source_tier(notes: str, index_url: str | None = None) -> str:
    values = _master_list_note_values(notes, r"source[-_\s]*tier")
    if values:
        return _normalize_source_tier(values[0])
    if not index_url:
        return "coverage_evidence"
    return _normalize_source_tier(None)


def _master_list_benefit_lines(notes: str) -> tuple[str, ...]:
    match = re.search(
        r"\bbenefit[-_\s]*lines?\s*:\s*(?P<benefit_lines>[^;]+)",
        notes or "",
        flags=re.IGNORECASE,
    )
    if not match:
        return ("medical",)
    return _normalize_benefit_lines([match.group("benefit_lines")]) or ("medical",)


def _infer_benefit_lines_from_text(*values: Any) -> tuple[str, ...]:
    text = " ".join(str(value or "") for value in values).lower().replace("_", "-")
    lines: list[str] = []
    if re.search(r"\b(dental|dentist|orthodont|connection-dental)\b", text):
        lines.append("dental")
    if re.search(
        r"\b(vision|optical|eyemed|vsp|nva|spectera|davis-vision|superior-vision|versant(?:-health)?)\b",
        text,
    ):
        lines.append("vision")
    return tuple(dict.fromkeys(lines))


def _source_benefit_lines(source: dict[str, Any]) -> tuple[str, ...]:
    metadata = dict((source or {}).get("metadata_json") or {})
    return _normalize_benefit_lines(
        _benefit_line_values(metadata.get("benefit_lines")) + _benefit_line_values(metadata.get("benefit_line"))
    )


def _file_benefit_lines(source: dict[str, Any], *values: Any) -> tuple[str, ...]:
    return _infer_benefit_lines_from_text(*values) or _source_benefit_lines(source)


def _file_benefit_metadata(source: dict[str, Any], *values: Any) -> dict[str, Any]:
    lines = _file_benefit_lines(source, *values)
    if not lines:
        return {}
    metadata: dict[str, Any] = {"benefit_lines": list(lines)}
    if len(lines) in {1}:
        metadata["benefit_line"] = lines[0]
    return metadata


def _master_list_candidates_from_cells(
    current_section: str,
    cells: list[str],
) -> list[SourceCandidate]:
    """Convert one master-list table row into source candidates."""
    raw_payer_name = _clean_text(cells[0])
    payer_name = re.sub(r"^↳\s*", "", raw_payer_name).strip()
    payer_name = re.sub(r"\s+\([^)]*\)\s*$", "", payer_name).strip() or payer_name
    if not payer_name:
        return []
    entity_type = _infer_entity_type(current_section, raw_payer_name)
    entity_type, url_cell, notes_text = _master_list_url_cell(cells, entity_type)
    urls = tuple(url for url in _http_urls(url_cell) if not _is_placeholder_source_url(url)) or (None,)
    raw_payload_by_field = {
        "section": current_section,
        "raw_payer_name": raw_payer_name,
        "url_cell": url_cell,
        "notes": notes_text,
    }
    if target_payer_query := _master_list_target_payer_query(notes_text):
        raw_payload_by_field["target_payer_query"] = target_payer_query
    repo_root = discovery_override("_repo_root", _repo_root)()
    classify_platform = discovery_override("classify_hosting_platform", classify_hosting_platform)
    return [
        SourceCandidate(
            payer_name=payer_name,
            provider="master-list",
            source_url=str(repo_root / "specs" / "mrf_payer_master_list.md"),
            index_url=url,
            human_url=url,
            status=_master_list_status(url, notes_text),
            source_type="curated_registry",
            access_model="free" if url else "unknown",
            hosting_platform=classify_platform(url),
            parent_group=_infer_parent_group(current_section, payer_name),
            entity_type=entity_type,
            aliases=_master_list_aliases(notes_text),
            benefit_lines=_master_list_benefit_lines(notes_text),
            source_tier=_master_list_source_tier(notes_text, url),
            source_coverage=_master_list_note_values(notes_text, r"source[-_\s]*coverage"),
            vendor_names=_master_list_note_values(notes_text, r"vendor[-_\s]*names?"),
            network_names=_master_list_note_values(notes_text, r"network[-_\s]*names?"),
            plan_names=_master_list_note_values(notes_text, r"plan[-_\s]*names?"),
            confidence=85 if url else 45,
            license_status="curated_public_research",
            review_status="pending",
            raw_payload=dict(raw_payload_by_field),
        )
        for url in urls
    ]


def parse_master_list(markdown_text: str) -> list[SourceCandidate]:
    """Parse the markdown source list into source candidates."""
    candidates: list[SourceCandidate] = []
    current_section = ""
    for raw_line in (markdown_text or "").splitlines():
        line = raw_line.strip()
        if line.startswith("## "):
            current_section = _clean_text(line.lstrip("# "))
            continue
        if not line.startswith("|") or "---" in line:
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if len(cells) < 3 or cells[0].lower().startswith(("payer", "blue plan")):
            continue
        candidates.extend(_master_list_candidates_from_cells(current_section, cells))
    return _dedupe_candidates(candidates)


def _normalize_entity_type(value: Any) -> str | None:
    text = _clean_text(value).lower().replace(" ", "_")
    return text or None


def _infer_entity_type(section: str, payer_name: str) -> str | None:
    text = f"{section} {payer_name}".lower()
    if "bcbs" in text or "blue cross" in text or "blue shield" in text:
        return "blue"
    if "medicaid" in text or "mco" in text:
        return "medicaid_mco"
    if "tpa" in text:
        return "tpa"
    if "provider" in text:
        return "provider_sponsored"
    if "dtc" in text:
        return "dtc"
    if "national" in text:
        return "national"
    if "regional" in text:
        return "regional"
    return None


def _infer_parent_group(section: str, payer_name: str) -> str | None:
    text = f"{section} {payer_name}".lower()
    group_by_keyword = {
        "united": "UHG",
        "elevance": "Elevance",
        "anthem": "Elevance",
        "aetna": "CVS/Aetna",
        "cigna": "Cigna",
        "humana": "Humana",
        "centene": "Centene",
        "hcsc": "HCSC",
        "highmark": "Highmark",
        "kaiser": "Kaiser",
        "molina": "Molina",
    }
    for needle, group in group_by_keyword.items():
        if needle in text:
            return group
    if "bcbs" in text or "blue cross" in text or "blue shield" in text:
        return "BCBSA-independent"
    return None


def _candidate_target_payer_query(candidate: SourceCandidate) -> str | None:
    query = _clean_text((candidate.raw_payload or {}).get("target_payer_query"))
    return query.lower() if query else None


def _candidate_target_payer_query_display(candidate: SourceCandidate) -> str | None:
    return _clean_text((candidate.raw_payload or {}).get("target_payer_query")) or None


def _dedupe_candidates(candidates: list[SourceCandidate]) -> list[SourceCandidate]:
    by_key: dict[tuple[str, str | None, str | None], SourceCandidate] = {}
    canonical_or_none = discovery_override("_canonical_or_none", _canonical_or_none)

    def rank(item: SourceCandidate) -> tuple[int, int, int]:
        """Rank duplicate source candidates by status and URL coverage."""
        status_rank = {
            "active": 5,
            "stale": 4,
            "needs_review": 3,
            "unsupported": 1,
            "archived": 0,
        }.get(str(item.status or "").lower(), 2)
        item_url = item.index_url or item.human_url or ""
        return (status_rank, 1 if item_url else 0, len(item_url))

    for item in candidates:
        key = (
            _clean_text(item.payer_name).lower(),
            canonical_or_none(item.index_url or item.human_url),
            _candidate_target_payer_query(item),
        )
        previous = by_key.get(key)
        if previous is None or rank(item) > rank(previous):
            by_key[key] = item
    return list(by_key.values())


def _parse_file_probe_types(value: Any) -> tuple[str, ...]:
    default_types = discovery_override("DEFAULT_FILE_PROBE_TYPES", DEFAULT_FILE_PROBE_TYPES)
    if value is None or value == "":
        return default_types
    if isinstance(value, str):
        raw_items = re.split(r"[, ]+", value)
    else:
        raw_items = []
        for item in value:
            raw_items.extend(re.split(r"[, ]+", str(item)))
    items: list[str] = []
    for item in raw_items:
        text = str(item or "").strip().lower()
        if text and text not in items:
            items.append(text)
    return tuple(items or default_types)


def _parse_text_filter_values(value: Any) -> tuple[str, ...]:
    if value is None or value == "":
        return ()
    if isinstance(value, str):
        raw_items = re.split(r"[, ]+", value)
    else:
        raw_items = []
        for item in value:
            raw_items.extend(re.split(r"[, ]+", str(item)))
    items: list[str] = []
    for item in raw_items:
        text = str(item or "").strip().lower()
        if text and text not in items:
            items.append(text)
    return tuple(items)


def _normalize_text_query(value: Any) -> str | None:
    text = _clean_text(value)
    return text or None


def _is_candidate_text_filter_match(
    candidate: SourceCandidate,
    *,
    entity_types: tuple[str, ...],
    payer_query: str | None,
) -> bool:
    if entity_types:
        entity_type = str(candidate.entity_type or "").lower()
        if not any(item in entity_type for item in entity_types):
            return False
    if payer_query:
        query = _clean_text(payer_query).lower()
        target_payer_query = _candidate_target_payer_query(candidate)
        searchable_names = (
            candidate.payer_name,
            *candidate.aliases,
            target_payer_query or "",
        )
        if not any(_is_candidate_search_name_match(name, query) for name in searchable_names):
            return False
    return True
