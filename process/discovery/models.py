# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared dataclasses, constants, and core parsing helpers for MRF source discovery."""

from __future__ import annotations

import datetime as dt
import html
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from process.discovery.compat import discovery_logger, discovery_override
from process.mrf_discovery_checkpoints import SourceBatchSummary
from process.ptg_parts.canonical import canonicalize_url, semantic_hash

MAX_TOC_BYTES_DEFAULT = 25 * 1024 * 1024
DEFAULT_CONCURRENCY = 10
WRITE_BATCH_SIZE = 2000
HTTP_TOTAL_TIMEOUT = 300
HTTP_READ_TIMEOUT = 120
DEFAULT_FILE_PROBE_TYPES = ("in-network", "allowed-amounts")
DISCOVERY_CATALOG_EXPORT_VERSION = 1
USER_AGENT = "HealthPorta mrf-source-discovery/1.0"
TOC_TARGET_TIMEOUT_SECONDS = 180.0
CRAWL_ROW_WRITE_TIMEOUT_SECONDS = 0.0
DEFAULT_SOURCE_QUERY_EXPANSION_PLATFORMS = (
    "sapphire",
    "aetna_health1",
    "uhc_public_blobs",
    "mymedicalshopper_talon",
    "mymedicalshopper_talon_bounded",
    "healthcarebluebook_mrf",
    "html_mrf_with_healthcarebluebook",
    "auxiant_wordpress",
    "payercompass_mrf",
)
TARGETED_SOURCE_QUERY_EXPANSION_PLATFORMS = (
    "mymedicalshopper_talon",
    "mymedicalshopper_talon_bounded",
    "healthcarebluebook_mrf",
    "html_mrf_with_healthcarebluebook",
    "payercompass_mrf",
    "uhc_public_blobs",
    "aetna_health1",
    "sapphire",
    "auxiant_wordpress",
)
TOC_LEVEL_QUERY_EXPANSION_RESOLVERS = frozenset(
    {
        "cigna_static_mrf_lookup",
        "kaiser_monthly_inventory",
        "monthly_toc_templates",
    }
)
SOURCE_QUERY_EXPANSION_PLATFORM_RANK = {
    platform: rank for rank, platform in enumerate(TARGETED_SOURCE_QUERY_EXPANSION_PLATFORMS)
}
NON_IMPORTABLE_SOURCE_STATUSES = {
    "archived",
    "needs_review",
    "stale",
    "unsupported",
}
LEGAL_ENTITY_QUERY_STOPWORDS = {
    "co",
    "company",
    "corp",
    "corporation",
    "inc",
    "incorporated",
    "llc",
    "ltd",
    "limited",
}
_MONTH_NAME_TO_NUMBER = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}
_SOURCE_TIER_ALIASES = {
    "": "mrf_importable",
    "mrf": "mrf_importable",
    "mrf_importable": "mrf_importable",
    "importable": "mrf_importable",
    "tic": "mrf_importable",
    "coverage": "coverage_evidence",
    "coverage_evidence": "coverage_evidence",
    "aca": "coverage_evidence",
    "employer": "coverage_evidence",
    "sbc": "coverage_evidence",
    "benefit": "coverage_evidence",
    "benefits": "coverage_evidence",
    "directory": "directory_evidence",
    "directory_evidence": "directory_evidence",
    "provider_directory": "directory_evidence",
    "vendor_directory": "directory_evidence",
}
_BENEFIT_LINE_ALIASES = {
    "medical": "medical",
    "health": "medical",
    "healthcare": "medical",
    "dental": "dental",
    "pediatric_dental": "dental",
    "paediatric_dental": "dental",
    "child_dental": "dental",
    "children_dental": "dental",
    "children's_dental": "dental",
    "vision": "vision",
    "optical": "vision",
    "mixed": "mixed",
    "unknown": "unknown",
}
_DEFAULT_SOURCE_IDENTITY_AMBIGUOUS = "mrf_discovery_source_identity_ambiguous"


@dataclass(frozen=True)
class SourceCandidate:
    payer_name: str
    provider: str
    source_url: str | None = None
    index_url: str | None = None
    human_url: str | None = None
    status: str = "needs_review"
    source_type: str = "community_index"
    access_model: str = "free"
    hosting_platform: str | None = None
    parent_group: str | None = None
    entity_type: str | None = None
    aliases: tuple[str, ...] = ()
    benefit_lines: tuple[str, ...] = ("medical",)
    source_tier: str = "mrf_importable"
    states: tuple[str, ...] = ()
    eins: tuple[str, ...] = ()
    source_coverage: tuple[str, ...] = ()
    vendor_names: tuple[str, ...] = ()
    network_names: tuple[str, ...] = ()
    plan_names: tuple[str, ...] = ()
    confidence: int | None = None
    license_status: str = "public_directory"
    review_status: str = "pending"
    num_plans: int | None = None
    num_files: int | None = None
    num_indices: int | None = None
    latest_index_date: str | None = None
    total_compressed_size: int | None = None
    raw_payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PrivateQueryContext:
    """One private employer-to-carrier lookup without repository-owned identity data."""

    target_payer_query: str
    carrier_query: str
    benefit_line: str
    metadata_by_key: dict[str, Any] = field(default_factory=dict)


@dataclass
class DiscoveryResult:
    providers: list[str]
    candidates: int = 0
    payers: int = 0
    sources: int = 0
    urls_checked: int = 0
    plans: int = 0
    files: int = 0
    files_probed: int = 0
    file_probe_ok: int = 0
    crawl_run_id: str | None = None
    errors: list[dict[str, Any]] = field(default_factory=list)
    source_batch_summary: SourceBatchSummary | None = None
    process_workers: int = 1

    @property
    def pending_identity_count(self) -> int:
        """Count candidates still awaiting unambiguous source continuity."""
        ambiguous_code = discovery_override("SOURCE_IDENTITY_AMBIGUOUS", _DEFAULT_SOURCE_IDENTITY_AMBIGUOUS)
        return sum(error.get("code") == ambiguous_code for error in self.errors)

    def as_dict(self) -> dict[str, Any]:
        """Serialize discovery counters, errors, and run identity."""
        export_version = discovery_override("DISCOVERY_CATALOG_EXPORT_VERSION", DISCOVERY_CATALOG_EXPORT_VERSION)
        result_by_field = {
            "catalog_export_version": export_version,
            "providers": self.providers,
            "candidates": self.candidates,
            "payers": self.payers,
            "sources": self.sources,
            "urls_checked": self.urls_checked,
            "plans": self.plans,
            "files": self.files,
            "files_probed": self.files_probed,
            "file_probe_ok": self.file_probe_ok,
            "crawl_run_id": self.crawl_run_id,
            "errors": self.errors,
            "pending_identity_count": self.pending_identity_count,
            "identity_resolution_complete": self.pending_identity_count == 0,
            "process_workers": self.process_workers,
        }
        if self.source_batch_summary is not None:
            result_by_field.update(self.source_batch_summary.proof_metrics())
        return result_by_field


@dataclass(frozen=True)
class CrawlTarget:
    source: dict[str, Any]
    url: str
    label: str | None = None
    resolved_from_url: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC).replace(tzinfo=None)


def _id(prefix: str, payload: Any) -> str:
    return f"{prefix}_{semantic_hash(payload, domain=prefix)}"


def _clean_text(value: Any) -> str:
    text = html.unescape(str(value or "")).replace("\xa0", " ")
    text = re.sub(r"<[^>]+>", " ", text)
    text = text.replace("**", "").replace("*", "").replace("`", "")
    text = re.sub(r"\s+", " ", text).strip()
    return text.strip()


def _slug(value: str) -> str:
    text = re.sub(r"[^a-z0-9]+", "-", str(value or "").lower()).strip("-")
    return text[:80] or "mrf-source"


def _slug_label(value: str | None) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    return re.sub(r"\s+", " ", text.replace("_", " ").replace("-", " ")).strip().title()


def _mrf_file_plan_label(path: str) -> str | None:
    name = Path(path).name
    name = re.sub(r"\.(?:json(?:\.gz)?|zip|7z|csv)$", "", name, flags=re.I)
    name = re.sub(r"^\d{4}-\d{2}-\d{2}[_-]", "", name)
    name = re.sub(
        r"[_-](?:in[_-]?network|in[_-]?network[_-]?rates|allowed[_-]?amounts?|rates?)$",
        "",
        name,
        flags=re.I,
    )
    name = re.sub(
        r"^(?:mrf|tic|toc|index|table[_-]?of[_-]?contents|[a-z0-9]+)[_-]+",
        "",
        name,
        flags=re.I,
    )
    return _slug_label(name)


def _http_urls(value: Any) -> tuple[str, ...]:
    urls: list[str] = []
    for match in re.finditer(r"https?://[^\s|)<>]+", str(value or "")):
        url = html.unescape(match.group(0)).rstrip(".,;…")
        if url and url not in urls:
            urls.append(url)
    return tuple(urls)


def _first_http_url(value: Any) -> str | None:
    urls = _http_urls(value)
    return urls[0] if urls else None


def _is_placeholder_source_url(url: str | None) -> bool:
    raw = str(url or "")
    return "{" in raw or "}" in raw or "`" in raw


def _domain(url: str | None) -> str | None:
    if not url:
        return None
    return urlsplit(str(url)).netloc.lower() or None


def _url_origin(url: str) -> str:
    parsed = urlsplit(url)
    if not parsed.scheme or not parsed.netloc:
        raise ValueError("URL origin is required")
    return f"{parsed.scheme}://{parsed.netloc}"


def _as_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except TypeError, ValueError:
        return None


def _truncate_text(value: Any, limit: int) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    return text[:limit]


def _parse_size_bytes(size_value: Any) -> int | None:
    parsed = _as_int(size_value)
    if parsed is not None:
        return parsed
    text = str(size_value or "").strip().replace(",", "")
    if not text:
        return None
    match = re.match(r"^(?P<number>\d+(?:\.\d+)?)\s*(?P<unit>[kmgtp]?i?b|bytes?)?$", text, flags=re.I)
    if not match:
        return None
    number = float(match.group("number"))
    unit = (match.group("unit") or "b").lower()
    multipliers_by_unit = {
        "b": 1,
        "byte": 1,
        "bytes": 1,
        "kb": 1000,
        "mb": 1000**2,
        "gb": 1000**3,
        "tb": 1000**4,
        "pb": 1000**5,
        "kib": 1024,
        "mib": 1024**2,
        "gib": 1024**3,
        "tib": 1024**4,
        "pib": 1024**5,
    }
    multiplier = multipliers_by_unit.get(unit)
    return int(number * multiplier) if multiplier else None


def _canonical_or_none(url: str | None) -> str | None:
    if not url:
        return None
    try:
        return discovery_override("canonicalize_url", canonicalize_url)(url)
    except Exception as exc:
        discovery_logger().debug("URL canonicalization failed (%s)", type(exc).__name__)
        return str(url).strip() or None


def _strip_html_tags(value: str) -> str:
    return _clean_text(re.sub(r"<[^>]+>", " ", value or ""))


def _normalize_source_tier(value: Any) -> str:
    text = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    return _SOURCE_TIER_ALIASES.get(text, "mrf_importable")


def _normalize_benefit_lines(values: Iterable[Any]) -> tuple[str, ...]:
    lines: list[str] = []
    seen_lines: set[str] = set()
    for value in values:
        for raw_part in re.split(r"[,/]+|\band\b", str(value or ""), flags=re.I):
            key = _clean_text(raw_part).lower().replace(" ", "_")
            normalized = _BENEFIT_LINE_ALIASES.get(key)
            if not normalized or normalized in seen_lines:
                continue
            seen_lines.add(normalized)
            lines.append(normalized)
    return tuple(lines)


def _benefit_line_values(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        return list(value)
    return [value]


def _add_months(value: dt.datetime, offset: int) -> dt.datetime:
    month_index = value.year * 12 + (value.month - 1) + offset
    year = month_index // 12
    month = month_index % 12 + 1
    return value.replace(year=year, month=month, day=1)


def _dedupe_crawl_targets_by_url(targets: list[CrawlTarget]) -> list[CrawlTarget]:
    target_by_url: dict[str, CrawlTarget] = {}
    for target in targets:
        key = _canonical_or_none(target.url) or target.url
        if key not in target_by_url:
            target_by_url[key] = target
    return list(target_by_url.values())


def _source_target_payer_query(source: dict[str, Any]) -> str | None:
    metadata = dict((source or {}).get("metadata_json") or {})
    raw = metadata.get("raw")
    raw = raw if isinstance(raw, dict) else {}
    return _clean_text(metadata.get("target_payer_query") or raw.get("target_payer_query")) or None


def _plan_info_from_label(
    label: str,
    *,
    plan_id: str | None = None,
    plan_id_type: str | None = None,
    market_type: str | None = "group",
    infer_ein: bool = False,
) -> list[dict[str, Any]]:
    clean_label = _clean_text(label)
    resolved_plan_id = str(plan_id or "").strip()
    resolved_plan_id_type = plan_id_type
    if not resolved_plan_id and infer_ein:
        match = re.search(r"\b(?P<ein>\d{9})\b", clean_label)
        if match:
            resolved_plan_id = match.group("ein")
            resolved_plan_id_type = "ein"
    if not clean_label and not resolved_plan_id:
        return []
    return [
        {
            "plan_id": resolved_plan_id or None,
            "plan_id_type": resolved_plan_id_type,
            "plan_market_type": market_type,
            "plan_name": clean_label or resolved_plan_id,
        }
    ]


def _metadata_plan_info(metadata: dict[str, Any]) -> list[dict[str, Any]]:
    raw_plan_info = metadata.get("plan_info")
    if not isinstance(raw_plan_info, list):
        return []
    plan_info_rows: list[dict[str, Any]] = []
    for item in raw_plan_info:
        if not isinstance(item, dict):
            continue
        plan_row_by_field = dict(item)
        if "plan_market_type" not in plan_row_by_field and plan_row_by_field.get("market_type"):
            plan_row_by_field["plan_market_type"] = plan_row_by_field.get("market_type")
        if not any(plan_row_by_field.get(key) for key in ("plan_id", "plan_name", "plan_sponsor_name", "issuer_name")):
            continue
        plan_info_rows.append(plan_row_by_field)
    return plan_info_rows
