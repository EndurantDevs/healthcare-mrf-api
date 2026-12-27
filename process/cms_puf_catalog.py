# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Versioned public CMS marketplace PUF source catalog with optional file override."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any
from urllib.parse import urlsplit

CMS_PUF_CATALOG_VERSION = "2026-2027-v1"
CMS_PUF_CATALOG_FILE_ENV = "HLTHPRT_CMS_PUF_CATALOG_FILE"

_YEAR_RE = re.compile(r"^\d{4}$")
_DATED_SECTIONS = frozenset(
    {
        "plan_attributes",
        "state_plan_attributes",
        "price_plan",
        "benefits",
        "rate_review",
        "plan_transparency",
    }
)
CMS_PUF_CATALOG_SECTIONS = frozenset({"mrf", *_DATED_SECTIONS})

DEFAULT_CMS_PUF_MRF_URLS: tuple[str, ...] = (
    "https://download.cms.gov/marketplace-puf/2027/machine-readable-url-puf.zip",
    "https://download.cms.gov/marketplace-puf/2026/machine-readable-url-puf.zip",
    "https://download.cms.gov/marketplace-puf/2025/machine-readable-url-puf.zip",
)
DEFAULT_CMS_PUF_PLAN_ATTRIBUTES: tuple[Mapping[str, str], ...] = (
    MappingProxyType({"year": "2027", "url": "https://download.cms.gov/marketplace-puf/2027/plan-attributes-puf.zip"}),
    MappingProxyType({"year": "2026", "url": "https://download.cms.gov/marketplace-puf/2026/plan-attributes-puf.zip"}),
)
DEFAULT_CMS_PUF_STATE_PLAN_ATTRIBUTES: tuple[Mapping[str, str], ...] = (
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/californiasbpuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/coloradosbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/connecticutsbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/districtofcolumbiapuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/georgiasbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/idahosbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/kentuckysbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/mainesbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/marylandsbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/massachusettssbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/minnesotasbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/nevadasbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/newjerseysbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/newmexicosbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/newyorksbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/oregonsbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/pennsylvaniasbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/rhodeislandsbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/vermontsbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/virginiasbepuf2026.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/washingtonsbepuf2026.zip"}),
)
DEFAULT_CMS_PUF_PRICE_PLAN: tuple[Mapping[str, str], ...] = (
    MappingProxyType({"year": "2027", "url": "https://download.cms.gov/marketplace-puf/2027/rate-puf.zip"}),
    MappingProxyType({"year": "2026", "url": "https://download.cms.gov/marketplace-puf/2026/rate-puf.zip"}),
)
DEFAULT_CMS_PUF_BENEFITS: tuple[Mapping[str, str], ...] = (
    MappingProxyType(
        {"year": "2027", "url": "https://download.cms.gov/marketplace-puf/2027/benefits-and-cost-sharing-puf.zip"}
    ),
    MappingProxyType(
        {"year": "2026", "url": "https://download.cms.gov/marketplace-puf/2026/benefits-and-cost-sharing-puf.zip"}
    ),
)
DEFAULT_CMS_PUF_RATE_REVIEW: tuple[Mapping[str, str], ...] = (
    MappingProxyType({"year": "2027", "url": "https://www.cms.gov/files/zip/urr-puf-2027.zip"}),
    MappingProxyType({"year": "2026", "url": "https://www.cms.gov/files/zip/py2026-puf-20260327.zip"}),
)
DEFAULT_CMS_PUF_PLAN_TRANSPARENCY: tuple[Mapping[str, str], ...] = (
    MappingProxyType(
        {"year": "2027", "url": "https://download.cms.gov/marketplace-puf/2027/transparency-in-coverage-puf.zip"}
    ),
    MappingProxyType(
        {"year": "2026", "url": "https://download.cms.gov/marketplace-puf/2026/transparency-in-coverage-puf.zip"}
    ),
)

_DEFAULT_DATED_BY_SECTION: Mapping[str, tuple[Mapping[str, str], ...]] = MappingProxyType(
    {
        "plan_attributes": DEFAULT_CMS_PUF_PLAN_ATTRIBUTES,
        "state_plan_attributes": DEFAULT_CMS_PUF_STATE_PLAN_ATTRIBUTES,
        "price_plan": DEFAULT_CMS_PUF_PRICE_PLAN,
        "benefits": DEFAULT_CMS_PUF_BENEFITS,
        "rate_review": DEFAULT_CMS_PUF_RATE_REVIEW,
        "plan_transparency": DEFAULT_CMS_PUF_PLAN_TRANSPARENCY,
    }
)


def _validated_https_url(raw_url: Any, *, section: str) -> str:
    if not isinstance(raw_url, str):
        raise ValueError(f"CMS PUF catalog section {section!r} requires HTTPS URL strings")
    cleaned = raw_url.strip()
    if not cleaned or any(ch.isspace() for ch in cleaned):
        raise ValueError(f"CMS PUF catalog section {section!r} has an invalid URL {raw_url!r}")
    parsed = urlsplit(cleaned)
    if parsed.scheme != "https" or not parsed.netloc:
        raise ValueError(f"CMS PUF catalog section {section!r} requires non-empty https:// URLs, got {raw_url!r}")
    return cleaned


def _validated_year(raw_year: Any, *, section: str) -> str:
    if isinstance(raw_year, bool) or not isinstance(raw_year, (str, int)):
        raise ValueError(f"CMS PUF catalog section {section!r} requires a 4-digit year")
    year_text = str(raw_year).strip()
    if not _YEAR_RE.fullmatch(year_text):
        raise ValueError(f"CMS PUF catalog section {section!r} has invalid year {raw_year!r}")
    return year_text


def _validate_mrf_section(raw_urls: Any) -> list[str]:
    if not isinstance(raw_urls, list) or not raw_urls:
        raise ValueError("CMS PUF catalog section 'mrf' must be a non-empty list of https:// URLs")
    return [_validated_https_url(entry, section="mrf") for entry in raw_urls]


def _validate_dated_entry(raw_entry: Any, *, section: str) -> dict[str, str]:
    if not isinstance(raw_entry, Mapping):
        raise ValueError(f"CMS PUF catalog section {section!r} entries must be JSON objects")
    unknown_fields = sorted(set(raw_entry) - {"url", "year"})
    if unknown_fields:
        raise ValueError(f"CMS PUF catalog section {section!r} has unknown entry field(s): {', '.join(unknown_fields)}")
    url = _validated_https_url(raw_entry.get("url"), section=section)
    year = _validated_year(raw_entry.get("year"), section=section)
    return {"year": year, "url": url}


def _validate_dated_section(raw_entries: Any, *, section: str) -> list[dict[str, str]]:
    if not isinstance(raw_entries, list):
        raise ValueError(f"CMS PUF catalog section {section!r} must be a JSON list")
    return [_validate_dated_entry(entry, section=section) for entry in raw_entries]


def _default_catalog_by_section() -> dict[str, Any]:
    catalog_by_section: dict[str, Any] = {"mrf": list(DEFAULT_CMS_PUF_MRF_URLS)}
    for section, entries in _DEFAULT_DATED_BY_SECTION.items():
        catalog_by_section[section] = [dict(entry) for entry in entries]
    return catalog_by_section


def _parse_override_file(override_path: Path) -> dict[str, Any]:
    try:
        raw_text = override_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ValueError(f"Could not read CMS PUF catalog override file {override_path}: {exc}") from exc
    try:
        parsed_by_section = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON in CMS PUF catalog override file {override_path}: {exc}") from exc
    if not isinstance(parsed_by_section, dict):
        raise ValueError("CMS PUF catalog override must be a JSON object")
    unknown_sections = sorted(set(parsed_by_section) - CMS_PUF_CATALOG_SECTIONS)
    if unknown_sections:
        raise ValueError(f"Unknown CMS PUF catalog section(s): {', '.join(unknown_sections)}")
    return parsed_by_section


def load_cms_puf_catalog(catalog_file: str | Path | None = None) -> dict[str, Any]:
    """Return the validated CMS PUF catalog, applying an optional JSON override file."""
    catalog_by_section = _default_catalog_by_section()
    configured_path = (
        str(catalog_file).strip() if catalog_file is not None else str(os.getenv(CMS_PUF_CATALOG_FILE_ENV, "")).strip()
    )
    if not configured_path:
        return catalog_by_section
    override_by_section = _parse_override_file(Path(configured_path))
    for section, section_entries in override_by_section.items():
        if section == "mrf":
            catalog_by_section["mrf"] = _validate_mrf_section(section_entries)
        else:
            catalog_by_section[section] = _validate_dated_section(section_entries, section=section)
    return catalog_by_section


def cms_puf_mrf_urls(catalog_file: str | Path | None = None) -> list[str]:
    """Return the ordered list of CMS machine-readable URL PUF archive URLs."""
    return list(load_cms_puf_catalog(catalog_file)["mrf"])


def cms_puf_entries(section: str, catalog_file: str | Path | None = None) -> list[dict[str, str]]:
    """Return validated dated CMS PUF archive entries for one catalog section."""
    if section not in _DATED_SECTIONS:
        raise ValueError(f"Unknown dated CMS PUF catalog section: {section!r}")
    return [dict(entry) for entry in load_cms_puf_catalog(catalog_file)[section]]


__all__ = [
    "CMS_PUF_CATALOG_FILE_ENV",
    "CMS_PUF_CATALOG_SECTIONS",
    "CMS_PUF_CATALOG_VERSION",
    "DEFAULT_CMS_PUF_BENEFITS",
    "DEFAULT_CMS_PUF_MRF_URLS",
    "DEFAULT_CMS_PUF_PLAN_ATTRIBUTES",
    "DEFAULT_CMS_PUF_PLAN_TRANSPARENCY",
    "DEFAULT_CMS_PUF_PRICE_PLAN",
    "DEFAULT_CMS_PUF_RATE_REVIEW",
    "DEFAULT_CMS_PUF_STATE_PLAN_ATTRIBUTES",
    "cms_puf_entries",
    "cms_puf_mrf_urls",
    "load_cms_puf_catalog",
]
