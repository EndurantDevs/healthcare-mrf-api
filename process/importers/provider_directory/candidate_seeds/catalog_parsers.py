# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Supplemental payer HTML catalog parsers and curated blocker/plan seed builders."""

from __future__ import annotations

import hashlib
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from html.parser import HTMLParser
from typing import Any

from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.candidate_seeds.copy_upsert import _short_error
from process.importers.provider_directory.candidate_seeds.seed_utils import (
    _is_seed_row_query_match,
    _provider_api_base_from_url,
    _provider_directory_base_from_metadata_url,
    _read_text_from_path_or_url,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from scripts.provider_directory_support_contract import SupportDocumentationError, validate_blocker_registry

__all__ = (
    "_AmeriHealthCaritasCatalogParser",
    "_HtmlLinkParser",
    "_amerihealth_seed_rows_from_catalog_html",
    "_capital_blue_cross_product_seed_rows",
    "_contra_costa_fallback_seed_rows",
    "_contra_costa_seed_row",
    "_contra_costa_seed_rows_from_html",
    "_external_splash_target_url",
    "_health_partners_plans_seed_rows",
    "_provider_directory_blocker_seed_rows",
    "_seed_rows_from_amerihealth_caritas_catalog",
    "_seed_rows_from_contra_costa_catalog",
)


_DEFAULT_AMERIHEALTH_CARITAS_DOC_URL = "https://developer.amerihealthcaritas.com/dvp/v1/apidocumentation"
_DEFAULT_CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL = (
    "https://www.cchealth.org/health-insurance/about-cchp-managed-care/apis-for-developers"
)


class _AmeriHealthCaritasCatalogParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._in_cell = False
        self._cell_text: list[str] = []
        self._row: list[str] = []
        self._row_links: list[str] = []
        self.rows: list[tuple[list[str], list[str]]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Capture catalog link metadata from an opening HTML tag."""
        if tag in {"td", "th"}:
            self._in_cell = True
            self._cell_text = []
        if tag == "a" and self._in_cell:
            href = dict(attrs).get("href")
            if href:
                self._row_links.append(href)

    def handle_data(self, data: str) -> None:
        """Accumulate visible catalog text for the active link."""
        if self._in_cell:
            self._cell_text.append(data)

    def handle_endtag(self, tag: str) -> None:
        """Finalize the active catalog link when its HTML tag closes."""
        if tag in {"td", "th"} and self._in_cell:
            self._row.append(" ".join(" ".join(self._cell_text).split()))
            self._cell_text = []
            self._in_cell = False
        if tag == "tr" and self._row:
            self.rows.append((self._row, self._row_links))
            self._row = []
            self._row_links = []


class _HtmlLinkParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._href: str | None = None
        self._text: list[str] = []
        self.links: list[tuple[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Capture candidate URLs from an opening HTML tag."""
        if tag != "a" or self._href is not None:
            return
        href = dict(attrs).get("href")
        if not href:
            return
        self._href = href
        self._text = []

    def handle_data(self, data: str) -> None:
        """Accumulate visible text for the active HTML link."""
        if self._href is not None:
            self._text.append(data)

    def handle_endtag(self, tag: str) -> None:
        """Finalize the active HTML link when its tag closes."""
        if tag != "a" or self._href is None:
            return
        self.links.append((" ".join(" ".join(self._text).split()), self._href))
        self._href = None
        self._text = []


def _external_splash_target_url(href: str | None, *, source_url: str) -> str | None:
    text = monolith_attr("_clean_text")(href)
    if not text:
        return None
    absolute = monolith_override("urllib", urllib).parse.urljoin(source_url, text)
    parsed = monolith_override("urllib", urllib).parse.urlsplit(absolute)
    params = monolith_override("urllib", urllib).parse.parse_qs(parsed.query)
    for key in ("splash", "url"):
        values = params.get(key)
        if values:
            return values[0]
    return absolute


def _amerihealth_seed_rows_from_catalog_html(
    html_text: str,
    *,
    source_query: str | None = None,
    source_url: str = _DEFAULT_AMERIHEALTH_CARITAS_DOC_URL,
    source_date: str | None = None,
) -> list[dict[str, Any]]:
    parser = monolith_override("_AmeriHealthCaritasCatalogParser", _AmeriHealthCaritasCatalogParser)()
    parser.feed(html_text)
    seed_rows: list[dict[str, Any]] = []
    seen_plan_keys: set[tuple[str, str, str]] = set()
    for cells, links in parser.rows:
        if len(cells) < 2 or cells[0].strip().lower() == "planid":
            continue
        plan_code = monolith_attr("_clean_text")(cells[0])
        plan_name = monolith_attr("_clean_text")(cells[1])
        provider_base = next(
            (
                base
                for href in links
                if (base := monolith_override("_provider_api_base_from_url", _provider_api_base_from_url)(href))
            ),
            None,
        )
        if not plan_code or not plan_name or not provider_base:
            continue
        key = (plan_code.lower(), monolith_attr("_payer_alias_key")(plan_name), provider_base)
        if key in seen_plan_keys:
            continue
        seen_plan_keys.add(key)
        seed_row_by_field = {
            "id": f"amerihealth-caritas-{plan_code.lower()}-{monolith_override('hashlib', hashlib).sha1(plan_name.encode('utf-8')).hexdigest()[:8]}",
            "org_name": "AmeriHealth Caritas",
            "plan_name": plan_name,
            "api_base": provider_base,
            "auth_type": "none",
            "last_validated_status": "valid",
            "requires_registration": False,
            "source": "amerihealth-caritas-developer-portal",
            "source_detail": f"official AmeriHealth Caritas Provider Directory API plan_code={plan_code}",
            "source_url": source_url,
            "source_date": source_date,
            "note": "Supplemental Provider Directory source from AmeriHealth Caritas developer portal.",
            "metadata_json": {
                "provider_directory_confirmed_base": provider_base,
                "provider_directory_confirmed_catalog_url": source_url,
                "provider_directory_confirmed_metadata_url": f"{provider_base}/metadata",
                "provider_directory_plan_code": plan_code,
                "provider_directory_supported_resources": list(
                    monolith_attr("AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES")
                ),
            },
        }
        if monolith_override("_is_seed_row_query_match", _is_seed_row_query_match)(seed_row_by_field, source_query):
            seed_rows.append(seed_row_by_field)
    return seed_rows


def _seed_rows_from_amerihealth_caritas_catalog(
    *,
    source_query: str | None = None,
    timeout: int = 30,
    catalog_path: str | None = None,
    catalog_url: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    url = (
        monolith_attr("_clean_text")(catalog_url)
        or monolith_attr("_clean_text")(
            monolith_override("os", os).getenv(monolith_attr("AMERIHEALTH_CARITAS_DOC_URL_ENV"))
        )
        or monolith_attr("AMERIHEALTH_CARITAS_DOC_URL")
    )
    text, source = monolith_override("_read_text_from_path_or_url", _read_text_from_path_or_url)(
        catalog_path, url, timeout=timeout
    )
    rows = monolith_override("_amerihealth_seed_rows_from_catalog_html", _amerihealth_seed_rows_from_catalog_html)(
        text,
        source_query=source_query,
        source_url=source,
    )
    return rows, {"source": source, "rows": len(rows)}


def _contra_costa_seed_row(
    provider_base: str,
    *,
    source_url: str,
    source_date: str | None = None,
    note_suffix: str | None = None,
) -> dict[str, Any]:
    note = "Supplemental Provider Directory source from Contra Costa Health APIs for Developers page."
    if note_suffix:
        note = f"{note} {note_suffix}"
    return {
        "id": f"contra-costa-health-plan-{monolith_override('hashlib', hashlib).sha1(provider_base.encode('utf-8')).hexdigest()[:8]}",
        "org_name": "Contra Costa Health Plan",
        "plan_name": "Contra Costa Health Plan Provider Directory",
        "api_base": provider_base,
        "auth_type": "none",
        "last_validated_status": "valid",
        "requires_registration": False,
        "is_medicaid_mco": True,
        "source": "contra-costa-health-developer-page",
        "source_detail": "official Contra Costa Health Provider Directory API base URL",
        "source_url": source_url,
        "source_date": source_date,
        "note": note,
        "metadata_json": {
            "provider_directory_confirmed_base": provider_base,
            "provider_directory_supported_resources": list(monolith_attr("PUBLIC_DIRECTORY_SEVEN_RESOURCES")),
            "provider_directory_expected_nonempty_resources": sorted(
                monolith_attr("STATE_EXPECTED_NONEMPTY_RESOURCES")
            ),
            "provider_directory_pagination_mode": "opaque_next_link_token",
        },
    }


def _contra_costa_seed_rows_from_html(
    html_text: str,
    *,
    source_query: str | None = None,
    source_url: str = _DEFAULT_CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL,
    source_date: str | None = None,
) -> list[dict[str, Any]]:
    parser = monolith_override("_HtmlLinkParser", _HtmlLinkParser)()
    parser.feed(html_text)
    seed_rows: list[dict[str, Any]] = []
    seen_plan_keys: set[str] = set()
    for label, href in parser.links:
        label_key = monolith_override("re", re).sub(
            r"[^a-z0-9]+", "", (monolith_attr("_clean_text")(label) or "").lower()
        )
        if "providerdirectoryapibaseurl" not in label_key:
            continue
        target_url = monolith_override("_external_splash_target_url", _external_splash_target_url)(
            href, source_url=source_url
        )
        provider_base = monolith_override(
            "_provider_directory_base_from_metadata_url", _provider_directory_base_from_metadata_url
        )(target_url)
        if not provider_base or provider_base in seen_plan_keys:
            continue
        seen_plan_keys.add(provider_base)
        seed_row = monolith_override("_contra_costa_seed_row", _contra_costa_seed_row)(
            provider_base, source_url=source_url, source_date=source_date
        )
        if monolith_override("_is_seed_row_query_match", _is_seed_row_query_match)(seed_row, source_query):
            seed_rows.append(seed_row)
    return seed_rows


def _contra_costa_fallback_seed_rows(
    *,
    source_query: str | None = None,
    source_url: str = _DEFAULT_CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL,
) -> list[dict[str, Any]]:
    row = monolith_override("_contra_costa_seed_row", _contra_costa_seed_row)(
        monolith_attr("CONTRA_COSTA_PROVIDER_DIRECTORY_BASE"),
        source_url=source_url,
        note_suffix=(
            "The official page can block automated fetches, so the importer retains the "
            "confirmed public metadata base as a fallback."
        ),
    )
    return [row] if monolith_override("_is_seed_row_query_match", _is_seed_row_query_match)(row, source_query) else []


def _seed_rows_from_contra_costa_catalog(
    *,
    source_query: str | None = None,
    timeout: int = 30,
    catalog_path: str | None = None,
    catalog_url: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    url = (
        monolith_attr("_clean_text")(catalog_url)
        or monolith_attr("_clean_text")(
            monolith_override("os", os).getenv(monolith_attr("CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL_ENV"))
        )
        or monolith_attr("CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL")
    )
    try:
        text, catalog_source = monolith_override("_read_text_from_path_or_url", _read_text_from_path_or_url)(
            catalog_path,
            url,
            timeout=timeout,
        )
    except Exception as exc:
        seed_rows = monolith_override("_contra_costa_fallback_seed_rows", _contra_costa_fallback_seed_rows)(
            source_query=source_query,
            source_url=url,
        )
        return seed_rows, {
            "source": url,
            "rows": len(seed_rows),
            "fallback": True,
            "error": monolith_override("_short_error", _short_error)(exc),
        }
    seed_rows = monolith_override("_contra_costa_seed_rows_from_html", _contra_costa_seed_rows_from_html)(
        text,
        source_query=source_query,
        source_url=catalog_source,
    )
    if seed_rows:
        return seed_rows, {"source": catalog_source, "rows": len(seed_rows)}
    seed_rows = monolith_override("_contra_costa_fallback_seed_rows", _contra_costa_fallback_seed_rows)(
        source_query=source_query,
        source_url=catalog_source,
    )
    return seed_rows, {
        "source": catalog_source,
        "rows": len(seed_rows),
        "fallback": True,
    }


def _provider_directory_blocker_seed_rows(*, source_query: str | None = None) -> list[dict[str, Any]]:
    try:
        registry = monolith_override("json", json).loads(
            monolith_attr("PROVIDER_DIRECTORY_BLOCKER_REGISTRY_PATH").read_text(encoding="utf-8")
        )
        registry_entries = monolith_override("validate_blocker_registry", validate_blocker_registry)(registry)
    except (
        OSError,
        monolith_override("json", json).JSONDecodeError,
        monolith_override("SupportDocumentationError", SupportDocumentationError),
    ) as exc:
        raise RuntimeError("Provider Directory blocker registry is invalid") from exc
    blocker_rows = []
    for registry_entry in registry_entries:
        source_url = monolith_attr("_clean_text")(registry_entry.get("source_url"))
        blocked_reason = monolith_attr("_clean_text")(registry_entry.get("reason"))
        access_requirement = monolith_attr("_clean_text")(registry_entry.get("access_requirement"))
        row_id = monolith_attr("_clean_text")(registry_entry.get("id"))
        org_name = monolith_attr("_clean_text")(registry_entry.get("display_name"))
        plan_name = monolith_attr("_clean_text")(registry_entry.get("plan_name"))
        blocker_rows.append(
            {
                "id": row_id,
                "org_name": org_name,
                "plan_name": plan_name,
                "api_base": None,
                "auth_type": access_requirement.replace("-", " "),
                "last_validated_status": monolith_attr("PROVIDER_DIRECTORY_CATALOG_BLOCKED_STATUS"),
                "requires_registration": registry_entry.get("requires_registration") is True,
                "source": monolith_attr("PROVIDER_DIRECTORY_BLOCKER_REGISTRY_SOURCE"),
                "source_detail": monolith_attr("_clean_text")(registry_entry.get("source_detail")),
                "source_url": source_url,
                "note": monolith_attr("_clean_text")(registry_entry.get("note")),
                "metadata_json": {
                    "provider_directory_blocked": True,
                    "provider_directory_blocked_reason": blocked_reason,
                    "provider_directory_blocked_operational_status": registry_entry["operational_status"],
                    "provider_directory_blocked_acquisition_method": registry_entry["acquisition_method"],
                    "provider_directory_documented_resources": registry_entry["documented_resources"],
                    "provider_directory_live_verification": registry_entry["live_verification"],
                    "provider_directory_reviewed_at": registry_entry["reviewed_at"],
                    "provider_directory_confirmed_catalog_url": source_url,
                },
            }
        )
    return [
        blocker_record
        for blocker_record in blocker_rows
        if monolith_override("_is_seed_row_query_match", _is_seed_row_query_match)(blocker_record, source_query)
    ]


def _health_partners_plans_seed_rows(*, source_query: str | None = None) -> list[dict[str, Any]]:
    seed_row_by_field = {
        "id": "health-partners-plans-provider-directory",
        "org_name": "Health Partners Plans",
        "plan_name": "Health Partners Plans Provider Directory",
        "api_base": monolith_attr("HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_BASE"),
        "auth_type": "none",
        "last_validated_status": "valid",
        "requires_registration": False,
        "source": "health-partners-plans-fhir-root",
        "source_detail": "official Health Partners Plans public Provider Directory FHIR server",
        "source_url": monolith_attr("HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_BASE"),
        "note": "Supplemental Provider Directory source from the Health Partners Plans public FHIR server.",
    }
    return (
        [seed_row_by_field]
        if monolith_override("_is_seed_row_query_match", _is_seed_row_query_match)(seed_row_by_field, source_query)
        else []
    )


def _capital_blue_cross_product_seed_rows() -> list[dict[str, Any]]:
    """Use the product metadata through the existing supplemental catalog loader."""
    return monolith_override("source_selection", source_selection).capital_blue_cross_product_seed_rows(
        monolith_module()
    )
