# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public Trinity Health Michigan provider pages, parsed into one clinician and every listed office."""

from __future__ import annotations

import html
import json
import re
from typing import NamedTuple

from process.provider_directory_projection_fhir_values import is_valid_npi

OWNER_ID = "trinity-health-michigan"
SOURCE_ID = "trinity-health-michigan-directory"
ENTRY_ID = "trinity-health-michigan-provider-directory"
ORG_NAME = "Trinity Health Michigan"
PREFIX = "trinity_health_michigan_directory"
URN = "trinity-health-michigan"
ADAPTER_ID = "trinity-health-michigan-provider-pages-v1"
TRANSPORT = "trinity_health_michigan_provider_pages"
COVERAGE_MODE = "health_system_provider_sitemap"
ENDPOINT_SCOPE = "https://www.trinityhealthmichigan.org"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")

SITEMAP_URL = f"{ENDPOINT_SCOPE}/sitemaps/providers/sitemap.xml"
# The sitemap listed 5,919 providers in December 2026. A much shorter list would silently drop offices.
MIN_PROVIDERS = 3_000
MAX_PROVIDERS = 20_000

_PROVIDER_URL = re.compile(rf"{re.escape(ENDPOINT_SCOPE)}/provider/([a-z0-9][a-z0-9_-]{{0,200}})")
_JSON_LD = re.compile(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', re.S)
_SPECIALTIES = re.compile(r'<div id="services".*?<ul>(.*?)</ul>', re.S)
_OFFICE_START = '<div class="hgm-provider-locations__location col-'
_OFFICE_END = "<!-- &__location -->"
_OFFICE_NAME = re.compile(r"<h4>(.*?)</h4>", re.S)
_ADDRESS = re.compile(r"<address>(.*?)</address>", re.S)
_PHONE = re.compile(r'href="tel:([^"]*)"')
_CITY_LINE = re.compile(r"(.+?),\s*([A-Z]{2})\s+(\d{5})(?:[- ]?\d{4})?")
_PO_BOX = re.compile(r"P\.?\s*O\.?\s*Box\b", re.I)
# The site prints numbers such as 1000000020 for clinicians without an NPI. They pass the check
# digit, but no NPI in NPPES (9.9 million in December 2026) has a digit four times in a row.
_PLACEHOLDER_NPI = re.compile(r"(\d)\1{3}")


class TrinityHealthMichiganDirectoryError(ValueError):
    """Stop the capture before an incomplete or changed directory becomes a candidate."""


def require(condition, code):
    """Raise a source-scoped failure code."""
    if not condition:
        raise TrinityHealthMichiganDirectoryError(f"{PREFIX}_{code}")


class Office(NamedTuple):
    """One office of one clinician, as printed on the provider page."""

    name: str
    street: str
    suite: str
    city: str
    state: str
    zip_code: str
    phone: str


class Profile(NamedTuple):
    """One provider page. Entries without a complete street address are counted, not kept."""

    npi: str
    name: str
    specialties: tuple[str, ...]
    offices: tuple[Office, ...]
    unusable_offices: int


def provider_url(slug):
    """Address one provider page."""
    return f"{ENDPOINT_SCOPE}/provider/{slug}"


def _text(markup):
    return " ".join(html.unescape(re.sub(r"<[^>]*>", " ", markup)).split())


def parse_sitemap(document):
    """Return every provider page the publisher lists, or fail when the list is cut off or changed."""
    page = document.decode("utf-8", "replace")
    require(page.rstrip().endswith("</urlset>"), "sitemap_incomplete")
    urls = [html.unescape(url.strip()) for url in re.findall(r"<loc>([^<]*)</loc>", page)]
    slugs = {match[1] for url in urls if (match := _PROVIDER_URL.fullmatch(url))}
    require(len(slugs) == sum("/provider/" in url for url in urls), "sitemap_changed")
    require(MIN_PROVIDERS <= len(slugs) <= MAX_PROVIDERS, f"sitemap_size_invalid:{len(slugs)}")
    return sorted(slugs)


def _physician(page):
    """Read the page's schema.org record, which holds the clinician's NPI and name."""
    for document in _JSON_LD.findall(page):
        try:
            record = json.loads(document)
        except ValueError:
            continue
        if isinstance(record, dict) and record.get("@type") == "Physician":
            return record
    return None


def _office(markup):
    """Read one office, or return None when the page prints no complete street address for it."""
    block, end, _rest = markup.partition(_OFFICE_END)
    if not end:
        return None
    name, address, phone = _OFFICE_NAME.search(block), _ADDRESS.search(block), _PHONE.search(block)
    lines = [line for part in re.split(r"<br\s*/?>", address[1]) if (line := _text(part))] if address else []
    place = _CITY_LINE.fullmatch(lines[-1]) if len(lines) > 1 else None
    if place is None or _PO_BOX.match(lines[0]):
        return None
    return Office(
        _text(name[1]) if name else "",
        lines[0],
        " ".join(lines[1:-1]),
        *place.groups(),
        html.unescape(phone[1]).strip() if phone else "",
    )


def parse_profile(document):
    """Read one provider page, or return None when it is not a complete provider page."""
    page = document.decode("utf-8", "replace")
    record = _physician(page)
    if record is None or "</html>" not in page[-200:]:
        return None
    npi = str(record.get("identifier") or "").strip()
    services = _SPECIALTIES.search(page)
    labels = [_text(item) for item in re.findall(r"<li>(.*?)</li>", services[1], re.S)] if services else []
    offices = [_office(markup) for markup in page.split(_OFFICE_START)[1:]]
    if len(offices) == 1 and offices[0] and not offices[0].phone:
        # The clinician's own number can only belong to the one office the page lists.
        offices = [offices[0]._replace(phone=str(record.get("telephone") or "").strip())]
    return Profile(
        npi if is_valid_npi(npi) and not _PLACEHOLDER_NPI.search(npi) else "",
        _text(str(record.get("name") or "")),
        tuple(dict.fromkeys(filter(None, labels))),
        tuple(dict.fromkeys(filter(None, offices))),
        offices.count(None),
    )
