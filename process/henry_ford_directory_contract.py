# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public Henry Ford Health provider pages, parsed into one clinician and every listed office."""

from __future__ import annotations

import html
import re

from process.health_system_directory_normalization import PO_BOX, Office, Profile

OWNER_ID = "henry-ford-health"
SOURCE_ID = "henry-ford-health-directory"
ENTRY_ID = "henry-ford-health-provider-directory"
ORG_NAME = "Henry Ford Health"
PREFIX = "henry_ford_directory"
URN = "henry-ford-health"
ADAPTER_ID = "henry-ford-health-provider-pages-v1"
TRANSPORT = "henry_ford_health_provider_pages"
COVERAGE_MODE = "health_system_provider_sitemap"
IS_FIRST_PARTY_OPERATOR = True
ENDPOINT_SCOPE = "https://www.henryford.com"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")

SITEMAP_URL = f"{ENDPOINT_SCOPE}/sitemap.xml"
# The sitemap listed 9,586 providers in December 2026. A much shorter list would silently drop offices.
MIN_PROVIDERS = 5_000
MAX_PROVIDERS = 30_000

_DIRECTORY_URL = f"{ENDPOINT_SCOPE}/physician-directory"
_PROVIDER_URL = re.compile(rf"{re.escape(_DIRECTORY_URL)}/([a-z]/[a-z0-9][a-z0-9_-]{{0,200}})")
_NAME = re.compile(r"<h1>(.*?)</h1>", re.S)
_SPECIALTIES = re.compile(r'<span id="specialties">(.*?)</span>', re.S)
_SEX = re.compile(r"<strong>Gender</strong></div>\s*<div[^>]*>\s*(Female|Male)\b")
_OFFICE_START = '<div class="office-details">'
_OFFICE_END = '<div class="map-link">'
_OFFICE_NAME = re.compile(r'<div class="office-header">(.*?)</div>', re.S)
_ADDRESS_FIELD = re.compile(r'id="(address1|address2|city|state|zip)" class="address">(.*?)</', re.S)
_PHONE = re.compile(r'href="tel:([^"]*)"')


class HenryFordDirectoryError(ValueError):
    """Stop the capture before an incomplete or changed directory becomes a candidate."""


def require(condition, code):
    """Raise a source-scoped failure code."""
    if not condition:
        raise HenryFordDirectoryError(f"{PREFIX}_{code}")


def provider_url(slug):
    """Address one provider page."""
    return f"{_DIRECTORY_URL}/{slug}"


def _text(markup):
    return " ".join(html.unescape(re.sub(r"<[^>]*>", " ", markup)).split())


def parse_sitemap(document):
    """Return every provider page in the site's list, or fail when the list is cut off or changed."""
    page = document.decode("utf-8", "replace")
    require(page.rstrip().endswith("</urlset>"), "sitemap_incomplete")
    urls = [html.unescape(url.strip()) for url in re.findall(r"<loc>([^<]*)</loc>", page)]
    slugs = {match[1] for url in urls if (match := _PROVIDER_URL.fullmatch(url))}
    other_pages = {_DIRECTORY_URL, f"{_DIRECTORY_URL}/search-results"}
    listed_urls = {url for url in urls if url.startswith(_DIRECTORY_URL)} - other_pages
    require(len(slugs) == len(listed_urls), "sitemap_changed")
    require(MIN_PROVIDERS <= len(slugs) <= MAX_PROVIDERS, f"sitemap_size_invalid:{len(slugs)}")
    return sorted(slugs)


def _office(markup):
    """Read one office, or return None when the page prints no complete street address for it."""
    block, end, _rest = markup.partition(_OFFICE_END)
    name, phone = _OFFICE_NAME.search(block), _PHONE.search(block)
    text_by_field = {field: _text(text) for field, text in _ADDRESS_FIELD.findall(block)}
    street, suite = text_by_field.get("address1", ""), text_by_field.get("address2", "")
    city, state = text_by_field.get("city", "").rstrip(" ,"), text_by_field.get("state", "")
    zip_code = re.fullmatch(r"(\d{5})(?:-\d{4})?", text_by_field.get("zip", ""))
    if not (end and street and city and re.fullmatch(r"[A-Z]{2}", state) and zip_code) or PO_BOX.match(street):
        return None
    return Office(
        _text(name[1]) if name else "",
        street,
        "" if PO_BOX.match(suite) else suite,
        city,
        state,
        zip_code[1],
        html.unescape(phone[1]).strip() if phone else "",
    )


def parse_profile(document):
    """Read one provider page, or return None when it is not a complete provider page."""
    page = document.decode("utf-8", "replace")
    name = _NAME.search(page)
    if name is None or 'id="providerDetail"' not in page or "</html>" not in page[-200:]:
        return None
    specialties, sex = _SPECIALTIES.search(page), _SEX.search(page)
    labels = _text(specialties[1]).split(",") if specialties else []
    offices = [_office(markup) for markup in page.split(_OFFICE_START)[1:]]
    return Profile(
        # The pages print no NPI. The capture looks every clinician up in NPPES.
        "",
        _text(name[1]),
        tuple(dict.fromkeys(filter(None, map(str.strip, labels)))),
        tuple(dict.fromkeys(filter(None, offices))),
        offices.count(None),
        sex[1][0] if sex else "",
    )
