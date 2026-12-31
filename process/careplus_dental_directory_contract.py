# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parse the Wisconsin CarePlus Dental directory and its linked practice rosters."""

from __future__ import annotations

import html
import re
from urllib.parse import urljoin, urlsplit

OWNER_ID = "careplus-dental"
SOURCE_ID = "careplus-dental-directory"
ENTRY_ID = "careplus-dental-provider-directory"
ORG_NAME = "CarePlus Dental Plans"
PREFIX = "careplus_dental_directory"
URN = "careplus-dental"
ADAPTER_ID = "careplus-dental-directory-html-v1"
CAPTURE_FORMAT_VERSION = 2
TRANSPORT = "careplus_dental_directory_html"
COVERAGE_MODE = "wisconsin_individual_dental_associates_directory"
IS_FIRST_PARTY_OPERATOR = True
ENDPOINT_SCOPE = "https://www.careplusdentalplans.com"
PRACTICE_SCOPE = "https://www.dentalassociates.com"
INDEX_URL = f"{ENDPOINT_SCOPE}/network-dentists"
PRODUCTS_URL = f"{ENDPOINT_SCOPE}/individuals/find-your-dental-plan"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")
PRODUCTS = ("Diamond", "Platinum", "Preferred")
EXPECTED_CLINICS = frozenset(
    {
        "appleton",
        "appleton-north",
        "fond-du-lac",
        "franklin",
        "glendale",
        "green-bay",
        "green-bay-howard",
        "greenville",
        "kenosha",
        "milwaukee-downtown",
        "milwaukee-miller-park-way",
        "sturtevant",
        "waukesha",
        "wauwatosa",
    }
)

_SLUG = r"[a-z0-9]+(?:-[a-z0-9]+)*"
_HREF = r"""\bhref\s*=\s*["']([^"']+)["']"""
_ANCHOR = re.compile(rf"<a\b[^>]*{_HREF}[^>]*>(.*?)</a>", re.IGNORECASE | re.DOTALL)
_HEADING = re.compile(r"<(h[1-4])\b[^>]*>(.*?)</\1>", re.IGNORECASE | re.DOTALL)
_CARD_HEADING = re.compile(r"<h5\b[^>]*>(.*?)</h5>", re.IGNORECASE | re.DOTALL)
_TAG = re.compile(r"<[^>]+>")
_LINE_BREAK = re.compile(r"<br\s*/?>|</p>", re.IGNORECASE)
_URL_HOSTS = frozenset({urlsplit(ENDPOINT_SCOPE).netloc, urlsplit(PRACTICE_SCOPE).netloc})


def require(condition, code):
    """Reject invalid publisher input with a source-specific error code."""
    if not condition:
        raise ValueError(f"{PREFIX}_{code}")


def clean_text(value):
    """Normalize text cut from publisher HTML headings and tables."""
    return " ".join(html.unescape(_TAG.sub("", value)).split())


def validated_url(url):
    """Allow only exact HTTPS hosts with no URL credentials, custom ports or queries."""
    parsed = urlsplit(url)
    require(
        parsed.scheme == "https" and parsed.netloc in _URL_HOSTS and not parsed.query and not parsed.fragment,
        "url_invalid",
    )
    return parsed


def _scoped_link(href, base, expected_scope, path_pattern):
    url = urljoin(base, html.unescape(href))
    parsed = urlsplit(url)
    if f"{parsed.scheme}://{parsed.netloc}" != expected_scope:
        return None
    if match := re.fullmatch(path_pattern, parsed.path):
        validated_url(url)
        return match[1]
    return None


def _section(page, heading):
    headings = list(_HEADING.finditer(page))
    matches = [index for index, match in enumerate(headings) if clean_text(match[2]) == heading]
    require(len(matches) == 1, "roster_heading_changed")
    index = matches[0]
    stop = headings[index + 1].start() if index + 1 < len(headings) else len(page)
    return page[headings[index].end() : stop]


def parse_index(page):
    """Require the entire reviewed list of active Wisconsin clinics."""
    clinics = {
        slug
        for href, _ in _ANCHOR.findall(page)
        if (slug := _scoped_link(href, INDEX_URL, ENDPOINT_SCOPE, rf"/network-dentists/({_SLUG})/?"))
    }
    require(clinics == EXPECTED_CLINICS, "clinic_inventory_changed")
    return sorted(clinics)


def validate_product_scope(page):
    """Verify the individual product matrix still names the same network for each product."""
    network_rows = []
    for row in re.findall(r"<tr\b[^>]*>(.*?)</tr>", page, re.IGNORECASE | re.DOTALL):
        cells = tuple(
            clean_text(cell) for cell in re.findall(r"<t[dh]\b[^>]*>(.*?)</t[dh]>", row, re.IGNORECASE | re.DOTALL)
        )
        if cells and cells[0] == "Dental Provider Network":
            network_rows.append(cells[1:])
    page_text = clean_text(page)
    require(
        network_rows == [("Dental Associates",) * len(PRODUCTS)]
        and all(f"Dental Associates {product}" in page_text for product in PRODUCTS),
        "individual_product_scope_changed",
    )


def _profile_slug(href, base):
    # The practice moved profiles from /dentists to /find-a-dentist and both are still used by CarePlus.
    return _scoped_link(href, base, PRACTICE_SCOPE, rf"/(?:dentists|find-a-dentist)/({_SLUG})/?")


def _clinic_address(page):
    headings = list(_HEADING.finditer(page))
    first = next((index for index, match in enumerate(headings) if match[1].lower() == "h1"), None)
    require(first is not None and first + 1 < len(headings), "clinic_heading_changed")
    name = clean_text(headings[first][2])
    summary = page[headings[first].end() : headings[first + 1].start()]
    fields = [line for part in _LINE_BREAK.split(summary) if (line := clean_text(part))]
    city_zip = re.fullmatch(r"(.+?),?\s+WI\s+(\d{5}(?:-\d{4})?)", fields[1]) if len(fields) >= 2 else None
    phones = re.findall(r"""href=["']tel:([0-9().+ -]+)["']""", summary, re.IGNORECASE)
    require(
        name.startswith("Dental Associates") and city_zip is not None and len(phones) == 1, "clinic_address_changed"
    )
    phone = re.sub(r"\D", "", phones[0]).removeprefix("1")
    require(len(phone) == 10, "clinic_phone_invalid")
    return {"name": name, "street": fields[0], "city": city_zip[1].rstrip(","), "zip": city_zip[2], "phone": phone}


def _payer_roster(section):
    provider_by_slug = {}
    anchors = list(_ANCHOR.finditer(section))
    for index, anchor in enumerate(anchors):
        slug = _profile_slug(anchor[1], ENDPOINT_SCOPE)
        if not slug:
            continue
        name = clean_text(anchor[2])
        require(name and len(name) <= 200 and slug not in provider_by_slug, "payer_roster_entry_invalid")
        stop = anchors[index + 1].start() if index + 1 < len(anchors) else len(section)
        suffix = clean_text(_LINE_BREAK.split(section[anchor.end() : stop], maxsplit=1)[0]).strip(" -–—")
        require(len(suffix) <= 200, "payer_roster_specialty_invalid")
        provider_by_slug[slug] = {"name": name, "specialty": suffix}
    require(provider_by_slug, "payer_roster_empty")
    return provider_by_slug


def parse_payer_clinic(page):
    """Capture the carrier's location data and its explicit clinician list."""
    section = _section(page, "Dentists and Specialists")
    practice_slugs = {
        slug
        for href, _ in _ANCHOR.findall(section)
        if (slug := _scoped_link(href, ENDPOINT_SCOPE, PRACTICE_SCOPE, rf"/locations/({_SLUG})/?"))
    }
    require(len(practice_slugs) == 1, "practice_clinic_link_changed")
    return {
        **_clinic_address(page),
        "practice_slug": practice_slugs.pop(),
        "payer_roster": _payer_roster(section),
    }


def parse_practice_roster(page):
    """Read clinician cards inside the practice's visible clinic roster."""
    section = _section(page, "Meet Our Dentists")
    provider_by_slug = {}
    for href, inner in _ANCHOR.findall(section):
        slug = _profile_slug(href, PRACTICE_SCOPE)
        if not slug:
            continue
        card_headings = [clean_text(raw) for raw in _CARD_HEADING.findall(inner)]
        require(bool(card_headings), "practice_roster_entry_invalid")
        name = card_headings[0]
        specialty = card_headings[1] if len(card_headings) > 1 else ""
        require(
            name and len(name) <= 200 and len(specialty) <= 200 and slug not in provider_by_slug,
            "practice_roster_entry_invalid",
        )
        provider_by_slug[slug] = {"name": name, "specialty": specialty}
    require(provider_by_slug, "practice_roster_empty")
    return provider_by_slug
