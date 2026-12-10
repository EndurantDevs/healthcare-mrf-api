# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, query contract, and HTML parsers for the Three Rivers Preferred finder."""

from __future__ import annotations

import html
import re
from datetime import date
from typing import NamedTuple
from urllib.parse import quote, urlencode

ORG_NAME = "Three Rivers Preferred"
OWNER_ID = "three-rivers-preferred"
PREFIX = "three_rivers_preferred_directory"
URN = "three-rivers-preferred"
SOURCE_ID = "three-rivers-preferred-directory"
ENTRY_ID = "three-rivers-preferred-provider-directory"
ADAPTER_ID = "three-rivers-preferred-finder-html-v1"
TRANSPORT = "three_rivers_preferred_finder_html"
COVERAGE_MODE = "first_party_directory_with_group_level_contracts"
ENDPOINT_SCOPE = "https://www.medpartnersonline.com/Find-a-Provider"
NETWORK_NAME = "Three Rivers Preferred"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")
PAGE_SIZE = 100

_PLACEHOLDER = "__placeholdervalue__"
_ROW_START = '<div class="PageItem" '
_TAG_RE = re.compile(r"<[^>]+>")
_CITY_LINE_RE = re.compile(r"(.+), ([A-Z]{2}) ([0-9]{5}(?:[ -]?[0-9]{4})?)")


class ThreeRiversPreferredDirectoryError(ValueError):
    """Expose static source errors without URLs, credentials, or provider details."""


class Listing(NamedTuple):
    """One published row; an empty name marks a membership held by the group itself."""

    name: str
    credentials: str
    specialty: str
    group: str
    tin: str
    street: str
    city_line: str
    phone: str
    effective: str


class SearchForm(NamedTuple):
    """Release date, publisher notice, and search options of the finder form."""

    release: str
    notice: str
    specialties: tuple[str, ...]
    cities: tuple[str, ...]


def require(is_valid, code):
    """Reject unusable publisher evidence before it enters a candidate dataset."""
    if not is_valid:
        raise ThreeRiversPreferredDirectoryError(f"{PREFIX}_{code}")


def search_url(city=None, page=1):
    """Build the form URL without a city, the full listing for an empty city, or one city listing."""
    parameters = [("Network", NETWORK_NAME)]
    if city is not None:
        parameters += [("ProviderOrGroup", ""), ("Specialty", ""), ("City", city), ("Zip", "")]
        parameters += [("Page", page), ("PerPage", PAGE_SIZE)]
    return f"{ENDPOINT_SCOPE}?{urlencode(parameters, quote_via=quote)}"


def _text(fragment):
    return " ".join(html.unescape(_TAG_RE.sub(" ", fragment)).split())


def _field(block, tag, css_class):
    matched = re.search(rf'<{tag} class="{css_class}"\s*>(.*?)</{tag}>', block, re.DOTALL)
    return _text(matched[1]) if matched else ""


def _options(page, field):
    select = re.search(rf'<select[^>]*FindAProviderForm_{field}".*?</select>', page, re.DOTALL)
    require(select, "form_invalid")
    values = (html.unescape(value) for value in re.findall(r'<option[^>]*\bvalue="([^"]*)"', select[0]))
    return tuple(value for value in values if value and value != _PLACEHOLDER)


def _iso_date(text):
    matched = re.search(r"(\d{1,2})/(\d{1,2})/(\d{4})", text)
    if matched is None:
        return ""
    month, day, year = map(int, matched.groups())
    try:
        return date(year, month, day).isoformat()
    except ValueError:
        return ""


def parse_form(page):
    """Read the release date, the group contract notice, and every search option."""
    release = _iso_date(_field(page, "div", "ProviderLastUpdatedOn"))
    form = SearchForm(
        release, _field(page, "div", "ProviderNetworkNote"), _options(page, "Specialty"), _options(page, "City")
    )
    require(form.release and form.specialties and form.cities, "form_invalid")
    return form


def _split_credentials(text, specialties_by_length):
    folded = text.casefold()
    for specialty in specialties_by_length:
        label = specialty.casefold()
        if folded == label or folded.endswith(f", {label}"):
            return text[: len(text) - len(label)].rstrip(", "), text[len(text) - len(label) :]
    return "", text


def _phone(block):
    digits = re.sub(r"\D", "", _field(block, "div", "PageItemColumn Phone"))
    return digits if len(digits) == 10 and digits != "9999999999" else ""


def _published_row(block, specialties_by_length):
    address = re.search(
        r'<div class="Address"\s*><span class="MobileBlock"\s*>(.*?)<span class="MobileHide"\s*>,</span>\s*</span>'
        r"(.*?)</div>",
        block,
        re.DOTALL,
    )
    require(address, "row_invalid")
    tin = re.sub(r"\D", "", _field(block, "div", "TIN"))
    credentials, specialty = _split_credentials(_field(block, "div", "Credentials"), specialties_by_length)
    listing = Listing(
        _field(block, "div", "Name"),
        credentials,
        specialty,
        _field(block, "span", "GroupName MobileBlock"),
        tin.zfill(9) if tin else "",
        _text(address[1]),
        _text(address[2]),
        _phone(block),
        _iso_date(_field(block, "div", "EffectiveDate")),
    )
    require(listing.specialty and (listing.name or listing.group), "row_invalid")
    return listing


def parse_listings(page, specialties):
    """Return the declared result total and every row of one listing page."""
    heading = re.search(r'<div class="PaginationHeading"\s*>\s*\((\d+)\) Results:', page)
    require(heading and "</html>" in page, "listing_invalid")
    by_length = sorted(specialties, key=len, reverse=True)
    return int(heading[1]), [_published_row(block, by_length) for block in page.split(_ROW_START)[1:]]


def split_city_line(city_line):
    """Return city, state, and postal code, or None when the published address is incomplete."""
    matched = _CITY_LINE_RE.fullmatch(city_line)
    if matched is None:
        return None
    digits = re.sub(r"\D", "", matched[3])
    return matched[1], matched[2], f"{digits[:5]}-{digits[5:]}" if len(digits) == 9 else digits
