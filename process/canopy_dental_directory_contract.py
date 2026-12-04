# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities, query contracts, and strict validators for Canopy Insurance Dental."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from urllib.parse import urlencode

from process.provider_directory_projection_fhir_values import is_valid_npi

ORG_NAME = "Canopy Insurance Dental"
PREFIX = "canopy_dental_directory"
URN = "canopy-dental"
COVERAGE_MODE = "first_party_dental_global_pages"
SOURCE_ID = "canopy-dental-directory"
ENTRY_ID = "canopy-dental-provider-directory"
ADAPTER_ID = "canopy-dental-directory-json-v1"
TRANSPORT = "canopy_dental_directory_json"
ENDPOINT_SCOPE = "https://api.canopyinsurancecorp.com"
FILTERS_PATH = "/api/v1/provider-search/filters"
SEARCH_PATH = "/api/v1/provider-search/search"
FILTERS_URL = ENDPOINT_SCOPE + FILTERS_PATH + "?searchtype=dental"
SEARCH_URL = ENDPOINT_SCOPE + SEARCH_PATH
ORIGIN_URL = "https://www.canopyinsurancecorp.com"
REFERER_URL = ORIGIN_URL + "/provider-search/"

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

DEFAULT_PAGE_SIZE = 5000
MAX_PAGE_SIZE = 5000
BOUNDARY_SEARCH_PAGE_SIZE = 500
OFF_PLAN_SAMPLE_SIZE = 24
OFF_PLAN_DISTANCE_MILES = 5
OFF_PLAN_PAGE_SIZE = 500
MAX_RESPONSE_BYTES = 32 * 1024 * 1024
INITIAL_PROXY_CONCURRENCY = 2
MAX_PROXY_CONCURRENCY = 4
MAX_REQUESTS_PER_SECOND = 4.0
PROXY_RATE_PER_SLOT = 0.5
MIN_REQUEST_INTERVAL = 0.5
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0
MAX_ORIGIN_REQUESTS = 10000

BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

KNOWN_NETWORK_SPECS = {
    "dentemax plus": (
        "dentemax-plus",
        "canopy-dental-network-dentemax-plus",
        "Canopy Insurance DenteMax Plus",
        ("DenteMax Plus",),
    ),
    "dentanet": (
        "dentanet",
        "canopy-dental-network-dentanet",
        "Canopy Insurance DentaNet",
        ("DentaNet", "Dentanet"),
    ),
}

_DENTANET_NPI_RE = re.compile(r"^DN(\d{10})$", re.IGNORECASE)
_UUID_LIKE_RE = re.compile(r"^[A-Za-z0-9_-]{8,80}$")
_SLUG_RE = re.compile(r"[^a-z0-9]+")
_TRAILING_CREDENTIALS = frozenset(
    {
        "DDS",
        "DMD",
        "MD",
        "DO",
        "MS",
        "MSD",
        "MSCI",
        "MPH",
        "PHD",
        "FAGD",
        "MAGD",
        "FICD",
        "FACD",
        "PC",
        "PA",
        "LLC",
        "PLLC",
        "BDS",
        "BSDH",
        "RDH",
    }
)


class CanopyDentalDirectoryError(ValueError):
    """Expose static source errors without URLs, credentials, or provider details."""


@dataclass(frozen=True)
class CanopySearchPage:
    """Validated Canopy provider search response page."""

    page_number: int
    records_per_page: int
    total_pages: int
    total_records: int
    entries: tuple[dict, ...]


def require(is_valid, code):
    """Reject malformed publisher evidence before it enters a candidate dataset."""
    if not is_valid:
        raise CanopyDentalDirectoryError(code)


def clean_text(entry_by_field, field_name):
    """Return normalized text for one JSON field, tolerating nulls."""
    if not isinstance(entry_by_field, dict):
        return ""
    raw_field = entry_by_field.get(field_name)
    if raw_field is None or type(raw_field) is bool:
        return ""
    if type(raw_field) in (int, float):
        return str(raw_field).strip()
    if type(raw_field) is not str:
        raise CanopyDentalDirectoryError("canopy_dental_field_type_invalid")
    if len(raw_field) > 2048:
        raise CanopyDentalDirectoryError("canopy_dental_field_too_long")
    return " ".join(raw_field.replace("\xa0", " ").split())


def filters_request_url():
    """Return the public dental filter discovery URL."""
    return FILTERS_URL


def page_request_url(page_number, page_size=DEFAULT_PAGE_SIZE):
    """Build the canonical global paginated dental search URL."""
    require(type(page_number) is int and page_number >= 1, "canopy_dental_page_number_invalid")
    require(type(page_size) is int and 1 <= page_size <= MAX_PAGE_SIZE, "canopy_dental_page_size_invalid")
    query = urlencode(
        [
            ("SearchType", "dental"),
            ("SortBy", "name"),
            ("ResultsPerPage", str(page_size)),
            ("PageNumber", str(page_number)),
        ]
    )
    return f"{SEARCH_URL}?{query}"


def boundary_search_url(search_term, page_number=1, page_size=BOUNDARY_SEARCH_PAGE_SIZE):
    """Build the canonical name-scoped search URL for page-boundary tie-break reconciliation."""
    require(isinstance(search_term, str) and bool(search_term.strip()), "canopy_dental_search_term_invalid")
    require(type(page_number) is int and page_number >= 1, "canopy_dental_page_number_invalid")
    require(type(page_size) is int and 1 <= page_size <= MAX_PAGE_SIZE, "canopy_dental_page_size_invalid")
    query = urlencode(
        [
            ("SearchType", "dental"),
            ("Search", search_term.strip()),
            ("SortBy", "name"),
            ("ResultsPerPage", str(page_size)),
            ("PageNumber", str(page_number)),
        ]
    )
    return f"{SEARCH_URL}?{query}"


def off_plan_zip_url(zip_code, distance_limit=OFF_PLAN_DISTANCE_MILES, page_size=OFF_PLAN_PAGE_SIZE, page_number=1):
    """Build the independent ZIP proximity verification URL."""
    require(isinstance(zip_code, str) and re.fullmatch(r"\d{5}", zip_code) is not None, "canopy_dental_zip_invalid")
    require(type(distance_limit) is int and 1 <= distance_limit <= 50, "canopy_dental_distance_invalid")
    require(type(page_size) is int and 1 <= page_size <= MAX_PAGE_SIZE, "canopy_dental_page_size_invalid")
    require(type(page_number) is int and page_number >= 1, "canopy_dental_page_number_invalid")
    query = urlencode(
        [
            ("SearchType", "dental"),
            ("ZipCode", zip_code),
            ("DistanceLimit", str(distance_limit)),
            ("SortBy", "distance"),
            ("ResultsPerPage", str(page_size)),
            ("PageNumber", str(page_number)),
        ]
    )
    return f"{SEARCH_URL}?{query}"


def strip_provider_name_for_boundary_search(raw_provider_name):
    """Strip trailing clinical credentials so Canopy's Search filter matches all tied rows."""
    cleaned = " ".join((raw_provider_name or "").replace("\xa0", " ").split())
    if not cleaned:
        return ""
    if "," in cleaned:
        surname_part, given_part = cleaned.split(",", 1)
        given_tokens = given_part.split()
        while len(given_tokens) > 1 and re.sub(r"[^A-Za-z]", "", given_tokens[-1]).upper() in _TRAILING_CREDENTIALS:
            given_tokens.pop()
        if given_tokens and re.sub(r"[^A-Za-z]", "", given_tokens[-1]).upper() in _TRAILING_CREDENTIALS:
            given_tokens.pop()
        surname_clean = surname_part.strip()
        if not surname_clean:
            return ""
        return f"{surname_clean}, {' '.join(given_tokens)}" if given_tokens else surname_clean
    tokens = cleaned.split()
    while len(tokens) > 1 and re.sub(r"[^A-Za-z]", "", tokens[-1]).upper() in _TRAILING_CREDENTIALS:
        tokens.pop()
    return " ".join(tokens)


def extract_publisher_npi(raw_code):
    """Extract a valid Luhn 10-digit NPI from publisher-prefixed Dentanet codes; reject DMLN internal codes."""
    trimmed = (raw_code or "").strip()
    if not trimmed:
        return ""
    if is_valid_npi(trimmed):
        return trimmed
    matched = _DENTANET_NPI_RE.fullmatch(trimmed)
    if matched and is_valid_npi(matched.group(1)):
        return matched.group(1)
    return ""


def network_spec_for_label(raw_network):
    """Map an observed Canopy network string to a deterministic (slug, org_id, display_name, aliases) tuple."""
    cleaned = " ".join((raw_network or "").split())
    require(bool(cleaned), "canopy_dental_network_missing")
    known = KNOWN_NETWORK_SPECS.get(cleaned.casefold())
    if known is not None:
        return known
    slug = _SLUG_RE.sub("-", cleaned.casefold()).strip("-")
    require(bool(slug), "canopy_dental_network_invalid")
    return slug[:40], f"canopy-dental-network-{slug[:36]}", f"Canopy Insurance {cleaned}", (cleaned,)


def _validate_coord(raw_coord, bound):
    if raw_coord is None or raw_coord == "":
        return None
    require(type(raw_coord) in (int, float) and not isinstance(raw_coord, bool), "canopy_dental_coordinates_invalid")
    coord = float(raw_coord)
    require(math.isfinite(coord) and -bound <= coord <= bound, "canopy_dental_coordinates_invalid")
    if coord == 0.0:
        return None
    return round(coord, 6)


def _validate_int_or_none(raw_num, code):
    if raw_num is None or raw_num == "":
        return None
    require(type(raw_num) is int and not isinstance(raw_num, bool), code)
    return int(raw_num)


def validate_filters_response(parsed_response):
    """Validate the dental filter metadata response and extract sorted specialty names."""
    require(isinstance(parsed_response, dict), "canopy_dental_filters_invalid")
    options = parsed_response.get("SpecialtyOptions")
    require(isinstance(options, list) and bool(options), "canopy_dental_filters_invalid")
    names = []
    for option in options:
        require(isinstance(option, dict), "canopy_dental_filters_invalid")
        label = clean_text(option, "Name")
        if label:
            names.append(label)
    return tuple(sorted(dict.fromkeys(names)))


def _validate_provider_entry(raw_entry):
    require(isinstance(raw_entry, dict), "canopy_dental_row_invalid")
    provider_address_id = clean_text(raw_entry, "ProviderAddressId")
    require(_UUID_LIKE_RE.fullmatch(provider_address_id) is not None, "canopy_dental_address_id_invalid")
    provider_id = clean_text(raw_entry, "ProviderId")
    require(_UUID_LIKE_RE.fullmatch(provider_id) is not None, "canopy_dental_provider_id_invalid")
    location_id = _validate_int_or_none(raw_entry.get("LocationId"), "canopy_dental_location_id_invalid")
    provider_type = _validate_int_or_none(raw_entry.get("ProviderType"), "canopy_dental_provider_type_invalid")
    raw_npi_code = clean_text(raw_entry, "NPI")
    network_label = clean_text(raw_entry, "Network")
    network_spec_for_label(network_label)
    state_code = clean_text(raw_entry, "State").upper()
    if state_code:
        require(len(state_code) == 2 and state_code.isalpha(), "canopy_dental_state_invalid")
    return {
        "provider_address_id": provider_address_id,
        "provider_id": provider_id,
        "location_id": location_id,
        "provider_type": provider_type,
        "raw_npi_code": raw_npi_code,
        "publisher_npi": extract_publisher_npi(raw_npi_code),
        "provider_name": clean_text(raw_entry, "ProviderName"),
        "specialty": clean_text(raw_entry, "Specialty"),
        "practice_name": clean_text(raw_entry, "PracticeName"),
        "address_line1": clean_text(raw_entry, "AddressLine1"),
        "address_line2": clean_text(raw_entry, "AddressLine2"),
        "city": clean_text(raw_entry, "City"),
        "county": clean_text(raw_entry, "County"),
        "state": state_code,
        "zip_code": clean_text(raw_entry, "ZipCode"),
        "phone": clean_text(raw_entry, "PhoneNumber"),
        "fax": clean_text(raw_entry, "FaxNumber"),
        "latitude": _validate_coord(raw_entry.get("Latitude"), 90.0),
        "longitude": _validate_coord(raw_entry.get("Longitude"), 180.0),
        "network": network_label,
    }


def validate_search_page_response(parsed_response):
    """Validate one Canopy provider search page JSON envelope."""
    require(isinstance(parsed_response, dict), "canopy_dental_response_invalid")
    envelope_by_field = parsed_response.get("ProviderSearchResults")
    require(isinstance(envelope_by_field, dict), "canopy_dental_response_invalid")
    page_number = envelope_by_field.get("PageNumber")
    records_per_page = envelope_by_field.get("RecordsPerPage")
    total_pages = envelope_by_field.get("TotalPages")
    total_records = envelope_by_field.get("TotalRecords")
    is_empty_search = page_number == 0 and total_pages == 0 and total_records == 0
    require(
        all(
            type(val) is int and not isinstance(val, bool)
            for val in (page_number, records_per_page, total_pages, total_records)
        )
        and (page_number >= 1 or is_empty_search)
        and records_per_page >= 1
        and total_pages >= 0
        and total_records >= 0,
        "canopy_dental_pagination_invalid",
    )
    raw_entries = envelope_by_field.get("Results")
    if raw_entries is None:
        raw_entries = []
    require(isinstance(raw_entries, list), "canopy_dental_response_invalid")
    require(not (is_empty_search and raw_entries), "canopy_dental_pagination_invalid")
    entries = tuple(_validate_provider_entry(entry) for entry in raw_entries)
    return CanopySearchPage(
        page_number=page_number,
        records_per_page=records_per_page,
        total_pages=total_pages,
        total_records=total_records,
        entries=entries,
    )
