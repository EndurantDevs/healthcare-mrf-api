# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities, query contracts, and strict HTML parsers for VBA Vision."""

from __future__ import annotations

import hashlib
import html
import math
import re
from dataclasses import dataclass
from urllib.parse import urlencode

from process.vsp_directory_contract import canonical_json

ORG_NAME = "Vision Benefits of America"
PREFIX = "vba_vision_directory"
URN = "vba-vision"
COVERAGE_MODE = "first_party_vision_zcta_cover"
SOURCE_ID = "vba-vision-directory"
ENTRY_ID = "vba-vision-provider-directory"
ADAPTER_ID = "vba-vision-directory-html-v1"
TRANSPORT = "vba_vision_directory_html"
ENDPOINT_SCOPE = "https://online.visionbenefits.com"
SEARCH_PATH = "/Search/SoloDocs.aspx"
SEARCH_URL = ENDPOINT_SCOPE + SEARCH_PATH
REFERER_URL = ENDPOINT_SCOPE + "/Search/default.aspx"

PAYER_ORG_ID = "vba-vision-payer"
NETWORK_ID = "vba-vision"
NETWORK_ORG_ID = "vba-vision-network"
NETWORK_NAME = "VBA Vision Network"
NETWORK_ALIASES = (
    "VBA",
    "VBA Vision",
    "Vision Benefits of America",
    "VBA Participating Providers",
)

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

SERVER_MAX_ROWS = 2000
MIN_RADIUS = 1
MAX_RADIUS = 400
MAX_FRONTIER_RADIUS = 1500
LIVENESS_RADIUS = 5000
MAX_UNKNOWN_ORIGINS = 500
OFF_PLAN_SAMPLE_SIZE = 40
OFF_PLAN_DISTANCE_MILES = 10
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
INITIAL_PROXY_CONCURRENCY = 4
MAX_PROXY_CONCURRENCY = 12
MAX_REQUESTS_PER_SECOND = 12.0
PROXY_RATE_PER_SLOT = 1.0
MIN_REQUEST_INTERVAL = 0.15
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0
MAX_ORIGIN_REQUESTS = 5000

BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

US_JURISDICTIONS = frozenset(
    {
        "AK",
        "AL",
        "AR",
        "AS",
        "AZ",
        "CA",
        "CO",
        "CT",
        "DC",
        "DE",
        "FL",
        "GA",
        "GU",
        "HI",
        "IA",
        "ID",
        "IL",
        "IN",
        "KS",
        "KY",
        "LA",
        "MA",
        "MD",
        "ME",
        "MI",
        "MN",
        "MO",
        "MP",
        "MS",
        "MT",
        "NC",
        "ND",
        "NE",
        "NH",
        "NJ",
        "NM",
        "NV",
        "NY",
        "OH",
        "OK",
        "OR",
        "PA",
        "PR",
        "RI",
        "SC",
        "SD",
        "TN",
        "TX",
        "UT",
        "VA",
        "VI",
        "VT",
        "WA",
        "WI",
        "WV",
        "WY",
    }
)

_TABLE_RE = re.compile(r"<table\b[^>]*class=[\"']fdtable[\"'][^>]*>(.*?)</table>", re.IGNORECASE | re.DOTALL)
_TR_RE = re.compile(r"<tr\b[^>]*>(.*?)</tr>", re.IGNORECASE | re.DOTALL)
_DATA_ROW_RE = re.compile(
    r"^\s*<td\s+class=['\"]colname['\"]>(.*?)</td>"
    r"\s*<td\s+class=['\"]coldegree['\"]>(.*?)</td>"
    r"\s*<td\s+class=['\"]coltele['\"]>(.*?)</td>"
    r"\s*<td[^>]*class=['\"]coldist['\"][^>]*>(.*?)</td>"
    r"\s*<td[^>]*>.*?</td>\s*$",
    re.IGNORECASE | re.DOTALL,
)
_BOLD_RE = re.compile(r"^\s*<b>(.*?)</b>\s*$", re.IGNORECASE | re.DOTALL)
_BR_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_CITY_STATE_ZIP_RE = re.compile(r"^(.+?),\s*([A-Z]{2})\s+(\d{5})(?:-(\d{4}))?$")
_ZIP5_RE = re.compile(r"^\d{5}$")
_ALNUM_RE = re.compile(r"[^A-Z0-9]+")
_DISTANCE_MONOTONIC_TOLERANCE = 0.11


class VbaVisionDirectoryError(ValueError):
    """Expose static source errors without URLs, credentials, or provider details."""


@dataclass(frozen=True)
class VbaDirectoryEntry:
    """Validated provider or retail optical entry parsed from VBA SoloDocs HTML."""

    entry_key: str
    office_key: str
    is_clinician: bool
    is_retail_marker: bool
    raw_name: str
    display_name: str
    degree: str
    street: str
    city: str
    state: str
    zip5: str
    postal_code: str
    phone: str
    distance_miles: float


def require(is_valid, code):
    """Reject malformed publisher evidence before it enters a candidate dataset."""
    if not is_valid:
        raise VbaVisionDirectoryError(code)


def clean_whitespace(text):
    """Collapse internal whitespace and NBSP characters into single ASCII spaces."""
    return " ".join(str(text or "").replace("\xa0", " ").split())


def norm_key_text(text):
    """Normalize text for deterministic identity hashing."""
    return _ALNUM_RE.sub(" ", clean_whitespace(text).upper()).strip()


def search_request_url(zip_code, radius_miles):
    """Build the canonical GET search URL for one 5-digit ZIP and integer mile radius."""
    require(isinstance(zip_code, str) and _ZIP5_RE.fullmatch(zip_code) is not None, "vba_vision_zip_invalid")
    require(type(radius_miles) is int and 1 <= radius_miles <= LIVENESS_RADIUS, "vba_vision_radius_invalid")
    query = urlencode({"Z": zip_code, "D": str(radius_miles)})
    return f"{SEARCH_URL}?{query}"


def window_key_for_query(zip_code, radius_miles):
    """Derive a deterministic SHA-256 request key for one (zip_code, radius) window."""
    signature = canonical_json(["zip_radius", zip_code, radius_miles])
    return hashlib.sha256(signature.encode("utf-8")).hexdigest()


def decode_html_bytes(raw_bytes):
    """Decode VBA HTML response bytes strictly without silent corruption."""
    require(isinstance(raw_bytes, (bytes, bytearray)) and len(raw_bytes) > 0, "vba_vision_response_empty")
    require(len(raw_bytes) <= MAX_RESPONSE_BYTES, "vba_vision_response_too_large")
    try:
        return bytes(raw_bytes).decode("utf-8")
    except UnicodeDecodeError:
        return bytes(raw_bytes).decode("cp1252")


def _clean_retail_org_name(raw_name):
    stripped = clean_whitespace(raw_name.replace("*", ""))
    if "," in stripped:
        raw_left, raw_right = stripped.split(",", 1)
        left_part = clean_whitespace(raw_left)
        right_part = clean_whitespace(raw_right)
        if left_part and right_part:
            return f"{left_part} {right_part}"
        return left_part or right_part
    return stripped


def _clean_clinician_name(raw_name):
    stripped = clean_whitespace(raw_name.replace("*", ""))
    return stripped.rstrip(",").strip()


def _office_identity_key(street, city, state, zip5):
    canonical_parts = [norm_key_text(street), norm_key_text(city), state, zip5]
    return hashlib.sha256(canonical_json(canonical_parts).encode("utf-8")).hexdigest()[:40]


def _entry_identity_key(kind_label, display_name, degree, office_key, phone):
    phone_digits = re.sub(r"\D", "", phone)
    canonical_parts = [kind_label, norm_key_text(display_name), degree.upper(), office_key, phone_digits]
    return hashlib.sha256(canonical_json(canonical_parts).encode("utf-8")).hexdigest()[:40]


def _parse_address_cell(colname_html):
    """Extract validated (raw_name, street, city, state, zip5, postal_code) from colname HTML."""
    line_parts = _BR_RE.split(colname_html)
    require(len(line_parts) == 3, "vba_vision_colname_lines_invalid")
    bold_match = _BOLD_RE.match(line_parts[0])
    require(bold_match is not None, "vba_vision_name_cell_invalid")
    raw_name = clean_whitespace(html.unescape(bold_match.group(1)))
    street = clean_whitespace(html.unescape(line_parts[1]))
    city_state_zip = clean_whitespace(html.unescape(line_parts[2]))
    require(bool(raw_name) and bool(street) and bool(city_state_zip), "vba_vision_address_incomplete")
    csz_match = _CITY_STATE_ZIP_RE.match(city_state_zip)
    require(csz_match is not None, "vba_vision_city_state_zip_invalid")
    city, state, zip5, zip4 = csz_match.groups()
    city = clean_whitespace(city)
    require(bool(city) and state in US_JURISDICTIONS, "vba_vision_jurisdiction_invalid")
    postal_code = f"{zip5}-{zip4}" if zip4 else zip5
    return raw_name, street, city, state, zip5, postal_code


def _parse_distance(dist_html):
    raw_dist = clean_whitespace(html.unescape(dist_html))
    try:
        distance_miles = float(raw_dist)
    except ValueError as error:
        raise VbaVisionDirectoryError("vba_vision_distance_invalid") from error
    require(math.isfinite(distance_miles) and distance_miles >= 0.0, "vba_vision_distance_invalid")
    return distance_miles


def _parse_entry_row(tr_body):
    """Parse one SoloDocs HTML result row into a validated VbaDirectoryEntry."""
    matched = _DATA_ROW_RE.match(tr_body)
    require(matched is not None, "vba_vision_row_shape_invalid")
    colname_html, degree_html, tele_html, dist_html = matched.groups()
    raw_name, street, city, state, zip5, postal_code = _parse_address_cell(colname_html)
    degree = clean_whitespace(html.unescape(degree_html)).upper()
    phone = clean_whitespace(html.unescape(tele_html))
    distance_miles = _parse_distance(dist_html)

    is_retail_marker = "*" in raw_name
    is_clinician = bool(degree)
    display_name = _clean_clinician_name(raw_name) if is_clinician else _clean_retail_org_name(raw_name)
    require(bool(display_name), "vba_vision_display_name_empty")

    office_key = _office_identity_key(street, city, state, zip5)
    kind_label = f"{'clinician' if is_clinician else 'retail'}:{int(is_retail_marker)}"
    entry_key = _entry_identity_key(kind_label, display_name, degree, office_key, phone)
    return VbaDirectoryEntry(
        entry_key=entry_key,
        office_key=office_key,
        is_clinician=is_clinician,
        is_retail_marker=is_retail_marker,
        raw_name=raw_name,
        display_name=display_name,
        degree=degree,
        street=street,
        city=city,
        state=state,
        zip5=zip5,
        postal_code=postal_code,
        phone=phone,
        distance_miles=distance_miles,
    )


def parse_search_html(html_text):
    """Parse one SoloDocs.aspx ZIP-radius HTML page strictly and fail closed on truncation."""
    require(isinstance(html_text, str) and bool(html_text), "vba_vision_html_empty")
    lowered = html_text.lower()
    require("provider search results" in lowered and "</html>" in lowered, "vba_vision_html_shell_invalid")
    table_match = _TABLE_RE.search(html_text)
    require(table_match is not None, "vba_vision_table_missing")

    tr_bodies = _TR_RE.findall(table_match.group(1))
    require(len(tr_bodies) >= 2, "vba_vision_table_header_missing")
    header_found_index = None
    for idx, tr_body in enumerate(tr_bodies[:3]):
        if "provider name" in tr_body.lower() and "degree" in tr_body.lower():
            header_found_index = idx
            break
    require(header_found_index is not None, "vba_vision_table_header_missing")

    entries = []
    previous_distance = -1.0
    for tr_body in tr_bodies[header_found_index + 1 :]:
        entry = _parse_entry_row(tr_body)
        require(
            entry.distance_miles + _DISTANCE_MONOTONIC_TOLERANCE >= previous_distance,
            "vba_vision_distance_order_invalid",
        )
        previous_distance = max(previous_distance, entry.distance_miles)
        entries.append(entry)
    return tuple(entries)
