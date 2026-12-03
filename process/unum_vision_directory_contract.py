# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities, query contracts, and strict validators for Unum First Look Vision."""

from __future__ import annotations

import hashlib
import math
import re
from urllib.parse import urlencode

from process.vsp_directory_contract import canonical_json

ORG_NAME = "Unum First Look Vision"
PREFIX = "unum_vision_directory"
URN = "unum-vision"
COVERAGE_MODE = "first_party_vision_boundary_cover"
SOURCE_ID = "unum-first-look-vision-directory"
ENTRY_ID = "unum-first-look-vision-provider-directory"
ADAPTER_ID = "unum-first-look-vision-directory-json-v1"
TRANSPORT = "unum_first_look_vision_directory_json"
ENDPOINT_SCOPE = "https://visionsearch.unumvisioncare.com"
TOKEN_PATH = "/svcAPIKeyToken/api/apikey/token"
MEMBER_PATH = "/VisionSearchWebApi/api/Provider/getMember"
DETAIL_PATH = "/VisionSearchWebApi/api/Provider/getProviderInfo"
TOKEN_URL = ENDPOINT_SCOPE + TOKEN_PATH
MEMBER_URL = ENDPOINT_SCOPE + MEMBER_PATH
DETAIL_URL = ENDPOINT_SCOPE + DETAIL_PATH
PUBLIC_CLIENT_ID = "414e1927a3884f68abc79f7283837fd1"
PUBLIC_PRODUCT_TYPE = "X"
NETWORK_ID = "first-look-vision"
NETWORK_ORG_ID = "unum-vision-network-first-look"
NETWORK_NAME = "Unum First Look Vision"

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

SERVER_MAX_ROWS = 100
SERVER_MAX_RADIUS_METERS = 160934.4
UNCAPPED_CERTIFIED_RADIUS_METERS = 150000.0
BOUNDARY_EPSILON_METERS = 250.0
MIN_SELF_CERTIFIED_METERS = 500.0
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
TOKEN_TTL_SECONDS = 1200.0
INITIAL_PROXY_CONCURRENCY = 6
MAX_PROXY_CONCURRENCY = 16
MAX_REQUESTS_PER_SECOND = 24.0
PROXY_RATE_PER_SLOT = 1.5
MIN_REQUEST_INTERVAL = 0.25
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0
MAX_ORIGIN_REQUESTS = 150000
OFF_PLAN_SAMPLE_SIZE = 40
MAX_EMPTY_DETAIL_RATIO = 0.05
MIN_EMPTY_DETAIL_ALLOWANCE = 25

BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_OFFICE_ID_RE = re.compile(r"^[0-9]{1,18}$")
_PROVIDER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_PROVIDER_ENTRY_RE = re.compile(r"([^:]+?):(\d+)(?:\s*,\s*|$)")
_DISTANCE_MONOTONIC_TOLERANCE = 1.0


class UnumVisionDirectoryError(ValueError):
    """Expose static source errors without URLs, tokens, or provider data."""


def require(is_valid, code):
    """Reject malformed publisher evidence before it enters a candidate dataset."""
    if not is_valid:
        raise UnumVisionDirectoryError(code)


def clean_text(entry_by_field, field_name):
    """Return stripped text for one JSON field, tolerating nulls."""
    if not isinstance(entry_by_field, dict):
        return ""
    raw_field = entry_by_field.get(field_name)
    if raw_field is None:
        return ""
    if type(raw_field) is bool:
        return ""
    if type(raw_field) in (int, float):
        return str(raw_field).strip()
    if type(raw_field) is not str:
        raise UnumVisionDirectoryError("unum_vision_field_type_invalid")
    return " ".join(raw_field.replace("\xa0", " ").split())


def token_request_url():
    """Build the public client token URL matching the embedded search page."""
    query = urlencode({"id": PUBLIC_CLIENT_ID, "productType": PUBLIC_PRODUCT_TYPE})
    return f"{TOKEN_URL}?{query}"


def member_request_url(access_token, latitude, longitude):
    """Build the canonical getMember query URL for one latitude/longitude center."""
    require(isinstance(access_token, str) and bool(access_token.strip()), "unum_vision_token_invalid")
    require(
        math.isfinite(latitude)
        and math.isfinite(longitude)
        and -90.0 <= latitude <= 90.0
        and -180.0 <= longitude <= 180.0,
        "unum_vision_coordinates_invalid",
    )
    query = urlencode(
        {
            "accesstoken": access_token,
            "latitude": f"{latitude:.6f}",
            "longitude": f"{longitude:.6f}",
            "gender": "",
            "board": "",
            "language": "",
            "newpatients": "",
        }
    )
    return f"{MEMBER_URL}?{query}"


def detail_request_url(access_token, provider_id, practice_id):
    """Build the canonical getProviderInfo query URL for one clinician-office pair."""
    require(isinstance(access_token, str) and bool(access_token.strip()), "unum_vision_token_invalid")
    require(
        isinstance(provider_id, str) and _PROVIDER_ID_RE.fullmatch(provider_id) is not None,
        "unum_vision_provider_id_invalid",
    )
    require(
        isinstance(practice_id, str) and _OFFICE_ID_RE.fullmatch(practice_id) is not None,
        "unum_vision_office_id_invalid",
    )
    query = urlencode({"accesstoken": access_token, "provider_id": provider_id, "practice_id": practice_id})
    return f"{DETAIL_URL}?{query}"


def window_key_for_center(zip_code, latitude, longitude):
    """Derive a stable SHA-256 request key independent of ephemeral access tokens."""
    signature = canonical_json(["member", zip_code, round(latitude, 6), round(longitude, 6)])
    return hashlib.sha256(signature.encode("utf-8")).hexdigest()


def parse_provider_info_entries(raw_info):
    """Extract deduplicated (provider_id, display_name) pairs from Provider_Info."""
    if raw_info is None:
        return ()
    require(isinstance(raw_info, str), "unum_vision_provider_info_invalid")
    trimmed = raw_info.strip().strip(",").strip()
    if not trimmed:
        return ()
    entries_by_id = {}
    position = 0
    for matched in _PROVIDER_ENTRY_RE.finditer(trimmed):
        require(matched.start() == position, "unum_vision_provider_info_invalid")
        position = matched.end()
        display_name = " ".join(matched.group(1).lstrip(",").split())
        provider_id = matched.group(2).strip()
        require(
            bool(display_name) and _PROVIDER_ID_RE.fullmatch(provider_id) is not None,
            "unum_vision_provider_info_invalid",
        )
        entries_by_id.setdefault(provider_id, display_name)
    require(position == len(trimmed), "unum_vision_provider_info_invalid")
    return tuple(sorted(entries_by_id.items()))


def _validated_coord(raw_coord, bound):
    if raw_coord is None or raw_coord == "":
        return None
    require(type(raw_coord) in (int, float), "unum_vision_coordinates_invalid")
    coord = float(raw_coord)
    require(math.isfinite(coord) and -bound <= coord <= bound, "unum_vision_coordinates_invalid")
    return coord


def _sanitize_member_entry(raw_entry):
    require(isinstance(raw_entry, dict), "unum_vision_member_row_invalid")
    raw_oid = raw_entry.get("practice_office_id")
    require(type(raw_oid) in (int, str) and not isinstance(raw_oid, bool), "unum_vision_office_id_invalid")
    office_id = str(raw_oid).strip()
    require(_OFFICE_ID_RE.fullmatch(office_id) is not None, "unum_vision_office_id_invalid")
    raw_dist = raw_entry.get("STDistance")
    require(type(raw_dist) in (int, float) and not isinstance(raw_dist, bool), "unum_vision_distance_invalid")
    distance_m = float(raw_dist)
    require(math.isfinite(distance_m) and distance_m >= 0.0, "unum_vision_distance_invalid")
    providers = parse_provider_info_entries(raw_entry.get("Provider_Info"))
    return {
        "practice_office_id": office_id,
        "practice_office_name": clean_text(raw_entry, "practice_office_name"),
        "address1": clean_text(raw_entry, "address1"),
        "address2": clean_text(raw_entry, "address2"),
        "city": clean_text(raw_entry, "city"),
        "state": clean_text(raw_entry, "state").upper(),
        "zip": clean_text(raw_entry, "zip"),
        "phone": clean_text(raw_entry, "phone"),
        "latitude": _validated_coord(raw_entry.get("latitude"), 90.0),
        "longitude": _validated_coord(raw_entry.get("longitude"), 180.0),
        "distance_m": distance_m,
        "service": clean_text(raw_entry, "Service"),
        "designation": clean_text(raw_entry, "Designation"),
        "providers": providers,
    }


def validate_member_response(parsed_response):
    """Validate one getMember JSON array, checking shape, IDs, and distance monotonicity."""
    require(isinstance(parsed_response, list), "unum_vision_member_response_invalid")
    require(len(parsed_response) <= SERVER_MAX_ROWS, "unum_vision_member_row_cap_exceeded")
    sanitized_entries = []
    previous_dist = -1.0
    for raw_entry in parsed_response:
        entry_by_field = _sanitize_member_entry(raw_entry)
        current_dist = entry_by_field["distance_m"]
        require(current_dist + _DISTANCE_MONOTONIC_TOLERANCE >= previous_dist, "unum_vision_distance_order_invalid")
        if current_dist > previous_dist:
            previous_dist = current_dist
        sanitized_entries.append(entry_by_field)
    return tuple(sanitized_entries)


def certified_cover_radius_meters(member_entries):
    """Compute the strictly certified cover radius in meters from a getMember response."""
    row_count = len(member_entries)
    if row_count < SERVER_MAX_ROWS:
        return UNCAPPED_CERTIFIED_RADIUS_METERS
    furthest_m = max(entry_by_field["distance_m"] for entry_by_field in member_entries)
    return max(0.0, furthest_m - BOUNDARY_EPSILON_METERS)


def validate_provider_detail_response(parsed_response):
    """Validate one getProviderInfo JSON array and return the sanitized detail map or None."""
    require(isinstance(parsed_response, list), "unum_vision_detail_response_invalid")
    if not parsed_response:
        return None
    raw_detail = parsed_response[0]
    require(isinstance(raw_detail, dict), "unum_vision_detail_row_invalid")
    return {
        "provider_name": clean_text(raw_detail, "Provider_name"),
        "specialty": clean_text(raw_detail, "specialty"),
        "gender": clean_text(raw_detail, "Gender"),
        "license": clean_text(raw_detail, "license"),
        "npid": clean_text(raw_detail, "NPID"),
        "board_cert": clean_text(raw_detail, "BoardCert"),
        "county": clean_text(raw_detail, "county"),
        "practice_office_name": clean_text(raw_detail, "practice_office_name"),
        "address1": clean_text(raw_detail, "address1"),
        "address2": clean_text(raw_detail, "address2"),
        "city": clean_text(raw_detail, "city"),
        "state": clean_text(raw_detail, "state").upper(),
        "zip": clean_text(raw_detail, "zip"),
        "phone": clean_text(raw_detail, "phone"),
        "designation": clean_text(raw_detail, "Designation"),
        "service": clean_text(raw_detail, "Service"),
        "accepting_new_patients": clean_text(raw_detail, "AcceptingNewPatients"),
        "accessibility": clean_text(raw_detail, "Accessibility"),
        "hours": clean_text(raw_detail, "Hours"),
        "provider_language": clean_text(raw_detail, "ProviderLanguage"),
        "location_language": clean_text(raw_detail, "LocationLanguage"),
    }
