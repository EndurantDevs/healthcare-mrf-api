# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities and bounded search contracts for the Beam Benefits directory."""

from __future__ import annotations

import hashlib
import math
import re
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlencode, urlsplit

from process.vsp_directory_contract import canonical_json

ORG_NAME = "Beam Benefits"
PREFIX = "beam_directory"
URN = "beam"
SOURCE_ID = "beam-benefits-directory"
ENTRY_ID = "beam-benefits-provider-directory"
ADAPTER_ID = "beam-benefits-directory-json-v1"
TRANSPORT = "beam_benefits_directory_json"
API_BASE = "https://api.beambenefits.com/"
ENDPOINT_SCOPE = API_BASE.rstrip("/")
SEARCH_PATH = "/providers/api/v1/practices/dentists_search"
SEARCH_URL = ENDPOINT_SCOPE + SEARCH_PATH
RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
MAX_PRACTICES = 100
MAX_ACCESS_POINTS = 750
MIN_RADIUS = 1
MAX_RADIUS = 50
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
MIN_REQUEST_INTERVAL = 1.25
INITIAL_PROXY_CONCURRENCY = 4
MAX_PROXY_CONCURRENCY = 16
MAX_REQUESTS_PER_SECOND = 32.0
PROXY_RATE_PER_SLOT = 2.0
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0
MAX_UNGEOCODABLE_ZIPS = 250
SPECIALTIES = (
    "General Practitioner",
    "Oral Surgeon",
    "Pediatric",
    "Orthodontist",
    "Endodontist",
    "Periodontist",
    "Prosthodontist",
)
ALLOWED_FILTERS = {
    "gender": ("M", "F"),
    "accepting_new_patients": ("true", "false"),
    "normalized_specialities": SPECIALTIES,
    "handicap_accessible": ("true", "false"),
}
KNOWN_NETWORK_NAMES = {
    "1": "Connection Dental",
    "5": "Stratose",
    "7": "First Dental Health",
    "8": "DenteMax",
    "9": "DBP",
    "10": "Careington",
    "101": "Maverest",
}
OON_NETWORK_IDS = frozenset({"99"})
_OON_LABELS = frozenset({"oon", "out-of-network", "out of network"})
_ZIP5_RE = re.compile(r"[0-9]{5}")
_DISTANCE_EPSILON = 1e-6


class BeamDirectoryError(ValueError):
    """Expose static source errors without URLs, credentials or provider data."""


def require(condition, code):
    """Reject invalid source evidence before it can enter a candidate dataset."""
    if not condition:
        raise BeamDirectoryError(code)


@dataclass(frozen=True)
class BeamSearchPage:
    """Validated dentist search page with exact server cap diagnostics."""

    total_practices: int
    practices: tuple[dict, ...]
    total_access_points: int
    max_distance: float | None
    is_capped: bool


def is_out_of_network(network_id, network_name=""):
    """Exclude out-of-network markers from in-network directory membership."""
    code = str(network_id).strip() if network_id is not None else ""
    label = str(network_name or "").strip().lower()
    return code in OON_NETWORK_IDS or label in _OON_LABELS


def normalized_filters(filters=None):
    """Validate optional server-side split parameters in deterministic key order."""
    if not filters:
        return ()
    require(isinstance(filters, dict), "beam_search_filters_invalid")
    items = []
    for key in sorted(filters):
        allowed = ALLOWED_FILTERS.get(key)
        value = filters[key]
        require(allowed is not None and type(value) is str and value in allowed, "beam_search_filters_invalid")
        items.append((key, value))
    return tuple(items)


def search_url(zip_code, radius, filters=None):
    """Build a canonical search URL for one 5-digit ZIP, integer radius and filter tuple."""
    require(type(zip_code) is str and _ZIP5_RE.fullmatch(zip_code) is not None, "beam_search_zip_invalid")
    require(type(radius) is int and MIN_RADIUS <= radius <= MAX_RADIUS, "beam_search_radius_invalid")
    pairs = [("physical_address_zip", zip_code), ("radius", str(radius)), *normalized_filters(filters)]
    url = f"{SEARCH_URL}?{urlencode(pairs)}"
    return validated_url(url)


def validated_url(url):
    """Allow only HTTPS dentist search requests against the approved Beam host."""
    require(type(url) is str and not re.search(r"[\s\\#]", url), "beam_request_url_invalid")
    parsed = urlsplit(url)
    require(
        parsed.scheme == "https"
        and parsed.netloc == "api.beambenefits.com"
        and parsed.path == SEARCH_PATH
        and parsed.username is None
        and parsed.password is None,
        "beam_request_url_invalid",
    )
    pairs = parse_qsl(parsed.query, keep_blank_values=True, strict_parsing=True)
    keys = [key for key, _value in pairs]
    require(len(keys) == len(set(keys)), "beam_request_url_invalid")
    params_by_name = dict(pairs)
    require({"physical_address_zip", "radius"} <= params_by_name.keys(), "beam_request_url_invalid")
    require(_ZIP5_RE.fullmatch(params_by_name["physical_address_zip"]) is not None, "beam_request_url_invalid")
    radius_text = params_by_name["radius"]
    require(
        radius_text.isascii() and radius_text.isdigit() and MIN_RADIUS <= int(radius_text) <= MAX_RADIUS,
        "beam_request_url_invalid",
    )
    extra_by_name = {
        key: param_value for key, param_value in params_by_name.items() if key not in {"physical_address_zip", "radius"}
    }
    normalized_filters(extra_by_name)
    return url


def request_key(url):
    """Bind response reuse to the exact validated GET URL."""
    return hashlib.sha256(canonical_json(["GET", validated_url(url)]).encode()).hexdigest()


def is_ungeocodable_response(status_code, payload):
    """Recognize the publisher's explicit 422 response for an unmapped ZIP code."""
    if status_code != 422 or type(payload) is not dict:
        return False
    errors = payload.get("errors")
    if type(errors) is not list or not errors:
        return False
    for error in errors:
        if type(error) is not dict:
            return False
        detail = error.get("detail")
        if type(detail) is str and detail.startswith("Geocoding ") and detail.endswith(" returned no results"):
            return True
    return False


def _practice_distance(practice):
    require(type(practice) is dict and practice.get("type") == "practice", "beam_search_response_invalid")
    practice_id = practice.get("id")
    require(type(practice_id) is str and 0 < len(practice_id.strip()) <= 128, "beam_search_response_invalid")
    attributes = practice.get("attributes")
    require(type(attributes) is dict, "beam_search_response_invalid")
    distance = attributes.get("distance_away")
    require(
        type(distance) in (int, float) and math.isfinite(distance) and distance >= 0,
        "beam_search_response_invalid",
    )
    require(type(attributes.get("address")) is dict, "beam_search_response_invalid")
    access_points = attributes.get("access_points")
    require(type(access_points) is list, "beam_search_response_invalid")
    return float(distance), len(access_points)


def parse_search_response(response_body):
    """Validate one dentist search response and determine exact cap boundaries."""
    require(type(response_body) is dict, "beam_search_response_invalid")
    require(not response_body.get("errors"), "beam_search_source_error")
    practices = response_body.get("data")
    require(type(practices) is list, "beam_search_response_invalid")
    meta = response_body.get("meta")
    if not practices and meta is None:
        return BeamSearchPage(0, (), 0, None, False)
    require(type(meta) is dict, "beam_search_response_invalid")
    total_practices = meta.get("total_practices")
    require(type(total_practices) is int and total_practices >= 0, "beam_search_response_invalid")
    require(len(practices) <= total_practices, "beam_search_response_invalid")
    require(not (total_practices > 0 and not practices), "beam_search_response_incomplete")
    seen_ids = set()
    previous_distance = -1.0
    total_access_points = 0
    max_distance = None
    for practice in practices:
        distance, access_point_count = _practice_distance(practice)
        practice_id = practice["id"].strip()
        require(practice_id not in seen_ids, "beam_search_response_invalid")
        seen_ids.add(practice_id)
        require(distance + _DISTANCE_EPSILON >= previous_distance, "beam_search_sort_order_invalid")
        previous_distance = max(previous_distance, distance)
        max_distance = distance
        total_access_points += access_point_count
    is_capped = len(practices) < total_practices or total_access_points >= MAX_ACCESS_POINTS
    return BeamSearchPage(
        total_practices=total_practices,
        practices=tuple(practices),
        total_access_points=total_access_points,
        max_distance=max_distance,
        is_capped=is_capped,
    )
