# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public Valenz Health provider locator JSON API contract and parsers."""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass

OWNER_ID = "valenz-health"
SOURCE_ID = "valenz-health-directory"
ENTRY_ID = "valenz-health-provider-directory"
ORG_NAME = "Valenz Health"
PREFIX = "valenz_health_directory"
URN = "valenz-health-directory"
ADAPTER_ID = "valenz-health-directory-json-v1"
TRANSPORT = "valenz_health_directory_json"
COVERAGE_MODE = "public_provider_search_complete_state_pages"
ENDPOINT_SCOPE = "https://pro-api.member.valenzhealth.com"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")

NETWORKS_URL = f"{ENDPOINT_SCOPE}/api/suggestions/networks"
SEARCH_URL = f"{ENDPOINT_SCOPE}/api/providers/search"

FACILITY_TYPE = 1
PHYSICIAN_TYPE = 2
EXPECTED_NETWORK_IDS = frozenset({"1", "2"})
PAGE_LIMIT = 25_000
NATIONAL_DISTANCE_MILES = 25_000
NATIONAL_ANCHOR = {"lat": 39.8283, "lng": -98.5795}

JURISDICTIONS = (
    "AL",
    "AK",
    "AZ",
    "AR",
    "CA",
    "CO",
    "CT",
    "DE",
    "DC",
    "FL",
    "GA",
    "HI",
    "ID",
    "IL",
    "IN",
    "IA",
    "KS",
    "KY",
    "LA",
    "ME",
    "MD",
    "MA",
    "MI",
    "MN",
    "MS",
    "MO",
    "MT",
    "NE",
    "NV",
    "NH",
    "NJ",
    "NM",
    "NY",
    "NC",
    "ND",
    "OH",
    "OK",
    "OR",
    "PA",
    "RI",
    "SC",
    "SD",
    "TN",
    "TX",
    "UT",
    "VT",
    "VA",
    "WA",
    "WV",
    "WI",
    "WY",
    "PR",
    "GU",
    "VI",
    "AS",
    "MP",
)

_STATE_NAME_TO_CODE = {
    "ALABAMA": "AL",
    "ALASKA": "AK",
    "ARIZONA": "AZ",
    "ARKANSAS": "AR",
    "CALIFORNIA": "CA",
    "COLORADO": "CO",
    "CONNECTICUT": "CT",
    "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC",
    "FLORIDA": "FL",
    "GEORGIA": "GA",
    "HAWAII": "HI",
    "IDAHO": "ID",
    "ILLINOIS": "IL",
    "INDIANA": "IN",
    "IOWA": "IA",
    "KANSAS": "KS",
    "KENTUCKY": "KY",
    "LOUISIANA": "LA",
    "MAINE": "ME",
    "MARYLAND": "MD",
    "MASSACHUSETTS": "MA",
    "MICHIGAN": "MI",
    "MINNESOTA": "MN",
    "MISSISSIPPI": "MS",
    "MISSOURI": "MO",
    "MONTANA": "MT",
    "NEBRASKA": "NE",
    "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH",
    "NEW JERSEY": "NJ",
    "NEW MEXICO": "NM",
    "NEW YORK": "NY",
    "NORTH CAROLINA": "NC",
    "NORTH DAKOTA": "ND",
    "OHIO": "OH",
    "OKLAHOMA": "OK",
    "OREGON": "OR",
    "PENNSYLVANIA": "PA",
    "RHODE ISLAND": "RI",
    "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN",
    "TEXAS": "TX",
    "UTAH": "UT",
    "VERMONT": "VT",
    "VIRGINIA": "VA",
    "WASHINGTON": "WA",
    "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI",
    "WYOMING": "WY",
    "PUERTO RICO": "PR",
    "GUAM": "GU",
    "VIRGIN ISLANDS": "VI",
    "AMERICAN SAMOA": "AS",
    "NORTHERN MARIANA ISLANDS": "MP",
}

_STATE_ZIP_RE = re.compile(r"^([A-Za-z][A-Za-z .]*?)(?:\s+(\d{5}(?:-?\d{4})?))?$")
_STARTS_WITH_DIGIT_RE = re.compile(r"^\d")


class ValenzHealthDirectoryError(ValueError):
    """Stop capture before an incomplete or changed directory becomes a candidate."""


def require(condition, code):
    """Raise a source-scoped failure code."""
    if not condition:
        raise ValenzHealthDirectoryError(f"{PREFIX}_{code}")


@dataclass(frozen=True)
class NetworkSpec:
    """One active public network published by the Valenz locator."""

    network_id: str
    name: str
    last_changed_date: str = ""


@dataclass(frozen=True)
class ParsedAddress:
    """Structured US address parsed from a formatted locator address string."""

    street: str
    suite: str
    city: str
    state: str
    zip_code: str


@dataclass(frozen=True)
class ListedLocation:
    """One provider-location-network membership from a Valenz search response."""

    location_id: str
    location_name: str
    address: ParsedAddress
    latitude: float | None
    longitude: float | None
    network_id: str
    network_name: str


@dataclass(frozen=True)
class ListedProvider:
    """One physician or facility returned by the Valenz search API."""

    provider_id: str
    provider_type: int
    name: str
    phone: str
    specialties: tuple[str, ...]
    locations: tuple[ListedLocation, ...]


@dataclass(frozen=True)
class SearchPage:
    """One verified search response page and its stated totals."""

    locations_number: int
    total_length: int
    total_providers: int
    providers: tuple[ListedProvider, ...]


def _clean_text(value) -> str:
    if not isinstance(value, str):
        return ""
    return " ".join(value.strip().split())


def _normalize_zip(raw_zip: str | None) -> str:
    digits = re.sub(r"\D", "", raw_zip or "")
    if len(digits) == 9:
        return f"{digits[:5]}-{digits[5:]}"
    if len(digits) == 5:
        return digits
    return ""


def _resolve_state_code(raw_state: str, fallback_state: str) -> str:
    cleaned = _clean_text(raw_state).upper()
    if len(cleaned) == 2 and cleaned in JURISDICTIONS:
        return cleaned
    if mapped := _STATE_NAME_TO_CODE.get(cleaned):
        return mapped
    return fallback_state.upper() if fallback_state else ""


def _split_street_and_suite(parts: list[str]) -> tuple[str, str]:
    street_parts = [_clean_text(part) for part in parts if _clean_text(part)]
    if not street_parts:
        return "", ""
    if len(street_parts) == 1:
        return street_parts[0], ""
    if (
        len(street_parts) == 2
        and not _STARTS_WITH_DIGIT_RE.match(street_parts[0])
        and _STARTS_WITH_DIGIT_RE.match(street_parts[1])
    ):
        return street_parts[1], street_parts[0]
    return street_parts[0], ", ".join(street_parts[1:])


def parse_address(raw_address: str, *, fallback_state: str = "") -> ParsedAddress:
    """Parse Valenz's single-string address format into structured address fields."""
    text = _clean_text(raw_address)
    fallback = fallback_state.upper()
    if not text:
        return ParsedAddress("", "", "", fallback, "")
    parts = [_clean_text(part) for part in text.split(",") if _clean_text(part)]
    if len(parts) < 2:
        return ParsedAddress(text, "", "", fallback, "")
    tail_match = _STATE_ZIP_RE.match(parts[-1])
    if not tail_match:
        return ParsedAddress(text, "", "", fallback, "")
    raw_state, raw_zip = tail_match.groups()
    state = _resolve_state_code(raw_state, fallback)
    zip_code = _normalize_zip(raw_zip)
    is_full_state_name = _clean_text(raw_state).upper() in _STATE_NAME_TO_CODE
    if len(parts) == 2:
        if is_full_state_name:
            return ParsedAddress(parts[0], "", "", state, zip_code)
        return ParsedAddress("", "", parts[0], state, zip_code)
    city = parts[-2]
    street, suite = _split_street_and_suite(parts[:-2])
    return ParsedAddress(street, suite, city, state, zip_code)


def _valid_coord(value, low: float, high: float) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or not low <= value <= high:
        return None
    return float(value)


def _parse_json(document: bytes, code: str):
    try:
        return json.loads(document.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValenzHealthDirectoryError(f"{PREFIX}_{code}") from error


def parse_networks(document: bytes) -> tuple[NetworkSpec, ...]:
    """Parse active public networks from GET /api/suggestions/networks."""
    payload = _parse_json(document, "networks_json_invalid")
    require(isinstance(payload, list) and len(payload) > 0, "networks_empty")
    networks_by_id: dict[str, NetworkSpec] = {}
    for entry in payload:
        require(isinstance(entry, dict), "network_entry_invalid")
        if entry.get("isActive") is not True:
            continue
        raw_id = entry.get("id")
        name = _clean_text(entry.get("name"))
        require(
            isinstance(raw_id, int) and not isinstance(raw_id, bool) and raw_id > 0 and name, "network_fields_invalid"
        )
        network_id = str(raw_id)
        require(network_id not in networks_by_id, f"network_duplicate:{network_id}")
        networks_by_id[network_id] = NetworkSpec(
            network_id=network_id,
            name=name,
            last_changed_date=_clean_text(entry.get("lastChangedDate")),
        )
    require(EXPECTED_NETWORK_IDS.issubset(networks_by_id), "expected_networks_missing")
    return tuple(networks_by_id[key] for key in sorted(networks_by_id, key=int))


def search_payload(*, state: str | None = None, skip: int = 0, limit: int = PAGE_LIMIT, national: bool = False) -> dict:
    """Build the JSON request body for POST /api/providers/search."""
    require(skip >= 0 and limit > 0, "search_paging_invalid")
    payload_by_field: dict[str, object] = {
        "location": dict(NATIONAL_ANCHOR),
        "sortType": "distance",
        "skip": skip,
        "limit": limit,
    }
    if state is not None:
        require(state in JURISDICTIONS, f"state_invalid:{state}")
        payload_by_field["state"] = state
    if national:
        payload_by_field["filter"] = {"distance": NATIONAL_DISTANCE_MILES}
    return payload_by_field


def _parse_specialties(raw_specialties) -> tuple[str, ...]:
    if not isinstance(raw_specialties, list):
        return ()
    labels: list[str] = []
    seen_labels: set[str] = set()
    for specialty_record in raw_specialties:
        if not isinstance(specialty_record, dict):
            continue
        label = _clean_text(specialty_record.get("name"))
        if label and label not in seen_labels:
            seen_labels.add(label)
            labels.append(label)
    return tuple(labels)


def _parse_location(raw_location, *, fallback_state: str, known_network_ids: frozenset[str] | None) -> ListedLocation:
    require(isinstance(raw_location, dict), "location_entry_invalid")
    raw_loc_id = raw_location.get("locationId")
    require(isinstance(raw_loc_id, int) and not isinstance(raw_loc_id, bool) and raw_loc_id > 0, "location_id_invalid")
    raw_net = raw_location.get("network")
    require(isinstance(raw_net, dict), "location_network_missing")
    raw_net_id = raw_net.get("id")
    net_name = _clean_text(raw_net.get("name"))
    require(
        isinstance(raw_net_id, int) and not isinstance(raw_net_id, bool) and raw_net_id > 0 and net_name,
        "location_network_invalid",
    )
    net_id = str(raw_net_id)
    if known_network_ids is not None:
        require(net_id in known_network_ids, f"location_network_unknown:{net_id}")
    parsed_addr = parse_address(_clean_text(raw_location.get("address")), fallback_state=fallback_state)
    require(bool(parsed_addr.state), "location_state_missing")
    return ListedLocation(
        location_id=str(raw_loc_id),
        location_name=_clean_text(raw_location.get("name")),
        address=parsed_addr,
        latitude=_valid_coord(raw_location.get("lat"), -90.0, 90.0),
        longitude=_valid_coord(raw_location.get("lng"), -180.0, 180.0),
        network_id=net_id,
        network_name=net_name,
    )


def _parse_provider_record(
    provider_record,
    *,
    fallback_state: str,
    known_network_ids: frozenset[str] | None,
) -> ListedProvider:
    require(isinstance(provider_record, dict), "provider_entry_invalid")
    raw_id = provider_record.get("id")
    raw_type = provider_record.get("type")
    name = _clean_text(provider_record.get("name"))
    raw_locations = provider_record.get("locations")
    require(
        isinstance(raw_id, int)
        and not isinstance(raw_id, bool)
        and raw_id > 0
        and raw_type in {FACILITY_TYPE, PHYSICIAN_TYPE}
        and isinstance(raw_locations, list)
        and len(raw_locations) > 0,
        "provider_fields_invalid",
    )
    locations = tuple(
        _parse_location(raw_location, fallback_state=fallback_state, known_network_ids=known_network_ids)
        for raw_location in raw_locations
    )
    provider_type = raw_type
    if not name:
        name = next((loc.location_name for loc in locations if loc.location_name), "")
        require(bool(name), "provider_fields_invalid")
        provider_type = FACILITY_TYPE
    return ListedProvider(
        provider_id=str(raw_id),
        provider_type=provider_type,
        name=name,
        phone=_clean_text(provider_record.get("phoneNumber")),
        specialties=_parse_specialties(provider_record.get("specialties")),
        locations=locations,
    )


def parse_search_page(
    document: bytes,
    *,
    fallback_state: str = "",
    known_network_ids: frozenset[str] | None = None,
) -> SearchPage:
    """Parse and validate one POST /api/providers/search JSON response."""
    search_response = _parse_json(document, "search_json_invalid")
    require(isinstance(search_response, dict), "search_payload_invalid")
    provider_records = search_response.get("data")
    locations_number = search_response.get("locationsNumber")
    total_length = search_response.get("totalLength")
    total_providers = search_response.get("totalProviders")
    require(
        isinstance(provider_records, list)
        and isinstance(locations_number, int)
        and not isinstance(locations_number, bool)
        and isinstance(total_length, int)
        and not isinstance(total_length, bool)
        and isinstance(total_providers, int)
        and not isinstance(total_providers, bool)
        and locations_number >= 0
        and total_length >= 0
        and total_providers >= 0,
        "search_counts_invalid",
    )
    providers = tuple(
        _parse_provider_record(provider_record, fallback_state=fallback_state, known_network_ids=known_network_ids)
        for provider_record in provider_records
    )
    counted_locations = sum(len(provider.locations) for provider in providers)
    require(counted_locations == locations_number, f"page_locations_mismatch:{counted_locations}:{locations_number}")
    return SearchPage(
        locations_number=locations_number,
        total_length=total_length,
        total_providers=total_providers,
        providers=providers,
    )


__all__ = [
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "EXPECTED_NETWORK_IDS",
    "FACILITY_TYPE",
    "JURISDICTIONS",
    "NATIONAL_ANCHOR",
    "NATIONAL_DISTANCE_MILES",
    "NETWORKS_URL",
    "ORG_NAME",
    "OWNER_ID",
    "PAGE_LIMIT",
    "PHYSICIAN_TYPE",
    "PREFIX",
    "RESOURCE_TYPES",
    "SEARCH_URL",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "ListedLocation",
    "ListedProvider",
    "NetworkSpec",
    "ParsedAddress",
    "SearchPage",
    "ValenzHealthDirectoryError",
    "parse_address",
    "parse_networks",
    "parse_search_page",
    "require",
    "search_payload",
]
