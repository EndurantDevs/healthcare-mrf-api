# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, multi-network query contract, and response validators for MotivHealth."""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode, urlsplit

from process.vsp_directory_contract import canonical_json

OWNER_ID = "motivhealth"
SOURCE_ID = "motivhealth-directory"
ENTRY_ID = "motivhealth-provider-directory"
ORG_NAME = "MotivHealth Insurance Company"
PREFIX = "motivhealth_directory"
URN = "motivhealth"
ADAPTER_ID = "motivhealth-directory-json-v1"
TRANSPORT = "motivhealth_directory_json"
COVERAGE_MODE = "first_party_regional_medical_multi_network_directory"

PUBLISHER_HOST = "api.motivhealth.com"
ENDPOINT_SCOPE = "https://api.motivhealth.com"
ORIGIN_URL = "https://findprovider.motivhealth.com"
REFERER_URL = "https://findprovider.motivhealth.com/"
ALLOWED_HOSTS = frozenset({"api.motivhealth.com"})

PAYER_ORG_ID = "motivhealth-payer"
REQUIRES_PROXY = False

PROVIDER_SPECIALTIES_PATH = "/search/v1/SearchProviders/AllSpecialties"
FACILITY_SPECIALTIES_PATH = "/search/v1/SearchFacilities/AllSpecialties"
PROVIDER_RESULTS_PATH = "/search/v1/SearchProviders/ProviderResults"
FACILITY_RESULTS_PATH = "/search/v1/SearchFacilities/facilityResults"

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

USER_AGENT = "Mozilla/5.0 (compatible; HealthPortaProviderDirectory/1.0)"
DEFAULT_DISTANCE_MILES = 5000
DEFAULT_PAGE_SIZE = 5000
MAX_SEARCH_WINDOW_RECORDS = 10_000
MAX_CONCURRENT_REQUESTS = 10
MAX_PAGES_PER_TERM = 20
REQUEST_TIMEOUT_SECONDS = 90
MAX_RESPONSE_BYTES = 64 * 1024 * 1024
MAX_SNAPSHOT_BYTES = 256 * 1024 * 1024
MAX_FETCH_ATTEMPTS = 4
MAX_TEXT_LENGTH = 4096
SNAPSHOT_SCHEMA_VERSION = 1

ALPHABET_TERMS = tuple("abcdefghijklmnopqrstuvwxyz")

_STATE_RE = re.compile(r"^[A-Z]{2}$")
_NUCC_RE = re.compile(r"^[0-9A-Z]{9}X$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_ALNUM_RE = re.compile(r"[^A-Z0-9]+")


@dataclass(frozen=True)
class MotivHealthNetworkSpec:
    """Published first-party MotivHealth network identity and search anchor."""

    network_code: str
    network_org_id: str
    display_name: str
    anchor_zip: str
    anchor_state: str


NETWORK_SPECS = (
    MotivHealthNetworkSpec(
        network_code="MOT",
        network_org_id="motivhealth-motiv-network",
        display_name="Motiv Network",
        anchor_zip="84101",
        anchor_state="UT",
    ),
    MotivHealthNetworkSpec(
        network_code="WAS",
        network_org_id="motivhealth-wasatch-network",
        display_name="Wasatch Network",
        anchor_zip="84101",
        anchor_state="UT",
    ),
    MotivHealthNetworkSpec(
        network_code="WSP",
        network_org_id="motivhealth-wasatch-plus-network",
        display_name="Wasatch Plus Network",
        anchor_zip="84101",
        anchor_state="UT",
    ),
    MotivHealthNetworkSpec(
        network_code="TAC",
        network_org_id="motivhealth-custom-health-solutions-network",
        display_name="Custom Health Solutions",
        anchor_zip="80202",
        anchor_state="CO",
    ),
)

NETWORK_SPECS_BY_CODE = {spec.network_code: spec for spec in NETWORK_SPECS}


class MotivHealthDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider data."""


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise MotivHealthDirectoryError(code)


def network_spec_for_code(network_code: str) -> MotivHealthNetworkSpec:
    """Return the validated first-party MotivHealth network definition for a network code."""
    spec = NETWORK_SPECS_BY_CODE.get(network_code)
    require(spec is not None, "motivhealth_directory_network_unknown")
    return spec


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting approved MotivHealth API hosts."""
    require(type(raw_url) is str and bool(raw_url), "motivhealth_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "motivhealth_directory_url_invalid",
    )
    return raw_url


def provider_specialties_url(network_code: str) -> str:
    """Build the validated URL returning all provider specialties for a MotivHealth network."""
    network_spec_for_code(network_code)
    query = urlencode({"networkId": network_code})
    return validated_url(f"{ENDPOINT_SCOPE}{PROVIDER_SPECIALTIES_PATH}?{query}")


def facility_specialties_url(network_code: str) -> str:
    """Build the validated URL returning all facility specialties for a MotivHealth network."""
    network_spec_for_code(network_code)
    query = urlencode({"networkId": network_code})
    return validated_url(f"{ENDPOINT_SCOPE}{FACILITY_SPECIALTIES_PATH}?{query}")


def provider_results_url(
    network_code: str,
    anchor_zip: str,
    search_term: str,
    *,
    page: int = 1,
    count: int = DEFAULT_PAGE_SIZE,
    distance: int = DEFAULT_DISTANCE_MILES,
) -> str:
    """Build the validated clinician search URL for one MotivHealth network term page."""
    network_spec_for_code(network_code)
    require(type(page) is int and 1 <= page <= MAX_PAGES_PER_TERM, "motivhealth_directory_page_invalid")
    require(type(count) is int and 1 <= count <= DEFAULT_PAGE_SIZE, "motivhealth_directory_count_invalid")
    require(type(distance) is int and distance > 0, "motivhealth_directory_distance_invalid")
    query = urlencode(
        {
            "NetworkId": network_code,
            "Zipcode": anchor_zip,
            "SearchTerm": search_term,
            "Distance": distance,
            "count": count,
            "page": page,
        }
    )
    return validated_url(f"{ENDPOINT_SCOPE}{PROVIDER_RESULTS_PATH}?{query}")


def facility_results_url(
    network_code: str,
    anchor_zip: str,
    search_term: str,
    *,
    page: int = 1,
    count: int = DEFAULT_PAGE_SIZE,
    distance: int = DEFAULT_DISTANCE_MILES,
) -> str:
    """Build the validated facility search URL for one MotivHealth network term page."""
    network_spec_for_code(network_code)
    require(type(page) is int and 1 <= page <= MAX_PAGES_PER_TERM, "motivhealth_directory_page_invalid")
    require(type(count) is int and 1 <= count <= DEFAULT_PAGE_SIZE, "motivhealth_directory_count_invalid")
    require(type(distance) is int and distance > 0, "motivhealth_directory_distance_invalid")
    query = urlencode(
        {
            "NetworkId": network_code,
            "Zipcode": anchor_zip,
            "SearchTerm": search_term,
            "Distance": distance,
            "count": count,
            "page": page,
        }
    )
    return validated_url(f"{ENDPOINT_SCOPE}{FACILITY_RESULTS_PATH}?{query}")


def clean_scalar_text(raw_field: object) -> str:
    """Validate and collapse whitespace on a bounded optional string or integer scalar."""
    if raw_field is None:
        return ""
    if type(raw_field) is int:
        raw_field = str(raw_field)
    require(type(raw_field) is str and len(raw_field) <= MAX_TEXT_LENGTH, "motivhealth_directory_text_invalid")
    cleaned = _CONTROL_CHARS_RE.sub(" ", raw_field).strip()
    return " ".join(cleaned.split())


def clean_text(entry_by_field: dict[str, Any], field: str) -> str:
    """Validate and trim a bounded optional string field on a MotivHealth response object."""
    return clean_scalar_text(entry_by_field.get(field))


def optional_bool(entry_by_field: dict[str, Any], field: str) -> bool | None:
    """Read an optional boolean field from a MotivHealth response object."""
    raw_flag = entry_by_field.get(field)
    if raw_flag is None:
        return None
    require(type(raw_flag) is bool, "motivhealth_directory_flag_invalid")
    return raw_flag


def is_valid_nucc_code(raw_code: str) -> bool:
    """Return True when the text matches a 10-character NUCC provider taxonomy code."""
    return _NUCC_RE.fullmatch((raw_code or "").strip().upper()) is not None


def normalize_key_text(raw_text: str) -> str:
    """Reduce display text into uppercase alphanumeric tokens for deterministic deduplication."""
    return _ALNUM_RE.sub(" ", (raw_text or "").upper()).strip()


def normalize_postal_code(raw_postal: str) -> tuple[str, bool]:
    """Normalize a US postal code and report whether it fell short of five digits."""
    digits = re.sub(r"\D", "", raw_postal or "")
    if len(digits) >= 9:
        return f"{digits[:5]}-{digits[5:9]}", False
    if len(digits) >= 5:
        return digits[:5], False
    return digits, bool(digits)


def postal_zip5(postal_code: str) -> str:
    """Extract the leading five digits of a postal code for deduplication keys."""
    return re.sub(r"\D", "", postal_code or "")[:5]


def format_phone(raw_phone: str) -> str:
    """Format a 10-digit US telephone number cleanly while preserving non-standard strings."""
    digits = re.sub(r"\D", "", raw_phone or "")
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:10]}"
    return (raw_phone or "").strip()


def parse_coordinate_pair(raw_lat: object, raw_lon: object) -> tuple[float | None, float | None]:
    """Validate a finite geographic latitude/longitude pair, dropping missing or zeroed coordinates."""
    if raw_lat is None or raw_lon is None:
        return None, None
    is_valid_lat_type = type(raw_lat) in (int, float)
    is_valid_lon_type = type(raw_lon) in (int, float)
    require(is_valid_lat_type and is_valid_lon_type, "motivhealth_directory_coordinate_invalid")
    lat = float(raw_lat)
    lon = float(raw_lon)
    if not (math.isfinite(lat) and math.isfinite(lon)):
        return None, None
    if (lat == 0.0 and lon == 0.0) or not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
        return None, None
    return round(lat, 7), round(lon, 7)


@dataclass(frozen=True)
class MotivHealthSpecialty:
    """Validated specialty or facility type classification entry."""

    name: str
    taxonomy_code: str


@dataclass(frozen=True)
class MotivHealthAddress:
    """Validated practice or facility address and coordinates."""

    street: str
    city: str
    state: str
    postal_code: str
    is_malformed_postal: bool
    phone: str
    latitude: float | None
    longitude: float | None


@dataclass(frozen=True)
class MotivHealthProviderEntry:
    """Validated clinician entry returned by MotivHealth ProviderResults."""

    network_code: str
    provider_id: str
    raw_name: str
    office_name: str
    address: MotivHealthAddress
    specialties: tuple[MotivHealthSpecialty, ...]
    degrees: tuple[str, ...]
    languages: tuple[str, ...]
    gender: str
    accepting_new_patients: bool | None
    is_primary_care: bool | None
    is_telehealth: bool | None
    is_board_certified: bool | None
    is_ada_compliant: bool | None
    county: str


@dataclass(frozen=True)
class MotivHealthFacilityEntry:
    """Validated facility entry returned by MotivHealth facilityResults."""

    network_code: str
    facility_id: str
    name: str
    address: MotivHealthAddress
    facility_types: tuple[MotivHealthSpecialty, ...]
    accepting_new_patients: bool | None
    is_ada_compliant: bool | None
    county: str


@dataclass(frozen=True)
class MotivHealthProviderPage:
    """Validated clinician search page with pagination counters."""

    total_records: int
    total_pages: int
    page_size: int
    page_number: int | None
    providers: tuple[MotivHealthProviderEntry, ...]


@dataclass(frozen=True)
class MotivHealthFacilityPage:
    """Validated facility search page with pagination counters."""

    total_records: int
    total_pages: int
    page_size: int
    page_number: int | None
    facilities: tuple[MotivHealthFacilityEntry, ...]


@dataclass(frozen=True)
class MotivHealthParsedSnapshot:
    """Validated deduplicated multi-network snapshot ready for M5 Plan-Net normalization."""

    providers: tuple[MotivHealthProviderEntry, ...]
    facilities: tuple[MotivHealthFacilityEntry, ...]
    network_codes: tuple[str, ...]
    provider_specialty_counts_by_network: dict[str, int]
    facility_specialty_counts_by_network: dict[str, int]


def _reject_nonfinite(token: str) -> None:
    raise MotivHealthDirectoryError(f"motivhealth_directory_nonfinite_json:{token}")


def parse_json_bytes(raw_bytes: bytes, *, max_bytes: int = MAX_RESPONSE_BYTES) -> Any:
    """Decode bounded UTF-8 JSON bytes while rejecting NaN and Infinity constants."""
    require(type(raw_bytes) is bytes and 0 < len(raw_bytes) <= max_bytes, "motivhealth_directory_response_empty")
    try:
        decoded_text = raw_bytes.decode("utf-8")
        return json.loads(decoded_text, parse_constant=_reject_nonfinite)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise MotivHealthDirectoryError("motivhealth_directory_response_not_json") from error


def _parse_address(raw_address: object) -> MotivHealthAddress:
    if raw_address is None:
        return MotivHealthAddress("", "", "", "", False, "", None, None)
    require(type(raw_address) is dict, "motivhealth_directory_address_invalid")
    street = clean_text(raw_address, "street")
    city = clean_text(raw_address, "city")
    raw_state = clean_text(raw_address, "state").upper()
    state = raw_state if _STATE_RE.fullmatch(raw_state) else ""
    postal_code, is_malformed_postal = normalize_postal_code(clean_text(raw_address, "zip"))
    phone = format_phone(clean_text(raw_address, "phone"))
    latitude, longitude = parse_coordinate_pair(raw_address.get("latitude"), raw_address.get("longitude"))
    return MotivHealthAddress(
        street=street,
        city=city,
        state=state,
        postal_code=postal_code,
        is_malformed_postal=is_malformed_postal,
        phone=phone,
        latitude=latitude,
        longitude=longitude,
    )


def _parse_specialty_list(raw_specialties: object) -> tuple[MotivHealthSpecialty, ...]:
    if raw_specialties is None:
        return ()
    require(type(raw_specialties) is list, "motivhealth_directory_specialty_invalid")
    seen_pairs: set[tuple[str, str]] = set()
    parsed_list: list[MotivHealthSpecialty] = []
    for raw_spec in raw_specialties:
        require(type(raw_spec) is dict, "motivhealth_directory_specialty_invalid")
        spec_name = clean_text(raw_spec, "name")
        raw_taxonomy = clean_text(raw_spec, "taxonomyCode").upper()
        taxonomy_code = raw_taxonomy if is_valid_nucc_code(raw_taxonomy) else ""
        if not spec_name and not taxonomy_code:
            continue
        pair = (spec_name, taxonomy_code)
        if pair not in seen_pairs:
            seen_pairs.add(pair)
            parsed_list.append(MotivHealthSpecialty(name=spec_name, taxonomy_code=taxonomy_code))
    parsed_list.sort(key=lambda spec: (spec.name, spec.taxonomy_code))
    return tuple(parsed_list)


def _parse_string_list(raw_list: object, *, error_code: str) -> tuple[str, ...]:
    if raw_list is None:
        return ()
    require(type(raw_list) is list, error_code)
    cleaned_set = {cleaned for entry in raw_list if (cleaned := clean_scalar_text(entry))}
    return tuple(sorted(cleaned_set))


def _parse_provider_entry(raw_entry: object, *, network_code: str) -> MotivHealthProviderEntry | None:
    require(type(raw_entry) is dict, "motivhealth_directory_provider_invalid")
    raw_name = clean_text(raw_entry, "name")
    raw_id = clean_text(raw_entry, "id")
    provider_id = "" if raw_id == "0" else raw_id
    if not raw_name and not provider_id:
        return None
    return MotivHealthProviderEntry(
        network_code=network_code,
        provider_id=provider_id,
        raw_name=raw_name,
        office_name=clean_text(raw_entry, "officeName"),
        address=_parse_address(raw_entry.get("address")),
        specialties=_parse_specialty_list(raw_entry.get("specialty")),
        degrees=_parse_string_list(raw_entry.get("degrees"), error_code="motivhealth_directory_degrees_invalid"),
        languages=_parse_string_list(
            raw_entry.get("languagesSpoken"), error_code="motivhealth_directory_languages_invalid"
        ),
        gender=clean_text(raw_entry, "gender"),
        accepting_new_patients=optional_bool(raw_entry, "acceptingNewPatients"),
        is_primary_care=optional_bool(raw_entry, "isPrimaryCare"),
        is_telehealth=optional_bool(raw_entry, "telehealth"),
        is_board_certified=optional_bool(raw_entry, "boardCertified"),
        is_ada_compliant=optional_bool(raw_entry, "adaCompliant"),
        county=clean_text(raw_entry, "county"),
    )


def _parse_facility_entry(raw_entry: object, *, network_code: str) -> MotivHealthFacilityEntry | None:
    require(type(raw_entry) is dict, "motivhealth_directory_facility_invalid")
    name = clean_text(raw_entry, "name")
    if not name:
        return None
    raw_id = clean_text(raw_entry, "id")
    facility_id = "" if raw_id == "0" else raw_id
    return MotivHealthFacilityEntry(
        network_code=network_code,
        facility_id=facility_id,
        name=name,
        address=_parse_address(raw_entry.get("address")),
        facility_types=_parse_specialty_list(raw_entry.get("facilityType")),
        accepting_new_patients=optional_bool(raw_entry, "acceptingNewPatients"),
        is_ada_compliant=optional_bool(raw_entry, "adaCompliant"),
        county=clean_text(raw_entry, "county"),
    )


def _optional_nonnegative_int(entry_by_field: dict[str, Any], field: str) -> int | None:
    raw_num = entry_by_field.get(field)
    if raw_num is None:
        return None
    require(type(raw_num) is int and raw_num >= 0, "motivhealth_directory_pagination_invalid")
    return raw_num


def _nonnegative_int(entry_by_field: dict[str, Any], field: str, *, default: int = 0) -> int:
    parsed = _optional_nonnegative_int(entry_by_field, field)
    return default if parsed is None else parsed


def parse_specialties_response(raw_bytes: bytes) -> tuple[str, ...]:
    """Parse an AllSpecialties JSON response into deduplicated sorted specialty search terms."""
    parsed_document = parse_json_bytes(raw_bytes)
    require(type(parsed_document) is list, "motivhealth_directory_specialties_invalid")
    names_by_lower: dict[str, str] = {}
    for raw_spec in parsed_document:
        require(type(raw_spec) is dict, "motivhealth_directory_specialties_invalid")
        spec_name = clean_text(raw_spec, "name")
        if spec_name:
            names_by_lower.setdefault(spec_name.casefold(), spec_name)
    return tuple(sorted(names_by_lower.values(), key=str.casefold))


def parse_provider_results_page(raw_bytes: bytes, *, network_code: str) -> MotivHealthProviderPage:
    """Validate one ProviderResults JSON page for a single MotivHealth network."""
    network_spec_for_code(network_code)
    parsed_document = parse_json_bytes(raw_bytes)
    require(type(parsed_document) is dict, "motivhealth_directory_provider_page_invalid")
    raw_providers = parsed_document.get("providers")
    if raw_providers is None:
        raw_providers = []
    require(type(raw_providers) is list, "motivhealth_directory_provider_page_invalid")
    parsed_providers = tuple(
        parsed for raw_entry in raw_providers if (parsed := _parse_provider_entry(raw_entry, network_code=network_code))
    )
    return MotivHealthProviderPage(
        total_records=_nonnegative_int(parsed_document, "totalRecords"),
        total_pages=_nonnegative_int(parsed_document, "totalPages"),
        page_size=_nonnegative_int(parsed_document, "pageSize"),
        page_number=_optional_nonnegative_int(parsed_document, "pageNumber"),
        providers=parsed_providers,
    )


def parse_facility_results_page(raw_bytes: bytes, *, network_code: str) -> MotivHealthFacilityPage:
    """Validate one facilityResults JSON page for a single MotivHealth network."""
    network_spec_for_code(network_code)
    parsed_document = parse_json_bytes(raw_bytes)
    require(type(parsed_document) is dict, "motivhealth_directory_facility_page_invalid")
    raw_facilities = parsed_document.get("facilities")
    if raw_facilities is None:
        raw_facilities = []
    require(type(raw_facilities) is list, "motivhealth_directory_facility_page_invalid")
    parsed_facilities = tuple(
        parsed
        for raw_entry in raw_facilities
        if (parsed := _parse_facility_entry(raw_entry, network_code=network_code))
    )
    return MotivHealthFacilityPage(
        total_records=_nonnegative_int(parsed_document, "totalRecords"),
        total_pages=_nonnegative_int(parsed_document, "totalPages"),
        page_size=_nonnegative_int(parsed_document, "pageSize"),
        page_number=_optional_nonnegative_int(parsed_document, "pageNumber"),
        facilities=parsed_facilities,
    )


def provider_dedupe_key(entry: MotivHealthProviderEntry) -> str:
    """Build a deterministic per-network deduplication key for a clinician office occurrence."""
    cleaned_id = clean_scalar_text(entry.provider_id)
    identity_token = cleaned_id if cleaned_id and cleaned_id != "0" else normalize_key_text(entry.raw_name)
    key_parts = [
        entry.network_code,
        identity_token,
        normalize_key_text(entry.office_name),
        normalize_key_text(entry.address.street),
        normalize_key_text(entry.address.city),
        entry.address.state.upper(),
        postal_zip5(entry.address.postal_code),
    ]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:32]


def facility_dedupe_key(entry: MotivHealthFacilityEntry) -> str:
    """Build a deterministic per-network deduplication key from normalized facility name and address."""
    key_parts = [
        entry.network_code,
        normalize_key_text(entry.name),
        normalize_key_text(entry.address.street),
        normalize_key_text(entry.address.city),
        entry.address.state.upper(),
        postal_zip5(entry.address.postal_code),
    ]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:32]


def _serialize_address(address: MotivHealthAddress) -> dict[str, Any]:
    return {
        "street": address.street,
        "city": address.city,
        "state": address.state,
        "zip": address.postal_code,
        "phone": address.phone,
        "latitude": address.latitude,
        "longitude": address.longitude,
    }


def _serialize_specialties(specialties: tuple[MotivHealthSpecialty, ...]) -> list[dict[str, str]]:
    return [{"name": spec.name, "taxonomyCode": spec.taxonomy_code} for spec in specialties]


def serialize_snapshot_document(
    *,
    network_codes: tuple[str, ...],
    providers: tuple[MotivHealthProviderEntry, ...],
    facilities: tuple[MotivHealthFacilityEntry, ...],
    provider_specialty_counts_by_network: dict[str, int],
    facility_specialty_counts_by_network: dict[str, int],
) -> bytes:
    """Serialize a deduplicated multi-network capture into canonical UTF-8 JSON bytes."""
    document_by_field = {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "adapter_id": ADAPTER_ID,
        "source_id": SOURCE_ID,
        "network_codes": list(network_codes),
        "provider_specialty_counts_by_network": {
            code: provider_specialty_counts_by_network[code] for code in sorted(provider_specialty_counts_by_network)
        },
        "facility_specialty_counts_by_network": {
            code: facility_specialty_counts_by_network[code] for code in sorted(facility_specialty_counts_by_network)
        },
        "providers": [
            {
                "networkCode": entry.network_code,
                "id": entry.provider_id,
                "name": entry.raw_name,
                "officeName": entry.office_name,
                "address": _serialize_address(entry.address),
                "specialty": _serialize_specialties(entry.specialties),
                "degrees": list(entry.degrees),
                "languagesSpoken": list(entry.languages),
                "gender": entry.gender,
                "acceptingNewPatients": entry.accepting_new_patients,
                "isPrimaryCare": entry.is_primary_care,
                "telehealth": entry.is_telehealth,
                "boardCertified": entry.is_board_certified,
                "adaCompliant": entry.is_ada_compliant,
                "county": entry.county,
            }
            for entry in providers
        ],
        "facilities": [
            {
                "networkCode": entry.network_code,
                "id": entry.facility_id,
                "name": entry.name,
                "address": _serialize_address(entry.address),
                "facilityType": _serialize_specialties(entry.facility_types),
                "acceptingNewPatients": entry.accepting_new_patients,
                "adaCompliant": entry.is_ada_compliant,
                "county": entry.county,
            }
            for entry in facilities
        ],
    }
    return (canonical_json(document_by_field) + "\n").encode("utf-8")


def _parse_network_count_map(raw_map: object) -> dict[str, int]:
    require(type(raw_map) is dict, "motivhealth_directory_snapshot_invalid")
    counts_by_network: dict[str, int] = {}
    for code, raw_count in raw_map.items():
        require(type(code) is str and code in NETWORK_SPECS_BY_CODE, "motivhealth_directory_network_unknown")
        require(type(raw_count) is int and raw_count >= 0, "motivhealth_directory_snapshot_invalid")
        counts_by_network[code] = raw_count
    return counts_by_network


def _parse_snapshot_providers(
    raw_providers: list[object],
    network_codes: tuple[str, ...],
) -> tuple[tuple[MotivHealthProviderEntry, ...], dict[str, int]]:
    providers_list: list[MotivHealthProviderEntry] = []
    counts_by_net: dict[str, int] = dict.fromkeys(network_codes, 0)
    for raw_entry in raw_providers:
        require(type(raw_entry) is dict, "motivhealth_directory_provider_invalid")
        net_code = clean_text(raw_entry, "networkCode")
        network_spec_for_code(net_code)
        parsed = _parse_provider_entry(raw_entry, network_code=net_code)
        if parsed is not None:
            providers_list.append(parsed)
            counts_by_net[net_code] = counts_by_net.get(net_code, 0) + 1
    return tuple(providers_list), counts_by_net


def _parse_snapshot_facilities(
    raw_facilities: list[object],
    network_codes: tuple[str, ...],
) -> tuple[tuple[MotivHealthFacilityEntry, ...], dict[str, int]]:
    facilities_list: list[MotivHealthFacilityEntry] = []
    counts_by_net: dict[str, int] = dict.fromkeys(network_codes, 0)
    for raw_entry in raw_facilities:
        require(type(raw_entry) is dict, "motivhealth_directory_facility_invalid")
        net_code = clean_text(raw_entry, "networkCode")
        network_spec_for_code(net_code)
        parsed = _parse_facility_entry(raw_entry, network_code=net_code)
        if parsed is not None:
            facilities_list.append(parsed)
            counts_by_net[net_code] = counts_by_net.get(net_code, 0) + 1
    return tuple(facilities_list), counts_by_net


def parse_snapshot_document(
    raw_bytes: bytes,
    *,
    required_networks: frozenset[str] | None = None,
    is_nonempty_per_network_required: bool = True,
) -> MotivHealthParsedSnapshot:
    """Validate a retained multi-network snapshot document before M5 normalization."""
    parsed_document = parse_json_bytes(raw_bytes, max_bytes=MAX_SNAPSHOT_BYTES)
    require(
        type(parsed_document) is dict
        and parsed_document.get("schema_version") == SNAPSHOT_SCHEMA_VERSION
        and parsed_document.get("adapter_id") == ADAPTER_ID
        and parsed_document.get("source_id") == SOURCE_ID,
        "motivhealth_directory_snapshot_invalid",
    )
    raw_networks = parsed_document.get("network_codes")
    require(type(raw_networks) is list and len(raw_networks) > 0, "motivhealth_directory_snapshot_invalid")
    network_codes = tuple(raw_networks)
    for code in network_codes:
        require(type(code) is str and code in NETWORK_SPECS_BY_CODE, "motivhealth_directory_network_unknown")
    expected_networks = (
        required_networks if required_networks is not None else frozenset(spec.network_code for spec in NETWORK_SPECS)
    )
    require(expected_networks.issubset(set(network_codes)), "motivhealth_directory_networks_incomplete")

    raw_providers = parsed_document.get("providers")
    raw_facilities = parsed_document.get("facilities")
    require(type(raw_providers) is list and type(raw_facilities) is list, "motivhealth_directory_snapshot_invalid")

    providers_tuple, provider_counts_by_net = _parse_snapshot_providers(raw_providers, network_codes)
    facilities_tuple, facility_counts_by_net = _parse_snapshot_facilities(raw_facilities, network_codes)
    require(len(providers_tuple) > 0, "motivhealth_directory_providers_empty")
    require(len(facilities_tuple) > 0, "motivhealth_directory_facilities_empty")
    if is_nonempty_per_network_required:
        for code in expected_networks:
            require(provider_counts_by_net.get(code, 0) > 0, "motivhealth_directory_network_coverage_incomplete")
            require(facility_counts_by_net.get(code, 0) > 0, "motivhealth_directory_network_coverage_incomplete")

    return MotivHealthParsedSnapshot(
        providers=providers_tuple,
        facilities=facilities_tuple,
        network_codes=network_codes,
        provider_specialty_counts_by_network=_parse_network_count_map(
            parsed_document.get("provider_specialty_counts_by_network")
        ),
        facility_specialty_counts_by_network=_parse_network_count_map(
            parsed_document.get("facility_specialty_counts_by_network")
        ),
    )
