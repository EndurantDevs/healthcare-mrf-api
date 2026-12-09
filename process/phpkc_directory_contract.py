# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, network specs, request builders, and payload validation for PHP KC."""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

OWNER_ID = "phpkc"
SOURCE_ID = "phpkc-directory"
ENTRY_ID = "phpkc-provider-directory"
ORG_NAME = "Preferred Health Professionals (PHP)"
PREFIX = "phpkc_directory"
URN = "phpkc"
ADAPTER_ID = "phpkc-directory-json-v1"
TRANSPORT = "phpkc_directory_json"
COVERAGE_MODE = "first_party_regional_multi_network_directory"

PUBLISHER_HOST = "findprovider.phpkc.com"
ENDPOINT_SCOPE = f"https://{PUBLISHER_HOST}"
SPECIALTY_LIST_URL = f"{ENDPOINT_SCOPE}/Home/GetProviderSpecialtyList"
PROVIDER_SEARCH_URL = f"{ENDPOINT_SCOPE}/Home/ProviderSearchX"
ALLOWED_HOSTS = frozenset({PUBLISHER_HOST})

PAYER_ORG_ID = "phpkc-payer"
PAYER_ORG_NAME = ORG_NAME

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

USER_AGENT = "Mozilla/5.0 (compatible; HealthPortaProviderDirectory/1.0)"
REQUEST_TIMEOUT_SECONDS = 90.0
MAX_RESPONSE_BYTES = 128 * 1024 * 1024
MAX_TEXT_LENGTH = 4096
DEFAULT_MAX_DISTANCE_MILES = 500
SPECIALTY_BATCH_SIZE = 6
SUBDIVIDE_ROW_THRESHOLD = 10_000
MAX_PREFIX_DEPTH = 2
REMOTE_COVERAGE_MILES_THRESHOLD = 120.0
PREFIX_ALPHABET = tuple("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")

_STATE_RE = re.compile(r"^[A-Z]{2}$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_NUCC_TAXONOMY_RE = re.compile(r"^[0-9A-Z]{9}X$")


@dataclass(frozen=True)
class PhpkcNetworkSpec:
    """Canonical identity for one official Preferred Health Professionals public network."""

    directory_id: str
    provider_type_id: str
    network_org_id: str
    code: str
    display_name: str
    is_dental: bool = False


@dataclass(frozen=True)
class PhpkcAnchor:
    """Geographic search anchor used to sweep regional KS/MO coverage."""

    anchor_id: str
    latitude: float
    longitude: float
    zip_code: str


KC_ANCHOR = PhpkcAnchor(anchor_id="kc", latitude=39.0997, longitude=-94.5786, zip_code="64106")
SUPPLEMENTAL_ANCHORS = (
    PhpkcAnchor(anchor_id="wichita", latitude=37.6872, longitude=-97.3301, zip_code="67202"),
    PhpkcAnchor(anchor_id="stlouis", latitude=38.6270, longitude=-90.1994, zip_code="63101"),
    PhpkcAnchor(anchor_id="springfield", latitude=37.2090, longitude=-93.2923, zip_code="65806"),
)
ALL_ANCHORS = (KC_ANCHOR, *SUPPLEMENTAL_ANCHORS)
ANCHORS_BY_ID = {anchor.anchor_id: anchor for anchor in ALL_ANCHORS}

NETWORK_SPECS = (
    PhpkcNetworkSpec(
        directory_id="PHP",
        provider_type_id="Z",
        network_org_id="phpkc-network-php",
        code="PHP",
        display_name="PHP PPO",
    ),
    PhpkcNetworkSpec(
        directory_id="PHP-PO",
        provider_type_id="Z",
        network_org_id="phpkc-network-php-po",
        code="PHP-PO",
        display_name="PHP Physician Only",
    ),
    PhpkcNetworkSpec(
        directory_id="FN",
        provider_type_id="Z",
        network_org_id="phpkc-network-fn",
        code="FN",
        display_name="Freedom Network",
    ),
    PhpkcNetworkSpec(
        directory_id="FNS",
        provider_type_id="Z",
        network_org_id="phpkc-network-fns",
        code="FNS",
        display_name="Freedom Network Select",
    ),
    PhpkcNetworkSpec(
        directory_id="DNTL",
        provider_type_id="D",
        network_org_id="phpkc-network-dntl",
        code="DNTL",
        display_name="Freedom Network Dental",
        is_dental=True,
    ),
)
NETWORK_SPECS_BY_ID = {spec.directory_id: spec for spec in NETWORK_SPECS}
PROVIDER_TYPE_IDS = ("Z", "D")


class PhpkcDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider data."""


class PhpkcSliceOversizedError(PhpkcDirectoryError):
    """Signal that a search slice exceeded bounds or timed out and should be subdivided."""


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise PhpkcDirectoryError(code)


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting approved PHP KC hosts."""
    require(type(raw_url) is str and bool(raw_url), "phpkc_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "phpkc_directory_url_invalid",
    )
    return raw_url


def clean_scalar_text(raw_field: object) -> str:
    """Validate and trim a bounded optional string or numeric scalar from JSON."""
    if raw_field is None:
        return ""
    if isinstance(raw_field, (int, float)) and not isinstance(raw_field, bool):
        return str(raw_field)
    require(type(raw_field) is str and len(raw_field) <= MAX_TEXT_LENGTH, "phpkc_directory_text_invalid")
    cleaned = _CONTROL_CHARS_RE.sub(" ", raw_field).strip()
    return " ".join(cleaned.split())


def clean_text(mapping_by_field: dict[str, Any], field_name: str) -> str:
    """Read and clean an optional scalar text field from a response dictionary."""
    return clean_scalar_text(mapping_by_field.get(field_name))


def clean_optional_int_id(mapping_by_field: dict[str, Any], field_name: str) -> str:
    """Read an optional positive integer or numeric-string identifier."""
    raw_field = mapping_by_field.get(field_name)
    if raw_field is None or raw_field == "":
        return ""
    if type(raw_field) is int:
        return str(raw_field) if raw_field > 0 else ""
    if type(raw_field) is str:
        trimmed = raw_field.strip()
        if trimmed.isascii() and trimmed.isdecimal() and len(trimmed) <= 64:
            return trimmed.lstrip("0")
        return ""
    raise PhpkcDirectoryError("phpkc_directory_id_invalid")


def clean_coordinate(raw_coord: object, *, min_bound: float, max_bound: float) -> float | None:
    """Return a finite geographic coordinate within bounds, or None if absent/zero."""
    if raw_coord is None or raw_coord == "":
        return None
    if isinstance(raw_coord, bool):
        return None
    try:
        numeric = float(raw_coord)
    except ValueError, TypeError:
        return None
    if not math.isfinite(numeric) or numeric == 0.0 or not (min_bound <= numeric <= max_bound):
        return None
    return numeric


def is_nucc_taxonomy_code(raw_text: str) -> bool:
    """Return True when a string matches the 10-character NUCC taxonomy code pattern."""
    trimmed = raw_text.strip().upper()
    return bool(_NUCC_TAXONOMY_RE.fullmatch(trimmed)) and any(char.isdigit() for char in trimmed)


def extract_address_lines_and_nucc(
    raw_address1: str,
    raw_address2: str,
    raw_address3: str,
) -> tuple[str, str, tuple[str, ...]]:
    """Extract stray NUCC taxonomy codes placed in Address1 and promote remaining street lines."""
    extracted_nucc_codes: list[str] = []
    street_lines: list[str] = []
    for raw_line in (raw_address1, raw_address2, raw_address3):
        cleaned = clean_scalar_text(raw_line)
        if not cleaned:
            continue
        if is_nucc_taxonomy_code(cleaned):
            upper_code = cleaned.upper()
            if upper_code not in extracted_nucc_codes:
                extracted_nucc_codes.append(upper_code)
            continue
        if cleaned not in street_lines:
            street_lines.append(cleaned)
    street_1 = street_lines[0] if street_lines else ""
    street_2 = " ".join(street_lines[1:]) if len(street_lines) > 1 else ""
    return street_1, street_2, tuple(extracted_nucc_codes)


def normalize_postal_code(raw_postal: str) -> str:
    """Normalize a US postal code into 5-digit or 9-digit ZIP+4 form."""
    digits = re.sub(r"\D", "", raw_postal or "")
    if len(digits) >= 9:
        return f"{digits[:5]}-{digits[5:9]}"
    if len(digits) >= 5:
        return digits[:5]
    return digits


def format_phone(raw_phone: str) -> str:
    """Format a 10-digit US telephone number cleanly while preserving non-standard strings."""
    digits = re.sub(r"\D", "", raw_phone or "")
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:10]}"
    return (raw_phone or "").strip()


def sanitize_website_url(raw_url: str) -> str:
    """Normalize a public practice website URL into an http(s) URL or empty string."""
    trimmed = (raw_url or "").strip()
    if not trimmed or " " in trimmed:
        return ""
    candidate = trimmed if trimmed.lower().startswith(("http://", "https://")) else f"https://{trimmed}"
    try:
        parts = urlsplit(candidate)
    except ValueError:
        return ""
    if parts.scheme not in {"http", "https"} or not parts.hostname or "." not in parts.hostname:
        return ""
    return candidate


def haversine_miles(lat_a: float, lng_a: float, lat_b: float, lng_b: float) -> float:
    """Compute great-circle distance in statute miles between two WGS84 points."""
    earth_radius_miles = 3958.7613
    phi_a, phi_b = math.radians(lat_a), math.radians(lat_b)
    delta_phi = math.radians(lat_b - lat_a)
    delta_lambda = math.radians(lng_b - lng_a)
    chord = math.sin(delta_phi / 2) ** 2 + math.cos(phi_a) * math.cos(phi_b) * math.sin(delta_lambda / 2) ** 2
    return 2.0 * earth_radius_miles * math.asin(min(1.0, math.sqrt(chord)))


def build_specialty_request_body(provider_type_id: str) -> dict[str, str]:
    """Build the JSON request body for Home/GetProviderSpecialtyList."""
    require(provider_type_id in PROVIDER_TYPE_IDS, "phpkc_directory_provider_type_invalid")
    return {"ProviderTypeID": provider_type_id}


def build_search_request_body(
    directory_id: str,
    provider_type_id: str,
    *,
    specialty_id: str = "",
    last_or_facility_name: str = "",
    anchor: PhpkcAnchor = KC_ANCHOR,
    max_distance: int = DEFAULT_MAX_DISTANCE_MILES,
) -> dict[str, Any]:
    """Build the JSON request body for Home/ProviderSearchX."""
    require(directory_id in NETWORK_SPECS_BY_ID, "phpkc_directory_network_invalid")
    require(provider_type_id in PROVIDER_TYPE_IDS, "phpkc_directory_provider_type_invalid")
    return {
        "lat": anchor.latitude,
        "lng": anchor.longitude,
        "directoryID": directory_id,
        "networkName": "",
        "providerTypeID": provider_type_id,
        "genderPreference": "",
        "specialtyIDs": specialty_id,
        "clinicName": "",
        "lastOrFacilityName": last_or_facility_name,
        "firstName": "",
        "maxDistance": max_distance,
        "zipCode": anchor.zip_code,
        "showDistance": True,
        "ksJoWyOnly": False,
        "sortType": "",
    }


def _reject_nonfinite(token: str) -> None:
    raise PhpkcDirectoryError(f"phpkc_directory_nonfinite_json:{token}")


def _parse_finite_float(token: str) -> float:
    parsed = float(token)
    require(math.isfinite(parsed), "phpkc_directory_nonfinite_json:float_overflow")
    return parsed


def decode_json_bytes(raw_bytes: bytes) -> Any:
    """Decode bounded UTF-8 JSON while rejecting NaN/Infinity tokens and float overflow."""
    require(type(raw_bytes) is bytes and 0 < len(raw_bytes) <= MAX_RESPONSE_BYTES, "phpkc_directory_response_empty")
    try:
        decoded_text = raw_bytes.decode("utf-8")
        return json.loads(decoded_text, parse_constant=_reject_nonfinite, parse_float=_parse_finite_float)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PhpkcDirectoryError("phpkc_directory_response_not_json") from error


def _extract_list_container(parsed_document: Any) -> list[Any]:
    if type(parsed_document) is list:
        return parsed_document
    if type(parsed_document) is dict:
        for wrapper_key in ("d", "data", "results", "Results", "SpecialtyList", "SearchResults", "Providers"):
            nested = parsed_document.get(wrapper_key)
            if type(nested) is list:
                return nested
    raise PhpkcDirectoryError("phpkc_directory_response_shape_invalid")


@dataclass(frozen=True)
class PhpkcSpecialty:
    """Validated specialty item returned by Home/GetProviderSpecialtyList."""

    specialty_id: str
    specialty_name: str


def _first_nonempty_field(entry_by_field: dict[str, Any], field_names: tuple[str, ...]) -> str:
    for field_name in field_names:
        if field_name in entry_by_field and entry_by_field[field_name] is not None:
            cleaned = clean_scalar_text(entry_by_field[field_name])
            if cleaned:
                return cleaned
    return ""


def parse_specialty_list_response(raw_bytes: bytes) -> tuple[PhpkcSpecialty, ...]:
    """Parse Home/GetProviderSpecialtyList into deduplicated (specialty_id, specialty_name) items."""
    parsed_document = decode_json_bytes(raw_bytes)
    raw_entries = _extract_list_container(parsed_document)
    specialties_by_id: dict[str, str] = {}
    id_fields = ("SpecialtyID", "specialtyID", "SpecialtyId", "Value", "value", "Id", "ID", "id", "Code", "code")
    name_fields = (
        "SpecialtyName",
        "specialtyName",
        "Description",
        "description",
        "Text",
        "text",
        "Name",
        "name",
    )
    for raw_entry in raw_entries:
        require(type(raw_entry) is dict, "phpkc_directory_specialty_entry_invalid")
        spec_id = _first_nonempty_field(raw_entry, id_fields)
        if not spec_id:
            continue
        require("," not in spec_id, "phpkc_directory_specialty_entry_invalid")
        spec_name = _first_nonempty_field(raw_entry, name_fields) or spec_id
        specialties_by_id.setdefault(spec_id, spec_name)
    require(bool(specialties_by_id), "phpkc_directory_specialties_empty")
    return tuple(PhpkcSpecialty(spec_id, specialties_by_id[spec_id]) for spec_id in sorted(specialties_by_id))


@dataclass(frozen=True)
class PhpkcClinicRecord:
    """Validated clinic/location block extracted from SearchResult.ClinicData."""

    sys_address_id: str
    clinic_tax_id: str
    clinic_name: str
    street_1: str
    street_2: str
    city: str
    state: str
    postal_code: str
    latitude: float | None
    longitude: float | None
    phone: str
    fax: str
    website_url: str
    extracted_nucc_codes: tuple[str, ...]


@dataclass(frozen=True)
class PhpkcProviderMember:
    """Validated clinician or facility entry nested under SearchResult.ProviderList."""

    sys_provider_id: str
    last_name: str
    first_name: str
    middle_initial: str
    suffix: str
    gender: str
    phone: str
    primary_specialty_id: str
    primary_specialty: str
    network_name: str
    degree: str


@dataclass(frozen=True)
class PhpkcSearchEntry:
    """Validated top-level row from Home/ProviderSearchX."""

    directory_id: str
    practice_name_report: str
    provider_name: str
    provider_specialty: str
    network_name: str
    sys_provider_id: str
    clinic: PhpkcClinicRecord
    providers: tuple[PhpkcProviderMember, ...]


def _parse_clinic_data(
    clinic_by_field: dict[str, Any],
    *,
    fallback_name: str,
    fallback_lat: float | None,
    fallback_lng: float | None,
) -> PhpkcClinicRecord:
    street_1, street_2, extracted_nucc = extract_address_lines_and_nucc(
        clean_text(clinic_by_field, "Address1"),
        clean_text(clinic_by_field, "Address2"),
        clean_text(clinic_by_field, "Address3"),
    )
    clinic_lat = clean_coordinate(clinic_by_field.get("Latitude"), min_bound=-90.0, max_bound=90.0)
    clinic_lng = clean_coordinate(clinic_by_field.get("Longitude"), min_bound=-180.0, max_bound=180.0)
    if clinic_lat is not None and clinic_lng is not None:
        latitude, longitude = clinic_lat, clinic_lng
    elif fallback_lat is not None and fallback_lng is not None:
        latitude, longitude = fallback_lat, fallback_lng
    else:
        latitude, longitude = None, None
    raw_state = clean_text(clinic_by_field, "State").upper()
    state_code = raw_state if _STATE_RE.fullmatch(raw_state) else ""
    raw_tin = re.sub(r"\D", "", clean_text(clinic_by_field, "ClinicTaxID"))
    clinic_tax_id = raw_tin if len(raw_tin) == 9 else ""
    return PhpkcClinicRecord(
        sys_address_id=clean_optional_int_id(clinic_by_field, "Sys_Address_ID"),
        clinic_tax_id=clinic_tax_id,
        clinic_name=clean_text(clinic_by_field, "Clinic_Name") or fallback_name,
        street_1=street_1,
        street_2=street_2,
        city=clean_text(clinic_by_field, "City"),
        state=state_code,
        postal_code=normalize_postal_code(clean_text(clinic_by_field, "Zip")),
        latitude=latitude,
        longitude=longitude,
        phone=format_phone(clean_text(clinic_by_field, "Phone")),
        fax=format_phone(clean_text(clinic_by_field, "Fax")),
        website_url=sanitize_website_url(clean_text(clinic_by_field, "WebURL")),
        extracted_nucc_codes=extracted_nucc,
    )


def _parse_provider_member(
    member_by_field: dict[str, Any],
    *,
    fallback_provider_id: str,
    fallback_specialty: str,
    fallback_network: str,
) -> PhpkcProviderMember:
    require(type(member_by_field) is dict, "phpkc_directory_provider_member_invalid")
    raw_gender = clean_text(member_by_field, "Gender").upper()
    gender = raw_gender if raw_gender in {"M", "F"} else ""
    return PhpkcProviderMember(
        sys_provider_id=clean_optional_int_id(member_by_field, "Sys_Provider_ID") or fallback_provider_id,
        last_name=clean_text(member_by_field, "Last_Name"),
        first_name=clean_text(member_by_field, "First_Name"),
        middle_initial=clean_text(member_by_field, "Middle_Initial"),
        suffix=clean_text(member_by_field, "Suffix"),
        gender=gender,
        phone=format_phone(clean_text(member_by_field, "Phone")),
        primary_specialty_id=clean_text(member_by_field, "PrimarySpecialtyID"),
        primary_specialty=clean_text(member_by_field, "PrimarySpecialty") or fallback_specialty,
        network_name=clean_text(member_by_field, "NetworkName") or fallback_network,
        degree=clean_text(member_by_field, "Degree"),
    )


def parse_search_entry(raw_entry: object, *, directory_id: str) -> PhpkcSearchEntry:
    """Validate and parse one raw row returned by Home/ProviderSearchX."""
    require(type(raw_entry) is dict, "phpkc_directory_search_entry_invalid")
    search_result = raw_entry.get("SearchResult")
    require(type(search_result) is dict, "phpkc_directory_search_result_invalid")
    clinic_by_field = search_result.get("ClinicData")
    require(type(clinic_by_field) is dict, "phpkc_directory_clinic_invalid")

    practice_name_report = clean_text(raw_entry, "PracticeNameReport")
    provider_name = clean_text(raw_entry, "ProviderName")
    provider_specialty = clean_text(raw_entry, "ProviderSpecialty")
    network_name = clean_text(raw_entry, "NetworkName") or NETWORK_SPECS_BY_ID[directory_id].display_name
    sys_provider_id = clean_optional_int_id(raw_entry, "SysProviderId")
    top_lat = clean_coordinate(raw_entry.get("Latitude"), min_bound=-90.0, max_bound=90.0)
    top_lng = clean_coordinate(raw_entry.get("Longitude"), min_bound=-180.0, max_bound=180.0)

    clinic = _parse_clinic_data(
        clinic_by_field,
        fallback_name=practice_name_report,
        fallback_lat=top_lat,
        fallback_lng=top_lng,
    )
    raw_providers = search_result.get("ProviderList")
    if raw_providers is None:
        raw_providers = []
    require(type(raw_providers) is list, "phpkc_directory_provider_list_invalid")
    member_fallback_provider_id = sys_provider_id if len(raw_providers) == 1 else ""
    providers = tuple(
        _parse_provider_member(
            member_map,
            fallback_provider_id=member_fallback_provider_id,
            fallback_specialty=provider_specialty,
            fallback_network=network_name,
        )
        for member_map in raw_providers
    )
    return PhpkcSearchEntry(
        directory_id=directory_id,
        practice_name_report=practice_name_report,
        provider_name=provider_name,
        provider_specialty=provider_specialty,
        network_name=network_name,
        sys_provider_id=sys_provider_id,
        clinic=clinic,
        providers=providers,
    )


def parse_provider_search_response(raw_bytes: bytes, *, directory_id: str) -> list[dict[str, Any]]:
    """Decode and validate a Home/ProviderSearchX response into raw entry dicts."""
    require(directory_id in NETWORK_SPECS_BY_ID, "phpkc_directory_network_invalid")
    parsed_document = decode_json_bytes(raw_bytes)
    raw_entries = _extract_list_container(parsed_document)
    validated_entries: list[dict[str, Any]] = []
    for raw_entry in raw_entries:
        parse_search_entry(raw_entry, directory_id=directory_id)
        validated_entries.append(raw_entry)
    return validated_entries
