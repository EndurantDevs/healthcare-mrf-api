# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities, request contracts, and strict validators for TruAssure Dental."""

from __future__ import annotations

import hashlib
import math
import re
from dataclasses import dataclass

from process.vsp_directory_contract import canonical_json

ORG_NAME = "TruAssure Dental"
PREFIX = "truassure_dental_directory"
URN = "truassure-dental"
COVERAGE_MODE = "first_party_dental_zcta_cover"
SOURCE_ID = "truassure-dental-directory"
ENTRY_ID = "truassure-dental-provider-directory"
ADAPTER_ID = "truassure-dental-directory-json-v1"
TRANSPORT = "truassure_dental_directory_json"
ENDPOINT_SCOPE = "https://www.truassure.com"
COGNITO_PATH = "/cognito"
SEARCH_PATH = "/portals/public/services/dentistsearch/getdentistlocation"
COGNITO_URL = ENDPOINT_SCOPE + COGNITO_PATH
SEARCH_URL = ENDPOINT_SCOPE + SEARCH_PATH
REFERER_URL = ENDPOINT_SCOPE + "/member/find-a-provider"

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

MIN_RADIUS = 1
MAX_RADIUS = 150
SERVER_MAX_ROWS = 5000
R1_RETRY_MAX_ROWS = 10000
OFF_PLAN_SAMPLE_SIZE = 24
OFF_PLAN_RADIUS_MILES = 5
MAX_RESPONSE_BYTES = 32 * 1024 * 1024

INITIAL_PROXY_CONCURRENCY = 2
MAX_PROXY_CONCURRENCY = 4
MAX_REQUESTS_PER_SECOND = 2.0
PROXY_RATE_PER_SLOT = 0.5
MIN_REQUEST_INTERVAL = 0.75
PROXY_403_COOLDOWN_SECONDS = 300.0
PROXY_429_COOLDOWN_SECONDS = 120.0
MAX_ORIGIN_REQUESTS = 10000

BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

COMPOSITE_NETWORK_SPEC = (
    "dentemax-plus",
    "truassure-dental-network-dentemax-plus",
    "TruAssure DenteMax Plus",
    ("DenteMax Plus", "TruAssure DenteMax Plus"),
)
KNOWN_SUBNETWORK_SPECS = {
    "dentemax": (
        "dentemax",
        "truassure-dental-network-dentemax",
        "TruAssure DenteMax",
        ("DenteMax",),
    ),
    "geha connection dental network": (
        "geha-connection-dental",
        "truassure-dental-network-geha-connection-dental",
        "TruAssure GEHA Connection Dental Network",
        ("GEHA Connection Dental Network", "Connection Dental"),
    ),
    "united concordia": (
        "united-concordia",
        "truassure-dental-network-united-concordia",
        "TruAssure United Concordia",
        ("United Concordia",),
    ),
}

_ZIP5_RE = re.compile(r"^\d{5}$")
_TENANT_RE = re.compile(r"^[A-Za-z0-9_-]{2,32}$")
_SLUG_RE = re.compile(r"[^a-z0-9]+")
_ALNUM_RE = re.compile(r"[^A-Z0-9]+")
_DISTANCE_EPSILON = 1e-4


class TruAssureDentalDirectoryError(ValueError):
    """Expose static source errors without URLs, credentials, or provider details."""


@dataclass(frozen=True)
class TruAssureSearchResponse:
    """Validated TruAssure dentist location search response."""

    entries: tuple[dict, ...]
    origin_latitude: float | None
    origin_longitude: float | None
    max_distance: float | None
    is_capped: bool
    is_ungeocodable: bool


def require(is_valid, code):
    """Reject malformed publisher evidence before it enters a candidate dataset."""
    if not is_valid:
        raise TruAssureDentalDirectoryError(code)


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
        raise TruAssureDentalDirectoryError("truassure_dental_field_type_invalid")
    if len(raw_field) > 2048:
        raise TruAssureDentalDirectoryError("truassure_dental_field_too_long")
    return " ".join(raw_field.replace("\xa0", " ").split())


def _clean_string_list(raw_list):
    if raw_list is None:
        return ()
    if isinstance(raw_list, str):
        cleaned = " ".join(raw_list.replace("\xa0", " ").split())
        return (cleaned,) if cleaned else ()
    require(isinstance(raw_list, list), "truassure_dental_list_field_invalid")
    cleaned_entries = []
    for raw_member in raw_list:
        if raw_member is None:
            continue
        if isinstance(raw_member, str):
            text = " ".join(raw_member.replace("\xa0", " ").split())
        elif isinstance(raw_member, dict):
            text = " ".join(
                str(part).strip()
                for part in (
                    raw_member.get("description"),
                    raw_member.get("name"),
                    raw_member.get("day"),
                    raw_member.get("hours"),
                    raw_member.get("value"),
                )
                if isinstance(part, str) and part.strip()
            )
        else:
            raise TruAssureDentalDirectoryError("truassure_dental_list_field_invalid")
        if text:
            cleaned_entries.append(text)
    return tuple(dict.fromkeys(cleaned_entries))


def _clean_education_list(raw_education):
    if raw_education is None:
        return ()
    require(isinstance(raw_education, list), "truassure_dental_education_invalid")
    cleaned_entries = []
    for raw_entry in raw_education:
        if not isinstance(raw_entry, dict):
            continue
        desc = clean_text(raw_entry, "educationDesc")
        institution = clean_text(raw_entry, "institutionName")
        label = f"{desc} - {institution}" if desc and institution else (desc or institution)
        if label:
            cleaned_entries.append(label)
    return tuple(dict.fromkeys(cleaned_entries))


def _clean_products(raw_products):
    if raw_products is None:
        return ()
    require(isinstance(raw_products, list), "truassure_dental_products_invalid")
    products_by_key = {}
    for raw_entry in raw_products:
        require(isinstance(raw_entry, dict), "truassure_dental_products_invalid")
        product_type = clean_text(raw_entry, "productType")
        if not product_type:
            continue
        accepts_raw = raw_entry.get("acceptsNewPatient")
        if isinstance(accepts_raw, bool):
            is_accepting_new = accepts_raw
        elif isinstance(accepts_raw, str) and accepts_raw.strip().upper() in {"Y", "YES", "TRUE"}:
            is_accepting_new = True
        elif isinstance(accepts_raw, str) and accepts_raw.strip().upper() in {"N", "NO", "FALSE"}:
            is_accepting_new = False
        else:
            is_accepting_new = None
        folded = product_type.casefold()
        existing = products_by_key.get(folded)
        if existing is None:
            products_by_key[folded] = (product_type, is_accepting_new)
        elif existing[1] is not True and is_accepting_new is True:
            products_by_key[folded] = (existing[0], True)
        elif existing[1] is None and is_accepting_new is not None:
            products_by_key[folded] = (existing[0], is_accepting_new)
    return tuple(sorted(products_by_key.values(), key=lambda pair: pair[0].casefold()))


def _validate_coord(raw_coord, bound):
    if raw_coord is None or raw_coord == "":
        return None
    if isinstance(raw_coord, str):
        try:
            coord = float(raw_coord.strip())
        except ValueError as error:
            raise TruAssureDentalDirectoryError("truassure_dental_coordinates_invalid") from error
    else:
        require(
            type(raw_coord) in (int, float) and not isinstance(raw_coord, bool), "truassure_dental_coordinates_invalid"
        )
        coord = float(raw_coord)
    require(math.isfinite(coord) and -bound <= coord <= bound, "truassure_dental_coordinates_invalid")
    if coord == 0.0:
        return None
    return round(coord, 6)


def _validate_distance(raw_distance):
    if isinstance(raw_distance, str):
        try:
            dist = float(raw_distance.strip())
        except ValueError as error:
            raise TruAssureDentalDirectoryError("truassure_dental_distance_invalid") from error
    else:
        require(
            type(raw_distance) in (int, float) and not isinstance(raw_distance, bool),
            "truassure_dental_distance_invalid",
        )
        dist = float(raw_distance)
    require(math.isfinite(dist) and dist >= 0.0, "truassure_dental_distance_invalid")
    return dist


def _normalize_gender_code(raw_gender_code, raw_gender):
    code = (raw_gender_code or "").strip().upper()
    if code in {"M", "F"}:
        return code
    label = (raw_gender or "").strip().upper()
    if label.startswith("M"):
        return "M"
    if label.startswith("F"):
        return "F"
    return ""


def _normalize_yes_no(raw_flag):
    cleaned = (raw_flag or "").strip().upper()
    if cleaned in {"Y", "YES", "TRUE"}:
        return "Y"
    if cleaned in {"N", "NO", "FALSE"}:
        return "N"
    return ""


def subnetwork_spec_for_label(raw_product_type):
    """Map an observed TruAssure products[].productType label to (slug, org_id, display_name, aliases)."""
    cleaned = " ".join((raw_product_type or "").split())
    require(bool(cleaned), "truassure_dental_network_missing")
    known = KNOWN_SUBNETWORK_SPECS.get(cleaned.casefold())
    if known is not None:
        return known
    slug = _SLUG_RE.sub("-", cleaned.casefold()).strip("-")
    require(bool(slug), "truassure_dental_network_invalid")
    return slug[:40], f"truassure-dental-network-{slug[:36]}", f"TruAssure {cleaned}", (cleaned,)


def search_request_payload(zip_code, radius_miles, max_records=SERVER_MAX_ROWS):
    """Build the canonical POST JSON body for TruAssure dentist location search."""
    require(isinstance(zip_code, str) and _ZIP5_RE.fullmatch(zip_code) is not None, "truassure_dental_zip_invalid")
    require(type(radius_miles) is int and MIN_RADIUS <= radius_miles <= MAX_RADIUS, "truassure_dental_radius_invalid")
    require(
        type(max_records) is int and 1 <= max_records <= R1_RETRY_MAX_ROWS,
        "truassure_dental_max_records_invalid",
    )
    return {
        "zipCode": zip_code,
        "maximumDistance": str(radius_miles),
        "maximumNumberOfRecordsToReturn": max_records,
    }


def validate_cognito_response(parsed_response):
    """Validate GET /cognito and extract the required Corvesta tenant identifier."""
    require(isinstance(parsed_response, dict), "truassure_dental_cognito_invalid")
    tenant_id = clean_text(parsed_response, "keyspring.tenant.id")
    require(_TENANT_RE.fullmatch(tenant_id) is not None, "truassure_dental_tenant_invalid")
    return tenant_id


def _norm_key_token(text):
    return _ALNUM_RE.sub(" ", (text or "").upper()).strip()


def provider_row_key(entry_by_field):
    """Compute a deterministic key for one clinician-at-facility row across overlapping ZCTA disks."""
    facility_token = _norm_key_token(entry_by_field["facility_id"])
    office_token = (
        facility_token
        if facility_token
        else "|".join(
            (
                _norm_key_token(entry_by_field["business_name"]),
                _norm_key_token(entry_by_field["address_one"]),
                _norm_key_token(entry_by_field["address_two"]),
                _norm_key_token(entry_by_field["city"]),
                entry_by_field["state_code"].upper(),
                re.sub(r"\D", "", entry_by_field["zip_code"])[:5],
            )
        )
    )
    key_parts = (
        office_token,
        _norm_key_token(entry_by_field["last_name"]),
        _norm_key_token(entry_by_field["first_name"]),
        _norm_key_token(entry_by_field["middle_initial"]),
        _norm_key_token(entry_by_field["suffix"]),
    )
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:40]


def _validate_location_entry(raw_entry):
    require(isinstance(raw_entry, dict), "truassure_dental_row_invalid")
    distance = _validate_distance(raw_entry.get("distance"))
    state_code = clean_text(raw_entry, "stateCode").upper()
    if state_code:
        require(len(state_code) == 2 and state_code.isalpha(), "truassure_dental_state_invalid")
    entry_by_field = {
        "facility_id": clean_text(raw_entry, "facilityID"),
        "first_name": clean_text(raw_entry, "firstName"),
        "middle_initial": clean_text(raw_entry, "middleInitial"),
        "last_name": clean_text(raw_entry, "lastName"),
        "suffix": clean_text(raw_entry, "suffix"),
        "gender_code": _normalize_gender_code(clean_text(raw_entry, "genderCode"), clean_text(raw_entry, "gender")),
        "business_name": clean_text(raw_entry, "businessName"),
        "address_one": clean_text(raw_entry, "addressOne"),
        "address_two": clean_text(raw_entry, "addressTwo"),
        "city": clean_text(raw_entry, "city"),
        "state_code": state_code,
        "zip_code": clean_text(raw_entry, "zip"),
        "phone": clean_text(raw_entry, "telephoneNumber"),
        "office_email": clean_text(raw_entry, "officeEmail"),
        "provider_email": clean_text(raw_entry, "providerEmail"),
        "url": clean_text(raw_entry, "urlText"),
        "latitude": _validate_coord(raw_entry.get("latitude"), 90.0),
        "longitude": _validate_coord(raw_entry.get("longitude"), 180.0),
        "distance": distance,
        "handicapped_accessible": _normalize_yes_no(clean_text(raw_entry, "handicappedAccessible")),
        "public_trans_avail": _normalize_yes_no(clean_text(raw_entry, "publicTransAvail")),
        "specialties": _clean_string_list(raw_entry.get("specialties")),
        "office_languages": _clean_string_list(raw_entry.get("officeLanguages")),
        "provider_languages": _clean_string_list(raw_entry.get("prvdrLanguages")),
        "office_times": _clean_string_list(raw_entry.get("officeTimes")),
        "education": _clean_education_list(raw_entry.get("education")),
        "products": _clean_products(raw_entry.get("products")),
    }
    entry_by_field["row_key"] = provider_row_key(entry_by_field)
    return entry_by_field


def validate_search_response(parsed_response, *, max_records=SERVER_MAX_ROWS):
    """Validate one TruAssure dentist location search envelope and monotonic distance ordering."""
    require(isinstance(parsed_response, dict), "truassure_dental_response_invalid")
    origin_lat = _validate_coord(parsed_response.get("originatingLatitude"), 90.0)
    origin_lon = _validate_coord(parsed_response.get("originatingLongitude"), 180.0)
    raw_locations = parsed_response.get("listOfLocations")
    if raw_locations is None:
        raw_locations = []
    require(isinstance(raw_locations, list), "truassure_dental_response_invalid")
    entries = tuple(_validate_location_entry(raw_entry) for raw_entry in raw_locations)
    is_capped = len(entries) >= max_records
    previous_dist = -1.0
    for entry_by_field in entries:
        current_dist = entry_by_field["distance"]
        if is_capped:
            require(current_dist + _DISTANCE_EPSILON >= previous_dist, "truassure_dental_distance_order_invalid")
        previous_dist = max(previous_dist, current_dist)
    max_distance = entries[-1]["distance"] if entries else None
    is_ungeocodable = not entries and (origin_lat is None or origin_lon is None)
    return TruAssureSearchResponse(
        entries=entries,
        origin_latitude=origin_lat,
        origin_longitude=origin_lon,
        max_distance=max_distance,
        is_capped=is_capped,
        is_ungeocodable=is_ungeocodable,
    )
