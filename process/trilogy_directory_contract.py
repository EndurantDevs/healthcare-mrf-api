# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, network definitions, request builders, and payload validators for Trilogy."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

OWNER_ID = "trilogy"
SOURCE_ID = "trilogy-directory"
ENTRY_ID = "trilogy-provider-directory"
ORG_NAME = "Trilogy Health Solutions"
PREFIX = "trilogy_directory"
URN = "trilogy"
ADAPTER_ID = "trilogy-directory-json-v1"
TRANSPORT = "trilogy_directory_json"
COVERAGE_MODE = "first_party_trilogy_all_networks_directory"
REQUIRES_PROXY = False

PUBLISHER_HOST = "www.trilogycares.com"
ENDPOINT_SCOPE = f"https://{PUBLISHER_HOST}"
ALLOWED_HOSTS = frozenset({PUBLISHER_HOST})
AUTOCOMPLETE_PATH = "/search/provider/get_autocomplete_data_ajax_new"
PROVIDER_DATA_PATH = "/search/provider/get_new_provider_data"

PAYER_ORG_ID = "trilogy-payer"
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
MAX_RESPONSE_BYTES = 64 * 1024 * 1024
MAX_TEXT_LENGTH = 4096
PAGE_LENGTH = 250
DIRECT_CONCURRENCY = 4
INITIAL_PROXY_CONCURRENCY = 25
MAX_PROXY_CONCURRENCY = 50
MAX_REQUESTS_PER_SECOND = 60.0
PROXY_RATE_PER_SLOT = 1.5
DIRECT_RATE_PER_SLOT = 1.0
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0
MAX_ORIGIN_REQUESTS = 500_000

_STATE_RE = re.compile(r"^[A-Z]{2}$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_CSRF_META_RE = re.compile(
    r'<meta\b(?=[^>]*\bname\s*=\s*["\']csrf-token["\'])(?=[^>]*\bcontent\s*=\s*["\']([^"\']+)["\'])[^>]*>',
    re.IGNORECASE,
)
_INACTIVE_STATUSES = frozenset({"INACTIVE", "TERMINATED", "TERM", "CLOSED", "EXPIRED", "I"})
_FACILITY_TAB_TYPES = frozenset({"medical-facility"})
_FACILITY_FIRST_SELECTS = frozenset({"facility"})


class TrilogyDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider data."""


class TrilogySessionExpired(TrilogyDirectoryError):
    """Signal that the upstream session cookie or CSRF token expired and must refresh."""


@dataclass(frozen=True)
class TrilogyNetworkSpec:
    """Official public network published on the Trilogy provider search portal."""

    owner_id: str
    slug: str
    landing_path: str
    network_org_id: str
    code_identifier: str
    display_name: str
    aliases: tuple[str, ...]


@dataclass(frozen=True)
class TrilogySearchTabSpec:
    """One autocomplete and search tab selector pair on the Trilogy portal."""

    tab_label: str
    query_type: str
    first_select: str
    category: str
    is_optional: bool = True


@dataclass(frozen=True)
class TrilogySearchSlice:
    """One deterministic (owner_id, query_type, first_select, second_select) partition."""

    slice_key: str
    owner_id: str
    query_type: str
    first_select: str
    second_select: str


@dataclass(frozen=True)
class TrilogyProviderEntry:
    """Validated provider or facility row returned by the Trilogy DataTables JSON endpoint."""

    owner_id: str
    query_type: str
    first_select: str
    second_select: str
    p_id: str
    provider_id: str
    first_name: str
    middle_name: str
    last_name: str
    display_name: str
    facility_name: str
    group_affiliation: str
    medical_title: str
    address: str
    city: str
    state: str
    postal_code: str
    county_name: str
    provider_status: str
    phone: str
    email: str
    website_url: str
    npi_number: str
    gender: str
    accepting_new_patients: bool | None
    is_board_certified: bool
    provider_category: str
    primary_language: str
    secondary_language: str
    specialties: tuple[str, ...]
    latitude: float | None
    longitude: float | None
    effective_date: str
    termination_date: str


@dataclass(frozen=True)
class TrilogyProviderPage:
    """Validated single DataTables response page from get_new_provider_data."""

    draw: str
    records_total: int
    records_filtered: int
    entries: tuple[TrilogyProviderEntry, ...]


NETWORK_SPECS = (
    TrilogyNetworkSpec(
        owner_id="1",
        slug="trilogy",
        landing_path="/search/owner/trilogy/",
        network_org_id="trilogy-network-health",
        code_identifier="TRILOGY",
        display_name="Trilogy Health Networks",
        aliases=("Trilogy Health Networks", "Trilogy Health Solutions", "TRILOGY"),
    ),
    TrilogyNetworkSpec(
        owner_id="7",
        slug="everpointe",
        landing_path="/search/owner/everpointe/",
        network_org_id="trilogy-network-everpointe",
        code_identifier="EVERPOINTE",
        display_name="EverPointe",
        aliases=("EverPointe", "EverPointe Network", "EVERPOINTE"),
    ),
    TrilogyNetworkSpec(
        owner_id="8",
        slug="upward",
        landing_path="/search/owner/upward/",
        network_org_id="trilogy-network-upward",
        code_identifier="UPWARD",
        display_name="Upward",
        aliases=("Upward", "Upward Network", "UPWARD"),
    ),
    TrilogyNetworkSpec(
        owner_id="6",
        slug="trilwc",
        landing_path="/search/owner/trilwc/",
        network_org_id="trilogy-network-works",
        code_identifier="TRILWC",
        display_name="Trilogy Works Network",
        aliases=("Trilogy Works Network", "Trilogy Works", "TRILWC"),
    ),
)
NETWORK_SPECS_BY_OWNER_ID = {spec.owner_id: spec for spec in NETWORK_SPECS}
NETWORK_SPECS_BY_SLUG = {spec.slug: spec for spec in NETWORK_SPECS}

SEARCH_TAB_SPECS = (
    TrilogySearchTabSpec(
        tab_label="Medical Provider",
        query_type="medical-provider",
        first_select="physicians",
        category="Physicians",
        is_optional=False,
    ),
    TrilogySearchTabSpec(
        tab_label="Medical Facility",
        query_type="medical-facility",
        first_select="facility",
        category="Hospitals or Health Care Facilities",
        is_optional=True,
    ),
    TrilogySearchTabSpec(
        tab_label="Behavioral Health",
        query_type="behavioural_health",
        first_select="physicians",
        category="Physicians",
        is_optional=True,
    ),
    TrilogySearchTabSpec(
        tab_label="Behavioral Health",
        query_type="behavioural_health",
        first_select="facility",
        category="Hospitals or Health Care Facilities",
        is_optional=True,
    ),
    TrilogySearchTabSpec(
        tab_label="Virtual Care",
        query_type="virtual_care",
        first_select="physicians",
        category="Physicians",
        is_optional=True,
    ),
    TrilogySearchTabSpec(
        tab_label="Virtual Care",
        query_type="virtual_care",
        first_select="facility",
        category="Hospitals or Health Care Facilities",
        is_optional=True,
    ),
)


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise TrilogyDirectoryError(code)


def network_spec_for_owner(owner_id: str) -> TrilogyNetworkSpec:
    """Resolve one canonical Trilogy network specification by numeric owner ID."""
    spec = NETWORK_SPECS_BY_OWNER_ID.get(str(owner_id or "").strip())
    require(spec is not None, "trilogy_directory_owner_invalid")
    return spec


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting approved Trilogy hosts."""
    require(type(raw_url) is str and bool(raw_url), "trilogy_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "trilogy_directory_url_invalid",
    )
    return raw_url


def clean_scalar_text(raw_field: object) -> str:
    """Normalize an optional scalar JSON field into bounded collapsed plain text."""
    if raw_field is None or isinstance(raw_field, bool):
        return ""
    if isinstance(raw_field, (int, float)):
        raw_text = str(raw_field)
    else:
        require(type(raw_field) is str and len(raw_field) <= MAX_TEXT_LENGTH, "trilogy_directory_text_invalid")
        raw_text = raw_field
    cleaned = _CONTROL_CHARS_RE.sub(" ", raw_text).strip()
    return " ".join(cleaned.split())


def clean_text(entry_by_field: dict[str, Any], field_name: str) -> str:
    """Read and trim an optional scalar field from a Trilogy JSON object."""
    return clean_scalar_text(entry_by_field.get(field_name))


def normalize_postal_code(raw_postal: str) -> str:
    """Format a US postal code as 5-digit or ZIP+4 when digits are available."""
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
        _ = parts.port
    except ValueError:
        return ""
    if parts.scheme not in {"http", "https"} or not parts.hostname or "." not in parts.hostname:
        return ""
    return candidate


def sanitize_email(raw_email: str) -> str:
    """Return a trimmed email address when syntactically plausible, else empty string."""
    trimmed = (raw_email or "").strip()
    return trimmed if _EMAIL_RE.fullmatch(trimmed) else ""


def parse_accepting_flag(raw_flag: object) -> bool | None:
    """Convert Trilogy ACCEPTING_YN flags into True, False, or None."""
    if isinstance(raw_flag, bool):
        return raw_flag
    text_val = clean_scalar_text(raw_flag).upper()
    if text_val in {"Y", "YES", "TRUE", "1"}:
        return True
    if text_val in {"N", "NO", "FALSE", "0"}:
        return False
    return None


def is_board_certified_flag(raw_flag: object) -> bool:
    """Return whether BOARD_CERTIFIED is truthy on a Trilogy row."""
    if isinstance(raw_flag, bool):
        return raw_flag
    return clean_scalar_text(raw_flag).upper() in {"Y", "YES", "TRUE", "1"}


def parse_coordinate(raw_coord: object, *, min_bound: float, max_bound: float) -> float | None:
    """Parse a finite non-zero latitude/longitude within geographic bounds."""
    text_val = clean_scalar_text(raw_coord)
    if not text_val:
        return None
    try:
        numeric = float(text_val)
    except ValueError:
        return None
    if numeric == 0.0 or not (min_bound <= numeric <= max_bound):
        return None
    return round(numeric, 6)


def normalize_npi_digits(raw_npi: object) -> str:
    """Extract digits from an NPI_NUMBER field without padding."""
    digits = re.sub(r"\D", "", clean_scalar_text(raw_npi))
    return digits if len(digits) == 10 else ""


def split_specialty_values(*raw_fields: object) -> tuple[str, ...]:
    """Flatten comma/semicolon-separated strings or lists of specialties deterministically."""
    seen_by_upper: dict[str, str] = {}
    for raw_field in raw_fields:
        if raw_field is None:
            continue
        candidates = raw_field if isinstance(raw_field, list) else [raw_field]
        for candidate in candidates:
            cleaned = clean_scalar_text(candidate)
            if not cleaned:
                continue
            for part in re.split(r"[;|,]+", cleaned):
                trimmed = " ".join(part.split()).strip()
                if trimmed and trimmed.upper() not in seen_by_upper:
                    seen_by_upper[trimmed.upper()] = trimmed
    return tuple(seen_by_upper.values())


def is_inactive_provider_status(raw_status: str) -> bool:
    """Identify explicitly terminated or inactive Trilogy provider rows."""
    return (raw_status or "").strip().upper() in _INACTIVE_STATUSES


def is_facility_entry(entry: TrilogyProviderEntry) -> bool:
    """Classify a Trilogy row as a facility organization versus an individual clinician."""
    if entry.query_type in _FACILITY_TAB_TYPES or entry.first_select in _FACILITY_FIRST_SELECTS:
        return True
    has_person_name = bool(entry.first_name or entry.last_name)
    if not has_person_name and bool(entry.facility_name or entry.display_name):
        return True
    return False


def make_slice_key(owner_id: str, query_type: str, first_select: str, second_select: str) -> str:
    """Build a canonical deterministic key for a Trilogy search partition."""
    network_spec_for_owner(owner_id)
    clean_query = (query_type or "").strip()
    clean_first = (first_select or "").strip()
    clean_second = " ".join((second_select or "").split()).strip()
    require(bool(clean_query) and bool(clean_first) and bool(clean_second), "trilogy_directory_slice_invalid")
    return f"{owner_id}|{clean_query}|{clean_first}|{clean_second}"


def extract_csrf_token(html_text: str) -> str:
    """Extract the Laravel CSRF token from the portal landing page HTML."""
    require(type(html_text) is str and bool(html_text), "trilogy_directory_csrf_missing")
    match = _CSRF_META_RE.search(html_text)
    token = match.group(1).strip() if match else ""
    require(bool(token) and len(token) <= 512, "trilogy_directory_csrf_missing")
    return token


def build_autocomplete_form(tab_spec: TrilogySearchTabSpec, owner_id: str) -> dict[str, str]:
    """Build the form-encoded POST body for get_autocomplete_data_ajax_new."""
    network_spec_for_owner(owner_id)
    return {
        "type": tab_spec.first_select,
        "category": tab_spec.category,
        "to_element": "specialty-select",
        "output": "specialty",
        "tab": tab_spec.tab_label,
        "owner": owner_id,
    }


def build_provider_query_params(
    search_slice: TrilogySearchSlice,
    *,
    draw: int,
    start: int,
    length: int = PAGE_LENGTH,
) -> list[tuple[str, str]]:
    """Build the exact DataTables query parameters for get_new_provider_data."""
    require(draw >= 1 and start >= 0 and 1 <= length <= 1000, "trilogy_directory_query_invalid")
    return [
        ("draw", str(draw)),
        ("columns[0][data]", "0"),
        ("columns[0][name]", ""),
        ("columns[0][searchable]", "true"),
        ("columns[0][orderable]", "true"),
        ("columns[0][search][value]", ""),
        ("columns[0][search][regex]", "false"),
        ("order[0][column]", "0"),
        ("order[0][dir]", "asc"),
        ("start", str(start)),
        ("length", str(length)),
        ("search[value]", ""),
        ("search[regex]", "false"),
        ("type", search_slice.query_type),
        ("owner", search_slice.owner_id),
        ("country", ""),
        ("zip", ""),
        ("city", ""),
        ("first_select", search_slice.first_select),
        ("second_select", search_slice.second_select),
        ("call_distance", ""),
    ]


def _reject_nonfinite(token: str) -> None:
    raise TrilogyDirectoryError(f"trilogy_directory_nonfinite_json:{token}")


def parse_strict_json(raw_bytes: bytes) -> Any:
    """Decode bounded UTF-8 JSON while rejecting NaN and Infinity constants."""
    require(
        type(raw_bytes) is bytes and 0 < len(raw_bytes) <= MAX_RESPONSE_BYTES,
        "trilogy_directory_response_empty",
    )
    try:
        return json.loads(raw_bytes.decode("utf-8"), parse_constant=_reject_nonfinite)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise TrilogyDirectoryError("trilogy_directory_response_not_json") from error


def parse_autocomplete_options(
    raw_bytes: bytes,
    tab_spec: TrilogySearchTabSpec,
    owner_id: str,
) -> tuple[TrilogySearchSlice, ...]:
    """Parse specialty or facility options from get_autocomplete_data_ajax_new."""
    network_spec_for_owner(owner_id)
    document = parse_strict_json(raw_bytes)
    require(type(document) is dict, "trilogy_directory_autocomplete_invalid")
    if document.get("error") is True:
        require(tab_spec.is_optional, "trilogy_directory_autocomplete_error")
        return ()
    result_node = document.get("result")
    if result_node is None or result_node == [] or result_node == {}:
        return ()
    require(type(result_node) is dict, "trilogy_directory_autocomplete_invalid")
    raw_options = result_node.get("options")
    if raw_options is None:
        return ()
    require(type(raw_options) is list, "trilogy_directory_autocomplete_invalid")

    slices_by_key: dict[str, TrilogySearchSlice] = {}
    for option_map in raw_options:
        require(type(option_map) is dict, "trilogy_directory_autocomplete_option_invalid")
        label = clean_text(option_map, "label")
        if not label:
            continue
        option_first = clean_text(option_map, "value") or tab_spec.first_select
        slice_key = make_slice_key(owner_id, tab_spec.query_type, option_first, label)
        slices_by_key.setdefault(
            slice_key,
            TrilogySearchSlice(
                slice_key=slice_key,
                owner_id=owner_id,
                query_type=tab_spec.query_type,
                first_select=option_first,
                second_select=label,
            ),
        )
    return tuple(slices_by_key.values())


def _parse_nonnegative_int(raw_count: object, code: str) -> int:
    if isinstance(raw_count, bool):
        raise TrilogyDirectoryError(code)
    if isinstance(raw_count, int) and raw_count >= 0:
        return raw_count
    if isinstance(raw_count, str) and raw_count.strip().isdigit():
        return int(raw_count.strip())
    raise TrilogyDirectoryError(code)


def _parse_provider_entry(entry_by_field: object, search_slice: TrilogySearchSlice) -> TrilogyProviderEntry:
    require(type(entry_by_field) is dict, "trilogy_directory_entry_invalid")
    row_owner = clean_text(entry_by_field, "OWNER_ID") or search_slice.owner_id
    state_code = clean_text(entry_by_field, "STATE").upper()
    if state_code and _STATE_RE.fullmatch(state_code) is None:
        state_code = ""
    specialties = split_specialty_values(
        entry_by_field.get("SPECIALTY"),
        entry_by_field.get("SUBSPECIALTY"),
        entry_by_field.get("SPECIALTIES"),
        search_slice.second_select,
    )
    return TrilogyProviderEntry(
        owner_id=row_owner if row_owner in NETWORK_SPECS_BY_OWNER_ID else search_slice.owner_id,
        query_type=search_slice.query_type,
        first_select=search_slice.first_select,
        second_select=search_slice.second_select,
        p_id=clean_text(entry_by_field, "P_ID"),
        provider_id=clean_text(entry_by_field, "PROVIDER_ID"),
        first_name=clean_text(entry_by_field, "PROVIDER_FIRST_NAME"),
        middle_name=clean_text(entry_by_field, "PROVIDER_MIDDLE_NAME"),
        last_name=clean_text(entry_by_field, "PROVIDER_LAST_NAME"),
        display_name=clean_text(entry_by_field, "name"),
        facility_name=clean_text(entry_by_field, "name_facility"),
        group_affiliation=clean_text(entry_by_field, "GROUP_AFFILIATION"),
        medical_title=clean_text(entry_by_field, "MEDICAL_TITLE"),
        address=clean_text(entry_by_field, "ADDRESS"),
        city=clean_text(entry_by_field, "CITY"),
        state=state_code,
        postal_code=normalize_postal_code(clean_text(entry_by_field, "ZIPCODE")),
        county_name=clean_text(entry_by_field, "COUNTY_NAME"),
        provider_status=clean_text(entry_by_field, "PROVIDER_STATUS"),
        phone=format_phone(clean_text(entry_by_field, "PHONE_NUMBER")),
        email=sanitize_email(clean_text(entry_by_field, "EMAIL")),
        website_url=sanitize_website_url(clean_text(entry_by_field, "WEBSITE")),
        npi_number=normalize_npi_digits(entry_by_field.get("NPI_NUMBER")),
        gender=clean_text(entry_by_field, "GENDER"),
        accepting_new_patients=parse_accepting_flag(entry_by_field.get("ACCEPTING_YN")),
        is_board_certified=is_board_certified_flag(entry_by_field.get("BOARD_CERTIFIED")),
        provider_category=clean_text(entry_by_field, "PROVIDER_CATEGORY"),
        primary_language=clean_text(entry_by_field, "PRIMARY_LANGUAGE"),
        secondary_language=clean_text(entry_by_field, "SECONDARY_LANGUAGE"),
        specialties=specialties,
        latitude=parse_coordinate(entry_by_field.get("Latitude"), min_bound=-90.0, max_bound=90.0),
        longitude=parse_coordinate(entry_by_field.get("Longitude"), min_bound=-180.0, max_bound=180.0),
        effective_date=clean_text(entry_by_field, "EFFECTIVE_DATE"),
        termination_date=clean_text(entry_by_field, "TERMINATION_DATE"),
    )


def parse_provider_data_page(raw_bytes: bytes, search_slice: TrilogySearchSlice) -> TrilogyProviderPage:
    """Validate and parse one DataTables JSON page returned by get_new_provider_data."""
    document = parse_strict_json(raw_bytes)
    require(type(document) is dict, "trilogy_directory_page_invalid")
    raw_entries = document.get("data")
    require(type(raw_entries) is list, "trilogy_directory_page_invalid")
    has_total = "recordsTotal" in document
    has_filtered = "recordsFiltered" in document
    require(has_total or has_filtered, "trilogy_directory_page_invalid")
    records_total = (
        _parse_nonnegative_int(document["recordsTotal"], "trilogy_directory_page_invalid") if has_total else 0
    )
    records_filtered = (
        _parse_nonnegative_int(document["recordsFiltered"], "trilogy_directory_page_invalid")
        if has_filtered
        else records_total
    )
    if not has_total:
        records_total = records_filtered
    entries = tuple(_parse_provider_entry(entry_map, search_slice) for entry_map in raw_entries)
    return TrilogyProviderPage(
        draw=clean_text(document, "draw"),
        records_total=records_total,
        records_filtered=records_filtered,
        entries=entries,
    )
