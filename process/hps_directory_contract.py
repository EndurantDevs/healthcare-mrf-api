# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, request bounds, and payload validation for Health Payment Systems (HPS)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

OWNER_ID = "hps"
SOURCE_ID = "hps-directory"
ENTRY_ID = "hps-provider-directory"
ORG_NAME = "Health Payment Systems"
PREFIX = "hps_directory"
URN = "hps"
ADAPTER_ID = "hps-directory-json-v1"
TRANSPORT = "hps_directory_json"
COVERAGE_MODE = "first_party_hps_pdx_directory"

PUBLISHER_HOST = "www.hps-findcare.com"
ENDPOINT_SCOPE = f"https://{PUBLISHER_HOST}"
PDX_API_BASE = f"{ENDPOINT_SCOPE}/pdx-api"
NETWORKS_URL = f"{PDX_API_BASE}/networks"
FETCH_URL = f"{PDX_API_BASE}/providers/fetch"
OFFICE_TYPE_SEARCH_URL = f"{PDX_API_BASE}/providers/office-type-search"
SPECIALTY_MASTER_URL = f"{ENDPOINT_SCOPE}/provider-portal-api/master-data?type=SPECIALTY"
ALLOWED_HOSTS = frozenset({PUBLISHER_HOST})

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

PAYER_ORG_ID = "hps-payer"
PAYER_DISPLAY_NAME = "Health Payment Systems"

ATOMIC_PAYER_IDS = (1, 3, 4)
PAGE_SIZE = 10
MAX_RESULT_WINDOW = 10000
MAX_CHILD_OFFICE_COUNT = 20
ANCHOR_ZIP = "53202"
ANCHOR_DISTANCE_MILES = 5000

USER_AGENT = "Mozilla/5.0 (compatible; HealthPortaProviderDirectory/1.0)"
REQUEST_TIMEOUT_SECONDS = 45.0
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_FETCH_ATTEMPTS = 8
MAX_TEXT_LENGTH = 4096
PROXY_COOLDOWN_SECONDS = 300.0
DEFAULT_PROXY_CONCURRENCY = 24
DEFAULT_DIRECT_CONCURRENCY = 6

_STATE_RE = re.compile(r"^[A-Z]{2}$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")


@dataclass(frozen=True)
class HpsNetworkSpec:
    """Published HPS network definition mapped from upstream atomic payer IDs."""

    slug: str
    code: str
    org_id: str
    display_name: str
    payer_ids: tuple[int, ...]


NETWORK_SPECS = (
    HpsNetworkSpec(
        slug="hps-ppo",
        code="HPS-PPO",
        org_id="hps-network-ppo",
        display_name="HPS PPO",
        payer_ids=(1,),
    ),
    HpsNetworkSpec(
        slug="hps-wps",
        code="HPS-WPS",
        org_id="hps-network-wps",
        display_name="HPS Integrated with WPS",
        payer_ids=(1, 3),
    ),
    HpsNetworkSpec(
        slug="hps-trilogy",
        code="HPS-TRILOGY",
        org_id="hps-network-trilogy",
        display_name="HPS Integrated with Trilogy",
        payer_ids=(1, 4),
    ),
)

NETWORKS_BY_ATOMIC_PAYER: dict[int, tuple[HpsNetworkSpec, ...]] = {
    payer_id: tuple(spec for spec in NETWORK_SPECS if payer_id in spec.payer_ids) for payer_id in ATOMIC_PAYER_IDS
}


class HpsDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider data."""


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise HpsDirectoryError(code)


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting the official HPS host."""
    require(type(raw_url) is str and bool(raw_url), "hps_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "hps_directory_url_invalid",
    )
    return raw_url


def clean_text(raw_value: Any) -> str:
    """Validate and normalize an optional scalar string field."""
    if raw_value is None:
        return ""
    text = raw_value if type(raw_value) is str else str(raw_value)
    require(len(text) <= MAX_TEXT_LENGTH, "hps_directory_text_invalid")
    cleaned = _CONTROL_CHARS_RE.sub(" ", text).strip()
    return " ".join(cleaned.split())


def normalize_state(raw_state: Any) -> str:
    """Return an uppercase two-letter US jurisdiction code or empty string."""
    state = clean_text(raw_state).upper()
    return state if _STATE_RE.fullmatch(state) else ""


def normalize_postal_code(raw_postal: Any) -> str:
    """Normalize a 5- or 9-digit US postal code cleanly."""
    digits = re.sub(r"\D", "", clean_text(raw_postal))
    if len(digits) >= 9:
        return f"{digits[:5]}-{digits[5:9]}"
    if len(digits) >= 5:
        return digits[:5]
    return digits


def format_phone(raw_phone: Any) -> str:
    """Format a 10-digit US telephone number cleanly while preserving non-standard values."""
    text = clean_text(raw_phone)
    digits = re.sub(r"\D", "", text)
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:10]}"
    return text


def parse_coordinate(raw_value: Any, *, min_val: float, max_val: float) -> float | None:
    """Parse and range-check an optional decimal coordinate."""
    text = clean_text(raw_value)
    if not text:
        return None
    try:
        val = float(text)
    except ValueError:
        return None
    if not (min_val <= val <= max_val) or val == 0.0:
        return None
    return round(val, 7)


def sanitize_website_url(raw_url: Any) -> str:
    """Normalize a public practice website URL into an http(s) URL or empty string."""
    trimmed = clean_text(raw_url)
    if not trimmed or " " in trimmed:
        return ""
    candidate = trimmed if trimmed.lower().startswith(("http://", "https://")) else f"https://{trimmed}"
    try:
        parts = urlsplit(candidate)
        hostname = parts.hostname
    except ValueError:
        return ""
    if parts.scheme not in {"http", "https"} or not hostname or "." not in hostname:
        return ""
    return candidate


def build_fetch_payload(
    *,
    payer_id: int,
    speciality: str | None = None,
    office_type: str | None = None,
    zip_code: str | None = ANCHOR_ZIP,
    distance: int | None = ANCHOR_DISTANCE_MILES,
) -> dict[str, Any]:
    """Construct the canonical HPS PDX providers/fetch request payload."""
    require(payer_id in ATOMIC_PAYER_IDS, "hps_directory_payer_invalid")
    return {
        "providerNpi": None,
        "providerFullName": None,
        "providerPrimarySpecialty": None,
        "payerIds": [payer_id],
        "zipCode": zip_code,
        "distance": distance if zip_code else None,
        "officeName": None,
        "officeCity": None,
        "officeState": None,
        "officeAddress1": None,
        "providerOfficeLookUpString": None,
        "speciality": speciality,
        "officeType": office_type,
        "isPrimaryCareProvider": None,
        "isPrimaryCareProviderFilter": None,
        "isAcceptingNewPatientsFilter": None,
        "providerGenderFilter": None,
        "isPayMedixEnabledFilter": None,
        "languagesSpoken": None,
        "maxChildOfficeCount": MAX_CHILD_OFFICE_COUNT,
    }


def validate_networks_payload(payload: Any) -> tuple[int, ...]:
    """Validate GET /pdx-api/networks and return the observed atomic payer IDs."""
    require(isinstance(payload, list) and bool(payload), "hps_directory_networks_invalid")
    observed_ids: set[int] = set()
    for item in payload:
        require(isinstance(item, dict), "hps_directory_networks_invalid")
        raw_ids = item.get("payerIds")
        require(isinstance(raw_ids, list) and bool(raw_ids), "hps_directory_networks_invalid")
        for pid in raw_ids:
            require(type(pid) is int and pid > 0, "hps_directory_networks_invalid")
            observed_ids.add(pid)
    require(set(ATOMIC_PAYER_IDS).issubset(observed_ids), "hps_directory_networks_incomplete")
    return tuple(sorted(observed_ids))


def validate_specialties_payload(payload: Any) -> tuple[str, ...]:
    """Validate GET /provider-portal-api/master-data?type=SPECIALTY and return unique names."""
    require(isinstance(payload, list) and bool(payload), "hps_directory_specialties_invalid")
    names: list[str] = []
    seen_names: set[str] = set()
    for item in payload:
        if isinstance(item, dict):
            val = clean_text(item.get("value") or item.get("label"))
        else:
            val = clean_text(item)
        if val and val not in seen_names:
            seen_names.add(val)
            names.append(val)
    require(bool(names), "hps_directory_specialties_invalid")
    return tuple(names)


def validate_page_envelope(payload: Any) -> tuple[int, int, list[dict[str, Any]]]:
    """Validate a Spring Data page response from /pdx-api/providers/*."""
    require(isinstance(payload, dict), "hps_directory_page_invalid")
    content = payload.get("content")
    total_elements = payload.get("totalElements")
    total_pages = payload.get("totalPages")
    require(
        isinstance(content, list)
        and type(total_elements) is int
        and total_elements >= 0
        and type(total_pages) is int
        and total_pages >= 0,
        "hps_directory_page_invalid",
    )
    rows: list[dict[str, Any]] = []
    for entry in content:
        require(isinstance(entry, dict), "hps_directory_page_invalid")
        rows.append(entry)
    return total_elements, total_pages, rows


def networks_for_payer_ids(payer_ids: set[int] | tuple[int, ...] | list[int]) -> tuple[HpsNetworkSpec, ...]:
    """Expand atomic upstream payer IDs into all published HPS network specs."""
    matched_by_org_id: dict[str, HpsNetworkSpec] = {}
    for pid in payer_ids:
        for spec in NETWORKS_BY_ATOMIC_PAYER.get(pid, ()):
            matched_by_org_id[spec.org_id] = spec
    return tuple(sorted(matched_by_org_id.values(), key=lambda spec: spec.org_id))
