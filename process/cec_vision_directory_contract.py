# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, request bounds, and payload validation for Community Eye Care (CEC)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

OWNER_ID = "cec-vision"
SOURCE_ID = "cec-vision-directory"
ENTRY_ID = "cec-vision-provider-directory"
ORG_NAME = "Community Eye Care (CEC)"
PREFIX = "cec_vision_directory"
URN = "cec-vision"
ADAPTER_ID = "cec-vision-directory-json-v1"
TRANSPORT = "cec_vision_directory_json"
COVERAGE_MODE = "first_party_vision_national_directory"

PUBLISHER_HOST = "secure.communityeyecare.net"
ENDPOINT_SCOPE = f"https://{PUBLISHER_HOST}"
SEARCH_URL = f"{ENDPOINT_SCOPE}/api/providersearch"
ORIGIN_URL = "https://www.cecvision.com"
REFERER_URL = f"{ORIGIN_URL}/find-a-provider.html"
ALLOWED_HOSTS = frozenset({PUBLISHER_HOST})

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

NETWORK_CODE = "CEC"
NETWORK_ORG_ID = "cec-vision-network"
NETWORK_DISPLAY_NAME = "Community Eye Care (CEC)"

USER_AGENT = "Mozilla/5.0 (compatible; HealthPortaProviderDirectory/1.0)"
REQUEST_TIMEOUT_SECONDS = 180
MAX_RESPONSE_BYTES = 64 * 1024 * 1024
MAX_FETCH_ATTEMPTS = 3
MIN_EXPECTED_JURISDICTIONS = 50
MAX_TEXT_LENGTH = 4096

_STATE_RE = re.compile(r"^[A-Z]{2}$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")


class CecVisionDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider data."""


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise CecVisionDirectoryError(code)


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting approved CEC hosts."""
    require(type(raw_url) is str and bool(raw_url), "cec_vision_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "cec_vision_directory_url_invalid",
    )
    return raw_url


def clean_text(entry_by_field: dict[str, object], field: str) -> str:
    """Validate and trim a bounded optional string field on a CEC response object."""
    raw_field = entry_by_field.get(field)
    if raw_field is None:
        return ""
    require(type(raw_field) is str and len(raw_field) <= MAX_TEXT_LENGTH, "cec_vision_directory_text_invalid")
    cleaned = _CONTROL_CHARS_RE.sub(" ", raw_field).strip()
    return " ".join(cleaned.split())


def is_enabled_flag(entry_by_field: dict[str, object], field: str) -> bool:
    """Read a boolean flag from a CEC response object, defaulting missing values to False."""
    raw_flag = entry_by_field.get(field)
    if raw_flag is None:
        return False
    require(type(raw_flag) is bool, "cec_vision_directory_flag_invalid")
    return raw_flag


def normalize_postal_code(raw_postal: str) -> tuple[str, bool]:
    """Normalize a US postal code and report whether it fell short of five digits."""
    digits = re.sub(r"\D", "", raw_postal or "")
    if len(digits) >= 9:
        return f"{digits[:5]}-{digits[5:9]}", False
    if len(digits) >= 5:
        return digits[:5], False
    return digits, bool(digits)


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
    parts = urlsplit(candidate)
    if parts.scheme not in {"http", "https"} or not parts.hostname or "." not in parts.hostname:
        return ""
    return candidate


@dataclass(frozen=True)
class CecPractice:
    """Validated practice location nested beneath a CEC provider or retail chain entry."""

    practice_name: str
    street_address_1: str
    street_address_2: str
    city: str
    state: str
    postal_code: str
    is_malformed_postal: bool
    phone: str
    website_url: str
    is_optical: bool


@dataclass(frozen=True)
class CecProviderEntry:
    """Validated top-level entry returned by the CEC provider search endpoint."""

    first_name: str
    middle_name: str
    last_name: str
    suffix: str
    degree_type: str
    is_retail_chain: bool
    is_limited_benefit: bool
    is_online_provider: bool
    practices: tuple[CecPractice, ...]


@dataclass(frozen=True)
class CecParsedDirectory:
    """Validated national CEC provider search snapshot ready for NPI resolution and M5 staging."""

    entries: tuple[CecProviderEntry, ...]
    clinician_entry_count: int
    retail_chain_entry_count: int
    optical_only_entry_count: int
    limited_benefit_entry_count: int
    online_provider_entry_count: int
    total_practice_count: int
    malformed_postal_count: int
    distinct_states: tuple[str, ...]


def _parse_practice(raw_practice: object) -> CecPractice:
    require(type(raw_practice) is dict, "cec_vision_directory_practice_invalid")
    street_1 = clean_text(raw_practice, "streetAddress1")
    street_2 = clean_text(raw_practice, "streetAddress2")
    city = clean_text(raw_practice, "streetCity")
    state = clean_text(raw_practice, "streetState").upper()
    postal_code, is_malformed_postal = normalize_postal_code(clean_text(raw_practice, "streetZip"))
    require(
        bool(street_1) and bool(city) and _STATE_RE.fullmatch(state) is not None,
        "cec_vision_directory_address_invalid",
    )
    return CecPractice(
        practice_name=clean_text(raw_practice, "practiceName"),
        street_address_1=street_1,
        street_address_2=street_2,
        city=city,
        state=state,
        postal_code=postal_code,
        is_malformed_postal=is_malformed_postal,
        phone=format_phone(clean_text(raw_practice, "phone")),
        website_url=sanitize_website_url(clean_text(raw_practice, "url")),
        is_optical=is_enabled_flag(raw_practice, "optical"),
    )


def _parse_provider_entry(raw_entry: object) -> CecProviderEntry:
    require(type(raw_entry) is dict, "cec_vision_directory_entry_invalid")
    raw_practices = raw_entry.get("practices")
    require(type(raw_practices) is list, "cec_vision_directory_practices_invalid")
    practices = tuple(_parse_practice(practice_map) for practice_map in raw_practices)
    return CecProviderEntry(
        first_name=clean_text(raw_entry, "firstName"),
        middle_name=clean_text(raw_entry, "middleName"),
        last_name=clean_text(raw_entry, "lastName"),
        suffix=clean_text(raw_entry, "suffix"),
        degree_type=clean_text(raw_entry, "degreeType").upper(),
        is_retail_chain=is_enabled_flag(raw_entry, "retailChain"),
        is_limited_benefit=is_enabled_flag(raw_entry, "limitedBenefit"),
        is_online_provider=is_enabled_flag(raw_entry, "onlineProvider"),
        practices=practices,
    )


def _reject_nonfinite(token: str) -> None:
    raise CecVisionDirectoryError(f"cec_vision_directory_nonfinite_json:{token}")


def parse_providersearch_document(
    raw_bytes: bytes,
    *,
    min_jurisdictions: int = MIN_EXPECTED_JURISDICTIONS,
) -> CecParsedDirectory:
    """Validate the raw CEC providersearch JSON array and verify national completeness invariants."""
    require(
        type(raw_bytes) is bytes and 0 < len(raw_bytes) <= MAX_RESPONSE_BYTES, "cec_vision_directory_response_empty"
    )
    try:
        decoded_text = raw_bytes.decode("utf-8")
        parsed_document = json.loads(decoded_text, parse_constant=_reject_nonfinite)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CecVisionDirectoryError("cec_vision_directory_response_not_json") from error
    require(type(parsed_document) is list and len(parsed_document) > 0, "cec_vision_directory_response_empty")

    entries: list[CecProviderEntry] = []
    jurisdictions: set[str] = set()
    clinician_count = 0
    retail_chain_count = 0
    optical_only_count = 0
    limited_benefit_count = 0
    online_provider_count = 0
    practice_count = 0
    malformed_postal_count = 0

    for raw_entry in parsed_document:
        entry = _parse_provider_entry(raw_entry)
        entries.append(entry)
        if entry.is_retail_chain:
            retail_chain_count += 1
        elif entry.degree_type:
            clinician_count += 1
        else:
            optical_only_count += 1
        if entry.is_limited_benefit:
            limited_benefit_count += 1
        if entry.is_online_provider:
            online_provider_count += 1
        for practice in entry.practices:
            practice_count += 1
            jurisdictions.add(practice.state)
            if practice.is_malformed_postal:
                malformed_postal_count += 1

    require(practice_count > 0, "cec_vision_directory_practices_empty")
    require(clinician_count > 0 and retail_chain_count > 0, "cec_vision_directory_coverage_incomplete")
    require(len(jurisdictions) >= min_jurisdictions, "cec_vision_directory_jurisdictions_incomplete")

    return CecParsedDirectory(
        entries=tuple(entries),
        clinician_entry_count=clinician_count,
        retail_chain_entry_count=retail_chain_count,
        optical_only_entry_count=optical_only_count,
        limited_benefit_entry_count=limited_benefit_count,
        online_provider_entry_count=online_provider_count,
        total_practice_count=practice_count,
        malformed_postal_count=malformed_postal_count,
        distinct_states=tuple(sorted(jurisdictions)),
    )
