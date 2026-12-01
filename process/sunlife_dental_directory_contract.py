# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities and bounded search contracts for Sun Life Dental."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import date

from process.vsp_directory_contract import canonical_json

ORG_NAME = "Sun Life Dental"
PREFIX = "sunlife_dental_directory"
URN = "sunlife-dental"
SOURCE_ID = "sunlife-dental-directory"
ENTRY_ID = "sunlife-dental-provider-directory"
ADAPTER_ID = "sunlife-dental-directory-json-v1"
TRANSPORT = "sunlife_dental_directory_json"
API_BASE = "https://member.sunlifeconnect.com/"
ENDPOINT_SCOPE = API_BASE.rstrip("/")
SEARCH_PATH = "/findadentist/rest/dentists/search"
SEARCH_URL = ENDPOINT_SCOPE + SEARCH_PATH
REFERER_URL = ENDPOINT_SCOPE + "/findadentist/"
RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

SERVER_HARD_ROW_CAP = 100000
SAFE_ROW_THRESHOLD = 95000
MAX_LIMIT = 100000
MAX_RESPONSE_BYTES = 128 * 1024 * 1024
MIN_REQUEST_INTERVAL = 0.75
INITIAL_PROXY_CONCURRENCY = 4
MAX_PROXY_CONCURRENCY = 12
MAX_REQUESTS_PER_SECOND = 16.0
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0

SPEC_ALL = "0"
SPEC_GENERAL = "00"
SPEC_ALL_SPECIALISTS = "66"
INDIVIDUAL_SPECIALIST_CODES = ("10", "15", "20", "30", "40", "50")

SPECIALTY_NUCC_BY_CODE = {
    "00": ("1223G0001X", "General Practice"),
    "10": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "15": ("1223E0200X", "Endodontics"),
    "20": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "30": ("1223P0221X", "Pediatric Dentistry"),
    "40": ("1223P0300X", "Periodontics"),
    "50": ("1223P0700X", "Prosthodontics"),
}

PPO_JURISDICTIONS = (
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
)


@dataclass(frozen=True)
class NetworkSpec:
    """Published Sun Life commercial PPO or DHMO network selector."""

    plan_number: str
    org_id: str
    display_name: str
    plan_type: str
    aliases: tuple[str, ...]
    plan_states: tuple[str, ...] = ()


PPO_NETWORK_SPECS = (
    NetworkSpec(
        "47",
        "sunlife-network-ppo-47",
        "Sun Life Dental Network",
        "PPO",
        ("Sun Life Dental Network®", "DHA", "Dental Health Alliance"),
    ),
    NetworkSpec(
        "46",
        "sunlife-network-focus-46",
        "Sun Life Focus Dental Network",
        "PPO",
        ("Sun Life Focus Dental Network®",),
    ),
    NetworkSpec(
        "45",
        "sunlife-network-assurant-45",
        "Sun Life Assurant Dental Network",
        "PPO",
        ("Assurant® Dental Network",),
    ),
    NetworkSpec(
        "44",
        "sunlife-network-assurant-focus-44",
        "Sun Life Assurant Focus Dental Network",
        "PPO",
        ("Assurant Focus Dental Network®",),
    ),
)

DHMO_NETWORK_SPECS = (
    NetworkSpec(
        "23",
        "sunlife-network-dhmo-23",
        "Sun Life Heritage Series",
        "DHMO",
        ("Heritage Series",),
        ("AL", "AZ", "FL", "IL", "KS", "KY", "MO", "NJ", "NM", "NY", "OH", "OK", "PA", "TN", "TX"),
    ),
    NetworkSpec(
        "24",
        "sunlife-network-dhmo-24",
        "Sun Life Legend Series",
        "DHMO",
        ("Legend Series®",),
        ("CO", "MI", "NE", "NM", "OR", "UT", "WI"),
    ),
    NetworkSpec(
        "25",
        "sunlife-network-dhmo-25",
        "Sun Life DentiCare",
        "DHMO",
        ("DentiCare",),
        ("FL", "OK"),
    ),
    NetworkSpec(
        "26",
        "sunlife-network-dhmo-26",
        "Sun Life Georgia Prepaid",
        "DHMO",
        ("Georgia Prepaid",),
        ("GA",),
    ),
    NetworkSpec(
        "27",
        "sunlife-network-dhmo-27",
        "Sun Life United Dental Care",
        "DHMO",
        ("United Dental Care",),
        ("CO", "NE", "NV", "OR"),
    ),
    NetworkSpec(
        "28",
        "sunlife-network-dhmo-28",
        "Sun Life CA UDC Prepaid",
        "DHMO",
        ("CA UDC Prepaid",),
        ("CA",),
    ),
    NetworkSpec(
        "29",
        "sunlife-network-dhmo-29",
        "Sun Life DHMO Dental Series",
        "DHMO",
        ("DHMO Dental Series", "Prepaid Dental Series"),
        ("AZ", "CA", "FL", "TX"),
    ),
)

NETWORK_SPECS = PPO_NETWORK_SPECS + DHMO_NETWORK_SPECS
NETWORK_BY_PLAN = {spec.plan_number: spec for spec in NETWORK_SPECS}
ALLOWED_SPEC_CODES = frozenset({SPEC_ALL, SPEC_GENERAL, SPEC_ALL_SPECIALISTS, *INDIVIDUAL_SPECIALIST_CODES})
_RECORD_COUNT_RE = re.compile(r"^\s*([0-9]+)\s+out\s+of\s+([0-9]+)\s*$")
_DATE_RE = re.compile(r"^\s*([0-9]{1,2})/([0-9]{1,2})/([0-9]{4})\s*$")
_STATE_RE = re.compile(r"^[A-Z]{2}$")


class SunLifeDirectoryError(ValueError):
    """Expose static source errors without URLs, credentials, or provider rows."""


def require(condition, code):
    """Reject invalid source evidence before it can enter a candidate dataset."""
    if not condition:
        raise SunLifeDirectoryError(code)


@dataclass(frozen=True)
class SearchQuery:
    """One deterministic POST query slice against the Sun Life dentist finder."""

    plan_number: str
    from_state: str
    plan_state: str
    spec_code: str = SPEC_ALL
    max_limit: int = MAX_LIMIT

    def payload(self) -> dict[str, object]:
        """Build the exact JSON POST body expected by the finder endpoint."""
        return {
            "command": "findDentists",
            "fromAddressLine": "",
            "zipCode": "",
            "planNumber": self.plan_number,
            "specCode": self.spec_code,
            "language": "",
            "maxLimit": self.max_limit,
            "miles": 100,
            "searchType": "byname",
            "fromState": self.from_state,
            "lname": "",
            "fname": "",
            "fromCity": "",
            "facilityName": "",
            "planState": self.plan_state,
        }

    def key(self) -> str:
        """Return the stable SHA-256 cache key for this exact search slice."""
        return request_key(self.plan_number, self.from_state, self.plan_state, self.spec_code, self.max_limit)


@dataclass(frozen=True)
class SunLifeSearchPage:
    """Validated dentist search response with exact server cap diagnostics."""

    returned_count: int
    total_count: int
    rows: tuple[dict, ...]
    last_updated_iso: str | None
    is_capped: bool


def validate_query(query: SearchQuery) -> SearchQuery:
    """Verify a search slice targets a known commercial network and valid scope."""
    spec = NETWORK_BY_PLAN.get(query.plan_number)
    require(spec is not None, "sunlife_dental_plan_invalid")
    require(query.spec_code in ALLOWED_SPEC_CODES, "sunlife_dental_specialty_invalid")
    require(type(query.max_limit) is int and 1 <= query.max_limit <= MAX_LIMIT, "sunlife_dental_limit_invalid")
    if spec.plan_type == "PPO":
        require(
            query.from_state in PPO_JURISDICTIONS and query.plan_state == "",
            "sunlife_dental_ppo_scope_invalid",
        )
    else:
        allowed_plan_states = {f"{spec.plan_number}_{state}" for state in spec.plan_states}
        require(
            query.plan_state in allowed_plan_states
            and (query.from_state == "" or _STATE_RE.fullmatch(query.from_state) is not None),
            "sunlife_dental_dhmo_scope_invalid",
        )
    return query


def request_key(plan_number, from_state, plan_state, spec_code=SPEC_ALL, max_limit=MAX_LIMIT) -> str:
    """Compute a deterministic cache key for one POST request slice."""
    canonical = canonical_json([plan_number, from_state, plan_state, spec_code, max_limit])
    return hashlib.sha256(canonical.encode()).hexdigest()


def base_queries() -> tuple[SearchQuery, ...]:
    """Return all deterministic PPO state queries and DHMO plan-state queries."""
    queries = []
    for spec in PPO_NETWORK_SPECS:
        for state in PPO_JURISDICTIONS:
            queries.append(SearchQuery(spec.plan_number, state, "", SPEC_ALL, MAX_LIMIT))
    for spec in DHMO_NETWORK_SPECS:
        for state in spec.plan_states:
            queries.append(SearchQuery(spec.plan_number, "", f"{spec.plan_number}_{state}", SPEC_ALL, MAX_LIMIT))
    return tuple(queries)


def universe_digest(queries=None) -> str:
    """Compute an immutable SHA-256 digest over the configured query universe."""
    active_queries = base_queries() if queries is None else queries
    items = [
        [item.plan_number, item.from_state, item.plan_state, item.spec_code, item.max_limit] for item in active_queries
    ]
    return hashlib.sha256(canonical_json(items).encode()).hexdigest()


def parse_updated_date(raw_text) -> str | None:
    """Parse publisher MM/DD/YYYY updated date into ISO YYYY-MM-DD."""
    if raw_text is None:
        return None
    require(isinstance(raw_text, str), "sunlife_dental_updated_date_invalid")
    trimmed = raw_text.strip()
    if not trimmed:
        return None
    match = _DATE_RE.fullmatch(trimmed)
    require(match is not None, "sunlife_dental_updated_date_invalid")
    month, day, year = int(match.group(1)), int(match.group(2)), int(match.group(3))
    try:
        return date(year, month, day).isoformat()
    except ValueError as error:
        raise SunLifeDirectoryError("sunlife_dental_updated_date_invalid") from error


def _parse_record_count(raw_count) -> tuple[int, int]:
    require(isinstance(raw_count, str), "sunlife_dental_record_count_invalid")
    match = _RECORD_COUNT_RE.fullmatch(raw_count)
    require(match is not None, "sunlife_dental_record_count_invalid")
    return int(match.group(1)), int(match.group(2))


def parse_search_response(decoded, expected_plan_number: str) -> SunLifeSearchPage:
    """Validate one JSON response envelope and check server truncation caps."""
    require(isinstance(decoded, dict), "sunlife_dental_response_invalid")
    require(
        decoded.get("httpResponseCode") == 200 and decoded.get("responseCode") == 0,
        "sunlife_dental_response_status_invalid",
    )
    envelope_payload = decoded.get("payload")
    response = envelope_payload.get("response") if isinstance(envelope_payload, dict) else None
    require(isinstance(response, dict), "sunlife_dental_response_invalid")
    require(response.get("successCode") == "successful", "sunlife_dental_response_failed")
    returned_count, total_count = _parse_record_count(response.get("recordCount"))
    raw_rows = response.get("dentistDetailsList")
    if raw_rows is None:
        raw_rows = []
    require(isinstance(raw_rows, list), "sunlife_dental_rows_invalid")
    for entry in raw_rows:
        require(isinstance(entry, dict), "sunlife_dental_row_invalid")
        row_net = str(entry.get("networkNumber") or "").strip()
        if row_net:
            require(row_net == expected_plan_number, "sunlife_dental_row_network_mismatch")
    last_updated_iso = parse_updated_date(response.get("lastUpdatedDate"))
    is_capped = (
        total_count > SAFE_ROW_THRESHOLD
        or len(raw_rows) < total_count
        or returned_count < total_count
        or len(raw_rows) >= SERVER_HARD_ROW_CAP
    )
    return SunLifeSearchPage(
        returned_count=returned_count,
        total_count=total_count,
        rows=tuple(raw_rows),
        last_updated_iso=last_updated_iso,
        is_capped=is_capped,
    )
