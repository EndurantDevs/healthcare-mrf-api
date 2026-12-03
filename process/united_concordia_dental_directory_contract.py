# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities and bounded search contracts for United Concordia Dental."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from urllib.parse import urlencode

from process.vsp_directory_contract import canonical_json

ORG_NAME = "United Concordia Dental"
PREFIX = "united_concordia_dental_directory"
URN = "united-concordia-dental"
SOURCE_ID = "united-concordia-dental-directory"
ENTRY_ID = "united-concordia-dental-provider-directory"
ADAPTER_ID = "united-concordia-dental-directory-json-v1"
TRANSPORT = "united_concordia_dental_directory_json"
API_BASE = "https://api.hmhs.com/tp2fd2/v1/services"
ENDPOINT_SCOPE = API_BASE
CLIENT_HOST = "www.unitedconcordia.com"
ORIGIN_URL = "https://www.unitedconcordia.com"
REFERER_URL = "https://www.unitedconcordia.com/find-a-dentist/"
PUBLIC_KEY_HEADER = "x-hmhs-keyId"
PUBLIC_KEY_VALUE = "4d142bf7-563e-45a3-a688-d26bb78d6eec"
BACKEND_HEADER = "x-hmhs-test-backend"
BACKEND_VALUE = "tp2fd2.apps.ocbrlnxp01.ocp.highmark.com"
BRAND_ID = "UCD"
LOCALE = "en"
RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

PAGE_SIZE = 1000
MAX_PAGE_SIZE = 2000
MAX_RESPONSE_BYTES = 32 * 1024 * 1024
MAX_REQUESTS_DEFAULT = 250000
MIN_REQUEST_INTERVAL = 0.25
INITIAL_PROXY_CONCURRENCY = 24
MAX_PROXY_CONCURRENCY = 40
MAX_REQUESTS_PER_SECOND = 64.0
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0

SPECIALTY_BY_CODE = {
    "025": ("1223G0001X", "General Dentistry"),
    "032": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "033": ("1223E0200X", "Endodontics"),
    "034": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "036": ("1223P0221X", "Pediatric Dentistry"),
    "037": ("1223P0300X", "Periodontics"),
    "038": ("1223P0700X", "Prosthodontics"),
    "084": ("122300000X", "Dental Multi-Specialty Group"),
    "110": ("124Q00000X", "Dental Hygienist"),
}

JURISDICTIONS = (
    "AK",
    "AL",
    "AR",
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
    """Published United Concordia dental network selector."""

    network_key: str
    network_code: str
    org_id: str
    display_name: str
    aliases: tuple[str, ...] = ()


NETWORK_SPECS = (
    NetworkSpec("074", "074", "ucci-network-074", "United Concordia Advantage Plus", ("Advantage Plus",)),
    NetworkSpec(
        "898",
        "898",
        "ucci-network-898",
        "United Concordia Advantage Plus 2.0",
        ("Advantage Plus 2.0", "Advantage Plus"),
    ),
    NetworkSpec("999", "999", "ucci-network-999", "United Concordia Alcoa", ("Alcoa",)),
    NetworkSpec("094", "094", "ucci-network-094", "United Concordia Alliance", ("Alliance",)),
    NetworkSpec("8955", "895", "ucci-network-8955", "United Concordia Arconic Corp", ("Arconic Corp",)),
    NetworkSpec(
        "9803",
        "980",
        "ucci-network-9803",
        "United Concordia Armstrong World Industries",
        ("Armstrong World Industries",),
    ),
    NetworkSpec(
        "056",
        "056",
        "ucci-network-056",
        "United Concordia Automotive Network General Dentist",
        ("Automotive Network General Dentist",),
    ),
    NetworkSpec(
        "061",
        "061",
        "ucci-network-061",
        "United Concordia Automotive Network Specialist",
        ("Automotive Network Specialist",),
    ),
    NetworkSpec("8957", "895", "ucci-network-8957", "United Concordia CCPOA", ("CCPOA",)),
    NetworkSpec(
        "8982",
        "898",
        "ucci-network-8982",
        "United Concordia California Triple Access POS",
        ("California Triple Access POS",),
    ),
    NetworkSpec(
        "880",
        "880",
        "ucci-network-880",
        "United Concordia Comcast/NBC Universal",
        ("Comcast/NBC Universal",),
    ),
    NetworkSpec(
        "070",
        "070",
        "ucci-network-070",
        "United Concordia Advantage",
        ("Concordia Advantage",),
    ),
    NetworkSpec(
        "877",
        "877",
        "ucci-network-877",
        "United Concordia BRILLIANCE",
        ("Concordia BRILLIANCE",),
    ),
    NetworkSpec(
        "878",
        "878",
        "ucci-network-878",
        "United Concordia CAPTIVATE",
        ("Concordia CAPTIVATE",),
    ),
    NetworkSpec(
        "887",
        "887",
        "ucci-network-887",
        "United Concordia ELEVATE",
        ("Concordia ELEVATE",),
    ),
    NetworkSpec(
        "879",
        "879",
        "ucci-network-879",
        "United Concordia INSPIRE",
        ("Concordia INSPIRE",),
    ),
    NetworkSpec(
        "017",
        "017",
        "ucci-network-017",
        "United Concordia DHMO Concordia Plus General Dentist",
        ("DHMO Concordia Plus General Dentist", "United Concordia DHMO Plus"),
    ),
    NetworkSpec(
        "049",
        "049",
        "ucci-network-049",
        "United Concordia DHMO Concordia Plus Specialist",
        ("DHMO Concordia Plus Specialist", "United Concordia DHMO Plus"),
    ),
    NetworkSpec(
        "895",
        "895",
        "ucci-network-895",
        "United Concordia Elite Plus",
        ("Elite Plus", "United Concordia Elite Plus PPO"),
    ),
    NetworkSpec("893", "893", "ucci-network-893", "United Concordia Elite Prime", ("Elite Prime",)),
    NetworkSpec(
        "888",
        "888",
        "ucci-network-888",
        "United Concordia Federal Dental Program Network",
        ("Federal Dental Program Network", "FEDVIP"),
    ),
    NetworkSpec(
        "068",
        "068",
        "ucci-network-068",
        "United Concordia Highmark West Virginia",
        ("Highmark West Virginia",),
    ),
    NetworkSpec(
        "9802",
        "980",
        "ucci-network-9802",
        "United Concordia Howmet Aerospace",
        ("Howmet Aerospace",),
    ),
    NetworkSpec(
        "057",
        "057",
        "ucci-network-057",
        "United Concordia Keystone DHMO General Dentist",
        ("Keystone DHMO General Dentist", "United Concordia Keystone DHMO"),
    ),
    NetworkSpec(
        "060",
        "060",
        "ucci-network-060",
        "United Concordia Keystone DHMO Specialist",
        ("Keystone DHMO Specialist", "United Concordia Keystone DHMO"),
    ),
    NetworkSpec(
        "016",
        "016",
        "ucci-network-016",
        "United Concordia National Fee-For-Service",
        ("National Fee-For-Service",),
    ),
    NetworkSpec(
        "842",
        "842",
        "ucci-network-842",
        "United Concordia National Medicare Advantage Dental",
        ("National Medicare Advantage Dental",),
    ),
    NetworkSpec(
        "990",
        "990",
        "ucci-network-990",
        "United Concordia New Mexico UCD Preferred",
        ("New Mexico UCD Preferred",),
    ),
    NetworkSpec("045", "045", "ucci-network-045", "United Concordia PA Chip", ("PA Chip",)),
    NetworkSpec("8956", "895", "ucci-network-8956", "United Concordia PAISBOA HBT", ("PAISBOA HBT",)),
    NetworkSpec("027", "027", "ucci-network-027", "United Concordia ParNet Advantage", ("ParNet Advantage",)),
    NetworkSpec("091", "091", "ucci-network-091", "United Concordia Solstice NJ", ("Solstice NJ",)),
    NetworkSpec(
        "897",
        "897",
        "ucci-network-897",
        "United Concordia U G I Dental Network",
        ("U G I Dental Network",),
    ),
    NetworkSpec(
        "881",
        "881",
        "ucci-network-881",
        "United Concordia UFCW Tri-State Network",
        ("UFCW Tri-State Network",),
    ),
    NetworkSpec("8801", "880", "ucci-network-8801", "United Concordia Versant Network", ("Versant Network",)),
)

NETWORK_BY_KEY = {spec.network_key: spec for spec in NETWORK_SPECS}
_STATE_RE = re.compile(r"^[A-Z]{2}$")


class UnitedConcordiaDirectoryError(ValueError):
    """Expose static source errors without URLs, credentials, or provider rows."""


def require(condition, code):
    """Reject invalid source evidence before it can enter a candidate dataset."""
    if not condition:
        raise UnitedConcordiaDirectoryError(code)


@dataclass(frozen=True)
class CountyPageQuery:
    """One deterministic county page GET query against the United Concordia dentist finder."""

    network_key: str
    state: str
    county: str
    first: int = 1
    last: int = PAGE_SIZE

    def url(self) -> str:
        """Build the exact GET search URL for this county page."""
        params = urlencode(
            [
                ("latitude", "0"),
                ("longitude", "0"),
                ("brand", BRAND_ID),
                ("first", str(self.first)),
                ("last", str(self.last)),
                ("locale", LOCALE),
                ("networkKey", self.network_key),
                ("sort", "DEFAULT"),
                ("state", self.state),
                ("county", self.county),
            ]
        )
        return f"{ENDPOINT_SCOPE}/results?{params}"

    def key(self) -> str:
        """Return the stable SHA-256 cache key for this exact county page."""
        return page_request_key(self.network_key, self.state, self.county, self.first, self.last)


@dataclass(frozen=True)
class UnitedConcordiaSearchPage:
    """Validated dentist search page with exact match count."""

    match_count: int
    rows: tuple[dict, ...]


def validate_state(state: str) -> str:
    """Verify a state/jurisdiction code is a valid two-letter UCD jurisdiction."""
    require(isinstance(state, str) and _STATE_RE.fullmatch(state) is not None, "ucci_dental_state_invalid")
    return state


def validate_page_query(query: CountyPageQuery) -> CountyPageQuery:
    """Verify a county page targets a known network, valid state, county, and bounds."""
    require(query.network_key in NETWORK_BY_KEY, "ucci_dental_network_invalid")
    validate_state(query.state)
    require(isinstance(query.county, str) and 0 < len(query.county.strip()) <= 128, "ucci_dental_county_invalid")
    require(
        type(query.first) is int
        and type(query.last) is int
        and query.first >= 1
        and query.last >= query.first
        and (query.last - query.first + 1) <= MAX_PAGE_SIZE,
        "ucci_dental_page_bounds_invalid",
    )
    return query


def counties_request_key(state: str) -> str:
    """Compute a deterministic cache key for one state county-list request."""
    return hashlib.sha256(canonical_json(["counties", state]).encode()).hexdigest()


def page_request_key(network_key: str, state: str, county: str, first: int, last: int) -> str:
    """Compute a deterministic cache key for one county page request."""
    canonical = canonical_json(["results", network_key, state, county, first, last])
    return hashlib.sha256(canonical.encode()).hexdigest()


def universe_digest(networks: tuple[str, ...] | None = None, jurisdictions: tuple[str, ...] | None = None) -> str:
    """Compute an immutable SHA-256 digest over the configured network and jurisdiction universe."""
    active_networks = tuple(spec.network_key for spec in NETWORK_SPECS) if networks is None else tuple(networks)
    active_states = JURISDICTIONS if jurisdictions is None else tuple(jurisdictions)
    return hashlib.sha256(canonical_json([list(active_networks), list(active_states), PAGE_SIZE]).encode()).hexdigest()


def parse_counties_response(decoded) -> tuple[str, ...]:
    """Validate one state county-list response and drop empty sentinel values."""
    require(isinstance(decoded, list), "ucci_dental_counties_invalid")
    seen_counties: set[str] = set()
    counties = []
    for item in decoded:
        require(isinstance(item, str), "ucci_dental_county_invalid")
        cleaned = item.strip()
        if cleaned and cleaned not in seen_counties:
            seen_counties.add(cleaned)
            counties.append(cleaned)
    return tuple(sorted(counties))


def parse_search_response(decoded) -> UnitedConcordiaSearchPage:
    """Validate one county page JSON response envelope."""
    require(isinstance(decoded, dict), "ucci_dental_response_invalid")
    raw_count = decoded.get("matchCount")
    require(type(raw_count) is int and raw_count >= 0, "ucci_dental_match_count_invalid")
    raw_rows = decoded.get("matches")
    if raw_rows is None:
        raw_rows = []
    require(isinstance(raw_rows, list), "ucci_dental_rows_invalid")
    for entry in raw_rows:
        require(isinstance(entry, dict), "ucci_dental_row_invalid")
    return UnitedConcordiaSearchPage(match_count=raw_count, rows=tuple(raw_rows))
