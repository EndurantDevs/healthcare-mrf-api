# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, multi-network catalog, URL builders, and parsers for Zelis."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from urllib.parse import quote, urlsplit

OWNER_ID = "zelis"
SOURCE_ID = "zelis-directory"
ENTRY_ID = "zelis-provider-directory"
ORG_NAME = "Zelis"
PREFIX = "zelis_directory"
URN = "zelis"
ADAPTER_ID = "zelis-directory-json-v1"
TRANSPORT = "zelis_directory_json"
COVERAGE_MODE = "first_party_zelis_all_networks_adaptive_partitions"

PUBLISHER_HOST = "providerdirectoryapi.ns.zelis.com"
ENDPOINT_SCOPE = f"https://{PUBLISHER_HOST}"
ALLOWED_HOSTS = frozenset({PUBLISHER_HOST})
ORIGIN_URL = "https://www.myzelis.com"
REFERER_URL = f"{ORIGIN_URL}/"
BROWSER_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)
ACCEPT_HEADER = "application/json, text/plain, */*"

PAYER_ORG_ID = "zelis-payer"
PAYER_ORG_NAME = "Zelis"

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

EMPTY_PARAM = "X"
ZERO_MILEAGE = "0"
RESULT_CAP_THRESHOLD = 200
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_TEXT_LENGTH = 4096
REQUEST_TIMEOUT_SECONDS = 60.0
INITIAL_PROXY_CONCURRENCY = 25
MAX_PROXY_CONCURRENCY = 50
MAX_REQUESTS_PER_SECOND = 100.0
PROXY_RATE_PER_SLOT = 2.0
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0
MAX_ORIGIN_REQUESTS = 500_000

MEDICAL_SEARCH_KINDS = ("physician", "facility", "hospital")
DENTAL_SEARCH_KINDS = ("dentist",)
ALL_SEARCH_KINDS = (*MEDICAL_SEARCH_KINDS, *DENTAL_SEARCH_KINDS)

# Note the verified upstream spelling typo "faciltitysearch" for facilities.
SEARCH_ENDPOINT_BY_KIND = {
    "physician": "/api/directory/providersearch/location",
    "facility": "/api/directory/faciltitysearch/location",
    "hospital": "/api/directory/hospitalsearch/location",
    "dentist": "/api/directory/dentistsearch/location",
}
SPECIALTY_ENDPOINT_BY_KIND = {
    "physician": "/api/directory/getproviderspecialties",
    "facility": "/api/directory/getfacilitytypes",
    "hospital": "/api/directory/gethospitaltypes",
    "dentist": "/api/directory/getdentistspecialties",
}

_STATE_CODE_RE = re.compile(r"^[A-Z]{2}$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")


class ZelisDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider data."""


class ZelisProxyDeferredError(ZelisDirectoryError):
    """Signal that the selected proxy was deferred and the request should rotate."""


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise ZelisDirectoryError(code)


@dataclass(frozen=True)
class ZelisNetworkSpec:
    """Verified public Zelis network catalog entry."""

    slug: str
    network_id: int
    system_id: int
    kind: str
    network_org_id: str
    display_name: str

    @property
    def search_kinds(self) -> tuple[str, ...]:
        """Return the search endpoint kinds applicable to this network."""
        return DENTAL_SEARCH_KINDS if self.kind == "dental" else MEDICAL_SEARCH_KINDS


NETWORK_SPECS: tuple[ZelisNetworkSpec, ...] = (
    ZelisNetworkSpec(
        slug="4most-medical",
        network_id=1,
        system_id=8,
        kind="medical",
        network_org_id="zelis-network-4most-medical",
        display_name="Zelis 4MOST Medical Primary",
    ),
    ZelisNetworkSpec(
        slug="4most-dental",
        network_id=3,
        system_id=8,
        kind="dental",
        network_org_id="zelis-network-4most-dental",
        display_name="Zelis 4MOST Dental Primary",
    ),
    ZelisNetworkSpec(
        slug="4most-workcomp",
        network_id=5,
        system_id=8,
        kind="medical",
        network_org_id="zelis-network-4most-workcomp",
        display_name="Zelis 4MOST Workers Compensation",
    ),
    ZelisNetworkSpec(
        slug="hfn-20-ppo",
        network_id=3006,
        system_id=8,
        kind="medical",
        network_org_id="zelis-network-hfn-20-ppo",
        display_name="Zelis HFN 20 PPO",
    ),
    ZelisNetworkSpec(
        slug="hfn-platinum-ppo",
        network_id=3009,
        system_id=8,
        kind="medical",
        network_org_id="zelis-network-hfn-platinum-ppo",
        display_name="Zelis HFN Platinum PPO",
    ),
    ZelisNetworkSpec(
        slug="hfn-chc-work",
        network_id=3005,
        system_id=8,
        kind="medical",
        network_org_id="zelis-network-hfn-chc-work",
        display_name="Zelis HFN CHC Work",
    ),
    ZelisNetworkSpec(
        slug="hfn20-chc-elite",
        network_id=3011,
        system_id=8,
        kind="medical",
        network_org_id="zelis-network-hfn20-chc-elite",
        display_name="Zelis HFN20 CHC Elite",
    ),
    ZelisNetworkSpec(
        slug="hfn20-chc-premier",
        network_id=3012,
        system_id=8,
        kind="medical",
        network_org_id="zelis-network-hfn20-chc-premier",
        display_name="Zelis HFN20 CHC Premier",
    ),
    ZelisNetworkSpec(
        slug="hfn-id-ppo",
        network_id=3013,
        system_id=8,
        kind="medical",
        network_org_id="zelis-network-hfn-id-ppo",
        display_name="Zelis HFN ID PPO",
    ),
    ZelisNetworkSpec(
        slug="ppoplus",
        network_id=3007,
        system_id=8,
        kind="medical",
        network_org_id="zelis-network-ppoplus",
        display_name="Zelis PPOPlus",
    ),
    ZelisNetworkSpec(
        slug="maverest-dental",
        network_id=6,
        system_id=10,
        kind="dental",
        network_org_id="zelis-network-maverest-dental",
        display_name="Zelis Maverest Dental",
    ),
    ZelisNetworkSpec(
        slug="qualident-dental",
        network_id=11,
        system_id=13,
        kind="dental",
        network_org_id="zelis-network-qualident-dental",
        display_name="Zelis Qualident Dental",
    ),
)

NETWORK_SPECS_BY_SLUG: dict[str, ZelisNetworkSpec] = {spec.slug: spec for spec in NETWORK_SPECS}


def network_spec_for_slug(slug: str) -> ZelisNetworkSpec:
    """Resolve a validated Zelis network specification by slug."""
    spec = NETWORK_SPECS_BY_SLUG.get(slug)
    require(spec is not None, "zelis_directory_network_slug_invalid")
    assert spec is not None
    return spec


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting approved Zelis hosts."""
    require(type(raw_url) is str and bool(raw_url), "zelis_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "zelis_directory_url_invalid",
    )
    return raw_url


def _encode_path_param(raw_param: str) -> str:
    cleaned = _CONTROL_CHARS_RE.sub(" ", str(raw_param or "")).strip()
    if not cleaned or cleaned == EMPTY_PARAM:
        return EMPTY_PARAM
    return quote(cleaned, safe="")


def build_states_url() -> str:
    """Build the verified Zelis state catalog URL."""
    return validated_url(f"{ENDPOINT_SCOPE}/api/state/GetStateShortName/")


def build_counties_url(state_id: int) -> str:
    """Build the verified Zelis counties catalog URL for one stateID."""
    require(type(state_id) is int and state_id > 0, "zelis_directory_state_id_invalid")
    return validated_url(f"{ENDPOINT_SCOPE}/api/state/GetCounties/{state_id}")


def build_network_info_url(network_spec: ZelisNetworkSpec) -> str:
    """Build the verified Zelis network metadata URL."""
    return validated_url(
        f"{ENDPOINT_SCOPE}/api/directory/getnetworkinfo/{network_spec.network_id}/{network_spec.system_id}"
    )


def build_specialties_url(network_spec: ZelisNetworkSpec, search_kind: str) -> str:
    """Build the verified Zelis specialty or facility/hospital type lookup URL."""
    endpoint = SPECIALTY_ENDPOINT_BY_KIND.get(search_kind)
    require(endpoint is not None and search_kind in network_spec.search_kinds, "zelis_directory_search_kind_invalid")
    return validated_url(f"{ENDPOINT_SCOPE}{endpoint}/{network_spec.network_id}/{network_spec.system_id}")


def build_search_url(
    network_spec: ZelisNetworkSpec,
    search_kind: str,
    state_code: str,
    *,
    county: str = "",
    name_prefix: str = "",
    specialty: str = "",
) -> str:
    """Build a Zelis location search URL with literal X placeholders and 0 mileage."""
    endpoint = SEARCH_ENDPOINT_BY_KIND.get(search_kind)
    require(endpoint is not None and search_kind in network_spec.search_kinds, "zelis_directory_search_kind_invalid")
    normalized_state = str(state_code or "").strip().upper()
    require(_STATE_CODE_RE.fullmatch(normalized_state) is not None, "zelis_directory_state_code_invalid")
    county_seg = _encode_path_param(county)
    prefix_seg = _encode_path_param(name_prefix)
    specialty_seg = _encode_path_param(specialty)
    full_url = (
        f"{ENDPOINT_SCOPE}{endpoint}/{network_spec.network_id}/{network_spec.system_id}/"
        f"{normalized_state}/{county_seg}/{EMPTY_PARAM}/{EMPTY_PARAM}/"
        f"{prefix_seg}/{EMPTY_PARAM}/{specialty_seg}/{EMPTY_PARAM}/{ZERO_MILEAGE}"
    )
    return validated_url(full_url)


def zelis_request_headers() -> dict[str, str]:
    """Return the required browser and origin headers for Zelis API requests."""
    return {
        "User-Agent": BROWSER_USER_AGENT,
        "Origin": ORIGIN_URL,
        "Referer": REFERER_URL,
        "Accept": ACCEPT_HEADER,
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate",
    }


def _reject_nonfinite(token: str) -> None:
    raise ZelisDirectoryError(f"zelis_directory_nonfinite_json:{token}")


def decode_json_bytes(raw_bytes: bytes) -> object:
    """Decode bounded UTF-8 JSON while rejecting NaN/Infinity tokens."""
    require(type(raw_bytes) is bytes and 0 < len(raw_bytes) <= MAX_RESPONSE_BYTES, "zelis_directory_response_empty")
    try:
        return json.loads(raw_bytes.decode("utf-8"), parse_constant=_reject_nonfinite)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ZelisDirectoryError("zelis_directory_response_not_json") from error


def clean_text_value(raw_field: object) -> str:
    """Trim trailing spaces and normalize control characters on optional Zelis fields."""
    if raw_field is None:
        return ""
    if type(raw_field) is bool:
        return "Y" if raw_field else "N"
    if isinstance(raw_field, (int, float)):
        return str(raw_field).strip()
    require(type(raw_field) is str and len(raw_field) <= MAX_TEXT_LENGTH, "zelis_directory_text_invalid")
    cleaned = _CONTROL_CHARS_RE.sub(" ", raw_field).strip()
    return " ".join(cleaned.split())


def _lower_key_map(entry_by_field: dict[str, object]) -> dict[str, object]:
    return {str(key).lower(): field_val for key, field_val in entry_by_field.items()}


def _pick_field_text(lower_by_field: dict[str, object], *candidate_keys: str) -> str:
    for key in candidate_keys:
        if key in lower_by_field and lower_by_field[key] is not None:
            text_val = clean_text_value(lower_by_field[key])
            if text_val:
                return text_val
    return ""


def normalize_postal_code(raw_postal: str) -> str:
    """Normalize US 5-digit or ZIP+4 postal strings cleanly."""
    digits = re.sub(r"\D", "", raw_postal or "")
    if len(digits) >= 9:
        return f"{digits[:5]}-{digits[5:9]}"
    if len(digits) >= 5:
        return digits[:5]
    return digits


def format_phone(raw_phone: str) -> str:
    """Format a 10-digit US telephone number while preserving non-standard strings."""
    digits = re.sub(r"\D", "", raw_phone or "")
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:10]}"
    return (raw_phone or "").strip()


def parse_coordinate(raw_coord: str, *, min_val: float, max_val: float) -> float | None:
    """Parse a finite non-zero geographic coordinate within valid bounds."""
    if not raw_coord:
        return None
    try:
        numeric = float(raw_coord)
    except ValueError:
        return None
    if numeric == 0.0 or not (min_val <= numeric <= max_val):
        return None
    return round(numeric, 6)


@dataclass(frozen=True)
class ZelisState:
    """Validated US state or jurisdiction from GetStateShortName."""

    state_id: int
    state_code: str


@dataclass(frozen=True)
class ZelisProviderEntry:
    """Validated trimmed row returned by any Zelis provider/facility/hospital/dentist search."""

    provider_name: str
    first_name: str
    last_name: str
    address: str
    city: str
    state: str
    zip_code: str
    phone: str
    provider_type: str
    gender: str
    languages: str
    accept_new_patients: str
    telemedicine: str
    license_number: str
    certifications: str
    group_affiliations: str
    hospital_affiliations: str
    county: str
    latitude: str
    longitude: str
    email: str

    def to_storage_dict(self) -> dict[str, str]:
        """Serialize trimmed row fields to a stable dictionary for SQLite storage."""
        return {
            "providername": self.provider_name,
            "providerfirstname": self.first_name,
            "providerlastname": self.last_name,
            "provideraddress": self.address,
            "providercity": self.city,
            "providerstate": self.state,
            "providerzip": self.zip_code,
            "providerphone": self.phone,
            "providertype": self.provider_type,
            "providergender": self.gender,
            "providerlanguages": self.languages,
            "provideracceptnewpatients": self.accept_new_patients,
            "providertelemedicine": self.telemedicine,
            "providerlicensenumber": self.license_number,
            "providercertifications": self.certifications,
            "providergroupaffilications": self.group_affiliations,
            "providerhospitalaffilications": self.hospital_affiliations,
            "providercounty": self.county,
            "providerlatitude": self.latitude,
            "providerlongitude": self.longitude,
            "provideremail": self.email,
        }


def _parse_positive_state_id(raw_id: object) -> int:
    if type(raw_id) is int:
        state_id = raw_id
    elif type(raw_id) is str:
        cleaned = raw_id.strip()
        require(cleaned.isascii() and cleaned.isdigit(), "zelis_directory_state_id_invalid")
        state_id = int(cleaned)
    else:
        raise ZelisDirectoryError("zelis_directory_state_id_invalid")
    require(state_id > 0, "zelis_directory_state_id_invalid")
    return state_id


def parse_states_response(raw_bytes: bytes) -> tuple[ZelisState, ...]:
    """Parse GetStateShortName JSON into deduplicated sorted ZelisState entries."""
    decoded = decode_json_bytes(raw_bytes)
    require(type(decoded) is list and len(decoded) > 0, "zelis_directory_states_empty")
    states_by_code: dict[str, ZelisState] = {}
    code_by_state_id: dict[int, str] = {}
    for raw_entry in decoded:
        require(type(raw_entry) is dict, "zelis_directory_state_entry_invalid")
        lower_by_field = _lower_key_map(raw_entry)
        raw_id = lower_by_field.get("stateid")
        code = _pick_field_text(lower_by_field, "states", "state", "statecode").upper()
        if not code or _STATE_CODE_RE.fullmatch(code) is None:
            continue
        state_id = _parse_positive_state_id(raw_id)
        existing_code = code_by_state_id.get(state_id)
        require(existing_code is None or existing_code == code, "zelis_directory_state_id_conflict")
        existing_state = states_by_code.get(code)
        require(existing_state is None or existing_state.state_id == state_id, "zelis_directory_state_id_conflict")
        if existing_state is None:
            states_by_code[code] = ZelisState(state_id=state_id, state_code=code)
            code_by_state_id[state_id] = code
    require(bool(states_by_code), "zelis_directory_states_empty")
    return tuple(states_by_code[code] for code in sorted(states_by_code))


def _extract_county_name(raw_entry: object) -> str:
    if type(raw_entry) is str:
        return clean_text_value(raw_entry)
    require(type(raw_entry) is dict, "zelis_directory_county_entry_invalid")
    lower_by_field = _lower_key_map(raw_entry)
    named = _pick_field_text(lower_by_field, "county", "counties", "countyname", "name")
    if named:
        return named
    for field_val in raw_entry.values():
        if type(field_val) is str and field_val.strip():
            return clean_text_value(field_val)
    return ""


def parse_counties_response(raw_bytes: bytes) -> tuple[str, ...]:
    """Parse GetCounties/{stateID} JSON into deduplicated sorted county names."""
    decoded = decode_json_bytes(raw_bytes)
    if decoded is None:
        return ()
    require(type(decoded) is list, "zelis_directory_counties_invalid")
    counties_by_key: dict[str, str] = {}
    for raw_entry in decoded:
        county_name = _extract_county_name(raw_entry)
        if county_name:
            counties_by_key.setdefault(county_name.casefold(), county_name)
    return tuple(sorted(counties_by_key.values(), key=str.casefold))


def parse_provider_entry(raw_entry: object) -> ZelisProviderEntry:
    """Parse and trim one Zelis provider, facility, hospital, or dentist JSON object."""
    require(type(raw_entry) is dict, "zelis_directory_provider_entry_invalid")
    lower_by_field = _lower_key_map(raw_entry)
    return ZelisProviderEntry(
        provider_name=_pick_field_text(lower_by_field, "providername"),
        first_name=_pick_field_text(lower_by_field, "providerfirstname"),
        last_name=_pick_field_text(lower_by_field, "providerlastname"),
        address=_pick_field_text(lower_by_field, "provideraddress"),
        city=_pick_field_text(lower_by_field, "providercity"),
        state=_pick_field_text(lower_by_field, "providerstate").upper(),
        zip_code=normalize_postal_code(_pick_field_text(lower_by_field, "providerzip")),
        phone=format_phone(_pick_field_text(lower_by_field, "providerphone")),
        provider_type=_pick_field_text(lower_by_field, "providertype"),
        gender=_pick_field_text(lower_by_field, "providergender"),
        languages=_pick_field_text(lower_by_field, "providerlanguages"),
        accept_new_patients=_pick_field_text(lower_by_field, "provideracceptnewpatients"),
        telemedicine=_pick_field_text(lower_by_field, "providertelemedicine"),
        license_number=_pick_field_text(lower_by_field, "providerlicensenumber"),
        certifications=_pick_field_text(lower_by_field, "providercertifications"),
        group_affiliations=_pick_field_text(lower_by_field, "providergroupaffilications", "providergroupaffiliations"),
        hospital_affiliations=_pick_field_text(
            lower_by_field, "providerhospitalaffilications", "providerhospitalaffiliations"
        ),
        county=_pick_field_text(lower_by_field, "providercounty"),
        latitude=_pick_field_text(lower_by_field, "providerlatitude"),
        longitude=_pick_field_text(lower_by_field, "providerlongitude"),
        email=_pick_field_text(lower_by_field, "provideremail"),
    )


def parse_search_response(raw_bytes: bytes) -> list[ZelisProviderEntry]:
    """Parse a Zelis search endpoint JSON array into trimmed ZelisProviderEntry rows."""
    decoded = decode_json_bytes(raw_bytes)
    if decoded is None:
        return []
    require(type(decoded) is list, "zelis_directory_search_response_invalid")
    return [parse_provider_entry(raw_entry) for raw_entry in decoded]
