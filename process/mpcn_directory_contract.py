# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, multi-network bounds, and parsers for Mississippi Physicians Care Network."""

from __future__ import annotations

import html
import json
import re
from dataclasses import dataclass
from html.parser import HTMLParser
from typing import Any
from urllib.parse import unquote_plus, urljoin, urlsplit

OWNER_ID = "mpcn"
SOURCE_ID = "mpcn-directory"
ENTRY_ID = "mpcn-provider-directory"
ORG_NAME = "Mississippi Physicians Care Network (MPCN)"
PREFIX = "mpcn_directory"
URN = "mpcn"
ADAPTER_ID = "mpcn-directory-v1"
TRANSPORT = "mpcn_directory_http"
COVERAGE_MODE = "first_party_regional_medical_multi_network_directory"

MPCN_HOST = "mpcn-ms.com"
HPN_HOST = "www.firstchoicempcnhpn.com"
ENDPOINT_SCOPE = f"https://{MPCN_HOST}"
HPN_ORIGIN = f"https://{HPN_HOST}"
ALLOWED_HOSTS = frozenset({MPCN_HOST, HPN_HOST})
PAYER_ORG_ID = "mpcn-payer"
PAYER_ORG_NAME = ORG_NAME
REQUIRES_PROXY = False

MPCN_PROVIDERS_URL = f"{ENDPOINT_SCOPE}/mpcn.php"
HPN_PHYSICIAN_INDEX_URL = f"{HPN_ORIGIN}/physician.asp?db=fcub&t=sp"
HPN_PHYSICIAN_SEARCH_URL = f"{HPN_ORIGIN}/physician.asp?db=fcub&t=sp&complete=true"
HPN_HOSPITAL_INDEX_URL = f"{HPN_ORIGIN}/hospital.asp?db=fcub&t=ci"
HPN_OTHER_INDEX_URL = f"{HPN_ORIGIN}/other.asp"
HPN_OTHER_SEARCH_URL = f"{HPN_ORIGIN}/other.asp?t=ci&complete=true"
HPN_ALL_OPTION_SENTINEL = "-- All --"

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

NETWORK_FULL_ID = "mpcn-full-network"
NETWORK_ANCILLARY_ID = "mpcn-practitioner-ancillary-network"
NETWORK_HPN_ID = "mpcn-first-choice-hpn-network"


@dataclass(frozen=True)
class MpcnNetworkSpec:
    """Published Plan-Net Network definition under the MPCN payer organization."""

    network_org_id: str
    code_identifier: str
    display_name: str


NETWORK_SPECS = (
    MpcnNetworkSpec(
        network_org_id=NETWORK_FULL_ID,
        code_identifier="MPCN_FULL",
        display_name="Full MPCN Network",
    ),
    MpcnNetworkSpec(
        network_org_id=NETWORK_ANCILLARY_ID,
        code_identifier="MPCN_ANCILLARY",
        display_name="MPCN Practitioner/Ancillary ONLY Network",
    ),
    MpcnNetworkSpec(
        network_org_id=NETWORK_HPN_ID,
        code_identifier="MPCN_HPN",
        display_name="First Choice High Performance Network (HPN)",
    ),
)
NETWORK_SPECS_BY_ID = {spec.network_org_id: spec for spec in NETWORK_SPECS}


@dataclass(frozen=True)
class MpcnJsonSliceSpec:
    """Query definition for one direct JSON roster endpoint on mpcn-ms.com."""

    slice_name: str
    network_param: int
    search_type: int
    network_org_id: str


MPCN_JSON_SLICES = (
    MpcnJsonSliceSpec("full_practitioners", 0, 0, NETWORK_FULL_ID),
    MpcnJsonSliceSpec("full_facilities", 0, 2, NETWORK_FULL_ID),
    MpcnJsonSliceSpec("ancillary_practitioners", 1, 0, NETWORK_ANCILLARY_ID),
    MpcnJsonSliceSpec("ancillary_facilities", 1, 2, NETWORK_ANCILLARY_ID),
)

USER_AGENT = "Mozilla/5.0 (compatible; HealthPortaProviderDirectory/1.0)"
MPCN_REQUEST_TIMEOUT_SECONDS = 180
HPN_REQUEST_TIMEOUT_SECONDS = 90
HPN_MAX_CONCURRENCY = 8
MAX_MPCN_RESPONSE_BYTES = 128 * 1024 * 1024
MAX_HPN_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_FETCH_ATTEMPTS = 3
MAX_TEXT_LENGTH = 4096
MIN_MPCN_FULL_PRACTITIONERS = 1000
MIN_MPCN_FULL_FACILITIES = 100
MIN_HPN_ENTRIES = 100

_STATE_RE = re.compile(r"^[A-Z]{2}$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_TR_RE = re.compile(r"<tr\b[^>]*>(.*?)</tr>", re.I | re.S)
_TD_RE = re.compile(r"<td\b[^>]*>(.*?)</td>", re.I | re.S)
_BOLD_NAME_RE = re.compile(r"<font\s+size=\+1>\s*<b>(.*?)</b>\s*</font>", re.I | re.S)
_DIRECTIONS_HREF_RE = re.compile(r"href\s*=\s*(['\"])(directions\.asp\?[^'\"]+)\1", re.I)
_DIRECTIONS_PARAM_RE = re.compile(r"(?:^|&)(adr|street|city|state|zip|nam)=", re.I)
_PHONE_BOLD_RE = re.compile(r"Ph:\s*<b>(.*?)</b>", re.I | re.S)
_HOSPITAL_LINK_RE = re.compile(r"href\s*=\s*['\"](hospital\.asp\?[^'\"]*complete=true[^'\"]*)['\"]", re.I)
_HPN_NO_RECORDS_RE = re.compile(
    r"\bno\s+(?:providers?|physicians?|hospitals?|records?|results?)\s+(?:were\s+|was\s+)?found\b",
    re.I,
)
_BR_SPLIT_RE = re.compile(r"<br\s*/?>", re.I)
_TAG_RE = re.compile(r"<[^>]+>")


class MpcnDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider data."""


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise MpcnDirectoryError(code)


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting approved MPCN and HPN hosts."""
    require(type(raw_url) is str and bool(raw_url), "mpcn_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "mpcn_directory_url_invalid",
    )
    return raw_url


def mpcn_providers_url(network_param: int, search_type: int) -> str:
    """Construct the validated full-roster query URL for one MPCN JSON slice."""
    query = (
        f"action=providers&Location=&targetRadius=1000&specialtyId=0"
        f"&searchName=&network={network_param}&searchType={search_type}"
    )
    return validated_url(f"{MPCN_PROVIDERS_URL}?{query}", allowed_hosts=frozenset({MPCN_HOST}))


def clean_string(raw_text: str | None) -> str:
    """Normalize control characters and whitespace in a bounded optional string."""
    if raw_text is None:
        return ""
    require(type(raw_text) is str and len(raw_text) <= MAX_TEXT_LENGTH, "mpcn_directory_text_invalid")
    normalized = html.unescape(raw_text).replace("\xa0", " ")
    cleaned = _CONTROL_CHARS_RE.sub(" ", normalized).strip()
    return " ".join(cleaned.split())


def clean_text_field(entry_by_field: dict[str, object], field_name: str) -> str:
    """Validate and trim a bounded optional string field on an MPCN JSON object."""
    raw_field = entry_by_field.get(field_name)
    if raw_field is None:
        return ""
    require(type(raw_field) is str and len(raw_field) <= MAX_TEXT_LENGTH, "mpcn_directory_text_invalid")
    cleaned = _CONTROL_CHARS_RE.sub(" ", raw_field.replace("\xa0", " ")).strip()
    return " ".join(cleaned.split())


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


def _normalize_state_code(raw_state: str) -> str:
    state_code = raw_state.strip().upper()
    if not state_code:
        return ""
    require(_STATE_RE.fullmatch(state_code) is not None, "mpcn_directory_state_invalid")
    return state_code


@dataclass(frozen=True)
class MpcnDirectoryEntry:
    """Validated provider or facility listing from either mpcn-ms.com or firstchoicempcnhpn.com."""

    network_org_id: str
    origin_channel: str
    search_kind: str
    upstream_id: str
    reference_name: str
    raw_display_name: str
    medical_group: str
    address: str
    city: str
    state: str
    postal_code: str
    is_malformed_postal: bool
    phone: str
    specialties: tuple[str, ...]
    prac_category: str


@dataclass(frozen=True)
class MpcnParsedSnapshot:
    """Validated multi-network MPCN + HPN snapshot ready for NPI resolution and M5 staging."""

    entries: tuple[MpcnDirectoryEntry, ...]
    counts_by_slice: dict[str, int]
    distinct_states: tuple[str, ...]
    malformed_postal_count: int


def _reject_nonfinite(token: str) -> None:
    raise MpcnDirectoryError(f"mpcn_directory_nonfinite_json:{token}")


def _clean_upstream_id(entry_by_field: dict[str, object]) -> str:
    raw_id = entry_by_field.get("id")
    if type(raw_id) is int:
        return str(raw_id)
    if type(raw_id) is str and raw_id.strip():
        return raw_id.strip()
    raise MpcnDirectoryError("mpcn_directory_entry_id_invalid")


def _dedupe_specialties(candidates: list[str]) -> tuple[str, ...]:
    ordered_specialties: list[str] = []
    seen_keys: set[str] = set()
    for candidate in candidates:
        cleaned = clean_string(candidate)
        if not cleaned:
            continue
        upper_key = cleaned.upper()
        if upper_key not in seen_keys:
            seen_keys.add(upper_key)
            ordered_specialties.append(cleaned)
    return tuple(ordered_specialties)


def _parse_mpcn_json_entry(
    raw_entry: object,
    *,
    network_org_id: str,
    search_kind: str,
) -> MpcnDirectoryEntry:
    require(type(raw_entry) is dict, "mpcn_directory_entry_invalid")
    upstream_id = _clean_upstream_id(raw_entry)
    reference_name = clean_text_field(raw_entry, "reference")
    require(bool(reference_name), "mpcn_directory_reference_missing")
    postal_code, is_malformed_postal = normalize_postal_code(clean_text_field(raw_entry, "zip"))
    state_code = _normalize_state_code(clean_text_field(raw_entry, "state"))
    specialties = _dedupe_specialties(
        [clean_text_field(raw_entry, "specialtyId"), clean_text_field(raw_entry, "specialtyId2")]
    )
    return MpcnDirectoryEntry(
        network_org_id=network_org_id,
        origin_channel="mpcn_json",
        search_kind=search_kind,
        upstream_id=upstream_id,
        reference_name=reference_name,
        raw_display_name=reference_name,
        medical_group=clean_text_field(raw_entry, "medicalGroup"),
        address=clean_text_field(raw_entry, "address"),
        city=clean_text_field(raw_entry, "city"),
        state=state_code,
        postal_code=postal_code,
        is_malformed_postal=is_malformed_postal,
        phone=format_phone(clean_text_field(raw_entry, "phone")),
        specialties=specialties,
        prac_category=clean_text_field(raw_entry, "pracCategory"),
    )


def parse_mpcn_json_slice(
    raw_bytes: bytes,
    *,
    network_org_id: str,
    search_type: int,
) -> tuple[MpcnDirectoryEntry, ...]:
    """Validate one mpcn-ms.com JSON roster array into normalized contract entries."""
    require(network_org_id in NETWORK_SPECS_BY_ID, "mpcn_directory_network_invalid")
    require(search_type in {0, 2}, "mpcn_directory_search_type_invalid")
    require(
        type(raw_bytes) is bytes and 0 < len(raw_bytes) <= MAX_MPCN_RESPONSE_BYTES,
        "mpcn_directory_response_empty",
    )
    try:
        decoded_text = raw_bytes.decode("utf-8")
        parsed_entries = json.loads(decoded_text, parse_constant=_reject_nonfinite)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise MpcnDirectoryError("mpcn_directory_response_not_json") from error
    require(type(parsed_entries) is list and len(parsed_entries) > 0, "mpcn_directory_response_empty")

    search_kind = "facility" if search_type == 2 else "practitioner"
    return tuple(
        _parse_mpcn_json_entry(raw_entry, network_org_id=network_org_id, search_kind=search_kind)
        for raw_entry in parsed_entries
    )


class _HpnSelectParser(HTMLParser):
    """Extract ordered option strings from a named HTML select element."""

    def __init__(self, wanted_select_name: str):
        super().__init__()
        self._wanted = wanted_select_name.lower()
        self._is_in_select = False
        self._is_in_option = False
        self._option_attr_val: str | None = None
        self._option_parts: list[str] = []
        self.options: list[str] = []

    def _commit_option(self) -> None:
        if not self._is_in_option:
            return
        chosen = self._option_attr_val if self._option_attr_val is not None else "".join(self._option_parts)
        cleaned = clean_string(chosen)
        if cleaned and cleaned.lower() != HPN_ALL_OPTION_SENTINEL.lower():
            self.options.append(cleaned)
        self._is_in_option = False
        self._option_attr_val = None
        self._option_parts = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Track entry into the target select dropdown and its option elements."""
        tag_lower = tag.lower()
        attrs_by_name = {name.lower(): attr_val for name, attr_val in attrs}
        if tag_lower == "select":
            self._commit_option()
            self._is_in_select = (attrs_by_name.get("name") or "").strip().lower() == self._wanted
        elif tag_lower == "option" and self._is_in_select:
            self._commit_option()
            self._is_in_option = True
            self._option_attr_val = attrs_by_name.get("value")
            self._option_parts = []
        elif tag_lower == "optgroup" and self._is_in_select:
            self._commit_option()

    def handle_data(self, chunk: str) -> None:
        """Accumulate text content inside an active option element."""
        if self._is_in_option:
            self._option_parts.append(chunk)

    def handle_endtag(self, tag: str) -> None:
        """Commit non-sentinel option text when closing an option or select tag."""
        tag_lower = tag.lower()
        if tag_lower in {"option", "optgroup"}:
            self._commit_option()
        elif tag_lower == "select":
            self._commit_option()
            self._is_in_select = False


def parse_hpn_select_options(raw_html: str, select_name: str) -> tuple[str, ...]:
    """Parse deduplicated non-sentinel option values from an HPN HTML select dropdown."""
    require(type(raw_html) is str and bool(raw_html), "mpcn_directory_hpn_html_empty")
    parser = _HpnSelectParser(select_name)
    parser.feed(raw_html)
    parser.close()
    ordered_options = tuple(dict.fromkeys(parser.options))
    require(len(ordered_options) > 0, "mpcn_directory_hpn_options_empty")
    return ordered_options


def parse_hpn_hospital_links(raw_html: str) -> tuple[str, ...]:
    """Extract validated HTTPS city-search links from the HPN hospital index page."""
    require(type(raw_html) is str and bool(raw_html), "mpcn_directory_hpn_html_empty")
    hpn_hosts = frozenset({HPN_HOST})
    links: list[str] = []
    for rel_href in _HOSPITAL_LINK_RE.findall(raw_html):
        sanitized = html.unescape(rel_href).strip().replace(" ", "%20")
        absolute_url = urljoin(f"{HPN_ORIGIN}/", sanitized)
        links.append(validated_url(absolute_url, allowed_hosts=hpn_hosts))
    ordered_links = tuple(dict.fromkeys(links))
    require(len(ordered_links) > 0, "mpcn_directory_hpn_hospital_links_empty")
    return ordered_links


def _parse_directions_params(href_text: str) -> dict[str, str]:
    decoded_href = html.unescape(href_text)
    query = decoded_href.split("?", 1)[1] if "?" in decoded_href else ""
    matches = list(_DIRECTIONS_PARAM_RE.finditer(query))
    params_by_name: dict[str, str] = {}
    for idx, match in enumerate(matches):
        param_name = match.group(1).lower()
        start_pos = match.end()
        end_pos = matches[idx + 1].start() if idx + 1 < len(matches) else len(query)
        raw_val = query[start_pos:end_pos]
        params_by_name[param_name] = unquote_plus(raw_val)
    return params_by_name


def _extract_hpn_phone_and_specialties(row_html: str, fallback_specialty: str) -> tuple[str, tuple[str, ...]]:
    cells = _TD_RE.findall(row_html)
    right_cell = cells[-1] if cells else row_html
    phone_match = _PHONE_BOLD_RE.search(right_cell)
    phone_text = format_phone(clean_string(phone_match.group(1))) if phone_match else ""
    remainder = right_cell[phone_match.end() :] if phone_match else right_cell
    candidates: list[str] = []
    for segment in _BR_SPLIT_RE.split(remainder):
        stripped = clean_string(_TAG_RE.sub("", segment))
        if stripped:
            candidates.append(stripped)
    if not candidates and fallback_specialty:
        candidates.append(fallback_specialty)
    return phone_text, _dedupe_specialties(candidates)


def _parse_hpn_row(
    row_html: str,
    *,
    search_kind: str,
    fallback_specialty: str,
) -> MpcnDirectoryEntry | None:
    dir_match = _DIRECTIONS_HREF_RE.search(row_html)
    if dir_match is None:
        return None
    params_by_name = _parse_directions_params(dir_match.group(2))
    bold_match = _BOLD_NAME_RE.search(row_html)
    raw_display_name = (bold_match.group(1) if bold_match else params_by_name.get("nam", "")).strip()
    reference_name = clean_string(raw_display_name)
    if not reference_name:
        return None
    street = clean_string(params_by_name.get("street", ""))
    city = clean_string(params_by_name.get("city", ""))
    state_code = _normalize_state_code(clean_string(params_by_name.get("state", "")))
    postal_code, is_malformed_postal = normalize_postal_code(clean_string(params_by_name.get("zip", "")))
    phone, specialties = _extract_hpn_phone_and_specialties(row_html, fallback_specialty)
    category_by_kind = {
        "practitioner": "Physician (MD,DO)",
        "hospital": "HOSPITAL",
        "other": "ANCILLARY",
    }
    return MpcnDirectoryEntry(
        network_org_id=NETWORK_HPN_ID,
        origin_channel="hpn_html",
        search_kind=search_kind,
        upstream_id="",
        reference_name=reference_name,
        raw_display_name=raw_display_name,
        medical_group="",
        address=street,
        city=city,
        state=state_code,
        postal_code=postal_code,
        is_malformed_postal=is_malformed_postal,
        phone=phone,
        specialties=specialties,
        prac_category=category_by_kind[search_kind],
    )


def parse_hpn_results_html(
    raw_html: str,
    *,
    search_kind: str,
    fallback_specialty: str = "",
) -> tuple[MpcnDirectoryEntry, ...]:
    """Parse structured provider rows from one HPN physician, hospital, or other results page."""
    require(type(raw_html) is str and bool(raw_html), "mpcn_directory_hpn_html_empty")
    require(search_kind in {"practitioner", "hospital", "other"}, "mpcn_directory_search_kind_invalid")
    parsed_entries: list[MpcnDirectoryEntry] = []
    for row_html in _TR_RE.findall(raw_html):
        if "directions.asp?" not in row_html.lower():
            continue
        entry = _parse_hpn_row(row_html, search_kind=search_kind, fallback_specialty=fallback_specialty)
        if entry is not None:
            parsed_entries.append(entry)
    if not parsed_entries:
        require(_HPN_NO_RECORDS_RE.search(raw_html) is not None, "mpcn_directory_hpn_results_unrecognized")
    return tuple(parsed_entries)


def _parse_hpn_page_collection(
    pages: object,
    *,
    search_kind: str,
    label_field: str,
    use_label_as_fallback_specialty: bool = False,
) -> list[MpcnDirectoryEntry]:
    require(type(pages) is list, "mpcn_directory_snapshot_invalid")
    collected_entries: list[MpcnDirectoryEntry] = []
    for page_map in pages:
        require(type(page_map) is dict, "mpcn_directory_snapshot_invalid")
        raw_html = page_map.get("html")
        page_label = page_map.get(label_field, "")
        require(type(raw_html) is str and type(page_label) is str, "mpcn_directory_snapshot_invalid")
        fallback = page_label if use_label_as_fallback_specialty else ""
        collected_entries.extend(parse_hpn_results_html(raw_html, search_kind=search_kind, fallback_specialty=fallback))
    return collected_entries


def _parse_mpcn_slice_collection(
    mpcn_slices_by_name: object,
) -> tuple[list[MpcnDirectoryEntry], dict[str, int]]:
    require(type(mpcn_slices_by_name) is dict, "mpcn_directory_snapshot_invalid")
    entries: list[MpcnDirectoryEntry] = []
    counts_by_slice: dict[str, int] = {}
    for slice_spec in MPCN_JSON_SLICES:
        raw_json_text = mpcn_slices_by_name.get(slice_spec.slice_name)
        require(type(raw_json_text) is str and bool(raw_json_text), "mpcn_directory_snapshot_slice_missing")
        slice_entries = parse_mpcn_json_slice(
            raw_json_text.encode("utf-8"),
            network_org_id=slice_spec.network_org_id,
            search_type=slice_spec.search_type,
        )
        counts_by_slice[slice_spec.slice_name] = len(slice_entries)
        entries.extend(slice_entries)
    return entries, counts_by_slice


def parse_mpcn_snapshot_bundle(
    snapshot_by_key: dict[str, Any],
    *,
    min_full_practitioners: int = MIN_MPCN_FULL_PRACTITIONERS,
    min_full_facilities: int = MIN_MPCN_FULL_FACILITIES,
    min_hpn_entries: int = MIN_HPN_ENTRIES,
) -> MpcnParsedSnapshot:
    """Validate all four MPCN JSON slices and three HPN HTML collections from a captured snapshot."""
    require(type(snapshot_by_key) is dict, "mpcn_directory_snapshot_invalid")
    all_entries, counts_by_slice = _parse_mpcn_slice_collection(snapshot_by_key.get("mpcn_slices"))

    hpn_specs = (
        ("hpn_physicians", "practitioner", "specialty", True),
        ("hpn_hospitals", "hospital", "url", False),
        ("hpn_other", "other", "city", False),
    )
    hpn_total = 0
    for key_name, search_kind, label_field, use_fallback in hpn_specs:
        parsed_hpn = _parse_hpn_page_collection(
            snapshot_by_key.get(key_name),
            search_kind=search_kind,
            label_field=label_field,
            use_label_as_fallback_specialty=use_fallback,
        )
        counts_by_slice[key_name] = len(parsed_hpn)
        hpn_total += len(parsed_hpn)
        all_entries.extend(parsed_hpn)

    require(
        counts_by_slice["full_practitioners"] >= min_full_practitioners
        and counts_by_slice["full_facilities"] >= min_full_facilities
        and counts_by_slice["ancillary_practitioners"] > 0
        and counts_by_slice["ancillary_facilities"] > 0,
        "mpcn_directory_coverage_incomplete",
    )
    require(hpn_total >= min_hpn_entries, "mpcn_directory_hpn_coverage_incomplete")

    states = sorted({entry.state for entry in all_entries if entry.state})
    malformed_postal_count = sum(1 for entry in all_entries if entry.is_malformed_postal)
    return MpcnParsedSnapshot(
        entries=tuple(all_entries),
        counts_by_slice=counts_by_slice,
        distinct_states=tuple(states),
        malformed_postal_count=malformed_postal_count,
    )
