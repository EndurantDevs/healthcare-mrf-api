# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities, query contracts, and strict HTML parsers for Cofinity."""

from __future__ import annotations

import html
import re
from dataclasses import dataclass
from html.parser import HTMLParser

from process.provider_directory_projection_fhir_values import is_valid_npi

ORG_NAME = "Cofinity"
PREFIX = "cofinity_directory"
URN = "cofinity"
COVERAGE_MODE = "first_party_cofinity_state_county_pages"
SOURCE_ID = "cofinity-directory"
ENTRY_ID = "cofinity-provider-directory"
ADAPTER_ID = "cofinity-directory-locator-v1"
TRANSPORT = "cofinity_directory_locator"
ENDPOINT_SCOPE = "https://providerlocator.firsthealth.com"

SELECT_NETWORK_PATH = "/LocateProvider/SelectNetworkType"
SAVE_SEARCH_PATH = "/LocateProvider/SaveSearchRequestToSession"
SAVE_REFINE_PATH = "/LocateProvider/SaveRefineRequestToSession"
SAVE_SORTING_PATH = "/LocateProvider/SaveSortingPagingInfoToSession"
SEARCH_RESULT_PATH = "/LocateProvider/LocateProviderSearchResult/"
GET_STATE_PATH = "/LocateProvider/GetState"
GET_COUNTIES_PATH = "/LocateProvider/GetCountiesByState"
GET_DETAIL_PATH = "/LocateProvider/GetDetailedProviderInfo"

NETWORK_ID = "3"
NETWORK_NAME = "Cofinity"
CLIENT_SPECIFIC_CODE = "COFI"
NETWORK_ORG_ID = "cofinity-network-ppo"
NETWORK_DISPLAY_NAME = "Cofinity PPO"
NETWORK_ALIASES = ("Cofinity", "Cofinity Network")
PAYER_ORG_ID = "cofinity-payer"
PAYER_ORG_NAME = "Cofinity"

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

PAGE_SIZE = 20
COUNTY_SPLIT_THRESHOLD = 1000
MIN_COUNTY_COVERAGE_NUMERATOR = 995
MIN_COUNTY_COVERAGE_DENOMINATOR = 1000
PAGE_CHUNK_SIZE = 15
OFF_PLAN_SAMPLE_SIZE = 16
OFF_PLAN_RADIUS_MILES = 5
OFF_PLAN_MAX_PAGES_PER_ZIP = 3
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
INITIAL_PROXY_CONCURRENCY = 8
MAX_PROXY_CONCURRENCY = 16
MAX_REQUESTS_PER_SECOND = 24.0
PROXY_RATE_PER_SLOT = 1.5
MIN_REQUEST_INTERVAL = 0.05
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0
MAX_ORIGIN_REQUESTS = 300_000

LOCATION_TYPE_ALL = "-1"
LOCATION_TYPE_PHYSICAL = "0"
LOCATION_TYPE_VIRTUAL = "1"
LOCATION_TYPE_HYBRID = "2"

BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_FORGERY_RE = re.compile(r'id="forgeryToken"\s+value="([^"]+)"', re.IGNORECASE)
_HIDDEN_INPUT_TEMPLATE = r'id="{field_id}"[^>]*value="([^"]*)"'
_PANEL_SPLIT_RE = re.compile(r"<div\s+class=['\"]panel\s+panelBodyStyle['\"]>", re.IGNORECASE)
_SHOW_DETAILS_RE = re.compile(
    r"ShowHideDetails\(\s*'(\d+_\d+_\d+)'\s*,\s*'ExtendedProviderInfo'\s*,\s*'false'\s*,\s*'([^']*)'\s*\)"
    r'[^>]*aria-label="Details about ([^"]*)"[^>]*>([^<]*)</a>',
    re.IGNORECASE,
)
_COMPARE_RE = re.compile(
    r"CompareProviders\(\s*'(\d+_\d+_\d+)'\s*,\s*'[^']*'\s*,\s*'([^']*)'\s*,\s*'([^']*)'\s*\)",
    re.IGNORECASE,
)
_DISCLAIMER_DIV_RE = re.compile(
    r'<div\s+class="disclaimer\s+col-md-3">(.*?)</div>\s*(?=<div\s+class="disclaimer|$)', re.S
)
_BOLD_DIV_RE = re.compile(r'<div\s+style="font-weight:bold[^"]*">(.*?)</div>', re.S | re.IGNORECASE)
_CITY_STATE_ZIP_RE = re.compile(r"^(.+?),\s*([A-Z]{2})\s+(\d{5}(?:-\d{4})?)$")
_PHONE_RE = re.compile(r"\b(\d{3}-\d{3}-\d{4})\b")
_COMPOSITE_KEY_RE = re.compile(r"^(\d+)_(\d+)_(\d+)$")
_STATE_CODE_RE = re.compile(r"^[A-Z]{2}$")
_ZIP5_RE = re.compile(r"^\d{5}$")


class CofinityDirectoryError(ValueError):
    """Expose static source errors without URLs, credentials, or provider details."""


class CofinitySessionExpired(CofinityDirectoryError):
    """Signal that the upstream ASP.NET session expired and must be re-initialized."""


@dataclass(frozen=True)
class CofinitySearchSlice:
    """One deterministic Cofinity search partition specification."""

    slice_key: str
    state_code: str
    county_name: str
    location_type: str


@dataclass(frozen=True)
class CofinitySearchCard:
    """Validated provider-location card parsed from one search result page."""

    composite_key: str
    provider_id: str
    location_id: str
    tin: str
    provider_type_id: str
    raw_name: str
    practice_name: str
    address_line1: str
    address_line2: str
    city: str
    address_state: str
    zip_code: str
    phone: str
    specialties: tuple[str, ...]
    focus_types: tuple[str, ...]
    is_pcp: bool | None
    is_virtual: bool
    virtual_check: str
    virtual_care_type: str


@dataclass(frozen=True)
class CofinitySearchPage:
    """Validated search result page with pagination metadata and parsed cards."""

    total_records: int
    page_count: int
    page_size: int
    current_page_index: int
    sort_field: str
    cards: tuple[CofinitySearchCard, ...]


@dataclass(frozen=True)
class CofinityLocationDetail:
    """One physical or virtual location block extracted from provider detail HTML."""

    address_line1: str
    address_line2: str
    city: str
    state: str
    zip_code: str
    county: str
    phone: str
    fax: str
    email: str
    ada_accessible: str
    is_virtual: bool


@dataclass(frozen=True)
class CofinityProviderDetail:
    """Validated provider detail parsed from GetDetailedProviderInfo HTML."""

    provider_id: str
    provider_type: str
    npi: str
    gender: str
    accepting_new_patients: bool | None
    medical_license: str
    practice_name: str
    ecp_flag: str
    specialties: tuple[str, ...]
    board_certifications: tuple[str, ...]
    hospital_affiliations: tuple[str, ...]
    locations: tuple[CofinityLocationDetail, ...]


def require(is_valid, code):
    """Reject malformed publisher evidence before it enters a candidate dataset."""
    if not is_valid:
        raise CofinityDirectoryError(code)


def normalize_text(raw_text):
    """Unescape HTML entities and collapse control characters and whitespace."""
    if not isinstance(raw_text, str):
        return ""
    unescaped = html.unescape(raw_text).replace("\xa0", " ")
    return " ".join(unescaped.split())


_COMMA_SPECIALTY_PHRASES = (("Endocrinology, Diabetes and Metabolism", "__ENDOCRINOLOGY_DM__"),)


def split_comma_list(raw_text):
    """Split a comma-separated publisher field into deduplicated non-empty strings."""
    cleaned = normalize_text(raw_text)
    if not cleaned:
        return ()
    protected = cleaned
    for phrase, token in _COMMA_SPECIALTY_PHRASES:
        protected = re.sub(re.escape(phrase), token, protected, flags=re.IGNORECASE)
    parts = []
    for raw_part in protected.split(","):
        part = raw_part.strip()
        if not part:
            continue
        for phrase, token in _COMMA_SPECIALTY_PHRASES:
            part = part.replace(token, phrase)
        parts.append(part)
    return tuple(dict.fromkeys(parts))


def parse_composite_key(composite_key):
    """Validate and split a Cofinity ProviderNumber_LocationId_TIN key."""
    match = _COMPOSITE_KEY_RE.fullmatch(composite_key or "")
    if match is None:
        raise CofinityDirectoryError("cofinity_composite_key_invalid")
    return match.group(1), match.group(2), match.group(3)


def make_slice_key(state_code, county_name, location_type):
    """Return a canonical deterministic key for a state/county/location-type slice."""
    county_part = county_name.strip().upper() if county_name else "*"
    return f"{state_code.upper()}|{county_part}|{location_type}"


def build_base_network_search():
    """Return the minimal Cofinity network selection body for session initialization."""
    return {
        "search": {
            "NetworkType": {"NetworkId": NETWORK_ID, "NetworkName": NETWORK_NAME},
            "ClientSpecificCode": CLIENT_SPECIFIC_CODE,
        }
    }


def build_slice_search_body(search_slice):
    """Build the SaveSearchRequestToSession JSON body for one Cofinity search slice."""
    criteria_by_field = {
        "NetworkType": {"NetworkId": NETWORK_ID, "NetworkName": NETWORK_NAME},
        "ClientSpecificCode": CLIENT_SPECIFIC_CODE,
        "ProviderType": {
            "ProviderTypeID": "0",
            "ProviderTypeName": "All",
            "ProviderTypeNameSpanish": "Todos",
        },
        "State": search_slice.state_code,
        "LocationType": search_slice.location_type,
    }
    if search_slice.county_name:
        criteria_by_field["CountyCodes"] = [search_slice.county_name]
    return {"search": criteria_by_field}


def build_zip_probe_search_body(zip_code, radius_miles=OFF_PLAN_RADIUS_MILES):
    """Build the SaveSearchRequestToSession JSON body for an off-plan ZCTA check."""
    require(_ZIP5_RE.fullmatch(zip_code or "") is not None, "cofinity_zip_probe_invalid")
    return {
        "search": {
            "NetworkType": {"NetworkId": NETWORK_ID, "NetworkName": NETWORK_NAME},
            "ClientSpecificCode": CLIENT_SPECIFIC_CODE,
            "ProviderType": {
                "ProviderTypeID": "0",
                "ProviderTypeName": "All",
                "ProviderTypeNameSpanish": "Todos",
            },
            "Zipcode": zip_code,
            "Radius": str(int(radius_miles)),
            "LocationType": LOCATION_TYPE_ALL,
        }
    }


def build_paging_body(page_index, total_records, page_count, *, sort_field="LastName"):
    """Build the SaveSortingPagingInfoToSession JSON body for a target page index."""
    return {
        "sortingPagingInfo": {
            "SortField": sort_field,
            "SortDirection": "Asc",
            "PageSize": str(PAGE_SIZE),
            "PageCount": str(int(page_count)),
            "CurrentPageIndex": str(int(page_index)),
            "TotalRecords": str(int(total_records)),
        }
    }


def extract_forgery_value(html_text):
    """Extract the anti-forgery request verification header value from locator HTML."""
    match = _FORGERY_RE.search(html_text or "")
    if match is None or len(match.group(1)) < 16:
        raise CofinityDirectoryError("cofinity_forgery_header_missing")
    return html.unescape(match.group(1))


def validate_states_response(raw_entries):
    """Validate and return sorted 2-letter US jurisdiction codes from GetState."""
    require(isinstance(raw_entries, list) and len(raw_entries) >= 1, "cofinity_states_response_invalid")
    state_codes = []
    for entry_by_field in raw_entries:
        require(isinstance(entry_by_field, dict), "cofinity_states_entry_invalid")
        code = normalize_text(entry_by_field.get("StateCode") or "").upper()
        if _STATE_CODE_RE.fullmatch(code):
            state_codes.append(code)
    unique_codes = tuple(sorted(set(state_codes)))
    require(len(unique_codes) >= 1, "cofinity_states_empty")
    return unique_codes


def validate_counties_response(raw_entries, expected_state):
    """Validate and return sorted unique county names from GetCountiesByState."""
    require(isinstance(raw_entries, list) and len(raw_entries) >= 1, "cofinity_counties_response_invalid")
    county_names = []
    for entry_by_field in raw_entries:
        require(isinstance(entry_by_field, dict), "cofinity_counties_entry_invalid")
        state_code = normalize_text(entry_by_field.get("StateCode") or "").upper()
        county_name = normalize_text(entry_by_field.get("CountyName") or "")
        require(
            bool(county_name) and (not state_code or state_code == expected_state.upper()),
            "cofinity_counties_entry_invalid",
        )
        county_names.append(county_name)
    return tuple(sorted(dict.fromkeys(county_names)))


def _hidden_input_value(html_text, field_id):
    match = re.search(_HIDDEN_INPUT_TEMPLATE.format(field_id=re.escape(field_id)), html_text, re.IGNORECASE)
    return html.unescape(match.group(1)).strip() if match else None


def _is_network_selection_redirect(html_text):
    return (
        'id="formNetworkType"' in html_text
        or "<title>\r\nNetwork selection" in html_text
        or "<title>\nNetwork selection" in html_text
    )


class _HTMLTextExtractor(HTMLParser):
    """Extract plain text from HTML fragments while discarding script and style contents."""

    def __init__(self, *, preserve_lines=False):
        super().__init__(convert_charrefs=True)
        self._preserve_lines = preserve_lines
        self._skip_depth = 0
        self._parts: list[str] = []

    def handle_starttag(self, tag, attrs):
        """Track script/style skip depth and preserve line breaks when configured."""
        tag_lower = tag.lower()
        if tag_lower in {"script", "style"}:
            self._skip_depth += 1
            return
        if self._skip_depth > 0:
            return
        if tag_lower == "br" and self._preserve_lines:
            self._parts.append("\n")
        elif not self._preserve_lines:
            self._parts.append(" ")

    def handle_endtag(self, tag):
        """Leave script/style skip depth and insert separator whitespace between elements."""
        tag_lower = tag.lower()
        if tag_lower in {"script", "style"} and self._skip_depth > 0:
            self._skip_depth -= 1
            return
        if self._skip_depth == 0 and not self._preserve_lines:
            self._parts.append(" ")

    def handle_data(self, *args: str, **kwargs: str) -> None:
        """Append decoded HTML character content outside script and style elements."""
        text_chunk = args[0] if args else kwargs.get("data", "")
        if self._skip_depth == 0:
            self._parts.append(text_chunk)

    def extracted_text(self):
        """Return concatenated text decoded from parsed HTML nodes."""
        return "".join(self._parts)


_CELL_CLOSE_START_TAGS = frozenset({"h3", "th", "td", "tr", "tbody", "thead", "tfoot", "table"})
_CELL_CLOSE_END_TAGS = frozenset({"tr", "tbody", "thead", "tfoot", "table"})
_SWALLOWED_ENDTAG_RE_BY_TAG = {
    "h3": re.compile(r"</h3\s*>$", re.IGNORECASE),
    "th": re.compile(r"</(?:th|tr|tbody|thead|tfoot|table)\s*>$", re.IGNORECASE),
    "td": re.compile(r"</(?:td|tr|tbody|thead|tfoot|table)\s*>$", re.IGNORECASE),
}


def _swallowed_endtag_prefix(raw_starttag, capture_tag):
    if not raw_starttag:
        return None
    pattern = _SWALLOWED_ENDTAG_RE_BY_TAG.get(capture_tag)
    if pattern is None:
        return None
    match = pattern.search(raw_starttag)
    if match is None:
        return None
    return html.unescape(raw_starttag[: match.start()])


class _DetailHTMLParser(HTMLParser):
    """Parse headings and th/td rows from GetDetailedProviderInfo while ignoring script/style elements."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._capture_tag: str | None = None
        self._buffer: list[str] = []
        self._pending_label: str | None = None
        self._is_skipping_next_cdata = False
        self.headings: list[str] = []
        self.rows: list[tuple[str, list[str]]] = []

    def set_cdata_mode(self, *args, **kwargs):
        """Skip CDATA/RCDATA mode entry when a malformed cell start tag swallowed its own closing tag."""
        if self._is_skipping_next_cdata:
            self._is_skipping_next_cdata = False
            return
        super().set_cdata_mode(*args, **kwargs)

    def _finalize_capture(self):
        tag_lower = self._capture_tag
        if tag_lower is None:
            return
        raw_text = "".join(self._buffer).replace("\xa0", " ")
        self._capture_tag = None
        self._buffer = []
        if tag_lower == "h3":
            self.headings.append(normalize_text(raw_text))
        elif tag_lower == "th":
            self._pending_label = normalize_text(raw_text).casefold()
        elif tag_lower == "td" and self._pending_label is not None:
            lines = [line.strip() for line in raw_text.splitlines() if line.strip()]
            self.rows.append((self._pending_label, lines))
            self._pending_label = None

    def handle_starttag(self, tag, attrs):
        """Begin capturing h3/th/td content and track script/style nesting."""
        self._is_skipping_next_cdata = False
        tag_lower = tag.lower()
        if self._skip_depth == 0 and self._capture_tag is not None:
            swallowed_prefix = _swallowed_endtag_prefix(self.get_starttag_text(), self._capture_tag)
            if swallowed_prefix is not None:
                self._buffer.append(swallowed_prefix)
                self._finalize_capture()
                self._is_skipping_next_cdata = True
                return
        if tag_lower in {"script", "style"}:
            self._skip_depth += 1
            return
        if self._skip_depth > 0:
            return
        if self._capture_tag is not None and tag_lower in _CELL_CLOSE_START_TAGS:
            self._finalize_capture()
        if tag_lower in {"h3", "th", "td"} and self._capture_tag is None:
            self._capture_tag = tag_lower
            self._buffer = []
            return
        if tag_lower == "br" and self._capture_tag == "td":
            self._buffer.append("\n")
        elif self._capture_tag in {"h3", "th"}:
            self._buffer.append(" ")

    def handle_endtag(self, tag):
        """Finalize captured heading or th/td cell on matching or enclosing end tag."""
        self._is_skipping_next_cdata = False
        tag_lower = tag.lower()
        if tag_lower in {"script", "style"} and self._skip_depth > 0:
            self._skip_depth -= 1
            return
        if self._skip_depth > 0 or self._capture_tag is None:
            return
        if tag_lower == self._capture_tag or tag_lower in _CELL_CLOSE_END_TAGS:
            self._finalize_capture()

    def handle_data(self, *args: str, **kwargs: str) -> None:
        """Buffer decoded character data for active h3/th/td elements."""
        self._is_skipping_next_cdata = False
        text_chunk = args[0] if args else kwargs.get("data", "")
        if self._skip_depth == 0 and self._capture_tag is not None:
            self._buffer.append(text_chunk)

    def close(self):
        """Flush any buffered text and finalize an unclosed heading or cell at EOF."""
        super().close()
        self._finalize_capture()


def _strip_tags_to_text(fragment):
    parser = _HTMLTextExtractor(preserve_lines=False)
    parser.feed(fragment or "")
    parser.close()
    return normalize_text(parser.extracted_text())


def _strip_tags_preserving_lines(fragment):
    parser = _HTMLTextExtractor(preserve_lines=True)
    parser.feed(fragment or "")
    parser.close()
    raw_text = parser.extracted_text().replace("\xa0", " ")
    return [line.strip() for line in raw_text.splitlines() if line.strip()]


def _parse_address_column(column_html, expected_state):
    bold_fragments = _BOLD_DIV_RE.findall(column_html)
    bold_blocks = [_strip_tags_preserving_lines(frag) for frag in bold_fragments]
    bold_blocks = [block for block in bold_blocks if block]
    if not bold_blocks:
        return "", "", "", "", expected_state, "", False
    last_block = bold_blocks[-1]
    if any(line.casefold() == "virtual office" for line in last_block):
        practice_name = " ".join(bold_blocks[0]) if len(bold_blocks) >= 2 else ""
        return practice_name, "", "", "", expected_state, "", True
    city_match = _CITY_STATE_ZIP_RE.match(last_block[-1])
    if city_match is None:
        practice_name = " ".join(bold_blocks[0]) if bold_blocks else ""
        return practice_name, "", "", "", expected_state, "", False
    city = normalize_text(city_match.group(1))
    addr_state = city_match.group(2).upper()
    zip_code = city_match.group(3)
    addr_line2 = " ".join(last_block[:-1]).strip()
    addr_line1 = " ".join(bold_blocks[-2]).strip() if len(bold_blocks) >= 2 else ""
    practice_name = " ".join(bold_blocks[0]).strip() if len(bold_blocks) >= 3 else ""
    return practice_name, addr_line1, addr_line2, city, addr_state, zip_code, False


def _parse_pcp_flag(text):
    _, _, pcp_body = text.partition(":")
    pcp_clean = pcp_body.strip().casefold()
    if pcp_clean == "yes":
        return True
    if pcp_clean == "no":
        return False
    return None


def _parse_metadata_column(column_html):
    bold_fragments = _BOLD_DIV_RE.findall(column_html)
    phone = ""
    specialties = ()
    focus_types = ()
    is_pcp = None
    virtual_care_type = ""
    has_virtual_care = False
    for fragment in bold_fragments:
        text = _strip_tags_to_text(fragment)
        if not text:
            continue
        if text.startswith("Specialty Type"):
            specialties = split_comma_list(text.partition(":")[2])
            continue
        if text.startswith("Focus Type"):
            focus_types = split_comma_list(text.partition(":")[2])
            continue
        if text.startswith("Primary Care Provider"):
            is_pcp = _parse_pcp_flag(text)
            continue
        if text.startswith("Virtual Care Type"):
            virtual_care_type = text.partition(":")[2].strip()
            has_virtual_care = True
            continue
        if text.casefold() == "virtual care":
            has_virtual_care = True
            continue
        if not phone:
            phone_match = _PHONE_RE.search(text)
            phone = phone_match.group(1) if phone_match else ""
    return phone, specialties, focus_types, is_pcp, virtual_care_type, has_virtual_care


def _parse_single_card(panel_html, expected_state):
    detail_match = _SHOW_DETAILS_RE.search(panel_html)
    if detail_match is None:
        raise CofinityDirectoryError("cofinity_card_header_missing")
    composite_key = detail_match.group(1)
    virtual_check = detail_match.group(2).strip()
    raw_name = html.unescape(detail_match.group(4)).replace("\xa0", " ")
    if not raw_name.strip():
        raw_name = html.unescape(detail_match.group(3)).replace("\xa0", " ")
    provider_id, location_id, tin = parse_composite_key(composite_key)
    compare_match = _COMPARE_RE.search(panel_html)
    provider_type_id = compare_match.group(2).strip() if compare_match else ""
    columns = _DISCLAIMER_DIV_RE.findall(panel_html)
    require(len(columns) >= 2, "cofinity_card_columns_missing")
    practice_name, addr1, addr2, city, addr_state, zip_code, is_virtual = _parse_address_column(
        columns[0], expected_state
    )
    phone, specialties, focus_types, is_pcp, virtual_care_type, _has_vcare = _parse_metadata_column(columns[1])
    return CofinitySearchCard(
        composite_key=composite_key,
        provider_id=provider_id,
        location_id=location_id,
        tin=tin,
        provider_type_id=provider_type_id,
        raw_name=raw_name,
        practice_name=practice_name,
        address_line1=addr1,
        address_line2=addr2,
        city=city,
        address_state=addr_state,
        zip_code=zip_code,
        phone=phone,
        specialties=specialties,
        focus_types=focus_types,
        is_pcp=is_pcp,
        is_virtual=is_virtual,
        virtual_check=virtual_check,
        virtual_care_type=virtual_care_type,
    )


def expected_page_card_count(total_records, page_size, page_index):
    """Return the exact number of cards expected on one deterministic search result page."""
    if total_records <= 0 or page_size <= 0 or page_index < 0:
        return 0
    remaining = total_records - (page_index * page_size)
    return max(0, min(page_size, remaining))


def parse_search_result_html(html_text, *, expected_state):
    """Parse one LocateProviderSearchResult HTML response with fail-closed validation."""
    if _is_network_selection_redirect(html_text):
        raise CofinitySessionExpired("cofinity_session_redirected")
    raw_count = _hidden_input_value(html_text, "ProviderCount")
    require(raw_count is not None, "cofinity_provider_count_missing")
    require(raw_count.isdigit(), "cofinity_provider_count_invalid")
    total_records = int(raw_count)
    raw_page_count = _hidden_input_value(html_text, "PageCount") or "0"
    raw_page_size = _hidden_input_value(html_text, "PageSize") or str(PAGE_SIZE)
    raw_page_index = _hidden_input_value(html_text, "CurrentPageIndex") or "0"
    sort_field = _hidden_input_value(html_text, "SortField") or ""
    require(
        raw_page_count.isdigit() and raw_page_size.isdigit() and raw_page_index.isdigit(),
        "cofinity_pagination_hidden_fields_invalid",
    )
    page_count = int(raw_page_count)
    page_size = int(raw_page_size)
    current_page_index = int(raw_page_index)
    require(page_size > 0, "cofinity_pagination_hidden_fields_invalid")
    panel_chunks = _PANEL_SPLIT_RE.split(html_text)[1:]
    if total_records == 0:
        require(page_count == 0 and current_page_index == 0 and not panel_chunks, "cofinity_pagination_mismatch")
        return CofinitySearchPage(
            total_records=0,
            page_count=0,
            page_size=page_size,
            current_page_index=0,
            sort_field=sort_field,
            cards=(),
        )
    expected_pages = (total_records + page_size - 1) // page_size
    require(page_count == expected_pages, "cofinity_pagination_mismatch")
    require(0 <= current_page_index < page_count, "cofinity_page_index_out_of_range")
    require(bool(panel_chunks), "cofinity_search_cards_missing")
    parsed_cards = tuple(_parse_single_card(chunk, expected_state) for chunk in panel_chunks)
    expected_cards = expected_page_card_count(total_records, page_size, current_page_index)
    require(len(parsed_cards) == expected_cards, "cofinity_page_card_count_mismatch")
    require(len({card.composite_key for card in parsed_cards}) == len(parsed_cards), "cofinity_page_duplicate_cards")
    return CofinitySearchPage(
        total_records=total_records,
        page_count=page_count,
        page_size=page_size,
        current_page_index=current_page_index,
        sort_field=sort_field,
        cards=parsed_cards,
    )


def _parse_detail_address_lines(lines):
    cleaned_parts = [part.rstrip(",").strip() for part in lines if part.rstrip(",").strip()]
    if not cleaned_parts:
        return "", "", "", "", "", False
    if any(part.casefold() == "virtual office" for part in cleaned_parts):
        return "", "", "", "", "", True
    if len(cleaned_parts) >= 4 and _STATE_CODE_RE.fullmatch(cleaned_parts[-2].upper()):
        zip_part = cleaned_parts[-1]
        state_part = cleaned_parts[-2].upper()
        city_part = cleaned_parts[-3]
        street_parts = cleaned_parts[:-3]
        addr1 = street_parts[0] if street_parts else ""
        addr2 = " ".join(street_parts[1:]).strip() if len(street_parts) > 1 else ""
        return addr1, addr2, city_part, state_part, zip_part, False
    joined = ", ".join(cleaned_parts)
    city_match = _CITY_STATE_ZIP_RE.search(joined)
    if city_match:
        prefix = joined[: city_match.start()].rstrip(", ")
        return prefix, "", city_match.group(1), city_match.group(2).upper(), city_match.group(3), False
    return joined, "", "", "", "", False


def _flush_location_block(pending_by_field, out_locations):
    if not pending_by_field:
        return
    addr1, addr2, city, state, zip_code, is_virtual = _parse_detail_address_lines(
        pending_by_field.get("address_lines", ())
    )
    if is_virtual or addr1 or city or state or zip_code:
        out_locations.append(
            CofinityLocationDetail(
                address_line1=addr1,
                address_line2=addr2,
                city=city,
                state=state,
                zip_code=zip_code,
                county=pending_by_field.get("county", ""),
                phone=pending_by_field.get("phone", ""),
                fax=pending_by_field.get("fax", ""),
                email=pending_by_field.get("email", ""),
                ada_accessible=pending_by_field.get("ada", ""),
                is_virtual=is_virtual,
            )
        )
    pending_by_field.clear()


_LOCATION_LABEL_KEYS = {
    "county": "county",
    "phone": "phone",
    "fax": "fax",
    "email address": "email",
    "ada accessible": "ada",
}


def _record_location_cell(pending_loc_by_field, label_lower, cell_text, locations):
    if label_lower.startswith("other office locations"):
        _flush_location_block(pending_loc_by_field, locations)
        return
    mapped_key = _LOCATION_LABEL_KEYS.get(label_lower)
    if mapped_key:
        pending_loc_by_field[mapped_key] = cell_text


def _extract_detail_fields_and_locations(rows):
    fields_by_label = {}
    locations = []
    pending_loc_by_field = {}
    is_in_locations = False
    for label_lower, cell_lines in rows:
        if label_lower == "address":
            if is_in_locations and pending_loc_by_field:
                _flush_location_block(pending_loc_by_field, locations)
            is_in_locations = True
            pending_loc_by_field["address_lines"] = cell_lines
            continue
        cell_text = normalize_text(" ".join(cell_lines))
        if is_in_locations:
            _record_location_cell(pending_loc_by_field, label_lower, cell_text, locations)
        elif label_lower and label_lower not in fields_by_label:
            fields_by_label[label_lower] = cell_text
    _flush_location_block(pending_loc_by_field, locations)
    return fields_by_label, tuple(locations)


def _parse_accepting_banner(headings):
    for heading in headings:
        banner = heading.upper()
        if "NOT ACCEPTING NEW PATIENTS" in banner:
            return False
        if "ACCEPTING NEW PATIENTS" in banner:
            return True
    return None


def parse_detail_html(detail_html, *, expected_provider_id):
    """Parse one GetDetailedProviderInfo HTML fragment and validate provider identity."""
    stripped = (detail_html or "").strip()
    if stripped == '"SelectNetworkType"' or stripped == "SelectNetworkType" or _is_network_selection_redirect(stripped):
        raise CofinitySessionExpired("cofinity_detail_session_expired")
    if stripped.startswith("{") and '"error"' in stripped:
        raise CofinitySessionExpired("cofinity_detail_error_json")
    parser = _DetailHTMLParser()
    parser.feed(stripped)
    parser.close()
    fields_by_label, locations = _extract_detail_fields_and_locations(parser.rows)
    reported_provider_id = fields_by_label.get("provider number", "").strip()
    require(reported_provider_id == expected_provider_id, "cofinity_detail_provider_mismatch")
    raw_npi = re.sub(r"\D", "", fields_by_label.get("national provider identifier (npi) number:", ""))
    valid_npi = raw_npi if is_valid_npi(raw_npi) else ""
    return CofinityProviderDetail(
        provider_id=reported_provider_id,
        provider_type=fields_by_label.get("provider type", ""),
        npi=valid_npi,
        gender=fields_by_label.get("gender", ""),
        accepting_new_patients=_parse_accepting_banner(parser.headings),
        medical_license=fields_by_label.get("medical license number", ""),
        practice_name=fields_by_label.get("practice name", ""),
        ecp_flag=fields_by_label.get("essential community providers", ""),
        specialties=split_comma_list(fields_by_label.get("specialty type/service type", "")),
        board_certifications=split_comma_list(fields_by_label.get("board certification", "")),
        hospital_affiliations=split_comma_list(fields_by_label.get("hospital affiliations", "")),
        locations=locations,
    )
