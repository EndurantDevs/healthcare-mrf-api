# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, HTML contract parsing, and adaptive slicing for Alabama Premier Network (NAMCI)."""

from __future__ import annotations

import hashlib
import html as html_lib
import re
import string
from dataclasses import dataclass
from html.parser import HTMLParser
from urllib.parse import parse_qs, parse_qsl, urlencode, urlsplit

OWNER_ID = "apn-namci"
SOURCE_ID = "apn-namci-directory"
ENTRY_ID = "apn-namci-provider-directory"
ORG_NAME = "Alabama Premier Network (NAMCI)"
PREFIX = "apn_namci_directory"
URN = "apn-namci"
ADAPTER_ID = "apn-namci-directory-html-v1"
TRANSPORT = "apn_namci_directory_html"
COVERAGE_MODE = "first_party_regional_ppo_directory"

PUBLISHER_HOST = "namci.org"
ENDPOINT_SCOPE = f"https://{PUBLISHER_HOST}"
ALLOWED_HOSTS = frozenset({PUBLISHER_HOST, f"www.{PUBLISHER_HOST}"})
FIND_PROVIDER_PATH = "/find-provider"
FIND_FACILITY_PATH = "/find-facility"
FIND_PROVIDER_URL = f"{ENDPOINT_SCOPE}{FIND_PROVIDER_PATH}"
FIND_FACILITY_URL = f"{ENDPOINT_SCOPE}{FIND_FACILITY_PATH}"

PAYER_ORG_ID = "apn-namci-payer"
PAYER_ORG_NAME = ORG_NAME
NETWORK_ORG_ID = "apn-namci-network-ppo"
NETWORK_CODE = "APN-NAMCI"
NETWORK_DISPLAY_NAME = "Alabama Premier Network / NAMCI PPO"

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

SLICE_SUBDIVISION_THRESHOLD = 200
MAX_SUBDIVISION_DEPTH = 2
MAX_PROXY_CONCURRENCY = 50
INITIAL_PROXY_CONCURRENCY = 25
DIRECT_CONCURRENCY = 6
MAX_REQUESTS_PER_SECOND = 40.0
PROXY_RATE_PER_SLOT = 1.0
DIRECT_MAX_RPS = 8.0
PROXY_403_COOLDOWN_SECONDS = 90.0
PROXY_429_COOLDOWN_SECONDS = 60.0
REQUEST_TIMEOUT_SECONDS = 45.0
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
USER_AGENT = "Mozilla/5.0 (compatible; HealthPortaProviderDirectory/1.0)"

_NBSP_RE = re.compile(r"&nbsp(?!;)", re.IGNORECASE)
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_CITY_STATE_ZIP_RE = re.compile(
    r"^(?P<city>.+?),\s*(?P<state>[A-Z]{2})(?:\s+(?P<zip>\d{5}(?:-\d{4})?))?$",
    re.IGNORECASE,
)
_STATE_RE = re.compile(r"^[A-Z]{2}$")
_PROVIDER_DEFAULTS = {
    "action_path": FIND_PROVIDER_PATH,
    "field_prefix": "providersearch",
    "option": "com_providersearch",
    "view": "providersearchresults",
    "Itemid": "167",
    "no_results_marker": "providersearch_no_results",
}
_FACILITY_DEFAULTS = {
    "action_path": FIND_FACILITY_PATH,
    "field_prefix": "facilitysearch",
    "option": "com_providersearch",
    "view": "facilitysearchresults",
    "Itemid": "168",
    "no_results_marker": "facilitysearch_no_results",
}


class ApnNamciDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider details."""


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise ApnNamciDirectoryError(code)


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting approved NAMCI hosts."""
    require(type(raw_url) is str and bool(raw_url), "apn_namci_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "apn_namci_directory_url_invalid",
    )
    return raw_url


def clean_html_text(raw_text: str) -> str:
    """Decode HTML entities including unclosed &nbsp and collapse whitespace."""
    if not raw_text:
        return ""
    fixed = _NBSP_RE.sub(" ", raw_text)
    unescaped = html_lib.unescape(fixed).replace("\xa0", " ")
    cleaned = _CONTROL_CHARS_RE.sub(" ", unescaped).strip()
    return " ".join(cleaned.split())


def normalize_postal_code(raw_postal: str) -> str:
    """Normalize a US postal code into 5-digit or 9-digit ZIP format."""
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
    return clean_html_text(raw_phone)


def parse_city_state_zip(raw_line: str) -> tuple[str, str, str]:
    """Split a 'City, ST ZIP' line into normalized (city, state, postal_code)."""
    cleaned = clean_html_text(raw_line)
    if not cleaned:
        return "", "", ""
    matched = _CITY_STATE_ZIP_RE.match(cleaned)
    if matched is None:
        return "", "", ""
    city = matched.group("city").strip(" ,")
    state = matched.group("state").upper()
    postal = normalize_postal_code(matched.group("zip") or "")
    return city, state, postal


@dataclass(frozen=True)
class NamciFormSpec:
    """Parsed Joomla com_providersearch search form metadata and filter enumerations."""

    kind: str
    action_path: str
    hidden_fields_by_name: dict[str, str]
    specialties: tuple[str, ...]
    counties: tuple[str, ...]
    states: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        """Serialize form metadata for SQLite checkpoint storage."""
        return {
            "kind": self.kind,
            "action_path": self.action_path,
            "hidden_fields_by_name": dict(self.hidden_fields_by_name),
            "specialties": list(self.specialties),
            "counties": list(self.counties),
            "states": list(self.states),
        }

    @classmethod
    def from_dict(cls, form_by_field: dict[str, object]) -> NamciFormSpec:
        """Reconstruct a validated form spec from SQLite JSON."""
        return cls(
            kind=str(form_by_field["kind"]),
            action_path=str(form_by_field["action_path"]),
            hidden_fields_by_name={str(k): str(v) for k, v in dict(form_by_field["hidden_fields_by_name"]).items()},
            specialties=tuple(str(v) for v in form_by_field["specialties"]),
            counties=tuple(str(v) for v in form_by_field["counties"]),
            states=tuple(str(v) for v in form_by_field["states"]),
        )


@dataclass(frozen=True)
class NamciSearchSlice:
    """One deterministic provider or facility search slice subject to adaptive subdivision."""

    slice_key: str
    kind: str
    specialty: str = ""
    county: str = ""
    state: str = ""
    name_prefix: str = ""
    depth: int = 0

    def to_dict(self) -> dict[str, object]:
        """Serialize slice spec for resumable SQLite queuing."""
        return {
            "slice_key": self.slice_key,
            "kind": self.kind,
            "specialty": self.specialty,
            "county": self.county,
            "state": self.state,
            "name_prefix": self.name_prefix,
            "depth": self.depth,
        }

    @classmethod
    def from_dict(cls, spec_by_field: dict[str, object]) -> NamciSearchSlice:
        """Reconstruct a slice spec from SQLite JSON."""
        return cls(
            slice_key=str(spec_by_field["slice_key"]),
            kind=str(spec_by_field["kind"]),
            specialty=str(spec_by_field.get("specialty") or ""),
            county=str(spec_by_field.get("county") or ""),
            state=str(spec_by_field.get("state") or ""),
            name_prefix=str(spec_by_field.get("name_prefix") or ""),
            depth=int(spec_by_field.get("depth") or 0),
        )


@dataclass(frozen=True)
class NamciSearchRow:
    """One discovered provider or facility row from a NAMCI search results table."""

    kind: str
    record_id: str
    display_name: str
    practice_name: str
    locations: tuple[str, ...]
    specialty: str
    profile_path: str
    specialties: tuple[str, ...] = ()

    @property
    def all_specialties(self) -> tuple[str, ...]:
        """Return all distinct specialties reported for this search row."""
        if self.specialties:
            return self.specialties
        return (self.specialty,) if self.specialty else ()


@dataclass(frozen=True)
class NamciProfileLocation:
    """One practice or facility street address block from a NAMCI profile page."""

    practice_name: str
    street_1: str
    street_2: str
    city: str
    state: str
    postal_code: str
    phone: str
    specialty: str

    def to_dict(self) -> dict[str, str]:
        """Serialize profile location for SQLite checkpoint storage."""
        return {
            "practice_name": self.practice_name,
            "street_1": self.street_1,
            "street_2": self.street_2,
            "city": self.city,
            "state": self.state,
            "postal_code": self.postal_code,
            "phone": self.phone,
            "specialty": self.specialty,
        }

    @classmethod
    def from_dict(cls, loc_by_field: dict[str, object]) -> NamciProfileLocation:
        """Reconstruct a profile location from SQLite JSON."""
        return cls(
            practice_name=str(loc_by_field.get("practice_name") or ""),
            street_1=str(loc_by_field.get("street_1") or ""),
            street_2=str(loc_by_field.get("street_2") or ""),
            city=str(loc_by_field.get("city") or ""),
            state=str(loc_by_field.get("state") or ""),
            postal_code=str(loc_by_field.get("postal_code") or ""),
            phone=str(loc_by_field.get("phone") or ""),
            specialty=str(loc_by_field.get("specialty") or ""),
        )


@dataclass(frozen=True)
class NamciProfile:
    """Parsed provider or facility profile page containing one or more address blocks."""

    kind: str
    record_id: str
    display_name: str
    locations: tuple[NamciProfileLocation, ...]

    def to_dict(self) -> dict[str, object]:
        """Serialize profile for SQLite checkpoint storage."""
        return {
            "kind": self.kind,
            "record_id": self.record_id,
            "display_name": self.display_name,
            "locations": [loc.to_dict() for loc in self.locations],
        }

    @classmethod
    def from_dict(cls, profile_by_field: dict[str, object]) -> NamciProfile:
        """Reconstruct a profile from SQLite JSON."""
        return cls(
            kind=str(profile_by_field["kind"]),
            record_id=str(profile_by_field["record_id"]),
            display_name=str(profile_by_field.get("display_name") or ""),
            locations=tuple(NamciProfileLocation.from_dict(loc) for loc in profile_by_field.get("locations") or ()),
        )


def _kind_defaults(kind: str) -> dict[str, str]:
    require(kind in {"provider", "facility"}, "apn_namci_directory_kind_invalid")
    return _PROVIDER_DEFAULTS if kind == "provider" else _FACILITY_DEFAULTS


class _SearchFormParser(HTMLParser):
    """Extract hidden inputs and select option lists from NAMCI search forms."""

    def __init__(self, target_prefix: str):
        super().__init__(convert_charrefs=False)
        self._target_prefix = target_prefix
        self.in_matching_form = False
        self.matched_any_form = False
        self.action_path = ""
        self.hidden_by_name: dict[str, str] = {}
        self.options_by_select: dict[str, list[str]] = {}
        self._current_select = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Record matching search form hidden fields and select dropdown options."""
        attr_by_name = {name.lower(): (val or "") for name, val in attrs}
        lower_tag = tag.lower()
        if lower_tag == "form":
            self._enter_form(attr_by_name.get("action", ""))
            return
        if not self.in_matching_form:
            return
        if lower_tag == "input":
            self._record_hidden_input(attr_by_name)
        elif lower_tag == "select":
            self._enter_select(attr_by_name)
        elif lower_tag == "option" and self._current_select:
            self._record_option(attr_by_name.get("value", ""))

    def _enter_form(self, action: str) -> None:
        is_provider_form = self._target_prefix == "providersearch" and "find-provider" in action
        is_facility_form = self._target_prefix == "facilitysearch" and "find-facility" in action
        if self._target_prefix in action or is_provider_form or is_facility_form:
            self.in_matching_form = True
            self.matched_any_form = True
            self.action_path = action.strip()

    def _record_hidden_input(self, attr_by_name: dict[str, str]) -> None:
        if attr_by_name.get("type", "").lower() == "hidden" and attr_by_name.get("name"):
            self.hidden_by_name[attr_by_name["name"]] = clean_html_text(attr_by_name.get("value", ""))

    def _enter_select(self, attr_by_name: dict[str, str]) -> None:
        select_id = attr_by_name.get("id") or attr_by_name.get("name") or ""
        if select_id.startswith(f"{self._target_prefix}_search_"):
            self._current_select = select_id
            self.options_by_select.setdefault(select_id, [])

    def _record_option(self, raw_value: str) -> None:
        option_val = clean_html_text(raw_value)
        if option_val and option_val not in self.options_by_select[self._current_select]:
            self.options_by_select[self._current_select].append(option_val)

    def handle_endtag(self, tag: str) -> None:
        """Close active select or form scopes."""
        lower_tag = tag.lower()
        if lower_tag == "select":
            self._current_select = ""
        elif lower_tag == "form" and self.in_matching_form:
            self.in_matching_form = False


def parse_search_form(html_text: str, *, kind: str) -> NamciFormSpec:
    """Parse search form hidden inputs and dropdown option lists for providers or facilities."""
    defaults = _kind_defaults(kind)
    prefix = defaults["field_prefix"]
    parser = _SearchFormParser(prefix)
    parser.feed(_NBSP_RE.sub(" ", html_text or ""))
    parser.close()
    require(parser.matched_any_form, "apn_namci_directory_form_missing")

    specialties = tuple(parser.options_by_select.get(f"{prefix}_search_specialty", ()))
    counties = tuple(parser.options_by_select.get(f"{prefix}_search_county", ()))
    states = tuple(parser.options_by_select.get(f"{prefix}_search_state", ()))
    require(bool(specialties or counties or states), "apn_namci_directory_form_options_empty")

    hidden_by_name = {
        "option": parser.hidden_by_name.get("option") or defaults["option"],
        "view": parser.hidden_by_name.get("view") or defaults["view"],
        "Itemid": parser.hidden_by_name.get("Itemid") or defaults["Itemid"],
    }
    action_path = parser.action_path if parser.action_path.startswith("/") else defaults["action_path"]
    return NamciFormSpec(
        kind=kind,
        action_path=action_path,
        hidden_fields_by_name=hidden_by_name,
        specialties=specialties,
        counties=counties,
        states=states,
    )


def make_slice_key(kind: str, *, specialty: str = "", county: str = "", state: str = "", name_prefix: str = "") -> str:
    """Build a canonical unique slice identifier."""
    return f"{kind}|spec={specialty}|county={county}|state={state}|prefix={name_prefix}"


def initial_slices_for_form(form_spec: NamciFormSpec) -> tuple[NamciSearchSlice, ...]:
    """Generate the top-level search slices covering all specialties, counties, and eligible states."""
    slices: list[NamciSearchSlice] = []
    seen_keys: set[str] = set()

    def _add(specialty: str = "", county: str = "", state: str = "") -> None:
        key = make_slice_key(form_spec.kind, specialty=specialty, county=county, state=state)
        if key not in seen_keys:
            seen_keys.add(key)
            slices.append(
                NamciSearchSlice(
                    slice_key=key,
                    kind=form_spec.kind,
                    specialty=specialty,
                    county=county,
                    state=state,
                )
            )

    for specialty in form_spec.specialties:
        _add(specialty=specialty)
    for county in form_spec.counties:
        _add(county=county)
    include_al_state = form_spec.kind == "facility" or not (form_spec.specialties or form_spec.counties)
    for state in form_spec.states:
        if include_al_state or state.upper() != "AL":
            _add(state=state)
    return tuple(slices)


def child_slices_for(search_slice: NamciSearchSlice) -> tuple[NamciSearchSlice, ...]:
    """Subdivide a saturated slice by next name-prefix letter up to MAX_SUBDIVISION_DEPTH."""
    if search_slice.depth >= MAX_SUBDIVISION_DEPTH:
        return ()
    child_slices: list[NamciSearchSlice] = []
    for letter in string.ascii_uppercase:
        next_prefix = f"{search_slice.name_prefix}{letter}"
        key = make_slice_key(
            search_slice.kind,
            specialty=search_slice.specialty,
            county=search_slice.county,
            state=search_slice.state,
            name_prefix=next_prefix,
        )
        child_slices.append(
            NamciSearchSlice(
                slice_key=key,
                kind=search_slice.kind,
                specialty=search_slice.specialty,
                county=search_slice.county,
                state=search_slice.state,
                name_prefix=next_prefix,
                depth=search_slice.depth + 1,
            )
        )
    return tuple(child_slices)


def build_search_url(form_spec: NamciFormSpec, search_slice: NamciSearchSlice) -> str:
    """Build a verified HTTPS GET URL for a NAMCI provider or facility search slice."""
    require(form_spec.kind == search_slice.kind, "apn_namci_directory_slice_kind_mismatch")
    hidden = form_spec.hidden_fields_by_name
    if form_spec.kind == "provider":
        params = [
            ("option", hidden.get("option", "com_providersearch")),
            ("view", hidden.get("view", "providersearchresults")),
            ("Itemid", hidden.get("Itemid", "167")),
            ("providersearch_search_last_name", search_slice.name_prefix),
            ("providersearch_search_specialty", search_slice.specialty),
            ("providersearch_search_practice_name", ""),
            ("providersearch_search_city", ""),
            ("providersearch_search_state", search_slice.state),
            ("providersearch_search_zip", ""),
            ("providersearch_search_county", search_slice.county),
        ]
    else:
        params = [
            ("option", hidden.get("option", "com_providersearch")),
            ("view", hidden.get("view", "facilitysearchresults")),
            ("Itemid", hidden.get("Itemid", "168")),
            ("facilitysearch_search_facility_name", search_slice.name_prefix),
            ("facilitysearch_search_specialty", search_slice.specialty),
            ("facilitysearch_search_city", ""),
            ("facilitysearch_search_state", search_slice.state),
            ("facilitysearch_search_zip", ""),
            ("facilitysearch_search_county", search_slice.county),
        ]
    action_parts = urlsplit(form_spec.action_path)
    action_path = action_parts.path or _kind_defaults(form_spec.kind)["action_path"]
    generated_names = {name for name, _val in params}
    existing_params = [
        (name, val)
        for name, val in parse_qsl(action_parts.query, keep_blank_values=True)
        if name not in generated_names
    ]
    merged_params = [*existing_params, *params]
    return validated_url(f"{ENDPOINT_SCOPE}{action_path}?{urlencode(merged_params)}")


def build_profile_url(kind: str, record_id: str, profile_path: str = "") -> str:
    """Build a verified HTTPS GET URL for a NAMCI provider or facility profile page."""
    _kind_defaults(kind)
    if profile_path:
        cleaned_path = html_lib.unescape(profile_path).strip()
        if cleaned_path.startswith("/"):
            return validated_url(f"{ENDPOINT_SCOPE}{cleaned_path}")
        return validated_url(cleaned_path)
    if kind == "provider":
        return validated_url(
            f"{FIND_PROVIDER_URL}?{urlencode([('view', 'providerprofile'), ('provider_id', record_id)])}"
        )
    return validated_url(f"{FIND_FACILITY_URL}?{urlencode([('view', 'facilityprofile'), ('provider_id', record_id)])}")


class _SearchResultsTableParser(HTMLParser):
    """Parse rows, br-delimited cell lines, and profile links from com_providersearch_search_results_table."""

    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.has_results_table = False
        self._table_depth = 0
        self._in_ignored_section = False
        self.in_tr = False
        self.in_td = False
        self.parsed_rows: list[tuple[list[list[str]], str]] = []
        self._current_cells: list[list[str]] = []
        self._current_lines: list[str] = []
        self._current_buf: list[str] = []
        self._current_href = ""

    def _finish_cell(self) -> None:
        if self.in_td:
            self._flush_line()
            self._current_cells.append(self._current_lines)
            self.in_td = False

    def _finish_row(self) -> None:
        self._finish_cell()
        if self.in_tr:
            if self._current_cells:
                self.parsed_rows.append((self._current_cells, self._current_href))
            self.in_tr = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Track results table rows, cells, line breaks, and profile links."""
        attr_by_name = {name.lower(): (val or "") for name, val in attrs}
        lower_tag = tag.lower()
        if lower_tag == "table":
            if self._table_depth == 0 and attr_by_name.get("id") == "com_providersearch_search_results_table":
                self.has_results_table = True
                self._table_depth = 1
            elif self._table_depth > 0:
                self._table_depth += 1
            return
        if self._table_depth != 1:
            return
        if lower_tag in {"thead", "tfoot"}:
            self._finish_row()
            self._in_ignored_section = True
            return
        if lower_tag == "tbody":
            self._in_ignored_section = False
            return
        if lower_tag == "tr" and not self._in_ignored_section:
            self._finish_row()
            self.in_tr = True
            self._current_cells = []
            self._current_href = ""
            return
        if self.in_tr and lower_tag == "td":
            self._finish_cell()
            self.in_td = True
            self._current_lines = []
            self._current_buf = []
            return
        if self.in_td and lower_tag == "br":
            self._flush_line()
        elif self.in_td and lower_tag == "a" and not self._current_href and not self._current_cells:
            self._current_href = html_lib.unescape(attr_by_name.get("href", "")).strip()

    def handle_endtag(self, tag: str) -> None:
        """Flush cell and row state when closing table elements."""
        lower_tag = tag.lower()
        if lower_tag == "table" and self._table_depth > 0:
            if self._table_depth == 1:
                self._finish_row()
                self._in_ignored_section = False
            self._table_depth -= 1
            return
        if self._table_depth != 1:
            return
        if lower_tag == "td":
            self._finish_cell()
        elif lower_tag == "tr":
            self._finish_row()
        elif lower_tag in {"thead", "tfoot"}:
            self._in_ignored_section = False

    def handle_data(self, text_chunk: str) -> None:
        """Append raw character text inside active table cells."""
        if self.in_td:
            self._current_buf.append(text_chunk)

    def handle_entityref(self, name: str) -> None:
        """Preserve named HTML entities inside active table cells."""
        if self.in_td:
            self._current_buf.append(f"&{name};")

    def handle_charref(self, name: str) -> None:
        """Preserve numeric HTML character references inside active table cells."""
        if self.in_td:
            self._current_buf.append(f"&#{name};")

    def _flush_line(self) -> None:
        cleaned = clean_html_text("".join(self._current_buf))
        if cleaned:
            self._current_lines.append(cleaned)
        self._current_buf = []


def _extract_record_id_from_href(href: str) -> str:
    if not href:
        return ""
    query_by_name = parse_qs(urlsplit(href).query)
    for param_name in ("provider_id", "facility_id", "id"):
        vals = query_by_name.get(param_name)
        if vals and vals[0].strip():
            return vals[0].strip()
    return ""


_HEADER_ROW_CELLS = frozenset(
    {
        ("name", "practice name", "location", "specialty"),
        ("provider name", "practice name", "location", "specialty"),
        ("facility name", "location", "specialty"),
        ("facility name", "practice name", "location", "specialty"),
    }
)


def _is_non_data_table_row(cells: list[list[str]], href: str) -> bool:
    if href:
        return False
    flat_cells = tuple(" ".join(cell).strip().lower() for cell in cells)
    if all(not cell for cell in flat_cells):
        return True
    if flat_cells in _HEADER_ROW_CELLS:
        return True
    if len(flat_cells) == 1:
        text_val = flat_cells[0]
        return any(
            marker in text_val for marker in ("no matching records", "did not return any results", "no results found")
        )
    return False


def _build_search_row(kind: str, cells: list[list[str]], href: str) -> NamciSearchRow | None:
    if _is_non_data_table_row(cells, href):
        return None
    if kind == "provider":
        require(len(cells) >= 4, "apn_namci_directory_provider_row_invalid")
        display_name = " ".join(cells[0])
        practice_name = " ".join(cells[1])
        locations = tuple(cells[2])
        specialty = " ".join(cells[3])
        record_id = _extract_record_id_from_href(href)
        require(bool(record_id and display_name), "apn_namci_directory_provider_row_invalid")
        return NamciSearchRow(
            kind="provider",
            record_id=record_id,
            display_name=display_name,
            practice_name=practice_name,
            locations=locations,
            specialty=specialty,
            profile_path=href,
        )
    require(len(cells) >= 3, "apn_namci_directory_facility_row_invalid")
    display_name = " ".join(cells[0])
    require(bool(display_name), "apn_namci_directory_facility_row_invalid")
    if len(cells) >= 4:
        practice_name = " ".join(cells[1])
        locations = tuple(cells[2])
        specialty = " ".join(cells[3])
    else:
        practice_name = display_name
        locations = tuple(cells[1])
        specialty = " ".join(cells[2])
    record_id = _extract_record_id_from_href(href)
    profile_path = href if record_id else ""
    if not record_id:
        inline_key = "|".join((display_name.lower(), ",".join(locations).lower(), specialty.lower()))
        record_id = "inline-" + hashlib.sha256(inline_key.encode("utf-8")).hexdigest()[:16]
    return NamciSearchRow(
        kind="facility",
        record_id=record_id,
        display_name=display_name,
        practice_name=practice_name,
        locations=locations,
        specialty=specialty,
        profile_path=profile_path,
    )


def parse_search_results_html(html_text: str, *, kind: str) -> tuple[NamciSearchRow, ...]:
    """Parse NAMCI provider or facility search result HTML, failing closed on unexpected markup."""
    defaults = _kind_defaults(kind)
    fixed_html = _NBSP_RE.sub(" ", html_text or "")
    parser = _SearchResultsTableParser()
    parser.feed(fixed_html)
    parser.close()
    has_empty_marker = (
        defaults["no_results_marker"] in fixed_html or "Your search did not return any results" in fixed_html
    )
    if not parser.has_results_table:
        require(has_empty_marker, "apn_namci_directory_results_html_invalid")
        return ()
    search_rows: list[NamciSearchRow] = []
    for cells, href in parser.parsed_rows:
        built = _build_search_row(kind, cells, href)
        if built is not None:
            search_rows.append(built)
    if not search_rows:
        require(has_empty_marker, "apn_namci_directory_results_html_invalid")
    return tuple(search_rows)


class _ProfilePageParser(HTMLParser):
    """Parse profile name and multi-location blocks from NAMCI provider or facility profile HTML."""

    def __init__(self, prefix: str):
        super().__init__(convert_charrefs=False)
        self._name_class = f"{prefix}_profile_name"
        self._block_class = f"{prefix}_profile_block"
        self._label_class = f"{prefix}_profile_label"
        self._data_class = f"{prefix}_profile_data"
        self.has_profile_container = False
        self.display_name = ""
        self.blocks: list[list[tuple[str, list[str]]]] = []
        self._div_depth = 0
        self._name_depth: int | None = None
        self._block_depth: int | None = None
        self._name_buf: list[str] = []
        self._current_block: list[tuple[str, list[str]]] = []
        self._label_span_depth = 0
        self._data_span_depth = 0
        self._current_label = ""
        self._label_buf: list[str] = []
        self._data_lines: list[str] = []
        self._data_buf: list[str] = []

    def _start_span(self, classes: set[str]) -> None:
        if self._label_span_depth > 0:
            self._label_span_depth += 1
        elif self._data_span_depth > 0:
            self._data_span_depth += 1
        elif self._label_class in classes:
            self._label_span_depth = 1
            self._label_buf = []
        elif self._data_class in classes:
            self._data_span_depth = 1
            self._data_lines = []
            self._data_buf = []

    def _end_span(self) -> None:
        if self._label_span_depth > 0:
            self._label_span_depth -= 1
            if self._label_span_depth == 0:
                self._current_label = clean_html_text("".join(self._label_buf)).rstrip(":").lower()
            return
        if self._data_span_depth > 0:
            self._data_span_depth -= 1
            if self._data_span_depth == 0:
                self._flush_data_line()
                if self._current_label:
                    self._current_block.append((self._current_label, self._data_lines))

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Track profile container divs, label/data spans, and address line breaks."""
        attr_by_name = {name.lower(): (val or "") for name, val in attrs}
        classes = set(attr_by_name.get("class", "").split())
        lower_tag = tag.lower()
        if lower_tag == "div":
            self._div_depth += 1
            if "com_providersearch_profile" in classes or self._name_class in classes:
                self.has_profile_container = True
            if self._name_class in classes and self._name_depth is None:
                self._name_depth = self._div_depth
                self._name_buf = []
            if self._block_class in classes and self._block_depth is None:
                self._block_depth = self._div_depth
                self._current_block = []
        elif lower_tag == "span" and self._block_depth is not None:
            self._start_span(classes)
        elif lower_tag == "br" and self._data_span_depth > 0:
            self._flush_data_line()

    def handle_endtag(self, tag: str) -> None:
        """Commit profile name, field pairs, and completed location blocks."""
        lower_tag = tag.lower()
        if lower_tag == "span":
            self._end_span()
        elif lower_tag == "div":
            if self._name_depth == self._div_depth:
                self.display_name = clean_html_text("".join(self._name_buf))
                self._name_depth = None
            if self._block_depth == self._div_depth:
                if self._current_block:
                    self.blocks.append(self._current_block)
                self._block_depth = None
                self._label_span_depth = 0
                self._data_span_depth = 0
            self._div_depth = max(0, self._div_depth - 1)

    def handle_data(self, text_chunk: str) -> None:
        """Append raw character text inside active profile elements."""
        if self._name_depth is not None:
            self._name_buf.append(text_chunk)
        elif self._label_span_depth > 0:
            self._label_buf.append(text_chunk)
        elif self._data_span_depth > 0:
            self._data_buf.append(text_chunk)

    def handle_entityref(self, name: str) -> None:
        """Preserve named HTML entities inside profile text."""
        self.handle_data(f"&{name};")

    def handle_charref(self, name: str) -> None:
        """Preserve numeric HTML character references inside profile text."""
        self.handle_data(f"&#{name};")

    def _flush_data_line(self) -> None:
        cleaned = clean_html_text("".join(self._data_buf))
        if cleaned:
            self._data_lines.append(cleaned)
        self._data_buf = []


def _parse_location_lines(lines: list[str]) -> tuple[str, str, str, str, str]:
    if not lines:
        return "", "", "", "", ""
    city, state, postal = parse_city_state_zip(lines[-1])
    if city and state:
        street_lines = lines[:-1]
    else:
        street_lines = lines
    street_1 = street_lines[0] if street_lines else ""
    street_2 = ", ".join(street_lines[1:]) if len(street_lines) > 1 else ""
    return street_1, street_2, city, state, postal


def _profile_location_from_block(block_fields: list[tuple[str, list[str]]]) -> NamciProfileLocation | None:
    fields_by_label = {label: lines for label, lines in block_fields}
    practice_name = " ".join(fields_by_label.get("practice name", ()))
    location_lines = list(fields_by_label.get("location", ()))
    phone = format_phone(" ".join(fields_by_label.get("phone", ())))
    specialty = " ".join(fields_by_label.get("specialty", ()))
    street_1, street_2, city, state, postal = _parse_location_lines(location_lines)
    if not (street_1 or (city and state)):
        return None
    if state and _STATE_RE.fullmatch(state) is None:
        state = ""
    return NamciProfileLocation(
        practice_name=practice_name,
        street_1=street_1,
        street_2=street_2,
        city=city,
        state=state,
        postal_code=postal,
        phone=phone,
        specialty=specialty,
    )


def parse_profile_html(html_text: str, *, kind: str, record_id: str) -> NamciProfile:
    """Parse a NAMCI provider or facility profile page into structured address blocks."""
    _kind_defaults(kind)
    fixed_html = _NBSP_RE.sub(" ", html_text or "")
    parser = _ProfilePageParser("provider" if kind == "provider" else "facility")
    parser.feed(fixed_html)
    parser.close()
    require(parser.has_profile_container and bool(parser.display_name), "apn_namci_directory_profile_html_invalid")
    locations = tuple(
        loc for block_fields in parser.blocks if (loc := _profile_location_from_block(block_fields)) is not None
    )
    return NamciProfile(
        kind=kind,
        record_id=record_id,
        display_name=parser.display_name,
        locations=locations,
    )
