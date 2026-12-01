# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities, request contracts, and strict HTML parsing for Principal Dental."""

from __future__ import annotations

import hashlib
import html as html_lib
import math
import re
from dataclasses import dataclass
from urllib.parse import urlencode

from process.vsp_directory_contract import canonical_json

ORG_NAME = "Principal Dental"
PREFIX = "principal_directory"
URN = "principal"
COVERAGE_MODE = "first_party_dental_zcta_cover"
SOURCE_ID = "principal-dental-directory"
ENTRY_ID = "principal-dental-provider-directory"
ADAPTER_ID = "principal-dental-directory-html-v1"
TRANSPORT = "principal_dental_directory_html"
API_BASE = "https://principal.go2dental.com/"
ENDPOINT_SCOPE = API_BASE.rstrip("/")
SEARCH_PATH = "/member/dental_search/proxlist.cgi"
REFERER_PATH = "/member/dental_search/searchprov.cgi"
SEARCH_URL = ENDPOINT_SCOPE + SEARCH_PATH
REFERER_URL = ENDPOINT_SCOPE + REFERER_PATH
PLAN_NUMBER_NATIONAL = "9"
DEFAULT_PAGE_LIMIT = 2000
MAX_WINDOW_PAGES = 4
MAX_WINDOW_CARDS = DEFAULT_PAGE_LIMIT * MAX_WINDOW_PAGES
MIN_RADIUS = 1
MAX_RADIUS = 50
MAX_FRONTIER_RADIUS = 150
MAX_RESPONSE_BYTES = 32 * 1024 * 1024
MIN_REQUEST_INTERVAL = 0.5
DIRECT_CONCURRENCY = 2
INITIAL_PROXY_CONCURRENCY = 4
MAX_PROXY_CONCURRENCY = 12
MAX_REQUESTS_PER_SECOND = 16.0
PROXY_RATE_PER_SLOT = 1.5
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0
MAX_UNGEOCODABLE_ZIPS = 500
RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

NETWORK_SPECS = (
    ("ppo", "principal-network-ppo", "The Principal Plan Dental Network"),
    ("pos", "principal-network-pos", "Principal POS Plan"),
    ("fdh-epo", "principal-network-fdh-epo", "First Dental Health EPO"),
    ("diversified", "principal-network-diversified", "Diversified Dental Services"),
    ("dentanet", "principal-network-dentanet", "DentaNet"),
)
NETWORK_NAME_BY_SLUG = {slug: display for slug, _org_id, display in NETWORK_SPECS}
NETWORK_ORG_ID_BY_SLUG = {slug: org_id for slug, org_id, _display in NETWORK_SPECS}

SPECIALTY_NUCC_BY_LABEL = {
    "general dentist": ("1223G0001X", "General Practice"),
    "general dentistry": ("1223G0001X", "General Practice"),
    "endodontist": ("1223E0200X", "Endodontics"),
    "endodontics": ("1223E0200X", "Endodontics"),
    "oral surgeon": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "oral surgery": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "oral and maxillofacial surgery": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "orthodontist": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "orthodontics": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "pedodontist": ("1223P0221X", "Pediatric Dentistry"),
    "pediatric dentistry": ("1223P0221X", "Pediatric Dentistry"),
    "pedodontist/pediatric dentistry": ("1223P0221X", "Pediatric Dentistry"),
    "periodontist": ("1223P0300X", "Periodontics"),
    "periodontics": ("1223P0300X", "Periodontics"),
    "prosthodontist": ("1223P0700X", "Prosthodontics"),
    "prosthodontics": ("1223P0700X", "Prosthodontics"),
    "oral radiology": ("1223D0008X", "Oral and Maxillofacial Radiology"),
    "oral and maxillofacial radiology": ("1223D0008X", "Oral and Maxillofacial Radiology"),
    "oral pathology": ("1223P0106X", "Oral and Maxillofacial Pathology"),
    "oral and maxillofacial pathology": ("1223P0106X", "Oral and Maxillofacial Pathology"),
    "dental public health": ("1223D0001X", "Dental Public Health"),
    "dental anesthesiology": ("1223D0004X", "Dentist Anesthesiologist"),
    "dentist anesthesiologist": ("1223D0004X", "Dentist Anesthesiologist"),
    "orofacial pain": ("1223X2210X", "Orofacial Pain"),
    "oral medicine": ("122300000X", "Dentist"),
}

_ZIP5_RE = re.compile(r"[0-9]{5}")
_DIGITS_RE = re.compile(r"[0-9]+")
_HIDDEN_INPUT_RE = re.compile(
    r"""<input\b[^>]*\btype=["']hidden["'][^>]*\bname=["']([^"']+)["'][^>]*\bvalue=["']([^"']*)["'][^>]*>"""
    r"""|<input\b[^>]*\bname=["']([^"']+)["'][^>]*\bvalue=["']([^"']*)["'][^>]*\btype=["']hidden["'][^>]*>""",
    re.IGNORECASE,
)
_LAST_UPDATED_RE = re.compile(r"Our directory was last updated\s+([A-Za-z]+\s+\d{1,2},\s+\d{4})", re.IGNORECASE)
_BOX_SPLIT_TOKEN = "<!-- dentist listing box -->"
_BOX_END_TOKEN = "<!-- end dentist listing box -->"
_FLAG_BLOCK_RE = re.compile(
    r"pfg_prov_id:\s*([0-9]+)\s*<br\s*/?>\s*"
    r"location_id:\s*([0-9]+)\s*<br\s*/?>\s*"
    r"ppd_only:\s*([0-9]+)\s*<br\s*/?>\s*"
    r"clmsort:\s*([^\s<]+)\s*<br\s*/?>\s*"
    r"withclaim:\s*([^\s<]+)\s*<br\s*/?>\s*"
    r"ppd_flag:\s*([0-9]+)\s*<br\s*/?>\s*"
    r"fdh_epo_flag:\s*([0-9]+)\s*<br\s*/?>\s*"
    r"pos_flag:\s*([A-Za-z]+)\s*<br\s*/?>\s*"
    r"premier_flag:\s*([0-9]+)\s*<br\s*/?>\s*"
    r"div_flag:\s*([0-9]+)\s*<br\s*/?>\s*"
    r"dentanet_flag:\s*([0-9]+)",
    re.IGNORECASE | re.DOTALL,
)
_DISTANCE_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s+miles away", re.IGNORECASE)
_PROVNAME_RE = re.compile(
    r'<span\s+class=["\']provname["\']>(.*?)</span>\s*</b>\s*<br\s*/?>\s*([^<\n]*)',
    re.IGNORECASE | re.DOTALL,
)
_DSO_ORG_RE = re.compile(r"<p>\s*<b>(.*?)</b>", re.IGNORECASE | re.DOTALL)
_DSO_COUNT_RE = re.compile(r"Dentists\s*\(\s*([0-9]+)\s*\)", re.IGNORECASE)
_DSO_ANCHOR_RE = re.compile(
    r'id=["\']dsopdetail([0-9]+)["\'][^>]*>\s*'
    r'<span\s+id=["\']dsopdetail_txt\1["\']>(.*?)</span>\s*<span\s+id=["\']dsopdetail_icon\1["\']',
    re.IGNORECASE | re.DOTALL,
)
_SPEC_DISP_RE = re.compile(r'<span\s+class=["\']spec_disp["\']>\s*\((.*?)\)\s*</span>', re.IGNORECASE | re.DOTALL)
_PDETAIL_ID_RE = re.compile(r'id=["\']pdetail([0-9]+)["\']', re.IGNORECASE)
_DETAIL_DIV_RE = re.compile(
    r'<div\s+id=["\']divPDetail([0-9]+)["\'][^>]*>(.*?)</div>',
    re.IGNORECASE | re.DOTALL,
)
_ADDR_BLOCK_RE = re.compile(r'<div\s+class=["\']addrblock["\']>(.*?)</div>', re.IGNORECASE | re.DOTALL)
_PHONE_RE = re.compile(r'href=["\']tel://([^"\']+)["\']', re.IGNORECASE)
_CSZ_RE = re.compile(r"^(.+?),\s*([A-Z]{2})\s+([0-9]{5}(?:-[0-9]{4})?)$")
_TAG_RE = re.compile(r"<[^>]+>")
_ANCHOR_RE = re.compile(r"<a\b.*?</a>", re.IGNORECASE | re.DOTALL)
_BR_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_GENDER_LINE_RE = re.compile(r"Gender:\s*([^<\r\n]*)", re.IGNORECASE)
_LANG_LINE_RE = re.compile(r"Languages spoken:\s*([^<\r\n]*)", re.IGNORECASE)
_NPI_LINE_RE = re.compile(r"NPI:\s*([^<\r\n]*)", re.IGNORECASE)
_HANDICAP_LINE_RE = re.compile(r"Handicap accessible:\s*([^<\r\n]*)", re.IGNORECASE)
_MIDWAY_LAT = 25.799851
_MIDWAY_LNG = -170.244131


class PrincipalDirectoryError(ValueError):
    """Expose static Principal directory errors without URLs, credentials or provider data."""


def require(condition, code):
    """Reject invalid source evidence before it can enter a candidate dataset."""
    if not condition:
        raise PrincipalDirectoryError(code)


@dataclass(frozen=True)
class PrincipalNetworkFlags:
    """Explicit network participation flags embedded on each Principal directory card."""

    ppd_only: str
    ppd_flag: str
    fdh_epo_flag: str
    pos_flag: str
    premier_flag: str
    div_flag: str
    dentanet_flag: str

    def active_network_accepting(self) -> dict[str, bool]:
        """Map every active canonical network slug to its accepting-new-patients boolean."""
        active_by_slug: dict[str, bool] = {}
        has_ppd = self.ppd_flag in {"1", "2"}
        has_fdh = self.fdh_epo_flag in {"1", "2"}
        has_prem = self.premier_flag in {"1", "2"}
        has_div = self.div_flag in {"1", "2"}
        has_dnet = self.dentanet_flag in {"1", "2"}
        has_pos = self.pos_flag.upper() == "Y"
        any_accepting = any(
            flag == "2"
            for flag in (self.ppd_flag, self.fdh_epo_flag, self.premier_flag, self.div_flag, self.dentanet_flag)
        )
        if has_ppd or has_fdh or has_prem or has_div or has_dnet or has_pos:
            active_by_slug["ppo"] = self.ppd_flag == "2" if has_ppd else any_accepting
        if has_pos:
            active_by_slug["pos"] = any_accepting
        if has_fdh:
            active_by_slug["fdh-epo"] = self.fdh_epo_flag == "2"
        if has_div:
            active_by_slug["diversified"] = self.div_flag == "2"
        if has_dnet:
            active_by_slug["dentanet"] = self.dentanet_flag == "2"
        return active_by_slug


@dataclass(frozen=True)
class PrincipalDsoMember:
    """One clinician listed inside a DSO / group rollup card."""

    dso_member_id: str
    display_name: str
    specialties: tuple[str, ...]
    gender: str
    languages: tuple[str, ...]
    npi: str
    handicap_accessible: bool | None


@dataclass(frozen=True)
class PrincipalProviderCard:
    """One parsed card from a proxlist.cgi response (either individual or DSO rollup)."""

    pfg_prov_id: str
    location_id: str
    flags: PrincipalNetworkFlags
    distance_miles: float
    is_accepting_new_patients: bool | None
    is_dso: bool
    display_name: str
    specialties: tuple[str, ...]
    detail_id: str
    address_lines: tuple[str, ...]
    city: str
    state: str
    postal_code: str
    phone: str
    gender: str
    languages: tuple[str, ...]
    npi: str
    handicap_accessible: bool | None
    dso_members: tuple[PrincipalDsoMember, ...]


@dataclass(frozen=True)
class PrincipalSearchPage:
    """Validated parsed response from one proxlist.cgi page."""

    query_zip: str
    miles: int
    pagenum: int
    pagelimit: int
    total_pages: int
    max_cards: int
    real_count: int
    origin_lat: float | None
    origin_lng: float | None
    last_updated: str
    cards: tuple[PrincipalProviderCard, ...]


def search_form_fields(
    zip_code: str,
    radius: int,
    *,
    pagenum: int = 1,
    pagelimit: int = DEFAULT_PAGE_LIMIT,
    plan_number: str = PLAN_NUMBER_NATIONAL,
) -> dict[str, str]:
    """Build canonical POST form fields for one proxlist.cgi page."""
    require(type(zip_code) is str and _ZIP5_RE.fullmatch(zip_code) is not None, "principal_search_zip_invalid")
    require(type(radius) is int and MIN_RADIUS <= radius <= MAX_FRONTIER_RADIUS, "principal_search_radius_invalid")
    require(type(pagenum) is int and pagenum >= 1, "principal_search_page_invalid")
    require(type(pagelimit) is int and 1 <= pagelimit <= 5000, "principal_search_pagelimit_invalid")
    return {
        "searchtype": "byprox",
        "leftnav": "FALSE",
        "zip": zip_code,
        "miles": str(radius),
        "plan_number": plan_number,
        "spec_code": "",
        "dentname": "",
        "sorttype": "bydist",
        "pagelimit": str(pagelimit),
        "maxlimit": str(pagelimit),
        "pagenum": str(pagenum),
        "JS": "Y",
    }


def encoded_search_body(
    zip_code: str,
    radius: int,
    *,
    pagenum: int = 1,
    pagelimit: int = DEFAULT_PAGE_LIMIT,
) -> str:
    """Encode POST form body deterministically."""
    fields_by_name = search_form_fields(zip_code, radius, pagenum=pagenum, pagelimit=pagelimit)
    return urlencode(sorted(fields_by_name.items()))


def request_signature(
    zip_code: str,
    radius: int,
    *,
    pagenum: int = 1,
    pagelimit: int = DEFAULT_PAGE_LIMIT,
) -> str:
    """Build a stable canonical descriptor string for one proxlist.cgi POST request."""
    return f"{SEARCH_URL}?{encoded_search_body(zip_code, radius, pagenum=pagenum, pagelimit=pagelimit)}"


def request_key(signature: str) -> str:
    """Hash a canonical request signature for indexed SQLite lookup."""
    require(type(signature) is str and signature.startswith(SEARCH_URL + "?"), "principal_request_signature_invalid")
    return hashlib.sha256(signature.encode("utf-8")).hexdigest()


def is_midway_fallback(latitude: float | None, longitude: float | None) -> bool:
    """Detect Principal's unknown-ZIP fallback geocode near Midway Atoll."""
    if latitude is None or longitude is None:
        return True
    return abs(latitude - _MIDWAY_LAT) < 0.05 and abs(longitude - _MIDWAY_LNG) < 0.05


def _clean_html_text(fragment: str) -> str:
    stripped = _TAG_RE.sub("", fragment)
    return " ".join(html_lib.unescape(stripped).split())


def _parse_optional_float(raw_text: str | None) -> float | None:
    if not raw_text:
        return None
    try:
        parsed = float(raw_text.strip())
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _parse_int_field(hidden_by_name: dict[str, str], field: str, *, default: int | None = None) -> int:
    raw_text = hidden_by_name.get(field)
    if raw_text is None or not raw_text.strip():
        if default is not None:
            return default
        raise PrincipalDirectoryError("principal_response_metadata_missing")
    cleaned = raw_text.strip()
    require(cleaned.isdigit(), "principal_response_metadata_invalid")
    return int(cleaned)


def _extract_hidden_inputs(html_text: str) -> dict[str, str]:
    hidden_by_name: dict[str, str] = {}
    for match in _HIDDEN_INPUT_RE.finditer(html_text):
        name = match.group(1) or match.group(3)
        val = match.group(2) if match.group(1) is not None else match.group(4)
        if name and name not in hidden_by_name:
            hidden_by_name[name] = html_lib.unescape(val or "").strip()
    return hidden_by_name


def _parse_languages(raw_text: str) -> tuple[str, ...]:
    cleaned = _clean_html_text(raw_text)
    if not cleaned or cleaned.lower() == "unknown":
        return ()
    languages: list[str] = []
    for piece in cleaned.split(","):
        token = " ".join(piece.split()).strip()
        if token and token.lower() != "unknown" and token not in languages:
            languages.append(token)
    return tuple(languages)


def _parse_specialties(raw_text: str) -> tuple[str, ...]:
    cleaned = _clean_html_text(raw_text)
    if not cleaned:
        return ()
    specialties: list[str] = []
    for piece in cleaned.split(","):
        token = " ".join(piece.split()).strip()
        if token and token not in specialties:
            specialties.append(token)
    return tuple(specialties)


def _parse_handicap(raw_text: str) -> bool | None:
    lowered = _clean_html_text(raw_text).lower()
    if lowered == "yes":
        return True
    if lowered == "no":
        return False
    return None


def _parse_detail_fields(detail_html: str) -> tuple[str, tuple[str, ...], str, bool | None]:
    gender_match = _GENDER_LINE_RE.search(detail_html)
    lang_match = _LANG_LINE_RE.search(detail_html)
    npi_match = _NPI_LINE_RE.search(detail_html)
    handicap_match = _HANDICAP_LINE_RE.search(detail_html)
    gender = _clean_html_text(gender_match.group(1)) if gender_match else ""
    if gender.lower() == "unknown":
        gender = ""
    languages = _parse_languages(lang_match.group(1)) if lang_match else ()
    raw_npi = _clean_html_text(npi_match.group(1)) if npi_match else ""
    npi_digits = "".join(_DIGITS_RE.findall(raw_npi))
    handicap = _parse_handicap(handicap_match.group(1)) if handicap_match else None
    return gender, languages, npi_digits, handicap


def _parse_address(card_html: str) -> tuple[tuple[str, ...], str, str, str]:
    addr_match = _ADDR_BLOCK_RE.search(card_html)
    require(addr_match is not None, "principal_card_address_missing")
    stripped_links = _ANCHOR_RE.sub("", addr_match.group(1))
    parts = [cleaned for piece in _BR_RE.split(stripped_links) if (cleaned := _clean_html_text(piece))]
    require(len(parts) >= 2, "principal_card_address_invalid")
    csz_match = _CSZ_RE.match(parts[-1])
    require(csz_match is not None, "principal_card_csz_invalid")
    city, state, postal_code = csz_match.group(1).strip(), csz_match.group(2).strip(), csz_match.group(3).strip()
    street_lines = tuple(parts[:-1])
    require(bool(street_lines) and bool(city) and len(state) == 2, "principal_card_address_invalid")
    return street_lines, city, state, postal_code


def _parse_dso_members(card_html: str, detail_by_id: dict[str, str]) -> tuple[PrincipalDsoMember, ...]:
    count_match = _DSO_COUNT_RE.search(card_html)
    members: list[PrincipalDsoMember] = []
    for anchor_match in _DSO_ANCHOR_RE.finditer(card_html):
        member_id = anchor_match.group(1)
        body = anchor_match.group(2)
        spec_match = _SPEC_DISP_RE.search(body)
        specialties = _parse_specialties(spec_match.group(1)) if spec_match else ()
        name_html = _SPEC_DISP_RE.sub("", body)
        display_name = _clean_html_text(name_html)
        require(bool(display_name), "principal_dso_member_name_missing")
        detail_html = detail_by_id.get(member_id, "")
        gender, languages, npi_digits, handicap = _parse_detail_fields(detail_html)
        members.append(
            PrincipalDsoMember(
                dso_member_id=member_id,
                display_name=display_name,
                specialties=specialties,
                gender=gender,
                languages=languages,
                npi=npi_digits,
                handicap_accessible=handicap,
            )
        )
    if count_match is not None:
        expected_count = int(count_match.group(1))
        require(len(members) == expected_count, "principal_dso_member_count_mismatch")
    require(bool(members), "principal_dso_members_empty")
    return tuple(members)


def _parse_card_flags(card_html: str) -> tuple[str, str, PrincipalNetworkFlags]:
    flag_match = _FLAG_BLOCK_RE.search(card_html)
    require(flag_match is not None, "principal_card_flags_missing")
    (
        pfg_prov_id,
        location_id,
        ppd_only,
        _clmsort,
        _withclaim,
        ppd_flag,
        fdh_epo_flag,
        pos_flag,
        premier_flag,
        div_flag,
        dentanet_flag,
    ) = flag_match.groups()
    flags = PrincipalNetworkFlags(
        ppd_only=ppd_only,
        ppd_flag=ppd_flag,
        fdh_epo_flag=fdh_epo_flag,
        pos_flag=pos_flag.upper(),
        premier_flag=premier_flag,
        div_flag=div_flag,
        dentanet_flag=dentanet_flag,
    )
    return pfg_prov_id, location_id, flags


def _parse_card_common(card_html: str) -> dict:
    pfg_prov_id, location_id, flags = _parse_card_flags(card_html)
    dist_match = _DISTANCE_RE.search(card_html)
    require(dist_match is not None, "principal_card_distance_missing")
    is_accepting: bool | None = None
    if "Not accepting new patients" in card_html:
        is_accepting = False
    elif "Accepting new patients" in card_html:
        is_accepting = True
    street_lines, city, state, postal_code = _parse_address(card_html)
    phone_match = _PHONE_RE.search(card_html)
    return {
        "pfg_prov_id": pfg_prov_id,
        "location_id": location_id,
        "flags": flags,
        "distance_miles": float(dist_match.group(1)),
        "is_accepting_new_patients": is_accepting,
        "address_lines": street_lines,
        "city": city,
        "state": state,
        "postal_code": postal_code,
        "phone": _clean_html_text(phone_match.group(1)) if phone_match else "",
    }


def _parse_dso_card(card_html: str, common_by_field: dict, detail_by_id: dict[str, str]) -> PrincipalProviderCard:
    org_match = _DSO_ORG_RE.search(card_html)
    require(org_match is not None, "principal_dso_name_missing")
    display_name = _clean_html_text(org_match.group(1))
    require(bool(display_name), "principal_dso_name_missing")
    members = _parse_dso_members(card_html, detail_by_id)
    return PrincipalProviderCard(
        **common_by_field,
        is_dso=True,
        display_name=display_name,
        specialties=(),
        detail_id="",
        gender="",
        languages=(),
        npi="",
        handicap_accessible=members[0].handicap_accessible if members else None,
        dso_members=members,
    )


def _parse_single_card(card_html: str) -> PrincipalProviderCard:
    """Parse one individual or DSO rollup listing box from proxlist.cgi HTML."""
    common_by_field = _parse_card_common(card_html)
    detail_by_id = {match.group(1): match.group(2) for match in _DETAIL_DIV_RE.finditer(card_html)}
    if 'id="listprov' in card_html or "id='listprov" in card_html:
        return _parse_dso_card(card_html, common_by_field, detail_by_id)
    name_match = _PROVNAME_RE.search(card_html)
    require(name_match is not None, "principal_card_name_missing")
    display_name = _clean_html_text(name_match.group(1))
    require(bool(display_name), "principal_card_name_missing")
    pdetail_match = _PDETAIL_ID_RE.search(card_html)
    detail_id = pdetail_match.group(1) if pdetail_match else ""
    detail_html = detail_by_id.get(detail_id, "") if detail_id else (next(iter(detail_by_id.values()), ""))
    gender, languages, npi_digits, handicap = _parse_detail_fields(detail_html)
    return PrincipalProviderCard(
        **common_by_field,
        is_dso=False,
        display_name=display_name,
        specialties=_parse_specialties(name_match.group(2)),
        detail_id=detail_id,
        gender=gender,
        languages=languages,
        npi=npi_digits,
        handicap_accessible=handicap,
        dso_members=(),
    )


def decode_html_bytes(raw_bytes: bytes) -> str:
    """Decode ISO-8859-1/CP1252 or UTF-8 HTML payloads cleanly."""
    try:
        return raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        return raw_bytes.decode("cp1252", errors="replace")


def parse_search_html(
    html_text: str,
    *,
    expected_zip: str,
    expected_miles: int,
    expected_pagenum: int,
) -> PrincipalSearchPage:
    """Parse and strictly validate one proxlist.cgi HTML page."""
    require(isinstance(html_text, str) and len(html_text) > 100, "principal_response_html_empty")
    require("name='max_g2dcnt'" in html_text or 'name="max_g2dcnt"' in html_text, "principal_response_form_missing")
    hidden_by_name = _extract_hidden_inputs(html_text)
    max_cards = _parse_int_field(hidden_by_name, "max_g2dcnt")
    real_count = _parse_int_field(hidden_by_name, "real_g2dcnt")
    pagenum = _parse_int_field(hidden_by_name, "pagenum")
    pagelimit = _parse_int_field(hidden_by_name, "pagelimit")
    total_pages = _parse_int_field(hidden_by_name, "totalpages", default=0)
    returned_zip = hidden_by_name.get("zip", "").strip()
    returned_miles = _parse_int_field(hidden_by_name, "miles")
    require(returned_zip == expected_zip, "principal_response_zip_mismatch")
    require(returned_miles == expected_miles, "principal_response_miles_mismatch")
    require(pagenum == expected_pagenum, "principal_response_page_mismatch")
    origin_lat = _parse_optional_float(hidden_by_name.get("lat"))
    origin_lng = _parse_optional_float(hidden_by_name.get("lng"))
    updated_match = _LAST_UPDATED_RE.search(html_text)
    last_updated = updated_match.group(1).strip() if updated_match else ""
    raw_chunks = html_text.split(_BOX_SPLIT_TOKEN)[1:]
    parsed_cards: list[PrincipalProviderCard] = []
    for chunk in raw_chunks:
        end_pos = chunk.find(_BOX_END_TOKEN)
        card_body = chunk[:end_pos] if end_pos != -1 else chunk
        parsed_cards.append(_parse_single_card(card_body))
    if max_cards == 0:
        require(len(parsed_cards) == 0, "principal_response_card_count_mismatch")
    else:
        expected_slice = min(pagelimit, max(0, max_cards - (pagenum - 1) * pagelimit))
        require(len(parsed_cards) == expected_slice, "principal_response_card_count_mismatch")
    return PrincipalSearchPage(
        query_zip=returned_zip,
        miles=returned_miles,
        pagenum=pagenum,
        pagelimit=pagelimit,
        total_pages=total_pages,
        max_cards=max_cards,
        real_count=real_count,
        origin_lat=origin_lat,
        origin_lng=origin_lng,
        last_updated=last_updated,
        cards=tuple(parsed_cards),
    )


def card_provenance_key(card: PrincipalProviderCard) -> tuple[str, str]:
    """Return the stable publisher key (pfg_prov_id, location_id) for one card."""
    return card.pfg_prov_id, card.location_id


def canonical_card_digest(card: PrincipalProviderCard) -> str:
    """Hash stable card fields for deterministic conflict checks."""
    return hashlib.sha256(
        canonical_json(
            {
                "pfg_prov_id": card.pfg_prov_id,
                "location_id": card.location_id,
                "is_dso": card.is_dso,
                "display_name": card.display_name,
            }
        ).encode("utf-8")
    ).hexdigest()
