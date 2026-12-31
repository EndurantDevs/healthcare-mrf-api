# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, HTML/GeoJSON parsing, and payload validation for Willamette Dental."""

from __future__ import annotations

import html
import json
import math
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

OWNER_ID = "willamette-dental"
SOURCE_ID = "willamette-dental-directory"
ENTRY_ID = "willamette-dental-provider-directory"
ORG_NAME = "Willamette Dental"
PREFIX = "willamette_dental_directory"
URN = "willamette-dental"
ADAPTER_ID = "willamette-dental-directory-html-v1"
TRANSPORT = "willamette_dental_directory_html"
COVERAGE_MODE = "first_party_dental_group_directory"
IS_FIRST_PARTY_OPERATOR = True

PUBLISHER_HOST = "locations.willamettedental.com"
ENDPOINT_SCOPE = f"https://{PUBLISHER_HOST}"
LOCATIONS_ROOT_URL = f"{ENDPOINT_SCOPE}/"
OFFICE_SITEMAP_URL = f"{ENDPOINT_SCOPE}/app_office-sitemap.xml"
PROVIDER_SITEMAP_URL = f"{ENDPOINT_SCOPE}/app_provider-sitemap.xml"
ALLOWED_HOSTS = frozenset({PUBLISHER_HOST})

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

GROUP_NETWORK_SLUG = "willamette-dental-group"
GROUP_NETWORK_ORG_ID = "willamette-dental-group-network"
GROUP_NETWORK_NAME = "Willamette Dental Group"

OHP_NETWORK_SLUG = "willamette-dental-ohp"
OHP_NETWORK_ORG_ID = "willamette-dental-ohp-network"
OHP_NETWORK_NAME = "Willamette Dental Oregon Health Plan"

NETWORK_SPECS = (
    (GROUP_NETWORK_SLUG, GROUP_NETWORK_ORG_ID, GROUP_NETWORK_NAME),
    (OHP_NETWORK_SLUG, OHP_NETWORK_ORG_ID, OHP_NETWORK_NAME),
)

SPECIALTY_NUCC_BY_LABEL: dict[str, tuple[str, str]] = {
    "general dentist": ("1223G0001X", "General Practice"),
    "orthodontist": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "endodontist": ("1223E0200X", "Endodontics"),
    "periodontist": ("1223P0300X", "Periodontics"),
    "oral surgeon": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "pediatric dentist": ("1223P0221X", "Pediatric Dentistry"),
    "denturist": ("122400000X", "Denturist"),
}

USER_AGENT = "Mozilla/5.0 (compatible; HealthPortaProviderDirectory/1.0)"
REQUEST_TIMEOUT_SECONDS = 30
MAX_PAGE_BYTES = 4 * 1024 * 1024
MAX_CONCURRENCY = 6
MAX_FETCH_ATTEMPTS = 3
MIN_EXPECTED_STATES = 3
MIN_EXPECTED_OFFICES = 35
MIN_EXPECTED_PROVIDERS = 100
MAX_TEXT_LENGTH = 4096

_STATE_RE = re.compile(r"^[A-Z]{2}$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_TAG_RE = re.compile(r"<[^>]+>")
_SITEMAP_LOC_RE = re.compile(r"<loc>\s*([^<]+?)\s*</loc>", re.IGNORECASE)
_LD_JSON_RE = re.compile(
    r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
_PROVIDER_NAME_RE = re.compile(
    r'class="provider__name"[^>]*>\s*<a[^>]*href="([^"]+)"[^>]*>(.*?)</a>',
    re.IGNORECASE | re.DOTALL,
)
_PROVIDER_JOB_RE = re.compile(
    r'class="provider__job-title"[^>]*>\s*<p[^>]*>(.*?)</p>',
    re.IGNORECASE | re.DOTALL,
)
_PROVIDER_LANG_RE = re.compile(
    r'class="provider__languages"[^>]*>.*?<span[^>]*>(.*?)</span>',
    re.IGNORECASE | re.DOTALL,
)
_DATA_ID_NPI_RE = re.compile(r'data-id="(\d{10})"')
_MEDICAID_LIST_RE = re.compile(
    r"<h2[^>]*>\s*Medicaid\s*</h2>\s*<ul[^>]*>(.*?)</ul>",
    re.IGNORECASE | re.DOTALL,
)
_LANGUAGES_LIST_RE = re.compile(
    r"<h2[^>]*>\s*Languages\s+Spoken\s*</h2>\s*<ul[^>]*>(.*?)</ul>",
    re.IGNORECASE | re.DOTALL,
)
_LIST_ITEM_RE = re.compile(r"<li[^>]*>(.*?)</li>", re.IGNORECASE | re.DOTALL)
_TAIL_ADDRESS_RE = re.compile(
    r",?\s*([^,]+?),?\s*([A-Z]{2})\s+(\d{5}(?:-\d{4})?)\s*$",
    re.IGNORECASE,
)
_USA_SUFFIX_RE = re.compile(r",?\s*(?:USA|United States)\s*$", re.IGNORECASE)
_DAY_CODE_BY_NAME = {
    "monday": "mon",
    "tuesday": "tue",
    "wednesday": "wed",
    "thursday": "thu",
    "friday": "fri",
    "saturday": "sat",
    "sunday": "sun",
}


class WillametteDentalDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider data."""


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise WillametteDentalDirectoryError(code)


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting approved Willamette Dental hosts."""
    require(type(raw_url) is str and bool(raw_url), "willamette_dental_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "willamette_dental_directory_url_invalid",
    )
    return raw_url


def clean_html_text(raw_text: str) -> str:
    """Strip HTML markup, decode entities, and collapse whitespace."""
    if not raw_text:
        return ""
    stripped = _TAG_RE.sub(" ", raw_text)
    unescaped = html.unescape(stripped)
    cleaned = _CONTROL_CHARS_RE.sub(" ", unescaped).strip()
    collapsed = " ".join(cleaned.split())
    require(len(collapsed) <= MAX_TEXT_LENGTH, "willamette_dental_directory_text_invalid")
    return collapsed


def clean_json_text(entry_by_field: dict[str, object], field: str) -> str:
    """Validate and trim a bounded optional string field on a JSON object."""
    raw_field = entry_by_field.get(field)
    if raw_field is None:
        return ""
    require(
        type(raw_field) is str and len(raw_field) <= MAX_TEXT_LENGTH,
        "willamette_dental_directory_text_invalid",
    )
    unescaped = html.unescape(raw_field)
    cleaned = _CONTROL_CHARS_RE.sub(" ", unescaped).strip()
    return " ".join(cleaned.split())


def normalize_postal_code(raw_postal: str) -> str:
    """Normalize a US postal code into 5-digit or ZIP+4 form."""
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


def split_languages(raw_values: list[str] | tuple[str, ...]) -> tuple[str, ...]:
    """Split comma-separated language strings into sorted deduplicated language labels."""
    languages_by_key: dict[str, str] = {}
    for raw_value in raw_values:
        for part in (raw_value or "").split(","):
            cleaned = clean_html_text(part)
            if cleaned and cleaned.lower() not in languages_by_key:
                languages_by_key[cleaned.lower()] = cleaned
    return tuple(sorted(languages_by_key.values()))


def url_slug(raw_url: str) -> str:
    """Extract the final path segment slug from a validated Willamette Dental URL."""
    parts = urlsplit(validated_url(raw_url))
    segments = [segment for segment in parts.path.split("/") if segment]
    require(bool(segments), "willamette_dental_directory_slug_invalid")
    return segments[-1].lower()


def split_office_address(
    raw_address: str, fallback_city: str, fallback_state: str, fallback_zip: str
) -> tuple[str, str, str, str]:
    """Extract street address, city, state, and postal code from a full office address string."""
    trimmed = _USA_SUFFIX_RE.sub("", (raw_address or "").strip()).strip(" ,")
    city = (fallback_city or "").strip()
    state = (fallback_state or "").strip().upper()
    postal = normalize_postal_code(fallback_zip)

    match = _TAIL_ADDRESS_RE.search(trimmed)
    if match:
        street = trimmed[: match.start()].strip(" ,")
        parsed_city = match.group(1).strip(" ,")
        parsed_state = match.group(2).strip().upper()
        parsed_postal = normalize_postal_code(match.group(3))
        if parsed_city:
            city = parsed_city
        if _STATE_RE.fullmatch(parsed_state):
            state = parsed_state
        if parsed_postal:
            postal = parsed_postal
    else:
        street = trimmed

    require(
        bool(street) and bool(city) and _STATE_RE.fullmatch(state) is not None and len(postal) >= 5,
        "willamette_dental_directory_address_invalid",
    )
    return street, city, state, postal


@dataclass(frozen=True)
class WillametteOfficeMeta:
    """Office metadata extracted from the APPVars GeoJSON FeatureCollection."""

    office_id: str
    slug: str
    name: str
    url: str
    street: str
    city: str
    state: str
    postal_code: str
    phone: str
    latitude: float | None
    longitude: float | None


@dataclass(frozen=True)
class WillametteOpeningHours:
    """Normalized office opening-hours entry from LocalBusiness JSON-LD."""

    day_code: str
    opens: str
    closes: str


@dataclass(frozen=True)
class WillametteProviderCard:
    """Provider roster card parsed from an office page."""

    url: str
    slug: str
    display_name: str
    specialty: str
    npi: str
    languages: tuple[str, ...]


@dataclass(frozen=True)
class WillametteProviderProfile:
    """Supplemental provider attributes parsed from a provider profile page."""

    url: str
    slug: str
    npi: str
    languages: tuple[str, ...]
    accepts_ohp: bool
    ohp_accepting_new_patients: bool | None


def _reject_nonfinite(token: str) -> None:
    raise WillametteDentalDirectoryError(f"willamette_dental_directory_nonfinite_json:{token}")


def _extract_app_vars_json(root_html: str) -> dict[str, object]:
    marker = "var APPVars"
    idx = root_html.find(marker)
    require(idx != -1, "willamette_dental_directory_appvars_missing")
    brace_start = root_html.find("{", idx)
    require(brace_start != -1, "willamette_dental_directory_appvars_missing")
    try:
        parsed, _ = json.JSONDecoder(parse_constant=_reject_nonfinite).raw_decode(root_html, brace_start)
    except json.JSONDecodeError as error:
        raise WillametteDentalDirectoryError("willamette_dental_directory_appvars_invalid") from error
    require(type(parsed) is dict, "willamette_dental_directory_appvars_invalid")
    return parsed


def _parse_coordinates(raw_geometry: object) -> tuple[float | None, float | None]:
    if type(raw_geometry) is not dict:
        return None, None
    coords = raw_geometry.get("coordinates")
    if type(coords) is not list or len(coords) != 2:
        return None, None
    lon_raw, lat_raw = coords[0], coords[1]
    if not isinstance(lon_raw, (int, float)) or isinstance(lon_raw, bool):
        return None, None
    if not isinstance(lat_raw, (int, float)) or isinstance(lat_raw, bool):
        return None, None
    lon, lat = float(lon_raw), float(lat_raw)
    if not (math.isfinite(lon) and math.isfinite(lat)):
        return None, None
    if not (-180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0) or (lon == 0.0 and lat == 0.0):
        return None, None
    return lat, lon


def parse_locations_root(root_html: str) -> tuple[WillametteOfficeMeta, ...]:
    """Parse all Willamette Dental offices from the root locations page APPVars GeoJSON."""
    require(type(root_html) is str and bool(root_html), "willamette_dental_directory_root_empty")
    app_vars = _extract_app_vars_json(root_html)
    collection = app_vars.get("app_offices")
    require(
        type(collection) is dict
        and collection.get("type") == "FeatureCollection"
        and type(collection.get("features")) is list
        and len(collection["features"]) > 0,
        "willamette_dental_directory_offices_missing",
    )

    offices_by_id: dict[str, WillametteOfficeMeta] = {}
    for feature in collection["features"]:
        require(type(feature) is dict, "willamette_dental_directory_office_invalid")
        props = feature.get("properties")
        require(type(props) is dict, "willamette_dental_directory_office_invalid")
        raw_id = props.get("id")
        require(
            type(raw_id) is int and raw_id > 0,
            "willamette_dental_directory_office_id_invalid",
        )
        office_id = str(raw_id)
        office_url = validated_url(clean_json_text(props, "url"))
        office_name = clean_json_text(props, "name")
        require(bool(office_name), "willamette_dental_directory_office_name_invalid")
        street, city, state, postal = split_office_address(
            clean_json_text(props, "address"),
            clean_json_text(props, "city"),
            clean_json_text(props, "state"),
            clean_json_text(props, "zip"),
        )
        lat, lon = _parse_coordinates(feature.get("geometry"))
        offices_by_id[office_id] = WillametteOfficeMeta(
            office_id=office_id,
            slug=url_slug(office_url),
            name=office_name,
            url=office_url,
            street=street,
            city=city,
            state=state,
            postal_code=postal,
            phone=format_phone(clean_json_text(props, "phone")),
            latitude=lat,
            longitude=lon,
        )
    return tuple(sorted(offices_by_id.values(), key=lambda office: (office.state, office.slug, office.office_id)))


def parse_sitemap_urls(sitemap_xml: str) -> tuple[str, ...]:
    """Parse and validate all <loc> URLs from a Willamette Dental XML sitemap."""
    require(type(sitemap_xml) is str and "<urlset" in sitemap_xml, "willamette_dental_directory_sitemap_invalid")
    urls = {validated_url(html.unescape(match.group(1).strip())) for match in _SITEMAP_LOC_RE.finditer(sitemap_xml)}
    return tuple(sorted(urls))


def _parse_opening_hours(office_html: str) -> tuple[WillametteOpeningHours, ...]:
    hours_by_day: dict[str, WillametteOpeningHours] = {}
    for match in _LD_JSON_RE.finditer(office_html):
        try:
            ld_map = json.loads(match.group(1))
        except json.JSONDecodeError:
            continue
        if type(ld_map) is not dict or ld_map.get("@type") != "LocalBusiness":
            continue
        specs = ld_map.get("openingHoursSpecification")
        if type(specs) is not list:
            continue
        for spec in specs:
            if type(spec) is not dict:
                continue
            raw_day = str(spec.get("dayOfWeek") or "").strip().lower()
            day_code = _DAY_CODE_BY_NAME.get(raw_day)
            opens = str(spec.get("opens") or "").strip()
            closes = str(spec.get("closes") or "").strip()
            if (
                day_code
                and re.fullmatch(r"\d{2}:\d{2}(?::\d{2})?", opens)
                and re.fullmatch(r"\d{2}:\d{2}(?::\d{2})?", closes)
            ):
                hours_by_day[day_code] = WillametteOpeningHours(
                    day_code=day_code,
                    opens=opens if len(opens) == 8 else f"{opens}:00",
                    closes=closes if len(closes) == 8 else f"{closes}:00",
                )
    day_order = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
    return tuple(hours_by_day[code] for code in day_order if code in hours_by_day)


def parse_office_page(
    office_html: str,
) -> tuple[tuple[WillametteProviderCard, ...], tuple[WillametteOpeningHours, ...]]:
    """Extract provider cards and opening hours from a Willamette Dental office HTML page."""
    require(type(office_html) is str and bool(office_html), "willamette_dental_directory_office_page_empty")
    hours = _parse_opening_hours(office_html)
    sec_start = office_html.find('id="office-providers"')
    if sec_start == -1:
        return (), hours
    sec_end = office_html.find("</section>", sec_start)
    section = office_html[sec_start:sec_end] if sec_end != -1 else office_html[sec_start:]

    cards: list[WillametteProviderCard] = []
    seen_urls: set[str] = set()
    for block in section.split('<div class="provider">')[1:]:
        name_match = _PROVIDER_NAME_RE.search(block)
        if not name_match:
            continue
        provider_url = validated_url(html.unescape(name_match.group(1).strip()))
        if provider_url in seen_urls:
            continue
        seen_urls.add(provider_url)
        display_name = clean_html_text(name_match.group(2))
        require(bool(display_name), "willamette_dental_directory_provider_name_invalid")
        job_match = _PROVIDER_JOB_RE.search(block)
        specialty = clean_html_text(job_match.group(1)) if job_match else ""
        npi_match = _DATA_ID_NPI_RE.search(block)
        npi = npi_match.group(1) if npi_match else ""
        lang_match = _PROVIDER_LANG_RE.search(block)
        languages = split_languages([lang_match.group(1)]) if lang_match else ()
        cards.append(
            WillametteProviderCard(
                url=provider_url,
                slug=url_slug(provider_url),
                display_name=display_name,
                specialty=specialty,
                npi=npi,
                languages=languages,
            )
        )
    return tuple(cards), hours


def _parse_medicaid_flags(provider_html: str) -> tuple[bool, bool | None]:
    med_match = _MEDICAID_LIST_RE.search(provider_html)
    if not med_match:
        return False, None
    is_ohp_accepted = False
    is_ohp_accepting_new: bool | None = None
    for item_match in _LIST_ITEM_RE.finditer(med_match.group(1)):
        text_lower = clean_html_text(item_match.group(1)).lower()
        if "accepts oregon health plan" in text_lower:
            is_ohp_accepted = True
        elif "open to new" in text_lower and "oregon health plan" in text_lower:
            is_ohp_accepted = True
            is_ohp_accepting_new = True
        elif "closed to new" in text_lower and "oregon health plan" in text_lower:
            is_ohp_accepted = True
            is_ohp_accepting_new = False
    return is_ohp_accepted, is_ohp_accepting_new


def parse_provider_page(provider_url: str, provider_html: str) -> WillametteProviderProfile:
    """Extract Medicaid/OHP acceptance, languages, and NPI fallback from a provider profile page."""
    valid_url = validated_url(provider_url)
    require(type(provider_html) is str and bool(provider_html), "willamette_dental_directory_provider_page_empty")
    npi_match = _DATA_ID_NPI_RE.search(provider_html)
    npi = npi_match.group(1) if npi_match else ""
    is_ohp_accepted, is_ohp_accepting_new = _parse_medicaid_flags(provider_html)

    lang_values: list[str] = []
    lang_match = _LANGUAGES_LIST_RE.search(provider_html)
    if lang_match:
        lang_values = [item_match.group(1) for item_match in _LIST_ITEM_RE.finditer(lang_match.group(1))]

    return WillametteProviderProfile(
        url=valid_url,
        slug=url_slug(valid_url),
        npi=npi,
        languages=split_languages(lang_values),
        accepts_ohp=is_ohp_accepted,
        ohp_accepting_new_patients=is_ohp_accepting_new,
    )
