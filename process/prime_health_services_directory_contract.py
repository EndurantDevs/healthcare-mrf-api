# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, multi-network request contracts, spatial circle cover, and payload validation."""

from __future__ import annotations

import csv
import json
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

OWNER_ID = "prime-health-services"
SOURCE_ID = "prime-health-services-directory"
ENTRY_ID = "prime-health-services-provider-directory"
ORG_NAME = "Prime Health Services"
PREFIX = "prime_health_services_directory"
URN = "prime-health-services"
ADAPTER_ID = "prime-health-services-directory-json-v1"
TRANSPORT = "prime_health_services_directory_json"
COVERAGE_MODE = "first_party_national_ppo_multi_network_directory"

PUBLISHER_HOST = "phs-scus-prod-as-cws-api.azurewebsites.net"
ENDPOINT_SCOPE = f"https://{PUBLISHER_HOST}"
SEARCH_URL = f"{ENDPOINT_SCOPE}/api/search/providers"
ALLOWED_HOSTS = frozenset({PUBLISHER_HOST})
PAYER_ORG_ID = "prime-health-services-payer"
PAYER_ORG_NAME = "Prime Health Services"
REQUIRES_PROXY = False

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

USER_AGENT = "Mozilla/5.0 (compatible; HealthPortaProviderDirectory/1.0)"
REQUEST_TIMEOUT_SECONDS = 60
MAX_RESPONSE_BYTES = 128 * 1024 * 1024
MAX_TEXT_LENGTH = 4096
MIN_RADIUS_MILES = 1
MAX_RADIUS_MILES = 100
INITIAL_CONCURRENCY = 5
MIN_CONCURRENCY = 1
MAX_CONCURRENCY = 6
MAX_CIRCLE_RETRIES = 2
MAX_ORIGIN_REQUESTS = 50_000

RADIUS_LADDER = (100, 50, 25, 12, 6, 3, 1)
COVER_RADIUS_BY_QUERY_RADIUS = {
    100: 90.0,
    50: 45.0,
    25: 22.0,
    12: 10.0,
    6: 5.0,
    3: 2.5,
    1: 1.0,
}
DENSE_METRO_START_RADIUS = 25
DENSE_METRO_PROXIMITY_MILES = 45.0
DENSE_CIRCLE_ZIP_THRESHOLD = 800

DENSE_METRO_ANCHORS = (
    ("New York", 40.7128, -74.0060),
    ("Los Angeles", 34.0522, -118.2437),
    ("Chicago", 41.8781, -87.6298),
    ("San Francisco", 37.7749, -122.4194),
    ("Houston", 29.7604, -95.3698),
    ("Dallas", 32.7767, -96.7970),
    ("Miami", 25.7617, -80.1918),
    ("Washington DC", 38.9072, -77.0369),
    ("Boston", 42.3601, -71.0589),
    ("Philadelphia", 39.9526, -75.1652),
    ("Atlanta", 33.7490, -84.3880),
    ("Seattle", 47.6062, -122.3321),
)

_TERRITORY_STATE_CODES = frozenset({"PR", "VI", "GU", "AS", "MP"})
_STATE_RE = re.compile(r"^[A-Z]{2}$")
_ZIP5_RE = re.compile(r"^\d{5}$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_EARTH_RADIUS_MILES = 3958.7613


@dataclass(frozen=True)
class PrimeHealthNetworkSpec:
    """Published Prime Health Services network request identity and Plan-Net Organization mapping."""

    slug: str
    product: str
    client_slug: str
    directory_id: int | None
    network_org_id: str
    display_name: str
    state_filter: frozenset[str] | None = None


NETWORK_SPECS = (
    PrimeHealthNetworkSpec(
        slug="B",
        product="B",
        client_slug="search",
        directory_id=None,
        network_org_id="prime-health-group-health-ppo",
        display_name="Prime Health Group Health Broad-Based PPO",
    ),
    PrimeHealthNetworkSpec(
        slug="L",
        product="L",
        client_slug="search",
        directory_id=None,
        network_org_id="prime-health-group-health-l-ppo",
        display_name="Prime Health Group Health Secondary PPO",
    ),
    PrimeHealthNetworkSpec(
        slug="W",
        product="W",
        client_slug="search",
        directory_id=None,
        network_org_id="prime-health-workers-comp-ppo",
        display_name="Prime Health Workers' Compensation PPO",
    ),
    PrimeHealthNetworkSpec(
        slug="C",
        product="C",
        client_slug="search",
        directory_id=None,
        network_org_id="prime-health-auto-ppo",
        display_name="Prime Health Auto Liability PPO",
    ),
    PrimeHealthNetworkSpec(
        slug="T",
        product="T",
        client_slug="search",
        directory_id=None,
        network_org_id="prime-health-texas-hcn",
        display_name="Prime Health Texas HCN",
        state_filter=frozenset({"TX"}),
    ),
    PrimeHealthNetworkSpec(
        slug="PON",
        product="B",
        client_slug="primehealthpon",
        directory_id=2293,
        network_org_id="prime-health-pon",
        display_name="Prime Health PON (Health2Business)",
    ),
)

NETWORK_SPECS_BY_SLUG = {spec.slug: spec for spec in NETWORK_SPECS}


class PrimeHealthServicesDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider data."""


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise PrimeHealthServicesDirectoryError(code)


def network_spec_for_slug(slug: str) -> PrimeHealthNetworkSpec:
    """Look up a configured Prime Health Services network specification by its slug."""
    spec = NETWORK_SPECS_BY_SLUG.get(slug)
    require(spec is not None, "prime_health_services_directory_network_unknown")
    assert spec is not None
    return spec


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting approved Prime Health Services hosts."""
    require(type(raw_url) is str and bool(raw_url), "prime_health_services_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "prime_health_services_directory_url_invalid",
    )
    return raw_url


def build_request_headers(network_spec: PrimeHealthNetworkSpec) -> dict[str, str]:
    """Build required JSON API and client-slug origin headers for one Prime Health network."""
    origin = f"https://{network_spec.client_slug}.primehealthservices.com"
    return {
        "User-Agent": USER_AGENT,
        "Content-Type": "application/json",
        "Accept": "application/json",
        "X-Client-Slug": network_spec.client_slug,
        "Origin": origin,
        "Referer": f"{origin}/",
    }


@dataclass(frozen=True)
class PrimeHealthZipPoint:
    """Validated US ZIP centroid with all six location fields required by the upstream API."""

    zip_code: str
    city: str
    state: str
    latitude: float
    longitude: float

    @property
    def display_name(self) -> str:
        """Format the upstream displayName string as 'City, ST ZIP'."""
        return f"{self.city}, {self.state} {self.zip_code}"


@dataclass(frozen=True)
class PrimeHealthSearchCircle:
    """One deterministic geographic search circle assigned to a Prime Health network."""

    circle_id: str
    network_slug: str
    center: PrimeHealthZipPoint
    radius_miles: int
    cover_radius_miles: float
    member_zips: tuple[str, ...]
    parent_circle_id: str = ""


@dataclass(frozen=True)
class PrimeHealthProviderEntry:
    """Validated provider-location entry returned by /api/search/providers."""

    location_id: int
    provider_type: str
    facility_name: str
    groups: tuple[str, ...]
    tax_ids: tuple[str, ...]
    npis: tuple[str, ...]
    address1: str
    address2: str
    city: str
    state: str
    postal_code: str
    county: str
    phone: str
    fax: str
    latitude: float | None
    longitude: float | None
    taxonomy_type: str
    type_classification: str
    specialization: str
    is_preferred: bool


@dataclass(frozen=True)
class PrimeHealthSearchResponse:
    """Validated JSON response document from one /api/search/providers POST."""

    directory_name: str
    entries: tuple[PrimeHealthProviderEntry, ...]


def build_search_body(
    point: PrimeHealthZipPoint,
    network_spec: PrimeHealthNetworkSpec,
    radius_miles: int,
) -> dict[str, object]:
    """Build the exact JSON POST body including all six mandatory location fields."""
    require(
        type(radius_miles) is int and MIN_RADIUS_MILES <= radius_miles <= MAX_RADIUS_MILES,
        "prime_health_services_directory_radius_invalid",
    )
    require(
        bool(point.city)
        and _STATE_RE.fullmatch(point.state) is not None
        and _ZIP5_RE.fullmatch(point.zip_code) is not None
        and math.isfinite(point.latitude)
        and -90.0 <= point.latitude <= 90.0
        and math.isfinite(point.longitude)
        and -180.0 <= point.longitude <= 180.0,
        "prime_health_services_directory_location_invalid",
    )
    return {
        "location": {
            "latitude": point.latitude,
            "longitude": point.longitude,
            "displayName": point.display_name,
            "zipCode": point.zip_code,
            "city": point.city,
            "state": point.state,
        },
        "product": network_spec.product,
        "directoryId": network_spec.directory_id,
        "radiusMiles": radius_miles,
        "specialties": [],
        "keyword": None,
        "taxId": None,
        "npi": None,
        "address": None,
    }


def haversine_miles(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute great-circle distance in statute miles between two WGS84 coordinates."""
    rlat1, rlon1, rlat2, rlon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    dlat = rlat2 - rlat1
    dlon = rlon2 - rlon1
    half_chord = math.sin(dlat / 2.0) ** 2 + math.cos(rlat1) * math.cos(rlat2) * math.sin(dlon / 2.0) ** 2
    return _EARTH_RADIUS_MILES * 2.0 * math.asin(min(1.0, math.sqrt(half_chord)))


def _default_support_zip_dir() -> Path:
    return Path(__file__).resolve().parent.parent / "support" / "zip"


def _parse_valid_coord(raw_lat: str, raw_lon: str) -> tuple[float, float] | None:
    try:
        latitude = float(raw_lat)
        longitude = float(raw_lon)
    except ValueError, TypeError:
        return None
    if not (math.isfinite(latitude) and math.isfinite(longitude)):
        return None
    if not (-90.0 <= latitude <= 90.0 and -180.0 <= longitude <= 180.0):
        return None
    return latitude, longitude


def _ingest_primary_zip_csv(points_by_zip: dict[str, PrimeHealthZipPoint], csv_path: Path) -> None:
    require(csv_path.is_file(), "prime_health_services_directory_zip_table_missing")
    with csv_path.open("r", newline="", encoding="utf-8") as handle:
        for entry_map in csv.DictReader(handle):
            raw_zip = (entry_map.get("zipcode") or "").strip()
            zip_code = raw_zip.zfill(5) if raw_zip.isascii() and raw_zip.isdigit() else ""
            state = (entry_map.get("state_code") or "").strip().upper()
            city = " ".join((entry_map.get("place") or "").split())
            coords = _parse_valid_coord(entry_map.get("latitude") or "", entry_map.get("longitude") or "")
            if coords is None or _ZIP5_RE.fullmatch(zip_code) is None or _STATE_RE.fullmatch(state) is None:
                continue
            if not city or zip_code in points_by_zip:
                continue
            points_by_zip[zip_code] = PrimeHealthZipPoint(
                zip_code=zip_code,
                city=city,
                state=state,
                latitude=coords[0],
                longitude=coords[1],
            )


def _ingest_territory_zip_csv(points_by_zip: dict[str, PrimeHealthZipPoint], csv_path: Path) -> None:
    if not csv_path.is_file():
        return
    with csv_path.open("r", newline="", encoding="utf-8") as handle:
        for entry_map in csv.DictReader(handle):
            state = (entry_map.get("PHYSICAL STATE") or "").strip().upper()
            if state not in _TERRITORY_STATE_CODES:
                continue
            raw_zip = (entry_map.get("DELIVERY ZIPCODE") or entry_map.get("PHYSICAL ZIP") or "").strip()
            zip_code = raw_zip.zfill(5) if raw_zip.isascii() and raw_zip.isdigit() else ""
            city = " ".join((entry_map.get("PHYSICAL CITY") or "").split()).title()
            coords = _parse_valid_coord(entry_map.get("latitude") or "", entry_map.get("longitude") or "")
            if coords is None or _ZIP5_RE.fullmatch(zip_code) is None or not city or zip_code in points_by_zip:
                continue
            points_by_zip[zip_code] = PrimeHealthZipPoint(
                zip_code=zip_code,
                city=city,
                state=state,
                latitude=coords[0],
                longitude=coords[1],
            )


def load_zip_points(
    *,
    zip_csv_path: Path | None = None,
    territory_csv_path: Path | None = None,
    state_filter: frozenset[str] | None = None,
) -> tuple[PrimeHealthZipPoint, ...]:
    """Load deterministic US + DC + territory ZIP centroids with full city/state metadata."""
    support_dir = _default_support_zip_dir()
    primary_path = support_dir / "zipcodes.us.csv" if zip_csv_path is None else Path(zip_csv_path)
    supplement_path = support_dir / "zip_codes_list.csv" if territory_csv_path is None else Path(territory_csv_path)
    points_by_zip: dict[str, PrimeHealthZipPoint] = {}
    _ingest_primary_zip_csv(points_by_zip, primary_path)
    _ingest_territory_zip_csv(points_by_zip, supplement_path)
    ordered_points = [
        points_by_zip[zip_key]
        for zip_key in sorted(points_by_zip)
        if state_filter is None or points_by_zip[zip_key].state in state_filter
    ]
    require(bool(ordered_points), "prime_health_services_directory_zip_table_empty")
    return tuple(ordered_points)


def next_subdivision_radius(radius_miles: int) -> int | None:
    """Return the next smaller query radius in the adaptive subdivision ladder, or None at floor."""
    for idx, step_radius in enumerate(RADIUS_LADDER):
        if radius_miles > step_radius:
            return step_radius
        if radius_miles == step_radius:
            return RADIUS_LADDER[idx + 1] if idx + 1 < len(RADIUS_LADDER) else None
    return None


def _cover_radius_for_query(radius_miles: int) -> float:
    if radius_miles in COVER_RADIUS_BY_QUERY_RADIUS:
        return COVER_RADIUS_BY_QUERY_RADIUS[radius_miles]
    return max(1.0, float(radius_miles) * 0.9)


def _cell_center_index(
    zip_points: Sequence[PrimeHealthZipPoint],
    member_indices: Sequence[int],
    is_covered_flags: list[bool],
) -> int | None:
    uncovered_indices = [idx for idx in member_indices if not is_covered_flags[idx]]
    if not uncovered_indices:
        return None
    mean_lat = sum(zip_points[idx].latitude for idx in uncovered_indices) / len(uncovered_indices)
    mean_lon = sum(zip_points[idx].longitude for idx in uncovered_indices) / len(uncovered_indices)
    return min(
        uncovered_indices,
        key=lambda idx: (
            haversine_miles(mean_lat, mean_lon, zip_points[idx].latitude, zip_points[idx].longitude),
            zip_points[idx].zip_code,
        ),
    )


def _collect_covered_indices(
    zip_points: Sequence[PrimeHealthZipPoint],
    center_idx: int,
    grid_by_cell: dict[tuple[int, int], list[int]],
    is_covered_flags: list[bool],
    *,
    cell_deg: float,
    cover_radius_miles: float,
) -> list[int]:
    center = zip_points[center_idx]
    gx = math.floor(center.latitude / cell_deg)
    gy = math.floor(center.longitude / cell_deg)
    lat_span = math.ceil(cover_radius_miles / (69.0 * cell_deg)) + 1
    cos_lat = max(0.05, math.cos(math.radians(center.latitude)))
    lon_span = math.ceil(cover_radius_miles / (69.0 * cos_lat * cell_deg)) + 1
    hit_indices: list[int] = []
    for dx in range(-lat_span, lat_span + 1):
        for dy in range(-lon_span, lon_span + 1):
            for candidate_idx in grid_by_cell.get((gx + dx, gy + dy), ()):
                if is_covered_flags[candidate_idx]:
                    continue
                candidate = zip_points[candidate_idx]
                if haversine_miles(center.latitude, center.longitude, candidate.latitude, candidate.longitude) <= (
                    cover_radius_miles
                ):
                    is_covered_flags[candidate_idx] = True
                    hit_indices.append(candidate_idx)
    if not is_covered_flags[center_idx]:
        is_covered_flags[center_idx] = True
        hit_indices.append(center_idx)
    return hit_indices


def compute_circle_cover(
    zip_points: Sequence[PrimeHealthZipPoint],
    *,
    network_slug: str,
    radius_miles: int = 100,
    parent_circle_id: str = "",
) -> tuple[PrimeHealthSearchCircle, ...]:
    """Compute a deterministic greedy covering circle set guaranteeing 100% ZIP coverage."""
    require(bool(zip_points), "prime_health_services_directory_zip_table_empty")
    require(
        type(radius_miles) is int and MIN_RADIUS_MILES <= radius_miles <= MAX_RADIUS_MILES,
        "prime_health_services_directory_radius_invalid",
    )
    cover_radius = _cover_radius_for_query(radius_miles)
    cell_deg = max(0.05, cover_radius / 69.0)
    grid_by_cell: dict[tuple[int, int], list[int]] = {}
    for idx, point in enumerate(zip_points):
        cell_key = (math.floor(point.latitude / cell_deg), math.floor(point.longitude / cell_deg))
        grid_by_cell.setdefault(cell_key, []).append(idx)

    is_covered_flags = [False] * len(zip_points)
    ordered_cells = sorted(grid_by_cell.items(), key=lambda entry: (-len(entry[1]), entry[0]))
    circles: list[PrimeHealthSearchCircle] = []

    for _cell_key, member_indices in ordered_cells:
        while True:
            center_idx = _cell_center_index(zip_points, member_indices, is_covered_flags)
            if center_idx is None:
                break
            hit_indices = _collect_covered_indices(
                zip_points,
                center_idx,
                grid_by_cell,
                is_covered_flags,
                cell_deg=cell_deg,
                cover_radius_miles=cover_radius,
            )
            center = zip_points[center_idx]
            member_zips = tuple(sorted(zip_points[idx].zip_code for idx in hit_indices))
            circles.append(
                PrimeHealthSearchCircle(
                    circle_id=f"{network_slug}|r{radius_miles}|{center.zip_code}",
                    network_slug=network_slug,
                    center=center,
                    radius_miles=radius_miles,
                    cover_radius_miles=cover_radius,
                    member_zips=member_zips,
                    parent_circle_id=parent_circle_id,
                )
            )

    require(all(is_covered_flags), "prime_health_services_directory_cover_incomplete")
    return tuple(circles)


def is_dense_metro_circle(circle: PrimeHealthSearchCircle) -> bool:
    """Report whether a large circle overlaps a high-density top metro or exceeds the ZIP threshold."""
    if len(circle.member_zips) >= DENSE_CIRCLE_ZIP_THRESHOLD:
        return True
    for _metro_name, metro_lat, metro_lon in DENSE_METRO_ANCHORS:
        distance = haversine_miles(circle.center.latitude, circle.center.longitude, metro_lat, metro_lon)
        if distance <= DENSE_METRO_PROXIMITY_MILES:
            return True
    return False


def build_initial_network_circles(
    zip_points: Sequence[PrimeHealthZipPoint],
    network_spec: PrimeHealthNetworkSpec,
    *,
    is_presplit_dense_metros: bool = True,
) -> tuple[PrimeHealthSearchCircle, ...]:
    """Plan the deterministic initial covering circles for one network (TX-only for T)."""
    scoped_points = tuple(
        point for point in zip_points if network_spec.state_filter is None or point.state in network_spec.state_filter
    )
    require(bool(scoped_points), "prime_health_services_directory_zip_table_empty")
    points_by_zip = {point.zip_code: point for point in scoped_points}
    coarse_circles = compute_circle_cover(scoped_points, network_slug=network_spec.slug, radius_miles=100)
    if not is_presplit_dense_metros:
        return coarse_circles

    planned_circles: list[PrimeHealthSearchCircle] = []
    for circle in coarse_circles:
        if is_dense_metro_circle(circle):
            member_points = [points_by_zip[zip_code] for zip_code in circle.member_zips]
            planned_circles.extend(
                compute_circle_cover(
                    member_points,
                    network_slug=network_spec.slug,
                    radius_miles=DENSE_METRO_START_RADIUS,
                    parent_circle_id=circle.circle_id,
                )
            )
        else:
            planned_circles.append(circle)
    return tuple(planned_circles)


def _clean_text(entry_by_field: dict[str, object], field: str) -> str:
    raw_field = entry_by_field.get(field)
    if raw_field is None:
        return ""
    require(
        type(raw_field) is str and len(raw_field) <= MAX_TEXT_LENGTH,
        "prime_health_services_directory_text_invalid",
    )
    cleaned = _CONTROL_CHARS_RE.sub(" ", raw_field).strip()
    return " ".join(cleaned.split())


def _clean_string_list(entry_by_field: dict[str, object], field: str) -> tuple[str, ...]:
    raw_list = entry_by_field.get(field)
    if raw_list is None:
        return ()
    require(type(raw_list) is list, "prime_health_services_directory_list_invalid")
    cleaned_set: set[str] = set()
    for element in raw_list:
        if element is None:
            continue
        require(
            type(element) is str and len(element) <= MAX_TEXT_LENGTH,
            "prime_health_services_directory_text_invalid",
        )
        normalized = " ".join(_CONTROL_CHARS_RE.sub(" ", element).split())
        if normalized:
            cleaned_set.add(normalized)
    return tuple(sorted(cleaned_set))


def _clean_digit_codes(entry_by_field: dict[str, object], field: str, expected_length: int) -> tuple[str, ...]:
    raw_entries = _clean_string_list(entry_by_field, field)
    normalized_set: set[str] = set()
    for raw_code in raw_entries:
        digits = re.sub(r"\D", "", raw_code)
        if len(digits) == expected_length:
            normalized_set.add(digits)
    return tuple(sorted(normalized_set))


def normalize_postal_code(raw_postal: str) -> str:
    """Normalize a US postal code into 5-digit or 9-digit hyphenated form."""
    digits = re.sub(r"\D", "", raw_postal or "")
    if len(digits) >= 9:
        return f"{digits[:5]}-{digits[5:9]}"
    if len(digits) >= 5:
        return digits[:5]
    return digits


def format_phone(raw_phone: str) -> str:
    """Format a 10-digit US telephone or fax number cleanly while preserving non-standard text."""
    digits = re.sub(r"\D", "", raw_phone or "")
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:10]}"
    return (raw_phone or "").strip()


def _optional_coordinate(entry_by_field: dict[str, object], field: str, *, bound: float) -> float | None:
    raw_coord = entry_by_field.get(field)
    if raw_coord is None:
        return None
    require(type(raw_coord) in (int, float), "prime_health_services_directory_coord_invalid")
    coord = float(raw_coord)
    if not (math.isfinite(coord) and -bound <= coord <= bound):
        return None
    return coord


def _is_optional_flag(entry_by_field: dict[str, object], field: str) -> bool:
    raw_flag = entry_by_field.get(field)
    if raw_flag is None:
        return False
    require(type(raw_flag) is bool, "prime_health_services_directory_flag_invalid")
    return raw_flag


def _parse_provider_entry(raw_entry: object) -> PrimeHealthProviderEntry:
    require(type(raw_entry) is dict, "prime_health_services_directory_entry_invalid")
    location_id = raw_entry.get("locationId")
    require(type(location_id) is int and location_id > 0, "prime_health_services_directory_location_id_invalid")
    return PrimeHealthProviderEntry(
        location_id=location_id,
        provider_type=_clean_text(raw_entry, "providerType"),
        facility_name=_clean_text(raw_entry, "facilityName"),
        groups=_clean_string_list(raw_entry, "groups"),
        tax_ids=_clean_digit_codes(raw_entry, "taxIds", 9),
        npis=_clean_digit_codes(raw_entry, "npis", 10),
        address1=_clean_text(raw_entry, "address1"),
        address2=_clean_text(raw_entry, "address2"),
        city=_clean_text(raw_entry, "city"),
        state=_clean_text(raw_entry, "state").upper(),
        postal_code=normalize_postal_code(_clean_text(raw_entry, "zip")),
        county=_clean_text(raw_entry, "county"),
        phone=format_phone(_clean_text(raw_entry, "phone")),
        fax=format_phone(_clean_text(raw_entry, "fax")),
        latitude=_optional_coordinate(raw_entry, "latitude", bound=90.0),
        longitude=_optional_coordinate(raw_entry, "longitude", bound=180.0),
        taxonomy_type=_clean_text(raw_entry, "taxonomyType"),
        type_classification=_clean_text(raw_entry, "typeClassification"),
        specialization=_clean_text(raw_entry, "specialization"),
        is_preferred=_is_optional_flag(raw_entry, "isPreferred"),
    )


def _reject_nonfinite(token: str) -> None:
    raise PrimeHealthServicesDirectoryError(f"prime_health_services_directory_nonfinite_json:{token}")


def parse_search_response(raw_bytes: bytes) -> PrimeHealthSearchResponse:
    """Validate and parse one JSON response from /api/search/providers."""
    require(
        type(raw_bytes) is bytes and 0 < len(raw_bytes) <= MAX_RESPONSE_BYTES,
        "prime_health_services_directory_response_empty",
    )
    try:
        decoded_text = raw_bytes.decode("utf-8")
        document_by_field = json.loads(decoded_text, parse_constant=_reject_nonfinite)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PrimeHealthServicesDirectoryError("prime_health_services_directory_response_not_json") from error

    require(type(document_by_field) is dict, "prime_health_services_directory_response_invalid")
    raw_entries = document_by_field.get("results")
    require(type(raw_entries) is list, "prime_health_services_directory_response_invalid")
    directory_name = _clean_text(document_by_field, "directoryName")
    entries = tuple(_parse_provider_entry(entry_map) for entry_map in raw_entries)
    return PrimeHealthSearchResponse(directory_name=directory_name, entries=entries)
