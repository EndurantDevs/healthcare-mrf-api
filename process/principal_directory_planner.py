# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive minimal-request US ZCTA + territory cover planner for Principal Dental."""

from __future__ import annotations

import csv
import gzip
import hashlib
import heapq
import math
from dataclasses import dataclass
from functools import cache
from pathlib import Path

from process.principal_directory_contract import (
    MAX_FRONTIER_RADIUS,
    MAX_RADIUS,
    MIN_RADIUS,
    is_midway_fallback,
    require,
)
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import distance_miles

_SUPPORT_ZIP_DIR = Path(__file__).resolve().parents[1] / "support" / "zip"
_DEFAULT_ZCTA_PATH = _SUPPORT_ZIP_DIR / "census-zcta-2024.tsv.gz"
_DEFAULT_TERRITORY_CSV = _SUPPORT_ZIP_DIR / "zip_codes_list.csv"
_SUPPLEMENTAL_TERRITORY_STATES = frozenset({"VI", "AS", "MP"})
_SUPPLEMENTAL_EXTENT_MILES = 15.0
_CELL_DEGREES = 0.5
_MILES_PER_LAT_DEGREE = 69.0
_EXTENT_SCALE = 1.5
CERTIFICATION_PADDING_MILES = 1.5
ORIGIN_GEOCODE_TOLERANCE_BASE_MILES = 25.0
_DENSITY_THRESHOLDS = (
    (12, 50),
    (30, 35),
    (65, 20),
    (130, 10),
    (220, 5),
    (340, 3),
)
_FRONTIER_NEIGHBOR_THRESHOLD = 10


@dataclass(frozen=True)
class ZipPoint:
    """One 5-digit ZCTA/territory interior point and polygon-extent drift bound."""

    zip_code: str
    latitude: float
    longitude: float
    extent_miles: float


def extent_miles_from_area(area_sqmi: float) -> float:
    """Bound interior-point centroid drift from combined land and water area."""
    require(type(area_sqmi) in (int, float) and math.isfinite(area_sqmi) and area_sqmi >= 0, "principal_zcta_invalid")
    return _EXTENT_SCALE * math.sqrt(area_sqmi / math.pi)


def required_self_radius(point: ZipPoint) -> float:
    """Return the modeled extent radius needed to self-certify one origin ZCTA."""
    return point.extent_miles + CERTIFICATION_PADDING_MILES


def _load_census_points(path: Path) -> dict[str, ZipPoint]:
    opener = gzip.open if str(path).endswith(".gz") else open
    points_by_zip: dict[str, ZipPoint] = {}
    with opener(path, "rt", encoding="utf-8", newline="") as stream:
        for csv_entry in csv.DictReader(stream, delimiter="\t"):
            zip_code = (csv_entry.get("zcta5") or "").strip()
            require(
                len(zip_code) == 5 and zip_code.isdigit() and zip_code not in points_by_zip, "principal_zcta_invalid"
            )
            area = float(csv_entry["area_sqmi"])
            latitude = float(csv_entry["lat"])
            longitude = float(csv_entry["lon"])
            require(
                math.isfinite(latitude)
                and math.isfinite(longitude)
                and -90.0 <= latitude <= 90.0
                and -180.0 <= longitude <= 180.0,
                "principal_zcta_invalid",
            )
            points_by_zip[zip_code] = ZipPoint(zip_code, latitude, longitude, extent_miles_from_area(area))
    require(bool(points_by_zip), "principal_zcta_empty")
    return points_by_zip


def _append_supplemental_territories(points_by_zip: dict[str, ZipPoint], territory_path: Path | None) -> None:
    if territory_path is None or not territory_path.is_file():
        return
    with territory_path.open("rt", encoding="utf-8", newline="") as stream:
        for csv_entry in csv.DictReader(stream):
            state_code = (csv_entry.get("PHYSICAL STATE") or "").strip().upper()
            if state_code not in _SUPPLEMENTAL_TERRITORY_STATES:
                continue
            zip_code = (csv_entry.get("DELIVERY ZIPCODE") or "").strip().zfill(5)
            if len(zip_code) != 5 or not zip_code.isdigit() or zip_code in points_by_zip:
                continue
            raw_lat = (csv_entry.get("latitude") or "").strip()
            raw_lng = (csv_entry.get("longitude") or "").strip()
            if not raw_lat or not raw_lng:
                continue
            latitude = float(raw_lat)
            longitude = float(raw_lng)
            if not (math.isfinite(latitude) and math.isfinite(longitude)):
                continue
            points_by_zip[zip_code] = ZipPoint(zip_code, latitude, longitude, _SUPPLEMENTAL_EXTENT_MILES)


@cache
def load_principal_zip_universe(zcta_path=None, territory_path=None) -> tuple[ZipPoint, ...]:
    """Load the packaged Census ZCTAs plus VI/AS/MP territory centroids."""
    resolved_zcta = _DEFAULT_ZCTA_PATH if zcta_path is None else Path(zcta_path)
    resolved_territory = _DEFAULT_TERRITORY_CSV if territory_path is None else Path(territory_path)
    points_by_zip = _load_census_points(resolved_zcta)
    _append_supplemental_territories(points_by_zip, resolved_territory)
    return tuple(points_by_zip[zip_code] for zip_code in sorted(points_by_zip))


def universe_digest(points: tuple[ZipPoint, ...]) -> str:
    """Freeze the exact geographic universe across retries of one capture root."""
    encoded_points = [
        [point.zip_code, round(point.latitude, 6), round(point.longitude, 6), round(point.extent_miles, 4)]
        for point in points
    ]
    return hashlib.sha256(canonical_json(encoded_points).encode("utf-8")).hexdigest()


def initial_radius_for_density(neighbor_count: int, extent_miles: float) -> int:
    """Choose a density-informed starting radius that keeps queries fast and uncapped."""
    chosen = 2
    for threshold, radius in _DENSITY_THRESHOLDS:
        if neighbor_count <= threshold:
            chosen = radius
            break
    if neighbor_count <= _FRONTIER_NEIGHBOR_THRESHOLD:
        needed = math.ceil(extent_miles + CERTIFICATION_PADDING_MILES)
        if needed > chosen:
            chosen = min(MAX_FRONTIER_RADIUS, needed)
    return chosen


def is_origin_geocode_valid(point: ZipPoint, origin_lat: float | None, origin_lng: float | None) -> bool:
    """Verify Principal's returned query origin is genuinely near the requested ZCTA."""
    if is_midway_fallback(origin_lat, origin_lng):
        return False
    drift = distance_miles(point.latitude, point.longitude, origin_lat, origin_lng)
    tolerance = max(ORIGIN_GEOCODE_TOLERANCE_BASE_MILES, point.extent_miles + 10.0)
    return drift <= tolerance


def select_verification_zips(
    points: tuple[ZipPoint, ...],
    queried_zips: set[str],
    *,
    count: int = 60,
    excluded_zips: frozenset[str] | set[str] = frozenset(),
) -> tuple[str, ...]:
    """Select evenly stratified off-plan ZCTAs for post-cover completeness verification."""
    if count <= 0:
        return ()
    ordered_zips = sorted(point.zip_code for point in points if point.zip_code not in excluded_zips)
    candidates = [zip_code for zip_code in ordered_zips if zip_code not in queried_zips]
    if len(candidates) < count:
        candidates.extend(zip_code for zip_code in ordered_zips if zip_code in queried_zips)
    if len(candidates) <= count:
        return tuple(candidates)
    step = len(candidates) / count
    selected_zips: list[str] = []
    seen_zips: set[str] = set()
    for index in range(count):
        candidate = candidates[int(index * step)]
        if candidate not in seen_zips:
            seen_zips.add(candidate)
            selected_zips.append(candidate)
    return tuple(selected_zips)


class _SpatialGrid:
    """Bounded degree-grid index for fast radius lookups across 34k ZCTAs."""

    def __init__(self, points: tuple[ZipPoint, ...]):
        self._cells_by_coord: dict[tuple[int, int], list[ZipPoint]] = {}
        for point in points:
            coord = self._cell(point.latitude, point.longitude)
            self._cells_by_coord.setdefault(coord, []).append(point)

    @staticmethod
    def _cell(latitude: float, longitude: float) -> tuple[int, int]:
        return (math.floor(latitude / _CELL_DEGREES), math.floor(longitude / _CELL_DEGREES))

    def within_point(self, latitude: float, longitude: float, radius_miles: float) -> list[tuple[ZipPoint, float]]:
        """Return all points within radius_miles great-circle distance of (latitude, longitude)."""
        lat_span = math.ceil((radius_miles / _MILES_PER_LAT_DEGREE) / _CELL_DEGREES) + 1
        cos_lat = max(0.05, math.cos(math.radians(latitude)))
        lon_span = math.ceil((radius_miles / (_MILES_PER_LAT_DEGREE * cos_lat)) / _CELL_DEGREES) + 1
        base_lat, base_lon = self._cell(latitude, longitude)
        matches: list[tuple[ZipPoint, float]] = []
        for delta_lat in range(-lat_span, lat_span + 1):
            for delta_lon in range(-lon_span, lon_span + 1):
                for candidate in self._cells_by_coord.get((base_lat + delta_lat, base_lon + delta_lon), ()):
                    dist = distance_miles(latitude, longitude, candidate.latitude, candidate.longitude)
                    if dist <= radius_miles:
                        matches.append((candidate, dist))
        return matches


class PrincipalCoverPlanner:
    """Greedy polygon-extent-aware set-cover planner anchored on returned server coordinates."""

    def __init__(self, points: tuple[ZipPoint, ...]):
        ordered_points = tuple(sorted(points, key=lambda entry: entry.zip_code))
        require(bool(ordered_points), "principal_zcta_empty")
        self.points = ordered_points
        self.points_by_zip = {point.zip_code: point for point in ordered_points}
        self._grid = _SpatialGrid(ordered_points)
        self.uncovered: set[str] = set(self.points_by_zip)
        self.unqueryable: set[str] = set()
        self._exhausted_origins: set[str] = set()
        self.queried: set[str] = set()
        self.radius_by_zip: dict[str, int] = {}
        self._max_radius_by_zip: dict[str, int] = {}
        self._neighbors_by_zip: dict[str, tuple[tuple[str, float], ...]] = {}
        self._heap: list[tuple[int, str]] = []
        self._initialize_geometry()

    def _initialize_geometry(self) -> None:
        for point in self.points:
            n15 = sum(
                1
                for candidate, _dist in self._grid.within_point(point.latitude, point.longitude, 15.0)
                if candidate.zip_code != point.zip_code
            )
            initial = initial_radius_for_density(n15, point.extent_miles)
            self.radius_by_zip[point.zip_code] = initial
            if initial >= 2:
                entries = []
                for candidate, dist in self._grid.within_point(point.latitude, point.longitude, float(initial)):
                    if candidate.zip_code == point.zip_code:
                        continue
                    threshold = dist + candidate.extent_miles + CERTIFICATION_PADDING_MILES
                    if threshold <= initial:
                        entries.append((candidate.zip_code, threshold))
                entries.sort(key=lambda pair: pair[1])
                self._neighbors_by_zip[point.zip_code] = tuple(entries)
            else:
                self._neighbors_by_zip[point.zip_code] = ()
            gain = 1 + len(self._neighbors_by_zip[point.zip_code])
            heapq.heappush(self._heap, (-gain, point.zip_code))

    def _gain(self, zip_code: str) -> int:
        if zip_code not in self.uncovered or zip_code in self.unqueryable or zip_code in self._exhausted_origins:
            return 0
        radius = self.radius_by_zip[zip_code]
        count = 1
        if radius < 2:
            return count
        for neighbor_zip, threshold in self._neighbors_by_zip[zip_code]:
            if threshold > radius:
                break
            if neighbor_zip in self.uncovered:
                count += 1
        return count

    def next_query(self) -> tuple[str, int] | None:
        """Return the next (zip_code, radius) query, or None when all queryable ZCTAs are covered."""
        while self._heap:
            neg_cached, zip_code = heapq.heappop(self._heap)
            if zip_code not in self.uncovered or zip_code in self.unqueryable or zip_code in self._exhausted_origins:
                continue
            actual = self._gain(zip_code)
            if actual == 0:
                continue
            if actual == -neg_cached:
                return zip_code, self.radius_by_zip[zip_code]
            heapq.heappush(self._heap, (-actual, zip_code))
        return None

    def _is_spatially_independent(
        self,
        zip_code: str,
        radius: int,
        in_flight_radius_by_zip: dict[str, int],
    ) -> bool:
        if zip_code in in_flight_radius_by_zip:
            return False
        point = self.points_by_zip[zip_code]
        for other_zip, other_radius in in_flight_radius_by_zip.items():
            other = self.points_by_zip[other_zip]
            min_separation = (
                radius + other_radius + point.extent_miles + other.extent_miles + CERTIFICATION_PADDING_MILES
            )
            if distance_miles(point.latitude, point.longitude, other.latitude, other.longitude) <= min_separation:
                return False
        return True

    def next_independent_query(
        self,
        in_flight_radius_by_zip: dict[str, int],
        *,
        max_scan: int = 256,
    ) -> tuple[str, int] | None:
        """Select the highest-gain uncovered query whose disk cannot overlap any in-flight query."""
        if not in_flight_radius_by_zip:
            return self.next_query()
        deferred_entries: list[tuple[int, str]] = []
        selected = None
        scanned = 0
        try:
            while self._heap and scanned < max_scan:
                neg_cached, zip_code = heapq.heappop(self._heap)
                if (
                    zip_code not in self.uncovered
                    or zip_code in self.unqueryable
                    or zip_code in self._exhausted_origins
                ):
                    continue
                actual = self._gain(zip_code)
                if actual == 0:
                    continue
                if actual != -neg_cached:
                    heapq.heappush(self._heap, (-actual, zip_code))
                    continue
                scanned += 1
                radius = self.radius_by_zip[zip_code]
                if self._is_spatially_independent(zip_code, radius, in_flight_radius_by_zip):
                    selected = (zip_code, radius)
                    break
                deferred_entries.append((-actual, zip_code))
        finally:
            for deferred_entry in deferred_entries:
                heapq.heappush(self._heap, deferred_entry)
        return selected

    def mark_ungeocodable(self, zip_code: str) -> None:
        """Remove an unmapped ZIP from future query selection without certifying neighbors."""
        self.unqueryable.add(zip_code)

    def shrink_radius(self, zip_code: str, failed_radius: int) -> int:
        """Shrink the planned radius after an oversized or timed-out window and requeue."""
        next_radius = max(MIN_RADIUS, failed_radius // 2)
        if next_radius == failed_radius and failed_radius > MIN_RADIUS:
            next_radius = failed_radius - 1
        radius_cap = max(MIN_RADIUS, failed_radius - 1)
        existing_cap = self._max_radius_by_zip.get(zip_code)
        self._max_radius_by_zip[zip_code] = radius_cap if existing_cap is None else min(existing_cap, radius_cap)
        self.radius_by_zip[zip_code] = next_radius
        point = self.points_by_zip[zip_code]
        for candidate, _dist in self._grid.within_point(point.latitude, point.longitude, float(failed_radius)):
            if candidate.zip_code in self.uncovered and self.radius_by_zip[candidate.zip_code] > next_radius:
                self.radius_by_zip[candidate.zip_code] = next_radius
        gain = self._gain(zip_code)
        if gain > 0:
            heapq.heappush(self._heap, (-gain, zip_code))
        return next_radius

    def _can_certify_origin(self, zip_code: str, radius: int, origin_lat: float, origin_lng: float) -> bool:
        origin = self.points_by_zip[zip_code]
        origin_drift = distance_miles(origin_lat, origin_lng, origin.latitude, origin.longitude)
        needed = origin_drift + origin.extent_miles + CERTIFICATION_PADDING_MILES
        if needed <= float(radius):
            return True
        max_allowed = (
            MAX_FRONTIER_RADIUS if len(self._neighbors_by_zip[zip_code]) <= _FRONTIER_NEIGHBOR_THRESHOLD else MAX_RADIUS
        )
        shrunk_cap = self._max_radius_by_zip.get(zip_code)
        if shrunk_cap is not None:
            max_allowed = min(max_allowed, shrunk_cap)
        expanded = math.ceil(needed)
        if expanded > radius and expanded <= max_allowed:
            self.radius_by_zip[zip_code] = expanded
            heapq.heappush(self._heap, (-max(1, self._gain(zip_code)), zip_code))
            return False
        self._exhausted_origins.add(zip_code)
        return False

    def apply_complete_window(
        self,
        zip_code: str,
        radius: int,
        origin_lat: float,
        origin_lng: float,
        *,
        observed_zips: set[str] = frozenset(),
    ) -> set[str]:
        """Certify every ZCTA contained in the verified disk centered at (origin_lat, origin_lng)."""
        self.queried.add(zip_code)
        certified_zips: set[str] = set()
        for candidate, dist in self._grid.within_point(origin_lat, origin_lng, float(radius)):
            if candidate.zip_code in self.uncovered and (
                dist + candidate.extent_miles + CERTIFICATION_PADDING_MILES <= float(radius)
            ):
                certified_zips.add(candidate.zip_code)
        if (
            zip_code in self.uncovered
            and zip_code not in certified_zips
            and self._can_certify_origin(zip_code, radius, origin_lat, origin_lng)
        ):
            certified_zips.add(zip_code)
        for observed_zip in observed_zips:
            if observed_zip not in self.uncovered or observed_zip == zip_code:
                continue
            candidate = self.points_by_zip[observed_zip]
            dist = distance_miles(origin_lat, origin_lng, candidate.latitude, candidate.longitude)
            if dist + candidate.extent_miles + CERTIFICATION_PADDING_MILES <= float(radius):
                certified_zips.add(observed_zip)
        newly_covered = certified_zips.intersection(self.uncovered)
        self.uncovered.difference_update(newly_covered)
        return newly_covered
