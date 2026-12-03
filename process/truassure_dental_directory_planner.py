# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive minimal-request ZCTA cover planner for TruAssure Dental."""

from __future__ import annotations

import csv
import gzip
import hashlib
import heapq
import math
from dataclasses import dataclass
from functools import cache
from pathlib import Path

from process.truassure_dental_directory_contract import MAX_RADIUS, MIN_RADIUS, require
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import distance_miles

_DEFAULT_ZCTA_PATH = Path(__file__).resolve().parents[1] / "support" / "zip" / "census-zcta-2024.tsv.gz"
_CELL_DEGREES = 1.0
_MILES_PER_LAT_DEGREE = 69.0
_EXTENT_SCALE = 1.5
CERTIFICATION_PADDING_MILES = 1.5
_DENSITY_THRESHOLDS = (
    (12, 150),
    (35, 100),
    (80, 50),
    (160, 25),
    (280, 12),
)


@dataclass(frozen=True)
class ZctaPoint:
    """One 5-digit ZCTA interior point and polygon-extent drift bound."""

    zip_code: str
    latitude: float
    longitude: float
    extent_miles: float


def extent_miles_from_area(area_sqmi):
    """Bound interior-point centroid drift from combined land and water area."""
    require(type(area_sqmi) in (int, float) and math.isfinite(area_sqmi) and area_sqmi >= 0, "truassure_zcta_invalid")
    return _EXTENT_SCALE * math.sqrt(area_sqmi / math.pi)


def required_self_radius(point):
    """Return the modeled extent radius needed to self-certify one origin ZCTA."""
    return point.extent_miles


def _load_zcta_rows(path):
    opener = gzip.open if str(path).endswith(".gz") else open
    points = []
    seen_zips = set()
    with opener(path, "rt", encoding="utf-8", newline="") as stream:
        for entry_by_col in csv.DictReader(stream, delimiter="\t"):
            zip_code = (entry_by_col.get("zcta5") or "").strip()
            require(len(zip_code) == 5 and zip_code.isdigit() and zip_code not in seen_zips, "truassure_zcta_invalid")
            seen_zips.add(zip_code)
            area = float(entry_by_col["area_sqmi"])
            latitude = float(entry_by_col["lat"])
            longitude = float(entry_by_col["lon"])
            require(
                math.isfinite(latitude)
                and math.isfinite(longitude)
                and -90.0 <= latitude <= 90.0
                and -180.0 <= longitude <= 180.0,
                "truassure_zcta_invalid",
            )
            points.append(ZctaPoint(zip_code, latitude, longitude, extent_miles_from_area(area)))
    require(bool(points), "truassure_zcta_empty")
    points.sort(key=lambda pt: pt.zip_code)
    return tuple(points)


@cache
def load_census_zctas(path=None):
    """Load the packaged Census ZCTA universe without contacting the database."""
    resolved_path = _DEFAULT_ZCTA_PATH if path is None else Path(path)
    return _load_zcta_rows(resolved_path)


def universe_digest(points):
    """Freeze the exact ZCTA universe across retries of one capture root."""
    digest_entries = [
        [point.zip_code, round(point.latitude, 6), round(point.longitude, 6), round(point.extent_miles, 4)]
        for point in points
    ]
    return hashlib.sha256(canonical_json(digest_entries).encode("utf-8")).hexdigest()


def initial_radius_for_density(neighbor_count):
    """Choose a density-informed starting radius tailored to TruAssure's 5,000-row cap."""
    for threshold, radius in _DENSITY_THRESHOLDS:
        if neighbor_count <= threshold:
            return radius
    return 6


def predicted_next_radius(radius, observed_max_distance):
    """Tighten neighborhood radii directly from the observed inner-disk radius when capped."""
    if radius <= MIN_RADIUS:
        return MIN_RADIUS
    if observed_max_distance is None or observed_max_distance <= 0.0:
        return max(MIN_RADIUS, radius // 2)
    scaled = math.floor(observed_max_distance * 0.85)
    return max(MIN_RADIUS, min(radius - 1, scaled))


def select_verification_zips(points, queried_zips, *, count=24, excluded_zips=frozenset()):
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
    selected_zips = []
    seen_zips = set()
    for idx in range(count):
        candidate = candidates[int(idx * step)]
        if candidate not in seen_zips:
            seen_zips.add(candidate)
            selected_zips.append(candidate)
    return tuple(selected_zips)


class _SpatialGrid:
    """Bounded degree-grid index for fast radius lookups across 34k ZCTAs."""

    def __init__(self, points):
        self._cells_by_coord: dict[tuple[int, int], list[ZctaPoint]] = {}
        for point in points:
            coord_key = self._cell(point.latitude, point.longitude)
            self._cells_by_coord.setdefault(coord_key, []).append(point)

    @staticmethod
    def _cell(latitude, longitude):
        return (math.floor(latitude / _CELL_DEGREES), math.floor(longitude / _CELL_DEGREES))

    def within(self, latitude, longitude, radius_miles, *, exclude_zip=None):
        """Return all ZCTAs within radius_miles great-circle distance of (latitude, longitude)."""
        lat_span = math.ceil((radius_miles / _MILES_PER_LAT_DEGREE) / _CELL_DEGREES) + 1
        cos_lat = max(0.05, math.cos(math.radians(latitude)))
        lon_span = math.ceil((radius_miles / (_MILES_PER_LAT_DEGREE * cos_lat)) / _CELL_DEGREES) + 1
        base_lat, base_lon = self._cell(latitude, longitude)
        matches = []
        for delta_lat in range(-lat_span, lat_span + 1):
            for delta_lon in range(-lon_span, lon_span + 1):
                for candidate in self._cells_by_coord.get((base_lat + delta_lat, base_lon + delta_lon), ()):
                    if candidate.zip_code == exclude_zip:
                        continue
                    dist = distance_miles(latitude, longitude, candidate.latitude, candidate.longitude)
                    if dist <= radius_miles:
                        matches.append((candidate, dist))
        return matches


class TruAssureCoverPlanner:
    """Greedy polygon-extent-aware set-cover planner using actual API origin coordinates and inner-disk proof."""

    def __init__(self, points):
        ordered_points = tuple(sorted(points, key=lambda pt: pt.zip_code))
        require(bool(ordered_points), "truassure_zcta_empty")
        self.points = ordered_points
        self.points_by_zip = {point.zip_code: point for point in ordered_points}
        self._grid = _SpatialGrid(ordered_points)
        self.uncovered = set(self.points_by_zip)
        self.unqueryable: set[str] = set()
        self.max_radius_incomplete: set[str] = set()
        self.zip_centroid_fallback_zips: set[str] = set()
        self.queried: set[str] = set()
        self._queried_windows: set[tuple[str, int]] = set()
        self.radius_by_zip: dict[str, int] = {}
        self._neighbors_by_zip: dict[str, tuple[tuple[str, float], ...]] = {}
        self._heap: list[tuple[int, str]] = []
        self._initialize_geometry()

    def _initialize_geometry(self):
        for point in self.points:
            n15 = len(self._grid.within(point.latitude, point.longitude, 15.0, exclude_zip=point.zip_code))
            min_self = min(MAX_RADIUS, max(MIN_RADIUS, math.ceil(point.extent_miles)))
            initial = max(initial_radius_for_density(n15), min_self)
            self.radius_by_zip[point.zip_code] = initial
            if initial >= 2 and point.extent_miles <= MAX_RADIUS:
                neighbor_entries = []
                for candidate, dist in self._grid.within(
                    point.latitude, point.longitude, float(initial), exclude_zip=point.zip_code
                ):
                    threshold = dist + point.extent_miles + candidate.extent_miles + CERTIFICATION_PADDING_MILES
                    if threshold <= initial:
                        neighbor_entries.append((candidate.zip_code, threshold))
                neighbor_entries.sort(key=lambda pair: pair[1])
                self._neighbors_by_zip[point.zip_code] = tuple(neighbor_entries)
            else:
                self._neighbors_by_zip[point.zip_code] = ()
            gain = 1 + len(self._neighbors_by_zip[point.zip_code])
            heapq.heappush(self._heap, (-gain, point.zip_code))

    def _gain(self, zip_code):
        if zip_code not in self.uncovered or zip_code in self.unqueryable or zip_code in self.max_radius_incomplete:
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

    def next_query(self):
        """Return the next (zip_code, radius) query, or None when all queryable ZCTAs are covered."""
        while self._heap:
            neg_cached, zip_code = heapq.heappop(self._heap)
            if zip_code not in self.uncovered or zip_code in self.unqueryable or zip_code in self.max_radius_incomplete:
                continue
            actual = self._gain(zip_code)
            if actual == 0:
                continue
            if actual == -neg_cached:
                return zip_code, self.radius_by_zip[zip_code]
            heapq.heappush(self._heap, (-actual, zip_code))
        return None

    def _is_spatially_independent(self, zip_code, radius, in_flight_radius_by_zip):
        if zip_code in in_flight_radius_by_zip:
            return False
        point = self.points_by_zip[zip_code]
        for other_zip, other_radius in in_flight_radius_by_zip.items():
            other = self.points_by_zip[other_zip]
            min_sep = radius + other_radius + point.extent_miles + other.extent_miles + CERTIFICATION_PADDING_MILES
            if distance_miles(point.latitude, point.longitude, other.latitude, other.longitude) <= min_sep:
                return False
        return True

    def next_independent_query(self, in_flight_radius_by_zip, *, max_scan=256):
        """Select the highest-gain uncovered query whose disk cannot overlap any in-flight query."""
        if not in_flight_radius_by_zip:
            return self.next_query()
        deferred_entries = []
        selected = None
        scanned = 0
        try:
            while self._heap and scanned < max_scan:
                neg_cached, zip_code = heapq.heappop(self._heap)
                if (
                    zip_code not in self.uncovered
                    or zip_code in self.unqueryable
                    or zip_code in self.max_radius_incomplete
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

    def mark_ungeocodable(self, zip_code):
        """Remove an unmapped ZIP from future query selection without certifying neighbors."""
        self.unqueryable.add(zip_code)
        self.max_radius_incomplete.discard(zip_code)

    def mark_covered(self, zip_code):
        """Mark one ZCTA certified covered (for example after an expanded r=1 query)."""
        self.uncovered.discard(zip_code)

    def certify_max_radius_fallback(self, zip_code):
        """Certify an extent>MAX_RADIUS ZCTA after an uncapped MAX_RADIUS search centered on it."""
        require(zip_code in self.max_radius_incomplete, "truassure_fallback_zip_invalid")
        self.max_radius_incomplete.discard(zip_code)
        self.uncovered.discard(zip_code)
        self.zip_centroid_fallback_zips.add(zip_code)

    def _shrink_neighborhood(self, origin, radius, next_radius):
        for candidate, _dist in self._grid.within(
            origin.latitude, origin.longitude, float(radius), exclude_zip=origin.zip_code
        ):
            min_self = min(MAX_RADIUS, max(MIN_RADIUS, math.ceil(candidate.extent_miles)))
            target_radius = max(next_radius, min_self)
            if candidate.zip_code in self.uncovered and self.radius_by_zip[candidate.zip_code] > target_radius:
                self.radius_by_zip[candidate.zip_code] = target_radius

    def _certified_neighbors_for_origin(self, origin, response, limit_miles, *, strict):
        if limit_miles <= 0.0:
            return set()
        if response.origin_latitude is not None and response.origin_longitude is not None:
            actual_lat = response.origin_latitude
            actual_lon = response.origin_longitude
            certified_zips = set()
            for candidate, dist in self._grid.within(actual_lat, actual_lon, limit_miles, exclude_zip=origin.zip_code):
                needed = dist + candidate.extent_miles + CERTIFICATION_PADDING_MILES
                if (needed < limit_miles) if strict else (needed <= limit_miles):
                    certified_zips.add(candidate.zip_code)
            return certified_zips
        certified_zips = set()
        for neighbor_zip, threshold in self._neighbors_by_zip[origin.zip_code]:
            if (threshold < limit_miles) if strict else (threshold <= limit_miles):
                certified_zips.add(neighbor_zip)
            else:
                break
        return certified_zips

    def _self_needed_radius(self, origin, response):
        drift = 0.0
        if response.origin_latitude is not None and response.origin_longitude is not None:
            drift = distance_miles(
                origin.latitude, origin.longitude, response.origin_latitude, response.origin_longitude
            )
        return origin.extent_miles + drift

    def apply_response(self, zip_code, radius, response):
        """Credit geometrically certified ZCTAs from one response and return (newly_covered, needs_r1_retry)."""
        origin = self.points_by_zip[zip_code]
        self.queried.add(zip_code)
        self._queried_windows.add((zip_code, radius))
        if response.is_ungeocodable:
            self.mark_ungeocodable(zip_code)
            return set(), False
        self_needed = self._self_needed_radius(origin, response)
        certified_zips = set()
        needs_r1_retry = False
        if not response.is_capped:
            if radius >= 2:
                certified_zips.update(
                    self._certified_neighbors_for_origin(origin, response, float(radius), strict=False)
                )
            if float(radius) >= self_needed:
                certified_zips.add(zip_code)
            elif radius >= MAX_RADIUS:
                self.max_radius_incomplete.add(zip_code)
            else:
                expanded = min(MAX_RADIUS, max(radius + 1, math.ceil(self_needed)))
                if (zip_code, expanded) in self._queried_windows:
                    certified_zips.add(zip_code)
                else:
                    self.radius_by_zip[zip_code] = expanded
                    heapq.heappush(self._heap, (-self._gain(zip_code), zip_code))
        else:
            d_max = 0.0 if response.max_distance is None else response.max_distance
            if d_max > 0.0 and radius >= 2:
                certified_zips.update(self._certified_neighbors_for_origin(origin, response, d_max, strict=True))
            if d_max > 0.0 and d_max > self_needed:
                certified_zips.add(zip_code)
            elif radius > MIN_RADIUS:
                next_self = predicted_next_radius(radius, d_max)
                while next_self > MIN_RADIUS and (zip_code, next_self) in self._queried_windows:
                    next_self -= 1
                if (zip_code, next_self) in self._queried_windows:
                    needs_r1_retry = True
                else:
                    self.radius_by_zip[zip_code] = next_self
                    heapq.heappush(self._heap, (-max(1, self._gain(zip_code)), zip_code))
            else:
                needs_r1_retry = True
            next_radius = predicted_next_radius(radius, d_max)
            self._shrink_neighborhood(origin, radius, next_radius)
        newly_covered = certified_zips & self.uncovered
        self.uncovered -= newly_covered
        return newly_covered, needs_r1_retry
