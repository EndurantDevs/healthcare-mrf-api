# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive minimal-request ZCTA cover planner for the Beam Benefits directory."""

from __future__ import annotations

import csv
import gzip
import hashlib
import heapq
import math
from dataclasses import dataclass
from functools import cache
from pathlib import Path

from process.beam_directory_contract import (
    ALLOWED_FILTERS,
    MAX_RADIUS,
    MIN_RADIUS,
    BeamDirectoryError,
    require,
)
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import distance_miles

_DEFAULT_ZCTA_PATH = Path(__file__).resolve().parents[1] / "support" / "zip" / "census-zcta-2024.tsv.gz"
_CELL_DEGREES = 0.5
_MILES_PER_LAT_DEGREE = 69.0
_EXTENT_SCALE = 1.5
CERTIFICATION_PADDING_MILES = 1.5
SPLIT_FILTER_ORDER = (
    "accepting_new_patients",
    "handicap_accessible",
    "normalized_specialities",
    "gender",
)
_DENSITY_THRESHOLDS = (
    (15, 50),
    (40, 25),
    (90, 12),
    (180, 6),
    (320, 3),
)


@dataclass(frozen=True)
class ZctaPoint:
    """One 5-digit ZCTA interior point and polygon-extent drift bound."""

    zip_code: str
    latitude: float
    longitude: float
    extent_miles: float


def extent_miles_from_area(area_sqmi):
    """Bound interior-point centroid drift from combined land and water area without truncation."""
    require(type(area_sqmi) in (int, float) and math.isfinite(area_sqmi) and area_sqmi >= 0, "beam_zcta_invalid")
    return _EXTENT_SCALE * math.sqrt(area_sqmi / math.pi)


def required_self_radius(point):
    """Return the modeled extent radius needed to self-certify one origin ZCTA."""
    return point.extent_miles


def min_self_radius(point):
    """Return the smallest bounded integer radius covering point.extent_miles."""
    return min(MAX_RADIUS, max(MIN_RADIUS, math.ceil(point.extent_miles)))


def _load_zcta_rows(path):
    opener = gzip.open if str(path).endswith(".gz") else open
    points = []
    seen_zips = set()
    with opener(path, "rt", encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            zip_code = (row.get("zcta5") or "").strip()
            require(len(zip_code) == 5 and zip_code.isdigit() and zip_code not in seen_zips, "beam_zcta_invalid")
            seen_zips.add(zip_code)
            area = float(row["area_sqmi"])
            latitude = float(row["lat"])
            longitude = float(row["lon"])
            require(
                math.isfinite(latitude)
                and math.isfinite(longitude)
                and -90.0 <= latitude <= 90.0
                and -180.0 <= longitude <= 180.0,
                "beam_zcta_invalid",
            )
            points.append(ZctaPoint(zip_code, latitude, longitude, extent_miles_from_area(area)))
    require(bool(points), "beam_zcta_empty")
    points.sort(key=lambda item: item.zip_code)
    return tuple(points)


@cache
def load_census_zctas(path=None):
    """Load the packaged Census ZCTA universe without contacting the database."""
    target = _DEFAULT_ZCTA_PATH if path is None else Path(path)
    return _load_zcta_rows(target)


def universe_digest(points):
    """Freeze the exact ZCTA universe across retries of one capture root."""
    payload = [
        [point.zip_code, round(point.latitude, 6), round(point.longitude, 6), round(point.extent_miles, 4)]
        for point in points
    ]
    return hashlib.sha256(canonical_json(payload).encode()).hexdigest()


def initial_radius_for_density(neighbor_count):
    """Choose a density-informed starting radius so metros avoid slow capped searches."""
    for threshold, radius in _DENSITY_THRESHOLDS:
        if neighbor_count <= threshold:
            return radius
    return MIN_RADIUS


def predicted_next_radius(radius, total_practices, observed_practices, total_access_points):
    """Jump straight to the estimated uncapped radius from the observed cap density."""
    if radius <= MIN_RADIUS:
        return MIN_RADIUS
    avg_aps = max(1.0, total_access_points / max(1, observed_practices))
    target_practices = min(70, max(10, int(520 / avg_aps)))
    scaled = math.floor(radius * math.sqrt(target_practices / max(1, total_practices)))
    return max(MIN_RADIUS, min(radius - 1, scaled))


def certification_threshold(origin, target):
    """Return minimum certified radius needed for origin to certify target."""
    if origin.zip_code == target.zip_code:
        return 0.0
    distance = distance_miles(origin.latitude, origin.longitude, target.latitude, target.longitude)
    return distance + origin.extent_miles + target.extent_miles + CERTIFICATION_PADDING_MILES


def next_split_queries(zip_code, filters, *, radius=MIN_RADIUS):
    """Expand one capped single-ZIP query along the next unused filter dimension."""
    used_filters_map = dict(filters)
    for field in SPLIT_FILTER_ORDER:
        if field not in used_filters_map:
            return tuple((zip_code, radius, {**used_filters_map, field: value}) for value in ALLOWED_FILTERS[field])
    raise BeamDirectoryError("beam_r1_attribute_splits_exhausted")


def select_verification_zips(points, queried_zips, *, count=100, excluded_zips=frozenset()):
    """Select evenly stratified off-plan ZCTAs for post-cover completeness verification."""
    if count <= 0:
        return ()
    ordered_zips = sorted(point.zip_code for point in points if point.zip_code not in excluded_zips)
    candidates = [zip_code for zip_code in ordered_zips if zip_code not in queried_zips]
    if len(candidates) < count:
        remaining_zips = [zip_code for zip_code in ordered_zips if zip_code in queried_zips]
        candidates.extend(remaining_zips)
    if len(candidates) <= count:
        return tuple(candidates)
    step = len(candidates) / count
    selected_zips = []
    seen_zips = set()
    for index in range(count):
        candidate = candidates[int(index * step)]
        if candidate not in seen_zips:
            seen_zips.add(candidate)
            selected_zips.append(candidate)
    return tuple(selected_zips)


class _SpatialGrid:
    """Bounded degree-grid index for fast radius lookups across 34k ZCTAs."""

    def __init__(self, points):
        self._cells: dict[tuple[int, int], list[ZctaPoint]] = {}
        for point in points:
            key = self._cell(point.latitude, point.longitude)
            self._cells.setdefault(key, []).append(point)

    @staticmethod
    def _cell(latitude, longitude):
        return (math.floor(latitude / _CELL_DEGREES), math.floor(longitude / _CELL_DEGREES))

    def within(self, origin, radius_miles):
        """Yield all points within radius_miles great-circle distance of origin."""
        lat_span = math.ceil((radius_miles / _MILES_PER_LAT_DEGREE) / _CELL_DEGREES) + 1
        cos_lat = max(0.05, math.cos(math.radians(origin.latitude)))
        lon_span = math.ceil((radius_miles / (_MILES_PER_LAT_DEGREE * cos_lat)) / _CELL_DEGREES) + 1
        base_lat, base_lon = self._cell(origin.latitude, origin.longitude)
        results = []
        for delta_lat in range(-lat_span, lat_span + 1):
            for delta_lon in range(-lon_span, lon_span + 1):
                for candidate in self._cells.get((base_lat + delta_lat, base_lon + delta_lon), ()):
                    if candidate.zip_code == origin.zip_code:
                        continue
                    dist = distance_miles(origin.latitude, origin.longitude, candidate.latitude, candidate.longitude)
                    if dist <= radius_miles:
                        results.append((candidate, dist))
        return results


class BeamCoverPlanner:
    """Greedy polygon-extent-aware set-cover planner with inner-disk cap credit."""

    def __init__(self, points):
        ordered_points = tuple(sorted(points, key=lambda item: item.zip_code))
        require(bool(ordered_points), "beam_zcta_empty")
        self.points = ordered_points
        self.by_zip = {point.zip_code: point for point in ordered_points}
        self._grid = _SpatialGrid(ordered_points)
        self.uncovered = set(self.by_zip)
        self.unqueryable: set[str] = set()
        self.max_radius_incomplete: set[str] = set()
        self.max_radius_uncapped_zips: set[str] = set()
        self.max_radius_bounded_zips: set[str] = set()
        self.zip_centroid_fallback_zips: set[str] = set()
        self.queried: set[str] = set()
        self.r_est: dict[str, int] = {}
        self._neighbors: dict[str, tuple[tuple[str, float], ...]] = {}
        self._heap: list[tuple[int, str]] = []
        self._initialize_geometry()

    def _initialize_geometry(self):
        for point in self.points:
            n15 = len(self._grid.within(point, 15.0))
            initial = max(initial_radius_for_density(n15), min_self_radius(point))
            self.r_est[point.zip_code] = initial
            if initial >= 2 and point.extent_miles <= MAX_RADIUS:
                entries = []
                for candidate, dist in self._grid.within(point, float(initial)):
                    threshold = dist + point.extent_miles + candidate.extent_miles + CERTIFICATION_PADDING_MILES
                    if threshold <= initial:
                        entries.append((candidate.zip_code, threshold))
                entries.sort(key=lambda item: item[1])
                self._neighbors[point.zip_code] = tuple(entries)
            else:
                self._neighbors[point.zip_code] = ()
            gain = 1 + len(self._neighbors[point.zip_code])
            heapq.heappush(self._heap, (-gain, point.zip_code))

    def _gain(self, zip_code):
        if zip_code not in self.uncovered or zip_code in self.unqueryable or zip_code in self.max_radius_incomplete:
            return 0
        radius = self.r_est[zip_code]
        count = 1
        if radius < 2:
            return count
        for neighbor_zip, threshold in self._neighbors[zip_code]:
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
                return zip_code, self.r_est[zip_code]
            heapq.heappush(self._heap, (-actual, zip_code))
        return None

    def _is_spatially_independent(self, zip_code, radius, in_flight_radius_by_zip):
        if zip_code in in_flight_radius_by_zip:
            return False
        point = self.by_zip[zip_code]
        for other_zip, other_radius in in_flight_radius_by_zip.items():
            other = self.by_zip[other_zip]
            min_separation = (
                radius + other_radius + point.extent_miles + other.extent_miles + CERTIFICATION_PADDING_MILES
            )
            if distance_miles(point.latitude, point.longitude, other.latitude, other.longitude) <= min_separation:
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
                radius = self.r_est[zip_code]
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
        self.max_radius_uncapped_zips.discard(zip_code)

    def mark_covered(self, zip_code):
        """Mark one ZCTA certified covered (for example after completing r=1 splits)."""
        self.uncovered.discard(zip_code)

    def certify_max_radius_fallback(self, zip_code):
        """Certify an extent>MAX_RADIUS ZCTA after a verified direct ZIP-centroid fallback."""
        require(zip_code in self.max_radius_incomplete, "beam_fallback_zip_invalid")
        self.max_radius_incomplete.discard(zip_code)
        self.max_radius_uncapped_zips.discard(zip_code)
        self.uncovered.discard(zip_code)
        self.zip_centroid_fallback_zips.add(zip_code)

    def certify_max_radius_bounded(self, zip_code):
        """Certify an extent>MAX_RADIUS ZCTA queried uncapped at MAX_RADIUS under street-coordinate indexing."""
        require(
            zip_code in self.max_radius_incomplete and zip_code in self.max_radius_uncapped_zips,
            "beam_max_radius_bounded_zip_invalid",
        )
        self.max_radius_incomplete.discard(zip_code)
        self.max_radius_uncapped_zips.discard(zip_code)
        self.uncovered.discard(zip_code)
        self.max_radius_bounded_zips.add(zip_code)

    def _shrink_neighborhood(self, origin, radius, next_radius):
        for candidate, _dist in self._grid.within(origin, float(radius)):
            target = max(next_radius, min_self_radius(candidate))
            if candidate.zip_code in self.uncovered and self.r_est[candidate.zip_code] > target:
                self.r_est[candidate.zip_code] = target

    def _observed_certified_zips(self, page, *, exclude_zip):
        """Return observed non-origin 5-digit practice ZIPs whose returned practices are strictly complete."""
        if not page.is_capped:
            return {
                postal[:5]
                for practice in page.practices
                if (postal := str((practice["attributes"].get("address") or {}).get("zip") or "").strip())
                and len(postal) >= 5
                and postal[:5].isdigit()
                and postal[:5] != exclude_zip
            }
        if page.max_distance is None or page.max_distance <= 0.0:
            return set()
        inner_zips = set()
        boundary_zips = set()
        for practice in page.practices:
            attrs = practice["attributes"]
            postal = str((attrs.get("address") or {}).get("zip") or "").strip()[:5]
            if len(postal) != 5 or not postal.isdigit() or postal == exclude_zip:
                continue
            if float(attrs["distance_away"]) < page.max_distance:
                inner_zips.add(postal)
            else:
                boundary_zips.add(postal)
        return inner_zips - boundary_zips

    def _neighbors_within_threshold(self, zip_code, limit, *, strict=False):
        certified_neighbors = set()
        for neighbor_zip, threshold in self._neighbors[zip_code]:
            if (threshold < limit) if strict else (threshold <= limit):
                certified_neighbors.add(neighbor_zip)
            else:
                break
        return certified_neighbors

    def _apply_uncapped_result(self, origin, radius, page):
        zip_code = origin.zip_code
        certified_zips = set()
        if radius >= 2:
            certified_zips.update(self._neighbors_within_threshold(zip_code, radius, strict=False))
        certified_zips.update(
            observed
            for observed in self._observed_certified_zips(page, exclude_zip=zip_code)
            if observed in self.by_zip
        )
        if float(radius) >= required_self_radius(origin):
            certified_zips.add(zip_code)
        elif radius >= MAX_RADIUS:
            self.max_radius_incomplete.add(zip_code)
            self.max_radius_uncapped_zips.add(zip_code)
        else:
            expanded = min(MAX_RADIUS, max(radius + 1, math.ceil(origin.extent_miles)))
            self.r_est[zip_code] = expanded
            heapq.heappush(self._heap, (-self._gain(zip_code), zip_code))
        return certified_zips

    def _apply_capped_result(self, origin, radius, page):
        zip_code = origin.zip_code
        certified_zips = set()
        needs_split = False
        d_max = 0.0 if page.max_distance is None else page.max_distance
        if d_max > 0.0:
            if radius >= 2:
                certified_zips.update(self._neighbors_within_threshold(zip_code, d_max, strict=True))
            certified_zips.update(
                observed
                for observed in self._observed_certified_zips(page, exclude_zip=zip_code)
                if observed in self.by_zip
            )
        min_self = min_self_radius(origin)
        if d_max > 0.0 and d_max >= required_self_radius(origin):
            certified_zips.add(zip_code)
        elif d_max > 0.0 and required_self_radius(origin) > MAX_RADIUS:
            self.max_radius_incomplete.add(zip_code)
        elif d_max == 0.0 and radius > min_self:
            self.r_est[zip_code] = min_self
            heapq.heappush(self._heap, (-self._gain(zip_code), zip_code))
        else:
            needs_split = True
        next_radius = predicted_next_radius(radius, page.total_practices, len(page.practices), page.total_access_points)
        self._shrink_neighborhood(origin, radius, next_radius)
        return certified_zips, needs_split

    def apply_result(self, zip_code, radius, page):
        """Credit certified ZCTAs from one search page and tighten capped neighborhood radii."""
        origin = self.by_zip[zip_code]
        self.queried.add(zip_code)
        if not page.is_capped:
            certified_zips = self._apply_uncapped_result(origin, radius, page)
            needs_split = False
        else:
            certified_zips, needs_split = self._apply_capped_result(origin, radius, page)
        newly_covered = certified_zips & self.uncovered
        self.uncovered -= newly_covered
        return newly_covered, needs_split
