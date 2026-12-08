# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive minimal-request US ZCTA + territory cover planner for VBA Vision."""

from __future__ import annotations

import heapq
import math

from process.principal_directory_planner import (
    ZipPoint,
    load_principal_zip_universe,
    select_verification_zips,
    universe_digest,
)
from process.vba_vision_directory_contract import (
    MAX_FRONTIER_RADIUS,
    MAX_RADIUS,
    MIN_RADIUS,
    require,
)
from process.vsp_directory_geometry import distance_miles

_CELL_DEGREES = 1.0
_MILES_PER_LAT_DEGREE = 69.0
CERTIFICATION_PADDING_MILES = 10.0
ORIGIN_DISTANCE_TOLERANCE_BASE_MILES = 35.0
_SPATIAL_SEPARATION_FACTOR = 0.8
_DENSITY_RADIUS_TIERS = (
    (5, 400),
    (15, 200),
    (40, 125),
    (100, 75),
)
_DENSE_CORE_RADIUS = 50
_FRONTIER_NEIGHBOR_THRESHOLD = 5

__all__ = [
    "CERTIFICATION_PADDING_MILES",
    "VbaCoverPlanner",
    "ZipPoint",
    "initial_radius_for_density",
    "is_origin_distance_consistent",
    "load_vba_zip_universe",
    "select_verification_zips",
    "universe_digest",
]


def load_vba_zip_universe(zcta_path=None, territory_path=None) -> tuple[ZipPoint, ...]:
    """Load the packaged Census 2024 ZCTAs plus VI/AS/MP territory centroids."""
    return load_principal_zip_universe(zcta_path=zcta_path, territory_path=territory_path)


def initial_radius_for_density(neighbor_count: int, extent_miles: float) -> int:
    """Choose a density-informed starting radius that stays fast and below 2,000 rows."""
    chosen = _DENSE_CORE_RADIUS
    for threshold, radius in _DENSITY_RADIUS_TIERS:
        if neighbor_count <= threshold:
            chosen = radius
            break
    needed = math.ceil(2.0 * extent_miles + CERTIFICATION_PADDING_MILES + 10.0)
    if needed > chosen:
        cap = MAX_FRONTIER_RADIUS if neighbor_count <= _FRONTIER_NEIGHBOR_THRESHOLD else MAX_RADIUS
        chosen = min(cap, needed)
    return max(MIN_RADIUS, chosen)


def is_origin_distance_consistent(origin: ZipPoint, entries, points_by_zip: dict[str, ZipPoint]) -> bool:
    """Verify VBA returned distances are geographically consistent with the requested ZCTA."""
    if not entries:
        return True
    errors = []
    for entry in entries:
        target = points_by_zip.get(entry.zip5)
        if target is None:
            continue
        expected = distance_miles(origin.latitude, origin.longitude, target.latitude, target.longitude)
        tolerance = max(
            ORIGIN_DISTANCE_TOLERANCE_BASE_MILES,
            origin.extent_miles + target.extent_miles + 25.0,
        )
        drift = abs(entry.distance_miles - expected)
        errors.append((drift, tolerance))
    if not errors:
        return True
    # Accept if at least half of matched ZIPs (or the closest matched ZIP) fit within tolerance;
    # this tolerates isolated Census ZCTA interior-point anomalies (e.g., AK/PR) while rejecting
    # completely wrong origin fallback geocodes.
    within_count = sum(1 for drift, tolerance in errors if drift <= tolerance)
    if within_count * 2 >= len(errors):
        return True
    min_drift, min_tol = min(errors, key=lambda pair: pair[0])
    return min_drift <= max(min_tol, 60.0)


class _SpatialGrid:
    """One-degree grid index for fast radius lookups across 33.8k US ZIP points."""

    def __init__(self, points: tuple[ZipPoint, ...]):
        self._cells_by_coord: dict[tuple[int, int], list[ZipPoint]] = {}
        for point in points:
            coord = self._cell(point.latitude, point.longitude)
            self._cells_by_coord.setdefault(coord, []).append(point)

    @staticmethod
    def _cell(latitude: float, longitude: float) -> tuple[int, int]:
        return (math.floor(latitude / _CELL_DEGREES), math.floor(longitude / _CELL_DEGREES))

    def within_point(self, latitude: float, longitude: float, radius_miles: float) -> list[tuple[ZipPoint, float]]:
        """Return all ZIP points within radius_miles great-circle distance of (latitude, longitude)."""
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


class VbaCoverPlanner:
    """Greedy extent-aware disk-cover planner tailored to VBA's 2,000-row cap."""

    def __init__(self, points: tuple[ZipPoint, ...]):
        ordered_points = tuple(sorted(points, key=lambda entry: entry.zip_code))
        require(bool(ordered_points), "vba_vision_zcta_empty")
        self.points = ordered_points
        self.points_by_zip = {point.zip_code: point for point in ordered_points}
        self._grid = _SpatialGrid(ordered_points)
        self.uncovered: set[str] = set(self.points_by_zip)
        self.unknown_origins: set[str] = set()
        self.queried: set[str] = set()
        self.radius_by_zip: dict[str, int] = {}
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
            # Score priority lazily using local neighbor estimate, refined on pop.
            heapq.heappush(self._heap, (-(n15 + 1), point.zip_code))

    def min_covering_radius(self, zip_code: str) -> int:
        """Return the smallest integer search radius that covers the ZIP's modeled extent."""
        return max(MIN_RADIUS, math.ceil(self.points_by_zip[zip_code].extent_miles))

    def _certified_members(self, origin: ZipPoint, radius: int) -> list[str]:
        if float(radius) < origin.extent_miles:
            return []
        covered = [origin.zip_code] if origin.zip_code in self.uncovered else []
        if radius < 2:
            return covered
        for candidate, dist in self._grid.within_point(origin.latitude, origin.longitude, float(radius)):
            if candidate.zip_code == origin.zip_code or candidate.zip_code not in self.uncovered:
                continue
            if dist + origin.extent_miles + candidate.extent_miles + CERTIFICATION_PADDING_MILES <= float(radius):
                covered.append(candidate.zip_code)
        return covered

    def _gain(self, zip_code: str) -> int:
        if zip_code not in self.uncovered or zip_code in self.unknown_origins:
            return 0
        return len(self._certified_members(self.points_by_zip[zip_code], self.radius_by_zip[zip_code]))

    def _is_spatially_independent(self, zip_code: str, radius: int, active_radius_by_zip: dict[str, int]) -> bool:
        origin = self.points_by_zip[zip_code]
        for active_zip, active_radius in active_radius_by_zip.items():
            other = self.points_by_zip[active_zip]
            min_sep = _SPATIAL_SEPARATION_FACTOR * float(radius + active_radius)
            if distance_miles(origin.latitude, origin.longitude, other.latitude, other.longitude) < min_sep:
                return False
        return True

    def next_batch(self, limit: int, active_radius_by_zip: dict[str, int] | None = None) -> list[tuple[str, int]]:
        """Select up to limit spatially independent uncovered (zip_code, radius) queries."""
        require(type(limit) is int and limit > 0, "vba_vision_batch_limit_invalid")
        active_map = dict(active_radius_by_zip or {})
        selected_queries: list[tuple[str, int]] = []
        deferred_entries: list[tuple[int, str]] = []
        scan_budget = max(32, limit * 16)
        scanned = 0
        try:
            while self._heap and len(selected_queries) < limit and scanned < scan_budget:
                neg_cached, zip_code = heapq.heappop(self._heap)
                if zip_code not in self.uncovered or zip_code in self.unknown_origins or zip_code in active_map:
                    continue
                actual = self._gain(zip_code)
                if actual == 0:
                    continue
                if actual != -neg_cached and abs(actual - (-neg_cached)) > max(5, actual // 4):
                    heapq.heappush(self._heap, (-actual, zip_code))
                    continue
                scanned += 1
                radius = self.radius_by_zip[zip_code]
                if self._is_spatially_independent(zip_code, radius, active_map):
                    selected_queries.append((zip_code, radius))
                    active_map[zip_code] = radius
                else:
                    deferred_entries.append((-actual, zip_code))
            if not selected_queries and deferred_entries:
                neg_gain, zip_code = deferred_entries.pop(0)
                if zip_code in self.uncovered and zip_code not in self.unknown_origins and zip_code not in active_map:
                    selected_queries.append((zip_code, self.radius_by_zip[zip_code]))
                else:
                    deferred_entries.append((neg_gain, zip_code))
        finally:
            for deferred_entry in deferred_entries:
                heapq.heappush(self._heap, deferred_entry)
        return selected_queries

    def mark_unknown_origin(self, zip_code: str) -> None:
        """Exclude a ZIP missing from VBA's internal table without certifying any neighbor."""
        self.unknown_origins.add(zip_code)

    def shrink_radius(self, zip_code: str, capped_radius: int) -> int:
        """Halve the planned radius after a capped (2,000-row) or timed-out window and requeue."""
        origin_floor = self.min_covering_radius(zip_code)
        require(capped_radius > origin_floor, "vba_vision_min_radius_exhausted")
        next_radius = max(origin_floor, capped_radius // 2)
        if next_radius == capped_radius:
            next_radius = capped_radius - 1
        self.radius_by_zip[zip_code] = next_radius
        origin = self.points_by_zip[zip_code]
        for candidate, _dist in self._grid.within_point(origin.latitude, origin.longitude, float(capped_radius)):
            if candidate.zip_code not in self.uncovered:
                continue
            shrunk_candidate = max(self.min_covering_radius(candidate.zip_code), next_radius)
            if self.radius_by_zip[candidate.zip_code] > shrunk_candidate:
                self.radius_by_zip[candidate.zip_code] = shrunk_candidate
        gain = self._gain(zip_code)
        if gain > 0:
            heapq.heappush(self._heap, (-gain, zip_code))
        return next_radius

    def apply_complete_window(self, zip_code: str, radius: int) -> set[str]:
        """Certify every ZCTA contained inside an uncapped verified disk centered at zip_code."""
        self.queried.add(zip_code)
        origin = self.points_by_zip[zip_code]
        covered_zips = set(self._certified_members(origin, radius))
        self.uncovered.difference_update(covered_zips)
        return covered_zips

    def uncovered_queryable_count(self) -> int:
        """Return the number of uncovered ZCTAs that have not been proven unknown to VBA."""
        return len(self.uncovered - self.unknown_origins)
