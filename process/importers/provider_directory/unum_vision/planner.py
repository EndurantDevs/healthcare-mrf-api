# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive exact-geometry US boundary-tile cover planner for Unum First Look Vision."""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import math
from dataclasses import dataclass
from functools import cache
from pathlib import Path

from shapely import box, prepared
from shapely.geometry import shape

from process.importers.provider_directory.unum_vision.contract import UNCAPPED_CERTIFIED_RADIUS_METERS, require
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import distance_miles

_SUPPORT_ZIP_DIR = Path(__file__).resolve().parents[4] / "support" / "zip"
_DEFAULT_BOUNDARIES_PATH = _SUPPORT_ZIP_DIR / "census-state-boundaries-2025.geojson.gz"
_DEFAULT_ZCTA_PATH = _SUPPORT_ZIP_DIR / "census-zcta-2024.tsv.gz"
_EXPECTED_JURISDICTIONS = frozenset(
    "AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM "
    "NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY AS GU MP PR VI".split()
)
_TILE_STEP_DEGREES = 0.5
_SPHERICAL_BOUND_SAFETY = 1.005
MAX_SUBDIVIDE_DEPTH = 8
_METERS_PER_MILE = 1609.344
_CELL_DEGREES = 1.0
_BATCH_SEPARATION_METERS = 320000.0


@dataclass(frozen=True)
class CoverCell:
    """One latitude/longitude tile with a geometry-derived center-to-corner upper bound."""

    cell_id: str
    south: float
    west: float
    north: float
    east: float
    latitude: float
    longitude: float
    bound_meters: float
    depth: int = 0


@dataclass(frozen=True)
class OffPlanPoint:
    """One independent verification probe point sampled from packaged US Census ZCTAs."""

    zip_code: str
    latitude: float
    longitude: float


def distance_meters(lat_a, lon_a, lat_b, lon_b):
    """Compute great-circle distance in meters using the shared haversine helper."""
    return distance_miles(lat_a, lon_a, lat_b, lon_b) * _METERS_PER_MILE


def build_cover_cell(cell_id, south, west, north, east, *, depth=0):
    """Build one tile whose bound_meters strictly upper-bounds center-to-point distance."""
    require(
        all(math.isfinite(val) for val in (south, west, north, east))
        and -90.0 <= south < north <= 90.0
        and -180.0 <= west < east <= 180.0
        and depth >= 0,
        "unum_vision_cover_cell_invalid",
    )
    latitude = round((south + north) / 2.0, 6)
    longitude = round((west + east) / 2.0, 6)
    max_corner_m = max(
        distance_meters(latitude, longitude, corner_lat, corner_lon)
        for corner_lat in (south, north)
        for corner_lon in (west, east)
    )
    bound_meters = round(max_corner_m * _SPHERICAL_BOUND_SAFETY, 2)
    return CoverCell(cell_id, south, west, north, east, latitude, longitude, bound_meters, depth)


def subdivide_cover_cell(cell):
    """Split an under-covered tile into four equal quadrant child cells."""
    mid_lat = round((cell.south + cell.north) / 2.0, 6)
    mid_lon = round((cell.west + cell.east) / 2.0, 6)
    next_depth = cell.depth + 1
    quadrants = (
        (cell.south, cell.west, mid_lat, mid_lon),
        (cell.south, mid_lon, mid_lat, cell.east),
        (mid_lat, cell.west, cell.north, mid_lon),
        (mid_lat, mid_lon, cell.north, cell.east),
    )
    return tuple(
        build_cover_cell(f"{cell.cell_id}/{idx}", south, west, north, east, depth=next_depth)
        for idx, (south, west, north, east) in enumerate(quadrants)
    )


def _collect_feature_tiles(geometry, tile_boxes_by_index):
    prep_geom = prepared.prep(geometry)
    min_lon, min_lat, max_lon, max_lat = geometry.bounds
    lat_start = max(-180, math.floor(min_lat / _TILE_STEP_DEGREES))
    lat_end = min(180, math.ceil(max_lat / _TILE_STEP_DEGREES))
    lon_start = max(-360, math.floor(min_lon / _TILE_STEP_DEGREES))
    lon_end = min(360, math.ceil(max_lon / _TILE_STEP_DEGREES))
    for lat_idx in range(lat_start, lat_end):
        south = lat_idx * _TILE_STEP_DEGREES
        north = (lat_idx + 1) * _TILE_STEP_DEGREES
        for lon_idx in range(lon_start, lon_end):
            key = (lat_idx, lon_idx)
            if key in tile_boxes_by_index:
                continue
            west = lon_idx * _TILE_STEP_DEGREES
            east = (lon_idx + 1) * _TILE_STEP_DEGREES
            if prep_geom.intersects(box(west, south, east, north)):
                tile_boxes_by_index[key] = (south, west, north, east)


@cache
def load_cover_cells(boundaries_path=None):
    """Build deterministic 0.5-degree tiles covering all 56 US state and territory polygons."""
    resolved_path = _DEFAULT_BOUNDARIES_PATH if boundaries_path is None else Path(boundaries_path)
    opener = gzip.open if str(resolved_path).endswith(".gz") else open
    with opener(resolved_path, "rt", encoding="utf-8") as stream:
        features = json.load(stream)["features"]
    seen_states = set()
    tile_boxes_by_index = {}
    for feature in features:
        state_code = (feature.get("properties") or {}).get("STUSPS")
        geometry = shape(feature["geometry"])
        require(
            bool(state_code)
            and state_code not in seen_states
            and geometry.geom_type in {"Polygon", "MultiPolygon"}
            and not geometry.is_empty
            and geometry.is_valid,
            "unum_vision_boundary_reference_invalid",
        )
        seen_states.add(state_code)
        _collect_feature_tiles(geometry, tile_boxes_by_index)
    if boundaries_path is None:
        require(seen_states == _EXPECTED_JURISDICTIONS, "unum_vision_boundary_reference_incomplete")
    require(bool(tile_boxes_by_index), "unum_vision_boundary_reference_empty")
    cells = [
        build_cover_cell(f"g{lat_idx + 180}_{lon_idx + 360}", south, west, north, east)
        for (lat_idx, lon_idx), (south, west, north, east) in sorted(tile_boxes_by_index.items())
    ]
    return tuple(cells)


@cache
def load_off_plan_centroids(zcta_path=None):
    """Load packaged 2024 Census ZCTA points for independent off-plan completeness probes."""
    resolved_zcta = _DEFAULT_ZCTA_PATH if zcta_path is None else Path(zcta_path)
    opener = gzip.open if str(resolved_zcta).endswith(".gz") else open
    points_by_zip = {}
    with opener(resolved_zcta, "rt", encoding="utf-8", newline="") as stream:
        for csv_entry in csv.DictReader(stream, delimiter="\t"):
            zip_code = (csv_entry.get("zcta5") or "").strip()
            require(
                len(zip_code) == 5 and zip_code.isdigit() and zip_code not in points_by_zip, "unum_vision_zcta_invalid"
            )
            latitude = float(csv_entry["lat"])
            longitude = float(csv_entry["lon"])
            require(
                math.isfinite(latitude)
                and math.isfinite(longitude)
                and -90.0 <= latitude <= 90.0
                and -180.0 <= longitude <= 180.0,
                "unum_vision_zcta_invalid",
            )
            points_by_zip[zip_code] = OffPlanPoint(zip_code, latitude, longitude)
    require(bool(points_by_zip), "unum_vision_zcta_empty")
    return tuple(points_by_zip[zip_code] for zip_code in sorted(points_by_zip))


def universe_digest(cells):
    """Freeze the exact initial cover-cell geometry across retries of one capture root."""
    canonical_entries = [
        [cell.cell_id, cell.south, cell.west, cell.north, cell.east, cell.bound_meters] for cell in cells
    ]
    return hashlib.sha256(canonical_json(canonical_entries).encode("utf-8")).hexdigest()


def _cell_key(latitude, longitude):
    return (math.floor(latitude / _CELL_DEGREES), math.floor(longitude / _CELL_DEGREES))


def _neighbor_cells(latitude, longitude, radius_meters):
    lat_span = max(1, math.ceil((radius_meters / _METERS_PER_MILE) / (69.0 * _CELL_DEGREES)))
    cos_lat = max(0.15, math.cos(math.radians(latitude)))
    lon_span = max(1, math.ceil((radius_meters / _METERS_PER_MILE) / (69.0 * cos_lat * _CELL_DEGREES)))
    base_lat, base_lon = _cell_key(latitude, longitude)
    for dlat in range(-lat_span, lat_span + 1):
        for dlon in range(-lon_span, lon_span + 1):
            yield (base_lat + dlat, base_lon + dlon)


class UnumVisionCoverPlanner:
    """Track uncovered geometric boundary tiles, adaptive subdivisions, and non-overlapping batches."""

    def __init__(self, cells, off_plan_points=()):
        require(bool(cells), "unum_vision_boundary_reference_empty")
        self.cells_by_id = {cell.cell_id: cell for cell in cells}
        self.uncovered_ids = set(self.cells_by_id)
        self.queried_ids = set()
        self.certified_disks = []
        self.in_flight_ids = set()
        self.cells_by_coord = {}
        for cell in cells:
            self.cells_by_coord.setdefault(_cell_key(cell.latitude, cell.longitude), []).append(cell)
        self._ordered_ids = list(self._build_priority_order(cells))
        self._off_plan_points = tuple(off_plan_points)
        self._scan_cursor = 0

    def _build_priority_order(self, cells):
        scored_entries = []
        for cell in cells:
            nearby = 0
            for bucket in _neighbor_cells(cell.latitude, cell.longitude, 80000.0):
                nearby += len(self.cells_by_coord.get(bucket, ()))
            scored_entries.append((-nearby, cell.cell_id))
        scored_entries.sort()
        return tuple(cell_id for _, cell_id in scored_entries)

    @property
    def uncovered_count(self):
        """Return how many boundary tiles remain uncovered."""
        return len(self.uncovered_ids)

    def is_cell_covered(self, cell):
        """Return True iff at least one certified disk covers every point of cell via triangle inequality."""
        for disk_lat, disk_lon, radius_m in self.certified_disks:
            if distance_meters(disk_lat, disk_lon, cell.latitude, cell.longitude) + cell.bound_meters <= radius_m:
                return True
        return False

    def _register_subdivided_children(self, origin_cell):
        require(origin_cell.depth < MAX_SUBDIVIDE_DEPTH, "unum_vision_window_unresolved_cap")
        for child in subdivide_cover_cell(origin_cell):
            self.cells_by_id[child.cell_id] = child
            if not self.is_cell_covered(child):
                self.cells_by_coord.setdefault(_cell_key(child.latitude, child.longitude), []).append(child)
                self._ordered_ids.append(child.cell_id)
                self.uncovered_ids.add(child.cell_id)

    def apply_certified_disk(self, origin_id, latitude, longitude, certified_radius_m, *, is_uncapped):
        """Mark covered tiles via exact corner bounds, or subdivide capped origin tiles until covered."""
        self.queried_ids.add(origin_id)
        self.in_flight_ids.discard(origin_id)
        if certified_radius_m > 0.0:
            self.certified_disks.append((latitude, longitude, certified_radius_m))
        origin_cell = self.cells_by_id.get(origin_id)
        if origin_cell is not None:
            self.uncovered_ids.discard(origin_id)
            is_origin_covered = certified_radius_m >= origin_cell.bound_meters
            if not is_origin_covered:
                require(not is_uncapped, "unum_vision_window_unresolved_cap")
                self._register_subdivided_children(origin_cell)
        if certified_radius_m <= 0.0:
            return 0
        covered_now = 0
        search_m = min(certified_radius_m, UNCAPPED_CERTIFIED_RADIUS_METERS)
        for bucket in _neighbor_cells(latitude, longitude, search_m):
            for candidate in self.cells_by_coord.get(bucket, ()):
                if candidate.cell_id not in self.uncovered_ids:
                    continue
                dist_m = distance_meters(latitude, longitude, candidate.latitude, candidate.longitude)
                if dist_m + candidate.bound_meters <= certified_radius_m:
                    self.uncovered_ids.discard(candidate.cell_id)
                    covered_now += 1
        return covered_now

    def next_batch(self, max_batch_size):
        """Select up to max_batch_size uncovered tiles separated by >=320 km to avoid disk overlap."""
        if not self.uncovered_ids or max_batch_size <= 0:
            return ()
        selected_cells = []
        selected_coords = [
            (self.cells_by_id[cid].latitude, self.cells_by_id[cid].longitude) for cid in self.in_flight_ids
        ]
        self._collect_separated(selected_cells, selected_coords, max_batch_size, _BATCH_SEPARATION_METERS)
        if not selected_cells:
            self._collect_separated(selected_cells, selected_coords, 1, 0.0)
        for cell in selected_cells:
            self.in_flight_ids.add(cell.cell_id)
        return tuple(selected_cells)

    def _collect_separated(self, selected, selected_coords, max_batch_size, min_sep_m):
        chosen_ids = {cell.cell_id for cell in selected}
        total = len(self._ordered_ids)
        start_cursor = self._scan_cursor % total
        for offset in range(total):
            if len(selected) >= max_batch_size:
                return
            cell_id = self._ordered_ids[(start_cursor + offset) % total]
            if cell_id not in self.uncovered_ids or cell_id in self.in_flight_ids or cell_id in chosen_ids:
                continue
            candidate = self.cells_by_id[cell_id]
            if any(
                distance_meters(candidate.latitude, candidate.longitude, lat, lon) < min_sep_m
                for lat, lon in selected_coords
            ):
                continue
            selected.append(candidate)
            selected_coords.append((candidate.latitude, candidate.longitude))
            chosen_ids.add(cell_id)
            self._scan_cursor = (start_cursor + offset + 1) % total

    def is_inside_certified_disk(self, latitude, longitude):
        """Return True iff point (latitude, longitude) lies inside at least one certified disk."""
        for disk_lat, disk_lon, radius_m in self.certified_disks:
            if distance_meters(latitude, longitude, disk_lat, disk_lon) <= radius_m:
                return True
        return False

    def select_off_plan_points(self, sample_size):
        """Select a deterministic stratified sample of covered points independent of sweep centers."""
        if sample_size <= 0:
            return ()
        if self._off_plan_points:
            covered_points = [
                point
                for point in self._off_plan_points
                if self.is_inside_certified_disk(point.latitude, point.longitude)
            ]
        else:
            covered_points = [
                OffPlanPoint(cell.cell_id, cell.latitude, cell.longitude)
                for cell in sorted(self.cells_by_id.values(), key=lambda item: item.cell_id)
                if cell.cell_id not in self.queried_ids and self.is_inside_certified_disk(cell.latitude, cell.longitude)
            ]
        if len(covered_points) <= sample_size:
            return tuple(covered_points)
        step = len(covered_points) / sample_size
        return tuple(covered_points[int(idx * step)] for idx in range(sample_size))
