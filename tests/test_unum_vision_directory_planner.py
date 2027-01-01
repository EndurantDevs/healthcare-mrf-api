# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Unum First Look Vision exact boundary-tile cover planner."""

import pytest

from process.importers.provider_directory.unum_vision.contract import UnumVisionDirectoryError
from process.importers.provider_directory.unum_vision.planner import (
    MAX_SUBDIVIDE_DEPTH,
    OffPlanPoint,
    UnumVisionCoverPlanner,
    build_cover_cell,
    distance_meters,
    load_cover_cells,
    load_off_plan_centroids,
    universe_digest,
)


def test_load_cover_cells_and_off_plan_centroids():
    """Load exact 0.5-degree tiles for all 56 US jurisdictions and independent Census ZCTA probes."""
    cells = load_cover_cells()
    assert len(cells) > 4500
    assert all(cell.bound_meters > 0.0 and cell.bound_meters < 45000.0 for cell in cells)
    vi_cells = [cell for cell in cells if 17.5 <= cell.latitude <= 18.5 and -65.5 <= cell.longitude <= -64.5]
    assert len(vi_cells) >= 2
    assert len(universe_digest(cells)) == 64

    off_plan = load_off_plan_centroids()
    zips = {point.zip_code for point in off_plan}
    assert len(off_plan) > 33000
    assert "10001" in zips
    assert "00901" in zips


def test_planner_covers_disks_and_picks_separated_batches():
    """Cover nearby tiles via exact corner bounds and pick mutually distant batch centers."""
    cells = (
        build_cover_cell("tx-1", 30.0, -98.0, 30.5, -97.5),
        build_cover_cell("tx-2", 30.0, -97.5, 30.5, -97.0),
        build_cover_cell("dfw-1", 32.5, -97.0, 33.0, -96.5),
        build_cover_cell("sea-1", 47.5, -122.5, 48.0, -122.0),
    )
    probes = (OffPlanPoint("78701", 30.2672, -97.7431),)
    planner = UnumVisionCoverPlanner(cells, off_plan_points=probes)
    first_batch = planner.next_batch(2)
    assert len(first_batch) == 2
    assert (
        distance_meters(
            first_batch[0].latitude, first_batch[0].longitude, first_batch[1].latitude, first_batch[1].longitude
        )
        > 250000.0
    )

    for cell in first_batch:
        planner.apply_certified_disk(cell.cell_id, cell.latitude, cell.longitude, 150000.0, is_uncapped=True)
    while planner.uncovered_count > 0:
        for cell in planner.next_batch(2):
            planner.apply_certified_disk(cell.cell_id, cell.latitude, cell.longitude, 150000.0, is_uncapped=True)

    assert planner.uncovered_count == 0
    assert planner.is_inside_certified_disk(30.2650, -97.7300)
    selected_probes = planner.select_off_plan_points(5)
    assert selected_probes == probes


def test_capped_tile_subdivides_until_covered_and_fails_closed_at_max_depth():
    """Subdivide capped tiles whose radius is below their corner bound and fail closed at depth limit."""
    origin = build_cover_cell("metro-1", 40.5, -74.5, 41.0, -74.0)
    planner = UnumVisionCoverPlanner((origin,))
    planner.apply_certified_disk(origin.cell_id, origin.latitude, origin.longitude, 15000.0, is_uncapped=False)
    assert origin.cell_id not in planner.uncovered_ids
    assert planner.uncovered_count == 4
    assert all(cid.startswith("metro-1/") for cid in planner.uncovered_ids)

    deep_cell = build_cover_cell("deep-1", 40.70, -74.02, 40.71, -74.01, depth=MAX_SUBDIVIDE_DEPTH)
    deep_planner = UnumVisionCoverPlanner((deep_cell,))
    with pytest.raises(UnumVisionDirectoryError, match="unum_vision_window_unresolved_cap"):
        deep_planner.apply_certified_disk(
            deep_cell.cell_id, deep_cell.latitude, deep_cell.longitude, 100.0, is_uncapped=False
        )
