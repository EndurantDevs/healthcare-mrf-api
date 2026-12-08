# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synthetic unit tests for VBA Vision adaptive ZCTA disk-cover planning."""

import pytest

from process.vba_vision_directory_contract import VbaDirectoryEntry, VbaVisionDirectoryError
from process.vba_vision_directory_planner import (
    VbaCoverPlanner,
    ZipPoint,
    initial_radius_for_density,
    is_origin_distance_consistent,
)


def _entry(zip5, distance_miles):
    return VbaDirectoryEntry(
        entry_key=f"ek-{zip5}",
        office_key=f"ok-{zip5}",
        is_clinician=True,
        is_retail_marker=False,
        raw_name="Doe, Jane",
        display_name="Doe, Jane",
        degree="OD",
        street="100 Main St",
        city="Sample City",
        state="PA",
        zip5=zip5,
        postal_code=zip5,
        phone="412-555-0100",
        distance_miles=distance_miles,
    )


def test_initial_radius_scales_with_density_and_extent():
    """Pick smaller starting radii in dense cores and larger radii in rural/frontier areas."""
    assert initial_radius_for_density(150, 2.0) == 50
    assert initial_radius_for_density(60, 2.0) == 75
    assert initial_radius_for_density(25, 2.0) == 125
    assert initial_radius_for_density(10, 2.0) == 200
    assert initial_radius_for_density(2, 2.0) == 400
    assert initial_radius_for_density(1, 250.0) == 520


def test_planner_covers_neighbors_shrinks_on_cap_and_isolates_unknown_origins():
    """Certify interior neighbors, halve radius on cap, and never certify neighbors of unknown ZIPs."""
    points = (
        ZipPoint("15219", 40.4406, -79.9959, 2.0),
        ZipPoint("15222", 40.4450, -79.9900, 1.5),
        ZipPoint("99501", 61.2181, -149.9003, 5.0),
    )
    planner = VbaCoverPlanner(points)
    batch = planner.next_batch(4)
    assert len(batch) == 2  # PA cluster + distant AK point are spatially independent

    # Mark 15219 unknown -> 15222 must remain uncovered and selectable next
    planner.mark_unknown_origin("15219")
    assert "15222" in planner.uncovered
    assert planner.uncovered_queryable_count() == 2

    # Shrink 15222 after a simulated cap
    prev_radius = planner.radius_by_zip["15222"]
    shrunk = planner.shrink_radius("15222", prev_radius)
    assert shrunk < prev_radius

    # Apply complete windows for 15222 and 99501
    covered_pa = planner.apply_complete_window("15222", shrunk)
    assert "15222" in covered_pa and "15219" in covered_pa
    covered_ak = planner.apply_complete_window("99501", planner.radius_by_zip["99501"])
    assert covered_ak == {"99501"}
    assert planner.uncovered_queryable_count() == 0


def test_origin_distance_consistency_accepts_matching_and_rejects_bogus_fallback():
    """Accept geographically consistent distances and reject far-off fallback coordinates."""
    origin = ZipPoint("15219", 40.4406, -79.9959, 2.0)
    nearby = ZipPoint("15222", 40.4450, -79.9900, 1.5)
    far = ZipPoint("90001", 33.9731, -118.2479, 2.0)
    points_by_zip = {pt.zip_code: pt for pt in (origin, nearby, far)}

    assert is_origin_distance_consistent(origin, [_entry("15222", 0.7)], points_by_zip) is True
    assert is_origin_distance_consistent(origin, [_entry("90001", 2.0)], points_by_zip) is False


def test_planner_requires_origin_extent_containment_and_floors_shrink():
    """Never certify an origin when radius is smaller than its extent, and floor shrinks at extent."""
    rural = ZipPoint("04441", 45.46, -69.59, 27.72)
    dense = ZipPoint("04401", 44.80, -68.77, 3.0)
    planner = VbaCoverPlanner((rural, dense))

    assert planner.min_covering_radius("04441") == 28
    assert planner.apply_complete_window("04441", 25) == set()
    assert "04441" in planner.uncovered

    planner.radius_by_zip["04441"] = 50
    assert planner.shrink_radius("04441", 50) == 28
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_min_radius_exhausted"):
        planner.shrink_radius("04441", 28)

    planner.radius_by_zip["04401"] = 40
    planner.radius_by_zip["04441"] = 60
    planner.shrink_radius("04401", 40)
    assert planner.radius_by_zip["04441"] >= 28

    assert planner.apply_complete_window("04441", 28) == {"04441"}
    assert "04441" not in planner.uncovered
