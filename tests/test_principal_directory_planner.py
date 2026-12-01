# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Principal Dental ZCTA + territory set-cover planner."""

from __future__ import annotations

import pytest

from process.principal_directory_capture import _require_complete_coverage
from process.principal_directory_contract import MAX_FRONTIER_RADIUS, MAX_RADIUS, MIN_RADIUS
from process.principal_directory_planner import (
    PrincipalCoverPlanner,
    ZipPoint,
    is_origin_geocode_valid,
    load_principal_zip_universe,
    select_verification_zips,
    universe_digest,
)


def _sample_points() -> tuple[ZipPoint, ...]:
    return (
        ZipPoint("50309", 41.5868, -93.6250, 1.5),
        ZipPoint("50310", 41.6150, -93.6650, 2.0),
        ZipPoint("50311", 41.6010, -93.6550, 1.2),
        ZipPoint("99501", 61.2181, -149.9003, 5.0),
    )


def test_packaged_universe_covers_census_and_territories():
    points = load_principal_zip_universe()
    zips = {point.zip_code for point in points}
    assert len(points) >= 33800
    assert "50392" in zips or "50309" in zips
    assert "00901" in zips  # PR
    assert "96910" in zips  # GU
    assert "00802" in zips  # VI
    assert "96799" in zips  # AS
    assert "96950" in zips  # MP
    assert len(universe_digest(points)) == 64


def test_origin_geocode_validation_rejects_midway_and_far_drift():
    point = ZipPoint("50309", 41.5868, -93.6250, 1.5)
    assert is_origin_geocode_valid(point, 41.5887, -93.6278) is True
    assert is_origin_geocode_valid(point, 25.799851, -170.244131) is False
    assert is_origin_geocode_valid(point, 39.7392, -104.9903) is False


def test_cover_planner_certifies_neighbors_and_shrinks_on_pressure():
    planner = PrincipalCoverPlanner(_sample_points())
    first = planner.next_query()
    assert first is not None
    zip_code, radius = first
    assert zip_code in {"50309", "50310", "50311"}
    assert radius >= 20

    shrunk = planner.shrink_radius(zip_code, radius)
    assert shrunk < radius
    assert planner.radius_by_zip[zip_code] == shrunk

    origin = planner.points_by_zip[zip_code]
    newly_covered = planner.apply_complete_window(zip_code, 20, origin.latitude, origin.longitude)
    assert {"50309", "50310", "50311"}.issubset(newly_covered)
    assert planner.uncovered == {"99501"}

    next_step = planner.next_query()
    assert next_step is not None and next_step[0] == "99501"
    ak_origin = planner.points_by_zip["99501"]
    planner.apply_complete_window("99501", next_step[1], ak_origin.latitude, ak_origin.longitude)
    assert planner.uncovered == set()
    assert planner.next_query() is None


def test_spatially_independent_selection_and_verification_stratification():
    points = _sample_points()
    planner = PrincipalCoverPlanner(points)
    independent = planner.next_independent_query({"50309": 50})
    assert independent is not None
    assert independent[0] == "99501"

    selected = select_verification_zips(points, {"50309"}, count=2)
    assert len(selected) == 2
    assert "50309" not in selected


def test_large_extent_zip_shrunk_to_min_radius_remains_uncovered():
    point = ZipPoint("50309", 41.5868, -93.6250, 5.0)
    planner = PrincipalCoverPlanner((point,))
    step = planner.next_query()
    assert step is not None
    zip_code, radius = step
    while radius > MIN_RADIUS:
        radius = planner.shrink_radius(zip_code, radius)
        step = planner.next_query()
        assert step == (zip_code, radius)
    assert radius == MIN_RADIUS

    newly_covered = planner.apply_complete_window(zip_code, MIN_RADIUS, point.latitude, point.longitude)
    assert newly_covered == set()
    assert planner.uncovered == {"50309"}
    assert planner.next_query() is None
    with pytest.raises(ValueError, match="principal_capture_coverage_incomplete"):
        _require_complete_coverage(planner)


def test_max_radius_and_capped_origin_cannot_bypass_containment():
    frontier_point = ZipPoint("99723", 71.2906, -156.7886, float(MAX_FRONTIER_RADIUS))
    frontier_planner = PrincipalCoverPlanner((frontier_point,))
    step = frontier_planner.next_query()
    assert step == ("99723", MAX_FRONTIER_RADIUS)
    assert (
        frontier_planner.apply_complete_window(
            "99723", MAX_FRONTIER_RADIUS, frontier_point.latitude, frontier_point.longitude
        )
        == set()
    )
    assert frontier_planner.uncovered == {"99723"}
    assert frontier_planner.next_query() is None
    with pytest.raises(ValueError, match="principal_capture_coverage_incomplete"):
        _require_complete_coverage(frontier_planner)

    dense_points = tuple(
        ZipPoint(f"100{idx:02d}", 40.75 + idx * 0.002, -73.99, 60.0 if idx == 0 else 0.5) for idx in range(15)
    )
    dense_planner = PrincipalCoverPlanner(dense_points)
    dense_planner.radius_by_zip["10000"] = MAX_RADIUS
    covered = dense_planner.apply_complete_window("10000", MAX_RADIUS, 40.75, -73.99)
    assert "10000" not in covered
    assert "10000" in dense_planner.uncovered
    with pytest.raises(ValueError, match="principal_capture_coverage_incomplete"):
        _require_complete_coverage(dense_planner)


def test_unshrunk_origin_drift_expands_and_certifies_when_within_limit():
    point = ZipPoint("50309", 41.5868, -93.6250, 2.0)
    planner = PrincipalCoverPlanner((point,))
    planner.radius_by_zip["50309"] = 3
    step = planner.next_query()
    assert step == ("50309", 3)
    # 2.0 extent + 1.5 padding + ~0 drift = 3.5 > 3 -> requeues at radius 4
    assert planner.apply_complete_window("50309", 3, point.latitude, point.longitude) == set()
    assert planner.uncovered == {"50309"}
    retry = planner.next_query()
    assert retry == ("50309", 4)
    assert planner.apply_complete_window("50309", 4, point.latitude, point.longitude) == {"50309"}
    assert planner.uncovered == set()
