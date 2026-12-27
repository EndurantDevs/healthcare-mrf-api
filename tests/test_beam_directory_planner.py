# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the adaptive minimal-request Beam ZCTA cover planner."""

from __future__ import annotations

import pytest

from process.beam_directory_contract import MAX_RADIUS, BeamDirectoryError, BeamSearchPage
from process.beam_directory_planner import (
    BeamCoverPlanner,
    ZctaPoint,
    extent_miles_from_area,
    initial_radius_for_density,
    load_census_zctas,
    next_split_queries,
    predicted_next_radius,
    select_verification_zips,
    universe_digest,
)


def _grid_points(rows, cols, *, spacing_deg=0.05, extent=0.5):
    points = []
    code = 10000
    for r in range(rows):
        for c in range(cols):
            code += 1
            points.append(ZctaPoint(f"{code:05d}", 40.0 + r * spacing_deg, -75.0 + c * spacing_deg, extent))
    return tuple(points)


def _practice_stub(practice_id, distance, zip_code):
    return {
        "id": practice_id,
        "type": "practice",
        "attributes": {
            "distance_away": distance,
            "address": {"zip": zip_code},
            "access_points": [],
        },
    }


def test_packaged_census_zcta_reference_covers_50_states_dc_pr_gu():
    points = load_census_zctas()
    zips = {point.zip_code for point in points}
    assert len(points) == 33791
    assert {"00901", "96910", "10001", "99501", "96813"} <= zips
    assert len(universe_digest(points)) == 64


def test_density_radius_and_single_shot_prediction():
    assert initial_radius_for_density(5) == 50
    assert initial_radius_for_density(30) == 25
    assert initial_radius_for_density(60) == 12
    assert initial_radius_for_density(120) == 6
    assert initial_radius_for_density(250) == 3
    assert initial_radius_for_density(400) == 1
    assert predicted_next_radius(50, 400, 100, 300) < 50
    assert 1 <= predicted_next_radius(12, 2000, 100, 750) <= 11
    assert predicted_next_radius(1, 500, 100, 750) == 1


def test_uncapped_cover_certifies_entire_disk_in_one_query():
    points = _grid_points(3, 3, spacing_deg=0.04, extent=0.5)
    planner = BeamCoverPlanner(points)
    zip_code, radius = planner.next_query()
    assert radius == 50
    page = BeamSearchPage(total_practices=0, practices=(), total_access_points=0, max_distance=None, is_capped=False)
    newly_covered, needs_split = planner.apply_result(zip_code, radius, page)
    assert not needs_split
    assert len(newly_covered) == len(points)
    assert planner.next_query() is None


def test_capped_inner_disk_credit_and_radius_shrink():
    points = (
        ZctaPoint("10001", 40.00, -75.00, 0.2),
        ZctaPoint("10002", 40.02, -75.00, 0.2),  # ~1.38 mi -> threshold ~3.28 mi
        ZctaPoint("10003", 40.15, -75.00, 0.2),  # ~10.35 mi -> outside d_max=5.0
    )
    planner = BeamCoverPlanner(points)
    first_zip, first_radius = planner.next_query()
    assert first_zip == "10001"
    capped_page = BeamSearchPage(
        total_practices=300,
        practices=(
            _practice_stub("p1", 0.0, "10001"),
            _practice_stub("p2", 1.4, "10002"),
            _practice_stub("p3", 5.0, "10003"),
        ),
        total_access_points=750,
        max_distance=5.0,
        is_capped=True,
    )
    covered, needs_split = planner.apply_result(first_zip, first_radius, capped_page)
    assert not needs_split
    # 10001 and 10002 are strictly inside d_max=5.0; 10003 sits on boundary and stays uncovered
    assert covered == {"10001", "10002"}
    assert planner.uncovered == {"10003"}
    assert planner.r_est["10003"] < first_radius


def test_r1_dmax_zero_triggers_split_whereas_positive_dmax_certifies():
    points = (ZctaPoint("10001", 40.0, -75.0, 0.2),)
    planner = BeamCoverPlanner(points)
    planner.r_est["10001"] = 1
    page_pos = BeamSearchPage(
        total_practices=150,
        practices=(_practice_stub("p1", 0.0, "10001"), _practice_stub("p2", 0.5, "10002")),
        total_access_points=400,
        max_distance=0.5,
        is_capped=True,
    )
    covered, needs_split = planner.apply_result("10001", 1, page_pos)
    assert covered == {"10001"} and not needs_split

    planner2 = BeamCoverPlanner(points)
    planner2.r_est["10001"] = 1
    page_zero = BeamSearchPage(
        total_practices=150,
        practices=(_practice_stub("p1", 0.0, "10001"),),
        total_access_points=750,
        max_distance=0.0,
        is_capped=True,
    )
    covered2, needs_split2 = planner2.apply_result("10001", 1, page_zero)
    assert covered2 == set() and needs_split2 is True

    splits = next_split_queries("10001", {})
    assert len(splits) == 2
    assert {split_query[2]["accepting_new_patients"] for split_query in splits} == {"true", "false"}
    with pytest.raises(BeamDirectoryError, match="beam_r1_attribute_splits_exhausted"):
        next_split_queries(
            "10001",
            {
                "accepting_new_patients": "true",
                "handicap_accessible": "true",
                "normalized_specialities": "General Practitioner",
                "gender": "F",
            },
        )


def test_ungeocodable_zip_and_off_plan_verification_selection():
    points = _grid_points(2, 5, spacing_deg=1.0, extent=0.5)
    planner = BeamCoverPlanner(points)
    planner.mark_ungeocodable(points[0].zip_code)
    nxt = planner.next_query()
    assert nxt is not None and nxt[0] != points[0].zip_code

    sampled = select_verification_zips(points, {points[1].zip_code}, count=4, excluded_zips={points[0].zip_code})
    assert len(sampled) == 4
    assert points[0].zip_code not in sampled
    assert points[1].zip_code not in sampled


def test_large_area_zcta_has_unbounded_extent_and_preserves_incomplete_coverage():
    """Verify ZCTAs exceeding MAX_RADIUS are neither neighbor-certified nor self-certified."""
    giant_extent = extent_miles_from_area(13780.4)
    assert giant_extent > 99.0
    points = (
        ZctaPoint("99557", 61.5, -159.5, giant_extent),
        ZctaPoint("99558", 61.6, -159.5, 2.0),
    )
    planner = BeamCoverPlanner(points)
    empty_page = BeamSearchPage(
        total_practices=0, practices=(), total_access_points=0, max_distance=None, is_capped=False
    )
    first_zip, first_radius = planner.next_query()
    assert first_zip == "99557" and first_radius == 50
    covered_first, needs_split_first = planner.apply_result(first_zip, first_radius, empty_page)
    assert covered_first == set()
    assert not needs_split_first
    assert "99557" in planner.uncovered
    assert "99557" in planner.max_radius_incomplete

    second_zip, second_radius = planner.next_query()
    assert second_zip == "99558" and second_radius == 50
    covered_second, needs_split_second = planner.apply_result(second_zip, second_radius, empty_page)
    assert covered_second == {"99558"}
    assert not needs_split_second
    assert planner.uncovered == {"99557"}
    assert planner.next_query() is None
    planner.certify_max_radius_fallback("99557")
    assert planner.uncovered == set()
    assert planner.max_radius_incomplete == set()
    assert planner.zip_centroid_fallback_zips == {"99557"}


def test_self_credit_requires_effective_radius_to_cover_origin_extent():
    """Verify origin self-credit waits until query radius or capped d_max covers origin.extent_miles."""
    points = (ZctaPoint("10314", 40.6, -74.15, 3.5),)
    planner = BeamCoverPlanner(points)
    assert planner.r_est["10314"] >= 4
    planner.r_est["10314"] = 2
    uncapped_small = BeamSearchPage(
        total_practices=1,
        practices=(_practice_stub("p1", 0.0, "10314"),),
        total_access_points=2,
        max_distance=0.0,
        is_capped=False,
    )
    covered_small, needs_split_small = planner.apply_result("10314", 2, uncapped_small)
    assert covered_small == set()
    assert not needs_split_small
    assert "10314" in planner.uncovered
    assert planner.r_est["10314"] == 4

    capped_short = BeamSearchPage(
        total_practices=150,
        practices=(_practice_stub("p1", 0.0, "10314"), _practice_stub("p2", 1.5, "10315")),
        total_access_points=400,
        max_distance=1.5,
        is_capped=True,
    )
    covered_short, needs_split_short = planner.apply_result("10314", 4, capped_short)
    assert covered_short == set()
    assert needs_split_short is True
    assert "10314" in planner.uncovered


def test_next_independent_query_skips_overlapping_disks_and_picks_disjoint_regions():
    """Never dispatch two overlapping ZCTA queries concurrently while picking distant regions cleanly."""
    points = (
        ZctaPoint("02903", 41.8240, -71.4128, 1.5),
        ZctaPoint("02904", 41.8550, -71.4300, 1.5),
        ZctaPoint("90001", 33.9731, -118.2479, 1.5),
    )
    planner = BeamCoverPlanner(points)
    first = planner.next_independent_query({})
    assert first is not None
    first_zip, first_radius = first
    assert first_zip in {"02903", "02904"}

    second = planner.next_independent_query({first_zip: first_radius})
    assert second is not None
    assert second[0] == "90001"

    # Only the overlapping RI neighbor remains; it must wait until first_zip completes.
    assert planner.next_independent_query({first_zip: first_radius, "90001": second[1]}) is None
    # Heap entries deferred during scan must remain intact for sequential selection.
    remaining_zip, _ = planner.next_independent_query({"90001": second[1]})
    assert remaining_zip in {"02903", "02904"} - {first_zip}


def test_capped_dmax_zero_respects_min_self_radius():
    """Never shrink a capped d_max=0 ZCTA below its self-certification radius."""
    capped_zero = BeamSearchPage(
        total_practices=13,
        practices=(_practice_stub("p1", 0.0, "55901"),),
        total_access_points=750,
        max_distance=0.0,
        is_capped=True,
    )
    planner = BeamCoverPlanner((ZctaPoint("55901", 44.02, -92.48, 4.885),))
    planner.r_est["55901"] = 6
    covered_six, needs_split_six = planner.apply_result("55901", 6, capped_zero)
    assert covered_six == set()
    assert not needs_split_six
    assert planner.r_est["55901"] == 5

    covered_five, needs_split_five = planner.apply_result("55901", 5, capped_zero)
    assert covered_five == set()
    assert needs_split_five is True
    assert planner.r_est["55901"] == 5

    giant_planner = BeamCoverPlanner((ZctaPoint("99557", 61.5, -159.5, 60.0),))
    covered_giant, needs_split_giant = giant_planner.apply_result("99557", MAX_RADIUS, capped_zero)
    assert covered_giant == set()
    assert needs_split_giant is True
    assert giant_planner.r_est["99557"] == MAX_RADIUS


def test_certify_max_radius_bounded_requires_uncapped_max_radius_result():
    """Allow bounded MAX_RADIUS certification only after an uncapped MAX_RADIUS query."""
    planner = BeamCoverPlanner((ZctaPoint("99557", 61.5, -159.5, 99.35),))
    empty_page = BeamSearchPage(
        total_practices=0, practices=(), total_access_points=0, max_distance=None, is_capped=False
    )
    planner.apply_result("99557", MAX_RADIUS, empty_page)
    assert "99557" in planner.max_radius_incomplete
    assert "99557" in planner.max_radius_uncapped_zips
    planner.certify_max_radius_bounded("99557")
    assert planner.max_radius_incomplete == set()
    assert planner.uncovered == set()
    assert planner.max_radius_bounded_zips == {"99557"}

    capped_planner = BeamCoverPlanner((ZctaPoint("99557", 61.5, -159.5, 99.35),))
    capped_page = BeamSearchPage(
        total_practices=120,
        practices=(_practice_stub("p1", 12.0, "99557"),),
        total_access_points=120,
        max_distance=12.0,
        is_capped=True,
    )
    capped_planner.apply_result("99557", MAX_RADIUS, capped_page)
    assert "99557" in capped_planner.max_radius_incomplete
    assert "99557" not in capped_planner.max_radius_uncapped_zips
    with pytest.raises(BeamDirectoryError, match="beam_max_radius_bounded_zip_invalid"):
        capped_planner.certify_max_radius_bounded("99557")
