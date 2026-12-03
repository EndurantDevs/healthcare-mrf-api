# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for TruAssure Dental geometric ZCTA cover planner."""

from process.truassure_dental_directory_contract import MAX_RADIUS, MIN_RADIUS, TruAssureSearchResponse
from process.truassure_dental_directory_planner import (
    TruAssureCoverPlanner,
    ZctaPoint,
    predicted_next_radius,
    select_verification_zips,
)


def _sample_points():
    return (
        ZctaPoint("60601", 41.8853, -87.6217, 1.0),
        ZctaPoint("60602", 41.8832, -87.6324, 1.0),  # ~0.55 mi from 60601
        ZctaPoint("60654", 41.8925, -87.6373, 1.0),  # ~0.95 mi from 60601
        ZctaPoint("60007", 42.0061, -87.9970, 3.0),  # ~21 mi from 60601
    )


def test_uncapped_response_certifies_neighbors_using_actual_origin():
    """Certify neighboring ZCTAs strictly by polygon extent around the API origin."""
    planner = TruAssureCoverPlanner(_sample_points())
    zip_code, radius = planner.next_query()
    assert zip_code in {"60007", "60601", "60602", "60654"}
    assert radius == MAX_RADIUS

    response = TruAssureSearchResponse(
        entries=(),
        origin_latitude=41.8853,
        origin_longitude=-87.6217,
        max_distance=12.0,
        is_capped=False,
        is_ungeocodable=False,
    )
    newly_covered, needs_r1_retry = planner.apply_response(zip_code, radius, response)
    assert not needs_r1_retry
    assert newly_covered == {"60007", "60601", "60602", "60654"}
    assert planner.next_query() is None


def test_capped_response_credits_inner_disk_and_tightens_neighbors():
    """Credit only strictly inner-disk ZCTAs on cap and shrink neighborhood radii."""
    planner = TruAssureCoverPlanner(_sample_points())
    capped = TruAssureSearchResponse(
        entries=(),
        origin_latitude=41.8853,
        origin_longitude=-87.6217,
        max_distance=5.0,
        is_capped=True,
        is_ungeocodable=False,
    )
    newly_covered, needs_r1_retry = planner.apply_response("60601", 50, capped)
    assert not needs_r1_retry
    assert {"60601", "60602", "60654"} <= newly_covered
    assert "60007" not in newly_covered
    assert planner.radius_by_zip["60007"] <= predicted_next_radius(50, 5.0) or planner.radius_by_zip["60007"] == 3


def test_r1_cap_triggers_retry_and_large_zcta_fallback():
    """Request r=1 retry when capped at 1 mile and track giant ZCTAs for max-radius fallback."""
    giant = ZctaPoint("99723", 71.2906, -156.7886, 220.0)
    dense = ZctaPoint("10001", 40.7506, -73.9972, 1.0)
    planner = TruAssureCoverPlanner((dense, giant))

    r1_capped = TruAssureSearchResponse(
        entries=(),
        origin_latitude=40.7506,
        origin_longitude=-73.9972,
        max_distance=0.4,
        is_capped=True,
        is_ungeocodable=False,
    )
    _covered, needs_r1_retry = planner.apply_response("10001", MIN_RADIUS, r1_capped)
    assert needs_r1_retry
    planner.mark_covered("10001")

    giant_uncapped = TruAssureSearchResponse(
        entries=(),
        origin_latitude=71.2906,
        origin_longitude=-156.7886,
        max_distance=10.0,
        is_capped=False,
        is_ungeocodable=False,
    )
    planner.apply_response("99723", MAX_RADIUS, giant_uncapped)
    assert "99723" in planner.max_radius_incomplete
    planner.certify_max_radius_fallback("99723")
    assert "99723" not in planner.uncovered
    assert "99723" in planner.zip_centroid_fallback_zips

    selected = select_verification_zips(_sample_points(), {"60601"}, count=2)
    assert len(selected) == 2 and "60601" not in selected
