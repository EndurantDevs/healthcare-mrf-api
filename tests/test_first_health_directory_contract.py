# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for First Health multi-network query contracts and 50-egress AIMD pacing."""

from __future__ import annotations

import pytest

from process.first_health_directory_contract import (
    DEFAULT_OFF_PLAN_PROBES,
    ENDPOINT_SCOPE,
    INITIAL_PROXY_CONCURRENCY,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    NETWORK_SPECS,
    FirstHealthDirectoryError,
    FirstHealthSearchSlice,
    FirstHealthSessionExpired,
    build_base_network_search,
    build_paging_body,
    build_slice_search_body,
    build_zip_probe_search_body,
    make_slice_key,
    network_spec_for_slug,
    parse_detail_html,
    parse_search_result_html,
)
from process.first_health_directory_pacing import FirstHealthAdaptiveSlots


def test_network_specs_cover_all_three_public_first_health_networks():
    """Verify exact SelectNetworkType network definitions and isolated endpoint scope."""
    assert ENDPOINT_SCOPE == "https://providerlocator.firsthealth.com/LocateProvider"
    assert [spec.slug for spec in NETWORK_SPECS] == ["first-health", "first-choice-midwest", "cofinity"]
    assert [spec.client_specific_code for spec in NETWORK_SPECS] == ["", "FCOM", "COFI"]
    assert all(spec.network_id == "3" for spec in NETWORK_SPECS)
    assert len({spec.network_org_id for spec in NETWORK_SPECS}) == 3
    assert {probe.network_slug for probe in DEFAULT_OFF_PLAN_PROBES} == {
        "first-health",
        "first-choice-midwest",
        "cofinity",
    }


def test_slice_and_probe_builders_encode_network_codes():
    """Check whole-state search, ZIP probe, and paging JSON payloads across networks."""
    fh_spec = network_spec_for_slug("first-health")
    fcom_spec = network_spec_for_slug("first-choice-midwest")
    cofi_spec = network_spec_for_slug("cofinity")
    assert build_base_network_search(fh_spec)["search"]["ClientSpecificCode"] == ""
    assert build_base_network_search(fcom_spec)["search"]["ClientSpecificCode"] == "FCOM"
    assert build_base_network_search(cofi_spec)["search"]["ClientSpecificCode"] == "COFI"

    slice_key = make_slice_key("first-choice-midwest", "co")
    assert slice_key == "first-choice-midwest|CO"
    search_slice = FirstHealthSearchSlice(slice_key=slice_key, network_slug="first-choice-midwest", state_code="CO")
    body = build_slice_search_body(search_slice)["search"]
    assert body["State"] == "CO"
    assert body["LocationType"] == "-1"
    assert body["ClientSpecificCode"] == "FCOM"
    assert "CountyCodes" not in body

    zip_body = build_zip_probe_search_body(cofi_spec, "48201", radius_miles=5)["search"]
    assert zip_body["Zipcode"] == "48201"
    assert zip_body["Radius"] == "5"
    assert zip_body["ClientSpecificCode"] == "COFI"

    paging_body = build_paging_body(12, 250000, 12500)["sortingPagingInfo"]
    assert paging_body["CurrentPageIndex"] == "12"
    assert paging_body["PageSize"] == "20"
    assert paging_body["TotalRecords"] == "250000"

    with pytest.raises(FirstHealthDirectoryError, match="first_health_network_slug_invalid"):
        network_spec_for_slug("unknown-network")
    with pytest.raises(FirstHealthDirectoryError, match="first_health_zip_probe_invalid"):
        build_zip_probe_search_body(fh_spec, "BAD")


def test_html_error_translation_preserves_session_expiry():
    """Map redirected search/detail HTML to FirstHealthSessionExpired cleanly."""
    with pytest.raises(FirstHealthSessionExpired, match="first_health_session_redirected"):
        parse_search_result_html('<form id="formNetworkType"></form>', expected_state="TX")
    with pytest.raises(FirstHealthSessionExpired, match="first_health_detail_session_expired"):
        parse_detail_html('"SelectNetworkType"', expected_provider_id="1001")


@pytest.mark.asyncio
async def test_adaptive_slots_support_50_egress_scaling_and_throttle_backoff():
    """Verify AIMD starts at 50 slots, scales up toward 100 under health, and halves on throttle."""
    clock_ticks = [0.0]
    slots = FirstHealthAdaptiveSlots(
        capacity=MAX_PROXY_CONCURRENCY,
        initial_limit=INITIAL_PROXY_CONCURRENCY,
        max_rps=MAX_REQUESTS_PER_SECOND,
        rate_per_slot=2.0,
        clock=lambda: clock_ticks[0],
    )
    assert slots.limit == 50
    assert slots.capacity == 100
    assert slots.effective_rps == 100.0

    # Simulate sustained saturation and healthy outcomes -> additive recovery above 50
    slots.active = 50
    slots.waiters = 5
    slots.saturated_since = 0.0
    clock_ticks[0] = 25.0
    for _ in range(12):
        slots.observe_outcome("healthy", send_epoch=0, send_limit=50, now=clock_ticks[0])
    assert slots.limit == 60
    assert slots.recoveries == 1
    assert slots.effective_rps == 120.0

    # Immediate halving on throttle
    slots.observe_outcome("throttle", send_epoch=1, send_limit=60, now=clock_ticks[0])
    assert slots.limit == 30
    assert slots.reductions == 1
    assert slots.throttled_responses == 1

    # Outage probing activates after 21/24 transient failures
    for _ in range(24):
        slots.observe_outcome(
            "transient", send_epoch=slots.reductions + slots.recoveries, send_limit=slots.limit, now=clock_ticks[0]
        )
    assert slots.outage_epoch >= 1
    assert slots.probe_after is not None
    waited_delays = []

    async def fake_wait(delay_seconds):
        waited_delays.append(delay_seconds)
        clock_ticks[0] += delay_seconds

    await slots.wait_outage_probe(fake_wait)
    assert waited_delays == [30.0]
    assert slots.outage_probes == 1
    assert slots.is_in_outage is True


def test_adaptive_slots_phase_capacity_and_transient_backoff():
    """Verify search-phase capacity capping and 8% transient failure AIMD backoff."""
    slots = FirstHealthAdaptiveSlots(
        capacity=MAX_PROXY_CONCURRENCY,
        initial_limit=INITIAL_PROXY_CONCURRENCY,
        max_rps=MAX_REQUESTS_PER_SECOND,
        rate_per_slot=2.0,
        clock=lambda: 0.0,
    )
    slots.set_phase_capacity(50, initial_limit=50)
    assert slots.capacity == 50
    assert slots.limit == 50
    slots.set_phase_capacity(100, initial_limit=50)
    assert slots.capacity == 100
    assert slots.limit == 50

    for idx in range(16):
        outcome = "transient" if idx in {0, 15} else "healthy"
        slots.observe_outcome(outcome, send_epoch=0, send_limit=slots.limit, now=0.0)
    assert slots.limit == 25
    assert slots.reductions == 1
