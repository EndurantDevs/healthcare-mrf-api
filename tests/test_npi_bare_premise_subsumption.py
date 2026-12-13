# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Keep evidence attached to its exact address within a shared premise."""

from __future__ import annotations

import json
from unittest.mock import AsyncMock

import pytest

from api import provider_batch
from api.endpoint import npi
from tests.provider_profile_snapshot_test_support import (
    stub_provider_profile_snapshot as stub_provider_profile_snapshot,
)
from tests.test_npi_location_paging import ADDRESS_A, SITE_A, _detail_request, _install_route_mocks


def _build_address(
    address_key: str,
    site_key: str,
    *,
    location_status: str = "active",
    address_precision: str = "street",
    extra_fields: dict | None = None,
) -> dict:
    """Build a synthetic serving address record for subsumption checks."""
    address_map = {
        "address_key": address_key,
        "address_site_key": site_key,
        "formatted_address": "100 Main Street, Austin, TX 78701",
        "address_precision": address_precision,
        "address_score": 80,
        "address_score_tier": 3,
        "location_status": location_status,
        "address_sources": [],
        "plans_network_array": [],
        "_base_row_identities": [],
    }
    if extra_fields:
        address_map.update(extra_fields)
    return address_map


def test_premise_group_keeps_evidence_with_its_exact_member():
    site = "11111111-1111-1111-1111-111111111111"
    unit_key = "22222222-2222-2222-2222-222222222222"
    bare = _build_address(
        site,
        site,
        extra_fields={
            "address_score": 92,
            "address_score_tier": 4,
            "telephone_number": "512-555-0100",
            "address_sources": ["nppes"],
            "plans_network_array": ["net-a"],
            "_base_row_identities": ["location:bare-1"],
        },
    )
    unit = _build_address(
        unit_key,
        site,
        location_status="unknown",
        extra_fields={
            "formatted_address": "100 Main Street, Suite 200, Austin, TX 78701",
            "address_score": 78,
            "address_score_tier": 3,
            "address_sources": ["payer_fhir"],
            "plans_network_array": ["net-b"],
            "_base_row_identities": ["location:unit-1"],
        },
    )

    deduped_addresses = npi._dedupe_addresses_by_key([bare, unit])

    (group,) = npi._group_provider_locations_by_premise(deduped_addresses)
    assert group["group_key"] == site
    members_by_key = {member["address_key"]: member for member in group["members"]}
    assert len(group["members"]) == 2
    assert members_by_key[site]["phone_number"] == "5125550100"
    assert members_by_key[site]["address_score"] == 92
    assert members_by_key[site]["plans_network_array"] == ["net-a"]
    kept = members_by_key[unit_key]
    assert kept["address_score"] == 78
    assert kept["location_status"] == "unknown"
    assert not kept.get("telephone_number")
    assert not kept.get("phone_number")
    assert kept["address_sources"] == ["payer_fhir"]
    assert kept["plans_network_array"] == ["net-b"]
    assert kept["_base_row_identities"] == ["location:unit-1"]


def _office_pair():
    bare = _build_address(SITE_A, SITE_A, location_status="unknown", extra_fields={"address_score": 45})
    unit = _build_address(ADDRESS_A, SITE_A, extra_fields={"address_score": 34, "second_line": "Suite 200"})
    return [bare, unit]


@pytest.mark.parametrize("selector", ["flat", "premise", "unit"])
async def test_detail_applies_threshold_to_each_exact_member(monkeypatch, selector):
    _install_route_mocks(monkeypatch)
    monkeypatch.setattr(npi, "_fetch_npi_location_candidates", AsyncMock(return_value=_office_pair()))
    monkeypatch.setattr(npi, "_fetch_provider_directory_address_overlay", AsyncMock(return_value=[]))
    monkeypatch.setattr(npi, "_apply_location_statuses", AsyncMock())
    request = _detail_request(limit="4")
    if selector == "premise":
        request.args["address_grouping"] = "premise"
    elif selector == "unit":
        request.args["address_key"] = ADDRESS_A
    result = json.loads((await npi.get_npi(request, "1234567890")).body)
    if selector == "premise":
        (group,) = result["address_groups"]
        assert group["member_pagination"]["total"] == 1
        members = group["members"]
    else:
        members = result["address_list"]
    # Selecting the suite alone makes it eligible for fallback at its own score.
    expected = (ADDRESS_A, 34, "active") if selector == "unit" else (SITE_A, 45, "unknown")
    assert [(address["address_key"], address["address_score"], address["location_status"]) for address in members] == [
        expected
    ]


@pytest.mark.parametrize("minimum", [0, 45])
@pytest.mark.parametrize("scoped", [False, True])
async def test_batch_keeps_the_same_exact_scores(monkeypatch, minimum, scoped):
    identity = 1234567890
    monkeypatch.setattr(npi, "_fetch_npi_location_candidates_map", AsyncMock(return_value={identity: _office_pair()}))
    fetch_overlay = AsyncMock(return_value={})
    monkeypatch.setattr(npi, "_fetch_provider_directory_address_overlay_map", fetch_overlay)
    if scoped:
        monkeypatch.setattr(npi, "current_network_address_scope", lambda: object())
    monkeypatch.setattr(npi, "_apply_location_statuses", AsyncMock())
    options = provider_batch.BatchAddressFilterOptions(
        score_filter=provider_batch.AddressScoreFilterOptions(min_address_score=minimum)
    )
    ranked = await provider_batch.rank_batch_addresses([identity], None, filter_options=options)
    assert fetch_overlay.await_count == (0 if scoped else 1)
    expected = {SITE_A: 45} if minimum else {SITE_A: 45, ADDRESS_A: 34}
    assert {address["address_key"]: address["address_score"] for address in ranked[identity]} == expected


@pytest.mark.parametrize("extra_info", ["false", "true"])
async def test_grouped_batch_preserves_status_through_hydration(monkeypatch, extra_info):
    identity = 1234567890
    bare, unit = _office_pair()
    bare.update(address_score=100, location_status="active")
    unit.update(address_score=100, location_status="unknown")
    monkeypatch.setattr(npi, "_build_npi_identity_details_map", AsyncMock(return_value={identity: {"npi": identity}}))
    monkeypatch.setattr(npi, "_fetch_npi_location_candidates_map", AsyncMock(return_value={identity: [bare, unit]}))
    monkeypatch.setattr(npi, "_fetch_provider_directory_address_overlay_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi, "_apply_location_statuses", AsyncMock())
    monkeypatch.setattr(npi, "_fetch_other_names_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi, "_fetch_provider_enrichment_summary_map", AsyncMock(return_value={}))
    monkeypatch.setattr(
        npi, "_project_provider_network_metadata", AsyncMock(side_effect=lambda providers, **_options: providers)
    )
    args = provider_batch.parse_native_batch_query({"address_grouping": "premise", "extra_info": extra_info})
    params = npi._normalize_npi_batch_request({"npis": [identity], "address_limit": 1})
    state = await provider_batch._prepare_native_batch([identity], args, None)
    (item,) = await provider_batch._hydrate_native_batch([identity], state, params, args, None)
    (group,) = item["provider"]["address_groups"]
    assert group["group_key"] == SITE_A
    assert group["member_pagination"]["total"] == 2
    assert {address["address_key"]: address["location_status"] for address in group["members"]} == {
        SITE_A: "active",
        ADDRESS_A: "unknown",
    }


def test_bare_row_kept_with_multiple_unit_siblings():
    site = "11111111-1111-1111-1111-111111111111"
    bare = _build_address(site, site, extra_fields={"address_sources": ["nppes"]})
    unit_a = _build_address("22222222-2222-2222-2222-222222222222", site)
    unit_b = _build_address("33333333-3333-3333-3333-333333333333", site)

    deduped_addresses = npi._dedupe_addresses_by_key([bare, unit_a, unit_b])

    assert {entry["address_key"] for entry in deduped_addresses} == {
        site,
        "22222222-2222-2222-2222-222222222222",
        "33333333-3333-3333-3333-333333333333",
    }


def test_inactive_unit_keeps_its_own_key_regardless_of_bare_status():
    site = "11111111-1111-1111-1111-111111111111"
    unit_key = "22222222-2222-2222-2222-222222222222"
    active_bare = _build_address(site, site, location_status="active")
    inactive_unit = _build_address(unit_key, site, location_status="inactive")

    kept = npi._dedupe_addresses_by_key([active_bare, inactive_unit])
    assert {entry["address_key"] for entry in kept} == {site, unit_key}

    inactive_bare = _build_address(site, site, location_status="inactive")
    merged = npi._dedupe_addresses_by_key([inactive_bare, inactive_unit])
    assert {entry["address_key"] for entry in merged} == {site, unit_key}


def test_equal_scores_and_site_conflicts_keep_distinct_members():
    site = "11111111-1111-1111-1111-111111111111"
    unit_key = "22222222-2222-2222-2222-222222222222"
    bare = _build_address(site, site)
    unit = _build_address(unit_key, site)

    preserved = npi._dedupe_addresses_by_key([bare, unit])
    assert {entry["address_key"] for entry in preserved} == {site, unit_key}

    conflicting_bare = _build_address(
        site,
        site,
        extra_fields={"_address_site_key_status": "conflicting"},
    )
    conflicting_kept = npi._dedupe_addresses_by_key([conflicting_bare, _build_address(unit_key, site)])
    assert {entry["address_key"] for entry in conflicting_kept} == {site, unit_key}

    city_zip_bare = _build_address(site, site, address_precision="city_zip")
    city_zip_kept = npi._dedupe_addresses_by_key([city_zip_bare, _build_address(unit_key, site)])
    assert {entry["address_key"] for entry in city_zip_kept} == {site, unit_key}


def test_conflicting_sibling_keeps_exact_members():
    site = "11111111-1111-1111-1111-111111111111"
    other_site = "44444444-4444-4444-4444-444444444444"
    unit_key = "22222222-2222-2222-2222-222222222222"
    conflict_key = "33333333-3333-3333-3333-333333333333"
    bare = _build_address(site, site)
    unit = _build_address(unit_key, site)
    conflicting = _build_address(
        conflict_key,
        site,
        extra_fields={
            "_address_site_keys": [site, other_site],
            "_address_site_key_status": "conflicting",
        },
    )
    kept_with_conflict = npi._dedupe_addresses_by_key([bare, unit, conflicting])
    assert {entry["address_key"] for entry in kept_with_conflict} == {site, unit_key, conflict_key}
