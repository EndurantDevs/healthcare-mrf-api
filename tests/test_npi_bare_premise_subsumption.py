# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Serving-side tests for unambiguous 1-to-1 bare-vs-unit premise subsumption."""

from __future__ import annotations

from api.endpoint import npi
from api.npi_address_score_helpers import _subsume_bare_premise_duplicates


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


def test_bare_row_subsumes_into_single_unit_sibling():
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

    assert len(deduped_addresses) == 1
    kept = deduped_addresses[0]
    assert kept["address_key"] == unit_key
    assert kept["address_site_key"] == site
    assert kept["address_score"] == 92
    assert kept["telephone_number"] == "512-555-0100"
    assert kept["phone_number"] == "5125550100"
    assert set(kept["address_sources"]) >= {"nppes", "payer_fhir"}
    assert set(kept["plans_network_array"]) >= {"net-a", "net-b"}
    assert set(kept["_base_row_identities"]) >= {"location:bare-1", "location:unit-1"}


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


def test_active_bare_not_subsumed_into_inactive_unit():
    site = "11111111-1111-1111-1111-111111111111"
    unit_key = "22222222-2222-2222-2222-222222222222"
    active_bare = _build_address(site, site, location_status="active")
    inactive_unit = _build_address(unit_key, site, location_status="inactive")

    kept = _subsume_bare_premise_duplicates([active_bare, inactive_unit])
    assert {entry["address_key"] for entry in kept} == {site, unit_key}

    inactive_bare = _build_address(site, site, location_status="inactive")
    merged = _subsume_bare_premise_duplicates([inactive_bare, inactive_unit])
    assert [entry["address_key"] for entry in merged] == [unit_key]


def test_subsumption_opt_out_and_site_guards():
    site = "11111111-1111-1111-1111-111111111111"
    unit_key = "22222222-2222-2222-2222-222222222222"
    bare = _build_address(site, site)
    unit = _build_address(unit_key, site)

    preserved = npi._dedupe_addresses_by_key([bare, unit], subsume_bare_premise=False)
    assert {entry["address_key"] for entry in preserved} == {site, unit_key}

    conflicting_bare = _build_address(
        site,
        site,
        extra_fields={"_address_site_key_status": "conflicting"},
    )
    conflicting_kept = _subsume_bare_premise_duplicates([conflicting_bare, _build_address(unit_key, site)])
    assert {entry["address_key"] for entry in conflicting_kept} == {site, unit_key}

    city_zip_bare = _build_address(site, site, address_precision="city_zip")
    city_zip_kept = _subsume_bare_premise_duplicates([city_zip_bare, _build_address(unit_key, site)])
    assert {entry["address_key"] for entry in city_zip_kept} == {site, unit_key}


def test_conflicting_sibling_and_network_scope_prevent_subsumption(monkeypatch):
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
    kept_with_conflict = _subsume_bare_premise_duplicates([bare, unit, conflicting])
    assert {entry["address_key"] for entry in kept_with_conflict} == {site, unit_key, conflict_key}

    from api import npi_address_score_helpers as helpers

    monkeypatch.setattr(helpers, "current_network_address_scope", lambda: object())
    scoped_kept = npi._dedupe_addresses_by_key([_build_address(site, site), _build_address(unit_key, site)])
    assert {entry["address_key"] for entry in scoped_kept} == {site, unit_key}
