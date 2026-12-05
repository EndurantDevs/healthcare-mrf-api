# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for streaming multi-network Plan-Net M5 normalization in First Health."""

from __future__ import annotations

import sqlite3

from process.first_health_directory_contract import (
    NETWORK_SPECS,
    PAYER_ORG_ID,
    CofinityLocationDetail,
    CofinityProviderDetail,
    CofinitySearchCard,
    CofinitySearchPage,
    FirstHealthSearchSlice,
)
from process.first_health_directory_normalization import normalize_and_stage
from process.first_health_directory_store import FirstHealthCapture


def _seed_multi_network_capture(conn):
    capture = FirstHealthCapture(conn, '{"v":1}', 1000, is_fresh=True)
    shared_doc = CofinitySearchCard(
        composite_key="1001_20_123456789",
        provider_id="1001",
        location_id="20",
        tin="123456789",
        provider_type_id="1",
        raw_name="Smith  Jane MD",
        practice_name="Midwest Medical Group",
        address_line1="100 Main St",
        address_line2="Ste 200",
        city="Denver",
        address_state="CO",
        zip_code="80202",
        phone="303-555-0100",
        specialties=("Family Medicine",),
        focus_types=("Preventive Care",),
        is_pcp=True,
        is_virtual=False,
        virtual_check="",
        virtual_care_type="",
    )
    blank_name_facility = CofinitySearchCard(
        composite_key="2002_30_987654321",
        provider_id="2002",
        location_id="30",
        tin="987654321",
        provider_type_id="0",
        raw_name="",
        practice_name="",
        address_line1="500 Hospital Blvd",
        address_line2="",
        city="Greeley",
        address_state="CO",
        zip_code="80634",
        phone="970-555-0199",
        specialties=("General Acute Care Hospital",),
        focus_types=(),
        is_pcp=False,
        is_virtual=False,
        virtual_check="",
        virtual_care_type="",
    )
    for slug, cards in (
        ("first-health", (shared_doc, blank_name_facility)),
        ("first-choice-midwest", (shared_doc,)),
        ("cofinity", (shared_doc,)),
    ):
        search_slice = FirstHealthSearchSlice(f"{slug}|CO", slug, "CO")
        capture.record_slice(search_slice, len(cards), 1)
        capture.record_search_page(
            search_slice, 0, CofinitySearchPage(len(cards), 1, 20, 0, "LastName", cards), f"sha-{slug}"
        )
    _seed_details(capture)
    return capture


def _seed_details(capture):
    capture.record_provider_detail(
        "1001_20_123456789",
        CofinityProviderDetail(
            provider_id="1001",
            provider_type="Physician",
            npi="1234567893",
            gender="Female",
            accepting_new_patients=True,
            medical_license="CO-12345",
            practice_name="Midwest Medical Group",
            ecp_flag="No",
            specialties=("Family Medicine",),
            board_certifications=("American Board of Family Medicine",),
            hospital_affiliations=("Denver Health",),
            locations=(
                CofinityLocationDetail(
                    address_line1="100 Main St",
                    address_line2="Ste 200",
                    city="Denver",
                    state="CO",
                    zip_code="80202",
                    county="Denver",
                    phone="303-555-0100",
                    fax="303-555-0101",
                    email="office@example.org",
                    ada_accessible="Yes",
                    is_virtual=False,
                ),
            ),
        ),
        "sha-d1",
    )
    capture.record_provider_detail(
        "2002_30_987654321",
        CofinityProviderDetail(
            provider_id="2002",
            provider_type="Hospital",
            npi="1427314186",
            gender="",
            accepting_new_patients=None,
            medical_license="",
            practice_name="",
            ecp_flag="No",
            specialties=("General Acute Care Hospital",),
            board_certifications=(),
            hospital_affiliations=(),
            locations=(),
        ),
        "sha-d2",
    )


def test_multi_network_streaming_normalization_deduplicates_and_cleans_stage_tables():
    """Verify 3 networks, shared-provider deduplication, blank facility name fallback, and stage table cleanup."""
    conn = sqlite3.connect(":memory:")
    capture = _seed_multi_network_capture(conn)
    telemetry = normalize_and_stage(capture)
    resources_by_type = {}
    for resource_by_field in capture.iter_resources():
        resources_by_type.setdefault(resource_by_field["resourceType"], []).append(resource_by_field)

    org_ids = {org["id"] for org in resources_by_type["Organization"]}
    assert PAYER_ORG_ID in org_ids
    for spec in NETWORK_SPECS:
        assert spec.network_org_id in org_ids
    assert len(resources_by_type["Organization"]) == 6
    assert all(bool(org["name"].strip()) for org in resources_by_type["Organization"])
    assert len(resources_by_type["Practitioner"]) == 1
    assert len(resources_by_type["PractitionerRole"]) == 1

    role = resources_by_type["PractitionerRole"][0]
    net_refs = [
        ext["valueReference"]["reference"] for ext in role["extension"] if ext["url"].endswith("network-reference")
    ]
    assert net_refs == [
        "Organization/cofinity-network-ppo",
        "Organization/first-choice-midwest-network-ppo",
        "Organization/first-health-network-ppo",
    ]
    assert len([ext for ext in role["extension"] if ext["url"].endswith("newpatients")]) == 3

    aff_networks = sorted(
        [entry["reference"] for entry in aff["network"]] for aff in resources_by_type["OrganizationAffiliation"]
    )
    assert aff_networks == [
        [
            "Organization/cofinity-network-ppo",
            "Organization/first-choice-midwest-network-ppo",
            "Organization/first-health-network-ppo",
        ],
        ["Organization/first-health-network-ppo"],
    ]
    assert telemetry["practitioners_with_npi"] == 1
    assert telemetry["facilities_with_npi"] == 1
    remaining_tables = {
        entry[0] for entry in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    assert not any(name.startswith("_norm_stage_") for name in remaining_tables)


def _sample_clinician_card(provider_id, location_id, tin, raw_name, practice_name):
    return CofinitySearchCard(
        composite_key=f"{provider_id}_{location_id}_{tin}",
        provider_id=provider_id,
        location_id=location_id,
        tin=tin,
        provider_type_id="1",
        raw_name=raw_name,
        practice_name=practice_name,
        address_line1=f"{location_id} Oak St",
        address_line2="",
        city="Denver",
        address_state="CO",
        zip_code="80202",
        phone="303-555-0111",
        specialties=("Family Medicine",),
        focus_types=(),
        is_pcp=True,
        is_virtual=False,
        virtual_check="",
        virtual_care_type="",
    )


def test_replaced_search_page_prunes_disappeared_rows_and_preserves_remaining_memberships():
    """Verify replaced search pages drop orphaned network rows while retaining keys still on other pages."""
    conn = sqlite3.connect(":memory:")
    capture = FirstHealthCapture(conn, '{"v":1}', 1000, is_fresh=True)
    kept_card = _sample_clinician_card("3001", "10", "111111111", "Keep  Alex MD", "Keep Clinic")
    dropped_card = _sample_clinician_card("3002", "20", "222222222", "Drop  Sam MD", "Drop Clinic")
    co_slice = FirstHealthSearchSlice("first-health|CO", "first-health", "CO")
    wy_slice = FirstHealthSearchSlice("first-health|WY", "first-health", "WY")
    capture.record_slice(co_slice, 2, 1)
    capture.record_slice(wy_slice, 1, 1)
    capture.record_search_page(
        co_slice, 0, CofinitySearchPage(2, 1, 20, 0, "LastName", (kept_card, dropped_card)), "sha-co-v1"
    )
    capture.record_search_page(wy_slice, 0, CofinitySearchPage(1, 1, 20, 0, "LastName", (kept_card,)), "sha-wy-v1")
    capture.record_search_page(co_slice, 0, CofinitySearchPage(1, 1, 20, 0, "LastName", (kept_card,)), "sha-co-v2")

    assert capture.has_network_composite_key("first-health", "3001_10_111111111") is True
    assert capture.has_network_composite_key("first-health", "3002_20_222222222") is False

    normalize_and_stage(capture)
    practitioners = [entry for entry in capture.iter_resources() if entry["resourceType"] == "Practitioner"]
    assert len(practitioners) == 1
    assert practitioners[0]["name"][0]["family"] == "Keep"
