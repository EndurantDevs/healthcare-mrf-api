# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify lossless flat same-site address collapse, winner selection, and network union."""

from __future__ import annotations

import json
import time
from collections import OrderedDict
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import provider_batch, provider_detail_network_metadata
from api.endpoint import npi as npi_module
from api.npi_address_alias_hydration import (
    ALIAS_IDENTITY_TARGETS_FIELD,
    ALIAS_ROW_IDENTITIES_FIELD,
    CollapsedAliasHydrationError,
)
from api.npi_address_score_helpers import _merge_hydrated_location_candidates, _selected_base_identity_list
from api.npi_address_site_collapse import (
    MERGED_ADDRESS_KEYS_FIELD,
    bind_merged_office_address_keys,
    can_fold_site_specificity,
    collapse_same_site_addresses,
    collect_list_selected_location_keys,
    current_merged_office_address_keys,
    merge_hydrated_list_locations,
    rollup_merged_office_memberships,
)
from tests.provider_profile_snapshot_test_support import (
    stub_provider_profile_snapshot as stub_provider_profile_snapshot,
)
from tests.test_npi_location_paging import _detail_request, _install_route_mocks

SITE_1 = "11111111-1111-4111-8111-111111111111"
SITE_2 = "22222222-2222-4222-8222-222222222222"
AK_1A = "aaaaaaaa-1111-4111-8111-111111111111"
AK_1B = "bbbbbbbb-1111-4111-8111-111111111111"
AK_1C = "cccccccc-1111-4111-8111-111111111111"
AK_1D = "abababab-1111-4111-8111-111111111111"
AK_2A = "dddddddd-2222-4222-8222-222222222222"
AK_2B = "eeeeeeee-2222-4222-8222-222222222222"
NPI_SYNTH = 1234567890
NPI_OTHER = 1234567899


def _row(
    address_key: str,
    site_key: str,
    first_line: str,
    second_line: str = "",
    *,
    score: int | None = 92,
    status: str = "active",
    extra: dict | None = None,
) -> dict:
    formatted = f"{first_line}, {second_line}, Austin, TX 78701" if second_line else f"{first_line}, Austin, TX 78701"
    address_by_field = {
        "npi": NPI_SYNTH,
        "address_key": address_key,
        "address_site_key": site_key,
        "premise_key": site_key,
        "first_line": first_line,
        "second_line": second_line,
        "city_name": "Austin",
        "state_code": "TX",
        "postal_code": "78701",
        "formatted_address": formatted,
        "address_precision": "street",
        "type": "practice",
        "address_score": score,
        "confidence_score": score,
        "confidence_tier": None if score is None else (4 if score >= 85 else 3),
        "location_status": status,
        "address_sources": ["payer_fhir"],
        "source_record_ids": [],
        "source_count": 1,
        "independent_source_count": 1,
        "multi_source_confirmed": False,
        "_base_row_identities": [f"location:{address_key}"],
    }
    if extra:
        address_by_field.update(extra)
    return address_by_field


def test_collapse_merges_guarded_hyphen_alias_and_bare_preferring_clean_corroborated_suite():
    suite_clean = _row(
        AK_1A,
        SITE_1,
        "100 Oak Road",
        "Suite 321",
        score=98,
        extra={
            "source_record_ids": [
                "provider_directory_fhir:location:payer1:role1:loc1",
                "provider_directory_fhir:location:payer2:role2:loc2",
                "provider_directory_fhir:location:payer3:role3:loc3",
            ],
            "source_count": 1,
        },
    )
    suite_hyphen = _row(
        AK_1B,
        SITE_1,
        "100 Oak Road",
        "Suite 3-21",
        score=98,
        extra={
            "source_record_ids": ["provider_directory_fhir:location:payer4:role4:loc4"],
            "source_count": 2,
            "address_sources": ["nppes", "payer_fhir"],
        },
    )
    bare = _row(SITE_1, SITE_1, "100 Oak Road", "", score=98, extra={"address_sources": ["nppes"]})

    collapsed, merged_map = collapse_same_site_addresses([suite_hyphen, bare, suite_clean], npi=NPI_SYNTH)

    assert len(collapsed) == 1
    winner = collapsed[0]
    assert winner["address_key"] == AK_1A
    assert winner["second_line"] == "Suite 321"
    assert winner["address_score"] == 98
    assert winner["source_count"] == 2
    assert winner["independent_source_count"] == 1
    assert winner["multi_source_confirmed"] is False
    assert winner[MERGED_ADDRESS_KEYS_FIELD] == (AK_1A, AK_1B, SITE_1)
    assert winner["_base_row_identities"] == [f"location:{AK_1A}"]
    assert set(winner[ALIAS_ROW_IDENTITIES_FIELD]) == {f"location:{AK_1B}", f"location:{SITE_1}"}
    assert set(winner["address_sources"]) == {"nppes", "payer_fhir"}
    assert merged_map == {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B, SITE_1)}


def test_collapse_merges_room_and_suite_alias_and_bare_into_standard_suite():
    ste = _row(AK_1A, SITE_1, "200 Pine Blvd", "Suite 202", score=97)
    rm = _row(AK_1B, SITE_1, "200 Pine Blvd", "Rm 202", score=97)
    bare = _row(SITE_1, SITE_1, "200 Pine Blvd", "", score=97)

    collapsed, merged_map = collapse_same_site_addresses([rm, bare, ste], npi=NPI_SYNTH)

    assert [office["address_key"] for office in collapsed] == [AK_1A]
    assert merged_map == {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B, SITE_1)}


@pytest.mark.parametrize(
    ("first_unit", "second_unit"),
    [
        ("Suite 1-2", "Suite 12"),
        ("Suite 1/2", "Suite 12"),
        ("Suite 1 & 2", "Suite 12"),
        ("Suite 10/12", "Suite 1012"),
        ("Suite 101-105", "Suite 101105"),
        ("Suite 9-15", "Suite 915"),
        ("Suite 1", "Apartment 1"),
        ("Suite I", "Suite 1"),
        ("Floor 2", "Floor 3"),
        ("Floor 2", "Floor 3 Suite 300"),
        ("East Wing Suite 100", "West Wing Suite 100"),
        ("", "PMB 18"),
    ],
)
def test_collapse_rejects_ambiguous_range_qualifier_pmb_and_unit_family_false_merges(first_unit, second_unit):
    first = _row(AK_1A, SITE_1, "300 Main St", first_unit, score=90)
    second = _row(AK_1B, SITE_1, "300 Main St", second_unit, score=90)

    collapsed, merged_map = collapse_same_site_addresses([first, second], npi=NPI_SYNTH)

    assert {office["address_key"] for office in collapsed} == {AK_1A, AK_1B}
    assert merged_map == {}


def test_collapse_blocks_range_bypass_via_container_pair_and_line1_compounds():
    range_row = _row(AK_1A, SITE_1, "300 Main St", "Suite 1-2", score=90)
    bldg_row = _row(AK_1B, SITE_1, "300 Main St", "Building 1 Suite 2", score=90)
    suite_1 = _row(AK_1C, SITE_1, "300 Main St", "Suite 1", score=90)
    suite_2 = _row(AK_1D, SITE_1, "300 Main St", "Suite 2", score=90)

    collapsed, merged_map = collapse_same_site_addresses([range_row, bldg_row, suite_1, suite_2], npi=NPI_SYNTH)
    assert {office["address_key"] for office in collapsed} == {AK_1A, AK_1B, AK_1C, AK_1D}
    assert merged_map == {}

    line1_compound = _row(AK_2A, SITE_2, "300 Main St 1 & 2", "", score=90)
    suite_12 = _row(AK_2B, SITE_2, "300 Main St", "Suite 12", score=90)
    collapsed_line1, merged_line1 = collapse_same_site_addresses([line1_compound, suite_12], npi=NPI_SYNTH)
    assert {office["address_key"] for office in collapsed_line1} == {AK_2A, AK_2B}
    assert merged_line1 == {}


def test_collapse_merges_container_tenant_concatenation_and_multi_char_roman_containers():
    bldg_hyphen = _row(AK_1A, SITE_1, "100 Medical Pkwy", "Building 2-104", score=94)
    bldg_suite = _row(AK_1B, SITE_1, "100 Medical Pkwy", "Building 2, Suite 104", score=94)
    collapsed_bldg, merged_bldg = collapse_same_site_addresses([bldg_hyphen, bldg_suite], npi=NPI_SYNTH)
    assert [office["address_key"] for office in collapsed_bldg] == [AK_1B]
    assert merged_bldg == {(NPI_SYNTH, AK_1B): (AK_1B, AK_1A)}

    suite_concat = _row(AK_2A, SITE_2, "200 Medical Pkwy", "Suite C850", score=94)
    bldg_c_suite = _row(AK_2B, SITE_2, "200 Medical Pkwy", "Building C, Suite 850", score=94)
    collapsed_c, merged_c = collapse_same_site_addresses([suite_concat, bldg_c_suite], npi=NPI_SYNTH)
    assert [office["address_key"] for office in collapsed_c] == [AK_2B]
    assert merged_c == {(NPI_SYNTH, AK_2B): (AK_2B, AK_2A)}

    roman_ii = _row(AK_1C, SITE_1, "300 Medical Pkwy", "Building II Suite 200", score=94)
    arabic_2 = _row(AK_1D, SITE_1, "300 Medical Pkwy", "Building 2 Suite 200", score=94)
    collapsed_roman, _ = collapse_same_site_addresses([roman_ii, arabic_2], npi=NPI_SYNTH)
    assert [office["address_key"] for office in collapsed_roman] == [AK_1D]


def test_collapse_guards_multi_container_multi_floor_and_unscored_rows():
    suite_only = _row(AK_1A, SITE_1, "400 Campus Dr", "Suite 100", score=92)
    bldg_2_suite = _row(AK_1B, SITE_1, "400 Campus Dr", "Building 2 Suite 100", score=92)
    bldg_1_only = _row(AK_1C, SITE_1, "400 Campus Dr", "Building 1", score=92)
    collapsed_mc, merged_mc = collapse_same_site_addresses([suite_only, bldg_2_suite, bldg_1_only], npi=NPI_SYNTH)
    assert {office["address_key"] for office in collapsed_mc} == {AK_1A, AK_1B, AK_1C}
    assert merged_mc == {}

    fl_2 = _row(AK_2A, SITE_2, "500 Tower Rd", "Floor 2", score=92)
    fl_3 = _row(AK_2B, SITE_2, "500 Tower Rd", "Floor 3", score=92)
    ste_300 = _row(AK_1D, SITE_2, "500 Tower Rd", "Suite 300", score=92)
    collapsed_fl, merged_fl = collapse_same_site_addresses([fl_2, fl_3, ste_300], npi=NPI_SYNTH)
    assert {office["address_key"] for office in collapsed_fl} == {AK_2A, AK_2B, AK_1D}
    assert merged_fl == {}

    unscored_a = _row(AK_1A, SITE_1, "600 Blank St", "Suite 10", score=None)
    unscored_b = _row(AK_1B, SITE_1, "600 Blank St", "Rm 10", score=None)
    collapsed_unscored, merged_unscored = collapse_same_site_addresses([unscored_a, unscored_b], npi=NPI_SYNTH)
    assert {office["address_key"] for office in collapsed_unscored} == {AK_1A, AK_1B}
    assert merged_unscored == {}


def test_collapse_keeps_bare_separate_when_multiple_distinct_suites_exist():
    suite_c = _row(AK_1A, SITE_1, "400 Forest Ln", "Bldg C Ste 850", score=95)
    suite_d = _row(AK_1B, SITE_1, "400 Forest Ln", "Bldg D Ste 400", score=95)
    bare = _row(SITE_1, SITE_1, "400 Forest Ln", "", score=95)

    collapsed, merged_map = collapse_same_site_addresses([suite_c, suite_d, bare], npi=NPI_SYNTH)

    assert {office["address_key"] for office in collapsed} == {AK_1A, AK_1B, SITE_1}
    assert merged_map == {}


def test_collapse_disables_specificity_fold_when_filters_can_hide_siblings():
    assert can_fold_site_specificity(None, min_address_sources=0, has_insurance_filter=False) is True
    assert can_fold_site_specificity(SimpleNamespace(network_ids=(10,), legacy_checksums=None)) is False
    assert can_fold_site_specificity(SimpleNamespace(network_ids=None, legacy_checksums=("abc",))) is False
    assert can_fold_site_specificity(None, min_address_sources=2) is False
    assert can_fold_site_specificity(None, has_insurance_filter=True) is False

    suite_clean = _row(AK_1A, SITE_1, "100 Oak Rd", "Suite 202", score=98)
    room_alias = _row(AK_1B, SITE_1, "100 Oak Rd", "Rm 202", score=98)
    bare = _row(SITE_1, SITE_1, "100 Oak Rd", "", score=98)

    collapsed, merged_map = collapse_same_site_addresses(
        [suite_clean, room_alias, bare], npi=NPI_SYNTH, allow_specificity_fold=False
    )
    assert {office["address_key"] for office in collapsed} == {AK_1A, SITE_1}
    assert merged_map == {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B)}

    hyphen_rows = [
        _row(AK_2A, SITE_2, "100 Oak Rd", "Suite 321", score=98),
        _row(AK_2B, SITE_2, "100 Oak Rd", "Suite 3-21", score=98),
    ]
    assert len(collapse_same_site_addresses(hyphen_rows, npi=NPI_SYNTH, allow_specificity_fold=False)[0]) == 2


def test_collapse_preserves_distinct_calibrated_scores_without_score_loss():
    suite = _row(AK_1A, SITE_1, "500 Elm St", "Suite 200", score=78)
    bare = _row(SITE_1, SITE_1, "500 Elm St", "", score=92)

    collapsed, merged_map = collapse_same_site_addresses([suite, bare], npi=NPI_SYNTH)

    assert {office["address_key"]: office["address_score"] for office in collapsed} == {AK_1A: 78, SITE_1: 92}
    assert merged_map == {}


def test_collapse_isolates_inactive_and_promotes_active_when_folding_unknown_suite():
    inactive_suite = _row(AK_1A, SITE_1, "600 Cedar Ave", "Suite 100", score=90, status="inactive")
    active_bare = _row(SITE_1, SITE_1, "600 Cedar Ave", "", score=90, status="active")
    unknown_bare = _row(SITE_1, SITE_1, "600 Cedar Ave", "", score=90, status="unknown")

    collapsed, merged_map = collapse_same_site_addresses([inactive_suite, active_bare], npi=NPI_SYNTH)
    assert {office["address_key"] for office in collapsed} == {AK_1A, SITE_1}
    assert merged_map == {}

    collapsed_inact_u, merged_inact_u = collapse_same_site_addresses([inactive_suite, unknown_bare], npi=NPI_SYNTH)
    assert {office["address_key"] for office in collapsed_inact_u} == {AK_1A, SITE_1}
    assert merged_inact_u == {}

    unknown_suite = _row(AK_1A, SITE_1, "600 Cedar Ave # 40", "", score=98, status="unknown")
    active_bare_98 = _row(SITE_1, SITE_1, "600 Cedar Ave", "", score=98, status="active")
    collapsed_u, merged_u = collapse_same_site_addresses([active_bare_98, unknown_suite], npi=NPI_SYNTH)
    assert [office["address_key"] for office in collapsed_u] == [AK_1A]
    assert collapsed_u[0]["location_status"] == "active"
    assert merged_u == {(NPI_SYNTH, AK_1A): (AK_1A, SITE_1)}

    unknown_alias = _row(AK_1B, SITE_1, "600 Cedar Ave", "Suite 100", score=90, status="unknown")
    active_alias = _row(AK_1A, SITE_1, "600 Cedar Ave", "Ste 100", score=90, status="active")
    collapsed_a, merged_a = collapse_same_site_addresses([unknown_alias, active_alias], npi=NPI_SYNTH)
    assert [office["address_key"] for office in collapsed_a] == [AK_1A]
    assert collapsed_a[0]["location_status"] == "active"
    assert merged_a == {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B)}

    unknown_bare_90 = _row(SITE_1, SITE_1, "600 Cedar Ave", "", score=90, status="unknown")
    active_placeholder = _row(AK_1A, SITE_1, "600 Cedar Ave", "Suite TBD", score=90, status="active")
    collapsed_p, merged_p = collapse_same_site_addresses([active_placeholder, unknown_bare_90], npi=NPI_SYNTH)
    assert [office["address_key"] for office in collapsed_p] == [SITE_1]
    assert collapsed_p[0]["location_status"] == "active"
    assert merged_p == {(NPI_SYNTH, SITE_1): (SITE_1, AK_1A)}


def test_collapse_penalizes_duplicate_tokens_and_placeholder_units():
    clean = _row(AK_1A, SITE_1, "700 Maple Dr", "Building 4, Suite 200", score=90)
    noisy = _row(AK_1B, SITE_1, "700 Maple Dr", "Building 4, Building 4, Suite 200", score=90)
    collapsed, _ = collapse_same_site_addresses([noisy, clean], npi=NPI_SYNTH)
    assert [office["address_key"] for office in collapsed] == [AK_1A]

    placeholder = _row(AK_2A, SITE_2, "800 Birch St", "Suite Range", score=90)
    bare = _row(SITE_2, SITE_2, "800 Birch St", "", score=90)
    collapsed_p, _ = collapse_same_site_addresses([placeholder, bare], npi=NPI_SYNTH)
    assert [office["address_key"] for office in collapsed_p] == [SITE_2]


def test_collapse_merges_container_and_floor_specificity_when_unambiguous():
    bldg_suite = _row(AK_1A, SITE_1, "900 Lake Rd", "Bldg 2 Ste 100", score=94)
    suite_only = _row(AK_1B, SITE_1, "900 Lake Rd", "Suite 100", score=94)
    floor_only = _row(AK_1C, SITE_1, "900 Lake Rd", "Floor 2", score=94)
    bare = _row(SITE_1, SITE_1, "900 Lake Rd", "", score=94)

    collapsed, merged_map = collapse_same_site_addresses([bare, floor_only, suite_only, bldg_suite], npi=NPI_SYNTH)
    assert [office["address_key"] for office in collapsed] == [AK_1A]
    assert set(merged_map[(NPI_SYNTH, AK_1A)]) == {AK_1A, AK_1B, AK_1C, SITE_1}


def test_collapse_does_not_treat_unlabeled_line2_unit_as_bare():
    unlabeled = _row(AK_1A, SITE_1, "1000 Hill St", "200", score=90)
    explicit_other = _row(AK_1B, SITE_1, "1000 Hill St", "Suite 300", score=90)

    collapsed, merged_map = collapse_same_site_addresses([unlabeled, explicit_other], npi=NPI_SYNTH)
    assert {office["address_key"] for office in collapsed} == {AK_1A, AK_1B}
    assert merged_map == {}


def _unscoped_hydration_fixture():
    suite = _row(
        AK_1A,
        SITE_1,
        "100 Oak Rd",
        "Suite 123",
        score=95,
        extra={"address_sources": ["nppes"], "telephone_number": None, "location_key": AK_1A},
    )
    bare = _row(
        SITE_1,
        SITE_1,
        "100 Oak Rd",
        "",
        score=95,
        extra={"address_sources": ["pecos"], "telephone_number": None, "location_key": SITE_1},
    )
    collapsed, _ = collapse_same_site_addresses([suite, bare], npi=NPI_SYNTH)
    winner_hydrated = _row(
        AK_1A,
        SITE_1,
        "100 Oak Rd",
        "Suite 123",
        score=95,
        extra={"address_sources": ["nppes"], "aca_network_array": [42], "location_key": AK_1A},
    )
    alias_hydrated = _row(
        SITE_1,
        SITE_1,
        "100 Oak Rd",
        "",
        score=95,
        extra={
            "address_sources": ["pecos"],
            "aca_network_array": [84],
            "plans_network_array": [99],
            "telephone_number": "512-555-0100",
            "location_key": SITE_1,
        },
    )
    return collapsed, winner_hydrated, alias_hydrated


def test_unscoped_hydration_preserves_alias_networks_contact_and_exact_winner_source_counts():
    collapsed, winner_hydrated, alias_hydrated = _unscoped_hydration_fixture()
    assert _selected_base_identity_list(collapsed) == sorted([f"location:{AK_1A}", f"location:{SITE_1}"])
    (merged,) = _merge_hydrated_location_candidates(collapsed, [winner_hydrated, alias_hydrated])
    finalized = npi_module._finalize_public_provider_address(merged, include_sources=False, include_evidence=False)
    assert finalized["aca_network_array"] == [42, 84]
    assert finalized["plans_network_array"] == [99]
    assert finalized["telephone_number"] == "512-555-0100"
    assert (finalized["source_count"], finalized["independent_source_count"], finalized["multi_source_confirmed"]) == (
        1,
        1,
        False,
    )
    assert finalized["merged_address_keys"] == [AK_1A, SITE_1]
    assert ALIAS_ROW_IDENTITIES_FIELD not in finalized and MERGED_ADDRESS_KEYS_FIELD not in finalized


def test_list_unscoped_hydration_preserves_alias_networks_and_exact_winner_source_counts():
    collapsed, winner_hydrated, alias_hydrated = _unscoped_hydration_fixture()
    assert collect_list_selected_location_keys([{"npi": NPI_SYNTH, "_selected_locations": collapsed}]) == sorted(
        [AK_1A, SITE_1]
    )
    (list_merged,) = merge_hydrated_list_locations(collapsed, {AK_1A: winner_hydrated, SITE_1: alias_hydrated})
    assert list_merged["aca_network_array"] == [42, 84] and list_merged["plans_network_array"] == [99]
    assert (
        list_merged["source_count"],
        list_merged["independent_source_count"],
        list_merged["multi_source_confirmed"],
    ) == (1, 1, False)


def test_hydration_guard_blocks_cross_key_merge_before_scalar_or_array_leakage():
    selected = _row(
        AK_1A,
        SITE_1,
        "100 Main St",
        "Suite 200",
        score=55,
        extra={"aca_network_array": [10], "_base_row_identities": ["location:other"], "location_key": "other"},
    )
    mismatched_hydrated = _row(
        SITE_1,
        SITE_1,
        "100 Main St",
        "",
        score=98,
        extra={
            "aca_network_array": [999],
            "lat": 30.25,
            "long": -97.74,
            "location_key": "other",
            "entity_id": "wrong",
            "_base_row_identities": ["location:other"],
        },
    )
    (merged_detail,) = _merge_hydrated_location_candidates([selected], [mismatched_hydrated])
    assert merged_detail["address_score"] == 55
    assert merged_detail["aca_network_array"] == [10]
    assert merged_detail.get("lat") is None
    assert merged_detail.get("entity_id") is None

    (merged_list,) = merge_hydrated_list_locations([selected], {"other": mismatched_hydrated})
    assert merged_list["address_score"] == 55
    assert merged_list["aca_network_array"] == [10]
    assert merged_list.get("lat") is None


def test_rollup_merged_office_memberships_unions_all_networks_and_evidence():
    raw_memberships_by_office = {
        (NPI_SYNTH, AK_1A): [
            {
                "network_id": 10,
                "provider_system": "npi",
                "provider_id": f"{NPI_SYNTH:010d}",
                "location_id": AK_1A,
                "evidence_ids": ["ev-1"],
            }
        ],
        (NPI_SYNTH, AK_1B): [
            {
                "network_id": 10,
                "provider_system": "npi",
                "provider_id": f"{NPI_SYNTH:010d}",
                "location_id": AK_1A,
                "evidence_ids": ["ev-2"],
            },
            {
                "network_id": 20,
                "provider_system": "npi",
                "provider_id": f"{NPI_SYNTH:010d}",
                "location_id": AK_1B,
                "evidence_ids": ["ev-3"],
            },
        ],
        (NPI_SYNTH, SITE_1): [
            {
                "network_id": 30,
                "provider_system": "npi",
                "provider_id": f"{NPI_SYNTH:010d}",
                "location_id": SITE_1,
                "evidence_ids": ["ev-4"],
            }
        ],
    }
    rolled = rollup_merged_office_memberships(
        raw_memberships_by_office,
        {(NPI_SYNTH, AK_1A): 1},
        {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B, SITE_1)},
        include_evidence=True,
    )
    memberships = rolled[(NPI_SYNTH, AK_1A)]
    assert [membership["network_id"] for membership in memberships] == [10, 20, 30]
    assert memberships[0]["evidence_ids"] == ["ev-1", "ev-2"]


@pytest.mark.asyncio
async def test_selected_network_verification_checks_every_expanded_office_before_rollup(monkeypatch):
    scope = SimpleNamespace(
        network_ids=(42,), legacy_checksums=None, has_provider_only=False, is_pure_provider_only=False
    )
    provider_rows = [{"npi": NPI_SYNTH, "address_list": [{"address_key": AK_1A}]}]
    copies_by_office = {(NPI_SYNTH, AK_1A): 1}
    merged_by_office = {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B)}
    fact_a_by_field = {
        "network_id": 42,
        "provider_system": "npi",
        "provider_id": f"{NPI_SYNTH:010d}",
        "location_id": AK_1A,
    }
    fact_b_by_field = {
        "network_id": 42,
        "provider_system": "npi",
        "provider_id": f"{NPI_SYNTH:010d}",
        "location_id": AK_1B,
    }

    for partial_by_office in ({(NPI_SYNTH, AK_1A): [fact_a_by_field]}, {(NPI_SYNTH, AK_1B): [fact_b_by_field]}):
        monkeypatch.setattr(
            provider_detail_network_metadata, "_read_memberships", AsyncMock(return_value=partial_by_office)
        )
        with pytest.raises(provider_detail_network_metadata.RegistryNetworkCatalogError):
            await provider_detail_network_metadata._read_projected_memberships(
                None,
                None,
                provider_rows,
                copies_by_office,
                scope,
                include_evidence=False,
                merged_address_keys_by_office=merged_by_office,
            )

    full_by_office = {(NPI_SYNTH, AK_1A): [fact_a_by_field], (NPI_SYNTH, AK_1B): [fact_b_by_field]}
    monkeypatch.setattr(provider_detail_network_metadata, "_read_memberships", AsyncMock(return_value=full_by_office))
    rolled = await provider_detail_network_metadata._read_projected_memberships(
        None,
        None,
        provider_rows,
        copies_by_office,
        scope,
        include_evidence=False,
        merged_address_keys_by_office=merged_by_office,
    )
    assert len(rolled[(NPI_SYNTH, AK_1A)]) == 2


@pytest.mark.asyncio
async def test_detail_flat_collapses_hits_warm_cache_and_restores_context_for_metadata(monkeypatch):
    _install_route_mocks(monkeypatch)
    monkeypatch.setattr(npi_module, "_NPI_DETAIL_RESPONSE_CACHE", OrderedDict())
    monkeypatch.setattr(npi_module, "_NPI_DETAIL_RESPONSE_CACHE_MERGED", {})
    monkeypatch.setattr(npi_module, "_NPI_DETAIL_RESPONSE_CACHE_TTL_SECONDS", 300.0)
    monkeypatch.setattr(npi_module, "_NPI_DETAIL_RESPONSE_CACHE_MAX_KEYS", 16)
    monkeypatch.setattr(npi_module, "_npi_canonical_publication_identity", AsyncMock(return_value="pub-v1"))
    monkeypatch.setattr(
        npi_module, "_provider_directory_address_overlay_serving_identity", AsyncMock(return_value="overlay-v1")
    )

    candidates = [
        _row(AK_1A, SITE_1, "100 Oak Rd", "Suite 321", score=98),
        _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 3-21", score=98),
        _row(SITE_1, SITE_1, "100 Oak Rd", "", score=98),
    ]
    fetch_candidates = AsyncMock(return_value=candidates)
    monkeypatch.setattr(npi_module, "_fetch_npi_location_candidates", fetch_candidates)
    monkeypatch.setattr(npi_module, "_fetch_npi_address_rows", AsyncMock(return_value=candidates))
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_address_overlay", AsyncMock(return_value=[]))
    monkeypatch.setattr(npi_module, "_apply_location_statuses", AsyncMock())

    with bind_merged_office_address_keys():
        response_cold = await npi_module.get_npi(_detail_request(limit=None), str(NPI_SYNTH))
        cold_map = dict(current_merged_office_address_keys())

    detail_by_field = json.loads(response_cold.body)
    assert detail_by_field["address_pagination"]["limit"] == npi_module.NPI_DETAIL_ADDRESS_DEFAULT_LIMIT
    assert detail_by_field["address_pagination"]["total"] == 1
    assert len(detail_by_field["address_list"]) == 1
    assert detail_by_field["address_list"][0]["address_key"] == AK_1A
    assert detail_by_field["address_list"][0]["merged_address_keys"] == [AK_1A, AK_1B, SITE_1]
    assert MERGED_ADDRESS_KEYS_FIELD not in detail_by_field["address_list"][0]
    assert cold_map == {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B, SITE_1)}
    assert fetch_candidates.await_count == 1
    assert len(npi_module._NPI_DETAIL_RESPONSE_CACHE) == 1
    assert len(npi_module._NPI_DETAIL_RESPONSE_CACHE_MERGED) == 1

    with bind_merged_office_address_keys():
        response_warm = await npi_module.get_npi(_detail_request(limit=None), str(NPI_SYNTH))
        warm_map = dict(current_merged_office_address_keys())
    assert fetch_candidates.await_count == 1
    warm_office = json.loads(response_warm.body)["address_list"][0]
    assert warm_office["address_key"] == AK_1A
    assert warm_office["merged_address_keys"] == [AK_1A, AK_1B, SITE_1]
    assert warm_map == cold_map


@pytest.mark.asyncio
async def test_detail_skips_site_collapse_for_premise_and_selectors(monkeypatch):
    _install_route_mocks(monkeypatch)
    candidates = [
        _row(AK_1A, SITE_1, "100 Oak Rd", "Suite 321", score=98),
        _row(SITE_1, SITE_1, "100 Oak Rd", "", score=98),
    ]
    monkeypatch.setattr(npi_module, "_fetch_npi_location_candidates", AsyncMock(return_value=candidates))
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_address_overlay", AsyncMock(return_value=[]))
    monkeypatch.setattr(npi_module, "_apply_location_statuses", AsyncMock())

    premise_req = _detail_request(limit=None)
    premise_req.args["address_grouping"] = "premise"
    premise_payload = json.loads((await npi_module.get_npi(premise_req, str(NPI_SYNTH))).body)
    assert premise_payload["address_group_pagination"]["limit"] == 10
    assert premise_payload["address_groups"][0]["member_pagination"]["total"] == 2
    assert all("merged_address_keys" not in member for member in premise_payload["address_groups"][0]["members"])

    site_req = _detail_request(limit="10")
    site_req.args["address_site_key"] = SITE_1
    site_payload = json.loads((await npi_module.get_npi(site_req, str(NPI_SYNTH))).body)
    assert len(site_payload["address_list"]) == 2
    assert all("merged_address_keys" not in office for office in site_payload["address_list"])

    key_req = _detail_request(limit="10")
    key_req.args["address_key"] = SITE_1
    key_payload = json.loads((await npi_module.get_npi(key_req, str(NPI_SYNTH))).body)
    assert [office["address_key"] for office in key_payload["address_list"]] == [SITE_1]
    assert "merged_address_keys" not in key_payload["address_list"][0]


@pytest.mark.asyncio
async def test_list_mrf_source_details_preserve_collapsed_alias_provenance(monkeypatch):
    finalized_winner_by_field = {
        "npi": NPI_SYNTH,
        "address_key": AK_1A,
        "address_sources": ["mrf"],
    }
    captured_params_by_name: dict = {}

    class _FakeQueryResult:
        def all(self):
            return [
                {
                    "npi": NPI_SYNTH,
                    "address_key": AK_1A,
                    "issuer_name": "Alpha Health",
                    "issuer_ids": [1],
                    "source_urls": ["https://alpha.example.com/mrf.json"],
                },
                {
                    "npi": NPI_SYNTH,
                    "address_key": AK_1B,
                    "issuer_name": "Beta Health",
                    "issuer_ids": [2],
                    "source_urls": ["https://beta.example.com/mrf.json"],
                },
            ]

    async def _fake_execute(_stmt, *, session=None, params=None):
        captured_params_by_name.update(params or {})
        return _FakeQueryResult()

    monkeypatch.setattr(npi_module, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(npi_module, "_execute_stmt", _fake_execute)
    monkeypatch.setattr(npi_module, "_attach_provider_directory_source_details", AsyncMock())

    await npi_module._attach_list_address_source_details(
        [finalized_winner_by_field],
        {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B)},
        include_sources=True,
        include_role_evidence=False,
        session=None,
    )
    assert sorted(captured_params_by_name["address_keys"]) == sorted([AK_1A, AK_1B])
    issuer_names = [entry["issuer_name"] for entry in finalized_winner_by_field[npi_module.MRF_SOURCE_DETAIL_KEY]]
    assert issuer_names == ["Alpha Health", "Beta Health"]


@pytest.mark.asyncio
async def test_batch_flat_collapses_and_passes_merged_keys_to_network_projection(monkeypatch):
    candidates = [
        _row(AK_1A, SITE_1, "100 Oak Rd", "Suite 202", score=97),
        _row(AK_1B, SITE_1, "100 Oak Rd", "Rm 202", score=97),
        _row(SITE_1, SITE_1, "100 Oak Rd", "", score=97),
    ]
    monkeypatch.setattr(
        npi_module, "_build_npi_identity_details_map", AsyncMock(return_value={NPI_SYNTH: {"npi": NPI_SYNTH}})
    )
    monkeypatch.setattr(
        npi_module, "_fetch_npi_location_candidates_map", AsyncMock(return_value={NPI_SYNTH: candidates})
    )
    monkeypatch.setattr(npi_module, "_fetch_npi_address_rows_map", AsyncMock(return_value={NPI_SYNTH: candidates}))
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_address_overlay_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_apply_location_statuses", AsyncMock())
    monkeypatch.setattr(npi_module, "_fetch_other_names_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_fetch_provider_enrichment_summary_map", AsyncMock(return_value={}))
    captured_options_by_name: dict = {}

    async def _fake_project(provider_rows, **kwargs):
        captured_options_by_name.update(kwargs)
        return provider_rows

    monkeypatch.setattr(npi_module, "_project_provider_network_metadata", _fake_project)

    batch_request_by_field = npi_module._normalize_npi_batch_request({"npis": [NPI_SYNTH]})
    assert batch_request_by_field["address_limit"] == 10
    batch_page_by_field = await provider_batch.build_native_batch_payload(batch_request_by_field, session=None)
    provider_by_field = batch_page_by_field["items"][0]["provider"]
    assert provider_by_field["address_pagination"]["limit"] == 10
    assert provider_by_field["address_pagination"]["total"] == 1
    assert [office["address_key"] for office in provider_by_field["address_list"]] == [AK_1A]
    assert provider_by_field["address_list"][0]["merged_address_keys"] == [AK_1A, AK_1B, SITE_1]
    assert MERGED_ADDRESS_KEYS_FIELD not in provider_by_field["address_list"][0]
    assert captured_options_by_name["merged_address_keys_by_office"] == {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B, SITE_1)}


@pytest.mark.asyncio
async def test_native_batch_selectors_work_with_min_score_zero_and_fallback_score(monkeypatch):
    candidates_by_npi = {
        NPI_SYNTH: [
            _row(SITE_1, SITE_1, "100 Oak Rd", "", score=80, status="active"),
            _row(AK_2A, SITE_2, "200 Pine Rd", "Suite 10", score=95, status="active"),
        ],
        NPI_OTHER: [
            _row(AK_2B, SITE_2, "200 Pine Rd", "Suite 20", score=95, status="active"),
        ],
    }
    monkeypatch.setattr(
        npi_module,
        "_build_npi_identity_details_map",
        AsyncMock(return_value={NPI_SYNTH: {"npi": NPI_SYNTH}, NPI_OTHER: {"npi": NPI_OTHER}}),
    )
    monkeypatch.setattr(npi_module, "_fetch_npi_location_candidates_map", AsyncMock(return_value=candidates_by_npi))
    monkeypatch.setattr(npi_module, "_fetch_npi_address_rows_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_address_overlay_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_apply_location_statuses", AsyncMock())
    monkeypatch.setattr(npi_module, "_fetch_other_names_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_fetch_provider_enrichment_summary_map", AsyncMock(return_value={}))
    list_providers_mock = AsyncMock(side_effect=AssertionError("list_providers should not run for local selectors"))
    monkeypatch.setattr(npi_module, "list_providers", list_providers_mock)

    site_args = provider_batch.parse_native_batch_query({"address_site_key": SITE_1, "min_address_score": "0"})
    site_params = npi_module._normalize_npi_batch_request({"npis": [NPI_SYNTH, NPI_OTHER], "min_address_score": 0})
    site_page = await provider_batch.read_native_batch(None, site_params, native_args=site_args, session=None)
    assert site_page["found"] == 1
    assert site_page["not_found"] == 1
    assert [office["address_key"] for office in site_page["items"][0]["provider"]["address_list"]] == [SITE_1]
    assert site_page["items"][1]["status"] == 404

    fallback_by_npi = {
        NPI_SYNTH: [
            _row(SITE_1, SITE_1, "100 Oak Rd", "", score=45, status="unknown"),
            _row(AK_1A, SITE_1, "100 Oak Rd", "Suite 200", score=34, status="active"),
        ]
    }
    monkeypatch.setattr(npi_module, "_fetch_npi_location_candidates_map", AsyncMock(return_value=fallback_by_npi))
    key_args = provider_batch.parse_native_batch_query({"address_key": AK_1A})
    key_params = npi_module._normalize_npi_batch_request({"npis": [NPI_SYNTH]})
    key_page = await provider_batch.read_native_batch(None, key_params, native_args=key_args, session=None)
    assert key_page["found"] == 1
    assert [
        (office["address_key"], office["address_score"]) for office in key_page["items"][0]["provider"]["address_list"]
    ] == [(AK_1A, 34)]
    assert list_providers_mock.await_count == 0


def test_expanded_office_keys_validates_expands_and_enforces_pre_query_bound():
    copies_by_office = {(NPI_SYNTH, AK_1A): 2}
    merged_by_office = {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B, SITE_1)}
    expanded, active = provider_detail_network_metadata._expanded_office_keys(copies_by_office, merged_by_office)
    assert expanded == {(NPI_SYNTH, AK_1A): 2, (NPI_SYNTH, AK_1B): 1, (NPI_SYNTH, SITE_1): 1}
    assert active == {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B, SITE_1)}

    with pytest.raises(provider_detail_network_metadata.RegistryNetworkCatalogError):
        provider_detail_network_metadata._expanded_office_keys(
            {(NPI_SYNTH, AK_1A): 1}, {(NPI_SYNTH, AK_1A): (AK_1A, "base:location:bad")}
        )

    oversized_aliases = tuple(
        f"00000000-0000-4000-8000-{index:012d}"
        for index in range(1, provider_detail_network_metadata.MAX_MEMBERSHIP_FACTS + 2)
    )
    with pytest.raises(provider_detail_network_metadata.RegistryNetworkCatalogError):
        provider_detail_network_metadata._expanded_office_keys(
            {(NPI_SYNTH, oversized_aliases[0]): 1},
            {(NPI_SYNTH, oversized_aliases[0]): oversized_aliases},
        )


def test_collapse_scales_linearly_on_two_thousand_distinct_suites_at_one_site():
    suites = [
        _row(
            f"00000000-0000-4000-8000-{index:012d}",
            SITE_1,
            "100 Hospital Plaza",
            f"Building {index % 10} Suite {index}",
            score=95,
        )
        for index in range(1, 2001)
    ]
    suites.append(_row(SITE_1, SITE_1, "100 Hospital Plaza", "", score=95))

    collapse_same_site_addresses(suites, npi=NPI_SYNTH)
    elapsed_samples: list[float] = []
    collapsed_rows: list[dict[str, object]] = []
    merged_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    for _ in range(3):
        started = time.perf_counter()
        collapsed_rows, merged_by_office = collapse_same_site_addresses(suites, npi=NPI_SYNTH)
        elapsed_samples.append((time.perf_counter() - started) * 1000.0)

    assert len(collapsed_rows) == 2001
    assert merged_by_office == {}
    assert min(elapsed_samples) < 150.0


def test_pass2_blocks_transitive_and_range_folds():
    floor_bridge_rows = [
        _row(AK_1A, SITE_1, "100 Medical Way", "Floor 2 Suite 300", score=92),
        _row(AK_1B, SITE_1, "100 Medical Way", "Building 4 Suite 300", score=92),
        _row(AK_1C, SITE_1, "100 Medical Way", "Floor 3 Rm 300", score=92),
    ]
    assert len(collapse_same_site_addresses(floor_bridge_rows, npi=NPI_SYNTH)[0]) == 3

    wing_bridge_rows = [
        _row(AK_1A, SITE_1, "100 Medical Way", "East Wing Room 300", score=92),
        _row(AK_1B, SITE_1, "100 Medical Way", "Building 4 Suite 300", score=92),
        _row(AK_1C, SITE_1, "100 Medical Way", "West Wing Suite 300", score=92),
    ]
    assert len(collapse_same_site_addresses(wing_bridge_rows, npi=NPI_SYNTH)[0]) == 3

    for ordered_rows in (
        [
            _row(AK_1A, SITE_1, "100 Medical Way", "Bldg A Ste 100", score=92),
            _row(AK_1B, SITE_1, "100 Medical Way", "Bldg A Ste 100 Fl 2", score=92),
            _row(AK_1C, SITE_1, "100 Medical Way", "Ste 100 Fl 3", score=92),
        ],
        [
            _row(AK_1C, SITE_1, "100 Medical Way", "Ste 100 Fl 3", score=92),
            _row(AK_1B, SITE_1, "100 Medical Way", "Bldg A Ste 100 Fl 2", score=92),
            _row(AK_1A, SITE_1, "100 Medical Way", "Bldg A Ste 100", score=92),
        ],
    ):
        collapsed_rows, _ = collapse_same_site_addresses(ordered_rows, npi=NPI_SYNTH)
        assert AK_1C in {office["address_key"] for office in collapsed_rows}

    for floor_label in ("Fl 3", "3rd Floor"):
        multi_floor_rows = [
            _row(AK_1A, SITE_1, "100 Medical Way", "Ste 100", score=92),
            _row(AK_1B, SITE_1, "100 Medical Way", "Ste 100 Fl 2", score=92),
            _row(AK_1C, SITE_1, "100 Medical Way", floor_label, score=92),
        ]
        collapsed_fl, _ = collapse_same_site_addresses(multi_floor_rows, npi=NPI_SYNTH)
        assert AK_1C in {office["address_key"] for office in collapsed_fl}

    for ambiguous_unit in ("Suite 1-2", "Suite 1 & 2"):
        ambiguous_rows = [
            _row(SITE_1, SITE_1, "100 Medical Way", "", score=92),
            _row(AK_1A, SITE_1, "100 Medical Way", ambiguous_unit, score=92),
        ]
        assert len(collapse_same_site_addresses(ambiguous_rows, npi=NPI_SYNTH)[0]) == 2


def test_floor_fold_and_hyphen_ambiguity():
    extra_bldg_rows = [
        _row(AK_1A, SITE_1, "200 Park Ave", "Bldg A Ste 100", score=92),
        _row(AK_1B, SITE_1, "200 Park Ave", "Bldg B", score=92),
        _row(AK_1C, SITE_1, "200 Park Ave", "Fl 3", score=92),
    ]
    assert len(collapse_same_site_addresses(extra_bldg_rows, npi=NPI_SYNTH)[0]) == 3

    extra_wing_rows = [
        _row(AK_1A, SITE_1, "200 Park Ave", "Ste 100", score=92),
        _row(AK_1B, SITE_1, "200 Park Ave", "East Wing", score=92),
        _row(AK_1C, SITE_1, "200 Park Ave", "Fl 3", score=92),
    ]
    assert len(collapse_same_site_addresses(extra_wing_rows, npi=NPI_SYNTH)[0]) == 3

    ambiguous_321_rows = [
        _row(AK_1A, SITE_1, "200 Park Ave", "Suite 3-21", score=92),
        _row(AK_1B, SITE_1, "200 Park Ave", "Suite 321", score=92),
        _row(AK_1C, SITE_1, "200 Park Ave", "Building 3 Suite 21", score=92),
    ]
    assert len(collapse_same_site_addresses(ambiguous_321_rows, npi=NPI_SYNTH)[0]) == 3

    ambiguous_2104_rows = [
        _row(AK_1A, SITE_1, "200 Park Ave", "Ste 2-104", score=92),
        _row(AK_1B, SITE_1, "200 Park Ave", "Ste 2104", score=92),
        _row(AK_1C, SITE_1, "200 Park Ave", "Bldg 2 Ste 104", score=92),
    ]
    assert len(collapse_same_site_addresses(ambiguous_2104_rows, npi=NPI_SYNTH)[0]) == 3

    filtered_pair_rows = [
        _row(AK_1A, SITE_1, "200 Park Ave", "Suite 3-21", score=92),
        _row(AK_1C, SITE_1, "200 Park Ave", "Building 3 Suite 21", score=92),
    ]
    assert len(collapse_same_site_addresses(filtered_pair_rows, npi=NPI_SYNTH, allow_specificity_fold=False)[0]) == 2


@pytest.mark.asyncio
async def test_score_floor_preserves_pre_filter_site_ambiguity_on_detail(monkeypatch):
    _install_route_mocks(monkeypatch)
    candidates = [
        _row(SITE_1, SITE_1, "100 Oak Rd", "", score=92),
        _row(AK_1A, SITE_1, "100 Oak Rd", "Suite A", score=92),
        _row(AK_1B, SITE_1, "100 Oak Rd", "Suite B", score=34),
    ]
    monkeypatch.setattr(npi_module, "_fetch_npi_location_candidates", AsyncMock(return_value=candidates))
    monkeypatch.setattr(npi_module, "_fetch_npi_address_rows", AsyncMock(return_value=candidates))
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_address_overlay", AsyncMock(return_value=[]))
    monkeypatch.setattr(npi_module, "_apply_location_statuses", AsyncMock())

    default_payload = json.loads((await npi_module.get_npi(_detail_request(limit="10"), str(NPI_SYNTH))).body)
    assert {office["address_key"] for office in default_payload["address_list"]} == {SITE_1, AK_1A}

    all_score_req = _detail_request(limit="10")
    all_score_req.args["min_address_score"] = "0"
    all_payload = json.loads((await npi_module.get_npi(all_score_req, str(NPI_SYNTH))).body)
    assert {office["address_key"] for office in all_payload["address_list"]} == {SITE_1, AK_1A, AK_1B}


def test_alias_hydration_fails_closed_and_atomic_contacts():
    collapsed, winner_hydrated, alias_hydrated = _unscoped_hydration_fixture()
    assert ALIAS_IDENTITY_TARGETS_FIELD in collapsed[0]

    with pytest.raises(CollapsedAliasHydrationError):
        _merge_hydrated_location_candidates(collapsed, [winner_hydrated])
    with pytest.raises(CollapsedAliasHydrationError):
        merge_hydrated_list_locations(collapsed, {AK_1A: winner_hydrated})

    wrong_key_by_field = {**alias_hydrated, "address_key": AK_2A, "aca_network_array": [999]}
    with pytest.raises(CollapsedAliasHydrationError):
        _merge_hydrated_location_candidates(collapsed, [winner_hydrated, wrong_key_by_field])
    with pytest.raises(CollapsedAliasHydrationError):
        merge_hydrated_list_locations(collapsed, {AK_1A: winner_hydrated, SITE_1: wrong_key_by_field})

    diff_phone_winner_by_field = {**winner_hydrated, "telephone_number": "512-555-0101", "fax_number": "512-555-0301"}
    diff_phone_alias_by_field = {
        **alias_hydrated,
        "telephone_number": "512-555-0200",
        "phone_extension": "345",
        "fax_number": "512-555-0400",
        "fax_extension": "678",
    }
    (merged_diff,) = _merge_hydrated_location_candidates(
        collapsed, [diff_phone_winner_by_field, diff_phone_alias_by_field]
    )
    assert merged_diff["telephone_number"] == "512-555-0101"
    assert merged_diff.get("phone_extension") is None
    assert merged_diff.get("fax_extension") is None

    same_phone_alias_by_field = {**alias_hydrated, "telephone_number": "1-512-555-0101", "phone_extension": "345"}
    (merged_same,) = _merge_hydrated_location_candidates(
        collapsed, [diff_phone_winner_by_field, same_phone_alias_by_field]
    )
    assert merged_same["phone_extension"] == "345"


def test_expanded_office_keys_enforces_bound_even_with_singleton_offices():
    limit = provider_detail_network_metadata.MAX_MEMBERSHIP_FACTS
    copies_by_office = {(NPI_SYNTH, f"00000000-0000-4000-8000-{index:012d}"): 1 for index in range(1, limit + 1)}
    first_key = "00000000-0000-4000-8000-000000000001"
    extra_key = "ffffffff-ffff-4fff-8fff-ffffffffffff"
    with pytest.raises(provider_detail_network_metadata.RegistryNetworkCatalogError):
        provider_detail_network_metadata._expanded_office_keys(
            copies_by_office, {(NPI_SYNTH, first_key): (first_key, extra_key)}
        )


def test_winner_hydration_fails_closed_for_collapsed_rows():
    collapsed, winner_hydrated, alias_hydrated = _unscoped_hydration_fixture()
    with pytest.raises(CollapsedAliasHydrationError):
        _merge_hydrated_location_candidates(collapsed, [alias_hydrated])
    with pytest.raises(CollapsedAliasHydrationError):
        merge_hydrated_list_locations(collapsed, {SITE_1: alias_hydrated})

    wrong_winner_by_field = {**winner_hydrated, "address_key": AK_2A}
    with pytest.raises(CollapsedAliasHydrationError):
        _merge_hydrated_location_candidates(collapsed, [wrong_winner_by_field, alias_hydrated])
    with pytest.raises(CollapsedAliasHydrationError):
        merge_hydrated_list_locations(collapsed, {AK_1A: wrong_winner_by_field, SITE_1: alias_hydrated})


def test_qualifier_ambiguity_across_pass1_and_hidden_siblings():
    """Keep ambiguous floor/wing clusters separate in all permutations and under score filtering."""
    floor_perm_rows = [
        _row(AK_1A, SITE_1, "100 Main St", "Ste 100", score=92),
        _row(AK_1B, SITE_1, "100 Main St", "Ste 100 Fl 2", score=92),
        _row(AK_1C, SITE_1, "100 Main St", "Ste 100 Fl 3", score=92),
    ]
    assert len(collapse_same_site_addresses(floor_perm_rows, npi=NPI_SYNTH)[0]) == 3
    assert len(collapse_same_site_addresses(list(reversed(floor_perm_rows)), npi=NPI_SYNTH)[0]) == 3

    wing_perm_rows = [
        _row(AK_1A, SITE_1, "100 Main St", "Ste 100", score=92),
        _row(AK_1B, SITE_1, "100 Main St", "Ste 100 East Wing", score=92),
        _row(AK_1C, SITE_1, "100 Main St", "Ste 100 West Wing", score=92),
    ]
    assert len(collapse_same_site_addresses(wing_perm_rows, npi=NPI_SYNTH)[0]) == 3

    narrowed_rows = [
        _row(AK_1A, SITE_1, "100 Main St", "Floor 2 Suite 300", score=92),
        _row(AK_1B, SITE_1, "100 Main St", "Room 300", score=92),
    ]
    assert len(collapse_same_site_addresses(narrowed_rows, npi=NPI_SYNTH, allow_specificity_fold=False)[0]) == 2

    hidden_floor_rows = [
        _row(SITE_1, SITE_1, "100 Main St", "", score=92),
        _row(AK_1A, SITE_1, "100 Main St", "Floor 2 Suite 300", score=92),
        _row(AK_1B, SITE_1, "100 Main St", "Floor 3 Rm 300", score=34),
    ]
    assert (
        len(collapse_same_site_addresses(hidden_floor_rows[:2], npi=NPI_SYNTH, ambiguity_rows=hidden_floor_rows)[0])
        == 2
    )

    hidden_bldg_rows = [
        _row(AK_1A, SITE_1, "100 Main St", "Ste 100", score=92),
        _row(AK_1B, SITE_1, "100 Main St", "Bldg A Ste 100 Fl 3", score=92),
        _row(AK_1C, SITE_1, "100 Main St", "Ste 100 Fl 2", score=34),
    ]
    assert (
        len(collapse_same_site_addresses(hidden_bldg_rows[:2], npi=NPI_SYNTH, ambiguity_rows=hidden_bldg_rows)[0]) == 2
    )


def test_multi_tenant_plural_and_compound_exclusions():
    """Never treat plural/range/compound unit text as bare or fold into ambiguous multi-unit targets."""
    for multi_unit in (
        "Suite 20; Suite 21",
        "Suite 20 through Suite 21",
        "Bldg 1-2",
        "Suites 100-200",
        "Ste 100 thru 110",
    ):
        multi_rows = [
            _row(SITE_1, SITE_1, "100 Main St", "", score=92),
            _row(AK_1A, SITE_1, "100 Main St", multi_unit, score=92),
        ]
        assert len(collapse_same_site_addresses(multi_rows, npi=NPI_SYNTH)[0]) == 2

    plural_rows = [
        _row(SITE_1, SITE_1, "100 Main St", "Suites 100-200", score=92),
        _row(AK_1A, SITE_1, "100 Main St", "Ste 100", score=92),
    ]
    assert len(collapse_same_site_addresses(plural_rows, npi=NPI_SYNTH)[0]) == 2

    line1_plural_rows = [
        _row(SITE_1, SITE_1, "100 Oak Road Suites 100-200", "", score=92),
        _row(AK_1A, SITE_1, "100 Oak Road", "Ste 100", score=92),
    ]
    assert len(collapse_same_site_addresses(line1_plural_rows, npi=NPI_SYNTH)[0]) == 2

    compound_bare_rows = [
        _row(SITE_1, SITE_1, "100 Main St", "Ste 100 and 200", score=92),
        _row(AK_1A, SITE_1, "100 Main St", "Ste 100", score=92),
        _row(AK_1B, SITE_1, "100 Main St", "Fl 3", score=92),
    ]
    assert len(collapse_same_site_addresses(compound_bare_rows, npi=NPI_SYNTH)[0]) == 3


def test_exact_key_dedupe_qualifiers_and_floor_ranges():
    from api.npi_address_score_helpers import _dedupe_keyed_addresses

    deduped_bldg, _ = _dedupe_keyed_addresses(
        [
            _row(AK_1A, SITE_1, "100 Main St", "Ste 100", score=92, extra={"location_key": "loc-1"}),
            _row(AK_1A, SITE_1, "100 Main St", "Ste 100 Fl 2", score=34, extra={"location_key": "loc-2"}),
            _row(AK_1B, SITE_1, "100 Main St", "Bldg A Ste 100 Fl 3", score=92, extra={"location_key": "loc-3"}),
        ]
    )
    assert len(collapse_same_site_addresses(deduped_bldg, npi=NPI_SYNTH)[0]) == 2

    deduped_floor, _ = _dedupe_keyed_addresses(
        [
            _row(AK_1A, SITE_1, "100 Main St", "Ste 100", score=92, extra={"location_key": "loc-1"}),
            _row(AK_1B, SITE_1, "100 Main St", "Fl 3", score=92, extra={"location_key": "loc-2"}),
            _row(AK_1A, SITE_1, "100 Main St", "Ste 100 Fl 2", score=92, extra={"location_key": "loc-3"}),
        ]
    )
    assert len(collapse_same_site_addresses(deduped_floor, npi=NPI_SYNTH)[0]) == 2

    deduped_wing, _ = _dedupe_keyed_addresses(
        [
            _row(AK_1A, SITE_1, "100 Main St", "Ste 100", score=92, extra={"location_key": "loc-1"}),
            _row(AK_1B, SITE_1, "100 Main St", "West Wing Room 100", score=92, extra={"location_key": "loc-2"}),
            _row(AK_1A, SITE_1, "100 Main St", "Ste 100 East Wing", score=92, extra={"location_key": "loc-3"}),
        ]
    )
    assert len(collapse_same_site_addresses(deduped_wing, npi=NPI_SYNTH)[0]) == 2

    for floor_range_pair in (
        ("Floor 2-3", "Floor 2 Suite 123"),
        ("Floor 2-15", "Floor 2 Suite 123"),
        ("First-Third Floor", "Suite 123"),
        ("Floor 2 through Floor 3", "Suite 123"),
        ("Floor 2-3 Suite 123", "Floor 2 Room 123"),
        ("Floor 2-15 Room 123", "Floor 2 Suite 123"),
    ):
        range_rows = [
            _row(AK_1A, SITE_1, "100 Main St", floor_range_pair[0], score=92),
            _row(AK_1B, SITE_1, "100 Main St", floor_range_pair[1], score=92),
        ]
        assert len(collapse_same_site_addresses(range_rows, npi=NPI_SYNTH)[0]) == 2

    deduped_alpha, _ = _dedupe_keyed_addresses(
        [
            _row(AK_1A, SITE_1, "100 Main St", "Suite A", score=92, extra={"location_key": "loc-1"}),
            _row(AK_1A, SITE_1, "100 Main St", "Suite A through C", score=34, extra={"location_key": "loc-2"}),
            _row(AK_1B, SITE_1, "100 Main St", "Bldg 4 Suite A", score=92, extra={"location_key": "loc-3"}),
        ]
    )
    assert len(collapse_same_site_addresses(deduped_alpha, npi=NPI_SYNTH)[0]) == 2

    comma_bldg_rows = [
        _row(SITE_1, SITE_1, "100 Main St", "", score=92),
        _row(AK_1A, SITE_1, "100 Main St", "Building 4, Suite 100", score=92),
    ]
    assert len(collapse_same_site_addresses(comma_bldg_rows, npi=NPI_SYNTH)[0]) == 1


def test_line1_floor_wing_prefixes_and_letter_ranges():
    """Detect line-1 floor/wing prefixes and alphabetic/alphanumeric hyphen ranges."""
    for line1_a, line2_a, line1_b, line2_b in (
        ("100 Oak Road 2nd Floor Ste 100", "", "100 Oak Road", "Unit 100 Fl 3"),
        ("100 Oak Road East Wing Ste 100", "", "100 Oak Road", "Unit 100 West Wing"),
        ("100 Oak Road Second Floor Suite 100", "", "100 Oak Road", "Rm 100 3rd Floor"),
        ("100 Oak Road 2nd Floor 3rd Floor", "", "100 Oak Road", "Ste 100"),
    ):
        line1_rows = [
            _row(SITE_1 if "3rd Floor" in line1_a else AK_1A, SITE_1, line1_a, line2_a, score=92),
            _row(AK_1B, SITE_1, line1_b, line2_b, score=92),
        ]
        assert len(collapse_same_site_addresses(line1_rows, npi=NPI_SYNTH)[0]) == 2

    for alpha_range in (
        "Ste A-C",
        "Ste. A-C",
        "Bldg A-C",
        "Ste 100A-100C",
        "Suite A1-A15",
        "Ste B1-B12",
        "Suite 100A-101A",
        "Ste100A-101A",
        "Ste A1-3",
    ):
        alpha_rows = [
            _row(SITE_1, SITE_1, "100 Main St", "", score=92),
            _row(AK_1A, SITE_1, "100 Main St", alpha_range, score=92),
        ]
        assert len(collapse_same_site_addresses(alpha_rows, npi=NPI_SYNTH)[0]) == 2


def test_suite_first_qualifiers_and_word_order_containers():
    """Keep suite-first floors/wings distinct and unify named vs parsed containers across word orders."""
    for line1_a, line2_a, line1_b, line2_b in (
        ("100 Oak Road", "Suite 10 Fl 2 East Wing", "100 Oak Road", "Room 10 Fl 3 East Wing"),
        ("100 Oak Road", "Suite 100 Wing A", "100 Oak Road", "Room 100 Wing B"),
        ("100 Oak Road", "Ste 100 Fl 12A", "100 Oak Road", "Unit 100 Fl 12B"),
        ("100 Oak Road", "Ste 100 Level 2", "100 Oak Road", "Unit 100 Level 3"),
        ("100 Oak Road", "Ste 100 Lvl 2", "100 Oak Road", "Unit 100 Lvl 3"),
        ("100 Oak Road", "Ste 5 Wing A", "100 Oak Road", "Unit 5 Wing B"),
        ("100 Oak Road", "East Tower Suite 100", "100 Oak Road", "Tower West Unit 100"),
        ("100 Oak Road", "North Building Suite 100", "100 Oak Road", "Building South Unit 100"),
        ("100 Oak Road", "N Tower Suite 100", "100 Oak Road", "S Tower Unit 100"),
        ("100 Oak Road", "Bldg 2-104", "100 Oak Road", "Tower 2 Suite 104"),
        ("100 Oak Road", "Ste 100 Eleventh Floor East Wing", "100 Oak Road", "Room 100 Twelfth Floor East Wing"),
        ("100 Oak Road", "Suite 10 East Wing North Tower", "100 Oak Road", "Room 10 West Wing North Tower"),
        ("100 Oak Road", "Park Tower Ste 100", "100 Oak Road", "Lake Tower Room 100"),
        ("100 Oak Road", "East Tower Second Floor Suite 100", "100 Oak Road", "East Tower Third Floor Unit 100"),
        ("100 Oak Road North Tower 2nd Floor", "Ste 100", "100 Oak Road North Tower 3rd Floor", "Unit 100"),
        ("100 Oak Road Smith Building 2nd Floor", "Ste 100", "100 Oak Road Smith Building 3rd Floor", "Unit 100"),
        ("100 Oak Road", "Ste 100 East Tower Ground Floor", "100 Oak Road", "Unit 100 East Tower Upper Floor"),
        ("100 Oak Road North Tower East Wing", "Ste 100", "100 Oak Road North Tower West Wing", "Unit 100"),
        ("100 Oak Road", "East Tower Main Wing Ste 100", "100 Oak Road", "East Tower New Wing Unit 100"),
        ("100 Oak Road", "Ste 100 Floor Two", "100 Oak Road", "Unit 100 Floor Three"),
        ("100 Oak Road", "Ste 100 Basement", "100 Oak Road", "Unit 100 Mezzanine"),
        ("100 Oak Road", "Ste 100 Penthouse", "100 Oak Road", "Unit 100 Fl 2"),
    ):
        conflict_rows = [
            _row(AK_1A, SITE_1, line1_a, line2_a, score=92),
            _row(AK_1B, SITE_1, line1_b, line2_b, score=92),
        ]
        assert len(collapse_same_site_addresses(conflict_rows, npi=NPI_SYNTH)[0]) == 2

    for line1_a, line2_a, line1_b, line2_b in (
        ("100 Oak Road", "Ste 100 Fl 2", "100 Oak Road", "Unit 100 2nd Floor"),
        ("100 Oak Road", "Ste 100 Flr 02", "100 Oak Road", "Unit 100 2nd Floor"),
        ("100 Oak Road", "Ste 100 Ground Floor", "100 Oak Road", "Unit 100 Fl G"),
        ("100 Oak Road 2nd Floor Ste 100", "", "100 Oak Road", "Unit 100 Fl 2"),
        ("100 Oak Road East Wing Ste 100", "", "100 Oak Road", "Unit 100 Wing E"),
        ("100 Oak Road", "Ste 100 Wing E", "100 Oak Road", "Unit 100 East Wing"),
        ("100 Oak Road", "East Tower Suite 100", "100 Oak Road", "Tower East Unit 100"),
        ("100 Oak Road", "East Tower Second Floor Suite 100", "100 Oak Road", "East Tower Fl 2 Unit 100"),
    ):
        merge_rows = [
            _row(AK_1A, SITE_1, line1_a, line2_a, score=92),
            _row(AK_1B, SITE_1, line1_b, line2_b, score=92),
        ]
        assert len(collapse_same_site_addresses(merge_rows, npi=NPI_SYNTH)[0]) == 1


def test_compact_floors_levels_wings_and_named_containers():
    """Preserve compact floor delimiters, Level, NE/SW wings, Fl 12A/12B, and named containers."""
    from api.npi_address_score_helpers import _dedupe_keyed_addresses

    for compact_floor in ("Fl. 2-15 Room 123", "FL2-15 Room 123", "Floor #2-15 Room 123"):
        deduped, _ = _dedupe_keyed_addresses(
            [
                _row(AK_1A, SITE_1, "100 Main St", "Floor 2 Suite 123", score=92, extra={"location_key": "loc-1"}),
                _row(AK_1B, SITE_1, "100 Main St", "Room 123", score=92, extra={"location_key": "loc-2"}),
                _row(AK_1B, SITE_1, "100 Main St", compact_floor, score=34, extra={"location_key": "loc-3"}),
            ]
        )
        assert len(collapse_same_site_addresses(deduped, npi=NPI_SYNTH)[0]) == 2

    for line1_a, line2_a, line1_b, line2_b in (
        ("100 Oak Road NE Wing Ste 100", "", "100 Oak Road", "Unit 100 SW Wing"),
        ("100 Oak Road", "Level 2 Ste 100", "100 Oak Road", "Level 3 Unit 100"),
        ("100 Oak Road", "Ste 100 Lower Level", "100 Oak Road", "Unit 100 Upper Level"),
        ("100 Oak Road", "Fl 12A Ste 100", "100 Oak Road", "Fl 12B Unit 100"),
        ("100 Oak Road", "East Tower Ste 100", "100 Oak Road", "West Tower Unit 100"),
        ("100 Oak Road", "North Building Suite 100", "100 Oak Road", "South Building Unit 100"),
        ("100 Oak Road", "Smith Pavilion Ste 100", "100 Oak Road", "Jones Pavilion Unit 100"),
    ):
        pair_rows = [
            _row(AK_1A, SITE_1, line1_a, line2_a, score=92),
            _row(AK_1B, SITE_1, line1_b, line2_b, score=92),
        ]
        assert len(collapse_same_site_addresses(pair_rows, npi=NPI_SYNTH)[0]) == 2

    same_named_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "North Tower Ste 100", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "North Tower Unit 100", score=92),
    ]
    assert len(collapse_same_site_addresses(same_named_rows, npi=NPI_SYNTH)[0]) == 1

    plaza_rows = [
        _row(AK_1A, SITE_1, "100 Medical Plaza Ste 100", "", score=92),
        _row(AK_1B, SITE_1, "100 Medical Plaza", "Unit 100", score=92),
    ]
    assert len(collapse_same_site_addresses(plaza_rows, npi=NPI_SYNTH)[0]) == 1


def test_closed_world_unit_residue_and_numeric_value_first_floors():
    """Never merge offices whose unconsumed unit residue, multiword containers, or numeric floors differ."""
    for line1_a, line2_a, line1_b, line2_b in (
        ("100 Oak Road", "North Medical Tower Suite 100", "100 Oak Road", "South Medical Tower Unit 100"),
        ("100 Oak Road", "East Medical Tower Ste 100", "100 Oak Road", "West Medical Tower Room 100"),
        ("100 Oak Road", "Medical Arts Building Ste 100", "100 Oak Road", "Dental Arts Building Unit 100"),
        ("100 Oak Road", "Main Building Ste 100", "100 Oak Road", "Annex Building Unit 100"),
        ("100 Oak Road", "Medical Office Building Ste 100", "100 Oak Road", "Professional Office Building Unit 100"),
        ("100 Oak Road", "Tower One Suite 100", "100 Oak Road", "Tower Two Unit 100"),
        ("100 Oak Road", "Plaza I Ste 100", "100 Oak Road", "Plaza II Unit 100"),
        ("100 Oak Road", "Annex A Ste 100", "100 Oak Road", "Annex B Unit 100"),
        ("100 Oak Road", "Ste 100 Floor Eleven", "100 Oak Road", "Unit 100 Floor Twelve"),
        ("100 Oak Road", "Ste 100 Floor B", "100 Oak Road", "Unit 100 Floor C"),
        ("100 Oak Road", "Ste 100 Level A", "100 Oak Road", "Unit 100 Level B"),
        ("100 Oak Road", "Ste 100 Lobby Level", "100 Oak Road", "Unit 100 Terrace Level"),
        ("100 Oak Road", "Ste 100 Sub Basement", "100 Oak Road", "Unit 100 Basement"),
        ("100 Oak Road", "Ste 100 Pediatric Wing", "100 Oak Road", "Unit 100 Surgical Wing"),
        ("100 Oak Road", "Ste 100 Cancer Center", "100 Oak Road", "Unit 100 Heart Center"),
        ("100 Oak Road", "Ste 100 Clinic A", "100 Oak Road", "Unit 100 Clinic B"),
        ("100 Oak Road", "Ste 100 Dept A", "100 Oak Road", "Unit 100 Dept B"),
        ("100 Oak Road", "Ste 100 Pod A", "100 Oak Road", "Unit 100 Pod B"),
        ("100 Oak Road", "Ste 100 MOB I", "100 Oak Road", "Unit 100 MOB II"),
        ("100 Oak Road", "Ste 100 Front", "100 Oak Road", "Unit 100 Rear"),
        ("100 Oak Road", "Ste 100 Entrance A", "100 Oak Road", "Unit 100 Entrance B"),
        ("100 Oak Road", "2 Floor Ste 100", "100 Oak Road", "3 Floor Unit 100"),
        ("100 Oak Road", "Ste 100 2 Floor East Wing", "100 Oak Road", "Unit 100 3 Floor East Wing"),
        ("100 Oak Road", "Ste 100 West Wing 2 Floor", "100 Oak Road", "Unit 100 East Wing 2 Floor"),
        ("Smith Tower", "100 Oak Road Ste 100", "Jones Tower", "100 Oak Road Unit 100"),
        ("100 Oak Road", "Ste 100 Rear", "100 Oak Road", ""),
    ):
        pair_rows = [
            _row(AK_1A, SITE_1, line1_a, line2_a, score=92),
            _row(SITE_1 if not line2_b else AK_1B, SITE_1, line1_b, line2_b, score=92),
        ]
        assert len(collapse_same_site_addresses(pair_rows, npi=NPI_SYNTH)[0]) == 2

    for line1_a, line2_a, line1_b, line2_b in (
        ("100 Oak Road", "North Medical Tower Suite 100", "100 Oak Road", "North Medical Tower Unit 100"),
        ("100 Oak Road", "2 Floor Ste 100", "100 Oak Road", "Fl 2 Unit 100"),
        ("100 Oak Road", "Ste 100 Floor Eleven", "100 Oak Road", "Unit 100 11th Floor"),
        ("100 Medical Plaza #100", "", "100 Medical Plaza", "Unit 100"),
    ):
        merge_rows = [
            _row(AK_1A, SITE_1, line1_a, line2_a, score=92),
            _row(AK_1B, SITE_1, line1_b, line2_b, score=92),
        ]
        assert len(collapse_same_site_addresses(merge_rows, npi=NPI_SYNTH)[0]) == 1

    ambig_bldg_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Bldg 2", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Bldg 2 Suite 100", score=92),
        _row(AK_1C, SITE_1, "100 Oak Road", "Bldg 2 Floor 3", score=92),
    ]
    assert len(collapse_same_site_addresses(ambig_bldg_rows, npi=NPI_SYNTH)[0]) == 3


def test_sibling_guards_mailboxes_signed_floors_and_sentinel_blanking():
    """Preserve residue sibling guards, mailbox/unparsed tenant tokens, zero/signed floors, and span boundaries."""
    from api.npi_address_score_helpers import _dedupe_keyed_addresses

    deduped_hyphen, _ = _dedupe_keyed_addresses(
        [
            _row(AK_1A, SITE_1, "100 Oak Rd", "Suite 3-21", score=92, extra={"location_key": "loc-1"}),
            _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 321", score=92, extra={"location_key": "loc-2"}),
            _row(AK_1C, SITE_1, "100 Oak Rd", "Suite 3", score=92, extra={"location_key": "loc-3"}),
            _row(AK_1C, SITE_1, "100 Oak Rd", "Suite 3 Front", score=34, extra={"location_key": "loc-4"}),
        ]
    )
    assert len(collapse_same_site_addresses(deduped_hyphen, npi=NPI_SYNTH)[0]) == 3

    deduped_pmb, _ = _dedupe_keyed_addresses(
        [
            _row(AK_1A, SITE_1, "100 Oak Rd", "Ste 100", score=92, extra={"location_key": "loc-1"}),
            _row(AK_1A, SITE_1, "100 Oak Rd", "Ste 100 Private Mail Box 1", score=34, extra={"location_key": "loc-2"}),
            _row(AK_1B, SITE_1, "100 Oak Rd", "Room 100", score=92, extra={"location_key": "loc-3"}),
        ]
    )
    assert len(collapse_same_site_addresses(deduped_pmb, npi=NPI_SYNTH)[0]) == 2

    for line1_a, line2_a, line1_b, line2_b in (
        ("100 Oak Rd", "Ste 100 Room Blue", "100 Oak Rd", "Unit 100 Room Red"),
        ("100 Oak Rd", "Room One Ste 100", "100 Oak Rd", "Room Two Unit 100"),
        ("100 Oak Rd", "PO Box 100", "100 Oak Rd", "Suite 100"),
        ("PO Box 100", "100 Oak Rd", "100 Oak Rd", "Suite 100"),
        ("100 Oak Rd", "Ste 100 PO Box100", "100 Oak Rd", "Room 100 PO Box100"),
        ("100 Oak Rd", "Ste 100 Floor 0", "100 Oak Rd", "Room 100 Floor 1"),
        ("100 Oak Rd", "Ste 100 Floor 0A", "100 Oak Rd", "Room 100 Floor 0B"),
        ("100 Oak Rd", "Ste 100 Floor -1", "100 Oak Rd", "Unit 100 Floor 1"),
        ("100 Oak Rd", "-1 Floor Ste 100", "100 Oak Rd", "Floor 1 Unit 100"),
        ("100 Oak Rd", "Ste 100 Basement A", "100 Oak Rd", "Unit 100 Basement B"),
        ("100 Oak Road Bldg A, Ste 100", "", "Ste 3 Bldg A", "100 Oak Road"),
    ):
        pair_rows = [
            _row(
                SITE_1 if line2_a == "PO Box 100" or line1_a == "PO Box 100" else AK_1A,
                SITE_1,
                line1_a,
                line2_a,
                score=92,
            ),
            _row(AK_1B, SITE_1, line1_b, line2_b, score=92),
        ]
        assert len(collapse_same_site_addresses(pair_rows, npi=NPI_SYNTH)[0]) == 2


def test_variant_vetoes_and_superset_container_guard():
    """Preserve per-variant sibling/qualifier vetoes through dedupe and guard superset containers."""
    from api.npi_address_score_helpers import _dedupe_keyed_addresses

    for extra_unit in ("Suite 3 PO Box 1", "Suite 3 East Tower"):
        deduped, _ = _dedupe_keyed_addresses(
            [
                _row(AK_1A, SITE_1, "100 Oak Rd", "Suite 3-21", score=92, extra={"location_key": "loc-1"}),
                _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 321", score=92, extra={"location_key": "loc-2"}),
                _row(AK_1C, SITE_1, "100 Oak Rd", "Suite 3", score=92, extra={"location_key": "loc-3"}),
                _row(AK_1C, SITE_1, "100 Oak Rd", extra_unit, score=34, extra={"location_key": "loc-4"}),
            ]
        )
        assert len(collapse_same_site_addresses(deduped, npi=NPI_SYNTH)[0]) == 3

    deduped_floor_veto, _ = _dedupe_keyed_addresses(
        [
            _row(AK_1A, SITE_1, "100 Oak Rd", "Suite 100", score=92, extra={"location_key": "loc-1"}),
            _row(AK_1B, SITE_1, "100 Oak Rd", "Room 100 Floor 2", score=92, extra={"location_key": "loc-2"}),
            _row(AK_1C, SITE_1, "100 Oak Rd", "Unit 100 Floor 3", score=92, extra={"location_key": "loc-3"}),
            _row(AK_1C, SITE_1, "100 Oak Rd", "Unit 100 Floor 3 Front", score=34, extra={"location_key": "loc-4"}),
        ]
    )
    assert len(collapse_same_site_addresses(deduped_floor_veto, npi=NPI_SYNTH)[0]) == 3

    for superset_unit in ("Bldg A Tower 2 Ste 200", "Bldg A Smith Pavilion Ste 200", "Bldg A, A Wing, Ste 200"):
        superset_rows = [
            _row(AK_1A, SITE_1, "100 Oak Rd", "Bldg A", score=92),
            _row(AK_1B, SITE_1, "100 Oak Rd", "Bldg A Ste 100", score=92),
            _row(AK_1C, SITE_1, "100 Oak Rd", superset_unit, score=92),
        ]
        assert len(collapse_same_site_addresses(superset_rows, npi=NPI_SYNTH)[0]) == 3


@pytest.mark.asyncio
async def test_pure_provider_only_verifies_collapsed_aliases(monkeypatch):
    """Expand and verify collapsed alias keys in pure provider-only metadata checks."""
    from types import SimpleNamespace

    from api import network_provider_only_scope, provider_detail_network_metadata

    checked_batches: list[list[tuple[int, str, str | None]]] = []

    async def _has_verified_offices(_session, _scope, offices):
        checked_batches.append(list(offices))
        return len(checked_batches) == 1

    monkeypatch.setattr(network_provider_only_scope, "has_verified_provider_only_offices", _has_verified_offices)
    scope = SimpleNamespace(
        is_pure_provider_only=True,
        has_provider_only=True,
        network_ids=(10,),
        legacy_checksums=None,
    )
    provider_rows = [{"npi": NPI_SYNTH, "address_list": [{"address_key": AK_1A, "location_key": "loc-1"}]}]
    copies_by_office = {(NPI_SYNTH, AK_1A): 1}
    merged_by_office = {(NPI_SYNTH, AK_1A): (AK_1A, AK_1B)}

    memberships_by_office = await provider_detail_network_metadata._read_projected_memberships(
        None,
        None,
        provider_rows,
        copies_by_office,
        scope,
        include_evidence=False,
        merged_address_keys_by_office=merged_by_office,
    )
    assert memberships_by_office == {}
    assert checked_batches[0] == [(NPI_SYNTH, AK_1A, "loc-1"), (NPI_SYNTH, AK_1B, None)]

    with pytest.raises(provider_detail_network_metadata.RegistryNetworkCatalogError):
        await provider_detail_network_metadata._read_projected_memberships(
            None,
            None,
            provider_rows,
            copies_by_office,
            scope,
            include_evidence=False,
            merged_address_keys_by_office=merged_by_office,
        )


def _five_source_bare_collapse_fixture() -> tuple[list[dict], list[dict]]:
    suite_by_field = _row(
        AK_1A,
        SITE_1,
        "100 Harbor Way # A101",
        "",
        score=100,
        status="unknown",
        extra={
            "source_count": 1,
            "independent_source_count": 1,
            "multi_source_confirmed": False,
            "address_sources": ["payer_fhir"],
            "location_key": AK_1A,
        },
    )
    bare_by_field = _row(
        SITE_1,
        SITE_1,
        "100 Harbor Way",
        "",
        score=100,
        status="active",
        extra={
            "source_count": 5,
            "independent_source_count": 5,
            "multi_source_confirmed": True,
            "address_sources": ["nppes", "pecos", "payer_fhir", "mrf", "state"],
            "location_key": SITE_1,
        },
    )
    singleton_by_field = _row(
        AK_2A,
        SITE_2,
        "200 Meadow Ave",
        "",
        score=80,
        status="active",
        extra={"source_count": 2, "independent_source_count": 2, "multi_source_confirmed": True, "location_key": AK_2A},
    )
    source_rows = [suite_by_field, bare_by_field, singleton_by_field]
    collapsed_rows, _ = collapse_same_site_addresses([bare_by_field, suite_by_field, singleton_by_field], npi=NPI_SYNTH)
    return source_rows, collapsed_rows


def test_collapsed_detail_keeps_merged_keys_and_max_counts():
    """Preserve highest corroboration counts and expose merged_address_keys on collapsed detail rows."""
    source_rows, collapsed_rows = _five_source_bare_collapse_fixture()
    assert [office["address_key"] for office in collapsed_rows] == [AK_1A, AK_2A]
    assert collapsed_rows[0]["location_status"] == "active"
    assert (
        collapsed_rows[0]["source_count"],
        collapsed_rows[0]["independent_source_count"],
        collapsed_rows[0]["multi_source_confirmed"],
    ) == (5, 5, True)

    hydrated_rows = _merge_hydrated_location_candidates(collapsed_rows, source_rows)
    finalized_rows = [
        npi_module._finalize_public_provider_address(dict(entry), include_sources=False, include_evidence=False)
        for entry in hydrated_rows
    ]
    assert finalized_rows[0]["merged_address_keys"] == [AK_1A, SITE_1]
    assert (
        finalized_rows[0]["source_count"],
        finalized_rows[0]["independent_source_count"],
        finalized_rows[0]["multi_source_confirmed"],
    ) == (5, 5, True)
    assert "merged_address_keys" not in finalized_rows[1]


def test_collapsed_list_keeps_merged_keys_and_syncs_root():
    """Preserve merged_address_keys and max counts through list hydration and root winner sync."""
    source_rows, collapsed_rows = _five_source_bare_collapse_fixture()
    hydrated_by_key = {entry["location_key"]: entry for entry in source_rows}
    hydrated_rows = merge_hydrated_list_locations(collapsed_rows, hydrated_by_key)
    finalized_rows = [
        npi_module._finalize_public_provider_address(dict(entry), include_sources=False, include_evidence=False)
        for entry in hydrated_rows
    ]
    provider_by_field = {"npi": NPI_SYNTH, "address_list": finalized_rows}
    npi_module._sync_root_winner_address_fields(provider_by_field, finalized_rows[0])
    npi_module._redact_internal_address_fields(provider_by_field, derive_scores=False)
    assert provider_by_field["merged_address_keys"] == [AK_1A, SITE_1]
    assert provider_by_field["address_list"][0]["merged_address_keys"] == [AK_1A, SITE_1]
    assert "merged_address_keys" not in provider_by_field["address_list"][1]
    assert (
        provider_by_field["source_count"],
        provider_by_field["independent_source_count"],
        provider_by_field["multi_source_confirmed"],
    ) == (5, 5, True)

    npi_module._sync_root_winner_address_fields(provider_by_field, finalized_rows[1])
    assert "merged_address_keys" not in provider_by_field
