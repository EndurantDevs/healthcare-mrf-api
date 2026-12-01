# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""M5 Plan-Net normalization tests for Principal Dental directory cards."""

from __future__ import annotations

from process.principal_directory_contract import (
    RESOURCE_TYPES,
    PrincipalDsoMember,
    PrincipalNetworkFlags,
    PrincipalProviderCard,
    card_provenance_key,
)
from process.principal_directory_normalization import normalize_principal_cards


def _sample_individual_card() -> PrincipalProviderCard:
    return PrincipalProviderCard(
        pfg_prov_id="604722",
        location_id="145074",
        flags=PrincipalNetworkFlags("0", "2", "0", "N", "0", "0", "2"),
        distance_miles=0.4,
        is_accepting_new_patients=True,
        is_dso=False,
        display_name="Jordan Avery Jr DDS",
        specialties=("General Dentist", "Oral Radiology", "Custom Implantology"),
        detail_id="513806",
        address_lines=("100 Main St Ste 200",),
        city="Birmingham",
        state="AL",
        postal_code="35203-1000",
        phone="(205) 555-0100",
        gender="Non-binary",
        languages=("Spanish", "English"),
        npi="1000000004",
        handicap_accessible=True,
        dso_members=(),
    )


def _sample_dso_card() -> PrincipalProviderCard:
    members = (
        PrincipalDsoMember("97661", "Rivera, Elena", ("General Dentist",), "Female", ("English",), "1000000012", True),
        PrincipalDsoMember("97662", "Patel, Dev", ("Oral Surgeon",), "Male", (), "", True),
    )
    return PrincipalProviderCard(
        pfg_prov_id="699504",
        location_id="200160",
        flags=PrincipalNetworkFlags("2", "2", "1", "Y", "0", "0", "0"),
        distance_miles=1.2,
        is_accepting_new_patients=True,
        is_dso=True,
        display_name="Acme Dental Group",
        specialties=(),
        detail_id="",
        address_lines=("500 Oak Ave",),
        city="Los Angeles",
        state="CA",
        postal_code="90001-1111",
        phone="(213) 555-0199",
        gender="",
        languages=(),
        npi="",
        handicap_accessible=True,
        dso_members=members,
    )


def _sample_cards_by_key() -> dict[tuple[str, str], PrincipalProviderCard]:
    """Build one individual card and one DSO card covering four Principal networks."""
    ind_card = _sample_individual_card()
    dso_card = _sample_dso_card()
    return {card_provenance_key(ind_card): ind_card, card_provenance_key(dso_card): dso_card}


def test_normalize_principal_cards_emits_all_five_m5_families():
    """Verify M5 family counts, active network organizations, and practitioner identities."""
    bundle = normalize_principal_cards(_sample_cards_by_key())
    assert set(bundle.counts_by_family) == set(RESOURCE_TYPES)
    assert bundle.counts_by_family == {
        "Location": 2,
        "Organization": 5,
        "OrganizationAffiliation": 1,
        "Practitioner": 3,
        "PractitionerRole": 3,
    }
    org_by_id = {entry["id"]: entry for entry in bundle.resources_by_family["Organization"]}
    assert {
        "principal-network-ppo",
        "principal-network-dentanet",
        "principal-network-pos",
        "principal-network-fdh-epo",
    }.issubset(org_by_id)
    assert "principal-network-diversified" not in org_by_id

    prac_by_id = {entry["id"]: entry for entry in bundle.resources_by_family["Practitioner"]}
    jordan = prac_by_id["principal-npi-1000000004"]
    assert jordan["gender"] == "other"
    assert jordan["name"][0]["family"] == "Avery"
    assert jordan["name"][0]["given"] == ["Jordan"]
    assert jordan["name"][0]["suffix"] == ["Jr", "DDS"]
    assert [entry["text"] for entry in jordan["communication"]] == ["English", "Spanish"]
    assert "principal-dso-97662" in prac_by_id


def test_normalize_principal_cards_maps_nucc_newpatients_and_dso_affiliations():
    """Verify NUCC specialties, per-network new-patient flags, and DSO affiliations."""
    bundle = normalize_principal_cards(_sample_cards_by_key())
    roles_by_prac = {
        entry["practitioner"]["reference"]: entry for entry in bundle.resources_by_family["PractitionerRole"]
    }
    jordan_role = roles_by_prac["Practitioner/principal-npi-1000000004"]
    nucc_codes = {
        coding["code"]
        for spec in jordan_role["specialty"]
        for coding in spec["coding"]
        if coding["system"] == "http://nucc.org/provider-taxonomy"
    }
    assert nucc_codes == {"1223G0001X", "1223D0008X"}

    elena_role = roles_by_prac["Practitioner/principal-npi-1000000012"]
    assert "organization" in elena_role
    newpt_by_org = {}
    for ext in elena_role["extension"]:
        if ext["url"].endswith("/newpatients"):
            sub_by_url = {sub["url"]: sub for sub in ext["extension"]}
            org_ref = sub_by_url["fromNetwork"]["valueReference"]["reference"]
            newpt_by_org[org_ref] = sub_by_url["acceptingPatients"]["valueCodeableConcept"]["coding"][0]["code"]
    assert newpt_by_org["Organization/principal-network-ppo"] == "newpt"
    assert newpt_by_org["Organization/principal-network-pos"] == "newpt"
    assert newpt_by_org["Organization/principal-network-fdh-epo"] == "nopt"

    aff = bundle.resources_by_family["OrganizationAffiliation"][0]
    assert aff["location"] == [{"reference": "Location/principal-loc-200160"}]
    assert len(aff["network"]) == 3
