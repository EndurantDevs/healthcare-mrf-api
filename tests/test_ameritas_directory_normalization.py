# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Ameritas M5 FHIR normalization, 8-network projection, and parser compatibility."""

from importlib import import_module

import pytest

from process.ameritas_directory_normalization import (
    NETWORK_SLUGS,
    network_organizations,
    normalize_captured_rows,
    validate_network_flags,
)
from process.provider_directory_projection_fhir_values import is_valid_npi

directory = import_module("process.provider_directory_fhir")

VALID_NPI_ONE = "1234567893"
VALID_NPI_TWO = "1245319599"


def make_synthetic_row(**overrides):
    """Build a synthetic Ameritas provider-at-location payload."""
    assert is_valid_npi(VALID_NPI_ONE) and is_valid_npi(VALID_NPI_TWO)
    base_by_field = {
        "ain": "000100001",
        "providerId": "000100001",
        "xrefNumber": "000200001",
        "npi": "0000000000",
        "license": "",
        "name": "Rivera, Jordan M",
        "gender": "F",
        "providerTitle": "DDS",
        "specialtyCode": "GEN",
        "corpIndicator": "C",
        "businessName": "Example Dental Studio",
        "stdAddress": "100 Main St",
        "stdAddress2": "Ste 200",
        "stdCity": "Austin",
        "stdCounty": "Travis County",
        "stdState": "TX",
        "stdZip": "78701",
        "zipExp": "1234",
        "latitude": 30.2672,
        "longitude": -97.7431,
        "phone": "(512) 555-0100",
        "fax": "(512) 555-0101",
        "email": "office@example.test",
        "webAddress": "https://example.test",
        "acceptingNewPatients": True,
        "isClassic": True,
        "isClassicPlus": True,
        "isPct": False,
        "isPlatinumCoinsurance": True,
        "isValue": True,
        "isPrimeClassic": False,
        "isPlatinumCopay": False,
        "isGold": False,
    }
    base_by_field.update(overrides)
    return base_by_field


def _network_refs_on_role(role_by_field):
    return {
        ext["valueReference"]["reference"]
        for ext in role_by_field["extension"]
        if ext["url"].endswith("network-reference")
    }


def test_eight_networks_and_platinum_dual_binding():
    net_orgs = network_organizations(NETWORK_SLUGS)
    assert len(net_orgs) == 8
    org_ids = {org["id"] for org in net_orgs}
    assert "ameritas-network-platinum-coinsurance" in org_ids
    assert "dentalselect-network-platinum-coinsurance" in org_ids

    plus_only = make_synthetic_row(
        ain="000100010",
        providerId="000100010",
        isClassic=False,
        isClassicPlus=True,
        isPct=True,
        isPlatinumCoinsurance=False,
        isValue=False,
    )
    dental_select_only = make_synthetic_row(
        ain="000100020",
        providerId="000100020",
        xrefNumber="000200020",
        name="Patel, Casey R",
        stdAddress="250 Oak Ave",
        isClassic=False,
        isClassicPlus=False,
        isPct=False,
        isPlatinumCoinsurance=True,
        isValue=False,
    )
    projected = normalize_captured_rows([plus_only, dental_select_only], {"000100010": VALID_NPI_ONE}, NETWORK_SLUGS)
    by_type_id = {(resource["resourceType"], resource["id"]): resource for resource in projected}
    assert ("Practitioner", f"ameritas-npi-{VALID_NPI_ONE}") in by_type_id
    assert ("Practitioner", "ameritas-ain-000100020") in by_type_id

    role_by_prac = {
        role["practitioner"]["reference"]: role for role in projected if role["resourceType"] == "PractitionerRole"
    }
    assert _network_refs_on_role(role_by_prac[f"Practitioner/ameritas-npi-{VALID_NPI_ONE}"]) == {
        "Organization/ameritas-network-classic-ppo-plus"
    }
    assert _network_refs_on_role(role_by_prac["Practitioner/ameritas-ain-000100020"]) == {
        "Organization/ameritas-network-platinum-coinsurance",
        "Organization/dentalselect-network-platinum-coinsurance",
    }


def test_multi_office_npi_grouping_and_parser():
    office_a = make_synthetic_row(
        ain="000100101",
        providerId="000100101",
        xrefNumber="000200101",
        stdState="CA",
        stdCity="San Diego",
        stdZip="92101",
        npi=VALID_NPI_TWO,
        license="54321",
        specialtyCode="GEN",
    )
    office_b = make_synthetic_row(
        ain="000100102",
        providerId="000100102",
        xrefNumber="000200102",
        stdAddress="500 Harbor Dr",
        stdState="CA",
        stdCity="San Diego",
        stdZip="92101",
        npi=VALID_NPI_TWO,
        license="54321",
        specialtyCode="PED",
    )
    projected = normalize_captured_rows(
        [office_a, office_b], {"000100101": VALID_NPI_TWO, "000100102": VALID_NPI_TWO}, NETWORK_SLUGS
    )
    practitioners = [resource for resource in projected if resource["resourceType"] == "Practitioner"]
    assert len(practitioners) == 1
    assert practitioners[0]["id"] == f"ameritas-npi-{VALID_NPI_TWO}"
    ain_values = [
        ident["value"] for ident in practitioners[0]["identifier"] if ident["system"] == "urn:ameritas:provider-id"
    ]
    assert ain_values == ["000100101", "000100102"]

    acquisition = directory.FHIRAcquisitionContext(fetch_mode="ameritas_dental_directory_json")
    for resource in projected:
        model, parsed_by_field = directory.parse_fhir_resource(
            "ameritas-dental-directory",
            resource,
            resource_url=f"urn:ameritas:normalized:{resource['resourceType']}:{resource['id']}",
            acquisition=acquisition,
            run_id="run_test",
        )
        assert model is not None and parsed_by_field["resource_id"] == resource["id"]


def test_classic_subset_invariant_enforced():
    broken = make_synthetic_row(isClassic=True, isClassicPlus=False)
    with pytest.raises(ValueError, match="classic_subset_violated"):
        validate_network_flags(broken)
    broken_plus = make_synthetic_row(isClassic=False, isClassicPlus=False, isPct=True)
    with pytest.raises(ValueError, match="plus_subset_violated"):
        validate_network_flags(broken_plus)
