# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalization tests for United Concordia Dental M5 FHIR resources."""

from __future__ import annotations

from process.united_concordia_dental_directory_contract import RESOURCE_TYPES
from process.united_concordia_dental_directory_normalization import UnitedConcordiaNormalizationAccumulator


def _individual_row(**overrides):
    record_by_field = {
        "providerId": 100101,
        "businessSiteId": "001",
        "businessName": "Smith, Jane A., DMD",
        "npi": "1871901504",
        "npiType": "1",
        "groupIndicator": "N",
        "gender": "F",
        "addressLine1": "100 Main St",
        "addressLine2": "Ste 200",
        "city": "Pittsburgh",
        "state": "PA",
        "zipCode": "15222",
        "zipSuffix": "1234",
        "latitude": 40.4406,
        "longitude": -79.9959,
        "phoneNumbers": [{"areaCode": "412", "exchange": "555", "line": "0100"}],
        "faxNumbers": [{"areaCode": "412", "exchange": "555", "line": "0101"}],
        "specialties": ["025", "033"],
        "acceptingPatients": "Y",
        "telehealth": "Y",
        "handicapParking": "Y",
        "eveningHours": "N",
        "weekendHours": "Y",
        "associations": [{"providerId": 500501, "businessSiteId": "001", "name": "Example Dental Group LLC"}],
    }
    record_by_field.update(overrides)
    return record_by_field


def _group_row(**overrides):
    record_by_field = {
        "providerId": 500502,
        "businessSiteId": "002",
        "businessName": "Example Oral Surgery PC",
        "npi": "1659556728",
        "npiType": "2",
        "groupIndicator": "Y",
        "addressLine1": "200 Oak Ave",
        "addressLine2": "",
        "city": "Pittsburgh",
        "state": "PA",
        "zipCode": "15213",
        "zipSuffix": "",
        "latitude": 40.444,
        "longitude": -79.953,
        "phoneNumbers": [{"areaCode": "412", "exchange": "555", "line": "0200"}],
        "faxNumbers": [],
        "specialties": ["032"],
        "acceptingPatients": "Y",
        "associations": [],
    }
    record_by_field.update(overrides)
    return record_by_field


def test_normalizes_individual_and_group_rows_across_multiple_networks():
    acc = UnitedConcordiaNormalizationAccumulator()
    acc.ingest_row("898", _individual_row())
    acc.ingest_row("074", _individual_row(acceptingPatients="N"))
    acc.ingest_row("898", _group_row())

    by_family = {family: list(acc.iter_family(family)) for family in RESOURCE_TYPES}

    practitioners = by_family["Practitioner"]
    assert len(practitioners) == 1
    practitioner = practitioners[0]
    assert practitioner["id"] == "ucci-npi-1871901504"
    assert practitioner["gender"] == "female"
    assert practitioner["name"] == [
        {"family": "Smith", "given": ["Jane", "A."], "suffix": ["DMD"], "text": "Smith, Jane A., DMD"}
    ]
    assert {"system": "http://hl7.org/fhir/sid/us-npi", "value": "1871901504"} in practitioner["identifier"]

    organizations = by_family["Organization"]
    org_ids = {org["id"] for org in organizations}
    assert {"ucci-network-898", "ucci-network-074", "ucci-org-npi-1659556728"}.issubset(org_ids)
    assert len(organizations) == 4  # 2 network orgs + 1 assoc practice org + 1 group Type-2 org

    locations = by_family["Location"]
    assert len(locations) == 2
    main_loc = next(loc for loc in locations if loc["address"]["postalCode"] == "15222-1234")
    assert main_loc["name"] == "Example Dental Group LLC"
    assert {"system": "phone", "value": "412-555-0100"} in main_loc["telecom"]
    assert {"system": "fax", "value": "412-555-0101"} in main_loc["telecom"]

    roles = by_family["PractitionerRole"]
    assert len(roles) == 1
    role = roles[0]
    net_refs = [
        ext["valueReference"]["reference"] for ext in role["extension"] if ext["url"].endswith("network-reference")
    ]
    assert net_refs == ["Organization/ucci-network-074", "Organization/ucci-network-898"]
    nucc_codes = {
        coding["code"]
        for spec in role["specialty"]
        for coding in spec["coding"]
        if coding["system"] == "http://nucc.org/provider-taxonomy"
    }
    assert nucc_codes == {"1223G0001X", "1223E0200X"}

    affiliations = by_family["OrganizationAffiliation"]
    assert len(affiliations) == 2


def test_missing_npi_falls_back_to_provider_id():
    """Fall back to providerId when NPI is omitted."""
    acc = UnitedConcordiaNormalizationAccumulator()
    acc.ingest_row("094", _individual_row(npi=None, providerId=999001, associations=[]))
    practitioners = list(acc.iter_family("Practitioner"))
    assert len(practitioners) == 1
    assert practitioners[0]["id"].startswith("ucci-provider-")
    assert practitioners[0]["identifier"] == [{"system": "urn:united-concordia-dental:provider-id", "value": "999001"}]
    assert acc.stats["npi_missing"] == 1


def test_multiple_associations_preserve_per_practice_roles_and_merge_zip4():
    """Emit one role per associated practice, track org counts, and merge ZIP+4 from later rows."""
    acc = UnitedConcordiaNormalizationAccumulator()
    acc.ingest_row(
        "898",
        _individual_row(
            zipSuffix="",
            associations=[
                {"providerId": 500501, "businessSiteId": "001", "name": "Alpha Dental Group"},
                {"providerId": 500509, "businessSiteId": "001", "name": "Beta Dental Associates"},
            ],
        ),
    )
    acc.ingest_row("074", _individual_row(zipSuffix="4321", associations=[]))

    locations = list(acc.iter_family("Location"))
    assert len(locations) == 1
    assert locations[0]["address"]["postalCode"] == "15222-4321"

    roles = list(acc.iter_family("PractitionerRole"))
    org_refs = sorted(role.get("organization", {}).get("reference", "") for role in roles)
    assert len(roles) == 3  # 2 practice-scoped roles for net 898 + 1 unassociated role for net 074
    practice_refs = [ref for ref in org_refs if ref]
    assert len(practice_refs) == 2
    assert len(set(practice_refs)) == 2

    counts = acc.network_counts()
    assert counts["ucci-network-898"]["organizations"] == 2
    assert counts["ucci-network-898"]["practitioner_roles"] == 2
