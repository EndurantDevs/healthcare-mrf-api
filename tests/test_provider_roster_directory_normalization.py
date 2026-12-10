# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import pytest

from process.provider_roster_directory_normalization import _SITE_FIELDS, normalize_roster


def _row(**overrides):
    return {
        "network_id": "basic",
        "provider_type": "practitioner",
        "npi": "1234567893",
        "site_id": "first-office",
        "first_name": "Test",
        "last_name": "Provider",
        "address_line1": "1 Test Avenue",
        "city": "Test City",
        "state": "VA",
        "postal_code": "23456",
        **overrides,
    }


def test_roster_emits_only_evidenced_roles_and_affiliations(tmp_path):
    memberships = [
        _row(effective_start="2027-01-01", effective_end="2027-12-31"),
        _row(network_id="preferred"),
        _row(provider_type="facility", npi="1000000004", organization_name="Test Clinic"),
        _row(site_id="second-office", address_line1="2 Test Avenue"),
    ]
    with normalize_roster(
        memberships, {"basic": "Test Basic", "preferred": "Test Preferred"}, "Test Plan", tmp_path
    ) as capture:
        resources = list(capture.iter_resources())
        assert capture.resource_counts == {
            "Location": 2,
            "Organization": 4,
            "OrganizationAffiliation": 1,
            "Practitioner": 1,
            "PractitionerRole": 3,
        }
        assert capture.provider_site_count == 3
        assert capture.network_counts == {"basic": 3, "preferred": 1}
    assert not list(tmp_path.iterdir())
    assert [(resource["resourceType"], resource["id"]) for resource in resources] == sorted(
        (resource["resourceType"], resource["id"]) for resource in resources
    )
    by_network_id = {
        resource["identifier"][0]["value"]: "Organization/" + resource["id"]
        for resource in resources
        if resource.get("partOf")
    }
    roles = [resource for resource in resources if resource["resourceType"] == "PractitionerRole"]
    basic_roles = [
        role for role in roles if role["extension"][0]["valueReference"]["reference"] == by_network_id["basic"]
    ]
    assert len(basic_roles) == 2
    assert len({role["location"][0]["reference"] for role in basic_roles}) == 2
    assert {role["period"]["start"] for role in basic_roles if "period" in role} == {"2027-01-01"}
    affiliation = next(resource for resource in resources if resource["resourceType"] == "OrganizationAffiliation")
    assert affiliation["participatingOrganization"] == {"reference": "Organization/npi-1000000004"}
    assert affiliation["network"] == [{"reference": by_network_id["basic"]}]


def test_roster_without_sites_emits_provider_level_membership(tmp_path):
    no_site = dict.fromkeys(_SITE_FIELDS, "")
    memberships = [
        _row(**no_site),
        _row(provider_type="facility", npi="1000000004", organization_name="Test Clinic", **no_site),
    ]
    with normalize_roster(memberships, {"basic": "Test Basic"}, "Test Plan", tmp_path) as capture:
        resource_by_type = {resource["resourceType"]: resource for resource in capture.iter_resources()}
        assert capture.resource_counts == {
            "Location": 0,
            "Organization": 3,
            "OrganizationAffiliation": 1,
            "Practitioner": 1,
            "PractitionerRole": 1,
        }
        assert capture.provider_site_count == 0
    role, affiliation = resource_by_type["PractitionerRole"], resource_by_type["OrganizationAffiliation"]
    assert "location" not in role and "location" not in affiliation
    assert affiliation["network"] == [role["extension"][0]["valueReference"]]


@pytest.mark.parametrize(
    ("rows", "networks", "reason"),
    [
        ([_row(), _row()], {"basic": "Basic"}, "duplicate_membership"),
        (
            [_row(), _row(network_id="other", address_line1="2 Test Avenue")],
            {"basic": "Basic", "other": "Other"},
            "conflicting_resource",
        ),
        ([_row(network_id="unbound")], {"basic": "Basic"}, "unknown_network"),
        ([_row()], {"basic": "Basic", "missing": "Missing"}, "empty_network"),
        (
            [_row(), _row(provider_type="facility", organization_name="Test Clinic")],
            {"basic": "Basic"},
            "conflicting_provider_type",
        ),
        ([_row(effective_start="2027-01-01")], {"basic": "Basic"}, "effective_period_invalid"),
        ([_row(npi="0000000000")], {"basic": "Basic"}, "npi_invalid"),
        ([_row(site_id="")], {"basic": "Basic"}, "site_id"),
        (
            [_row(), _row(npi="1000000004", **dict.fromkeys(_SITE_FIELDS, ""))],
            {"basic": "Basic"},
            "site_missing",
        ),
    ],
)
def test_invalid_roster_never_yields_candidate(rows, networks, reason, tmp_path):
    with pytest.raises(ValueError, match=reason), normalize_roster(rows, networks, "Test Plan", tmp_path):
        pytest.fail("invalid roster produced candidate resources")
    assert not list(tmp_path.iterdir())
