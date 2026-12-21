# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Essence Healthcare uses shared public Plan-Net acquisition and projection."""

import dataclasses
import importlib

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process.network_fhir_typed_contract import uses_primary_organization_affiliation

directory = importlib.import_module("process.provider_directory_fhir")
BASE = "https://data.healthlx.com:8004/LMRS"
SOURCE_ID = "pdfhir_287210a4716c9d90be9b1e3d"


@pytest.fixture
def essence_source():
    seeds, _ = directory.source_selection.baked_seed_rows(directory)
    matches = [row for row in seeds if row.get("api_base") == BASE]
    assert len(matches) == 1
    return directory._source_row_from_seed(matches[0])


def test_public_directory_uses_complete_six_collection_profile(essence_source):
    entry = next(row for row in provider_directory_source_catalog()["items"] if row["entry_id"] == "essence-healthcare")
    assert entry["source_ids"] == [essence_source["source_id"]] == [SOURCE_ID]
    assert entry["canonical_base"] == essence_source["canonical_api_base"] == BASE
    assert entry["runnable"] and entry["profile_enabled"] and entry["resource_profile"] == "A6"
    assert essence_source["auth_type"] == "none" and not essence_source["requires_registration"]
    assert entry["resources"] == [
        "InsurancePlan",
        "Location",
        "Organization",
        "OrganizationAffiliation",
        "Practitioner",
        "PractitionerRole",
    ]
    directory._assert_resource_acquisition_allowed(essence_source, entry["resources"])
    assert directory._expected_nonempty_resource_types(essence_source) == set(entry["resources"])
    assert directory._source_full_refresh_page_count(essence_source, 100, 0, 0) == 250
    for resource in entry["resources"]:
        start = directory._resource_start_url(essence_source, resource, page_count=1000)
        assert start == f"{BASE}/{resource}?_count=250"
        assert directory._caresource_census_url(start) == f"{BASE}/{resource}?_summary=count"


def test_checkpointed_census_preserves_only_local_hapi_cursors(essence_source):
    context = directory._pagination_checkpoint_context(
        essence_source, [SOURCE_ID], run_id="first", retry_of_run_id=None
    )
    assert context is not None and context.canonical_api_base == BASE
    assert directory._is_caresource_opaque_cursor_census(
        essence_source, dataclasses.replace(context, dataset_id="candidate")
    )
    first = f"{BASE}/PractitionerRole?_count=250"
    second = f"{BASE}?_getpages=opaque%2Fvalue&_getpagesoffset=250&_count=250&_pretty=true&_bundletype=searchset"
    third = second.replace("offset=250", "offset=500")

    def resolve(current_url, next_url):
        return directory._resolved_fhir_next_url(
            essence_source, current_url, next_url, resource_type="PractitionerRole", page_entry_count=250
        )

    assert resolve(first, second) == second
    assert resolve(second, third) == third
    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        resolve(first, second.replace("/LMRS", "/SIMPRA"))


def test_native_plan_role_and_affiliation_share_the_network_reference():
    network_dict = {"reference": "Organization/network-1"}
    location_dict = {"reference": "Location/site-1"}
    _, plan = directory.parse_fhir_resource(
        SOURCE_ID,
        {
            "resourceType": "InsurancePlan",
            "id": "plan-1",
            "identifier": [{"system": "http://cms.gov/medicare/ma-plan-id", "value": "H0000-001-000"}],
            "period": {"start": "2027-01-01", "end": "2027-12-31"},
            "network": [network_dict],
        },
    )
    _, role = directory.parse_fhir_resource(
        SOURCE_ID,
        {
            "resourceType": "PractitionerRole",
            "id": "role-1",
            "practitioner": {"reference": "Practitioner/provider-1"},
            "location": [location_dict],
            "extension": [
                {
                    "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                    "valueReference": network_dict,
                }
            ],
        },
    )
    _, affiliation = directory.parse_fhir_resource(
        SOURCE_ID,
        {
            "resourceType": "OrganizationAffiliation",
            "id": "affiliation-1",
            "organization": {"reference": "Organization/group-1"},
            "network": [network_dict],
            "location": [location_dict],
        },
    )
    assert plan["plan_identifier"] == "H0000-001-000"
    assert (plan["period_start"], plan["period_end"]) == ("2027-01-01", "2027-12-31")
    assert plan["network_refs"] == role["network_refs"] == affiliation["network_refs"] == [network_dict["reference"]]
    assert role["location_refs"] == affiliation["location_refs"] == [location_dict["reference"]]
    assert role["practitioner_ref"] == "Practitioner/provider-1"
    assert uses_primary_organization_affiliation(SOURCE_ID)
    assert affiliation["organization_ref"] == "Organization/group-1"
    assert affiliation["participating_organization_ref"] is None
