# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Advanced Health public 1upHealth FHIR Provider Directory registration tests."""

from __future__ import annotations

from api.provider_directory_sources import provider_directory_source_catalog
from tests.test_process_provider_directory_fhir_unit import importer

ENTRY_ID = "advanced-health"
SOURCE_ID = "pdfhir_1eed5b7129942590a5c9b5cb"
API_BASE = "https://gateway.1up.health/v1/advanced/r4/public"
RESOURCES = ["InsurancePlan", "Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole"]
NETWORK_REFERENCE_EXTENSION_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"


def _advanced_health_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="Advanced Health")
    assert len(rows) == 1
    return importer._source_row_from_seed(rows[0])


def test_advanced_health_registration_uses_checkpointed_same_collection_a6_scan(monkeypatch):
    """The module-free registration keeps identity, A6 scope, 100-row pages, and durable checkpoints."""
    source = _advanced_health_source(monkeypatch)
    catalog_entry = next(item for item in provider_directory_source_catalog()["items"] if item["entry_id"] == ENTRY_ID)

    assert source["source_id"] == SOURCE_ID
    assert source["canonical_api_base"] == API_BASE
    assert catalog_entry["source_ids"] == [SOURCE_ID]
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert sorted(catalog_entry["resources"]) == RESOURCES
    assert importer._expected_nonempty_resource_types(source) == set(RESOURCES)
    assert importer._source_resource_scan_concurrency(source) == 6
    assert importer._source_metadata(source)["provider_directory_pagination_same_collection"] is True
    assert importer._is_source_bulk_export_requested(source, False) is False
    assert API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    scope = importer._pagination_checkpoint_scope_identity(source, [SOURCE_ID])
    assert scope is not None and scope[0] == API_BASE
    for resource in RESOURCES:
        assert importer._resource_start_url(source, resource, page_count=1000) == f"{API_BASE}/{resource}?_count=100"


def test_advanced_health_role_keeps_native_network_reference():
    """A non-resource newpatients fromNetwork reference does not replace the native network extension."""
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "SyntheticRole00000000000001x1up",
        "active": True,
        "practitioner": {"reference": "Practitioner/SyntheticPract0000000000001x1up"},
        "organization": {"reference": "Organization/SyntheticOrg00000000000001x1up"},
        "location": [{"reference": "Location/SyntheticLoc00000000000001x1up"}],
        "extension": [
            {
                "url": NETWORK_REFERENCE_EXTENSION_URL,
                "valueReference": {"reference": "Organization/SyntheticNet00000000000001x1up"},
            },
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "code": "newpt",
                                    "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS",
                                }
                            ]
                        },
                    },
                    {"url": "fromNetwork", "valueReference": {"reference": "Network/SYNTHETICNET"}},
                ],
            },
        ],
    }

    model, parsed = importer.parse_fhir_resource(SOURCE_ID, role_by_field, run_id="run-ah")

    assert model is importer.ProviderDirectoryPractitionerRole
    assert parsed["network_refs"] == ["Organization/SyntheticNet00000000000001x1up"]
    assert parsed["accepting_patients"][0]["code"] == "newpt"
