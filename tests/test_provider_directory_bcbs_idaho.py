# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Blue Cross of Idaho Smile CDR FHIR Provider Directory source."""

from __future__ import annotations

import importlib

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_bcbs_idaho as bcbs_idaho

directory = importlib.import_module("process.provider_directory_fhir")
compact_v2 = importlib.import_module("process.provider_directory_compact_v2")


def _bcbs_idaho_source_record(monkeypatch) -> dict:
    monkeypatch.setattr(directory, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    seed_rows, _metrics = directory._seed_rows_from_supplemental_catalogs(source_query="Blue Cross of Idaho")
    assert len(seed_rows) == 1
    return directory._source_row_from_seed(seed_rows[0])


def test_bcbs_idaho_catalog_and_checkpointed_rest_contract(monkeypatch):
    """Verify Blue Cross of Idaho catalog registration, A7 profile, root base, and checkpoints."""
    source_record = _bcbs_idaho_source_record(monkeypatch)
    assert source_record["source_id"] == bcbs_idaho.SOURCE_ID
    assert bcbs_idaho.is_source(directory, source_record) is True
    assert bcbs_idaho.API_BASE == "https://fhir.bcidaho.com"
    assert bcbs_idaho.API_BASE in directory.PAGINATION_CHECKPOINT_API_BASES
    assert directory.source_selection.full_refresh_page_counts(directory)[bcbs_idaho.API_BASE] == bcbs_idaho.PAGE_COUNT
    for resource_type in bcbs_idaho.RESOURCES:
        assert (
            directory.source_selection.resource_timeout_mins(directory)[(bcbs_idaho.API_BASE, resource_type)]
            == bcbs_idaho.REQUEST_TIMEOUT_SECONDS
        )

    metadata_by_key = source_record["metadata_json"]
    assert metadata_by_key["provider_directory_pagination_gzip"] is True
    assert metadata_by_key["provider_directory_supported_resources"] == list(bcbs_idaho.RESOURCES)
    assert metadata_by_key["provider_directory_fully_enumerable_resources"] == list(bcbs_idaho.RESOURCES)
    assert metadata_by_key["provider_directory_expected_nonempty_resources"] == list(
        bcbs_idaho.EXPECTED_NONEMPTY_RESOURCES
    )
    assert metadata_by_key["provider_directory_resource_fetch_order"] == list(bcbs_idaho.RESOURCE_FETCH_ORDER)
    assert metadata_by_key["provider_directory_resource_scan_concurrency"] == bcbs_idaho.RESOURCE_SCAN_CONCURRENCY
    assert metadata_by_key["provider_directory_request_interval_seconds"] == bcbs_idaho.REQUEST_INTERVAL_SECONDS
    assert directory._resource_acquisition_blocked_reason(source_record) is None
    assert directory._is_source_bulk_export_requested(source_record, False) is False
    assert (
        directory._resource_start_url(source_record, "PractitionerRole", page_count=1000)
        == f"{bcbs_idaho.API_BASE}/PractitionerRole?_count=1000"
    )
    assert (
        directory._resource_start_url(source_record, "InsurancePlan", page_count=1000)
        == f"{bcbs_idaho.API_BASE}/InsurancePlan?_count=100"
    )
    assert directory._source_resource_page_count(source_record, "InsurancePlan", 1000) == 100
    assert directory._source_resource_page_count(source_record, "PractitionerRole", 1000) == 1000
    assert directory._source_resource_fetch_order(source_record, list(bcbs_idaho.RESOURCES)) == list(
        bcbs_idaho.RESOURCE_FETCH_ORDER
    )

    scope_identity = directory._pagination_checkpoint_scope_identity(source_record, [bcbs_idaho.SOURCE_ID])
    assert scope_identity is not None and scope_identity[0] == bcbs_idaho.API_BASE
    assert directory._pagination_checkpoint_scope_identity(source_record, [bcbs_idaho.SOURCE_ID, "pdfhir_other"]) != (
        scope_identity
    )

    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == bcbs_idaho.ENTRY_ID
    )
    assert catalog_entry["source_ids"] == [bcbs_idaho.SOURCE_ID]
    assert catalog_entry["canonical_base"] == bcbs_idaho.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True


def test_bcbs_idaho_root_path_getpages_continuation(monkeypatch):
    """Accept Smile CDR root-path _getpages continuations and reject cross-origin links."""
    source_record = _bcbs_idaho_source_record(monkeypatch)
    page_one = f"{bcbs_idaho.API_BASE}/PractitionerRole?_count=1000"
    page_two = (
        f"{bcbs_idaho.API_BASE}?_getpages=synthetic-search-handle&_getpagesoffset=1000"
        "&_count=1000&_pretty=true&_bundletype=searchset"
    )
    page_three = (
        f"{bcbs_idaho.API_BASE}?_getpages=synthetic-search-handle&_getpagesoffset=2000"
        "&_count=1000&_pretty=true&_bundletype=searchset"
    )
    assert (
        directory._resolved_fhir_next_url(
            source_record, page_one, page_two, resource_type="PractitionerRole", page_entry_count=1000
        )
        == page_two
    )
    assert (
        directory._resolved_fhir_next_url(
            source_record, page_two, page_three, resource_type="PractitionerRole", page_entry_count=1000
        )
        == page_three
    )
    assert directory._is_url_within_api_base(page_two, bcbs_idaho.API_BASE) is True
    assert directory._has_fhir_continuation_query(page_two) is True
    assert (
        directory.source_selection.fhir_census_pagination_url_allowed(
            api_base=bcbs_idaho.API_BASE,
            resource_types=bcbs_idaho.RESOURCES,
            next_url=page_two,
        )
        is True
    )
    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        directory._resolved_fhir_next_url(
            source_record,
            page_one,
            "https://untrusted.example.com?_getpages=synthetic&_getpagesoffset=1000",
            resource_type="PractitionerRole",
            page_entry_count=1000,
        )


def test_bcbs_idaho_expired_getpages_http_410_restarts_checkpoint():
    """Restart a resumed collection cleanly when Smile CDR returns HTTP 410 for an expired handle."""
    page_two = (
        f"{bcbs_idaho.API_BASE}?_getpages=synthetic-search-handle&_getpagesoffset=1000"
        "&_count=1000&_pretty=true&_bundletype=searchset"
    )
    resume_state = directory.PaginationResumeState(
        next_url=page_two,
        pages_processed=1,
        rows_processed=1000,
        recent_url_hashes=(),
        resumed=True,
    )
    assert (
        directory._should_restart_expired_pagination_checkpoint(
            status_code=410,
            fetch_error=None,
            request_url=page_two,
            resume_state=resume_state,
            has_restart_attempted=False,
        )
        is True
    )


def test_bcbs_idaho_organization_affiliation_network_extension_promotion():
    """Promote Plan-Net network-reference extensions on OrganizationAffiliation without duplicating."""
    affiliation_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": "oa-synthetic-1",
        "active": True,
        "extension": [
            {
                "url": bcbs_idaho.PLANNET_NETWORK_REF_URL,
                "valueReference": {
                    "reference": "Organization/net-1",
                    "identifier": {"system": "https://example.org/networkid", "value": "PPO"},
                },
            },
            {
                "url": bcbs_idaho.PLANNET_NETWORK_REF_URL,
                "valueReference": {"reference": "Organization/net-1"},
            },
            {
                "url": "https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": "Organization/net-2"},
            },
        ],
        "participatingOrganization": {"reference": "Organization/org-provider-1"},
        "location": [{"reference": "Location/loc-1"}],
    }
    parsed_model, parsed_row = directory.parse_fhir_resource(bcbs_idaho.SOURCE_ID, affiliation_by_field)
    assert parsed_model is directory.ProviderDirectoryOrganizationAffiliation
    assert parsed_row["participating_organization_ref"] == "Organization/org-provider-1"
    assert parsed_row["network_refs"] == ["Organization/net-1", "Organization/net-2"]

    existing_network_by_field = {
        **affiliation_by_field,
        "network": [{"reference": "Organization/net-1"}, {"reference": "Organization/net-existing"}],
    }
    normalized_by_field, _ = bcbs_idaho.normalize_resource_and_url(
        bcbs_idaho.SOURCE_ID, existing_network_by_field, None
    )
    assert [entry["reference"] for entry in normalized_by_field["network"]] == [
        "Organization/net-1",
        "Organization/net-existing",
        "Organization/net-2",
    ]
    other_resource, _ = bcbs_idaho.normalize_resource_and_url("pdfhir_other", affiliation_by_field, None)
    assert other_resource is affiliation_by_field


def test_bcbs_idaho_practitioner_role_native_plannet_parsing():
    """Parse native Plan-Net PractitionerRole network references and accepting-patients codes."""
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "pr-synthetic-1",
        "active": True,
        "extension": [
            {
                "url": bcbs_idaho.PLANNET_NETWORK_REF_URL,
                "valueReference": {"reference": "Organization/net-fep"},
            },
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "system": (
                                        "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
                                    ),
                                    "code": "newpt",
                                }
                            ]
                        },
                    }
                ],
            },
        ],
        "practitioner": {
            "reference": "Practitioner/prac-1",
            "identifier": {"system": "http://hl7.org/fhir/sid/us-npi", "value": "1234567893"},
        },
        "organization": {"reference": "Organization/org-1"},
        "specialty": [{"coding": [{"system": "http://nucc.org/provider-taxonomy", "code": "207Q00000X"}]}],
        "location": [{"reference": "Location/loc-1"}],
        "healthcareService": [{"reference": "HealthcareService/hs-placeholder-1"}],
    }
    role_model, parsed_role = directory.parse_fhir_resource(bcbs_idaho.SOURCE_ID, role_by_field)
    assert role_model is directory.ProviderDirectoryPractitionerRole
    assert parsed_role["network_refs"] == ["Organization/net-fep"]
    assert parsed_role["accepting_patients"] == [{"code": "newpt"}]


def test_bcbs_idaho_placeholder_healthcare_service_compact_v2():
    """Parse HAPI resource-placeholder HealthcareService rows cleanly into compact-v2."""
    placeholder_service_by_field = {
        "resourceType": "HealthcareService",
        "id": "hs-placeholder-1",
        "meta": {"versionId": "1", "lastUpdated": "2026-01-01T00:00:00Z"},
        "extension": [
            {
                "url": "http://hapifhir.io/fhir/StructureDefinition/resource-placeholder",
                "valueBoolean": True,
            }
        ],
        "identifier": [{"system": "https://example.org/provider-entityid", "value": "E100"}],
    }
    service_model, parsed_service = directory.parse_fhir_resource(bcbs_idaho.SOURCE_ID, placeholder_service_by_field)
    assert service_model is directory.ProviderDirectoryHealthcareService
    dataset_rows = directory._endpoint_dataset_resource_rows(
        service_model,
        [parsed_service],
        dataset_id="pdds_bcbs_idaho_test",
        resource_hash_contract=directory.DEFAULT_RESOURCE_HASH_CONTRACT,
    )
    prepared_batch = compact_v2.prepare_v2_batch_rows("pdds_bcbs_idaho_test", dataset_rows)
    assert len(prepared_batch.row_metas) == 1
