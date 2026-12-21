# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""American Health Advantage acquisition and native Plan-Net membership."""

import dataclasses
import datetime as dt
import importlib
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_american_health_advantage as ahp
from process import provider_directory_generic_source_storage as source_storage
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest

directory = importlib.import_module("process.provider_directory_fhir")


@pytest.fixture
def source():
    matching_seeds = [
        row for row in directory.source_selection.configured_seed_rows() if row["api_base"] == ahp.API_BASE
    ]
    assert len(matching_seeds) == 1
    seed = matching_seeds[0]
    return directory._source_row_from_seed(seed)


def test_one_runnable_public_source_for_all_six_populated_collections(source):
    matching_entries = [
        row for row in provider_directory_source_catalog()["items"] if row["canonical_base"] == ahp.API_BASE
    ]
    assert len(matching_entries) == 1
    entry = matching_entries[0]
    matching_manifests = [row for row in load_manifest()["entries"] if row["entry_id"] == ahp.ENTRY_ID]
    assert len(matching_manifests) == 1
    manifest = matching_manifests[0]
    assert entry["entry_id"] == ahp.ENTRY_ID
    assert entry["source_ids"] == [source["source_id"]] == [ahp.SOURCE_ID]
    assert entry["runnable"] and entry["profile_enabled"]
    assert entry["resources"] == manifest["resources"] == list(ahp.RESOURCES)
    assert manifest["resource_profile"] == "A6"
    assert ahp.SOURCE_ID in directory._configured_catalog_protected_source_ids({})
    assert source["auth_type"] == "none" and not source["requires_registration"]
    assert directory._expected_nonempty_resource_types(source) == set(ahp.RESOURCES)
    directory._assert_resource_acquisition_allowed(source, entry["resources"])


def test_workbook_record_with_same_base_cannot_duplicate_public_import(source):
    workbook_dict = dict(
        source,
        source_id="pdfhir_000000000000000000000000",
        seed_source="example-workbook",
        plan_name="Example plan",
        auth_type="OAuth2 Client Credentials",
        last_validated_status="valid_non_fhir",
        metadata_json={},
    )
    rows = directory._dedupe_source_rows([workbook_dict, source])
    assert directory._scope_source_rows(rows, [ahp.SOURCE_ID]) == [source]
    for valid_ids in (None, {source["source_id"], workbook_dict["source_id"]}):
        selected, metrics = directory._select_resource_import_sources(
            rows, valid_source_ids=valid_ids, open_only=True, include_auth_required=False
        )
        assert selected == [source]
        assert metrics["source_import_skipped_blocked_source_shared_backend_unverified"] == 1


def test_acquisition_preserves_opaque_cursors_and_reconciles_source_totals(source):
    policy = directory.source_selection
    assert policy.requires_verified_session(directory, source)
    assert policy.uses_census_retry_policy(directory, source)
    checkpoint = directory._pagination_checkpoint_context(
        source, [ahp.SOURCE_ID], run_id="example-run", retry_of_run_id=None
    )
    assert directory._is_caresource_opaque_cursor_census(source, dataclasses.replace(checkpoint, dataset_id="example"))
    assert policy.full_refresh_page_counts(directory)[ahp.API_BASE] == 500
    timeouts = policy.resource_timeout_mins(directory)
    for resource in ahp.RESOURCES:
        assert timeouts[ahp.API_BASE, resource] == 60
        start = urlsplit(directory._resource_start_url(source, resource, page_count=1000))
        assert start._replace(query="").geturl() == f"{ahp.API_BASE}/{resource}"
        assert parse_qs(start.query) == {"_count": ["500"], "_total": ["accurate"]}

    current = f"{ahp.API_BASE}/Location?_count=500&_total=accurate"
    following = f"{ahp.API_BASE}/Location?_count=500&_profile=urn%3Aexample&ct=example%2Bc%2F%3D"
    assert directory._resolved_fhir_next_url(source, current, following) == following
    for invalid in (
        following.replace("/Location?", "/Practitioner?"),
        following.replace(ahp.API_BASE, "https://other.example"),
    ):
        with pytest.raises(ValueError, match="untrusted_pagination_link"):
            directory._resolved_fhir_next_url(source, current, invalid)


def test_named_storage_accepts_public_a6_scope():
    storage_dict = {"catalog_schema": "catalog", "storage_schema": "source_candidate"}
    binding_dict = {
        "contract": source_storage.NAMED_ISOLATED_CONTRACT,
        "identity": {
            "metadata": {
                "source_ids": [ahp.SOURCE_ID],
                "selected_resources": list(ahp.RESOURCES),
                "source_release": None,
            }
        },
        "storage": storage_dict,
        "phase": "loading",
        "auxiliary": None,
        "admission": None,
    }
    source_storage._validate_isolated_binding_storage(binding_dict, storage_dict)


def _parsed(resource_type, resource_id, **fields):
    collection = f"{ahp.API_BASE}/{resource_type}"
    url = f"{collection}/{resource_id}"
    acquisition = directory.FHIRAcquisitionContext(
        self_url=url,
        fetch_url=f"{collection}?_count=500&_total=accurate",
        fetch_mode="rest_bundle",
        semantic_projection_as_of=dt.datetime(2026, 12, 21, tzinfo=dt.timezone.utc),
    )
    payload = {"resourceType": resource_type, "id": resource_id, **fields}
    _, parsed = directory.parse_fhir_resource(ahp.SOURCE_ID, payload, resource_url=url, acquisition=acquisition)
    return parsed


def test_native_network_references_keep_medical_and_pharmacy_membership_separate():
    medical_dict = {"reference": "Organization/medical-state"}
    pharmacy_dict = {"reference": "Organization/pharmacy"}
    identifiers = [{"system": "https://example.org/plan", "value": "shared-plan-number"}]
    plan = _parsed("InsurancePlan", "medical", identifier=identifiers, network=[medical_dict])
    rx_plan = _parsed("InsurancePlan", "pharmacy", identifier=identifiers)
    role = _parsed(
        "PractitionerRole",
        "role",
        practitioner={"reference": "Practitioner/example"},
        extension=[
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": medical_dict,
            }
        ],
    )
    affiliation = _parsed(
        "OrganizationAffiliation",
        "affiliation",
        participatingOrganization={"reference": "Organization/example"},
        network=[pharmacy_dict],
    )
    assert role["practitioner_ref"] == "Practitioner/example"
    assert role["network_refs"] == plan["network_refs"] == ["Organization/medical-state"]
    assert affiliation["participating_organization_ref"] == "Organization/example"
    assert affiliation["network_refs"] == ["Organization/pharmacy"]
    assert rx_plan["network_refs"] == []
