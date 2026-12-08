# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Patrius Health public FHIR directory unit tests."""

from __future__ import annotations

import dataclasses
import datetime as dt
import importlib
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_patrius_health as patrius_health
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest
from tests.test_process_provider_directory_fhir_unit import (
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
)

directory = importlib.import_module("process.provider_directory_fhir")
source_storage = importlib.import_module("process.provider_directory_generic_source_storage")
BASE = patrius_health.API_BASE


@pytest.fixture
def patrius_health_seed():
    return next(row for row in directory.source_selection.configured_seed_rows() if row["api_base"] == BASE)


@pytest.fixture
def patrius_health_source(patrius_health_seed):
    return directory._source_row_from_seed(patrius_health_seed)


def test_seed_catalog_and_manifest_agree(patrius_health_seed, patrius_health_source):
    entry = next(
        row for row in provider_directory_source_catalog()["items"] if row["entry_id"] == patrius_health.ENTRY_ID
    )
    assert entry["source_ids"] == [patrius_health_source["source_id"]] == [patrius_health.SOURCE_ID]
    assert entry["canonical_base"] == patrius_health_source["canonical_api_base"] == BASE
    assert entry["runnable"] and entry["profile_enabled"]
    assert patrius_health_source["auth_type"] == "none" and not patrius_health_source["requires_registration"]
    assert directory._source_seed_override(patrius_health_seed) is None
    assert patrius_health_source["plan_name"] is None
    assert not directory._is_manual_only_source(patrius_health_source)
    assert patrius_health.is_source(directory, patrius_health_source)
    directory._assert_resource_acquisition_allowed(patrius_health_source, entry["resources"])
    manifest_entry = next(row for row in load_manifest()["entries"] if row["entry_id"] == patrius_health.ENTRY_ID)
    assert manifest_entry["resources"] == entry["resources"] == list(patrius_health.RESOURCES)
    assert manifest_entry["resource_profile"] == "R8"


def test_limits_expected_nonempty_and_start_urls(patrius_health_source):
    assert directory._source_request_interval_seconds(patrius_health_source) == patrius_health.REQUEST_INTERVAL_SECONDS
    assert directory._expected_nonempty_resource_types(patrius_health_source) == set(
        patrius_health.EXPECTED_NONEMPTY_RESOURCES
    )
    assert directory.source_selection.full_refresh_page_counts(directory)[BASE] == patrius_health.PAGE_COUNT
    timeout_mins = directory.source_selection.resource_timeout_mins(directory)
    for resource in patrius_health.RESOURCES:
        assert timeout_mins[(BASE, resource)] == patrius_health.REQUEST_TIMEOUT_SECONDS
        url = directory._resource_start_url(patrius_health_source, resource, page_count=1000)
        assert urlsplit(url).path.endswith("/" + resource)
        assert parse_qs(urlsplit(url).query) == {"_count": [str(patrius_health.PAGE_COUNT)], "_total": ["accurate"]}
    assert directory._source_resource_fetch_order(patrius_health_source, list(directory.DEFAULT_RESOURCES)) == list(
        patrius_health.RESOURCE_FETCH_ORDER
    )


def test_checkpoint_opaque_cursor_census_and_same_collection_continuations(patrius_health_source):
    source_ids = [patrius_health_source["source_id"]]
    root = directory._pagination_checkpoint_context(
        patrius_health_source,
        source_ids,
        run_id="example-root",
        retry_of_run_id=None,
        allow_retained_pagination_reset=False,
    )
    retry = directory._pagination_checkpoint_context(
        patrius_health_source,
        source_ids,
        run_id="example-retry",
        retry_of_run_id="example-root",
        pagination_root_run_id="example-root",
        allow_retained_pagination_reset=False,
    )
    assert root is not None and retry is not None
    assert root.canonical_api_base == retry.canonical_api_base == BASE
    assert root.source_ids == retry.source_ids == tuple(source_ids)
    assert root.source_scope_hash == retry.source_scope_hash
    assert retry.acquisition_root_run_id == root.owner_run_id == "example-root"
    assert directory._is_caresource_opaque_cursor_census(
        patrius_health_source, dataclasses.replace(root, dataset_id="pdds_example")
    )
    assert directory.source_selection.uses_census_retry_policy(directory, patrius_health_source)
    assert directory.source_selection.requires_verified_session(directory, patrius_health_source)

    profile_next = (
        f"{BASE}/Organization?_count=500&_tag=PATRIUS&_profile=http%3A%2F%2Fhl7.org%2Ffhir%2Fus%2Fdavinci-pdex-plan-net"
        "%2FStructureDefinition%2Fplannet-Organization&ct=synthetic%2Bcursor%3D%3D"
    )
    ct_only_next = f"{BASE}/Organization?_count=500&_tag=PATRIUS&ct=next%2Bcursor%3D"
    assert (
        directory._resolved_fhir_next_url(patrius_health_source, f"{BASE}/Organization?_count=500", profile_next)
        == profile_next
    )
    assert directory._resolved_fhir_next_url(patrius_health_source, profile_next, ct_only_next) == ct_only_next

    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        directory._resolved_fhir_next_url(
            patrius_health_source,
            f"{BASE}/Organization?_count=500",
            f"{BASE}/PractitionerRole?_count=500&ct=cross-collection",
        )
    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        directory._resolved_fhir_next_url(
            patrius_health_source,
            f"{BASE}/Organization?_count=500",
            "https://other.example/v1/api/provider-directory/Organization?_count=500&ct=bad-host",
        )


@pytest.mark.parametrize(
    ("checkpointing", "lineage_verified", "expected"), [(True, True, 4), (False, True, 1), (True, False, 1)]
)
def test_scan_concurrency_capped_to_four_and_requires_bound_checkpoint(
    monkeypatch, patrius_health_source, checkpointing, lineage_verified, expected
):
    checkpoint = directory._pagination_checkpoint_context(
        patrius_health_source, [patrius_health_source["source_id"]], run_id="example-root", retry_of_run_id=None
    )
    assert checkpoint is not None
    patrius_health_source.update(
        _endpoint_id="example-endpoint",
        _endpoint_dataset_id="example-dataset",
        _pagination_checkpoint_context=dataclasses.replace(
            checkpoint,
            endpoint_id="example-endpoint",
            dataset_id="example-dataset",
            lineage_verified=lineage_verified,
        ),
    )
    _patch_resource_scan_storage(monkeypatch, True)
    options = _resource_concurrency_options(
        resource_types=tuple(directory.DEFAULT_RESOURCES), requested_concurrency=8, checkpointing_enabled=checkpointing
    )
    with _source_http_test_session():
        assert directory._effective_resource_scan_concurrency(patrius_health_source, options) == expected


def test_parse_native_practitioner_role():
    """Verify native Plan-Net PractitionerRole network, location, service, and specialty parsing."""
    as_of = dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc)
    raw_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "example-role-1",
        "extension": [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": "Organization/example-net"},
            }
        ],
        "active": True,
        "practitioner": {"reference": "Practitioner/example-prac-1"},
        "specialty": [
            {
                "coding": [
                    {
                        "system": "http://nucc.org/provider-taxonomy",
                        "code": "207Q00000X",
                        "display": "Family Medicine",
                    }
                ]
            }
        ],
        "location": [{"reference": "Location/example-loc-1"}],
        "healthcareService": [{"reference": "HealthcareService/example-hs-1"}],
    }
    role_url = f"{BASE}/PractitionerRole/example-role-1"
    role_acq = directory.FHIRAcquisitionContext(
        self_url=role_url,
        fetch_url=f"{BASE}/PractitionerRole?_count=500&_total=accurate",
        fetch_mode="rest_bundle",
        semantic_projection_as_of=as_of,
    )
    parsed_role_tuple = directory.parse_fhir_resource(
        patrius_health.SOURCE_ID, raw_role_by_field, resource_url=role_url, acquisition=role_acq
    )
    assert parsed_role_tuple is not None
    role_model, parsed_role = parsed_role_tuple
    assert role_model is directory.ProviderDirectoryPractitionerRole
    assert parsed_role["practitioner_ref"] == "Practitioner/example-prac-1"
    assert parsed_role["network_refs"] == ["Organization/example-net"]
    assert parsed_role["location_refs"] == ["Location/example-loc-1"]
    assert parsed_role["healthcare_service_refs"] == ["HealthcareService/example-hs-1"]
    assert parsed_role["specialty_codes"][0]["code"] == "207Q00000X"


def test_compact_v2_nul_stripping_preserves_patrius_health_resource_parsing():
    """Verify compact-v2 preparation strips embedded NUL bytes while preserving parsed fields."""
    compact_v2 = importlib.import_module("process.provider_directory_compact_v2")
    raw_org_by_field = {
        "resourceType": "Organization",
        "id": "example-org-1",
        "identifier": [{"system": "http://hl7.org/fhir/sid/us-npi", "value": "1234567893"}],
        "active": True,
        "type": [
            {
                "coding": [
                    {
                        "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS",
                        "code": "fac",
                    }
                ]
            }
        ],
        "name": "Example Clinic\x00AL",
    }
    org_url = f"{BASE}/Organization/example-org-1"
    org_acq = directory.FHIRAcquisitionContext(
        self_url=org_url,
        fetch_url=f"{BASE}/Organization?_count=500&_total=accurate",
        fetch_mode="rest_bundle",
        semantic_projection_as_of=dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc),
    )
    parsed_org_tuple = directory.parse_fhir_resource(
        patrius_health.SOURCE_ID, raw_org_by_field, resource_url=org_url, acquisition=org_acq
    )
    assert parsed_org_tuple is not None
    org_model, parsed_org = parsed_org_tuple
    assert org_model is directory.ProviderDirectoryOrganization
    assert parsed_org["npi"] == 1234567893
    dataset_rows = directory._endpoint_dataset_resource_rows(
        org_model,
        [parsed_org],
        dataset_id="pdds_example",
        resource_hash_contract=directory.DEFAULT_RESOURCE_HASH_CONTRACT,
    )
    prepared = compact_v2.prepare_v2_batch_rows("pdds_example", dataset_rows)
    assert len(prepared.row_metas) == 1
    assert len(prepared.body_by_hash) == 1
    assert "\x00" not in next(iter(prepared.body_by_hash.values()))
    assert "\x00" not in dataset_rows[0]["payload_json"]["name"]


def test_named_storage_accepts_patrius_health_r8_scope(patrius_health_source):
    candidate_by_field = {
        "contract": source_storage.NAMED_ISOLATED_CONTRACT,
        "identity": {
            "metadata": {
                "source_ids": [patrius_health_source["source_id"]],
                "selected_resources": list(directory.DEFAULT_RESOURCES),
                "source_release": None,
            }
        },
        "storage": {
            "catalog_schema": "catalog",
            "storage_schema": "source_candidate",
        },
        "phase": "loading",
        "auxiliary": None,
        "admission": None,
    }
    source_storage._validate_isolated_binding_storage(candidate_by_field, candidate_by_field["storage"])
