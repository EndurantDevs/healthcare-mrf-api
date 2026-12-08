# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Providence Health Plan PH TECH HAPI FHIR Provider Directory source."""

from __future__ import annotations

import dataclasses
import datetime as dt
import importlib
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_providence_health_plan as providence_health_plan
from process.network_fhir_typed_contract import uses_primary_organization_affiliation
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest
from tests.test_process_provider_directory_fhir_unit import (
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
)

directory = importlib.import_module("process.provider_directory_fhir")
source_storage = importlib.import_module("process.provider_directory_generic_source_storage")
BASE = providence_health_plan.API_BASE


@pytest.fixture
def providence_seed():
    return next(row for row in directory.source_selection.configured_seed_rows() if row["api_base"] == BASE)


@pytest.fixture
def providence_source(providence_seed):
    return directory._source_row_from_seed(providence_seed)


def test_seed_catalog_manifest_and_primary_org_affiliation_agree(providence_seed, providence_source):
    entry = next(
        row
        for row in provider_directory_source_catalog()["items"]
        if row["entry_id"] == providence_health_plan.ENTRY_ID
    )
    assert entry["source_ids"] == [providence_source["source_id"]] == [providence_health_plan.SOURCE_ID]
    assert entry["canonical_base"] == providence_source["canonical_api_base"] == BASE
    assert entry["runnable"] and entry["profile_enabled"]
    assert providence_source["auth_type"] == "none" and not providence_source["requires_registration"]
    assert directory._source_seed_override(providence_seed) is None
    assert providence_source["plan_name"] is None
    assert not directory._is_manual_only_source(providence_source)
    assert providence_health_plan.is_source(directory, providence_source)
    assert uses_primary_organization_affiliation(providence_health_plan.SOURCE_ID) is True
    directory._assert_resource_acquisition_allowed(providence_source, entry["resources"])
    manifest_entry = next(
        row for row in load_manifest()["entries"] if row["entry_id"] == providence_health_plan.ENTRY_ID
    )
    assert manifest_entry["resources"] == entry["resources"] == list(providence_health_plan.RESOURCES)
    assert manifest_entry["resource_profile"] == "R8"


def test_limits_expected_nonempty_and_start_urls(providence_source):
    assert (
        directory._source_request_interval_seconds(providence_source) == providence_health_plan.REQUEST_INTERVAL_SECONDS
    )
    assert directory._expected_nonempty_resource_types(providence_source) == set(
        providence_health_plan.EXPECTED_NONEMPTY_RESOURCES
    )
    assert directory.source_selection.full_refresh_page_counts(directory)[BASE] == providence_health_plan.PAGE_COUNT
    timeout_mins = directory.source_selection.resource_timeout_mins(directory)
    for resource in providence_health_plan.RESOURCES:
        assert timeout_mins[(BASE, resource)] == providence_health_plan.REQUEST_TIMEOUT_SECONDS
        url = directory._resource_start_url(providence_source, resource, page_count=1000)
        assert urlsplit(url).path.endswith("/" + resource)
        assert parse_qs(urlsplit(url).query) == {"_count": [str(providence_health_plan.PAGE_COUNT)]}
    assert directory._source_resource_fetch_order(providence_source, list(directory.DEFAULT_RESOURCES)) == list(
        providence_health_plan.RESOURCE_FETCH_ORDER
    )


def test_root_path_getpages_continuation_and_expired_410_restart(providence_source):
    page_one = f"{BASE}/PractitionerRole?_count=1000"
    page_two = (
        f"{BASE}?_getpages=synthetic-search-handle&_getpagesoffset=1000&_count=1000&_pretty=true&_bundletype=searchset"
    )
    page_three = (
        f"{BASE}?_getpages=synthetic-search-handle&_getpagesoffset=2000&_count=1000&_pretty=true&_bundletype=searchset"
    )
    assert (
        directory._resolved_fhir_next_url(
            providence_source, page_one, page_two, resource_type="PractitionerRole", page_entry_count=1000
        )
        == page_two
    )
    assert (
        directory._resolved_fhir_next_url(
            providence_source, page_two, page_three, resource_type="PractitionerRole", page_entry_count=1000
        )
        == page_three
    )
    assert directory._is_url_within_api_base(page_two, BASE) is True
    assert directory._has_fhir_continuation_query(page_two) is True
    assert (
        directory.source_selection.fhir_census_pagination_url_allowed(
            api_base=BASE,
            resource_types=providence_health_plan.RESOURCES,
            next_url=page_two,
        )
        is True
    )
    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        directory._resolved_fhir_next_url(
            providence_source,
            page_one,
            "https://untrusted.example.com/php/provider/v1/fhir?_getpages=synthetic&_getpagesoffset=1000",
            resource_type="PractitionerRole",
            page_entry_count=1000,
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


@pytest.mark.parametrize(
    ("checkpointing", "lineage_verified", "expected"), [(True, True, 4), (False, True, 1), (True, False, 1)]
)
def test_scan_concurrency_capped_to_four_and_requires_bound_checkpoint(
    monkeypatch, providence_source, checkpointing, lineage_verified, expected
):
    checkpoint = directory._pagination_checkpoint_context(
        providence_source, [providence_source["source_id"]], run_id="example-root", retry_of_run_id=None
    )
    assert checkpoint is not None
    providence_source.update(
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
        assert directory._effective_resource_scan_concurrency(providence_source, options) == expected


def test_parse_native_practitioner_role():
    """Verify native Plan-Net PractitionerRole network, location, and specialty parsing."""
    as_of = dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc)
    raw_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "example-role-1",
        "extension": [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": "Organization/MCAR"},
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
    }
    role_url = f"{BASE}/PractitionerRole/example-role-1"
    role_acq = directory.FHIRAcquisitionContext(
        self_url=role_url,
        fetch_url=f"{BASE}/PractitionerRole?_count=1000",
        fetch_mode="rest_bundle",
        semantic_projection_as_of=as_of,
    )
    parsed_role_tuple = directory.parse_fhir_resource(
        providence_health_plan.SOURCE_ID, raw_role_by_field, resource_url=role_url, acquisition=role_acq
    )
    assert parsed_role_tuple is not None
    role_model, parsed_role = parsed_role_tuple
    assert role_model is directory.ProviderDirectoryPractitionerRole
    assert parsed_role["practitioner_ref"] == "Practitioner/example-prac-1"
    assert parsed_role["network_refs"] == ["Organization/MCAR"]
    assert parsed_role["location_refs"] == ["Location/example-loc-1"]
    assert parsed_role["specialty_codes"][0]["code"] == "207Q00000X"


def test_parse_native_organization_affiliation():
    """Verify native Plan-Net OrganizationAffiliation primary-organization and network parsing."""
    as_of = dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc)
    raw_oa_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": "example-oa-1",
        "active": True,
        "organization": {"reference": "Organization/example-org-1", "type": "Organization"},
        "network": [{"reference": "Organization/OHP", "type": "Organization"}],
        "location": [{"reference": "Location/example-loc-1"}],
    }
    oa_url = f"{BASE}/OrganizationAffiliation/example-oa-1"
    oa_acq = directory.FHIRAcquisitionContext(
        self_url=oa_url,
        fetch_url=f"{BASE}/OrganizationAffiliation?_count=1000",
        fetch_mode="rest_bundle",
        semantic_projection_as_of=as_of,
    )
    parsed_oa_tuple = directory.parse_fhir_resource(
        providence_health_plan.SOURCE_ID, raw_oa_by_field, resource_url=oa_url, acquisition=oa_acq
    )
    assert parsed_oa_tuple is not None
    oa_model, parsed_oa = parsed_oa_tuple
    assert oa_model is directory.ProviderDirectoryOrganizationAffiliation
    assert parsed_oa["organization_ref"] == "Organization/example-org-1"
    assert parsed_oa["network_refs"] == ["Organization/OHP"]


def test_named_storage_accepts_providence_health_plan_r8_scope(providence_source):
    candidate_by_field = {
        "contract": source_storage.NAMED_ISOLATED_CONTRACT,
        "identity": {
            "metadata": {
                "source_ids": [providence_source["source_id"]],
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
