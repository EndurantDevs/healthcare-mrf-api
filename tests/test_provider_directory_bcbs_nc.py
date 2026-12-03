# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross NC public FHIR directory scope, paging and gateway HTTP 206 handling."""

from __future__ import annotations

import asyncio
import dataclasses
import importlib
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_bcbs_nc as bcbs_nc
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest
from tests.test_process_provider_directory_fhir_unit import (
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
)

directory = importlib.import_module("process.provider_directory_fhir")
source_storage = importlib.import_module("process.provider_directory_generic_source_storage")
BASE = bcbs_nc.API_BASE
EXPECTED_SOURCE_ID = "pdfhir_c8ddf7fb760b7e5b87e592c3"
EXPECTED_RESOURCES = [
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
]


@pytest.fixture
def carrier_seed():
    return next(row for row in directory.source_selection.configured_seed_rows() if row["api_base"] == BASE)


@pytest.fixture
def carrier_source(carrier_seed):
    return directory._source_row_from_seed(carrier_seed)


def test_carrier_seed_and_catalog_match_m5_profile(carrier_seed, carrier_source):
    entry = next(
        row for row in provider_directory_source_catalog()["items"] if row["entry_id"] == "bcbs-north-carolina"
    )
    assert entry["source_ids"] == [carrier_source["source_id"]] == [EXPECTED_SOURCE_ID]
    assert entry["canonical_base"] == carrier_source["canonical_api_base"] == BASE
    assert entry["resource_profile"] == "M5"
    assert entry["resources"] == EXPECTED_RESOURCES
    assert entry["runnable"] and entry["profile_enabled"]
    assert carrier_source["auth_type"] == "none" and not carrier_source["requires_registration"]
    assert directory._source_seed_override(carrier_seed) is None
    assert carrier_source["plan_name"] is None
    assert not directory._is_manual_only_source(carrier_source)
    directory._assert_resource_acquisition_allowed(carrier_source, entry["resources"])
    assert (
        next(row for row in load_manifest()["entries"] if row["entry_id"] == "bcbs-north-carolina")["resources"]
        == EXPECTED_RESOURCES
    )


def test_carrier_start_urls_omit_total_accurate_and_cap_pages_at_100(carrier_source):
    assert directory._source_request_interval_seconds(carrier_source) == 0.1
    assert directory._expected_nonempty_resource_types(carrier_source) == set(EXPECTED_RESOURCES)
    for resource in EXPECTED_RESOURCES:
        url = directory._resource_start_url(carrier_source, resource, page_count=1000)
        assert urlsplit(url).path.endswith("/" + resource)
        assert parse_qs(urlsplit(url).query) == {"_count": ["100"]}
    assert directory._source_resource_fetch_order(carrier_source, list(EXPECTED_RESOURCES)) == [
        "PractitionerRole",
        "Location",
        "Practitioner",
        "OrganizationAffiliation",
        "Organization",
    ]


def test_issued_gateway_cursor_checkpoint_and_next_link_validation(carrier_source):
    source_ids = [carrier_source["source_id"]]
    root = directory._pagination_checkpoint_context(
        carrier_source, source_ids, run_id="example-root", retry_of_run_id=None, allow_retained_pagination_reset=False
    )
    retry = directory._pagination_checkpoint_context(
        carrier_source,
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
    following = f"{BASE}?_getpages=route3&_pageId=synthetic-token-123&_pretty=true&_bundletype=searchset"
    assert directory._resolved_fhir_next_url(carrier_source, f"{BASE}/Location?_count=100", following) == following
    assert directory._has_fhir_continuation_query(following) is True


@pytest.mark.parametrize(
    ("checkpointing", "lineage_verified", "expected"), [(True, True, 5), (False, True, 1), (True, False, 1)]
)
def test_five_resource_chains_require_a_bound_checkpoint(
    monkeypatch, carrier_source, checkpointing, lineage_verified, expected
):
    checkpoint = directory._pagination_checkpoint_context(
        carrier_source, [carrier_source["source_id"]], run_id="example-root", retry_of_run_id=None
    )
    assert checkpoint is not None
    carrier_source.update(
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
        resource_types=tuple(EXPECTED_RESOURCES), requested_concurrency=8, checkpointing_enabled=checkpointing
    )
    with _source_http_test_session():
        assert directory._effective_resource_scan_concurrency(carrier_source, options) == expected


def test_populated_gateway_http_206_is_accepted_and_empty_206_is_rejected(monkeypatch, carrier_source):
    populated_bundle_by_field = {
        "resourceType": "Bundle",
        "id": "route3",
        "type": "searchset",
        "total": 2,
        "entry": [{"resource": {"resourceType": "Location", "id": "S-1", "name": "Synthetic Clinic"}}],
    }
    empty_bundle_by_field = {"resourceType": "Bundle", "id": "route2", "type": "searchset", "total": 0}
    responses = [
        (206, populated_bundle_by_field, None, 12),
        (206, empty_bundle_by_field, None, 9),
        (206, {"resourceType": "OperationOutcome", "issue": []}, None, 7),
    ]
    recorded_timeouts = []

    async def fake_fetch_json(_url, *, timeout):
        recorded_timeouts.append(timeout)
        return responses.pop(0)

    monkeypatch.setattr(directory, "_fetch_json", fake_fetch_json)

    first = asyncio.run(directory._fetch_source_json_unpaced(carrier_source, f"{BASE}/Location?_count=100", timeout=15))
    second = asyncio.run(
        directory._fetch_source_json_unpaced(carrier_source, f"{BASE}/Location?_count=100", timeout=15)
    )
    third = asyncio.run(directory._fetch_source_json_unpaced(carrier_source, f"{BASE}/Location?_count=100", timeout=15))

    assert recorded_timeouts == [15, 15, 15]
    assert first == (200, populated_bundle_by_field, None, 12)
    assert second == (206, empty_bundle_by_field, None, 9)
    assert third[0] == 206


def test_http_206_normalization_stays_scoped_to_bcbs_nc(carrier_source):
    populated_bundle_by_field = {
        "resourceType": "Bundle",
        "type": "searchset",
        "total": 1,
        "entry": [{"resource": {"resourceType": "Location", "id": "loc-1"}}],
    }
    other_source_by_field = {"api_base": "https://example.test/fhir", "canonical_api_base": "https://example.test/fhir"}
    raw = (206, populated_bundle_by_field, None, 5)
    assert bcbs_nc.normalized_fetch_result(directory, other_source_by_field, raw) == raw
    assert bcbs_nc.normalized_fetch_result(directory, carrier_source, (206, populated_bundle_by_field, "err", 5)) == (
        206,
        populated_bundle_by_field,
        "err",
        5,
    )


def test_named_storage_accepts_bcbs_nc_m5_scope(carrier_source):
    named_candidate_by_field = {
        "contract": source_storage.NAMED_COMPACT_CONTRACT,
        "payload_format": "provider-directory-compact-v2",
        "identity": {
            "metadata": {
                "source_ids": [carrier_source["source_id"]],
                "selected_resources": list(EXPECTED_RESOURCES),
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
    source_storage._validate_isolated_binding_storage(named_candidate_by_field, named_candidate_by_field["storage"])
