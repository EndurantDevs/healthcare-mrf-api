# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross and Blue Shield of Louisiana public FHIR directory scope, paging, and transport."""

from __future__ import annotations

import asyncio
import dataclasses
import importlib
import json
from datetime import date
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_bcbs_la as bcbs_la
from process.network_fhir_typed_contract import uses_primary_organization_affiliation
from process.network_fhir_typed_source import _raw_projection
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest
from tests.test_process_provider_directory_fhir_unit import (
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
)

directory = importlib.import_module("process.provider_directory_fhir")
source_storage = importlib.import_module("process.provider_directory_generic_source_storage")
BASE = bcbs_la.API_BASE
EXPECTED_SOURCE_ID = bcbs_la.SOURCE_ID
EXPECTED_RESOURCES = list(bcbs_la.RESOURCES)


@pytest.fixture
def carrier_seed():
    return next(row for row in directory.source_selection.configured_seed_rows() if row["api_base"] == BASE)


@pytest.fixture
def carrier_source(carrier_seed):
    return directory._source_row_from_seed(carrier_seed)


def test_carrier_seed_and_catalog_match_a6_profile(carrier_seed, carrier_source):
    entry = next(row for row in provider_directory_source_catalog()["items"] if row["entry_id"] == "bcbs-louisiana")
    assert entry["source_ids"] == [carrier_source["source_id"]] == [EXPECTED_SOURCE_ID]
    assert entry["canonical_base"] == carrier_source["canonical_api_base"] == BASE
    assert entry["resource_profile"] == "A6"
    assert entry["resources"] == EXPECTED_RESOURCES
    assert entry["runnable"] and entry["profile_enabled"]
    assert carrier_source["auth_type"] == "none" and not carrier_source["requires_registration"]
    assert directory._source_seed_override(carrier_seed) is None
    assert carrier_source["plan_name"] is None
    assert not directory._is_manual_only_source(carrier_source)
    directory._assert_resource_acquisition_allowed(carrier_source, entry["resources"])
    assert (
        next(row for row in load_manifest()["entries"] if row["entry_id"] == "bcbs-louisiana")["resources"]
        == EXPECTED_RESOURCES
    )


def test_carrier_start_urls_and_full_refresh_page_counts(carrier_source):
    assert directory._source_request_interval_seconds(carrier_source) == 0.1
    assert directory._expected_nonempty_resource_types(carrier_source) == set(EXPECTED_RESOURCES)
    assert directory.source_selection.full_refresh_page_counts(directory)[BASE] == 1000
    for resource in EXPECTED_RESOURCES:
        url = directory._resource_start_url(carrier_source, resource, page_count=1000)
        assert urlsplit(url).path.endswith("/" + resource)
        assert parse_qs(urlsplit(url).query) == {"_count": ["1000"]}
        assert directory.source_selection.resource_timeout_mins(directory)[(BASE, resource)] == 60
    assert directory._source_resource_fetch_order(carrier_source, list(EXPECTED_RESOURCES)) == [
        "Location",
        "PractitionerRole",
        "Practitioner",
        "OrganizationAffiliation",
        "Organization",
        "InsurancePlan",
    ]


def test_issued_ct_cursor_checkpoint_and_next_link_validation(carrier_source):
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
    following = f"{BASE}/Location?_count=1000&ct=synthetic-token-123%3D%3D"
    assert directory._resolved_fhir_next_url(carrier_source, f"{BASE}/Location?_count=1000", following) == following
    assert directory._has_fhir_continuation_query(following) is True


@pytest.mark.parametrize(
    ("checkpointing", "lineage_verified", "expected"), [(True, True, 6), (False, True, 1), (True, False, 1)]
)
def test_six_resource_chains_require_a_bound_checkpoint(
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


def test_browser_user_agent_header_sent_for_session_and_fallback_fetches(monkeypatch, carrier_source):
    calls: list[dict[str, object]] = []

    async def fake_session_fetch(session, url, *, timeout, allow_redirects, extra_headers, allow_gzip):
        calls.append(
            {
                "mode": "session",
                "url": url,
                "timeout": timeout,
                "allow_redirects": allow_redirects,
                "extra_headers": extra_headers,
                "allow_gzip": allow_gzip,
            }
        )
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": []}, None, 11

    async def fake_options_fetch(url, *, timeout, extra_headers=None, allow_gzip=False, **_kwargs):
        calls.append(
            {
                "mode": "options",
                "url": url,
                "timeout": timeout,
                "extra_headers": extra_headers,
                "allow_gzip": allow_gzip,
            }
        )
        return 200, {"resourceType": "CapabilityStatement", "fhirVersion": "4.0.1"}, None, 14

    monkeypatch.setattr(directory, "_fetch_json_with_source_session", fake_session_fetch)
    monkeypatch.setattr(directory, "_fetch_json_with_options", fake_options_fetch)

    fallback = asyncio.run(directory._fetch_source_json_unpaced(carrier_source, f"{BASE}/metadata", timeout=20))
    with _source_http_test_session():
        session_result = asyncio.run(
            directory._fetch_source_json_unpaced(carrier_source, f"{BASE}/Practitioner?_count=1000", timeout=25)
        )

    assert fallback[0] == 200 and session_result[0] == 200
    assert calls == [
        {
            "mode": "options",
            "url": f"{BASE}/metadata",
            "timeout": 20,
            "extra_headers": {"User-Agent": bcbs_la.BROWSER_USER_AGENT},
            "allow_gzip": True,
        },
        {
            "mode": "session",
            "url": f"{BASE}/Practitioner?_count=1000",
            "timeout": 25,
            "allow_redirects": True,
            "extra_headers": {"User-Agent": bcbs_la.BROWSER_USER_AGENT},
            "allow_gzip": True,
        },
    ]


def test_source_matching_stays_scoped_to_bcbs_la(carrier_source):
    assert bcbs_la.is_source(directory, carrier_source)
    other_source_by_field = {"api_base": "https://example.test/fhir", "canonical_api_base": "https://example.test/fhir"}
    assert not bcbs_la.is_source(directory, other_source_by_field)


def test_bcbs_la_typed_affiliation_primary_organization_fallback():
    assert uses_primary_organization_affiliation(EXPECTED_SOURCE_ID)
    assert not uses_primary_organization_affiliation("pdfhir_other")
    affiliation_by_field = {
        "resource_type": "OrganizationAffiliation",
        "resource_id": "aff-1",
        "payload_hash": "a" * 64,
        "payload_json": json.dumps(
            {
                "active": None,
                "organization_ref": "Organization/fac-1",
                "participating_organization_ref": None,
                "network_refs": ["Organization/NET-1"],
                "location_refs": ["Location/loc-1"],
            }
        ),
        "site_id": None,
    }
    strict_cells, strict_checks = _raw_projection(affiliation_by_field, BASE, date(2026, 12, 3))
    fallback_cells, fallback_checks = _raw_projection(
        affiliation_by_field, BASE, date(2026, 12, 3), use_primary_org_fallback=True
    )
    assert strict_cells[5] is None and strict_checks[3] is None
    assert fallback_cells[5] == "Organization/fac-1" and fallback_checks[3] == "fac-1"


def test_named_storage_accepts_bcbs_la_a6_scope(carrier_source):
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
