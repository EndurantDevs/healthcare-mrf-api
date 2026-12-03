# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross Blue Shield of Massachusetts public FHIR scope, cursor rewrite, and HTTP 424 handling."""

from __future__ import annotations

import asyncio
import dataclasses
import importlib
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_bcbs_ma as bcbs_ma
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_generic_source_completion as completion
from process.network_fhir_typed_contract import uses_primary_organization_affiliation
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest
from tests.test_process_provider_directory_fhir_unit import (
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
)

directory = importlib.import_module("process.provider_directory_fhir")
source_storage = importlib.import_module("process.provider_directory_generic_source_storage")
BASE = bcbs_ma.API_BASE
EXPECTED_SOURCE_ID = bcbs_ma.SOURCE_ID
EXPECTED_RESOURCES = list(bcbs_ma.RESOURCES)


@pytest.fixture
def carrier_seed():
    return next(row for row in directory.source_selection.configured_seed_rows() if row["api_base"] == BASE)


@pytest.fixture
def carrier_source(carrier_seed):
    return directory._source_row_from_seed(carrier_seed)


def test_carrier_seed_and_catalog_match_m5_profile(carrier_seed, carrier_source):
    entry = next(row for row in provider_directory_source_catalog()["items"] if row["entry_id"] == "bcbs-massachusetts")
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
        next(row for row in load_manifest()["entries"] if row["entry_id"] == "bcbs-massachusetts")["resources"]
        == EXPECTED_RESOURCES
    )
    assert uses_primary_organization_affiliation(EXPECTED_SOURCE_ID) is True


def test_carrier_start_urls_cap_pages_at_50_and_probe_practitioner(carrier_source):
    assert directory._source_request_interval_seconds(carrier_source) == 0.0
    assert directory._source_resource_scan_concurrency(carrier_source) == 5
    assert directory.source_selection.declared_probe_target(directory, carrier_source) == ("Practitioner", BASE)
    assert directory._expected_nonempty_resource_types(carrier_source) == set(EXPECTED_RESOURCES)
    for resource in EXPECTED_RESOURCES:
        url = directory._resource_start_url(carrier_source, resource, page_count=1000)
        assert urlsplit(url).path.endswith("/" + resource)
        assert parse_qs(urlsplit(url).query) == {"_count": ["50"]}
        assert directory._source_resource_timeout(carrier_source, resource, 15) == bcbs_ma.REQUEST_TIMEOUT_SECONDS
    assert directory._source_resource_fetch_order(carrier_source, list(EXPECTED_RESOURCES)) == [
        "PractitionerRole",
        "Location",
        "OrganizationAffiliation",
        "Organization",
        "Practitioner",
    ]


def test_cursor_mark_pagination_host_rewrite_and_untrusted_rejection(carrier_source):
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

    current = f"{BASE}/PractitionerRole?_count=50"
    upstream_next = (
        f"https://{bcbs_ma.PAGINATION_HOST}/fhir/PractitionerRole?_count=50&format=json&cursorMark=AoIIQCA%3D"
    )
    rewritten = directory._resolved_fhir_next_url(carrier_source, current, upstream_next)
    assert rewritten == f"{BASE}/PractitionerRole?_count=50&format=json&cursorMark=AoIIQCA%3D"
    assert directory._has_fhir_continuation_query(rewritten) is True
    assert directory._resolved_fhir_next_url(carrier_source, current, rewritten) == rewritten

    for untrusted_link in (
        f"http://{bcbs_ma.PAGINATION_HOST}/fhir/PractitionerRole?_count=50&cursorMark=AoIIQCA%3D",
        "https://evil.example.test/fhir/PractitionerRole?_count=50&cursorMark=AoIIQCA%3D",
        f"https://{bcbs_ma.PAGINATION_HOST}/fhir/Location?_count=50&cursorMark=AoIIQCA%3D",
        f"https://{bcbs_ma.PAGINATION_HOST}/fhir/PractitionerRole?_count=50",
        f"https://{bcbs_ma.PAGINATION_HOST}/fhir/PractitionerRole?_count=50&cursorMark=",
        f"https://{bcbs_ma.PAGINATION_HOST}/fhir/PractitionerRole?_count=50&cursorMark=a&cursorMark=b",
        f"https://{bcbs_ma.PAGINATION_HOST}/fhir/PractitionerRole?_count=50&cursorMark=AoIIQCA%3D#frag",
        f"{BASE}/Location?_count=50&cursorMark=AoIIQCA%3D",
    ):
        with pytest.raises(ValueError, match="untrusted_bcbs_ma_pagination_link"):
            directory._resolved_fhir_next_url(carrier_source, current, untrusted_link)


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


def test_direct_fetch_retries_gateway_http_424_with_bounded_backoff(monkeypatch, carrier_source):
    bundle_by_field = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [{"resource": {"resourceType": "Practitioner", "id": "prac-1"}}],
    }
    responses = [
        (424, {"operationOutcome": {"issue": [{"code": "10020"}]}}, None, 8),
        (424, {"operationOutcome": {"issue": [{"code": "10020"}]}}, None, 9),
        (200, bundle_by_field, None, 45),
    ]
    recorded_sleeps: list[float] = []

    async def fake_fetch_json(_url, *, timeout):
        assert timeout == 30
        return responses.pop(0)

    async def fake_sleep(seconds: float):
        recorded_sleeps.append(seconds)

    monkeypatch.setattr(directory, "_fetch_json", fake_fetch_json)
    monkeypatch.setattr(bcbs_ma.asyncio, "sleep", fake_sleep)

    result = asyncio.run(
        directory._fetch_source_json_unpaced(carrier_source, f"{BASE}/Practitioner?_count=50", timeout=30)
    )
    assert result == (200, bundle_by_field, None, 62)
    assert recorded_sleeps == list(bcbs_ma.DIRECT_424_RETRY_DELAYS[:2])


def test_http_424_transient_classification_stays_scoped_to_bcbs_ma(carrier_source):
    other_source_by_field = {
        "api_base": "https://other.example.test/fhir",
        "canonical_api_base": "https://other.example.test/fhir",
    }
    assert directory._is_transient_source_fetch_failure(424, None, source_record=carrier_source) is True
    assert directory._is_transient_source_fetch_failure(424, None, source_record=other_source_by_field) is False
    assert directory._is_transient_source_fetch_failure(424, None) is False
    assert (
        directory.source_selection.is_pagination_cooldown_failure(directory, 424, None, source_record=carrier_source)
        is True
    )
    assert (
        directory.source_selection.is_pagination_cooldown_failure(
            directory, 424, None, source_record=other_source_by_field
        )
        is False
    )
    assert directory._source_fetch_response_class(424, None) == "transient_failed_dependency"
    assert (
        directory._transient_source_retry_not_before(424, None, None, retry_count=0, source_record=carrier_source)
        is not None
    )
    assert (
        directory._transient_source_retry_not_before(
            424, None, None, retry_count=0, source_record=other_source_by_field
        )
        is None
    )
    assert fhir_response._request_slots_type(directory, carrier_source, f"{BASE}/Practitioner?_count=50") is (
        fhir_response._ProxiedAimdRequestSlots
    )


def test_bcbs_ma_completion_keeps_latest_observation_on_cursor_replay(monkeypatch):
    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: False)
    bcbs_ma_candidate = SimpleNamespace(
        source_ids=(EXPECTED_SOURCE_ID,),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=SimpleNamespace(canonical_api_base=f"{BASE}/"),
    )
    assert completion._uses_latest_observation_merge(directory, bcbs_ma_candidate) is True
    _, merge = completion._resource_callbacks(directory, bcbs_ma_candidate)
    earlier_row_by_field = {
        "resource_type": "Location",
        "resource_id": "loc-1",
        "payload_hash": "a" * 64,
        "payload_json": {"id": "loc-1"},
    }
    later_row_by_field = {
        "resource_type": "Location",
        "resource_id": "loc-1",
        "payload_hash": "b" * 64,
        "payload_json": {"id": "loc-1"},
    }
    assert merge(earlier_row_by_field, later_row_by_field) is later_row_by_field


def test_named_storage_accepts_bcbs_ma_m5_scope(carrier_source):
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
