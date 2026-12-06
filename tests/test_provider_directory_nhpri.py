# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Neighborhood Health Plan of Rhode Island (NHPRI) public FHIR directory unit tests."""

from __future__ import annotations

import dataclasses
import datetime as dt
import importlib
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_nhpri as nhpri
from process.provider_directory_projection_transform import _practitioner_taxonomy_maps
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest
from tests.test_process_provider_directory_fhir_unit import (
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
)

directory = importlib.import_module("process.provider_directory_fhir")
source_storage = importlib.import_module("process.provider_directory_generic_source_storage")
BASE = nhpri.API_BASE


@pytest.fixture
def nhpri_seed():
    return next(row for row in directory.source_selection.configured_seed_rows() if row["api_base"] == BASE)


@pytest.fixture
def nhpri_source(nhpri_seed):
    return directory._source_row_from_seed(nhpri_seed)


def test_seed_catalog_and_manifest_agree(nhpri_seed, nhpri_source):
    entry = next(row for row in provider_directory_source_catalog()["items"] if row["entry_id"] == nhpri.ENTRY_ID)
    assert entry["source_ids"] == [nhpri_source["source_id"]] == [nhpri.SOURCE_ID]
    assert entry["canonical_base"] == nhpri_source["canonical_api_base"] == BASE
    assert entry["runnable"] and entry["profile_enabled"]
    assert nhpri_source["auth_type"] == "none" and not nhpri_source["requires_registration"]
    assert directory._source_seed_override(nhpri_seed) is None
    assert nhpri_source["plan_name"] is None
    assert not directory._is_manual_only_source(nhpri_source)
    assert nhpri.is_source(directory, nhpri_source)
    directory._assert_resource_acquisition_allowed(nhpri_source, entry["resources"])
    manifest_entry = next(row for row in load_manifest()["entries"] if row["entry_id"] == nhpri.ENTRY_ID)
    assert manifest_entry["resources"] == entry["resources"] == list(nhpri.RESOURCES)
    assert manifest_entry["resource_profile"] == "R8"


def test_limits_expected_nonempty_and_start_urls(nhpri_source):
    assert directory._source_request_interval_seconds(nhpri_source) == nhpri.REQUEST_INTERVAL_SECONDS
    assert directory._expected_nonempty_resource_types(nhpri_source) == set(nhpri.EXPECTED_NONEMPTY_RESOURCES)
    assert directory.source_selection.full_refresh_page_counts(directory)[BASE] == nhpri.PAGE_COUNT
    timeout_mins = directory.source_selection.resource_timeout_mins(directory)
    for resource in nhpri.RESOURCES:
        assert timeout_mins[(BASE, resource)] == nhpri.REQUEST_TIMEOUT_SECONDS
        url = directory._resource_start_url(nhpri_source, resource, page_count=1000)
        assert urlsplit(url).path.endswith("/" + resource)
        assert parse_qs(urlsplit(url).query) == {"_count": [str(nhpri.PAGE_COUNT)], "_total": ["accurate"]}
    assert directory._source_resource_fetch_order(nhpri_source, list(directory.DEFAULT_RESOURCES)) == list(
        nhpri.RESOURCE_FETCH_ORDER
    )


def test_checkpoint_opaque_cursor_census_and_same_collection_continuations(nhpri_source):
    source_ids = [nhpri_source["source_id"]]
    root = directory._pagination_checkpoint_context(
        nhpri_source, source_ids, run_id="example-root", retry_of_run_id=None, allow_retained_pagination_reset=False
    )
    retry = directory._pagination_checkpoint_context(
        nhpri_source,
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
        nhpri_source, dataclasses.replace(root, dataset_id="pdds_example")
    )
    assert directory.source_selection.uses_census_retry_policy(directory, nhpri_source)
    assert directory.source_selection.requires_verified_session(directory, nhpri_source)

    profile_next = (
        f"{BASE}/Organization?_count=500&_profile=http%3A%2F%2Fhl7.org%2Ffhir%2Fus%2Fdavinci-pdex-plan-net"
        "%2FStructureDefinition%2Fplannet-Organization&ct=synthetic%2Bcursor%3D%3D"
    )
    ct_only_next = f"{BASE}/Organization?_count=500&ct=next%2Bcursor%3D"
    assert directory._resolved_fhir_next_url(nhpri_source, f"{BASE}/Organization?_count=500", profile_next) == (
        profile_next
    )
    assert directory._resolved_fhir_next_url(nhpri_source, profile_next, ct_only_next) == ct_only_next

    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        directory._resolved_fhir_next_url(
            nhpri_source,
            f"{BASE}/Organization?_count=500",
            f"{BASE}/PractitionerRole?_count=500&ct=cross-collection",
        )
    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        directory._resolved_fhir_next_url(
            nhpri_source,
            f"{BASE}/Organization?_count=500",
            "https://other.example/v1/api/provider-directory/Organization?_count=500&ct=bad-host",
        )


@pytest.mark.parametrize(
    ("checkpointing", "lineage_verified", "expected"), [(True, True, 4), (False, True, 1), (True, False, 1)]
)
def test_scan_concurrency_capped_to_four_and_requires_bound_checkpoint(
    monkeypatch, nhpri_source, checkpointing, lineage_verified, expected
):
    checkpoint = directory._pagination_checkpoint_context(
        nhpri_source, [nhpri_source["source_id"]], run_id="example-root", retry_of_run_id=None
    )
    assert checkpoint is not None
    nhpri_source.update(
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
        assert directory._effective_resource_scan_concurrency(nhpri_source, options) == expected


def _sample_practitioner_map() -> dict:
    return {
        "resourceType": "Practitioner",
        "id": "example-practitioner-1",
        "identifier": [
            {"system": "http://hl7.org/fhir/sid/us-npi", "value": "1234567893"},
        ],
        "active": True,
        "name": [{"family": "EXAMPLE", "given": ["ALEX"]}],
        "qualification": [
            {
                "code": {
                    "coding": [
                        {
                            "system": "http://nucc.org/provider-taxonomy",
                            "code": "72",
                            "display": "363LF0000X",
                        },
                        {
                            "system": "http://nucc.org/provider-taxonomy",
                            "code": "207R00000X",
                            "display": "Internal Medicine",
                        },
                        {
                            "system": "http://terminology.hl7.org/CodeSystem/v2-0360",
                            "code": "NP",
                            "display": "Nurse Practitioner",
                        },
                    ]
                }
            }
        ],
    }


def test_practitioner_qualification_nucc_code_normalization():
    raw_practitioner_by_field = _sample_practitioner_map()
    url = f"{BASE}/Practitioner/example-practitioner-1"
    normalized, out_url = directory.source_selection.normalize_resource_and_url(
        nhpri.SOURCE_ID, raw_practitioner_by_field, url
    )
    assert out_url == url
    assert raw_practitioner_by_field["qualification"][0]["code"]["coding"][0]["code"] == "72"
    codings = normalized["qualification"][0]["code"]["coding"]
    assert codings[0] == {"system": "http://nucc.org/provider-taxonomy", "code": "363LF0000X"}
    assert codings[1] == {
        "system": "http://nucc.org/provider-taxonomy",
        "code": "207R00000X",
        "display": "Internal Medicine",
    }
    assert codings[2] == {
        "system": "http://terminology.hl7.org/CodeSystem/v2-0360",
        "code": "NP",
        "display": "Nurse Practitioner",
    }
    untouched, _ = directory.source_selection.normalize_resource_and_url("pdfhir_other", raw_practitioner_by_field, url)
    assert untouched is raw_practitioner_by_field


def test_practitioner_qualification_parse_and_projection():
    raw_practitioner_by_field = _sample_practitioner_map()
    url = f"{BASE}/Practitioner/example-practitioner-1"
    normalized, _ = directory.source_selection.normalize_resource_and_url(
        nhpri.SOURCE_ID, raw_practitioner_by_field, url
    )
    as_of = dt.datetime(2026, 12, 5, tzinfo=dt.timezone.utc)
    acquisition = directory.FHIRAcquisitionContext(
        self_url=url,
        fetch_url=f"{BASE}/Practitioner?_count=500&_total=accurate",
        fetch_mode="rest_bundle",
        semantic_projection_as_of=as_of,
    )
    parsed = directory.parse_fhir_resource(
        nhpri.SOURCE_ID, raw_practitioner_by_field, resource_url=url, acquisition=acquisition
    )
    assert parsed is not None
    model, parsed_practitioner = parsed
    assert model is directory.ProviderDirectoryPractitioner
    assert parsed_practitioner["npi"] == 1234567893
    assert parsed_practitioner["qualification_codes"][0] == {
        "system": "http://nucc.org/provider-taxonomy",
        "code": "363LF0000X",
        "display": None,
    }
    taxonomy_codes = {
        coding["code"]
        for specialty in _practitioner_taxonomy_maps(normalized)
        for coding in specialty.get("coding", ())
    }
    assert taxonomy_codes == {"363LF0000X", "207R00000X"}


def test_compact_v2_nul_stripping_preserves_nhpri_resource_parsing():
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
        "name": "Example Clinic\x00RI",
    }
    url = f"{BASE}/Organization/example-org-1"
    acquisition = directory.FHIRAcquisitionContext(
        self_url=url,
        fetch_url=f"{BASE}/Organization?_count=500&_total=accurate",
        fetch_mode="rest_bundle",
        semantic_projection_as_of=dt.datetime(2026, 12, 5, tzinfo=dt.timezone.utc),
    )
    parsed = directory.parse_fhir_resource(nhpri.SOURCE_ID, raw_org_by_field, resource_url=url, acquisition=acquisition)
    assert parsed is not None
    model, parsed_org = parsed
    assert model is directory.ProviderDirectoryOrganization
    assert parsed_org["npi"] == 1234567893
    dataset_rows = directory._endpoint_dataset_resource_rows(
        model,
        [parsed_org],
        dataset_id="pdds_example",
        resource_hash_contract=directory.DEFAULT_RESOURCE_HASH_CONTRACT,
    )
    prepared = compact_v2.prepare_v2_batch_rows("pdds_example", dataset_rows)
    assert len(prepared.row_metas) == 1
    assert len(prepared.body_by_hash) == 1
    assert "\x00" not in next(iter(prepared.body_by_hash.values()))
    assert "\x00" not in dataset_rows[0]["payload_json"]["name"]


def test_named_storage_accepts_nhpri_r8_scope(nhpri_source):
    candidate_by_field = {
        "contract": source_storage.NAMED_ISOLATED_CONTRACT,
        "identity": {
            "metadata": {
                "source_ids": [nhpri_source["source_id"]],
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
