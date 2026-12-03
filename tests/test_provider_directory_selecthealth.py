# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SelectHealth public provider-directory seed, pagination, and extension normalization contracts."""

from __future__ import annotations

import dataclasses
import importlib
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest
from tests.test_process_provider_directory_fhir_unit import (
    _parallel_resource_source,
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
)

directory = importlib.import_module("process.provider_directory_fhir")
selecthealth = importlib.import_module("process.provider_directory_selecthealth")
BASE = selecthealth.API_BASE
SOURCE_ID = selecthealth.SOURCE_ID
EXPECTED_ENDPOINT_ID = "412699cc1078140c8b3b4b9d786ac29db0dca42d41e9b63cddd3dec953c5c6ca"


@pytest.fixture
def carrier_seed():
    return next(
        seed_row for seed_row in directory.source_selection.configured_seed_rows() if seed_row["api_base"] == BASE
    )


@pytest.fixture
def carrier_source(carrier_seed):
    return directory._source_row_from_seed(carrier_seed)


def _selecthealth_role_payload() -> dict:
    return {
        "resourceType": "PractitionerRole",
        "id": "role-synthetic-1",
        "active": True,
        "practitioner": {"reference": "Practitioner/prac-1"},
        "organization": {"reference": "Organization/org-1"},
        "location": [{"reference": "Location/loc-1"}],
        "specialty": [
            {
                "coding": [
                    {
                        "system": "http://nucc.org/provider-taxonomy",
                        "code": "2084N0400X",
                        "display": "Neurology Physician",
                    }
                ]
            }
        ],
        "extension": [
            {
                "url": f"{BASE}/",
                "extension": [
                    {
                        "url": f"{BASE}/",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS",
                                    "code": "newpt",
                                    "display": "Accepting",
                                }
                            ]
                        },
                    },
                    {"url": f"{BASE}/", "valueReference": {"reference": "Organization/net-1"}},
                    {"url": f"{BASE}/", "valueString": "NewPatient"},
                ],
            },
            {"url": f"{BASE}/", "valueReference": {"reference": "Organization/net-1"}},
            {"url": f"{BASE}/", "valueReference": {"reference": "Organization/net-2"}},
            {
                "url": f"{BASE}/",
                "extension": [
                    {
                        "url": f"{BASE}/",
                        "valueIdentifier": {
                            "system": "https://api.selecthealth.org/fhir-terminology/CodingSystem/Qualification",
                            "value": "Specialty",
                        },
                    }
                ],
            },
        ],
    }


def test_baked_seed_and_catalog_resolve_selecthealth_without_remote_io(monkeypatch, carrier_seed, carrier_source):
    """Baked SelectHealth seed resolves exact source and endpoint identities offline."""
    unavailable = Mock(side_effect=AssertionError("remote catalog must not resolve baked sources"))
    monkeypatch.setattr(directory, "_remote_supplemental_catalogs", unavailable)
    monkeypatch.setattr(directory, "_reviewed_provider_directory_candidate_seed_rows", unavailable)
    monkeypatch.setattr(directory.urllib.request, "urlopen", unavailable)

    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == "selecthealth"
    )
    assert catalog_entry["source_ids"] == [carrier_source["source_id"]] == [SOURCE_ID]
    assert catalog_entry["canonical_base"] == carrier_source["canonical_api_base"] == BASE
    assert catalog_entry["runnable"] and catalog_entry["profile_enabled"]
    assert catalog_entry["resource_profile"] == "H5"
    assert catalog_entry["resources"] == list(selecthealth.RESOURCES)
    assert carrier_source["auth_type"] == "none" and not carrier_source["requires_registration"]
    assert carrier_source["plan_name"] is None
    assert directory._source_seed_override(carrier_seed) is None
    assert not directory._is_manual_only_source(carrier_source)
    assert directory._resource_acquisition_blocked_reason(carrier_source) is None
    directory._assert_resource_acquisition_allowed(carrier_source, catalog_entry["resources"])

    endpoint = directory._provider_directory_api_endpoint_row(carrier_source)
    assert endpoint is not None
    assert endpoint["canonical_api_base"] == BASE
    assert endpoint["endpoint_id"] == EXPECTED_ENDPOINT_ID

    selected, metrics = directory._select_resource_import_sources(
        [carrier_source],
        valid_source_ids={SOURCE_ID},
        open_only=True,
        include_auth_required=False,
        requested_resource_types=catalog_entry["resources"],
    )
    assert selected == [carrier_source]
    assert metrics["source_import_sources_selected"] == 1
    manifest_entry = next(
        entry_item for entry_item in load_manifest()["entries"] if entry_item["entry_id"] == "selecthealth"
    )
    assert manifest_entry["resources"] == catalog_entry["resources"]
    unavailable.assert_not_called()


def test_selecthealth_page_counts_fetch_order_timeouts_and_checkpoints(carrier_source):
    """SelectHealth uses bounded page sizes, ct continuations, and declared Practitioner probes."""
    assert directory._source_request_interval_seconds(carrier_source) == 0.1
    assert directory._expected_nonempty_resource_types(carrier_source) == set(selecthealth.RESOURCES)
    assert directory._source_resource_fetch_order(carrier_source, list(selecthealth.RESOURCES)) == [
        "PractitionerRole",
        "Practitioner",
        "Location",
        "Organization",
        "InsurancePlan",
    ]
    for resource in selecthealth.RESOURCES:
        expected_count = "500" if resource == "PractitionerRole" else "1000"
        start_url = directory._resource_start_url(carrier_source, resource, page_count=1000)
        assert isinstance(start_url, str)
        assert urlsplit(start_url).path.endswith("/" + resource)
        assert parse_qs(urlsplit(start_url).query) == {"_count": [expected_count]}
        assert directory._source_resource_timeout(carrier_source, resource, 30) == selecthealth.REQUEST_TIMEOUT_SECONDS

    probe_target = directory.source_selection.declared_probe_target(directory, carrier_source)
    assert probe_target == ("Practitioner", BASE)

    start_url = f"{BASE}/PractitionerRole?_count=500"
    next_url = f"{BASE}/PractitionerRole?_count=500&ct=synthetic%2Ftoken%3D%3D"
    assert directory._resolved_fhir_next_url(carrier_source, start_url, next_url) == next_url
    assert directory._has_fhir_continuation_query(next_url) is True
    assert directory._has_fhir_continuation_query(start_url) is False
    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        directory._resolved_fhir_next_url(carrier_source, start_url, "https://unrelated.example/fhir/?ct=synthetic")

    root = directory._pagination_checkpoint_context(
        carrier_source, [SOURCE_ID], run_id="example-root", retry_of_run_id=None
    )
    retry = directory._pagination_checkpoint_context(
        carrier_source,
        [SOURCE_ID],
        run_id="example-retry",
        retry_of_run_id="example-root",
        pagination_root_run_id="example-root",
    )
    assert root is not None and retry is not None
    assert root.canonical_api_base == retry.canonical_api_base == BASE
    assert root.source_scope_hash == retry.source_scope_hash
    assert retry.acquisition_root_run_id == root.owner_run_id == "example-root"


@pytest.mark.parametrize(("checkpointing", "expected"), [(True, 5), (False, 1)])
def test_selecthealth_concurrency_caps_at_five_resources(monkeypatch, carrier_source, checkpointing, expected):
    """Parallel scanning caps at the five configured SelectHealth resource collections."""
    source_record = _parallel_resource_source()
    source_record.update(carrier_source)
    source_record["_partition_checkpoint_source_ids"] = (SOURCE_ID,)
    source_record["_pagination_checkpoint_context"] = dataclasses.replace(
        source_record["_pagination_checkpoint_context"], canonical_api_base=BASE, source_ids=(SOURCE_ID,)
    )
    _patch_resource_scan_storage(monkeypatch, True)
    options = _resource_concurrency_options(
        resource_types=selecthealth.RESOURCES,
        requested_concurrency=8,
        checkpointing_enabled=checkpointing,
    )
    with _source_http_test_session():
        assert directory._effective_resource_scan_concurrency(source_record, options) == expected


def test_parse_practitioner_role_normalizes_selecthealth_extensions():
    """SelectHealth base-URL network and accepting-patient extensions map to Plan-Net fields."""
    raw_role_payload = _selecthealth_role_payload()
    parsed = directory.parse_fhir_resource(
        SOURCE_ID, raw_role_payload, resource_url=f"{BASE}/PractitionerRole/role-synthetic-1"
    )
    assert parsed is not None
    model, role_record = parsed
    assert model is directory.ProviderDirectoryPractitionerRole
    assert role_record["network_refs"] == ["Organization/net-1", "Organization/net-2"]
    assert role_record["accepting_patients"] == [{"code": "newpt", "from_network_ref": "Organization/net-1"}]
    assert role_record["new_patient_acceptance"] == [{"code": "newpt", "from_network_ref": "Organization/net-1"}]
    assert raw_role_payload["extension"][1]["url"] == f"{BASE}/"


def test_normalize_practitioner_role_leaves_standard_plan_net_untouched():
    """Standard Plan-Net PractitionerRole payloads pass through without copying."""
    standard_role_dict = {
        "resourceType": "PractitionerRole",
        "id": "role-standard-1",
        "extension": [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": "Organization/net-std"},
            }
        ],
    }
    assert selecthealth.normalize_practitioner_role_resource(standard_role_dict) is standard_role_dict


def test_selecthealth_completion_keeps_latest_observation_on_cursor_replay(monkeypatch):
    """SelectHealth completion keeps the latest observation when upstream updates replay an ID."""
    from types import SimpleNamespace

    from process import provider_directory_generic_source_completion as completion

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: False)
    selecthealth_candidate = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=SimpleNamespace(canonical_api_base=f"{BASE}/"),
    )
    assert completion._uses_latest_observation_merge(directory, selecthealth_candidate) is True
    _, merge = completion._resource_callbacks(directory, selecthealth_candidate)
    earlier_location_dict = {
        "resource_type": "Location",
        "resource_id": "loc-synthetic-1",
        "payload_hash": "a" * 64,
        "payload_json": {"id": "loc-synthetic-1", "fhir_meta": {"versionId": "1"}},
    }
    replayed_location_dict = {
        "resource_type": "Location",
        "resource_id": "loc-synthetic-1",
        "payload_hash": "b" * 64,
        "payload_json": {"id": "loc-synthetic-1", "fhir_meta": {"versionId": "2"}},
    }
    assert merge(earlier_location_dict, replayed_location_dict) is replayed_location_dict

    other_candidate = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=SimpleNamespace(canonical_api_base="https://other.example.test/fhir"),
    )
    assert completion._uses_latest_observation_merge(directory, other_candidate) is False
    missing_context_candidate = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=None,
    )
    assert completion._uses_latest_observation_merge(directory, missing_context_candidate) is False
