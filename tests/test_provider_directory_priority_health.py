# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Priority Health public 1upHealth Provider Directory FHIR R4 connector."""

from __future__ import annotations

import copy
import importlib
import json
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import network_fhir_typed_contract as typed_contract
from process import provider_directory_priority_health as priority_health
from process.network_fhir_typed_source import _raw_projection

directory = importlib.import_module("process.provider_directory_fhir")


def _priority_health_source_record() -> dict[str, object]:
    for seed_row in directory.source_selection.configured_seed_rows():
        if seed_row.get("api_base") == priority_health.API_BASE:
            return directory._source_row_from_seed(seed_row)
    raise AssertionError("priority-health seed row missing from configured supplemental sources")


def _network_org(resource_id: str, code: str, name: str) -> dict[str, object]:
    return {
        "resourceType": "Organization",
        "id": resource_id,
        "active": True,
        "name": name,
        "meta": {"profile": [priority_health.PLANNET_NETWORK_PROFILE]},
        "type": [
            {
                "coding": [
                    {
                        "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS",
                        "code": "ntwk",
                        "display": "Network",
                    }
                ]
            }
        ],
        "identifier": [
            {
                "system": priority_health.PRIORITY_IDENTIFIER_SYSTEM,
                "use": "usual",
                "value": code,
            }
        ],
    }


def _new_patients_extension(code: str, network_ref: str) -> dict[str, object]:
    return {
        "url": priority_health.PLANNET_NEW_PATIENTS_URL,
        "extension": [
            {
                "url": "acceptingPatients",
                "valueCodeableConcept": {
                    "coding": [
                        {
                            "code": code,
                            "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS",
                        }
                    ]
                },
            },
            {
                "url": "fromNetwork",
                "valueReference": {"reference": network_ref},
            },
        ],
    }


def _sample_practitioner_role() -> dict[str, object]:
    return {
        "resourceType": "PractitionerRole",
        "id": "role-synthetic-1",
        "active": True,
        "practitioner": {"reference": "Practitioner/prac-synthetic-1"},
        "organization": {"reference": "Organization/org-synthetic-1"},
        "location": [{"reference": "Location/loc-synthetic-1"}],
        "extension": [
            _new_patients_extension("newpt", "Organization/net-alpha"),
            _new_patients_extension("nopt", "Organization/net-beta"),
            _new_patients_extension("newpt", "Organization/net-alpha"),
        ],
    }


def _sample_affiliation() -> dict[str, object]:
    return {
        "resourceType": "OrganizationAffiliation",
        "id": "aff-synthetic-1",
        "active": True,
        "organization": {"reference": "Organization/facility-1"},
        "location": [{"reference": "Location/loc-1"}],
        "network": [
            {"identifier": {"value": "CARE"}, "display": "Synthetic Medicare Network"},
            {"identifier": {"value": "care"}, "display": "Synthetic Medicare Network"},
            {"identifier": {"value": "MYAPPO"}, "display": "Synthetic PPO Network"},
            {"identifier": {"value": "UNKNOWN"}, "display": "Unmatched Synthetic Network"},
        ],
    }


def _sample_typed_affiliation_row() -> dict[str, object]:
    return {
        "resource_type": "OrganizationAffiliation",
        "resource_id": "aff-synthetic-1",
        "payload_hash": "a" * 64,
        "payload_json": json.dumps(
            {
                "active": True,
                "organization_ref": "Organization/facility-1",
                "participating_organization_ref": None,
                "network_refs": ["Organization/net-care-id"],
                "location_refs": ["Location/loc-1"],
            }
        ),
        "site_id": None,
    }


def test_priority_health_catalog_and_checkpoint_contract():
    source_record = _priority_health_source_record()
    assert source_record["source_id"] == priority_health.SOURCE_ID
    assert priority_health.is_source(directory, source_record) is True
    assert priority_health.API_BASE in directory.PAGINATION_CHECKPOINT_API_BASES
    assert directory.source_selection.full_refresh_page_counts(directory)[priority_health.API_BASE] == 100
    assert directory._resource_acquisition_blocked_reason(source_record) is None
    assert directory._is_source_bulk_export_requested(source_record, False) is False
    assert (
        directory._resource_start_url(source_record, "Organization", page_count=1000)
        == f"{priority_health.API_BASE}/Organization?_count=100"
    )
    next_url = (
        f"{priority_health.API_BASE}/Organization"
        "?_count=100&_after=1700000000000%20synthetic%2Bcursor%2Fvalue%3D&_offset=100"
    )
    assert (
        directory._resolved_fhir_next_url(
            source_record,
            f"{priority_health.API_BASE}/Organization?_count=100",
            next_url,
        )
        == next_url
    )
    for bad_path in ("/r4/other/Organization", "/r4/public/Practitioner", "/Patient"):
        with pytest.raises(ValueError, match="untrusted_pagination_link"):
            directory._resolved_fhir_next_url(
                source_record,
                f"{priority_health.API_BASE}/Organization?_count=100",
                f"https://api.priorityfhir.com{bad_path}?_after=synthetic",
            )
    scope = directory._pagination_checkpoint_scope_identity(source_record, [priority_health.SOURCE_ID])
    assert scope is not None and scope[0] == priority_health.API_BASE
    changed = copy.deepcopy(source_record)
    changed["metadata_json"].pop("provider_directory_pagination_same_collection")
    assert directory._pagination_checkpoint_scope_identity(changed, [priority_health.SOURCE_ID]) != scope
    catalog_entry = next(
        entry for entry in provider_directory_source_catalog()["items"] if entry["entry_id"] == priority_health.ENTRY_ID
    )
    assert catalog_entry["runnable"] is True
    assert catalog_entry["source_ids"] == [priority_health.SOURCE_ID]
    assert catalog_entry["canonical_base"] == priority_health.API_BASE
    assert catalog_entry["resource_profile"] == "R8"


def test_priority_health_practitioner_role_promotes_from_network_references():
    parsed = directory.parse_fhir_resource(
        priority_health.SOURCE_ID,
        _sample_practitioner_role(),
        resource_url=f"{priority_health.API_BASE}/PractitionerRole/role-synthetic-1",
    )
    assert parsed is not None
    model, parsed_role = parsed
    assert model is directory.ProviderDirectoryPractitionerRole
    assert parsed_role["network_refs"] == ["Organization/net-alpha", "Organization/net-beta"]
    assert parsed_role["accepting_patients"] == [
        {"code": "newpt", "from_network_ref": "Organization/net-alpha"},
        {"code": "nopt", "from_network_ref": "Organization/net-beta"},
        {"code": "newpt", "from_network_ref": "Organization/net-alpha"},
    ]


def _case_sensitive_practitioner_role() -> dict[str, object]:
    return {
        **_sample_practitioner_role(),
        "extension": [
            _new_patients_extension("newpt", "Organization/Net-A"),
            _new_patients_extension("newpt", "Organization/net-a"),
            _new_patients_extension("nopt", "Organization/Net-A"),
            _new_patients_extension("newpt", f"{priority_health.API_BASE}/Organization/Net-SameBase"),
            _new_patients_extension("newpt", "https://other.example/r4/public/Organization/Net-Foreign"),
            _new_patients_extension("newpt", "https://api.priorityfhir.com/r4/other/Organization/Net-WrongPath"),
            _new_patients_extension("newpt", "http://api.priorityfhir.com/r4/public/Organization/Net-Http"),
            _new_patients_extension("newpt", "../Organization/Net-Traversal"),
        ],
    }


def _case_sensitive_affiliation() -> dict[str, object]:
    return {
        **_sample_affiliation(),
        "network": [
            {"reference": "Organization/Net-A"},
            {"reference": "https://other.example/r4/Organization/ext-net", "identifier": {"value": "NETLOWER"}},
            {"identifier": {"value": "NETLOWER"}, "display": "Synthetic Lowercase ID Network"},
            {"identifier": {"value": "NETUPPER"}, "display": "Synthetic Uppercase ID Network"},
        ],
    }


def test_priority_health_preserves_case_sensitive_network_ids():
    parsed_role = directory.parse_fhir_resource(
        priority_health.SOURCE_ID,
        _case_sensitive_practitioner_role(),
        resource_url=f"{priority_health.API_BASE}/PractitionerRole/role-case-1",
    )
    assert parsed_role is not None
    assert parsed_role[1]["network_refs"] == [
        "Organization/Net-A",
        "Organization/net-a",
        "Organization/Net-SameBase",
    ]

    priority_health.reset_network_index()
    try:
        for org_resource in (
            _network_org("Net-A", "NETUPPER", "Synthetic Uppercase ID Network"),
            _network_org("net-a", "NETLOWER", "Synthetic Lowercase ID Network"),
        ):
            directory.parse_fhir_resource(priority_health.SOURCE_ID, org_resource)
        normalized_affiliation, _ = priority_health.normalize_resource_and_url(
            priority_health.SOURCE_ID,
            _case_sensitive_affiliation(),
            f"{priority_health.API_BASE}/OrganizationAffiliation/aff-case-1",
        )
        assert normalized_affiliation["network"][1]["reference"] == "https://other.example/r4/Organization/ext-net"
        parsed_affiliation = directory.parse_fhir_resource(
            priority_health.SOURCE_ID,
            _case_sensitive_affiliation(),
            resource_url=f"{priority_health.API_BASE}/OrganizationAffiliation/aff-case-1",
        )
        assert parsed_affiliation is not None
        assert parsed_affiliation[1]["network_refs"] == [
            "Organization/Net-A",
            "https://other.example/r4/Organization/ext-net",
            "Organization/net-a",
        ]
    finally:
        priority_health.reset_network_index()


def test_priority_health_affiliation_network_code_resolution_and_primary_org_fallback():
    priority_health.reset_network_index()
    try:
        for org_resource in (
            _network_org("net-care-id", "CARE", "Synthetic Medicare Network"),
            _network_org("net-ppo-id", "MYAPPO", "Synthetic PPO Network"),
        ):
            directory.parse_fhir_resource(
                priority_health.SOURCE_ID,
                org_resource,
                resource_url=f"{priority_health.API_BASE}/Organization/{org_resource['id']}",
            )
        parsed = directory.parse_fhir_resource(
            priority_health.SOURCE_ID,
            _sample_affiliation(),
            resource_url=f"{priority_health.API_BASE}/OrganizationAffiliation/aff-synthetic-1",
        )
        assert parsed is not None
        model, parsed_affiliation = parsed
        assert model is directory.ProviderDirectoryOrganizationAffiliation
        assert parsed_affiliation["organization_ref"] == "Organization/facility-1"
        assert parsed_affiliation["participating_organization_ref"] is None
        assert parsed_affiliation["network_refs"] == ["Organization/net-care-id", "Organization/net-ppo-id"]
    finally:
        priority_health.reset_network_index()

    assert typed_contract.uses_primary_organization_affiliation(priority_health.SOURCE_ID) is True
    typed_row_by_field = _sample_typed_affiliation_row()
    strict_cells, strict_checks = _raw_projection(typed_row_by_field, priority_health.API_BASE, date(2026, 12, 5))
    fallback_cells, fallback_checks = _raw_projection(
        typed_row_by_field, priority_health.API_BASE, date(2026, 12, 5), use_primary_org_fallback=True
    )
    assert strict_cells[5] is None and strict_checks[3] is None
    assert fallback_cells[5] == "Organization/facility-1" and fallback_checks[3] == "facility-1"


def test_priority_health_resource_scan_types_defers_only_organization_affiliation(monkeypatch):
    source_record = _priority_health_source_record()
    factory = SimpleNamespace(storage_binding=object(), _require_current_policy=lambda: None)
    monkeypatch.setattr(
        "process.provider_directory_generic_source_policy._FACTORY",
        SimpleNamespace(get=lambda: factory),
    )
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(directory, "_has_parallel_resource_transport", lambda *args, **kwargs: True)
    options = SimpleNamespace(deferred_materialization=True, page_count=100, bulk_export=False, per_resource_limit=0)

    wave_one = directory.resource_scan_types(directory, source_record, priority_health.RESOURCES, options)
    assert "Organization" in wave_one
    assert "PractitionerRole" in wave_one
    assert "OrganizationAffiliation" not in wave_one

    runner = SimpleNamespace(
        source_record=source_record,
        options=SimpleNamespace(per_resource_limit=0, page_limit=0),
        diagnostic_by_resource={"Organization": {"complete": False, "error": "interrupted"}},
    )
    blocked = priority_health.blocked_dependent_scan(directory, runner, "OrganizationAffiliation")
    assert blocked is not None and blocked.error == priority_health.ORGANIZATION_INCOMPLETE_ERROR

    bounded_runner = SimpleNamespace(
        source_record=source_record,
        options=SimpleNamespace(per_resource_limit=10, page_limit=0),
        diagnostic_by_resource={},
    )
    assert priority_health.blocked_dependent_scan(directory, bounded_runner, "OrganizationAffiliation") is None


@pytest.mark.asyncio
async def test_priority_health_prepare_network_index_blocks_incomplete_organization(monkeypatch):
    source_record = _priority_health_source_record()
    checkpoint_context = SimpleNamespace(dataset_id="ds-synthetic-ph", owner_run_id="run-2", retry_of_run_id="run-1")
    monkeypatch.setattr(
        directory,
        "_fetch_pagination_checkpoint",
        AsyncMock(return_value={"state": directory.PAGINATION_CHECKPOINT_ACTIVE}),
    )
    blocked = await priority_health.prepare_network_index(
        directory,
        source_record=source_record,
        resource_type="OrganizationAffiliation",
        model=directory.ProviderDirectoryOrganizationAffiliation,
        checkpoint_context=checkpoint_context,
        resume_state=None,
    )
    assert blocked is not None
    assert blocked.error == priority_health.ORGANIZATION_INCOMPLETE_ERROR


async def _fake_stored_organization_rows(_directory, _dataset_id, _resource_type):
    yield {
        "resource_id": "net-care-id",
        "name": "Synthetic Medicare Network",
        "type_codes": [{"code": "ntwk", "display": "Network"}],
        "identifiers": [{"system": priority_health.PRIORITY_IDENTIFIER_SYSTEM, "value": "CARE"}],
    }
    yield {
        "resource_id": "net-profile-only-id",
        "name": "Synthetic Profile Network",
        "type_codes": [],
        "fhir_meta": {"profile": [priority_health.PLANNET_NETWORK_PROFILE]},
        "identifiers": [{"system": priority_health.PRIORITY_IDENTIFIER_SYSTEM, "value": "PROF"}],
    }
    yield {
        "resource_id": "fac-1",
        "name": "Synthetic Clinic",
        "type_codes": [{"code": "fac", "display": "Facility"}],
        "identifiers": [{"system": priority_health.US_NPI_SYSTEM, "value": "1234567893"}],
    }


@pytest.mark.asyncio
async def test_priority_health_prepare_network_index_reloads_from_storage_and_cleans_up(monkeypatch):
    source_record = _priority_health_source_record()
    source_record["_endpoint_dataset_id"] = "ds-synthetic-ph"
    checkpoint_context = SimpleNamespace(dataset_id="ds-synthetic-ph", owner_run_id="run-2", retry_of_run_id="run-1")

    priority_health.reset_network_index()
    monkeypatch.setattr(
        directory,
        "_fetch_pagination_checkpoint",
        AsyncMock(return_value={"state": directory.PAGINATION_CHECKPOINT_COMPLETE}),
    )
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr("process.provider_directory_uhc_scan._stored_rows", _fake_stored_organization_rows)
    try:
        ready = await priority_health.prepare_network_index(
            directory,
            source_record=source_record,
            resource_type="OrganizationAffiliation",
            model=directory.ProviderDirectoryOrganizationAffiliation,
            checkpoint_context=checkpoint_context,
            resume_state=None,
        )
        assert ready is None
        normalized, _ = priority_health.normalize_resource_and_url(
            priority_health.SOURCE_ID,
            {
                "resourceType": "OrganizationAffiliation",
                "id": "aff-2",
                "network": [{"identifier": {"value": "CARE"}}, {"identifier": {"value": "PROF"}}],
            },
            None,
        )
        assert normalized["network"] == [
            {"identifier": {"value": "CARE"}, "reference": "Organization/net-care-id"},
            {"identifier": {"value": "PROF"}, "reference": "Organization/net-profile-only-id"},
        ]

        diagnostics_by_type = {
            "Organization": {"complete": True, "next_url_remaining": False, "error": None},
            "OrganizationAffiliation": {"complete": True, "next_url_remaining": False, "error": None},
        }
        await priority_health.close_references(
            directory, source_record, AsyncMock(), diagnostics_by_type, {}, timeout=60, run_id="run-2"
        )
        assert diagnostics_by_type["Organization"]["priority_health_networks"] == {
            "indexed_network_codes": ["CARE", "PROF"],
            "indexed_network_count": 2,
        }
        assert priority_health.SOURCE_ID not in priority_health._NETWORK_INDEX_BY_SOURCE_ID
    finally:
        priority_health.reset_network_index()


def test_priority_health_bounded_affiliation_scan_without_identity_drops_stored_index(monkeypatch):
    """With storage required, an identity-less bounded OrganizationAffiliation scan never reuses an earlier index."""
    source_record_by_field = {**_priority_health_source_record(), "_endpoint_dataset_id": None}
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    priority_health.reset_network_index()
    try:
        org_runner = SimpleNamespace(
            source_record={**source_record_by_field, "_endpoint_dataset_id": "dataset-old"},
            options=SimpleNamespace(per_resource_limit=5, page_limit=1, run_id="run-old"),
            diagnostic_by_resource={},
        )
        assert priority_health.blocked_dependent_scan(directory, org_runner, "Organization") is None
        directory.parse_fhir_resource(priority_health.SOURCE_ID, _network_org("net-old", "CARE", "Old Network"))
        assert priority_health.SOURCE_ID in priority_health._NETWORK_INDEX_BY_SOURCE_ID

        aff_runner = SimpleNamespace(
            source_record=source_record_by_field,
            options=SimpleNamespace(per_resource_limit=5, page_limit=1, run_id=None),
            diagnostic_by_resource={},
        )
        assert priority_health.blocked_dependent_scan(directory, aff_runner, "OrganizationAffiliation") is None
        assert priority_health.SOURCE_ID not in priority_health._NETWORK_INDEX_BY_SOURCE_ID
    finally:
        priority_health.reset_network_index()


def test_priority_health_bounded_scans_do_not_leak_stale_network_index(monkeypatch):
    source_record = _priority_health_source_record()
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: False)
    priority_health.reset_network_index()
    try:
        first_runner = SimpleNamespace(
            source_record=source_record,
            options=SimpleNamespace(per_resource_limit=5, page_limit=1, run_id="run-bounded-1"),
            diagnostic_by_resource={},
        )
        assert priority_health.blocked_dependent_scan(directory, first_runner, "Organization") is None
        directory.parse_fhir_resource(priority_health.SOURCE_ID, _network_org("net-old", "CARE", "Old Network"))

        second_runner = SimpleNamespace(
            source_record=source_record,
            options=SimpleNamespace(per_resource_limit=5, page_limit=1, run_id="run-bounded-2"),
            diagnostic_by_resource={},
        )
        assert priority_health.blocked_dependent_scan(directory, second_runner, "Organization") is None
        directory.parse_fhir_resource(priority_health.SOURCE_ID, _network_org("net-new", "CARE", "New Network"))
        normalized, _ = priority_health.normalize_resource_and_url(
            priority_health.SOURCE_ID,
            {"resourceType": "OrganizationAffiliation", "id": "aff-3", "network": [{"identifier": {"value": "CARE"}}]},
            None,
        )
        assert normalized["network"] == [{"identifier": {"value": "CARE"}, "reference": "Organization/net-new"}]

        aff_only_runner = SimpleNamespace(
            source_record=source_record,
            options=SimpleNamespace(per_resource_limit=5, page_limit=1, run_id="run-bounded-3"),
            diagnostic_by_resource={},
        )
        assert priority_health.blocked_dependent_scan(directory, aff_only_runner, "OrganizationAffiliation") is None
        assert priority_health.SOURCE_ID not in priority_health._NETWORK_INDEX_BY_SOURCE_ID
    finally:
        priority_health.reset_network_index()
