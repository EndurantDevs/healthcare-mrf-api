# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Hawaii Medical Service Association (HMSA) public FHIR Provider Directory tests."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime
from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_hmsa as hmsa
from tests.test_process_provider_directory_fhir_unit import (
    _parallel_resource_source,
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
    importer,
)


def _hmsa_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="Hawaii Medical Service Association")
    assert len(rows) == 1
    return importer._source_row_from_seed(rows[0])


def test_hmsa_seed_identity_partition_contract_and_catalog_entry(monkeypatch):
    """Verify HMSA catalog identity, resource profile, pacing, and capped partition settings."""
    carrier_source = _hmsa_source(monkeypatch)
    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == hmsa.ENTRY_ID
    )

    assert carrier_source["source_id"] == hmsa.SOURCE_ID
    assert catalog_entry["source_ids"] == [hmsa.SOURCE_ID]
    assert carrier_source["plan_name"] is None
    assert carrier_source["canonical_api_base"] == hmsa.API_BASE
    assert catalog_entry["canonical_base"] == hmsa.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert set(catalog_entry["resources"]) == set(hmsa.RESOURCES)
    assert importer._initial_resource_import_source_decision(carrier_source, list(hmsa.RESOURCES)) is None
    assert importer._source_resource_fetch_order(carrier_source, catalog_entry["resources"]) == list(hmsa.RESOURCES)
    assert importer._expected_nonempty_resource_types(carrier_source) == set(hmsa.EXPECTED_NONEMPTY_RESOURCES)
    assert importer._source_request_interval_seconds(carrier_source) == hmsa.REQUEST_INTERVAL_SECONDS
    assert importer._source_resource_scan_concurrency(carrier_source) == hmsa.RESOURCE_SCAN_CONCURRENCY
    assert "provider_directory_probe_resource" not in importer._source_metadata(carrier_source)
    assert importer.source_selection.full_refresh_page_counts(importer)[hmsa.API_BASE] == hmsa.PAGE_COUNT

    for resource in hmsa.RESOURCES:
        assert (
            importer._resource_start_url(carrier_source, resource, page_count=1000)
            == f"{hmsa.API_BASE}/{resource}?_count=100"
        )
        assert importer.source_selection.resource_timeout_mins(importer)[(hmsa.API_BASE, resource)] == 60
        config, _error = importer._last_updated_partition_config(carrier_source, resource)
        if resource in hmsa.CHUNKED_RESOURCES:
            assert config is not None
            assert config.versioned_search_limit == hmsa.VERSIONED_SEARCH_LIMIT
            assert config.ceiling == hmsa.PARTITION_CEILING
            assert config.minimum_width == datetime.timedelta(seconds=1)
            assert config.boundary_precision == datetime.timedelta(seconds=1)
            assert config.page_count == hmsa.PAGE_COUNT
            assert config.end_mode == "resolved_now"
            assert config.volatile_metadata_paths == ()
        else:
            assert config is None


def test_hmsa_explicit_port_9443_passes_pagination_and_capped_origin_checks(monkeypatch):
    carrier_source = _hmsa_source(monkeypatch)
    start_url = f"{hmsa.API_BASE}/Practitioner?_count=100"
    next_url = f"{hmsa.API_BASE}/Practitioner?page=2&queryId=87883194-f030-11f1-9db7-005056a3b22c"
    wrong_port_url = "https://io-api.hmsa-services.com/fhir/r4/providerdirectory/Practitioner?page=2&queryId=abc"

    assert importer.capped_partition._is_unfiltered_start(
        importer, carrier_source, "Practitioner", start_url, hmsa.API_BASE
    )
    assert importer._is_trusted_fhir_pagination_url(carrier_source, start_url, next_url)
    assert not importer._is_trusted_fhir_pagination_url(carrier_source, start_url, wrong_port_url)
    assert importer.source_selection.pagination_host_key(importer, hmsa.API_BASE) == "io-api.hmsa-services.com:9443"


def test_hmsa_capped_overflow_splits_on_1000_result_search_too_costly(monkeypatch):
    carrier_source = _hmsa_source(monkeypatch)
    url = (
        f"{hmsa.API_BASE}/PractitionerRole"
        "?_lastUpdated=ge2025-01-01T00%3A00%3A00Z&_lastUpdated=lt2026-01-01T00%3A00%3A00Z&_summary=count"
    )
    outcome_by_field = {
        "resourceType": "OperationOutcome",
        "issue": [
            {
                "severity": "error",
                "code": "too-costly",
                "diagnostics": "<HSFHIRErr>SearchTooCostly",
                "details": {"text": "Search selects more than maximum allowed number of results (1000)."},
            }
        ],
    }
    observation = importer.capped_partition.split_observation(
        importer, carrier_source, url, 413, outcome_by_field, None
    )
    assert observation == importer.CountObservation.overflow(1001)


@pytest.mark.parametrize(
    "overrides,expected",
    [({}, 8), ({"source_concurrency": 2}, 1), ({"checkpointing_enabled": False}, 1)],
)
def test_hmsa_uses_shared_parallel_safety_gates(monkeypatch, overrides, expected):
    carrier_source = _parallel_resource_source()
    carrier_source.update(_hmsa_source(monkeypatch))
    carrier_source["_partition_checkpoint_source_ids"] = (hmsa.SOURCE_ID,)
    carrier_source["_pagination_checkpoint_context"] = dataclasses.replace(
        carrier_source["_pagination_checkpoint_context"], canonical_api_base=hmsa.API_BASE, source_ids=(hmsa.SOURCE_ID,)
    )
    _patch_resource_scan_storage(monkeypatch, True)
    options = _resource_concurrency_options(resource_types=hmsa.RESOURCES, requested_concurrency=8, **overrides)
    with _source_http_test_session():
        assert importer._effective_resource_scan_concurrency(carrier_source, options) == expected


@pytest.mark.asyncio
async def test_hmsa_capped_transport_preserves_bytes_and_requires_anonymous_session(monkeypatch):
    carrier_source = _hmsa_source(monkeypatch)
    fetch = AsyncMock(return_value=(200, {}, None, 1))
    monkeypatch.setattr(importer, "_fetch_json_with_source_session", fetch)
    url = f"{hmsa.API_BASE}/Practitioner?page=2&queryId=opaque%2B%2F%3D"
    with _source_http_test_session():
        await importer._fetch_source_json_unpaced(carrier_source, url, timeout=60)
        assert fetch.call_args.args[1] == url
        assert fetch.call_args.kwargs == {"timeout": 60, "allow_redirects": False, "preserve_url_bytes": True}
    with pytest.raises(RuntimeError, match="capped_search_session_required"):
        await importer._fetch_source_json_unpaced(carrier_source, url, timeout=60)


@pytest.mark.asyncio
async def test_hmsa_capped_run_forces_shared_verified_session(monkeypatch):
    calls = []

    @contextlib.asynccontextmanager
    async def session(**kwargs):
        calls.append(kwargs)
        yield

    monkeypatch.setattr(importer, "_source_http_session_scope", session)
    monkeypatch.setattr(importer, "_import_resources", AsyncMock(return_value={}))
    carrier_source = _hmsa_source(monkeypatch)
    await importer._import_resources_with_source_http_session([carrier_source], resource_scan_concurrency=8)
    assert calls == [{"force": True, "require_verified_tls": True, "request_concurrency": 8, "source_concurrency": 1}]


def test_hmsa_organization_npi_promotion_and_non_npi_preservation():
    prvgrp_by_field = {
        "resourceType": "Organization",
        "id": "HMSA-1234567893",
        "active": True,
        "name": "Example Clinic LLC",
        "identifier": [{"system": hmsa.HMSA_IDENTIFIER_SYSTEM, "value": "HMSA-1234567893"}],
        "type": [{"coding": [{"code": "prvgrp", "system": hmsa.ORG_TYPE_SYSTEM}]}],
    }
    _, org_row = importer.parse_fhir_resource(hmsa.SOURCE_ID, prvgrp_by_field, run_id="run-hmsa")
    assert org_row["npi"] == 1234567893
    assert any(
        ident.get("system") == hmsa.US_NPI_SYSTEM and ident.get("value") == "1234567893"
        for ident in org_row["identifiers"]
    )

    invalid_org_by_field = {
        "resourceType": "Organization",
        "id": "HMSA-1234567890",
        "active": True,
        "name": "Invalid Checksum Org",
        "identifier": [{"system": hmsa.HMSA_IDENTIFIER_SYSTEM, "value": "HMSA-1234567890"}],
    }
    _, invalid_row = importer.parse_fhir_resource(hmsa.SOURCE_ID, invalid_org_by_field, run_id="run-hmsa")
    assert invalid_row["npi"] is None

    network_org_by_field = {
        "resourceType": "Organization",
        "id": "HMSA-MEDICARE",
        "active": True,
        "name": "MEDICARE",
        "identifier": [{"system": hmsa.HMSA_IDENTIFIER_SYSTEM, "value": "HMSA-MEDICARE"}],
        "partOf": {"reference": "Organization/HMSA", "type": "Organization"},
        "type": [{"coding": [{"code": "ntwk", "display": "Network", "system": hmsa.ORG_TYPE_SYSTEM}]}],
    }
    _, net_row = importer.parse_fhir_resource(hmsa.SOURCE_ID, network_org_by_field, run_id="run-hmsa")
    assert net_row["npi"] is None
    assert net_row["part_of_ref"] == "Organization/HMSA"

    _, other_row = importer.parse_fhir_resource("pdfhir_other", prvgrp_by_field, run_id="run-other")
    assert other_row["npi"] is None


def test_hmsa_flat_newpatients_extension_normalization():
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "HMSA-1234567893-PRA0001",
        "active": True,
        "practitioner": {"reference": "Practitioner/HMSA-1234567893"},
        "location": [{"reference": "Location/HMSA-PRA0001"}],
        "extension": [
            {
                "url": hmsa.PLANNET_NEW_PATIENTS_URL,
                "valueCodeableConcept": {
                    "coding": [
                        {
                            "code": "newpt",
                            "display": "Accepting",
                            "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS",
                        }
                    ]
                },
            },
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": "Organization/HMSA-MEDICAID"},
            },
            {
                "url": hmsa.PLANNET_NEW_PATIENTS_URL,
                "valueCodeableConcept": {
                    "coding": [
                        {
                            "code": "newpt",
                            "display": "Accepting",
                            "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS",
                        }
                    ]
                },
            },
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": "Organization/HMSA-MEDICARE"},
            },
        ],
    }
    _, parsed = importer.parse_fhir_resource(hmsa.SOURCE_ID, role_by_field, run_id="run-hmsa")
    assert parsed["accepting_patients"] == [{"code": "newpt"}]
    assert parsed["new_patient_acceptance"] == [{"code": "newpt"}]
    assert parsed["network_refs"] == ["Organization/HMSA-MEDICAID", "Organization/HMSA-MEDICARE"]


def _closure_stored_rows_by_type() -> dict[str, list[dict]]:
    return {
        "Organization": [{"resource_id": "HMSA"}, {"resource_id": "HMSA-MEDICARE"}],
        "PractitionerRole": [
            {"resource_id": "r1", "network_refs": ["Organization/HMSA-MEDICARE", "Organization/HMSA-MEDICAID"]},
            {"resource_id": "r2", "network_refs": ["Organization/HMSA-COMMERCIAL", "Organization/HMSA-NEW"]},
        ],
    }


async def _fake_hmsa_network_fetch(_source_record, url, *, timeout):
    assert timeout == 60
    if url.endswith("/Organization/HMSA-NEW"):
        return (
            200,
            {
                "resourceType": "Organization",
                "id": "HMSA-NEW",
                "active": True,
                "name": "HMSA NEW PLAN",
                "partOf": {"reference": "Organization/HMSA"},
                "type": [{"coding": [{"code": "ntwk", "display": "Network", "system": hmsa.ORG_TYPE_SYSTEM}]}],
            },
            None,
            5,
        )
    return 404, {"resourceType": "OperationOutcome"}, None, 5


@pytest.mark.asyncio
async def test_hmsa_close_references_resolves_fetched_and_404_network_organizations(monkeypatch):
    """Verify reference closure persists fetched and 404-synthesized HMSA plannet-Network rows."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _hmsa_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-hmsa-1"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = _closure_stored_rows_by_type()

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_record in stored_by_type.get(resource_type, ()):
            yield stored_record

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", _fake_hmsa_network_fetch)

    persisted_rows: list[dict] = []

    async def fake_persist(model, rows):
        assert model is importer.ProviderDirectoryOrganization
        persisted_rows.extend(rows)
        return len(rows)

    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "PractitionerRole": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 2, "PractitionerRole": 2}

    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-hmsa"
    )

    assert diagnostics_by_type["Organization"]["error"] is None
    assert diagnostics_by_type["Organization"]["hmsa_networks"] == {
        "resolved_network_ids": ["HMSA-COMMERCIAL", "HMSA-MEDICAID", "HMSA-NEW"],
        "fetched_network_ids": ["HMSA-NEW"],
        "synthesized_network_ids": ["HMSA-COMMERCIAL", "HMSA-MEDICAID"],
        "rows_written": 3,
    }
    assert count_by_type["Organization"] == 5
    by_id = {org_record["resource_id"]: org_record for org_record in persisted_rows}
    assert set(by_id) == {"HMSA-COMMERCIAL", "HMSA-MEDICAID", "HMSA-NEW"}
    assert by_id["HMSA-MEDICAID"]["name"] == "MEDICAID"
    assert by_id["HMSA-MEDICAID"]["part_of_ref"] == "Organization/HMSA"
    assert by_id["HMSA-COMMERCIAL"]["name"] == "COMMERCIAL"
    assert by_id["HMSA-NEW"]["name"] == "HMSA NEW PLAN"


@pytest.mark.asyncio
async def test_hmsa_close_references_fails_closed_on_transport_error(monkeypatch):
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _hmsa_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-hmsa-2"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        if resource_type == "Organization":
            yield {"resource_id": "HMSA-MEDICARE"}
        elif resource_type == "PractitionerRole":
            yield {"resource_id": "r1", "network_refs": ["Organization/HMSA-MEDICAID"]}

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", AsyncMock(return_value=(503, None, None, 10)))

    persist = AsyncMock()
    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "PractitionerRole": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 1, "PractitionerRole": 1}

    await uhc_scan.close_references(
        importer, carrier_source, persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-hmsa"
    )
    assert diagnostics_by_type["Organization"]["error"] == f"{hmsa.NETWORK_ORG_FETCH_FAILED_ERROR}:HMSA-MEDICAID"
    persist.assert_not_awaited()


def test_hmsa_synthesized_affiliation_id_bounds_length_and_charset():
    short_id = hmsa.synthesized_affiliation_id("HMSA-1234567893-ORG001")
    assert short_id == "hmsa-org-affil-HMSA-1234567893-ORG001"
    assert len(short_id) <= 64

    long_id = hmsa.synthesized_affiliation_id("HMSA-" + ("A" * 60))
    assert long_id.startswith(hmsa.ORG_AFFILIATION_ID_PREFIX)
    assert len(long_id) <= 64
    assert long_id == hmsa.synthesized_affiliation_id("HMSA-" + ("A" * 60))

    unsafe_id = hmsa.synthesized_affiliation_id("HMSA_WITH_UNDERSCORE")
    assert unsafe_id.startswith(hmsa.ORG_AFFILIATION_ID_PREFIX)
    assert "_" not in unsafe_id


def _sample_org_only_role_by_field() -> dict:
    """Return one synthetic org-only HMSA PractitionerRole with networks and taxonomy."""
    role_code_by_field = {
        "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/ProviderRoleCS",
        "code": "Physical Therapy",
        "display": None,
    }
    return {
        "resource_id": "HMSA-1234567893-ORG001",
        "active": True,
        "practitioner_ref": None,
        "organization_ref": "Organization/HMSA-1234567893",
        "network_refs": ["Organization/HMSA-MEDICAID", "Organization/HMSA-MEDICARE"],
        "location_refs": ["Location/HMSA-ORG001"],
        "healthcare_service_refs": ["HealthcareService/HMSA-1234567893-ORG001"],
        "code_codes": [role_code_by_field, dict(role_code_by_field)],
        "specialty_codes": [
            {"system": "http://nucc.org/provider-taxonomy", "code": "225100000X", "display": "Physical Therapist"}
        ],
        "telecom": [{"system": "phone", "value": "8085550100"}],
        "identifiers": [{"system": hmsa.HMSA_IDENTIFIER_SYSTEM, "value": "HMSA-1234567893-ORG001"}],
        "period_start": "2026-01-01",
        "period_end": "2026-12-31",
    }


def _org_affiliation_stored_rows_by_type() -> dict[str, list[dict]]:
    """Build synthetic HMSA stored families covering projected, skipped, and native rows."""
    return {
        "Organization": [
            {"resource_id": "HMSA"},
            {"resource_id": "HMSA-MEDICARE"},
            {"resource_id": "HMSA-MEDICAID"},
            {"resource_id": "HMSA-1234567893"},
            {"resource_id": "HMSA-1992999991"},
        ],
        "PractitionerRole": [
            _sample_org_only_role_by_field(),
            {
                "resource_id": "HMSA-1111111112-PRA001",
                "active": True,
                "practitioner_ref": "Practitioner/HMSA-1111111112",
                "organization_ref": "Organization/HMSA-1234567893",
                "network_refs": ["Organization/HMSA-MEDICARE"],
            },
            {
                "resource_id": "HMSA-1234567893-NONET",
                "active": True,
                "practitioner_ref": None,
                "organization_ref": "Organization/HMSA-1234567893",
                "network_refs": [],
            },
            {
                "resource_id": "HMSA-PAYER-SELF",
                "active": True,
                "practitioner_ref": None,
                "organization_ref": "Organization/HMSA",
                "network_refs": ["Organization/HMSA-MEDICARE"],
            },
            {
                "resource_id": "HMSA-1992999991-ORG002",
                "active": True,
                "practitioner_ref": None,
                "organization_ref": "Organization/HMSA-1992999991",
                "network_refs": ["Organization/HMSA-MEDICARE"],
            },
        ],
        "OrganizationAffiliation": [
            {
                "resource_id": "HMSA-NATIVE-AFFIL-1",
                "participating_organization_ref": "Organization/HMSA-1992999991",
                "network_refs": ["Organization/HMSA-MEDICARE"],
            }
        ],
    }


@pytest.mark.asyncio
async def test_hmsa_close_references_projects_org_only_roles_to_affiliations(monkeypatch):
    """Verify org-only PractitionerRoles become plannet-OrganizationAffiliation rows cleanly."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _hmsa_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-hmsa-affil"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = _org_affiliation_stored_rows_by_type()

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_record in stored_by_type.get(resource_type, ()):
            yield stored_record

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    persisted_by_model: dict[type, list[dict]] = {}

    async def fake_persist(model, rows):
        persisted_by_model.setdefault(model, []).extend(rows)
        return len(rows)

    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "PractitionerRole": {"complete": True, "error": None},
        "OrganizationAffiliation": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 5, "PractitionerRole": 5, "OrganizationAffiliation": 1}

    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-hmsa"
    )

    assert importer.ProviderDirectoryOrganization not in persisted_by_model
    affiliations = persisted_by_model[importer.ProviderDirectoryOrganizationAffiliation]
    assert len(affiliations) == 1
    projected = affiliations[0]
    assert projected["resource_id"] == "hmsa-org-affil-HMSA-1234567893-ORG001"
    assert projected["organization_ref"] == "Organization/HMSA"
    assert projected["participating_organization_ref"] == "Organization/HMSA-1234567893"
    assert projected["network_refs"] == ["Organization/HMSA-MEDICAID", "Organization/HMSA-MEDICARE"]
    assert projected["location_refs"] == ["Location/HMSA-ORG001"]
    assert projected["healthcare_service_refs"] == ["HealthcareService/HMSA-1234567893-ORG001"]
    assert len(projected["code_codes"]) == 1
    assert projected["code_codes"][0]["code"] == "Physical Therapy"
    assert projected["specialty_codes"][0]["code"] == "225100000X"
    assert projected["telecom"] == [{"system": "phone", "value": "8085550100"}]
    assert projected["period_start"] == "2026-01-01"
    assert projected["period_end"] == "2026-12-31"
    assert count_by_type["OrganizationAffiliation"] == 2
    assert diagnostics_by_type["OrganizationAffiliation"]["hmsa_org_affiliations"] == {
        "projected_rows": 1,
        "skipped_existing": 1,
    }


@pytest.mark.asyncio
async def test_hmsa_affiliation_skips_missing_org_refs(monkeypatch):
    """Verify rows without an organization reference are skipped and writes wait for the scan to close."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _hmsa_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-hmsa-affil-no-org"
    monkeypatch.setattr(hmsa, "ORG_AFFILIATION_BATCH_SIZE", 1)
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = _org_affiliation_stored_rows_by_type()
    stored_by_type["PractitionerRole"].append({"resource_id": "HMSA-1111111112-NOORG", "practitioner_ref": None})
    stored_by_type["PractitionerRole"].append(
        {
            "resource_id": "HMSA-1234567893-ORG003",
            "practitioner_ref": None,
            "organization_ref": "Organization/HMSA-1234567893",
            "network_refs": ["Organization/HMSA-MEDICAID"],
        }
    )
    stored_by_type["OrganizationAffiliation"].insert(0, {"resource_id": "HMSA-NATIVE-AFFIL-NOORG"})
    open_scans: list[str] = []

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        open_scans.append(resource_type)
        try:
            for stored_record in stored_by_type.get(resource_type, ()):
                yield stored_record
        finally:
            open_scans.remove(resource_type)

    persisted_batches: list[list[str]] = []

    async def fake_persist(_model, rows):
        assert not open_scans
        persisted_batches.append([row["resource_id"] for row in rows])
        return len(rows)

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    diagnostics_by_type = {
        name: {"complete": True, "error": None}
        for name in ("Organization", "PractitionerRole", "OrganizationAffiliation")
    }
    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, {}, timeout=60, run_id="run-hmsa"
    )
    assert diagnostics_by_type["OrganizationAffiliation"]["hmsa_org_affiliations"] == {
        "projected_rows": 2,
        "skipped_existing": 1,
    }
    assert persisted_batches == [
        ["hmsa-org-affil-HMSA-1234567893-ORG001"],
        ["hmsa-org-affil-HMSA-1234567893-ORG003"],
    ]


@pytest.mark.asyncio
async def test_hmsa_org_affiliation_projection_is_idempotent_on_retry(monkeypatch):
    """Verify already-projected synthesized IDs are skipped on a repeated closure pass."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _hmsa_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-hmsa-affil-retry"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = {
        "Organization": [{"resource_id": "HMSA"}, {"resource_id": "HMSA-MEDICARE"}],
        "PractitionerRole": [
            {
                "resource_id": "HMSA-1234567893-ORG001",
                "active": True,
                "practitioner_ref": None,
                "organization_ref": "Organization/HMSA-1234567893",
                "network_refs": ["Organization/HMSA-MEDICARE"],
            }
        ],
        "OrganizationAffiliation": [
            {
                "resource_id": "hmsa-org-affil-HMSA-1234567893-ORG001",
                "participating_organization_ref": "Organization/HMSA-1234567893",
                "network_refs": ["Organization/HMSA-MEDICARE"],
            }
        ],
    }

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_record in stored_by_type.get(resource_type, ()):
            yield stored_record

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    persist = AsyncMock()
    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "PractitionerRole": {"complete": True, "error": None},
        "OrganizationAffiliation": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 2, "PractitionerRole": 1, "OrganizationAffiliation": 1}

    await uhc_scan.close_references(
        importer, carrier_source, persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-hmsa"
    )
    persist.assert_not_awaited()
    assert count_by_type["OrganizationAffiliation"] == 1
    assert diagnostics_by_type["OrganizationAffiliation"]["hmsa_org_affiliations"] == {
        "projected_rows": 0,
        "skipped_existing": 1,
    }


def _network_affiliation_rows_by_type() -> dict[str, list[dict]]:
    """Build synthetic HMSA rows with native network A and org-only roles for A, B, and A+C."""
    return {
        "Organization": [
            {"resource_id": org_id}
            for org_id in ("HMSA", "HMSA-MEDICARE", "HMSA-MEDICAID", "HMSA-COMMERCIAL", "HMSA-1992999991")
        ],
        "PractitionerRole": [
            {
                "resource_id": "HMSA-1992999991-ORG-NETA",
                "active": True,
                "practitioner_ref": None,
                "organization_ref": "Organization/HMSA-1992999991",
                "network_refs": ["Organization/HMSA-MEDICARE"],
            },
            {
                "resource_id": "HMSA-1992999991-ORG-NETB",
                "active": True,
                "practitioner_ref": None,
                "organization_ref": "Organization/HMSA-1992999991",
                "network_refs": ["Organization/HMSA-MEDICAID"],
            },
            {
                "resource_id": "HMSA-1992999991-ORG-MIXED",
                "active": True,
                "practitioner_ref": None,
                "organization_ref": "Organization/HMSA-1992999991",
                "network_refs": ["Organization/HMSA-MEDICARE", "Organization/HMSA-COMMERCIAL"],
            },
        ],
        "OrganizationAffiliation": [
            {
                "resource_id": "HMSA-NATIVE-AFFIL-NETA",
                "participating_organization_ref": "Organization/HMSA-1992999991",
                "network_refs": ["Organization/HMSA-MEDICARE"],
            }
        ],
    }


@pytest.mark.asyncio
async def test_hmsa_org_affiliation_projects_uncovered_networks(monkeypatch):
    """Verify native coverage is scoped per (organization, network) so other networks still project."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _hmsa_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-hmsa-affil-per-network"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = _network_affiliation_rows_by_type()

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_record in stored_by_type.get(resource_type, ()):
            yield stored_record

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    persisted_rows: list[dict] = []

    async def fake_persist(model, rows):
        assert model is importer.ProviderDirectoryOrganizationAffiliation
        persisted_rows.extend(rows)
        return len(rows)

    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "PractitionerRole": {"complete": True, "error": None},
        "OrganizationAffiliation": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 5, "PractitionerRole": 3, "OrganizationAffiliation": 1}

    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-hmsa"
    )

    projected_by_id = {affiliation_row["resource_id"]: affiliation_row for affiliation_row in persisted_rows}
    assert set(projected_by_id) == {
        "hmsa-org-affil-HMSA-1992999991-ORG-NETB",
        "hmsa-org-affil-HMSA-1992999991-ORG-MIXED",
    }
    assert projected_by_id["hmsa-org-affil-HMSA-1992999991-ORG-NETB"]["network_refs"] == ["Organization/HMSA-MEDICAID"]
    assert projected_by_id["hmsa-org-affil-HMSA-1992999991-ORG-MIXED"]["network_refs"] == [
        "Organization/HMSA-COMMERCIAL"
    ]
    assert count_by_type["OrganizationAffiliation"] == 3
    assert diagnostics_by_type["OrganizationAffiliation"]["hmsa_org_affiliations"] == {
        "projected_rows": 2,
        "skipped_existing": 1,
    }
