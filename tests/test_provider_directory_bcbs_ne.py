# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Blue Cross and Blue Shield of Nebraska (BCBSNE) FHIR source."""

from __future__ import annotations

import copy
import gzip
import importlib
import json
import ssl
from urllib.parse import urlsplit

import pytest
from aiohttp import web

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_bcbs_ne as bcbs_ne

directory = importlib.import_module("process.provider_directory_fhir")
compact_v2 = importlib.import_module("process.provider_directory_compact_v2")


def _bcbs_ne_source_record(monkeypatch) -> dict:
    monkeypatch.setattr(directory, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    seed_rows, _metrics = directory._seed_rows_from_supplemental_catalogs(
        source_query="Blue Cross and Blue Shield of Nebraska"
    )
    assert len(seed_rows) == 1
    return directory._source_row_from_seed(seed_rows[0])


def test_bcbs_ne_catalog_and_checkpointed_rest_contract(monkeypatch):
    """Verify BCBSNE catalog registration, R8 profile, pacing, and checkpoint identity."""
    source_record = _bcbs_ne_source_record(monkeypatch)
    assert source_record["source_id"] == bcbs_ne.SOURCE_ID
    assert bcbs_ne.API_BASE in directory.PAGINATION_CHECKPOINT_API_BASES
    assert directory.source_selection.full_refresh_page_counts(directory)[bcbs_ne.API_BASE] == bcbs_ne.PAGE_COUNT
    for resource_type in bcbs_ne.RESOURCES:
        assert directory.source_selection.resource_timeout_mins(directory)[(bcbs_ne.API_BASE, resource_type)] == 60

    metadata_by_key = source_record["metadata_json"]
    assert metadata_by_key["provider_directory_pagination_gzip"] is True
    assert metadata_by_key["provider_directory_supported_resources"] == list(bcbs_ne.RESOURCES)
    assert metadata_by_key["provider_directory_fully_enumerable_resources"] == list(bcbs_ne.RESOURCES)
    assert metadata_by_key["provider_directory_expected_nonempty_resources"] == list(
        bcbs_ne.EXPECTED_NONEMPTY_RESOURCES
    )
    assert metadata_by_key["provider_directory_pagination_same_collection"] is True
    assert metadata_by_key["provider_directory_resource_scan_concurrency"] == bcbs_ne.RESOURCE_SCAN_CONCURRENCY
    assert metadata_by_key["provider_directory_request_interval_seconds"] == bcbs_ne.REQUEST_INTERVAL_SECONDS
    assert directory._resource_acquisition_blocked_reason(source_record) is None
    assert directory._is_source_bulk_export_requested(source_record, False) is False
    assert (
        directory._resource_start_url(source_record, "Organization", page_count=1000)
        == f"{bcbs_ne.API_BASE}/Organization?_count=100"
    )
    assert directory._source_resource_fetch_order(source_record, list(directory.DEFAULT_RESOURCES)) == list(
        bcbs_ne.RESOURCES
    )

    scope_identity = directory._pagination_checkpoint_scope_identity(source_record, [bcbs_ne.SOURCE_ID])
    assert scope_identity is not None and scope_identity[0] == bcbs_ne.API_BASE
    changed_record = copy.deepcopy(source_record)
    changed_record["metadata_json"].pop("provider_directory_pagination_same_collection")
    assert directory._pagination_checkpoint_scope_identity(changed_record, [bcbs_ne.SOURCE_ID]) != scope_identity

    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == bcbs_ne.ENTRY_ID
    )
    assert catalog_entry["source_ids"] == [bcbs_ne.SOURCE_ID]
    assert catalog_entry["canonical_base"] == bcbs_ne.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True


def test_bcbs_ne_same_collection_cursor_and_continuation_guards(monkeypatch):
    """Accept byte-preserved same-collection cursors and reject cross-route continuations."""
    source_record = _bcbs_ne_source_record(monkeypatch)
    current_url = f"{bcbs_ne.API_BASE}/Organization?_count=100"
    next_url = f"{bcbs_ne.API_BASE}/Organization?_count=100&_after=1795412686497%20syntheticCursorToken1up&_offset=100"
    assert directory._resolved_fhir_next_url(source_record, current_url, next_url) == next_url
    assert directory._has_fhir_continuation_query(f"{bcbs_ne.API_BASE}/Organization?_after=123%20abc") is True

    for forbidden_path in (
        "/r4/Organization",
        "/r4/public-ma/Organization",
        "/r4/public/Location",
        "/Patient",
    ):
        with pytest.raises(ValueError, match="untrusted_pagination_link"):
            directory._resolved_fhir_next_url(
                source_record,
                current_url,
                f"https://api.bcbsnefhir.com{forbidden_path}?_after=synthetic&_offset=100",
            )


@pytest.mark.asyncio
async def test_bcbs_ne_same_collection_transport_preserves_bytes_and_uses_gzip(monkeypatch):
    """Keep BCBSNE continuation bytes exact, refuse redirects, and request gzip responses."""
    observed_requests: list[tuple[str, str | None]] = []

    async def handle(request):
        observed_requests.append((request.raw_path, request.headers.get("Accept-Encoding")))
        if "redirect" in request.query:
            return web.Response(status=302, headers={"Location": "/r4/public-ma/Organization"})
        payload_bytes = json.dumps({"resourceType": "Bundle", "type": "searchset", "total": 0}).encode("utf-8")
        return web.Response(
            body=gzip.compress(payload_bytes),
            headers={"Content-Type": "application/fhir+json", "Content-Encoding": "gzip"},
        )

    app = web.Application()
    app.router.add_get("/{path:.*}", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        source_record = _bcbs_ne_source_record(monkeypatch)
        next_url = (
            f"http://127.0.0.1:{port}/r4/public/Organization?_count=100"
            "&_after=1795412686497%20syntheticCursorToken1up&_offset=100"
        )
        monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _source: {})
        async with directory._source_http_session_scope(force=True, require_verified_tls=True):
            session = directory._SOURCE_HTTP_SESSION.get()
            assert session.connector._ssl.check_hostname is True
            assert session.connector._ssl.verify_mode == ssl.CERT_REQUIRED
            token = directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.set(session)
            try:
                status, body_by_field, error, _ms = await directory._fetch_source_json_unpaced(
                    source_record, next_url, timeout=5
                )
                redirected = await directory._fetch_source_json_unpaced(
                    source_record, next_url + "&redirect=1", timeout=5
                )
            finally:
                directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.reset(token)
        assert status == 200 and error is None
        assert body_by_field == {"resourceType": "Bundle", "type": "searchset", "total": 0}
        assert redirected[0] == 302
        parsed_url = urlsplit(next_url)
        assert observed_requests == [
            (parsed_url.path + "?" + parsed_url.query, "gzip"),
            (parsed_url.path + "?" + parsed_url.query + "&redirect=1", "gzip"),
        ]
    finally:
        await runner.cleanup()


def test_bcbs_ne_npi_promotion_for_organizations_and_practitioners():
    """Promote checksum-valid type=NPI identifiers to explicit US NPI without mutating inputs."""
    org_provider_by_field = {
        "resourceType": "Organization",
        "id": "org-prov-1",
        "active": True,
        "name": "Example Clinic LLC",
        "type": [
            {"coding": [{"system": bcbs_ne.BCBSNE_ORG_TYPE_SYSTEM, "code": "prov", "display": "Healthcare Provider"}]}
        ],
        "identifier": [
            {
                "type": {"coding": [{"system": "http://terminology.hl7.org/CodeSystem/v2-0203", "code": "NPI"}]},
                "value": "1234567893",
            },
            {
                "type": {"coding": [{"system": "http://terminology.hl7.org/CodeSystem/v2-0203", "code": "TAX"}]},
                "value": "123456789",
            },
        ],
    }
    snapshot_by_field = copy.deepcopy(org_provider_by_field)
    normalized_org, _ = bcbs_ne.normalize_resource_and_url(bcbs_ne.SOURCE_ID, org_provider_by_field, None)
    assert org_provider_by_field == snapshot_by_field
    assert normalized_org["identifier"][0]["system"] == bcbs_ne.US_NPI_SYSTEM
    assert bcbs_ne.normalize_resource_and_url(bcbs_ne.SOURCE_ID, normalized_org, None)[0] == normalized_org

    parsed_model, parsed_org = directory.parse_fhir_resource(bcbs_ne.SOURCE_ID, org_provider_by_field)
    assert parsed_model is directory.ProviderDirectoryOrganization
    assert parsed_org["npi"] == 1234567893
    assert parsed_org["tax_id"] == "123456789"

    bad_npi_by_field = copy.deepcopy(org_provider_by_field)
    bad_npi_by_field["identifier"][0]["value"] = "1234567890"
    assert bcbs_ne.normalize_resource_and_url(bcbs_ne.SOURCE_ID, bad_npi_by_field, None)[0] == bad_npi_by_field

    practitioner_by_field = {
        "resourceType": "Practitioner",
        "id": "prac-1",
        "active": True,
        "name": [{"family": "Example", "given": ["Alex"]}],
        "identifier": [
            {
                "type": {"coding": [{"system": "http://terminology.hl7.org/CodeSystem/v2-0203", "code": "NPI"}]},
                "value": "1234567893",
            }
        ],
    }
    parsed_prac_model, parsed_prac = directory.parse_fhir_resource(bcbs_ne.SOURCE_ID, practitioner_by_field)
    assert parsed_prac_model is directory.ProviderDirectoryPractitioner
    assert parsed_prac["npi"] == 1234567893


def test_bcbs_ne_network_and_insurer_organization_type_normalization():
    """Map BCBSNE netwk and ins organization types to canonical Plan-Net codings and profiles."""
    org_network_by_field = {
        "resourceType": "Organization",
        "id": "org-net-1",
        "active": True,
        "name": "Example Network",
        "meta": {"profile": ["http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Organization"]},
        "type": [{"coding": [{"system": bcbs_ne.BCBSNE_ORG_TYPE_SYSTEM, "code": "netwk", "display": "Network"}]}],
    }
    normalized_net, _ = bcbs_ne.normalize_resource_and_url(bcbs_ne.SOURCE_ID, org_network_by_field, None)
    net_codes = {(coding.get("system"), coding.get("code")) for coding in normalized_net["type"][0]["coding"]}
    assert (bcbs_ne.ORG_TYPE_SYSTEM, "ntwk") in net_codes
    assert (bcbs_ne.BCBSNE_ORG_TYPE_SYSTEM, "netwk") in net_codes
    assert bcbs_ne.PLANNET_NETWORK_PROFILE in normalized_net["meta"]["profile"]
    assert bcbs_ne.normalize_resource_and_url(bcbs_ne.SOURCE_ID, normalized_net, None)[0] == normalized_net

    org_insurer_by_field = {
        "resourceType": "Organization",
        "id": "org-ins-1",
        "active": True,
        "name": "BCBSNE",
        "type": [
            {"coding": [{"system": bcbs_ne.BCBSNE_ORG_TYPE_SYSTEM, "code": "ins", "display": "Insurance Company"}]}
        ],
    }
    normalized_ins, _ = bcbs_ne.normalize_resource_and_url(bcbs_ne.SOURCE_ID, org_insurer_by_field, None)
    ins_codes = {(coding.get("system"), coding.get("code")) for coding in normalized_ins["type"][0]["coding"]}
    assert (bcbs_ne.ORG_TYPE_SYSTEM, "payer") in ins_codes
    assert bcbs_ne.normalize_resource_and_url("pdfhir_other", org_network_by_field, None)[0] is org_network_by_field


def test_bcbs_ne_practitioner_role_and_affiliation_bpd_extensions():
    """Normalize BCBS BPD networkreference and newpatients extensions on role and affiliation resources."""
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-1",
        "active": True,
        "practitioner": {"reference": "Practitioner/prac-1"},
        "organization": {"reference": "Organization/org-prov-1"},
        "location": [{"reference": "Location/loc-1"}],
        "healthcareService": [{"reference": "HealthcareService/hs-1"}],
        "extension": [
            {"url": bcbs_ne.BCBS_BPD_NETWORK_REF_URL, "valueReference": {"reference": "Organization/org-net-1"}},
            {"url": bcbs_ne.BCBS_BPD_NETWORK_REF_URL, "valueReference": {"reference": "Organization/org-net-1"}},
            {"url": bcbs_ne.BCBS_BPD_NETWORK_REF_URL, "valueReference": {"reference": "Organization/org-net-2"}},
            {
                "url": bcbs_ne.BCBS_BPD_NEW_PATIENTS_URL,
                "extension": [
                    {"url": "characteristics", "valueString": "B"},
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "system": "http://bpd.bcbs.com/CodeSystem/AcceptingPatientsCS",
                                    "code": "yes",
                                    "display": "Accepting",
                                }
                            ]
                        },
                    },
                ],
            },
        ],
    }
    parsed_model, parsed_role = directory.parse_fhir_resource(bcbs_ne.SOURCE_ID, role_by_field)
    assert parsed_model is directory.ProviderDirectoryPractitionerRole
    assert parsed_role["network_refs"] == ["Organization/org-net-1", "Organization/org-net-2"]
    assert parsed_role["accepting_patients"] == [{"code": "newpt"}]

    affiliation_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": "oa-1",
        "active": True,
        "participatingOrganization": {"reference": "Organization/org-prov-1"},
        "network": [{"reference": "Organization/org-net-1"}],
        "extension": [
            {"url": bcbs_ne.BCBS_BPD_NETWORK_REF_URL, "valueReference": {"reference": "Organization/org-net-1"}},
            {"url": bcbs_ne.BCBS_BPD_NETWORK_REF_URL, "valueReference": {"reference": "Organization/org-net-2"}},
        ],
    }
    parsed_oa_model, parsed_oa = directory.parse_fhir_resource(bcbs_ne.SOURCE_ID, affiliation_by_field)
    assert parsed_oa_model is directory.ProviderDirectoryOrganizationAffiliation
    assert parsed_oa["network_refs"] == ["Organization/org-net-1", "Organization/org-net-2"]


def test_bcbs_ne_healthcare_service_newpatients_and_compact_v2_nul_stripping():
    """Normalize HealthcareService newpatients codes and verify compact-v2 NUL-safe preparation."""
    service_by_field = {
        "resourceType": "HealthcareService",
        "id": "hs-1",
        "active": True,
        "name": "Example\x00Service",
        "providedBy": {"reference": "Organization/org-prov-1"},
        "extension": [
            {
                "url": bcbs_ne.BCBS_BPD_NEW_PATIENTS_URL,
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "system": "http://bpd.bcbs.com/CodeSystem/AcceptingPatientsCS",
                                    "code": "no",
                                    "display": "Not Accepting",
                                }
                            ]
                        },
                    }
                ],
            }
        ],
    }
    parsed_hs_model, parsed_hs = directory.parse_fhir_resource(bcbs_ne.SOURCE_ID, service_by_field)
    assert parsed_hs_model is directory.ProviderDirectoryHealthcareService
    assert parsed_hs["accepting_patients"] == [{"code": "nopt"}]
    dataset_rows = directory._endpoint_dataset_resource_rows(
        parsed_hs_model,
        [parsed_hs],
        dataset_id="pdds_bcbs_ne_test",
        resource_hash_contract=directory.DEFAULT_RESOURCE_HASH_CONTRACT,
    )
    assert dataset_rows[0]["payload_json"]["name"] == "ExampleService"
    prepared_batch = compact_v2.prepare_v2_batch_rows("pdds_bcbs_ne_test", dataset_rows)
    assert len(prepared_batch.row_metas) == 1


def test_bcbs_ne_accepting_concept_keeps_unmapped_codings():
    """Translate BCBS yes/no codings to Plan-Net while keeping alternate terminology codings."""
    alternate_coding_by_field = {"system": "http://example.org/accepting", "code": "A", "display": "Alternate"}
    concept, has_changed = bcbs_ne._normalize_accepting_concept(
        {
            "coding": [
                {"system": "http://bpd.bcbs.com/CodeSystem/AcceptingPatientsCS", "code": "no"},
                alternate_coding_by_field,
            ],
            "text": "Not Accepting",
        }
    )
    assert has_changed is True
    assert concept == {
        "coding": [
            {
                "system": bcbs_ne.PLANNET_ACCEPTING_PATIENTS_SYSTEM,
                "code": "nopt",
                "display": bcbs_ne._BCBS_ACCEPTING_CODE_MAP["no"][1],
            },
            alternate_coding_by_field,
        ],
        "text": "Not Accepting",
    }


def test_bcbs_ne_accepting_patients_keeps_other_system_codings():
    """Only BCBS AcceptingPatientsCS yes/no codes map to Plan-Net; another system's yes/no coding is kept as is."""
    other_coding_by_field = {"system": "http://example.org/CodeSystem/accepting", "code": "no", "display": "No"}
    concept_by_field = {
        "coding": [
            {"system": bcbs_ne.BCBS_ACCEPTING_PATIENTS_SYSTEM, "code": "yes", "display": "Accepting"},
            other_coding_by_field,
        ]
    }
    normalized, has_changed = bcbs_ne._normalize_accepting_concept(concept_by_field)
    assert has_changed is True
    assert normalized is not None
    assert other_coding_by_field in normalized["coding"]
    assert any(
        coding.get("system") == bcbs_ne.PLANNET_ACCEPTING_PATIENTS_SYSTEM and coding.get("code") == "newpt"
        for coding in normalized["coding"]
    )
    assert not any(
        coding.get("system") == bcbs_ne.PLANNET_ACCEPTING_PATIENTS_SYSTEM and coding.get("code") == "nopt"
        for coding in normalized["coding"]
    )

    only_other_system, other_changed = bcbs_ne._normalize_accepting_concept({"coding": [other_coding_by_field]})
    assert only_other_system is None
    assert other_changed is False
