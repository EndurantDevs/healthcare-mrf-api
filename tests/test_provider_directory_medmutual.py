# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Medical Mutual of Ohio public FHIR Provider Directory connector."""

from __future__ import annotations

import importlib

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_medmutual as medmutual

directory = importlib.import_module("process.provider_directory_fhir")

_SYNTHETIC_INTERNAL_BASE = "http://internal-hapi-01.example.local:12443/fhir-server/R4"


def _medmutual_seed_row() -> dict:
    return next(
        seed_row
        for seed_row in directory.source_selection.configured_seed_rows()
        if seed_row.get("id") == "medmutual-public-provider-directory"
    )


def _medmutual_source_record() -> dict:
    return directory._source_row_from_seed(_medmutual_seed_row())


def test_seed_catalog_identity_scope_and_runtime_settings(monkeypatch):
    monkeypatch.setattr(directory, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    seeded_rows, metrics = directory._seed_rows_from_supplemental_catalogs(source_query="Medical Mutual of Ohio")
    assert len(seeded_rows) == 1
    assert metrics["catalogs"]["configured_sources"]["rows"] == 1

    source_record = directory._source_row_from_seed(seeded_rows[0])
    catalog_entry = next(
        entry for entry in provider_directory_source_catalog()["items"] if entry["entry_id"] == medmutual.ENTRY_ID
    )

    assert source_record["source_id"] == medmutual.SOURCE_ID
    assert catalog_entry["source_ids"] == [medmutual.SOURCE_ID]
    assert source_record["canonical_api_base"] == catalog_entry["canonical_base"] == medmutual.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert catalog_entry["resource_profile"] == "R8"
    assert source_record["auth_type"] == "none"
    assert source_record["requires_registration"] is False
    assert medmutual.is_source(directory, source_record) is True
    assert medmutual.API_BASE in directory.PAGINATION_CHECKPOINT_API_BASES
    assert set(catalog_entry["resources"]) == set(medmutual.RESOURCES)
    assert source_record["metadata_json"]["provider_directory_expected_nonempty_resources"] == list(
        medmutual.EXPECTED_NONEMPTY_RESOURCES
    )
    assert "Endpoint" not in source_record["metadata_json"]["provider_directory_expected_nonempty_resources"]
    assert directory._source_full_refresh_page_count(source_record, 100, 0, 0) == medmutual.PAGE_COUNT
    assert directory._source_request_interval_seconds(source_record) == medmutual.REQUEST_INTERVAL_SECONDS
    assert directory.source_selection.declared_probe_target(directory, source_record) == (
        "InsurancePlan",
        medmutual.API_BASE,
    )
    for resource_type in medmutual.RESOURCES:
        assert directory._source_resource_timeout(source_record, resource_type, 30) == medmutual.REQUEST_TIMEOUT_SECONDS
        assert (
            directory._resource_start_url(source_record, resource_type, page_count=1000)
            == f"{medmutual.API_BASE}/{resource_type}?_count=200"
        )


@pytest.mark.asyncio
async def test_declared_collection_probe_stays_within_canonical_r4_base(monkeypatch):
    requested_urls: list[str] = []

    async def fetch_stub(_source_record, request_url, **_kwargs):
        requested_urls.append(request_url)
        assert request_url == f"{medmutual.API_BASE}/InsurancePlan?_count=1"
        return 200, {"resourceType": "Bundle", "type": "searchset", "total": 25, "entry": []}, None, 12

    monkeypatch.setattr(directory, "_fetch_source_json", fetch_stub)
    monkeypatch.setattr(directory, "_load_credentials_config", lambda: {})

    probe_map, capability_doc = await directory._probe_source(_medmutual_source_record(), timeout=15, run_id=None)

    assert probe_map["status"] == "valid"
    assert probe_map["api_base"] == medmutual.API_BASE
    assert capability_doc is None
    assert probe_map["resource_probe"]["search_bundle_valid"] is True
    assert requested_urls == [f"{medmutual.API_BASE}/InsurancePlan?_count=1"]


@pytest.mark.parametrize(
    ("current_url", "next_link", "expected_url"),
    [
        (
            f"{medmutual.API_BASE}/Organization?_count=200",
            f"{_SYNTHETIC_INTERNAL_BASE}?_getpages=6cb09898-38ed-41ef-9154-62efcb02b381&_getpagesoffset=200&_count=200&_bundletype=searchset",
            f"{medmutual.API_BASE}?_getpages=6cb09898-38ed-41ef-9154-62efcb02b381&_getpagesoffset=200&_count=200&_bundletype=searchset",
        ),
        (
            f"{medmutual.API_BASE}?_getpages=6cb09898-38ed-41ef-9154-62efcb02b381&_getpagesoffset=200&_count=200&_bundletype=searchset",
            f"{_SYNTHETIC_INTERNAL_BASE}?_getpages=6cb09898-38ed-41ef-9154-62efcb02b381&_getpagesoffset=400&_count=200&_bundletype=searchset",
            f"{medmutual.API_BASE}?_getpages=6cb09898-38ed-41ef-9154-62efcb02b381&_getpagesoffset=400&_count=200&_bundletype=searchset",
        ),
        (
            f"{medmutual.API_BASE}/Practitioner?_count=100",
            f"{medmutual.API_BASE}?_getpages=token-123&_getpagesoffset=100&_count=100&_bundletype=searchset&_pretty=false",
            f"{medmutual.API_BASE}?_getpages=token-123&_getpagesoffset=100&_count=100&_bundletype=searchset&_pretty=false",
        ),
    ],
)
def test_resolved_next_url_rewrites_validated_hapi_continuations(current_url, next_link, expected_url):
    source_record = _medmutual_source_record()
    assert directory._resolved_fhir_next_url(source_record, current_url, next_link) == expected_url
    assert directory._is_trusted_fhir_pagination_url(source_record, current_url, expected_url) is True


@pytest.mark.parametrize(
    ("current_url", "bad_next_link"),
    [
        (
            f"{medmutual.API_BASE}/Organization?_count=200",
            "https://unrelated.example/fhir-server/R4?_getpages=abc&_getpagesoffset=200&_count=200&_bundletype=searchset",
        ),
        (
            f"{medmutual.API_BASE}/Organization?_count=200",
            f"{_SYNTHETIC_INTERNAL_BASE}/OtherPath?_getpages=abc&_getpagesoffset=200&_count=200&_bundletype=searchset",
        ),
        (
            f"{medmutual.API_BASE}/Organization?_count=200",
            f"{_SYNTHETIC_INTERNAL_BASE}?_getpages=abc&_getpagesoffset=200&_count=500&_bundletype=searchset",
        ),
        (
            f"{medmutual.API_BASE}/Organization?_count=200",
            f"{_SYNTHETIC_INTERNAL_BASE}?_getpages=abc&_getpagesoffset=-1&_count=200&_bundletype=searchset",
        ),
        (
            f"{medmutual.API_BASE}/Organization?_count=200",
            f"{_SYNTHETIC_INTERNAL_BASE}?_getpages=abc&_getpagesoffset=200&extra=1",
        ),
        (
            f"{medmutual.API_BASE}/Organization?_count=200",
            f"{_SYNTHETIC_INTERNAL_BASE}?_getpages=abc&_getpagesoffset=200&_bundletype=transaction",
        ),
        (
            f"{medmutual.API_BASE}/Organization?_count=200",
            f"http://user:pass@internal-hapi-01.example.local:12443/fhir-server/R4?_getpages=abc&_getpagesoffset=200",
        ),
        (
            f"{medmutual.API_BASE}/Organization?_count=200",
            f"{_SYNTHETIC_INTERNAL_BASE}?_getpages=abc&_getpagesoffset=200#frag",
        ),
        (
            "https://other.example/provider/R4/Organization?_count=200",
            f"{_SYNTHETIC_INTERNAL_BASE}?_getpages=abc&_getpagesoffset=200&_count=200&_bundletype=searchset",
        ),
    ],
)
def test_resolved_next_url_rejects_untrusted_continuations(current_url, bad_next_link):
    source_record = _medmutual_source_record()
    with pytest.raises(ValueError, match=medmutual.UNTRUSTED_PAGINATION_ERROR):
        directory._resolved_fhir_next_url(source_record, current_url, bad_next_link)


def test_expired_gateway_html_continuation_restarts_cleanly_once():
    source_record = _medmutual_source_record()
    continuation_url = (
        f"{medmutual.API_BASE}?_getpages=6cb09898-38ed-41ef-9154-62efcb02b381"
        "&_getpagesoffset=200&_count=200&_bundletype=searchset"
    )
    collection_url = f"{medmutual.API_BASE}/Organization?_count=200"

    assert (
        fhir_response.resource_search_payload_error(directory, source_record, continuation_url, 200, None)
        == medmutual.EXPIRED_CONTINUATION_ERROR
    )
    assert fhir_response.resource_search_payload_error(directory, source_record, collection_url, 200, None) is None

    resumed_checkpoint = directory.PaginationResumeState(
        next_url=continuation_url,
        pages_processed=1,
        rows_processed=200,
        recent_url_hashes=(),
        resumed=True,
    )
    assert (
        directory._should_restart_expired_pagination_checkpoint(
            status_code=200,
            fetch_error=medmutual.EXPIRED_CONTINUATION_ERROR,
            request_url=continuation_url,
            resume_state=resumed_checkpoint,
            has_restart_attempted=False,
        )
        is True
    )
    assert (
        directory._should_restart_expired_pagination_checkpoint(
            status_code=200,
            fetch_error=medmutual.EXPIRED_CONTINUATION_ERROR,
            request_url=continuation_url,
            resume_state=resumed_checkpoint,
            has_restart_attempted=True,
        )
        is False
    )


def test_network_organization_normalization_adds_ntwk_and_rewrites_full_url():
    network_org_map = {
        "resourceType": "Organization",
        "id": "58201258",
        "meta": {"profile": [medmutual.PLANNET_NETWORK_PROFILE]},
        "identifier": [
            {"use": "official", "system": "https://www.edifecs.com/fhir/cms-organization/plan_id", "value": "P801DOC"}
        ],
        "active": True,
        "type": [
            {
                "coding": [
                    {
                        "system": "http://terminology.hl7.org/CodeSystem/organization-type",
                        "code": "cg",
                        "display": "Community Group",
                    }
                ]
            }
        ],
        "name": "PREFERRED-2025",
    }
    leaked_full_url = f"{_SYNTHETIC_INTERNAL_BASE}/Organization/58201258"

    parsed = directory.parse_fhir_resource(medmutual.SOURCE_ID, network_org_map, resource_url=leaked_full_url)
    assert parsed is not None
    parsed_model, parsed_row = parsed
    assert parsed_model is directory.ProviderDirectoryOrganization
    assert parsed_row["resource_url"] == f"{medmutual.API_BASE}/Organization/58201258"
    type_codes = {coding.get("code") for coding in parsed_row["type_codes"]}
    assert {"cg", "ntwk"} <= type_codes

    # Provider organization without plannet-Network profile does not receive ntwk.
    provider_org_map = {
        "resourceType": "Organization",
        "id": "509",
        "meta": {"profile": ["http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Organization"]},
        "active": True,
        "type": [{"coding": [{"code": "prov", "display": "Healthcare Provider"}]}],
        "name": "Private Practice",
    }
    provider_normalized, provider_url = medmutual.normalize_resource_and_url(
        medmutual.SOURCE_ID,
        provider_org_map,
        f"{_SYNTHETIC_INTERNAL_BASE}/Organization/509",
    )
    assert provider_url == f"{medmutual.API_BASE}/Organization/509"
    assert provider_normalized == provider_org_map


@pytest.mark.parametrize(("accepting_bool", "expected_code"), [(True, "newpt"), (False, "nopt")])
def test_practitioner_role_and_healthcare_service_newpatients_normalization(accepting_bool, expected_code):
    role_map = {
        "resourceType": "PractitionerRole",
        "id": "58875118",
        "active": True,
        "extension": [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-newpatients-extension",
                "extension": [{"url": "acceptingPatients", "valueBoolean": accepting_bool}],
            },
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-ParticipatingNetwork-extension",
                "valueReference": {"reference": "Organization/58201258"},
            },
        ],
        "practitioner": {"reference": "Practitioner/507"},
        "organization": {"reference": "Organization/509"},
        "location": [{"reference": "Location/58875110"}],
    }
    parsed_role = directory.parse_fhir_resource(
        medmutual.SOURCE_ID,
        role_map,
        resource_url=f"{_SYNTHETIC_INTERNAL_BASE}/PractitionerRole/58875118",
    )
    assert parsed_role is not None
    role_model, role_row = parsed_role
    assert role_model is directory.ProviderDirectoryPractitionerRole
    assert role_row["resource_url"] == f"{medmutual.API_BASE}/PractitionerRole/58875118"
    assert role_row["accepting_patients"] == [{"code": expected_code}]
    assert role_row["network_refs"] == ["Organization/58201258"]

    service_map = {
        "resourceType": "HealthcareService",
        "id": "58875114",
        "active": True,
        "extension": [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-NewPatients-extension",
                "extension": [
                    {
                        "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-AcceptingPatients-extension",
                        "valueBoolean": accepting_bool,
                    }
                ],
            }
        ],
        "providedBy": {"reference": "Organization/509"},
        "location": [{"reference": "Location/58875110"}],
    }
    parsed_service = directory.parse_fhir_resource(
        medmutual.SOURCE_ID,
        service_map,
        resource_url=f"{_SYNTHETIC_INTERNAL_BASE}/HealthcareService/58875114",
    )
    assert parsed_service is not None
    service_model, service_row = parsed_service
    assert service_model is directory.ProviderDirectoryHealthcareService
    assert service_row["resource_url"] == f"{medmutual.API_BASE}/HealthcareService/58875114"
    assert service_row["accepting_patients"] == [{"code": expected_code}]


def test_insurance_plan_strips_undefined_display_placeholders_only_for_medmutual():
    plan_map = {
        "resourceType": "InsurancePlan",
        "id": "58201256",
        "status": "active",
        "name": "MedMutual Advantage PPO",
        "ownedBy": {"display": "undefined"},
        "administeredBy": {"display": "undefined"},
        "network": [{"reference": "Organization/58201258"}],
    }
    normalized_plan, canonical_url = medmutual.normalize_resource_and_url(
        medmutual.SOURCE_ID,
        plan_map,
        f"{_SYNTHETIC_INTERNAL_BASE}/InsurancePlan/58201256",
    )
    assert canonical_url == f"{medmutual.API_BASE}/InsurancePlan/58201256"
    assert "ownedBy" not in normalized_plan
    assert "administeredBy" not in normalized_plan
    assert normalized_plan["network"] == [{"reference": "Organization/58201258"}]

    untouched_plan, untouched_url = medmutual.normalize_resource_and_url(
        "pdfhir_other_source",
        plan_map,
        f"{_SYNTHETIC_INTERNAL_BASE}/InsurancePlan/58201256",
    )
    assert untouched_plan is plan_map
    assert untouched_url == f"{_SYNTHETIC_INTERNAL_BASE}/InsurancePlan/58201256"


@pytest.mark.parametrize(
    "network_type",
    [
        {"text": "ntwk"},
        {"coding": [{"code": "ntwk"}]},
        {"coding": [{"system": "http://example.org/CodeSystem/org-type", "code": "ntwk"}]},
    ],
)
def test_network_organization_without_plannet_ntwk_coding_gets_canonical_coding(network_type):
    """Text-only, systemless or other-system ntwk values do not stand in for the Plan-Net OrgTypeCS coding."""
    network_org_map = {
        "resourceType": "Organization",
        "id": "58201259",
        "meta": {"profile": [medmutual.PLANNET_NETWORK_PROFILE]},
        "active": True,
        "type": [network_type],
        "name": "PREFERRED-2026",
    }
    normalized, _resource_url = medmutual.normalize_resource_and_url(
        medmutual.SOURCE_ID, network_org_map, f"{medmutual.API_BASE}/Organization/58201259"
    )
    assert any(
        coding.get("system") == medmutual.ORG_TYPE_SYSTEM and coding.get("code") == "ntwk"
        for concept in normalized["type"]
        for coding in concept.get("coding") or []
    )
