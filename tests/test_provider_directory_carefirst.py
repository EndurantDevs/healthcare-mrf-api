# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CareFirst BlueCross BlueShield public FHIR provider directory tests."""

from __future__ import annotations

import asyncio
import dataclasses
import importlib
import json
from datetime import date
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_carefirst as carefirst
from process.network_fhir_typed_source import _raw_projection
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest
from tests.test_process_provider_directory_fhir_unit import (
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
)

directory = importlib.import_module("process.provider_directory_fhir")
source_storage = importlib.import_module("process.provider_directory_generic_source_storage")
EXPECTED_RESOURCES = list(carefirst.RESOURCES)


@pytest.fixture(autouse=True)
def _clean_carefirst_index():
    carefirst.reset_network_index()
    yield
    carefirst.reset_network_index()


def _seed_for_lob(lob: carefirst.CareFirstLob) -> dict:
    return next(row for row in directory.source_selection.configured_seed_rows() if row["api_base"] == lob.api_base)


def _source_for_lob(lob: carefirst.CareFirstLob) -> dict:
    return directory._source_row_from_seed(_seed_for_lob(lob))


def _stored_mapd_network_orgs() -> list[dict]:
    return [
        {
            "resource_id": "uuid-net-a01-inactive",
            "active": False,
            "name": "A01 - CAREFIRST BLUECROSS BLUESHIELD MEDICARE ADVANTAGE (HMO)",
            "type_codes": [{"code": "ntwk"}],
            "identifiers": [{"system": carefirst.CAREFIRST_NETWORK_ID_SYSTEM, "value": "H7210971-A01"}],
        },
        {
            "resource_id": "uuid-net-a01",
            "active": True,
            "name": "A01 - CAREFIRST BLUECROSS BLUESHIELD MEDICARE ADVANTAGE (HMO)",
            "type_codes": [{"code": "ntwk"}],
            "identifiers": [{"system": carefirst.CAREFIRST_NETWORK_ID_SYSTEM, "value": "H7210972-A01"}],
        },
        {
            "resource_id": "uuid-net-a02",
            "active": True,
            "name": "A02-CAREFIRST BLUECROSS BLUESHIELD MEDICARE ADVANTAGE (PPO)",
            "type_codes": [{"code": "ntwk"}],
            "identifiers": [{"system": carefirst.CAREFIRST_NETWORK_ID_SYSTEM, "value": "H7210972-A02"}],
        },
        {
            "resource_id": "uuid-net-a02-dup",
            "active": True,
            "name": "A02-CAREFIRST BLUECROSS BLUESHIELD MEDICARE ADVANTAGE (PPO)",
            "type_codes": [{"code": "ntwk"}],
            "identifiers": [{"system": carefirst.CAREFIRST_NETWORK_ID_SYSTEM, "value": "CC580000-A02"}],
        },
        {
            "resource_id": "uuid-net-b09",
            "active": True,
            "name": "B09-CareFirst Regional Plan",
            "type_codes": [{"code": "ntwk"}],
            "identifiers": [{"system": carefirst.CAREFIRST_NETWORK_ID_SYSTEM, "value": "CC580000-B09"}],
        },
        {
            "resource_id": "uuid-net-inactive",
            "active": False,
            "name": "C01 - BLUE ESSENTIAL NETWORK",
            "type_codes": [{"code": "ntwk"}],
            "identifiers": [{"system": carefirst.CAREFIRST_NETWORK_ID_SYSTEM, "value": "H7210972-C01"}],
        },
    ]


@pytest.mark.parametrize("lob", carefirst.LOBS, ids=lambda lob: lob.entry_id)
def test_carefirst_seed_and_catalog_match_m5_profile(lob: carefirst.CareFirstLob):
    """Verify baked supplemental seeds, catalog entries, and manifest scopes across all four LOBs."""
    seed = _seed_for_lob(lob)
    carrier_source = directory._source_row_from_seed(seed)
    entry = next(row for row in provider_directory_source_catalog()["items"] if row["entry_id"] == lob.entry_id)
    assert entry["source_ids"] == [carrier_source["source_id"]] == [lob.source_id]
    assert entry["canonical_base"] == carrier_source["canonical_api_base"] == lob.api_base
    assert entry["resource_profile"] == "M5"
    assert entry["resources"] == EXPECTED_RESOURCES
    assert entry["runnable"] and entry["profile_enabled"]
    assert carrier_source["auth_type"] == "none" and not carrier_source["requires_registration"]
    assert directory._source_seed_override(seed) is None
    assert carrier_source["plan_name"] is None
    assert not directory._is_manual_only_source(carrier_source)
    directory._assert_resource_acquisition_allowed(carrier_source, entry["resources"])
    assert (
        next(row for row in load_manifest()["entries"] if row["entry_id"] == lob.entry_id)["resources"]
        == EXPECTED_RESOURCES
    )


@pytest.mark.parametrize("lob", carefirst.LOBS, ids=lambda lob: lob.entry_id)
def test_carefirst_start_urls_pacing_and_expected_nonempty(lob: carefirst.CareFirstLob):
    """Verify page counts, request pacing, probe resource, and expected nonempty collections."""
    carrier_source = _source_for_lob(lob)
    assert directory._source_request_interval_seconds(carrier_source) == 0.25
    assert directory._source_resource_scan_concurrency(carrier_source) == 3
    assert directory._source_metadata(carrier_source)["provider_directory_probe_resource"] == "Organization"
    assert "provider_directory_confirmed_metadata_url" not in directory._source_metadata(carrier_source)
    expected_nonempty = (
        set(EXPECTED_RESOURCES)
        if lob.inverted_network_org
        else {"Location", "Organization", "Practitioner", "PractitionerRole"}
    )
    assert directory._expected_nonempty_resource_types(carrier_source) == expected_nonempty
    assert directory.source_selection.full_refresh_page_counts(directory)[lob.api_base] == 250
    for resource in EXPECTED_RESOURCES:
        url = directory._resource_start_url(carrier_source, resource, page_count=1000)
        assert urlsplit(url).path.endswith("/" + resource)
        assert parse_qs(urlsplit(url).query) == {"_count": ["250"]}
        assert directory.source_selection.resource_timeout_mins(directory)[(lob.api_base, resource)] == 60
    assert directory._source_resource_fetch_order(carrier_source, list(EXPECTED_RESOURCES)) == list(
        carefirst.FETCH_ORDER
    )


@pytest.mark.parametrize("lob", carefirst.LOBS, ids=lambda lob: lob.entry_id)
def test_root_relative_and_same_origin_ct_continuations_and_checkpoints(lob: carefirst.CareFirstLob):
    """Verify durable checkpoints and root-relative ct continuation resolution."""
    carrier_source = _source_for_lob(lob)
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
    assert root.canonical_api_base == retry.canonical_api_base == lob.api_base
    assert root.source_scope_hash == retry.source_scope_hash
    current = f"{lob.api_base}/Organization?_count=250"
    raw_relative = f"/Organization?_count=250&identifier={lob.identifier_code}&ct=er97f5lR%2Btoken%3D%3D"
    expected = f"{lob.api_base}/Organization?_count=250&identifier={lob.identifier_code}&ct=er97f5lR%2Btoken%3D%3D"
    assert directory._resolved_fhir_next_url(carrier_source, current, raw_relative) == expected
    assert directory._resolved_fhir_next_url(carrier_source, current, expected) == expected
    assert directory._has_fhir_continuation_query(expected) is True


@pytest.mark.parametrize(
    "bad_next_link",
    [
        "https://evil.example/extfhirproviderdir/v1/Organization?_count=250&identifier=MAPD&ct=tok",
        "http://mapd-apix.carefirst.com/extfhirproviderdir/v1/Organization?_count=250&identifier=MAPD&ct=tok",
        "//evil.example/Organization?_count=250&identifier=MAPD&ct=tok",
        "/Practitioner?_count=250&identifier=MAPD&ct=tok",
        "/Organization?_count=250&identifier=EGWP&ct=tok",
        "/Organization?_count=250&identifier=MAPD",
        "/Organization?_count=250&identifier=MAPD&ct=",
        "/Organization?_count=0&identifier=MAPD&ct=tok",
        "/Organization?_count=1001&identifier=MAPD&ct=tok",
        "/Organization?_count=250&identifier=MAPD&ct=tok&extra=1",
        "/Organization?_count=250&identifier=MAPD&ct=tok#frag",
        "/../Organization?_count=250&identifier=MAPD&ct=tok",
        "/Organization%2f..?_count=250&identifier=MAPD&ct=tok",
        "Organization?_count=250&identifier=MAPD&ct=tok",
    ],
)
def test_untrusted_carefirst_pagination_links_fail_closed(bad_next_link: str):
    carrier_source = _source_for_lob(carefirst.MAPD)
    current = f"{carefirst.MAPD.api_base}/Organization?_count=250"
    with pytest.raises(ValueError, match="untrusted_carefirst_pagination_link"):
        directory._resolved_fhir_next_url(carrier_source, current, bad_next_link)


@pytest.mark.parametrize(
    ("lob", "expected_wave1"),
    [
        (carefirst.MAPD, ("Organization", "Location", "Practitioner")),
        (carefirst.EGWP, ("Organization", "Location", "Practitioner")),
        (carefirst.DSNP, tuple(carefirst.FETCH_ORDER)),
        (carefirst.CHPMD, tuple(carefirst.FETCH_ORDER)),
    ],
    ids=lambda val: val.entry_id if isinstance(val, carefirst.CareFirstLob) else "wave1",
)
def test_carefirst_two_wave_resource_scan_types_and_concurrency(
    monkeypatch, lob: carefirst.CareFirstLob, expected_wave1: tuple[str, ...]
):
    """Verify MAPD/EGWP hold role and affiliation out of wave 1 while DSNP/CHPMD scan all five."""
    carrier_source = _source_for_lob(lob)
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
            lineage_verified=True,
        ),
    )
    _patch_resource_scan_storage(monkeypatch, True)
    options = _resource_concurrency_options(
        resource_types=tuple(EXPECTED_RESOURCES),
        requested_concurrency=8,
        page_count=250,
        checkpointing_enabled=True,
    )
    with _source_http_test_session():
        wave1 = directory.resource_scan_types(directory, carrier_source, EXPECTED_RESOURCES, options)
        assert wave1 == expected_wave1
        assert directory._effective_resource_scan_concurrency(carrier_source, options) == 3
        unverified_source_by_field = {
            **carrier_source,
            "_pagination_checkpoint_context": dataclasses.replace(
                carrier_source["_pagination_checkpoint_context"], lineage_verified=False
            ),
        }
        assert directory._effective_resource_scan_concurrency(unverified_source_by_field, options) == 1


def test_carefirst_session_fetch_sends_browser_headers_and_gzip(monkeypatch):
    """Verify pooled anonymous session fetches preserve URL bytes, disallow redirects, and request gzip."""
    carrier_source = _source_for_lob(carefirst.MAPD)
    url = f"{carefirst.MAPD.api_base}/Organization?_count=250"
    session_calls: list[dict] = []

    async def fake_session_fetch(
        session,
        request_url,
        *,
        timeout,
        allow_redirects=True,
        preserve_url_bytes=False,
        extra_headers=None,
        allow_gzip=False,
        **_kwargs,
    ):
        session_calls.append(
            {
                "session": session,
                "url": request_url,
                "timeout": timeout,
                "allow_redirects": allow_redirects,
                "preserve_url_bytes": preserve_url_bytes,
                "extra_headers": extra_headers,
                "allow_gzip": allow_gzip,
            }
        )
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": []}, None, 10

    monkeypatch.setattr(directory, "_fetch_json_with_source_session", fake_session_fetch)
    fake_session = SimpleNamespace(closed=False)
    token = directory._SOURCE_HTTP_SESSION.set(fake_session)
    try:
        fetch_result = asyncio.run(directory._fetch_source_json_unpaced(carrier_source, url, timeout=60))
    finally:
        directory._SOURCE_HTTP_SESSION.reset(token)
    assert fetch_result[0] == 200
    assert session_calls == [
        {
            "session": fake_session,
            "url": url,
            "timeout": 60,
            "allow_redirects": False,
            "preserve_url_bytes": True,
            "extra_headers": {"User-Agent": carefirst.BROWSER_USER_AGENT},
            "allow_gzip": True,
        }
    ]


def test_carefirst_fallback_fetch_sends_browser_headers_and_gzip(monkeypatch):
    """Verify fallback anonymous fetches send browser User-Agent headers and gzip."""
    carrier_source = _source_for_lob(carefirst.MAPD)
    url = f"{carefirst.MAPD.api_base}/Organization?_count=250"
    fallback_calls: list[dict] = []

    async def fake_fallback_fetch(request_url, *, timeout, extra_headers=None, allow_gzip=False, **_kwargs):
        fallback_calls.append(
            {"url": request_url, "timeout": timeout, "extra_headers": extra_headers, "allow_gzip": allow_gzip}
        )
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": []}, None, 12

    monkeypatch.setattr(directory, "_fetch_json_with_options", fake_fallback_fetch)
    fetch_result = asyncio.run(directory._fetch_source_json_unpaced(carrier_source, url, timeout=60))
    assert fetch_result[0] == 200
    assert fallback_calls == [
        {"url": url, "timeout": 60, "extra_headers": {"User-Agent": carefirst.BROWSER_USER_AGENT}, "allow_gzip": True}
    ]


def test_mapd_prepare_network_index_fails_closed_when_organization_incomplete(monkeypatch):
    """Verify PractitionerRole fails closed when Organization has not reached checkpoint completion."""
    carrier_source = _source_for_lob(carefirst.MAPD)
    checkpoint = directory._pagination_checkpoint_context(
        carrier_source, [carrier_source["source_id"]], run_id="run-1", retry_of_run_id=None
    )
    assert checkpoint is not None
    checkpoint = dataclasses.replace(checkpoint, dataset_id="ds-mapd")

    async def fake_fetch_checkpoint(_context, resource_type):
        assert resource_type == "Organization"
        return {"state": directory.PAGINATION_CHECKPOINT_ACTIVE}

    monkeypatch.setattr(directory, "_fetch_pagination_checkpoint", fake_fetch_checkpoint)
    blocked = asyncio.run(
        carefirst.prepare_network_index(
            directory,
            source_record=carrier_source,
            resource_type="PractitionerRole",
            model=directory.ProviderDirectoryPractitionerRole,
            checkpoint_context=checkpoint,
            resume_state=None,
        )
    )
    assert blocked is not None
    assert blocked.complete is False
    assert blocked.error == carefirst.ORGANIZATION_INCOMPLETE_ERROR


def _prepare_resumed_mapd_index(monkeypatch) -> dict:
    carrier_source = _source_for_lob(carefirst.MAPD)
    carrier_source["_endpoint_dataset_id"] = "ds-mapd-resume"
    checkpoint = directory._pagination_checkpoint_context(
        carrier_source,
        [carrier_source["source_id"]],
        run_id="run-resume",
        retry_of_run_id="run-1",
        pagination_root_run_id="run-1",
    )
    assert checkpoint is not None
    checkpoint = dataclasses.replace(checkpoint, dataset_id="ds-mapd-resume")
    stored_orgs = _stored_mapd_network_orgs()

    async def fake_fetch_checkpoint(_context, resource_type):
        assert resource_type == "Organization"
        return {"state": directory.PAGINATION_CHECKPOINT_COMPLETE}

    async def fake_stored_rows(_directory, dataset_id, resource_type):
        assert dataset_id == "ds-mapd-resume"
        assert resource_type == "Organization"
        for row in stored_orgs:
            yield row

    monkeypatch.setattr(directory, "_fetch_pagination_checkpoint", fake_fetch_checkpoint)
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(directory.uhc_scan, "_stored_rows", fake_stored_rows)
    prepare_outcome = asyncio.run(
        carefirst.prepare_network_index(
            directory,
            source_record=carrier_source,
            resource_type="PractitionerRole",
            model=directory.ProviderDirectoryPractitionerRole,
            checkpoint_context=checkpoint,
            resume_state=None,
        )
    )
    assert prepare_outcome is None
    return carrier_source


def test_mapd_db_resume_normalizes_practitioner_role(monkeypatch):
    """Verify MAPD storage-loaded network index enriches PractitionerRole and typed role cells."""
    _prepare_resumed_mapd_index(monkeypatch)
    raw_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-1",
        "active": True,
        "practitioner": {"reference": "Practitioner/prac-1"},
        "organization": {"reference": "Organization/group-1"},
        "location": [{"reference": "Location/loc-1"}],
        "identifier": [{"system": carefirst.CAREFIRST_ROLE_ID_SYSTEM, "value": "H7210972"}],
        "extension": [
            {
                "url": carefirst.ACCEPTING_PATIENTS_CS_URL,
                "extension": [
                    {"url": "acceptingPatients", "valueCodeableConcept": {"coding": [{"code": "newpt,existptonly"}]}}
                ],
            }
        ],
    }
    role_model, parsed_role = directory.parse_fhir_resource(
        carefirst.MAPD.source_id, raw_role_by_field, resource_url="/PractitionerRole/role-1"
    )
    assert role_model is directory.ProviderDirectoryPractitionerRole
    assert parsed_role["resource_url"] == f"{carefirst.MAPD.api_base}/PractitionerRole/role-1"
    assert parsed_role["network_refs"] == ["Organization/carefirst-mapd-a01", "Organization/carefirst-mapd-a02"]
    assert parsed_role["accepting_patients"] == [{"code": "newpt"}, {"code": "existptonly"}]
    assert len(raw_role_by_field["extension"]) == 1

    role_cells, _ = _raw_projection(
        {
            "resource_type": "PractitionerRole",
            "resource_id": "role-1",
            "payload_hash": "a" * 64,
            "payload_json": json.dumps(
                {
                    "active": parsed_role["active"],
                    "practitioner_ref": parsed_role["practitioner_ref"],
                    "network_refs": parsed_role["network_refs"],
                    "location_refs": parsed_role["location_refs"],
                }
            ),
            "site_id": None,
        },
        carefirst.MAPD.api_base,
        date(2026, 12, 4),
    )
    assert role_cells[5] == "Practitioner/prac-1"
    assert role_cells[6] == ["Organization/carefirst-mapd-a01", "Organization/carefirst-mapd-a02"]


def test_mapd_db_resume_normalizes_organization_affiliation(monkeypatch):
    """Verify MAPD storage-loaded network index remaps OrganizationAffiliation networks and typed cells."""
    _prepare_resumed_mapd_index(monkeypatch)
    raw_aff_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": "aff-1",
        "active": True,
        "organization": {"reference": "Organization/PRACTICE"},
        "participatingOrganization": {"reference": "Organization/fac-1"},
        "network": [
            {"reference": "Organization/uuid-net-a02"},
            {"reference": f"{carefirst.MAPD.api_base}/Organization/uuid-net-a02-dup"},
            {"reference": "Organization/uuid-net-b09"},
            {"reference": "https://other.example/fhir/Organization/uuid-net-a02"},
            {"reference": "Organization/unindexed-org"},
        ],
        "location": [{"reference": "Location/loc-1"}],
    }
    aff_model, parsed_aff = directory.parse_fhir_resource(
        carefirst.MAPD.source_id, raw_aff_by_field, resource_url="/OrganizationAffiliation/aff-1"
    )
    assert aff_model is directory.ProviderDirectoryOrganizationAffiliation
    expected_aff_networks = [
        "Organization/carefirst-mapd-a02",
        "Organization/carefirst-mapd-b09",
        "https://other.example/fhir/Organization/uuid-net-a02",
        "Organization/unindexed-org",
    ]
    assert parsed_aff["network_refs"] == expected_aff_networks

    aff_cells, _ = _raw_projection(
        {
            "resource_type": "OrganizationAffiliation",
            "resource_id": "aff-1",
            "payload_hash": "b" * 64,
            "payload_json": json.dumps(
                {
                    "active": parsed_aff["active"],
                    "organization_ref": parsed_aff["organization_ref"],
                    "participating_organization_ref": parsed_aff["participating_organization_ref"],
                    "network_refs": parsed_aff["network_refs"],
                    "location_refs": parsed_aff["location_refs"],
                }
            ),
            "site_id": None,
        },
        carefirst.MAPD.api_base,
        date(2026, 12, 4),
    )
    assert aff_cells[5] == "Organization/fac-1"
    assert aff_cells[6] == expected_aff_networks


def test_mapd_close_references_persists_canonical_network_organizations(monkeypatch):
    """Verify MAPD reference closure writes canonical plannet-Network Organization rows."""
    carrier_source = _prepare_resumed_mapd_index(monkeypatch)
    persisted_batches: list[tuple[type, list[dict]]] = []

    async def fake_persist(resource_model, resource_rows):
        persisted_batches.append((resource_model, resource_rows))
        return len(resource_rows)

    diagnostics_by_resource = {resource: {"complete": True, "error": None} for resource in EXPECTED_RESOURCES}
    count_by_resource = dict.fromkeys(EXPECTED_RESOURCES, 10)
    asyncio.run(
        directory.uhc_scan.close_references(
            directory,
            carrier_source,
            fake_persist,
            diagnostics_by_resource,
            count_by_resource,
            timeout=60,
            run_id="run-resume",
        )
    )
    assert len(persisted_batches) == 1
    assert persisted_batches[0][0] is directory.ProviderDirectoryOrganization
    org_by_id = {resource_row["resource_id"]: resource_row for resource_row in persisted_batches[0][1]}
    assert sorted(org_by_id) == [
        "carefirst-mapd-a01",
        "carefirst-mapd-a02",
        "carefirst-mapd-b09",
        "carefirst-mapd-c01",
    ]
    assert org_by_id["carefirst-mapd-a01"]["name"] == carefirst.KNOWN_NETWORK_NAMES["A01"]
    assert org_by_id["carefirst-mapd-a01"]["active"] is True
    assert org_by_id["carefirst-mapd-b09"]["name"] == "B09 - CareFirst Regional Plan"
    assert org_by_id["carefirst-mapd-b09"]["active"] is True
    assert org_by_id["carefirst-mapd-c01"]["active"] is False
    assert count_by_resource["Organization"] == 14
    assert diagnostics_by_resource["Organization"]["carefirst_networks"]["rows_written"] == 4


@pytest.mark.parametrize("lob", (carefirst.DSNP, carefirst.CHPMD), ids=lambda lob: lob.entry_id)
def test_dsnp_and_chpmd_project_valid_prn_npi_and_reject_invalid(lob: carefirst.CareFirstLob):
    """Verify DSNP and CHPMD promote checksum-valid 10-digit PRN identifiers to standard US NPI."""
    valid_prac_by_field = {
        "resourceType": "Practitioner",
        "id": "prac-valid",
        "active": True,
        "identifier": [{"system": carefirst.CAREFIRST_PRN_SYSTEM, "value": "1234567893"}],
        "name": [{"family": "Smith", "given": ["Jane"]}],
    }
    _, parsed_prac = directory.parse_fhir_resource(
        lob.source_id, valid_prac_by_field, resource_url="/Practitioner/prac-valid"
    )
    assert parsed_prac["npi"] == 1234567893
    assert parsed_prac["resource_url"] == f"{lob.api_base}/Practitioner/prac-valid"
    assert len(valid_prac_by_field["identifier"]) == 1

    invalid_prac_by_field = {
        "resourceType": "Practitioner",
        "id": "prac-invalid",
        "active": True,
        "identifier": [{"system": carefirst.CAREFIRST_PRN_SYSTEM, "value": "1234567890"}],
        "name": [{"family": "Invalid", "given": ["Check"]}],
    }
    _, parsed_invalid = directory.parse_fhir_resource(lob.source_id, invalid_prac_by_field)
    assert parsed_invalid["npi"] is None

    valid_org_by_field = {
        "resourceType": "Organization",
        "id": "org-valid",
        "active": True,
        "name": "Example Clinic",
        "identifier": [{"system": carefirst.CAREFIRST_PRN_SYSTEM, "value": "1447528328"}],
    }
    _, parsed_org = directory.parse_fhir_resource(lob.source_id, valid_org_by_field)
    assert parsed_org["npi"] == 1447528328

    prac_cells, _ = _raw_projection(
        {
            "resource_type": "Practitioner",
            "resource_id": "prac-valid",
            "payload_hash": "c" * 64,
            "payload_json": json.dumps({"active": parsed_prac["active"], "npi": parsed_prac["npi"]}),
            "site_id": None,
        },
        lob.api_base,
        date(2026, 12, 4),
    )
    assert prac_cells[3] == "1234567893"


@pytest.mark.parametrize("lob", (carefirst.DSNP, carefirst.CHPMD), ids=lambda lob: lob.entry_id)
def test_dsnp_and_chpmd_attach_single_lob_network_and_close_references(lob: carefirst.CareFirstLob):
    """Verify DSNP and CHPMD attach canonical LOB network references and persist the network org."""
    carrier_source = _source_for_lob(lob)
    raw_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-1",
        "active": True,
        "practitioner": {"reference": "Practitioner/prac-valid"},
        "location": [{"reference": "Location/loc-1"}],
    }
    _, parsed_role = directory.parse_fhir_resource(lob.source_id, raw_role_by_field)
    expected_network_id = f"carefirst-{lob.key}-network"
    assert parsed_role["network_refs"] == [f"Organization/{expected_network_id}"]

    persisted_batches: list[tuple[type, list[dict]]] = []

    async def fake_persist(resource_model, resource_rows):
        persisted_batches.append((resource_model, resource_rows))
        return len(resource_rows)

    diagnostics_by_resource = {resource: {"complete": True, "error": None} for resource in EXPECTED_RESOURCES}
    count_by_resource = dict.fromkeys(EXPECTED_RESOURCES, 5)
    asyncio.run(
        directory.uhc_scan.close_references(
            directory,
            carrier_source,
            fake_persist,
            diagnostics_by_resource,
            count_by_resource,
            timeout=60,
            run_id="run-single",
        )
    )
    assert len(persisted_batches) == 1
    assert [resource_row["resource_id"] for resource_row in persisted_batches[0][1]] == [expected_network_id]
    assert persisted_batches[0][1][0]["name"] == lob.single_network_name
    assert count_by_resource["Organization"] == 6


@pytest.mark.parametrize("lob", carefirst.LOBS, ids=lambda lob: lob.entry_id)
def test_named_storage_accepts_carefirst_m5_scope(lob: carefirst.CareFirstLob):
    carrier_source = _source_for_lob(lob)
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
            "storage_schema": f"fhir_carefirst_{lob.key}_v1",
        },
        "phase": "loading",
        "auxiliary": None,
        "admission": None,
    }
    source_storage._validate_isolated_binding_storage(named_candidate_by_field, named_candidate_by_field["storage"])


def test_carefirst_first_page_fallback_refuses_redirects(monkeypatch):
    """Verify first-page fallback fetches route CareFirst URLs through the no-redirect opener."""
    import urllib.request

    opened_handlers: list[list[type]] = []

    class FakeOpener:
        def open(self, request, *, timeout):
            return SimpleNamespace(url=request.full_url, timeout=timeout)

    def fake_build_opener(*handlers):
        opened_handlers.append([type(handler) for handler in handlers])
        return FakeOpener()

    monkeypatch.setattr(urllib.request, "build_opener", fake_build_opener)
    request = urllib.request.Request(f"{carefirst.MAPD.api_base}/Organization?_count=250")
    response = directory.source_selection.open_source_request(directory, request, timeout=30)
    assert response.url == request.full_url
    assert directory.source_selection._NoQualificationRedirects in opened_handlers[0]


def test_mapd_prepare_index_fails_fast(monkeypatch):
    """Verify MAPD fails fast before scanning roles when network index is empty or resumed without storage."""
    carrier_source = _source_for_lob(carefirst.MAPD)
    checkpoint = directory._pagination_checkpoint_context(
        carrier_source,
        [carrier_source["source_id"]],
        run_id="run-resume",
        retry_of_run_id="run-1",
        pagination_root_run_id="run-1",
    )
    assert checkpoint is not None
    checkpoint = dataclasses.replace(checkpoint, dataset_id="ds-empty")

    async def fake_fetch_checkpoint(_context, resource_type):
        assert resource_type == "Organization"
        return {"state": directory.PAGINATION_CHECKPOINT_COMPLETE, "owner_run_id": "run-1"}

    async def fake_empty_stored_rows(_directory, _dataset_id, _resource_type):
        if False:
            yield {}

    monkeypatch.setattr(directory, "_fetch_pagination_checkpoint", fake_fetch_checkpoint)
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: False)
    resumed_blocked = asyncio.run(
        carefirst.prepare_network_index(
            directory,
            source_record=carrier_source,
            resource_type="PractitionerRole",
            model=directory.ProviderDirectoryPractitionerRole,
            checkpoint_context=checkpoint,
            resume_state=None,
        )
    )
    assert resumed_blocked is not None and resumed_blocked.error == carefirst.NETWORK_CLOSURE_STORAGE_ERROR

    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(directory.uhc_scan, "_stored_rows", fake_empty_stored_rows)
    empty_blocked = asyncio.run(
        carefirst.prepare_network_index(
            directory,
            source_record=carrier_source,
            resource_type="PractitionerRole",
            model=directory.ProviderDirectoryPractitionerRole,
            checkpoint_context=checkpoint,
            resume_state=None,
        )
    )
    assert empty_blocked is not None and empty_blocked.error == carefirst.NETWORK_INDEX_EMPTY_ERROR


def test_mapd_blocked_dependent_scan_gates_non_checkpointed_runs():
    """Verify MAPD dependent scans block before fetching when Organization failed without a checkpoint."""
    carrier_source = _source_for_lob(carefirst.MAPD)
    runner = SimpleNamespace(
        source_record=carrier_source,
        options=SimpleNamespace(per_resource_limit=0, page_limit=0),
        diagnostic_by_resource={"Organization": {"complete": False, "error": "http_504"}},
    )
    blocked_role = carefirst.blocked_dependent_scan(directory, runner, "PractitionerRole")
    blocked_aff = carefirst.blocked_dependent_scan(directory, runner, "OrganizationAffiliation")
    assert blocked_role is not None and blocked_role.error == carefirst.ORGANIZATION_INCOMPLETE_ERROR
    assert blocked_aff is not None and blocked_aff.error == carefirst.ORGANIZATION_INCOMPLETE_ERROR
    assert carefirst.blocked_dependent_scan(directory, runner, "Location") is None


_NPI_CODED_TYPE_BY_FIELD = {"coding": [{"code": "NPI", "display": "National provider Identifier"}]}
_FLOAT_NPI_IDENTIFIER_FORMS_BY_NAME = {
    "prn": {"use": "official", "system": carefirst.CAREFIRST_PRN_SYSTEM},
    "coded-npi-type": {"type": _NPI_CODED_TYPE_BY_FIELD, "system": "http://hl7.org/fhir/ValueSet/identifier-type"},
    "text-npi-type": {"type": {"text": "National Provider Identifier"}},
}


def _float_npi_practitioner(identifier_form: str, value: str) -> dict:
    return {
        "resourceType": "Practitioner",
        "id": "prac-float",
        "active": True,
        "identifier": [{**_FLOAT_NPI_IDENTIFIER_FORMS_BY_NAME[identifier_form], "value": value}],
        "name": [{"family": "Float", "given": ["Npi"]}],
    }


@pytest.mark.parametrize("identifier_form", sorted(_FLOAT_NPI_IDENTIFIER_FORMS_BY_NAME))
@pytest.mark.parametrize("lob", carefirst.LOBS, ids=lambda lob: lob.entry_id)
def test_float_serialized_npi_is_recovered(lob: carefirst.CareFirstLob, identifier_form: str):
    """Verify float-serialized NPIs resolve from NPI-typed identifiers, and from PRNs only where PRNs are NPIs."""
    prac_by_field = _float_npi_practitioner(identifier_form, "1234567893.0")
    _, parsed = directory.parse_fhir_resource(lob.source_id, prac_by_field)
    expects_npi = identifier_form != "prn" or lob.prn_as_npi
    assert parsed["npi"] == (1234567893 if expects_npi else None)
    assert prac_by_field["identifier"][0]["value"] == "1234567893.0"

    _, parsed_invalid = directory.parse_fhir_resource(
        lob.source_id, _float_npi_practitioner(identifier_form, "1234567890.0")
    )
    assert parsed_invalid["npi"] is None


def test_mapd_plain_prn_is_not_an_npi():
    """Verify MAPD keeps plain PRN values out of NPI resolution."""
    _, parsed = directory.parse_fhir_resource(carefirst.MAPD.source_id, _float_npi_practitioner("prn", "1234567893"))
    assert parsed["npi"] is None


def test_dsnp_invalid_npi_uses_valid_prn():
    """Verify checksum-invalid explicit NPI yields to valid PRN while valid explicit NPI keeps precedence."""
    invalid_npi_with_valid_prn_by_field = {
        "resourceType": "Practitioner",
        "id": "prac-bad-npi",
        "active": True,
        "identifier": [
            {"system": carefirst.US_NPI_SYSTEM, "value": "1234567890"},
            {"system": carefirst.CAREFIRST_PRN_SYSTEM, "value": "1234567893"},
        ],
        "name": [{"family": "Fallback", "given": ["Valid"]}],
    }
    _, parsed_fallback = directory.parse_fhir_resource(carefirst.DSNP.source_id, invalid_npi_with_valid_prn_by_field)
    assert parsed_fallback["npi"] == 1234567893

    valid_npi_with_different_prn_by_field = {
        "resourceType": "Practitioner",
        "id": "prac-good-npi",
        "active": True,
        "identifier": [
            {"system": carefirst.US_NPI_SYSTEM, "value": "1447528328"},
            {"system": carefirst.CAREFIRST_PRN_SYSTEM, "value": "1234567893"},
        ],
        "name": [{"family": "Explicit", "given": ["Wins"]}],
    }
    _, parsed_explicit = directory.parse_fhir_resource(carefirst.DSNP.source_id, valid_npi_with_different_prn_by_field)
    assert parsed_explicit["npi"] == 1447528328
