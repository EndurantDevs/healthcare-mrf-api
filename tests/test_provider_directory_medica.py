# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Medica public FHIR directory transport, normalization, partitioning, and reference closure."""

from __future__ import annotations

import base64
import contextlib
import functools
import importlib
import json
import re
import time
from types import SimpleNamespace
from urllib.parse import parse_qsl, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_medica as medica
from process import provider_directory_medica_partition as medica_partition
from process import provider_directory_medica_plan as medica_plan
from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_uhc_scan as uhc_scan
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest

directory = importlib.import_module("process.provider_directory_fhir")
BASE = medica.API_BASE
SOURCE_ID = medica.SOURCE_ID
EXPECTED_ENDPOINT_ID = medica.ENDPOINT_ID
FHIR_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")


@pytest.fixture(autouse=True)
def reset_medica_state():
    medica.clear_token_cache()
    medica_partition.clear_runtimes()
    yield
    medica.clear_token_cache()
    medica_partition.clear_runtimes()


@pytest.fixture
def carrier_seed():
    return next(
        seed_row for seed_row in directory.source_selection.configured_seed_rows() if seed_row["api_base"] == BASE
    )


@pytest.fixture
def carrier_source(carrier_seed):
    return directory._source_row_from_seed(carrier_seed)


def _fake_jwt(exp_offset_seconds: float = 900.0) -> str:
    header = base64.urlsafe_b64encode(b'{"alg":"HS256"}').rstrip(b"=").decode("ascii")
    body = json.dumps({"exp": int(time.time() + exp_offset_seconds)}).encode("utf-8")
    encoded_body = base64.urlsafe_b64encode(body).rstrip(b"=").decode("ascii")
    return f"{header}.{encoded_body}.sig"


def _bundle(resources: list[dict], *, total: int | None = None, next_url: str | None = None) -> dict:
    bundle_by_field: dict = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [{"resource": item, "fullUrl": f"{BASE}/{item['resourceType']}/{item['id']}"} for item in resources],
    }
    if total is not None:
        bundle_by_field["total"] = total
    if next_url is not None:
        bundle_by_field["link"] = [{"relation": "next", "url": next_url}]
    return bundle_by_field


def _sample_role(rid: str, nets: list[str], prac_id: str, loc_id: str) -> dict:
    return {
        "resourceType": "PractitionerRole",
        "id": rid,
        "active": True,
        "practitioner": {"reference": f"Practitioner/{prac_id}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "extension": [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": f"Organization/{net}"},
            }
            for net in nets
        ],
    }


class _FakePartitionHarness:
    def __init__(self, handler, saved=None, *, cancel_error=None):
        self.handler = handler
        self.saved = saved
        self.cancel_error = cancel_error
        self.cancel_checks: list[tuple[object, object]] = []
        self.persisted_records: list[tuple[str, str]] = []
        self.cursor_keys: list[str | None] = []
        self.urls: list[str] = []
        self.context = directory.PaginationCheckpointContext(
            canonical_api_base=BASE,
            source_scope_hash="synthetic_medica_scope",
            source_ids=(SOURCE_ID,),
            owner_run_id="synthetic_medica_run",
            acquisition_root_run_id="synthetic_medica_run",
            dataset_id="synthetic_medica_dataset",
        )

    async def save(
        self,
        _ctx,
        _resource_type,
        *,
        next_url,
        pages_processed,
        rows_processed,
        recent_url_hashes,
        completeness=None,
    ):
        self.saved = directory.PaginationResumeState(
            next_url,
            pages_processed,
            rows_processed,
            tuple(recent_url_hashes),
            complete=next_url is None,
            completeness=completeness,
        )

    async def check_cancel(self, cancel_ctx, cancel_task):
        self.cancel_checks.append((cancel_ctx, cancel_task))
        if self.cancel_error is not None:
            raise self.cancel_error

    async def persist(self, model, resource_rows):
        resource_type = directory.RESOURCE_TYPES_BY_MODEL[model]
        for resource_row in resource_rows:
            self.persisted_records.append((resource_type, resource_row["resource_id"]))
        return len(resource_rows)

    async def fetch(self, _source_record, url, *, timeout):
        _ = timeout
        self.urls.append(url)
        self.cursor_keys.append(source_proxy.PARTITION_CURSOR_KEY.get())
        return self.handler(url)

    def install(self, monkeypatch):
        @contextlib.asynccontextmanager
        async def noop_tx(_db, *, schema=None):
            _ = schema
            yield

        monkeypatch.setattr(directory, "source_checkpoint_transaction", noop_tx)
        monkeypatch.setattr(directory, "_save_pagination_checkpoint", self.save)
        monkeypatch.setattr(directory, "_fetch_source_json", self.fetch)
        monkeypatch.setattr(directory, "_raise_if_resource_import_cancelled", self.check_cancel)
        monkeypatch.setattr(medica_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
        monkeypatch.setattr(medica_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.0, 0.0))


class _OrgScanStub:
    def __init__(self) -> None:
        self.prvgrp_tail_calls = 0

    def __call__(self, url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        org_type = params_by_name.get("type")
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        count = int(params_by_name.get("_count", "100"))
        if org_type == "ntwk":
            net_org_by_field = {
                "resourceType": "Organization",
                "id": "network-CNAT",
                "active": True,
                "type": [{"coding": [{"code": "ntwk"}]}],
                "name": "Choice National",
                "partOf": {"reference": "Organization/insurer-MEDICAHEALTHPLANS_I"},
            }
            return 200, _bundle([net_org_by_field], total=1), None, 50
        if org_type == "payer":
            payer_org_by_field = {
                "resourceType": "Organization",
                "id": "insurer-MEDICAHEALTHPLANS_I",
                "active": True,
                "type": [{"coding": [{"code": "payer"}]}],
                "name": "Medica",
            }
            return 200, _bundle([payer_org_by_field], total=1), None, 50
        if org_type == "prvgrp":
            return self._handle_prvgrp(count, offset)
        if org_type == "fac":
            fac_by_field = {"resourceType": "Organization", "id": "org-f1", "active": True, "name": "Fac 1"}
            return 200, _bundle([fac_by_field], total=1), None, 40
        return 404, None, None, 20

    def _handle_prvgrp(self, count: int, offset: int):
        pg1_by_field = {"resourceType": "Organization", "id": "org-p1", "active": True, "name": "PG 1"}
        pg2_by_field = {"resourceType": "Organization", "id": "org-p2", "active": True, "name": "PG 2"}
        if count == 1 and offset == 0:
            return 200, _bundle([pg1_by_field], total=3), None, 40
        if offset == 0:
            next_url = "/v1/fhir/Organization?type=prvgrp&_count=2&_getpagesoffset=2"
            return 200, _bundle([pg1_by_field, pg2_by_field], total=3, next_url=next_url), None, 60
        self.prvgrp_tail_calls += 1
        elapsed = 5200 if self.prvgrp_tail_calls == 1 else 80
        return 200, _bundle([], total=0), None, elapsed


def _affiliation_stub(url: str):
    params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
    offset = int(params_by_name.get("_getpagesoffset", "0"))
    count = int(params_by_name.get("_count", "100"))
    if count == 1 and offset == 0:
        first_oa_by_field = {"resourceType": "OrganizationAffiliation", "id": "oa-1", "active": True}
        return 200, _bundle([first_oa_by_field], total=2), None, 40
    if offset == 0:
        entries = [
            {
                "resourceType": "OrganizationAffiliation",
                "id": "oa-1",
                "active": True,
                "organization": {"reference": "Organization/org-1"},
                "participatingOrganization": {"reference": "Organization/org-1"},
                "location": [{"reference": "Location/loc-1"}],
                "network": [{"reference": "Organization/network-CNAT"}],
            },
            {
                "resourceType": "OrganizationAffiliation",
                "id": "oa-2",
                "active": True,
                "organization": {"reference": "Organization/org-1"},
                "participatingOrganization": {"reference": "Organization/org-1"},
                "location": [{"reference": "Location/loc-2"}],
                "network": [{"reference": "Organization/network-CNAT"}],
            },
            {"resourceType": "Organization", "id": "org-1", "active": True, "name": "Org 1"},
            {"resourceType": "Location", "id": "loc-1", "status": "active", "name": "Loc 1"},
            {"resourceType": "Location", "id": "loc-2", "status": "active", "name": "Loc 2"},
        ]
        return 200, _bundle(entries, total=2), None, 80
    return 200, _bundle([], total=2), None, 40


class _UnfilteredRoleScanStub:
    def __init__(self) -> None:
        self.tail_empty_calls = 0

    def __call__(self, url: str):
        parsed = urlsplit(url)
        params_by_name = dict(parse_qsl(parsed.query, keep_blank_values=True))
        assert "network" not in params_by_name
        count = int(params_by_name.get("_count", "100"))
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        if count == 1 and offset == 0:
            return 200, _bundle([_sample_role("pr-1", ["network-CNAT"], "p-1", "l-1")], total=4), None, 40
        if offset == 0:
            first_entries = [
                _sample_role("pr-1", ["network-CNAT"], "p-1", "l-1"),
                _sample_role("pr-2", ["network-CNAT"], "p-2", "l-2"),
                {"resourceType": "Practitioner", "id": "p-1", "active": True, "name": [{"family": "One"}]},
                {"resourceType": "Practitioner", "id": "p-2", "active": True, "name": [{"family": "Two"}]},
                {"resourceType": "Location", "id": "l-1", "status": "active", "name": "L1"},
                {"resourceType": "Location", "id": "l-2", "status": "active", "name": "L2"},
            ]
            next_url = "/v1/fhir/PractitionerRole?_count=2&_getpagesoffset=2"
            return 200, _bundle(first_entries, total=4, next_url=next_url), None, 60
        if offset == 2:
            second_entries = [
                _sample_role("pr-3", ["network-DEAN"], "p-3", "l-3"),
                _sample_role("pr-4", ["network-P360"], "p-4", "l-4"),
                {"resourceType": "Practitioner", "id": "p-3", "active": True, "name": [{"family": "Three"}]},
                {"resourceType": "Practitioner", "id": "p-4", "active": True, "name": [{"family": "Four"}]},
                {"resourceType": "Location", "id": "l-3", "status": "active", "name": "L3"},
                {"resourceType": "Location", "id": "l-4", "status": "active", "name": "L4"},
            ]
            next_url = "/v1/fhir/PractitionerRole?_count=2&_getpagesoffset=4"
            return 200, _bundle(second_entries, total=4, next_url=next_url), None, 80
        self.tail_empty_calls += 1
        return 200, _bundle([], total=4), None, 5200


def test_baked_seed_and_catalog_match_a6_profile(carrier_seed, carrier_source):
    entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == "medica"
    )
    assert entry["source_ids"] == [carrier_source["source_id"]] == [SOURCE_ID]
    assert entry["canonical_base"] == carrier_source["canonical_api_base"] == BASE
    assert entry["resource_profile"] == "A6"
    assert entry["resources"] == list(medica.RESOURCES)
    assert entry["runnable"] and entry["profile_enabled"]
    assert carrier_source["auth_type"] == "none" and not carrier_source["requires_registration"]
    assert carrier_source["plan_name"] is None
    assert directory._source_seed_override(carrier_seed) is None
    assert not directory._is_manual_only_source(carrier_source)
    assert directory._resource_acquisition_blocked_reason(carrier_source, entry["resources"]) is None
    directory._assert_resource_acquisition_allowed(carrier_source, entry["resources"])
    endpoint = directory._provider_directory_api_endpoint_row(carrier_source)
    assert endpoint is not None and endpoint["endpoint_id"] == EXPECTED_ENDPOINT_ID
    assert next(manifest_item for manifest_item in load_manifest()["entries"] if manifest_item["entry_id"] == "medica")[
        "resources"
    ] == list(medica.RESOURCES)


def test_page_counts_timeouts_checkpoint_allowlist_and_request_concurrency(monkeypatch, carrier_source):
    monkeypatch.delenv(medica.CONCURRENCY_ENV, raising=False)
    assert BASE in directory.PAGINATION_CHECKPOINT_API_BASES
    assert directory.source_selection.requires_verified_session(directory, carrier_source) is True
    assert directory._source_request_interval_seconds(carrier_source) == 0.05
    assert directory._expected_nonempty_resource_types(carrier_source) == set(medica.CRAWLED_RESOURCES)
    assert directory._source_resource_fetch_order(carrier_source, list(medica.CRAWLED_RESOURCES)) == list(
        medica.CRAWLED_RESOURCES
    )
    assert directory._endpoint_dataset_selected_resources([carrier_source], list(medica.RESOURCES)) == sorted(
        medica.CRAWLED_RESOURCES
    )
    for resource in medica.CRAWLED_RESOURCES:
        assert directory._source_resource_page_count(carrier_source, resource, 1000) == medica.PAGE_COUNT
        assert directory._source_resource_timeout(carrier_source, resource, 30) == medica.REQUEST_TIMEOUT_SECONDS
    assert medica.request_concurrency(directory, [carrier_source]) >= medica.DEFAULT_CONCURRENCY + 8


def test_parse_fhir_resource_normalizes_insurer_id_coordinates_and_address_text():
    plan_by_field = {
        "resourceType": "InsurancePlan",
        "id": "insuranceplan-736UMA",
        "status": "active",
        "name": "Medica Sample Plan",
        "ownedBy": {"reference": "Organization/insurer-MEDICAHEALTHPLANS_I"},
        "administeredBy": {"reference": "Organization/insurer-MEDICAHEALTHPLANS_I"},
        "network": [{"reference": "Organization/network-CNAT"}],
    }
    parsed_plan = directory.parse_fhir_resource(
        SOURCE_ID, plan_by_field, resource_url=f"{BASE}/InsurancePlan/insuranceplan-736UMA"
    )
    assert parsed_plan is not None
    plan_model, plan_row = parsed_plan
    assert plan_model is directory.ProviderDirectoryInsurancePlan
    norm_insurer_id = medica.normalize_id("insurer-MEDICAHEALTHPLANS_I")
    assert FHIR_ID_RE.fullmatch(norm_insurer_id)
    assert medica.raw_id_for_fetch(norm_insurer_id) == "insurer-MEDICAHEALTHPLANS_I"
    assert plan_row["owned_by_ref"] == f"Organization/{norm_insurer_id}"
    assert plan_row["administered_by_ref"] == f"Organization/{norm_insurer_id}"
    assert plan_row["network_refs"] == ["Organization/network-CNAT"]
    assert plan_by_field["ownedBy"]["reference"] == "Organization/insurer-MEDICAHEALTHPLANS_I"

    location_by_field = {
        "resourceType": "Location",
        "id": "location-100-200",
        "status": "active",
        "name": "Medica Clinic",
        "address": {
            "text": "401 Carlson Pkwy Address(address1=401 Carlson Pkwy, city=Minnetonka, state=MN)",
            "line": ["401 Carlson Pkwy"],
            "city": "Minnetonka",
            "state": "MN",
            "postalCode": "55305",
        },
        "position": {"latitude": -93.4592, "longitude": 44.9701},
    }
    parsed_loc = directory.parse_fhir_resource(
        SOURCE_ID, location_by_field, resource_url=f"{BASE}/Location/location-100-200"
    )
    assert parsed_loc is not None
    loc_model, loc_row = parsed_loc
    assert loc_model is directory.ProviderDirectoryLocation
    assert float(loc_row["latitude"]) == pytest.approx(44.9701)
    assert float(loc_row["longitude"]) == pytest.approx(-93.4592)
    assert loc_row["addresses"][0]["text"] == "401 Carlson Pkwy"
    assert location_by_field["position"] == {"latitude": -93.4592, "longitude": 44.9701}

    normal_pos_by_field = {"latitude": 44.9701, "longitude": -93.4592}
    assert medica._normalize_location_position(normal_pos_by_field) is normal_pos_by_field
    other_res, other_url = medica.normalize_resource_and_url(
        "pdfhir_other", location_by_field, "https://example.test/Location/1"
    )
    assert other_res is location_by_field and other_url == "https://example.test/Location/1"


def test_resolved_next_url_rewrites_healthsparq_links_and_rejects_untrusted(carrier_source):
    current = f"{BASE}/InsurancePlan?_count=100"
    rewritten = directory._resolved_fhir_next_url(
        carrier_source, current, "/v1/fhir/InsurancePlan?_count=100&_getpagesoffset=100"
    )
    assert rewritten == f"{BASE}/InsurancePlan?_count=100&_getpagesoffset=100"
    internal_host = directory._resolved_fhir_next_url(
        carrier_source,
        f"{BASE}/Organization?_count=100&type=fac",
        "https://provider-fhir-service.prd2.healthsparq.com/v1/fhir/Organization?_count=100&_getpagesoffset=100&type=fac",
    )
    assert internal_host == f"{BASE}/Organization?_count=100&_getpagesoffset=100&type=fac"
    for bad_link in (
        "/v1/fhir/Organization?_count=100",
        "https://evil.example/v1/fhir/InsurancePlan?_count=100",
        "http://medica.healthsparq.com/v1/fhir/InsurancePlan?_count=100",
        "/v1/fhir/../InsurancePlan?_count=100",
        "/v1/fhir/InsurancePlan?_count=100#frag",
        "/v1/fhir/InsurancePlan",
    ):
        with pytest.raises(ValueError, match="untrusted_medica_pagination_link"):
            medica.resolved_next_url(BASE, current, bad_link)


@pytest.mark.asyncio
async def test_fetch_json_caches_public_subject_token_and_refreshes_on_401(monkeypatch, carrier_source):
    tokens = [_fake_jwt(900.0), _fake_jwt(1200.0)]
    token_calls: list[str] = []
    seen_headers: list[dict[str, str]] = []
    responses = [
        (200, {"resourceType": "Bundle", "entry": []}, None, 40),
        (401, {"issue": [{"code": "login"}]}, None, 30),
        (200, {"resourceType": "Bundle", "entry": []}, None, 50),
    ]

    class _FakeResp:
        def __init__(self, token: str):
            self.status = 201
            self.headers = {"Subject-Token": token}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class _FakeSession:
        closed = False

        def post(self, url, **kwargs):
            token_calls.append(url)
            assert json.loads(kwargs["data"].decode("utf-8")) == {
                "insurerCode": "MEDICAHEALTHPLANS_I",
                "brandCode": "MEDICAHEALTHPLANS",
            }
            return _FakeResp(tokens.pop(0))

    async def fake_fetch_session(_session, _url, **kwargs):
        seen_headers.append(dict(kwargs.get("extra_headers") or {}))
        return responses.pop(0)

    monkeypatch.setattr(directory, "_fetch_json_with_source_session", fake_fetch_session)
    token_ctx = directory._SOURCE_HTTP_SESSION.set(_FakeSession())
    try:
        r1 = await medica.fetch_json(directory, carrier_source, f"{BASE}/InsurancePlan?_count=1", timeout=10)
        assert r1[:3] == (200, {"resourceType": "Bundle", "entry": []}, None)
        assert len(token_calls) == 1
        r2 = await medica.fetch_json(directory, carrier_source, f"{BASE}/InsurancePlan?_count=1", timeout=10)
        assert r2[:3] == (200, {"resourceType": "Bundle", "entry": []}, None)
        assert r2[3] == 80
        assert len(token_calls) == 2
        assert seen_headers[0]["Subject-Token"] == seen_headers[1]["Subject-Token"]
        assert seen_headers[2]["Subject-Token"] != seen_headers[1]["Subject-Token"]
    finally:
        directory._SOURCE_HTTP_SESSION.reset(token_ctx)


@pytest.mark.asyncio
async def test_fetch_json_reports_token_unavailable(monkeypatch, carrier_source):
    async def fake_request_token(_directory, _timeout):
        return None, 0.0

    monkeypatch.setattr(medica, "_request_public_token", fake_request_token)
    outcome = await medica.fetch_json(directory, carrier_source, f"{BASE}/InsurancePlan?_count=1", timeout=10)
    assert outcome == (None, None, "medica_public_token_unavailable", 0)


@pytest.mark.asyncio
async def test_organization_scan_seeds_payer_and_networks_and_handles_false_empty(monkeypatch, carrier_source):
    monkeypatch.setenv(medica.CONCURRENCY_ENV, "2")
    monkeypatch.setattr(medica, "WINDOW_SIZE", 2)
    monkeypatch.setattr(medica, "PAGE_COUNT", 2)
    org_stub = _OrgScanStub()
    harness = _FakePartitionHarness(org_stub)
    harness.install(monkeypatch)
    fetch_outcome = await medica_partition.maybe_fetch_resource_rows(
        directory,
        source_record=carrier_source,
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Organization?_count=100",
        resume_state=None,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-1",
        row_batch_handler=harness.persist,
        cancel_ctx={"run_id": "run-1"},
        cancel_task={"run_id": "run-1", "importer": "provider-directory-fhir"},
    )
    assert fetch_outcome is not None and fetch_outcome.complete is True and fetch_outcome.error is None
    assert harness.saved is not None and harness.saved.complete is True
    assert harness.cancel_checks
    assert org_stub.prvgrp_tail_calls == 3
    org_ids = {rid for rt, rid in harness.persisted_records if rt == "Organization"}
    assert org_ids == {
        "network-CNAT",
        medica.normalize_id("insurer-MEDICAHEALTHPLANS_I"),
        "org-p1",
        "org-p2",
        "org-f1",
    }


@pytest.mark.asyncio
async def test_affiliation_scan_harvests_included_locations_and_organizations(monkeypatch, carrier_source):
    monkeypatch.setenv(medica.CONCURRENCY_ENV, "2")
    monkeypatch.setattr(medica, "WINDOW_SIZE", 2)
    monkeypatch.setattr(medica, "PAGE_COUNT", 2)
    harness = _FakePartitionHarness(_affiliation_stub)
    harness.install(monkeypatch)
    fetch_outcome = await medica_partition.maybe_fetch_resource_rows(
        directory,
        source_record=carrier_source,
        resource_type="OrganizationAffiliation",
        model=directory.ProviderDirectoryOrganizationAffiliation,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/OrganizationAffiliation?_count=100",
        resume_state=None,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-1",
        row_batch_handler=harness.persist,
    )
    assert fetch_outcome is not None and fetch_outcome.complete is True
    assert set(harness.persisted_records) == {
        ("OrganizationAffiliation", "oa-1"),
        ("OrganizationAffiliation", "oa-2"),
        ("Organization", "org-1"),
        ("Location", "loc-1"),
        ("Location", "loc-2"),
    }


def test_build_offset_partitions_shrinks_windows_past_deep_threshold():
    partitions = medica.build_offset_partitions(
        prefix="pr",
        ceiling=3_700_000,
        window_size=25_000,
        deep_threshold=1_500_000,
        deep_window_size=10_000,
    )
    assert len(partitions) == 60 + 220
    assert partitions[0]["st"] == 0 and partitions[0]["en"] == 25_000
    assert partitions[60]["st"] == 1_500_000 and partitions[60]["en"] == 1_510_000
    assert partitions[-1]["st"] == 3_690_000 and partitions[-1]["en"] is None
    assert all("n" not in part and "t" not in part for part in partitions)


@pytest.mark.asyncio
async def test_role_scan_uses_unfiltered_offset_windows_and_resumes_from_checkpoint(monkeypatch, carrier_source):
    monkeypatch.setenv(medica.CONCURRENCY_ENV, "2")
    monkeypatch.setattr(medica, "WINDOW_SIZE", 2)
    monkeypatch.setattr(medica, "PAGE_COUNT", 2)
    role_stub = _UnfilteredRoleScanStub()
    harness = _FakePartitionHarness(role_stub)
    harness.install(monkeypatch)
    fetch_outcome = await medica_partition.maybe_fetch_resource_rows(
        directory,
        source_record=carrier_source,
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-1",
        row_batch_handler=harness.persist,
    )
    assert fetch_outcome is not None and fetch_outcome.complete is True
    plan = harness.saved.completeness[medica.PARTITION_PLAN_KEY]
    assert [part["id"] for part in plan["partitions"]] == ["pr:w0", "pr:w1"]
    assert all("n" not in part for part in plan["partitions"])
    assert role_stub.tail_empty_calls == 2
    assert {rid for rt, rid in harness.persisted_records if rt == "PractitionerRole"} == {
        "pr-1",
        "pr-2",
        "pr-3",
        "pr-4",
    }
    assert {rid for rt, rid in harness.persisted_records if rt == "Practitioner"} == {"p-1", "p-2", "p-3", "p-4"}
    assert {rid for rt, rid in harness.persisted_records if rt == "Location"} == {"l-1", "l-2", "l-3", "l-4"}

    harness.urls.clear()
    resumed = await medica_partition.maybe_fetch_resource_rows(
        directory,
        source_record=carrier_source,
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/PractitionerRole?_count=100",
        resume_state=harness.saved,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-2",
        row_batch_handler=harness.persist,
    )
    assert resumed is not None and resumed.complete is True and harness.urls == []


async def _fake_stored_rows(_dir, _ds, resource_type):
    for idx in range(2 if resource_type == "Location" else 1):
        yield {"resource_id": f"{resource_type.lower()}-{idx}"}


async def _fake_repair_fetch(_source, url, *, timeout):
    _ = timeout
    if url.endswith("/Organization/insurer-MEDICAHEALTHPLANS_I"):
        org_by_field = {
            "resourceType": "Organization",
            "id": "insurer-MEDICAHEALTHPLANS_I",
            "active": True,
            "name": "Medica",
        }
        return 200, org_by_field, None, 30
    if url.endswith("/Practitioner/prac-miss"):
        prac_by_field = {
            "resourceType": "Practitioner",
            "id": "prac-miss",
            "active": True,
            "name": [{"family": "Doe"}],
        }
        return 200, prac_by_field, None, 30
    if url.endswith("/Location/loc-404"):
        return 404, None, None, 20
    return 503, None, None, 20


@pytest.mark.asyncio
async def test_close_references_repairs_missing_nodes_and_fails_on_unresolved(monkeypatch, carrier_source):
    source_by_field = {**carrier_source, "_endpoint_dataset_id": "ds-medica"}
    persisted_rows: list[tuple[str, str]] = []
    norm_insurer = medica.normalize_id("insurer-MEDICAHEALTHPLANS_I")
    missing_rounds = [
        [("Organization", norm_insurer), ("Practitioner", "prac-miss"), ("Location", "loc-404")],
        [],
    ]

    async def fake_missing(_dir, _ds, _fields):
        return missing_rounds.pop(0) if missing_rounds else []

    async def fake_persist(model, batch_rows):
        rt = directory.RESOURCE_TYPES_BY_MODEL[model]
        for batch_row in batch_rows:
            persisted_rows.append((rt, batch_row["resource_id"]))
        return len(batch_rows)

    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(uhc_scan, "missing_references", fake_missing)
    monkeypatch.setattr(uhc_scan, "_stored_rows", _fake_stored_rows)
    monkeypatch.setattr(directory, "_fetch_source_json", _fake_repair_fetch)
    monkeypatch.setattr(medica, "REPAIR_RETRY_DELAYS", (0.0,))

    diagnostics_by_type = {rt: {"complete": True, "collection_complete": True} for rt in medica.CRAWLED_RESOURCES}
    counts_by_type: dict[str, int] = {rt: 1 for rt in medica.CRAWLED_RESOURCES}
    await uhc_scan.close_references(
        directory, source_by_field, fake_persist, diagnostics_by_type, counts_by_type, timeout=30, run_id="run-1"
    )
    assert set(persisted_rows) == {("Organization", norm_insurer), ("Practitioner", "prac-miss")}
    assert counts_by_type["Practitioner"] == 1 and counts_by_type["Location"] == 2
    assert all("error" not in diag for diag in diagnostics_by_type.values())
    assert diagnostics_by_type["PractitionerRole"]["medica_acquisition"]["confirmed_not_found"] == 1

    missing_rounds[:] = [[("Practitioner", "prac-503")]]
    failed_diagnostics_by_type = {
        rt: {"complete": True, "collection_complete": True} for rt in medica.CRAWLED_RESOURCES
    }
    await medica.close_references(
        directory, source_by_field, fake_persist, failed_diagnostics_by_type, {}, timeout=30, run_id="run-2"
    )
    assert all(diag.get("error") == medica.REFERENCE_REPAIR_ERROR for diag in failed_diagnostics_by_type.values())


def test_partition_plan_validation():
    """Reject malformed partition plans while accepting valid offset windows."""
    plan_by_field = {
        "version": 1,
        "resource_type": "Organization",
        "page_count": 100,
        "partitions": medica.build_offset_partitions(prefix="org-fac", org_type="fac", ceiling=30_000),
    }
    assert medica.validate_partition_plan(plan_by_field, "Organization", 100) is plan_by_field
    for bad_plan in (
        {"version": 2, "resource_type": "Organization", "page_count": 100, "partitions": plan_by_field["partitions"]},
        {"version": 1, "resource_type": "Organization", "page_count": 101, "partitions": plan_by_field["partitions"]},
        {"version": 1, "resource_type": "Organization", "page_count": 100, "partitions": []},
        {
            "version": 1,
            "resource_type": "Organization",
            "page_count": 100,
            "partitions": [{"id": "p0", "s": "a", "st": 0, "en": None, "o": 0, "p": 0, "r": 0, "t": "bad"}],
        },
    ):
        with pytest.raises(ValueError, match="medica_partition_plan_invalid"):
            medica.validate_partition_plan(bad_plan, "Organization", 100)


def test_compact_v2_fast_path_detection(monkeypatch, carrier_source):
    """Enable off-lock compact-v2 pre-prep only on live deferred source-storage runs."""

    class _FakeRunner:
        options = SimpleNamespace(
            deferred_materialization=True,
            stale_cleanup=False,
            linked_resource_limit=0,
            scan_role_reverse_lookup_planned=False,
        )
        group_key = "grp-1"

        async def persist_batch(self, _rt, _model, _rows):
            return 0

        async def partial_progress(self, _group, _rt, _count):
            return None

    fake_runner = _FakeRunner()
    ctx = SimpleNamespace(
        dataset_id="ds-1",
        endpoint_id="ep-1",
        acquisition_root_run_id="root-1",
        source_ids=(SOURCE_ID,),
    )
    req = SimpleNamespace(
        source_record=carrier_source,
        retain_rows=False,
        row_batch_handler=functools.partial(fake_runner.persist_batch, "PractitionerRole"),
        checkpoint_context=ctx,
    )
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: False)
    assert medica_plan.detect_compact_v2_fast_path(directory, req) is None
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(
        directory,
        "_endpoint_dataset_write_scope",
        lambda _rec: SimpleNamespace(dataset_id="ds-1", resource_hash_contract="v4", semantic_projection_as_of=None),
    )
    fast_path = medica_plan.detect_compact_v2_fast_path(directory, req)
    assert fast_path is not None and fast_path.dataset_id == "ds-1" and fast_path.endpoint_id == "ep-1"


@pytest.mark.asyncio
async def test_partition_runner_propagates_cancellation_from_dict_context(monkeypatch, carrier_source):
    """Honor dict cancel_ctx/cancel_task via _raise_if_resource_import_cancelled."""
    harness = _FakePartitionHarness(_affiliation_stub, cancel_error=directory.ImportCancelledError("cancelled"))
    harness.install(monkeypatch)
    with pytest.raises(directory.ImportCancelledError, match="cancelled"):
        await medica_partition.maybe_fetch_resource_rows(
            directory,
            source_record=carrier_source,
            resource_type="OrganizationAffiliation",
            model=directory.ProviderDirectoryOrganizationAffiliation,
            checkpoint_context=harness.context,
            checkpoint_start_url=f"{BASE}/OrganizationAffiliation?_count=100",
            resume_state=None,
            page_count=2,
            timeout=30,
            deadline_at=None,
            run_id="run-cancel",
            row_batch_handler=harness.persist,
            cancel_ctx={"run_id": "run-cancel"},
            cancel_task={"run_id": "run-cancel", "importer": "provider-directory-fhir"},
        )
    assert harness.cancel_checks == [
        ({"run_id": "run-cancel"}, {"run_id": "run-cancel", "importer": "provider-directory-fhir"})
    ]
    assert harness.urls == []


def test_medica_completion_keeps_latest_observation_on_replay(monkeypatch):
    """Keep the newest observation when concurrent partitions or replays emit differing node fields."""
    from process import provider_directory_generic_source_completion as completion

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: False)
    medica_candidate = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=SimpleNamespace(canonical_api_base=f"{BASE}/"),
    )
    assert completion._uses_latest_observation_merge(directory, medica_candidate) is True

    unrelated_candidate = SimpleNamespace(
        source_ids=("pdfhir_unrelated",),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=SimpleNamespace(canonical_api_base="https://other.example.test/fhir"),
    )
    assert completion._uses_latest_observation_merge(directory, unrelated_candidate) is False

    _, merge = completion._resource_callbacks(directory, medica_candidate)
    for resource_type, resource_id in (
        ("Organization", "organization-1"),
        ("Practitioner", "practitioner-1"),
    ):
        earlier_by_field = {
            "resource_type": resource_type,
            "resource_id": resource_id,
            "payload_hash": "a" * 64,
            "payload_json": {"id": resource_id, "variant": "fac"},
        }
        later_by_field = {
            "resource_type": resource_type,
            "resource_id": resource_id,
            "payload_hash": "b" * 64,
            "payload_json": {"id": resource_id, "variant": "prvgrp"},
        }
        assert merge(earlier_by_field, later_by_field) is later_by_field

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: True)
    assert completion._uses_latest_observation_merge(directory, medica_candidate) is False
