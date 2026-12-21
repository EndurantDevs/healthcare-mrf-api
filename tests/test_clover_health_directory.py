# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synthetic two-contract FHIR collections, retained progress and typed membership."""

import hashlib
import importlib
import json
from collections import Counter
from datetime import date
from types import SimpleNamespace

import pytest

from api import provider_directory_sources as catalog
from api.provider_directory_source_worker import ROUTES_ENV
from process import clover_health_directory_capture as bundles
from process import provider_directory_publisher_shards as publisher
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as selection
from process.clover_health_directory_integration import CLOVER_BY_YEAR
from process.network_fhir_typed_contract import uses_primary_organization_affiliation
from process.network_fhir_typed_source import _raw_projection

_RELEASE = "00000000-0000-4000-8000-000000000001"
_EXTENSION = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
_NPI = "http://hl7.org/fhir/sid/us-npi"


def _entry(family, resource_id, **fields):
    return {
        "fullUrl": f"https://www.cloverhealth.com/provider-directory/fhir/{family}/{resource_id}",
        "resource": {"resourceType": family, "id": resource_id, **fields},
    }


def _bundle(*entries):
    return {"resourceType": "Bundle", "type": "collection", "entry": list(entries)}


def _documents(adapter):
    root = adapter.ENDPOINT_SCOPE
    shard = f"{root}/{_RELEASE}/providers-00001.json"
    shared = _bundle(
        _entry("Location", "site", status="active"),
        _entry("Practitioner", "clinician", active=True, identifier=[{"system": _NPI, "value": "1234567893"}]),
        _entry("Organization", "facility", active=True, identifier=[{"system": _NPI, "value": "1999999984"}]),
        _entry(
            "PractitionerRole",
            "role",
            active=True,
            practitioner={"reference": "Practitioner/clinician"},
            location=[{"reference": "Location/site"}],
            extension=[{"url": _EXTENSION, "valueReference": {"reference": "Organization/network-a"}}],
        ),
        _entry(
            "OrganizationAffiliation",
            "affiliation",
            active=True,
            organization={"reference": "Organization/facility"},
            location=[{"reference": "Location/site"}],
            network=[{"reference": "Organization/network-b"}],
        ),
    )
    for identifier in ("network-a", "network-b"):
        shared["entry"].append(_entry("Organization", identifier, active=True, type=[{"coding": [{"code": "ntwk"}]}]))
    documents_by_url = {shard: shared}
    for contract, network in (("H5141", "network-a"), ("H8010", "network-b")):
        plans = f"{root}/{_RELEASE}/{contract}-00001.json"
        documents_by_url[f"{root}/{contract}/index.json"] = {"provider_urls": [shard, plans]}
        documents_by_url[plans] = _bundle(
            _entry("Organization", contract, name="Test payer"),
            _entry(
                "InsurancePlan",
                f"plan-{contract}",
                status="active",
                identifier=[{"system": "http://cms.gov/medicare/ma-plan-id", "value": f"{contract}-001-000"}],
                period={"start": f"{adapter.year}-01-01", "end": f"{adapter.year}-12-31"},
                ownedBy={"reference": f"Organization/{contract}"},
                network=[{"reference": f"Organization/{network}"}],
            ),
        )
    return documents_by_url


class _Response:
    def __init__(self, value):
        self.body = json.dumps(value).encode()
        self.content = self
        self.content_type = "application/json"
        self.content_length = len(self.body)
        self.headers = {"ETag": f'"{hashlib.sha256(self.body).hexdigest()}"'}
        self.status = 200

    async def read(self, size):
        block, self.body = self.body[:size], self.body[size:]
        return block

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False


class _Session:
    def __init__(self, documents_by_url):
        self.documents_by_url = documents_by_url
        self.gets = Counter()
        self.heads = Counter()

    def head(self, url, *, allow_redirects):
        assert not allow_redirects
        self.heads[url] += 1
        return _Response(self.documents_by_url[url])

    def get(self, url, *, allow_redirects, headers=None):
        assert not allow_redirects
        self.gets[url] += 1
        response = _Response(self.documents_by_url[url])
        if not url.endswith("/index.json"):
            assert headers == {"If-Match": response.headers["ETag"]}
        return response

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False


@pytest.fixture
def setup_session(tmp_path, monkeypatch):
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(tmp_path))
    monkeypatch.setattr(publisher.tempfile, "gettempdir", lambda: "/other-temp-root")

    def build(adapter):
        session = _Session(_documents(adapter))
        monkeypatch.setattr(publisher, "session", lambda: session)
        return session

    return build


async def _check():
    return None


@pytest.mark.parametrize("year", [2026, 2027])
def test_named_year_scope_and_catalog(year):
    adapter = CLOVER_BY_YEAR[year]
    source_id = f"clover-health-{year}"
    scope = f"https://cdn.cloverhealth.com/provider-directory/{year}"
    source_by_field = adapter.source_row(None)
    assert source_by_field["source_id"] == source_id and source_by_field["api_base"] == scope
    assert source_by_field["auth_type"] == "none"
    directory = importlib.import_module("process.provider_directory_fhir")
    endpoint = directory._provider_directory_api_endpoint_row(source_by_field)
    assert endpoint["canonical_api_base"] == scope and endpoint["endpoint_id"]
    assert selection.search_directory_adapter(source_by_field) is adapter
    assert selection.requires_verified_session(None, source_by_field)
    assert selection.requested_directory_adapter([source_id], None, None) is adapter
    assert adapter.endpoint_contract()["year"] == year
    assert adapter.endpoint_contract()["contracts"] == ["H5141", "H8010"]
    checkpoint = SimpleNamespace(source_ids=(source_id,), canonical_api_base=scope, retry_of_run_id="previous")
    assert failure_control.retry_locator(checkpoint) is adapter
    task_by_field = {"provider_directory_endpoint_scope": scope, "import_resources": True, "probe": False}
    selection.require_directory_task(adapter, task_by_field, test_mode=False)
    selection.require_directory_acquisition(source_by_field, [source_id], bundles.RESOURCE_TYPES, True)
    with pytest.raises(ValueError, match="acquisition_mode_invalid"):
        selection.require_directory_task(adapter, {**task_by_field, "publish_after_acquisition": True}, test_mode=False)
    with pytest.raises(ValueError, match="full_deferred_acquisition_required"):
        selection.require_directory_acquisition(source_by_field, [source_id], ["Practitioner"], True)
    with pytest.raises(ValueError, match="single_source_required"):
        selection.requested_directory_adapter(["clover-health-2026", "clover-health-2027"], None, None)
    with pytest.raises(ValueError, match="source_identity_changed"):
        selection.search_directory_adapter({**source_by_field, "api_base": f"{scope}/other"})


def test_named_catalog_requires_exact_annual_routes(monkeypatch):
    monkeypatch.delenv(ROUTES_ENV, raising=False)
    assert not any(
        entry.get("owner_id") == "clover-health" for entry in catalog.provider_directory_source_catalog()["items"]
    )
    routes = [
        {
            "root_run_id": None,
            "source_id": f"clover-health-{year}",
            "endpoint_scope": f"https://cdn.cloverhealth.com/provider-directory/{year}",
            "image": "ghcr.io/example/worker@sha256:" + "a" * 64,
            "secret_name": "source-runtime",
        }
        for year in (2026, 2027)
    ]
    monkeypatch.setenv(ROUTES_ENV, json.dumps(routes))
    entries = [
        entry
        for entry in catalog.provider_directory_source_catalog()["items"]
        if entry.get("owner_id") == "clover-health"
    ]
    assert len(entries) == 2
    for route, entry in zip(routes, entries, strict=True):
        assert entry["entry_id"] == f"{route['source_id']}-provider-directory"
        assert entry["source_ids"] == [route["source_id"]]
        assert entry["canonical_base"] == route["endpoint_scope"]
        assert entry["resource_profile"] == "A6"
        assert entry["resources"] == [
            "InsurancePlan",
            "Location",
            "Organization",
            "OrganizationAffiliation",
            "Practitioner",
            "PractitionerRole",
        ]
        assert entry["classification"] == "acquisition" and entry["runnable"] is True
        assert entry["profile_enabled"] is False


def _assert_memberships(adapter, written_by_id):
    assert written_by_id["plan-H5141"]["plan_identifier"] == "H5141-001-000"
    assert written_by_id["plan-H8010"]["plan_identifier"] == "H8010-001-000"
    assert (
        written_by_id["role"]["network_refs"]
        == written_by_id["plan-H5141"]["network_refs"]
        == ["Organization/network-a"]
    )
    affiliation = written_by_id["affiliation"]
    assert affiliation["network_refs"] == written_by_id["plan-H8010"]["network_refs"] == ["Organization/network-b"]
    assert (
        affiliation["organization_ref"] == "Organization/facility"
        and affiliation["participating_organization_ref"] is None
    )
    projection_by_field = {
        "resource_type": "OrganizationAffiliation",
        "resource_id": "affiliation",
        "payload_hash": "a" * 64,
        "payload_json": json.dumps(affiliation, default=str),
        "site_id": None,
    }
    cells, checks = _raw_projection(
        projection_by_field,
        adapter.ENDPOINT_SCOPE,
        date(adapter.year, 1, 1),
        use_primary_org_fallback=uses_primary_organization_affiliation(adapter.SOURCE_ID),
    )
    assert cells[5] == "Organization/facility" and checks[3] == "facility"


@pytest.mark.parametrize("year", [2026, 2027])
@pytest.mark.asyncio
async def test_two_contracts_use_one_provider_shard_and_explicit_memberships(year, setup_session, monkeypatch):
    directory = importlib.import_module("process.provider_directory_fhir")
    adapter = CLOVER_BY_YEAR[year]
    origin = setup_session(adapter)
    scope = SimpleNamespace(enabled=lambda _: False, credentials={})
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: scope)
    monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _: None)
    monkeypatch.setattr(publisher.source_policy, "is_source_storage_required", lambda: False)
    checkpoint = SimpleNamespace(dataset_id="test", acquisition_root_run_id="initial", retry_of_run_id=None)
    source_by_field = {
        **adapter.source_row(None),
        "_pagination_checkpoint_context": checkpoint,
        "_endpoint_dataset_id": "test",
        "_resource_hash_contract": "test",
    }
    written_by_id = {}
    progress = []

    async def persist(_model, data):
        assert len(progress) == 3 and all(count == 2 for count in origin.heads.values())
        for record in data:
            written_by_id[record["resource_id"]] = record
        return len(data)

    import_summary = await adapter.import_group(
        directory,
        source_by_field,
        run_id="run",
        persist=persist,
        progress_callback=progress.append,
        cancel_check=_check,
    )
    assert import_summary[0] == [adapter.SOURCE_ID]
    assert import_summary[2] == dict.fromkeys(bundles.RESOURCE_TYPES, 1) | {"Organization": 5, "InsurancePlan": 2}
    assert [event["done"] for event in progress] == [1, 2, 3]
    assert {url: origin.gets[url] for url in origin.heads} == dict.fromkeys(origin.heads, 1)
    _assert_memberships(adapter, written_by_id)
    monkeypatch.setattr(publisher, "session", lambda: pytest.fail("completed capture must not be fetched again"))
    async with adapter.acquire_directory("initial", progress=None, cancel_check=_check, require_retained=True) as (
        _,
        proof,
    ):
        assert proof["source_shards"] == 3
        assert proof["plan_network_count"] == 2
        assert proof["resource_counts"] == import_summary[2]


@pytest.mark.asyncio
async def test_shared_network_keeps_both_plan_identifiers(setup_session):
    adapter = CLOVER_BY_YEAR[2026]
    origin = setup_session(adapter)
    shard, plans = origin.documents_by_url[f"{adapter.ENDPOINT_SCOPE}/H8010/index.json"]["provider_urls"]
    entries = origin.documents_by_url[shard]["entry"]
    entries.pop()
    entries[4]["resource"]["network"] = [{"reference": "Organization/network-a"}]
    origin.documents_by_url[plans]["entry"][1]["resource"]["network"] = [{"reference": "Organization/network-a"}]
    async with adapter.acquire_directory("root", progress=None, cancel_check=_check, require_retained=False) as (
        capture,
        proof,
    ):
        assert proof["plan_network_count"] == 1
        assert proof["plan_codes"] == ["H5141-001-000", "H8010-001-000"]
        assert sum(resource["resourceType"] == "InsurancePlan" for resource in capture.iter_resources()) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("drift", ["index", "shard"])
async def test_publisher_changes_after_download_prevent_completion(drift, setup_session):
    adapter = CLOVER_BY_YEAR[2027]
    origin = setup_session(adapter)

    def change_file(event):
        if event["done"] == event["total"]:
            url = (
                f"{adapter.ENDPOINT_SCOPE}/H8010/index.json"
                if drift == "index"
                else next(iter(origin.documents_by_url))
            )
            origin.documents_by_url[url]["extra"] = "new"

    with pytest.raises(ValueError, match=f"publisher_{drift}_changed"):
        async with adapter.acquire_directory("root", progress=change_file, cancel_check=_check, require_retained=False):
            pytest.fail("changed publication")


@pytest.mark.asyncio
async def test_interrupted_capture_resumes_only_missing_files_under_original_manifest(setup_session):
    adapter = CLOVER_BY_YEAR[2026]
    origin = setup_session(adapter)
    shard = next(iter(origin.documents_by_url))

    def stop_after_first(event):
        if event["done"] == 1:
            raise RuntimeError("interrupted")

    with pytest.raises(RuntimeError, match="interrupted"):
        async with adapter.acquire_directory(
            "root", progress=stop_after_first, cancel_check=_check, require_retained=False
        ):
            pytest.fail("early publication")
    assert origin.gets[shard] == 1
    origin.documents_by_url[shard]["extra"] = "changed"
    with pytest.raises(ValueError, match="capture_manifest_changed"):
        async with adapter.acquire_directory("root", progress=None, cancel_check=_check, require_retained=True):
            pytest.fail("mixed publication")
    del origin.documents_by_url[shard]["extra"]
    async with adapter.acquire_directory("root", progress=None, cancel_check=_check, require_retained=True) as (
        _,
        proof,
    ):
        assert proof["plan_codes"] == ["H5141-001-000", "H8010-001-000"]
    assert origin.gets[shard] == 1


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("foreign_url", "publisher_url_invalid"),
        ("wrong_year", "publisher_url_invalid"),
        ("sequence_gap", "publisher_sequence_invalid"),
        ("mismatched_shared", "shared_shards_changed"),
        ("different_release", "publisher_release_changed"),
        ("wrong_contract", "plan_identifier_invalid"),
        ("wrong_period", "plan_year_changed"),
        ("missing_network", "network_reference_invalid"),
        ("unrelated_network", "plan_network_unlinked"),
        ("missing_provider", "provider_target_missing"),
        ("inactive_network", "network_target_missing"),
        ("wrong_identity", "bundle_identity_invalid"),
        ("duplicate", "duplicate_resource"),
    ],
)
@pytest.mark.asyncio
async def test_malformed_or_unlinked_publication_cannot_open_candidate(case, reason, setup_session):
    adapter = CLOVER_BY_YEAR[2027]
    origin = setup_session(adapter)
    urls = origin.documents_by_url[f"{adapter.ENDPOINT_SCOPE}/H8010/index.json"]["provider_urls"]
    providers = origin.documents_by_url[urls[0]]["entry"]
    plan = origin.documents_by_url[urls[1]]["entry"][1]["resource"]
    match case:
        case "foreign_url":
            urls[0] = "https://example.invalid/providers-00001.json"
        case "wrong_year":
            urls[0] = urls[0].replace("/2027/", "/2026/")
        case "sequence_gap":
            urls[0] = urls[0].replace("00001.json", "00002.json")
        case "mismatched_shared":
            urls.append(urls[0].replace("00001.json", "00002.json"))
        case "different_release":
            urls[1] = urls[1].replace(_RELEASE, _RELEASE.replace("0001", "0002"))
        case "wrong_contract":
            plan["identifier"][0]["value"] = "H5141-001-000"
        case "wrong_period":
            plan["period"]["start"] = "2026-01-01"
        case "missing_network":
            providers[3]["resource"].pop("extension")
        case "unrelated_network":
            plan["network"] = [{"reference": "Organization/unrelated"}]
        case "missing_provider":
            providers[3]["resource"]["practitioner"]["reference"] = "Practitioner/missing"
        case "inactive_network":
            providers[-1]["resource"]["active"] = False
        case "wrong_identity":
            providers[0]["fullUrl"] = "Location/another"
        case "duplicate":
            providers.append(providers[0])
    with pytest.raises(ValueError, match=reason):
        async with adapter.acquire_directory("root", progress=None, cancel_check=_check, require_retained=False):
            pytest.fail("candidate became writable")
