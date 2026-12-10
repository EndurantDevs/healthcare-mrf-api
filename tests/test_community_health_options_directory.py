# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Scope and completeness checks for the 2026 SHOP directory importer."""

import importlib
import io
import json
import sqlite3
import zipfile
from contextlib import closing

import pytest
from ijson.common import IncompleteJSONError

from process import community_health_options_directory_capture as cho

_SHOP = "33653ME0000001"
_INDIVIDUAL = "33653ME0000002"
_MUTABLE_ORIGIN = "https://www.healthoptions.org/machinereadable/providers.json"


def _cms_archive():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(
            "MEPlans12345678.csv",
            "BUSINESS YEAR,ISSUER ID,MARKET COVERAGE,NETWORK ID,STANDARD COMPONENT ID\n"
            f"2026,33653,SHOP (Small Group),MEN002,{_SHOP}\n"
            f"2026,33653,SHOP (Small Group),MEN002,{_SHOP}\n"
            f"2026,33653,Individual,MEN001,{_INDIVIDUAL}\n",
        )
    return buffer.getvalue()


def _plan(plan_id, years, tiers=("STANDARD",)):
    return {
        "plan_id": plan_id,
        "years": list(years),
        "marketing_name": "Test Plan",
        "network": [{"network_tier": tier} for tier in tiers],
    }


def _membership(plan_id, years, tier="STANDARD"):
    return {"plan_id": plan_id, "years": list(years), "network_tier": tier}


def _test_provider(kind, **fields):
    return {
        "type": kind,
        "addresses": [{"address": "12 Example St", "city": "Test City", "state": "ME", "zip": "04101"}],
        "plans": [_membership(_SHOP, [2026, 2027])],
        **fields,
    }


def test_scope_uses_cms_shop_ids_and_requires_exact_payer_year():
    eligible = cho._shop_plan_ids(_cms_archive())
    assert eligible == {_SHOP}
    assert cho._shop_plans([_plan(_SHOP, [2026, 2027]), _plan(_INDIVIDUAL, [2027])], eligible) == {
        _SHOP: ("Test Plan", {"STANDARD"}),
    }
    with pytest.raises(ValueError, match="publisher_shop_plan_conflict"):
        cho._shop_plans([_plan(_SHOP, [2027])], eligible)
    with pytest.raises(ValueError, match="publisher_shop_plan_missing"):
        cho._shop_plans([_plan(_INDIVIDUAL, [2026])], eligible)
    assert cho._membership_edges(
        [_membership(_SHOP, [2027], "PREFERRED"), _membership(_INDIVIDUAL, [2026]), _membership(_SHOP, [2026])],
        eligible,
    ) == [(_SHOP, "STANDARD")]


def test_rejects_untrusted_or_duplicate_issuer_shards():
    assert cho._publisher_urls([_MUTABLE_ORIGIN]) == [_MUTABLE_ORIGIN]
    for value in (
        "https://www.healthoptions.org.example/machinereadable/providers.json",
        "https://www.healthoptions.org/machinereadable/%2e%2e/example.json",
        "https://www.healthoptions.org/machinereadable/providers.json?other=yes",
    ):
        with pytest.raises(ValueError, match="publisher_url_invalid"):
            cho._publisher_urls([value])
    with pytest.raises(ValueError, match="duplicate_shard"):
        cho._publisher_urls([_MUTABLE_ORIGIN, _MUTABLE_ORIGIN])


class _Response:
    status = 200
    content_type = "application/json"
    headers = {"ETag": '"test-etag"'}

    def __init__(self, body):
        self.content_length = len(body)
        self.content = self
        self._file = io.BytesIO(body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return False

    async def read(self, size):
        return self._file.read(size)

    def get(self, url, *, headers, allow_redirects):
        assert url == _MUTABLE_ORIGIN
        assert headers == {"If-Match": '"test-etag"'}
        assert allow_redirects is False
        return self


async def _nop():
    return None


@pytest.mark.asyncio
async def test_ingest_tracks_scan_completion_exact_year_tier_and_references():
    plans = cho._shop_plans([_plan(_SHOP, [2026, 2027])], {_SHOP})
    provider_records = [
        _test_provider("INDIVIDUAL", name={"first": "Test", "last": "Clinician"}, npi="1234567893"),
        _test_provider("FACILITY", facility_name="Test Pharmacy", plans=[_membership(_SHOP, [2026], "NONPREFERRED")]),
        _test_provider("FACILITY", facility_name="Out of scope", plans=[_membership(_INDIVIDUAL, [2026])]),
    ]
    body = json.dumps(provider_records).encode()
    with closing(sqlite3.connect(":memory:")) as database:
        capture = cho.Capture(database)
        with pytest.raises(IncompleteJSONError):
            await cho._read_shard(
                capture, _Response(body[:-1]), _MUTABLE_ORIGIN, [len(body) - 1, '"test-etag"', None], plans, _nop
            )
        assert database.execute("SELECT count(*) FROM shard").fetchone()[0] == 0
        assert not list(capture.iter_resources())
        await cho._read_shard(capture, _Response(body), _MUTABLE_ORIGIN, [len(body), '"test-etag"', None], plans, _nop)
        with pytest.raises(ValueError, match="shop_plan_network_tier_membership_missing"):
            with database:
                capture.complete({_SHOP: ("Test Plan", {"PREFERRED"})}, [_MUTABLE_ORIGIN])
        with database:
            proof = capture.complete(plans, [_MUTABLE_ORIGIN])
        resources = list(capture.iter_resources())
    assert proof["cms_plan_ids"] == [_SHOP]
    assert proof["source_rows_scanned"] == 3
    assert proof["tiers_by_plan"] == {_SHOP: ["NONPREFERRED", "STANDARD"]}
    assert proof["resource_counts"]["InsurancePlan"] == 1
    assert not any(resource.get("name") == "Out of scope" for resource in resources)
    locators = {f"{resource['resourceType']}/{resource['id']}" for resource in resources}
    for resource in resources:
        assert all(reference["reference"] in locators for reference in resource.get("network", ()))
        assert all(reference["reference"] in locators for reference in resource.get("location", ()))

    _assert_parsed_memberships(resources)


def _assert_parsed_memberships(resources):
    importer = importlib.import_module("process.provider_directory_fhir")
    parsed_by_family = {
        resource["resourceType"]: importer.parse_fhir_resource(cho.SOURCE_ID, resource)[1]
        for resource in resources
        if resource["resourceType"] in {"InsurancePlan", "PractitionerRole", "OrganizationAffiliation"}
    }
    plan_by_field = parsed_by_family["InsurancePlan"]
    role_by_field = parsed_by_family["PractitionerRole"]
    affiliation_by_field = parsed_by_family["OrganizationAffiliation"]
    standard_ref = "Organization/cho-2026-33653me0000001-standard"
    nonpreferred_ref = "Organization/cho-2026-33653me0000001-nonpreferred"
    assert plan_by_field["plan_identifier"] == _SHOP
    assert set(plan_by_field["network_refs"]) == {standard_ref, nonpreferred_ref}
    assert role_by_field["network_refs"] == [standard_ref]
    assert affiliation_by_field["network_refs"] == [nonpreferred_ref]
    assert (
        plan_by_field["period_end"] == role_by_field["period_end"] == affiliation_by_field["period_end"] == "2026-12-31"
    )


@pytest.mark.asyncio
async def test_import_uses_candidate_writer_only_after_completed_capture(monkeypatch):
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from process import community_health_options_directory_integration as integration

    written_resources = []
    scope = SimpleNamespace(enabled=lambda _: False, credentials={})
    directory = SimpleNamespace(
        source_proxy=SimpleNamespace(current_run=lambda: scope),
        _credential_spec_for_source=lambda _: None,
        FHIRAcquisitionContext=SimpleNamespace,
        parse_fhir_resource=lambda _, row, **_options: (row["resourceType"], row),
    )
    checkpoint = SimpleNamespace(acquisition_root_run_id="root", dataset_id="candidate", retry_of_run_id="previous")
    source_by_field = {
        "_pagination_checkpoint_context": checkpoint,
        "_endpoint_dataset_id": "candidate",
        "_resource_hash_contract": "hash-contract",
    }
    resources = [{"resourceType": "Location", "id": "site"}]
    counts = dict.fromkeys(cho.RESOURCE_TYPES, 0) | {"Location": 1}

    @asynccontextmanager
    async def acquire(root_run_id, **options):
        assert root_run_id == "root"
        assert options["require_retained"] is True
        assert not written_resources
        yield SimpleNamespace(iter_resources=lambda: iter(resources)), {"resource_counts": counts}

    async def persist(model, data):
        written_resources.extend(data)
        assert model == "Location"
        return len(data)

    monkeypatch.setattr(cho, "acquire_directory", acquire)
    monkeypatch.setattr(integration.source_policy, "is_source_storage_required", lambda: False)
    import_result = await integration.import_group(
        directory, source_by_field, run_id="run", persist=persist, progress_callback=None, cancel_check=_nop
    )
    assert import_result[0] == [cho.SOURCE_ID]
    assert import_result[2] == counts
    assert written_resources == resources
    with pytest.raises(ValueError, match="prepared_candidate_required"):
        await integration.import_group(
            directory, {}, run_id="run", persist=persist, progress_callback=None, cancel_check=_nop
        )
