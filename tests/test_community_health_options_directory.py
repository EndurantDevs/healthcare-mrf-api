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
        _SHOP: ("Test Plan", {"STANDARD"}, (2026, 2027)),
    }
    with pytest.raises(ValueError, match="publisher_shop_plan_conflict"):
        cho._shop_plans([_plan(_SHOP, [2027])], eligible)
    with pytest.raises(ValueError, match="publisher_shop_plan_conflict"):
        cho._shop_plans([_plan(_SHOP, [2026, "2027"])], eligible)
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

    def __init__(self, body, *, content_length="auto", headers=None):
        self.content_length = len(body) if content_length == "auto" else content_length
        self.headers = {"ETag": '"test-etag"'} if headers is None else dict(headers)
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
                capture.complete({_SHOP: ("Test Plan", {"PREFERRED"}, (2026, 2027))}, [_MUTABLE_ORIGIN])
        with database:
            proof = capture.complete(plans, [_MUTABLE_ORIGIN])
        resources = list(capture.iter_resources())
    assert proof["cms_plan_ids"] == [_SHOP]
    assert proof["capture_format_version"] == cho._CAPTURE_FORMAT_VERSION
    assert proof["declared_tiers_observed_only_in_other_years"] == {}
    assert proof["source_rows_scanned"] == 3
    assert proof["tiers_by_plan"] == {_SHOP: ["NONPREFERRED", "STANDARD"]}
    assert proof["resource_counts"]["InsurancePlan"] == 1
    assert not any(resource.get("name") == "Out of scope" for resource in resources)
    locators = {f"{resource['resourceType']}/{resource['id']}" for resource in resources}
    for resource in resources:
        assert all(reference["reference"] in locators for reference in resource.get("network", ()))
        assert all(reference["reference"] in locators for reference in resource.get("location", ()))

    _assert_parsed_memberships(resources)


@pytest.mark.asyncio
async def test_other_year_only_declared_tier_succeeds():
    plans_by_id = cho._shop_plans([_plan(_SHOP, [2026, 2027], ("PREFERRED", "SITEOFSERVICE-FIREFLY"))], {_SHOP})
    provider_records = [
        _test_provider(
            "INDIVIDUAL",
            name={"first": "Test", "last": "Clinician"},
            npi="1234567893",
            plans=[_membership(_SHOP, [2026, 2027], "PREFERRED")],
        ),
        _test_provider(
            "FACILITY",
            facility_name="Test Clinic",
            plans=[
                _membership(_SHOP, [2026, 2027], "PREFERRED"),
                _membership(_SHOP, [2027], "SITEOFSERVICE-FIREFLY"),
            ],
        ),
    ]
    body = json.dumps(provider_records).encode()
    with closing(sqlite3.connect(":memory:")) as database:
        capture = cho.Capture(database)
        with pytest.raises(IncompleteJSONError):
            await cho._read_shard(
                capture, _Response(body[:-1]), _MUTABLE_ORIGIN, [len(body) - 1, '"test-etag"', None], plans_by_id, _nop
            )
        assert database.execute("SELECT count(*) FROM other_year_membership").fetchone()[0] == 0
        await cho._read_shard(
            capture, _Response(body), _MUTABLE_ORIGIN, [len(body), '"test-etag"', None], plans_by_id, _nop
        )
        with database:
            proof = capture.complete(plans_by_id, [_MUTABLE_ORIGIN])
        resources = list(capture.iter_resources())
    assert proof["tiers_by_plan"] == {_SHOP: ["PREFERRED"]}
    assert proof["declared_tiers_observed_only_in_other_years"] == {_SHOP: {"SITEOFSERVICE-FIREFLY": [2027]}}
    assert not any("firefly" in json.dumps(resource).lower() for resource in resources)


@pytest.mark.asyncio
async def test_shard_get_verifies_stream_size():
    plans_by_id = cho._shop_plans([_plan(_SHOP, [2026, 2027])], {_SHOP})
    provider_records = [
        _test_provider("INDIVIDUAL", name={"first": "Test", "last": "Clinician"}, npi="1234567893"),
        _test_provider("FACILITY", facility_name="Test Clinic"),
    ]
    body = json.dumps(provider_records).encode()
    shard_metadata_values = [len(body), '"test-etag"', None]
    with closing(sqlite3.connect(":memory:")) as database:
        capture = cho.Capture(database)
        for bad_response in (
            _Response(body, content_length=len(body) + 1),
            _Response(body, content_length=None, headers={"ETag": '"test-etag"', "Content-Encoding": "gzip"}),
            _Response(body, content_length=None, headers={"ETag": '"other-etag"'}),
        ):
            with pytest.raises(ValueError, match="publisher_shard_changed"):
                await cho._read_shard(capture, bad_response, _MUTABLE_ORIGIN, shard_metadata_values, plans_by_id, _nop)
        with pytest.raises(ValueError, match="publisher_shard_incomplete"):
            await cho._read_shard(
                capture,
                _Response(body, content_length=None),
                _MUTABLE_ORIGIN,
                [len(body) + 1, '"test-etag"', None],
                plans_by_id,
                _nop,
            )
        await cho._read_shard(
            capture, _Response(body, content_length=None), _MUTABLE_ORIGIN, shard_metadata_values, plans_by_id, _nop
        )
        with database:
            proof = capture.complete(plans_by_id, [_MUTABLE_ORIGIN])
    assert proof["source_rows_scanned"] == 2


@pytest.mark.asyncio
async def test_partial_drop_across_plans_fails():
    plan_two = "33653ME0000003"
    plans_by_id = cho._shop_plans(
        [
            _plan(_SHOP, [2026, 2027], ("PREFERRED", "SITEOFSERVICE-FIREFLY")),
            _plan(plan_two, [2026, 2027], ("PREFERRED", "SITEOFSERVICE-FIREFLY")),
        ],
        {_SHOP, plan_two},
    )
    mixed_records = [
        _test_provider(
            "INDIVIDUAL",
            name={"first": "Test", "last": "Clinician"},
            npi="1234567893",
            plans=[
                _membership(_SHOP, [2026], "PREFERRED"),
                _membership(_SHOP, [2027], "SITEOFSERVICE-FIREFLY"),
                _membership(plan_two, [2026], "PREFERRED"),
                _membership(plan_two, [2026], "SITEOFSERVICE-FIREFLY"),
            ],
        ),
        _test_provider("FACILITY", facility_name="Test Clinic", plans=[_membership(_SHOP, [2026], "PREFERRED")]),
    ]
    mixed_body = json.dumps(mixed_records).encode()
    with closing(sqlite3.connect(":memory:")) as database:
        capture = cho.Capture(database)
        await cho._read_shard(
            capture, _Response(mixed_body), _MUTABLE_ORIGIN, [len(mixed_body), '"test-etag"', None], plans_by_id, _nop
        )
        with pytest.raises(ValueError, match="shop_plan_network_tier_membership_missing"):
            with database:
                capture.complete(plans_by_id, [_MUTABLE_ORIGIN])


@pytest.mark.asyncio
async def test_single_year_primary_and_undeclared_fail():
    single_year_plans = cho._shop_plans([_plan(_SHOP, [2026], ("PREFERRED", "SITEOFSERVICE-FIREFLY"))], {_SHOP})
    undeclared_only_plans = cho._shop_plans([_plan(_SHOP, [2026, 2027], ("SITEOFSERVICE-FIREFLY",))], {_SHOP})
    primary_missing_plans = cho._shop_plans([_plan(_SHOP, [2026, 2027], ("PREFERRED", "SITEOFSERVICE-LABS"))], {_SHOP})
    for bad_plans, extra_2026_tier, other_2027_tier in (
        (single_year_plans, "PREFERRED", "SITEOFSERVICE-FIREFLY"),
        (undeclared_only_plans, "NONPREFERRED", "SITEOFSERVICE-FIREFLY"),
        (primary_missing_plans, "SITEOFSERVICE-LABS", "PREFERRED"),
    ):
        sample_records = [
            _test_provider(
                "INDIVIDUAL",
                name={"first": "Test", "last": "Clinician"},
                npi="1234567893",
                plans=[_membership(_SHOP, [2026], extra_2026_tier), _membership(_SHOP, [2027], other_2027_tier)],
            ),
            _test_provider(
                "FACILITY", facility_name="Test Clinic", plans=[_membership(_SHOP, [2026], extra_2026_tier)]
            ),
        ]
        sample_body = json.dumps(sample_records).encode()
        with closing(sqlite3.connect(":memory:")) as database:
            capture = cho.Capture(database)
            await cho._read_shard(
                capture,
                _Response(sample_body),
                _MUTABLE_ORIGIN,
                [len(sample_body), '"test-etag"', None],
                bad_plans,
                _nop,
            )
            with pytest.raises(ValueError, match="shop_plan_network_tier_membership_missing"):
                with database:
                    capture.complete(bad_plans, [_MUTABLE_ORIGIN])


@pytest.mark.asyncio
async def test_legacy_spool_and_invalid_provider_fail(monkeypatch, tmp_path):
    plans_by_id = cho._shop_plans([_plan(_SHOP, [2026, 2027], ("PREFERRED", "SITEOFSERVICE-FIREFLY"))], {_SHOP})
    invalid_provider_by_field = {
        "type": "UNKNOWN",
        "addresses": [],
        "plans": [_membership(_SHOP, [2027], "SITEOFSERVICE-FIREFLY")],
    }
    body = json.dumps([invalid_provider_by_field]).encode()
    with closing(sqlite3.connect(":memory:")) as database:
        capture = cho.Capture(database)
        with pytest.raises(ValueError, match="publisher_provider_type_invalid"):
            await cho._read_shard(
                capture, _Response(body), _MUTABLE_ORIGIN, [len(body), '"test-etag"', None], plans_by_id, _nop
            )

    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(tmp_path))
    monkeypatch.setattr(cho.publisher.tempfile, "gettempdir", lambda: "/nonexistent-temp-root")
    spool_dir = tmp_path / cho.SOURCE_ID / "legacy-run"
    spool_dir.mkdir(parents=True)
    with closing(sqlite3.connect(spool_dir / "capture.sqlite")) as database:
        cho.Capture(database)
        with database:
            database.execute("INSERT INTO completion VALUES (1, ?)", (json.dumps({"adapter_id": cho.ADAPTER_ID}),))
    with pytest.raises(ValueError, match="capture_manifest_changed"):
        async with cho.acquire_directory("legacy-run", progress=None, cancel_check=_nop, require_retained=True):
            pytest.fail("legacy completion without capture_format_version should be rejected")

    with closing(sqlite3.connect(":memory:")) as database:
        bound = cho.Capture(database)
        bound.bind({"index_digest": "a", "plan_digest": "b", "cms_digest": "c", "shards": {}})
        with pytest.raises(ValueError, match="capture_manifest_changed"):
            bound.bind(
                {
                    "capture_format_version": cho._CAPTURE_FORMAT_VERSION,
                    "index_digest": "a",
                    "plan_digest": "b",
                    "cms_digest": "c",
                    "shards": {},
                }
            )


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
    monkeypatch.setattr(cho.publisher.source_policy, "is_source_storage_required", lambda: False)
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
