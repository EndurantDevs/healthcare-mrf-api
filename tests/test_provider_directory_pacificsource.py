# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public directory metadata uses the shared acquisition and checkpoint contracts."""

import dataclasses

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from tests.test_process_provider_directory_fhir_unit import (
    _parallel_resource_source,
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
    importer,
)
from tests.test_process_provider_directory_fhir_unit import (
    unit_checkpoint_catalog as unit_checkpoint_catalog,
)
from tests.test_process_provider_directory_fhir_unit import (
    unit_source_factory as unit_source_factory,
)

BASE = "https://api.apim.pacificsource.com/fhir/provider/R4"
SOURCE_ID = "pdfhir_19526dc970938f7a212516fa"


def test_pacificsource_seed_matches_catalog_without_product_claims(monkeypatch):
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    seed_rows, metrics = importer._seed_rows_from_supplemental_catalogs(source_query="PacificSource")
    assert len(seed_rows) == 1
    source_by_field = importer._source_row_from_seed(seed_rows[0])
    entry = next(
        catalog_entry
        for catalog_entry in provider_directory_source_catalog()["items"]
        if catalog_entry["entry_id"] == "pacificsource"
    )
    assert source_by_field["source_id"] == SOURCE_ID
    assert source_by_field["canonical_api_base"] == entry["canonical_base"] == BASE
    assert entry["source_ids"] == [SOURCE_ID]
    assert entry["runnable"] and entry["profile_enabled"]
    assert entry["resources"] == list(importer.DEFAULT_RESOURCES)
    assert metrics["catalogs"]["pacificsource"]["rows"] == 1
    assert source_by_field["plan_name"] is None
    assert all(
        source_by_field[field] is None for field in ("is_medicare_advantage", "is_medicaid_mco", "is_chip", "is_qhp")
    )
    assert source_by_field["auth_type"] == "none"
    assert not source_by_field["requires_registration"] and not source_by_field["requires_api_key"]
    metadata = source_by_field["metadata_json"]
    assert metadata["provider_directory_opaque_cursor_census"] is True
    assert metadata["provider_directory_plan_provenance_neutralized"] is True
    assert metadata["provider_directory_expected_nonempty_resources"] == [
        resource for resource in importer.DEFAULT_RESOURCES if resource != "Endpoint"
    ]
    for resource in importer.DEFAULT_RESOURCES:
        cap = {
            "PractitionerRole": 5,
            "OrganizationAffiliation": 50,
            **{
                name: 200
                for name in (
                    "Practitioner",
                    "Location",
                    "Organization",
                    "HealthcareService",
                    "InsurancePlan",
                )
            },
        }.get(resource, 100)
        assert importer._source_resource_timeout(source_by_field, resource, 15) == 90
        assert (
            importer._resource_start_url(source_by_field, resource, page_count=1000)
            == f"{BASE}/{resource}?_format=json&_count={cap}"
        )
    assert metadata["provider_directory_request_interval_seconds"] == 1.0
    assert importer._source_request_interval_seconds(source_by_field) == 1.0
    assert importer._resource_start_url(source_by_field, "MedicationKnowledge", page_count=100) is None
    assert not importer._is_seed_row_query_match(seed_rows[0], "unrelated payer")


@pytest.mark.parametrize(
    ("org_name", "plan_name"),
    [
        ("PacificSource Medicare", "Medicare Advantage"),
        ("PacificSource Health Plans", "Medicare Advantage, Medicaid MCO"),
    ],
)
def test_pacificsource_does_not_rewrite_other_endpoint_contracts(org_name, plan_name):
    seed_by_field = {
        "org_name": org_name,
        "plan_name": plan_name,
        "api_base": "https://directory.example/pacificsource/r4",
        "source": "synthetic-catalog",
    }
    source = importer._source_row_from_seed(seed_by_field)
    assert source["source_id"] == importer._stable_source_id(seed_by_field) != SOURCE_ID
    assert source["api_base"] == seed_by_field["api_base"]
    assert source["org_name"] == org_name and source["plan_name"] == plan_name


def test_pacificsource_uses_the_existing_durable_checkpoint_scope():
    source = importer._source_row_from_seed(importer.pacificsource.seed_rows()[0])
    context = importer._pagination_checkpoint_context(source, [SOURCE_ID], run_id="run-first", retry_of_run_id=None)
    assert context is not None
    assert context.canonical_api_base == BASE and context.source_ids == (SOURCE_ID,)
    assert context.owner_run_id == context.acquisition_root_run_id == "run-first"
    assert importer._pagination_checkpoint_scope_identity(source, [SOURCE_ID]) == (BASE, context.source_scope_hash)
    assert importer._is_caresource_opaque_cursor_census(source, dataclasses.replace(context, dataset_id="candidate"))
    previous_source_by_field = {**source, "metadata_json": {**source["metadata_json"]}}
    previous_source_by_field["metadata_json"].pop("provider_directory_opaque_cursor_census")
    assert importer._pagination_checkpoint_scope_identity(previous_source_by_field, [SOURCE_ID]) != (
        BASE,
        context.source_scope_hash,
    )
    assert importer._twin_root_source_acquisition_contract(source) != importer._twin_root_source_acquisition_contract(
        previous_source_by_field
    )
    for artifact in (False, True):
        assert importer._source_contract_metadata_keys(source["metadata_json"], artifact=artifact) == (
            *importer._source_contract_metadata_keys(previous_source_by_field["metadata_json"], artifact=artifact),
            "provider_directory_opaque_cursor_census",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "resource", ["Practitioner", "Location", "Organization", "HealthcareService", "PractitionerRole"]
)
async def test_large_collections_use_existing_verified_partition_acquisition(monkeypatch, resource):
    from unittest.mock import AsyncMock

    source = importer._source_row_from_seed(importer.pacificsource.seed_rows()[0])
    partition_fetch = AsyncMock(return_value=object())
    monkeypatch.setattr(importer, "_fetch_last_updated_partition_resource_rows", partition_fetch)
    result = await importer._fetch_resource_rows(
        source, resource, per_resource_limit=0, page_limit=0, page_count=100, timeout=60, run_id="example"
    )
    assert result is partition_fetch.return_value
    actual_source, actual_resource, _model, config, _options = partition_fetch.await_args.args
    assert actual_source is source and actual_resource == resource
    assert config.start == importer.datetime.datetime(1900, 1, 1, tzinfo=importer.datetime.UTC)
    assert config.end is None and config.end_mode == "resolved_now"
    assert config.minimum_width == config.boundary_precision == importer.datetime.timedelta(seconds=1)
    assert config.census_mode == "unfiltered-leaf-sum-v1"
    assert config.volatile_metadata_paths == ()
    assert config.page_count == (5 if resource == "PractitionerRole" else 200)
    assert config.ceiling == (50 if resource == "PractitionerRole" else 4000 if resource == "Organization" else 2000)
    assert config.page_count <= config.ceiling


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({}, 2),
        ({"source_concurrency": 2}, 1),
        ({"checkpointing_enabled": False}, 1),
        ({"deferred_materialization": False}, 1),
    ],
)
def test_pacificsource_scan_concurrency_gates(monkeypatch, overrides, expected):
    source = _parallel_resource_source()
    source.update(importer._source_row_from_seed(importer.pacificsource.seed_rows()[0]))
    source["_partition_checkpoint_source_ids"] = (SOURCE_ID,)
    source["_pagination_checkpoint_context"] = dataclasses.replace(
        source["_pagination_checkpoint_context"], canonical_api_base=BASE, source_ids=(SOURCE_ID,)
    )
    _patch_resource_scan_storage(monkeypatch, True)
    options = _resource_concurrency_options(
        resource_types=tuple(importer.DEFAULT_RESOURCES), requested_concurrency=8, **overrides
    )
    with _source_http_test_session():
        assert importer._effective_resource_scan_concurrency(source, options) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("published", [False, True])
async def test_first_scan_uses_reviewed_estimates_then_published_counts(monkeypatch, published):
    from unittest.mock import AsyncMock

    from process import provider_directory_generic_source_adapters as adapters

    source_row_map = importer._source_row_from_seed(importer.pacificsource.seed_rows()[0])
    seed_counts = source_row_map["metadata_json"]["provider_directory_resource_count_estimates"]
    seed_counts.update({"MedicationKnowledge": 9999999, "invalid": -1})
    if published:
        source_row_map["_endpoint_id"] = "endpoint-example"
    monkeypatch.setattr(
        adapters,
        "current_endpoint_dataset_record",
        AsyncMock(return_value={"status": importer.ENDPOINT_DATASET_PUBLISHED, "resource_counts": {"Location": 5}}),
    )
    counts = await adapters.resource_scan_estimates(importer, source_row_map)
    if published:
        assert counts == {"Location": 5}
    else:
        assert sorted(counts, key=counts.get, reverse=True) == [
            "Practitioner",
            "Location",
            "HealthcareService",
            "PractitionerRole",
            "Organization",
            "InsurancePlan",
            "OrganizationAffiliation",
            "Endpoint",
        ]
        adapters.current_endpoint_dataset_record.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("resource_path", ["", "/Practitioner"])
async def test_direct_http_keeps_opaque_cursor_bytes_and_refuses_redirects(monkeypatch, resource_path):
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from yarl import URL

    requests = []
    request_url = f"https://directory.example/fhir{resource_path}?_getpages=opaque%2Bpart+%2F%3D&_count=50"
    bundle_by_field = {"resourceType": "Bundle", "type": "searchset", "entry": []}

    @asynccontextmanager
    async def get(url, **options):
        requests.append((str(URL(url)), options))
        yield SimpleNamespace(status=200)

    monkeypatch.setattr(importer, "_read_source_http_payload", AsyncMock(return_value=bundle_by_field))
    response = await importer._fetch_json_with_source_session(SimpleNamespace(get=get), request_url, timeout=2)
    assert response[:3] == (200, bundle_by_field, None)
    assert requests[0][0] == request_url
    assert requests[0][1]["allow_redirects"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("credentialed", [False, True])
@pytest.mark.parametrize("destination_kind", ["same-origin", "cross-origin"])
async def test_synchronous_continuation_refuses_redirects(monkeypatch, credentialed, destination_kind):
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    origins = []
    destinations = []
    redirect_by_kind = {}

    async def redirect(request):
        origins.append((request.raw_path, request.headers.get("Authorization")))
        return web.json_response({}, status=302, headers={"Location": redirect_by_kind[destination_kind]})

    async def destination(request):
        destinations.append(request.headers.get("Authorization"))
        return web.json_response({"resourceType": "Bundle", "entry": []})

    source_app = web.Application()
    source_app.router.add_get("/fhir/Practitioner", redirect)
    source_app.router.add_get("/landing", destination)
    other_app = web.Application()
    other_app.router.add_get("/landing", destination)
    monkeypatch.setattr(importer, "_SOURCE_HTTP_SESSION", importer.contextvars.ContextVar("test-session", default=None))
    async with TestServer(source_app) as origin, TestServer(other_app) as other:
        redirect_by_kind.update(
            {"same-origin": str(origin.make_url("/landing")), "cross-origin": str(other.make_url("/landing"))}
        )
        query = "?_getpages=opaque%2Bpart+%2F%3D&_count=50"
        url = str(origin.make_url("/fhir/Practitioner")) + query
        if credentialed:
            fetch_result = await importer._fetch_json_with_options(
                url, timeout=3, extra_headers={"Authorization": "Bearer synthetic-token"}
            )
        else:
            fetch_result = await importer._fetch_json(url, timeout=3)
    assert fetch_result[0] == 302
    assert origins == [("/fhir/Practitioner" + query, "Bearer synthetic-token" if credentialed else None)]
    assert destinations == []


@pytest.mark.asyncio
async def test_pacificsource_checkpoint_resume_exceeds_noncheckpoint_page_ceiling(
    monkeypatch, unit_source_factory, unit_checkpoint_catalog
):
    from unittest.mock import AsyncMock

    source_row_map = importer._source_row_from_seed(importer.pacificsource.seed_rows()[0])
    source_row_map["metadata_json"].pop(importer.LAST_UPDATED_PARTITION_METADATA_KEY)
    context = importer._pagination_checkpoint_context(
        source_row_map, [SOURCE_ID], run_id="run-example", retry_of_run_id=None
    )
    url = f"{BASE}/Practitioner?_getpages=opaque%2Bpart+%2F%3D&_count=100"
    resume = importer.PaginationResumeState(
        next_url=url, pages_processed=40000, rows_processed=4000000, recent_url_hashes=(), resumed=True
    )
    fetch = AsyncMock(
        return_value=(
            200,
            {
                "resourceType": "Bundle",
                "type": "searchset",
                "entry": [{"resource": {"resourceType": "Practitioner", "id": "example"}}],
            },
            None,
            5,
        )
    )
    save = AsyncMock()
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_MAX_FULL_PAGES", "1")
    monkeypatch.setattr(importer, "_load_or_initialize_pagination_checkpoint", AsyncMock(return_value=resume))
    monkeypatch.setattr(importer, "_fetch_source_json", fetch)
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", save)
    fetch_result = await importer._fetch_resource_rows(
        source_row_map,
        "Practitioner",
        per_resource_limit=0,
        page_limit=0,
        page_count=100,
        timeout=15,
        run_id="run-example",
        row_batch_handler=AsyncMock(return_value=1),
        retain_rows=False,
        pagination_checkpoint=context,
    )
    assert fetch_result.complete and fetch_result.fetch_mode == "checkpointed_paged"
    assert fetch_result.pages_fetched == 40001 and fetch_result.rows_fetched == 4000001
    assert not fetch_result.hard_page_limit_reached
    fetch.assert_awaited_once_with(source_row_map, url, timeout=90)
    assert save.await_args.kwargs["next_url"] is None
    assert save.await_args.kwargs["pages_processed"] == 40001


@pytest.mark.asyncio
async def test_pacificsource_request_slots_aimd():
    from types import SimpleNamespace

    from process import provider_directory_fhir_response as fhir_response

    source_row_map = importer._source_row_from_seed(importer.pacificsource.seed_rows()[0])
    source_row_map["_provider_directory_request_pacing_state"] = {}
    url = f"{BASE}/Practitioner?_count=200"
    assert fhir_response._request_slots_type(importer, source_row_map, url) is fhir_response._ProxiedAimdRequestSlots

    session = SimpleNamespace(closed=False, connector=SimpleNamespace(limit=100, limit_per_host=100))
    with _source_http_test_session(session):
        _, slots, _ = fhir_response._source_response_slots(importer, source_row_map, url)
    assert isinstance(slots, fhir_response._ProxiedAimdRequestSlots)
    assert slots.capacity == 2
    assert slots.limit == 2

    async def fail_503():
        return (503, None, None, 100)

    async def ok_200():
        return (200, {"resourceType": "Bundle", "type": "searchset", "entry": []}, None, 100)

    await slots.send(importer, fail_503, {})
    assert slots.limit == 1

    for _ in range(slots.RECOVERY_CLEAN_RESPONSES - 1):
        await slots.send(importer, ok_200, {})
        assert slots.limit == 1
    await slots.send(importer, ok_200, {})
    assert slots.limit == 2


def test_pacificsource_slot_capacity_scoping():
    assert importer.pacificsource.slot_capacity(importer, f"{BASE}/Practitioner", 100) == 2
    assert importer.pacificsource.slot_capacity(importer, "https://directory.example/fhir/Practitioner", 100) == 100
